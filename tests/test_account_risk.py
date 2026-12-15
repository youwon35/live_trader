from __future__ import annotations

import json
import tempfile
import unittest
import copy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from live_trader.account_risk import (
    broker_account_risk,
    load_account_risk_budget,
    update_account_risk_budget,
)
from live_trader import state
from live_trader.account_profiles import account_observation_scopes
from live_trader.order_management import OrderIntent


class AccountRiskBudgetTest(unittest.TestCase):
    def test_scope_keeps_effective_defaults_and_detects_kis_product_change(self):
        before = account_observation_scopes({"KIS_ACCOUNT_NO": "12345678-02", "BINANCE_API_KEY": "fixture"})
        equivalent = {"KIS_ACCOUNT_NO": "12345678", "KIS_ACCOUNT_PRODUCT_CODE": "02", "KIS_ENV": "real",
                      "BINANCE_API_KEY": "fixture", "BINANCE_BASE_URL": "https://api.binance.com"}
        self.assertEqual(before, account_observation_scopes(equivalent))
        self.assertNotEqual(before["kis"], account_observation_scopes({**equivalent, "KIS_ACCOUNT_PRODUCT_CODE": "01"})["kis"])

    def test_switching_account_preserves_each_day_baseline_without_carrying_old_balance(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "risk-budget.json"
            start = datetime(2026, 7, 30, 9, 0).astimezone()
            row = {"broker_id": "binance", "currency": "USDT", "broker_cash": 100}
            first_scope, second_scope = {"binance": "first"}, {"binance": "second"}
            update_account_risk_budget(path, [row], now=start, account_scopes=first_scope)
            self.assertEqual({}, load_account_risk_budget(path, account_scopes=second_scope)["budgets"])
            second = update_account_risk_budget(path, [{**row, "broker_cash": 70}], now=start,
                                                account_scopes=second_scope)["budgets"]["binance:USDT"]
            self.assertEqual((70, 70), (second["starting_equity"], second["available_cash"]))
            first = update_account_risk_budget(path, [{**row, "broker_cash": 90}], now=start,
                                               account_scopes=first_scope)["budgets"]["binance:USDT"]
            self.assertEqual((100, 90), (first["starting_equity"], first["available_cash"]))
            self.assertNotIn("account_scope", first)

    def test_budget_is_restart_safe_and_computes_drawdown(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "risk-budget.json"
            start = datetime(2026, 7, 30, 9, 0, tzinfo=timezone.utc)
            first = update_account_risk_budget(
                path,
                [
                    {
                        "broker_id": "binance-futures",
                        "currency": "USDT",
                        "broker_cash": 90,
                        "broker_equity": 100,
                    }
                ],
                now=start,
            )
            second = update_account_risk_budget(
                path,
                [
                    {
                        "broker_id": "binance-futures",
                        "currency": "USDT",
                        "broker_cash": 84,
                        "broker_equity": 90,
                    }
                ],
                now=start + timedelta(hours=1),
            )

            self.assertEqual(100, first["budgets"]["binance-futures:USDT"]["starting_equity"])
            self.assertEqual(-10, second["budgets"]["binance-futures:USDT"]["daily_pnl"])
            self.assertEqual(-10, second["budgets"]["binance-futures:USDT"]["daily_pnl_pct"])
            self.assertEqual(
                -10,
                second["budgets"]["binance-futures:USDT"][
                    "minimum_daily_pnl_pct"
                ],
            )
            reloaded = load_account_risk_budget(path)
            self.assertEqual(
                100,
                reloaded["budgets"]["binance-futures:USDT"]["starting_equity"],
            )

    def test_new_local_day_rolls_the_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "risk-budget.json"
            first_day = datetime(2026, 7, 30, 23, 59).astimezone()
            update_account_risk_budget(
                path,
                [
                    {
                        "broker_id": "binance-futures",
                        "currency": "USDT",
                        "broker_cash": 95,
                        "broker_equity": 100,
                    }
                ],
                now=first_day,
            )
            next_day = first_day + timedelta(minutes=2)
            result = update_account_risk_budget(
                path,
                [
                    {
                        "broker_id": "binance-futures",
                        "currency": "USDT",
                        "broker_cash": 85,
                        "broker_equity": 90,
                    }
                ],
                now=next_day,
            )

            budget = result["budgets"]["binance-futures:USDT"]
            self.assertEqual(90, budget["starting_equity"])
            self.assertEqual(0, budget["daily_pnl_pct"])

    def test_lookup_reports_freshness_without_exposing_raw_account(self) -> None:
        observed = datetime(2026, 7, 30, 9, 0, tzinfo=timezone.utc)
        snapshot = {
            "budgets": {
                "binance-futures:USDT": {
                    "broker_id": "binance-futures",
                    "currency": "USDT",
                    "starting_equity": 100,
                    "current_equity": 99,
                    "available_cash": 91,
                    "daily_pnl_pct": -1,
                    "observed_epoch": observed.timestamp(),
                }
            }
        }
        fresh = broker_account_risk(
            snapshot,
            "binance-futures",
            currency="USDT",
            now_epoch=(observed + timedelta(seconds=30)).timestamp(),
        )
        stale = broker_account_risk(
            snapshot,
            "binance-futures",
            currency="USDT",
            now_epoch=(observed + timedelta(seconds=121)).timestamp(),
        )

        self.assertTrue(fresh["fresh"])
        self.assertFalse(stale["fresh"])
        self.assertNotIn("api_key", json.dumps(fresh))


class LiveRiskStateIntegrationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.original_state = copy.deepcopy(state.STATE)

    def tearDown(self) -> None:
        state.STATE.clear()
        state.STATE.update(self.original_state)

    def test_kis_balance_and_ceiling_must_use_same_market_even_without_quote(self):
        now = datetime.now().timestamp()
        state.STATE["account_risk"] = {"budgets": {
            currency: dict(broker_id="kis", currency=currency, available_cash=value, observed_epoch=now)
            for currency, value in (("KRW", 70000), ("USD", 9))
        }}
        for symbol, asset, venue, expected in [
            ("005930.KS", "kr-stock", "KRX", "KRW"), ("123456.KQ", "한국주식", "KRX", "KRW"),
            ("AAPL", "미국주식", "NASD", "USD"), ("BRK.B", "us-stock", "NYSE", "USD"),
        ]:
            intent = OrderIntent("unit", asset, symbol, "BUY", 1, 10, "SMALL_LIVE", "unit",
                                 {"broker_id": "kis", "exchange": venue})
            with self.subTest(symbol=symbol):
                risk = state.account_risk_for_intent(intent)
                self.assertEqual(expected, risk["currency"])
                self.assertEqual(expected, state.absolute_currency_limits_for_intent(intent)["nativeCurrency"])
                self.assertEqual(9 if expected == "USD" else 70000, risk["available_cash"])
        del state.STATE["account_risk"]["budgets"]["USD"]
        self.assertFalse(state.account_risk_for_intent(intent)["known"])

    def test_kis_conflicting_or_unknown_market_cannot_borrow_a_cash_budget(self):
        state.STATE["account_risk"] = {"budgets": {
            k: dict(broker_id="kis", currency=k, available_cash=100, observed_epoch=datetime.now().timestamp())
            for k in ("KRW", "USD")
        }}
        for symbol, extra in [("AAPL", {"currency":"KRW"}), ("AAPL", {"exchange":"KRX"}),
                              ("005930.KS", {"marketGroup":"US_STOCK"}), ("???", {}),
                              ("AAPL", {"quote_currency":"USD", "currency":"KRW"})]:
            intent = OrderIntent("unit", "stock", symbol, "BUY", 1, 10, "SMALL_LIVE", "unit",
                                 {"broker_id":"kis", **extra})
            with self.subTest(symbol=symbol, extra=extra):
                self.assertFalse(state.account_risk_for_intent(intent)["fresh"])
                limits = state.absolute_currency_limits_for_intent(intent)
                self.assertEqual(("BLOCKED", "0"), (limits["status"], limits["strategyCapitalLimit"]))

    def test_cash_symbol_exposure_includes_existing_holdings_at_order_price(self):
        from live_trader.brokers import parse_binance_positions, parse_upbit_positions, parse_kis_positions
        rows = parse_binance_positions({"balances":[{"asset":"BTC","free":"1","locked":"2"}]})
        rows += parse_upbit_positions([{"currency":"BTC","balance":"2","locked":"2","avg_buy_price":"1"}])
        rows += parse_kis_positions({"output1":[{"pdno":"123456","hldg_qty":"5"}]})
        state.STATE["broker_reconciliation"] = {"positions":rows}
        for broker, symbol, expected in [("binance","BTCUSDT",300), ("upbit","KRW-BTC",400),
                                         ("kis","123456.KQ",500), ("kis","123456",500), ("binance","ETHUSDT",0)]:
            intent = OrderIntent("unit", "stock", symbol, "BUY", 1, 100, "SMALL_LIVE", "unit", {"broker_id":broker})
            with self.subTest(broker=broker,symbol=symbol):
                self.assertEqual(expected, state.broker_symbol_exposure(intent))

    def test_cash_exposure_does_not_mix_quote_units_or_discard_higher_market_value(self):
        intent = OrderIntent("unit", "코인", "KRW-BTC", "BUY", 1, 100, "SMALL_LIVE", "unit", {"broker_id":"upbit"})
        row = dict(broker_id="upbit",symbol="USDT-BTC",currency="USDT",broker_qty=1,broker_value=500)
        state.STATE["broker_reconciliation"] = {"positions":[row]}
        self.assertEqual(100, state.broker_symbol_exposure(intent))
        row.update(symbol="KRW-BTC", currency="KRW")
        self.assertEqual(500, state.broker_symbol_exposure(intent))
        row.update(symbol="AAPL", broker_id="kis")
        self.assertIsNone(state.broker_symbol_exposure(replace(intent, symbol="AAPL", metadata={"broker_id":"kis"})))

    def test_pretrade_blocks_additional_buy_over_cash_cap_without_blocking_verified_sale(self):
        row = dict(broker_id="binance",symbol="BTC",currency="BTC",broker_qty=3,broker_value=0)
        state.STATE["broker_reconciliation"] = {"positions":[row]}
        intent = OrderIntent("unit", "코인", "BTCUSDT", "BUY", 1, 100, "SMALL_LIVE", "unit", {"broker_id":"binance"})
        with patch.object(state, "absolute_currency_limits_for_intent",
                          return_value={"maxOrderValue":"350","strategyCapitalLimit":"350"}):
            context = state.pre_trade_context({}, intent, dry_run=False)
            self.assertEqual(300,context.symbol_exposure)
            checks = {check.label: check.status for check in state.PreTradeRiskGate().evaluate(intent,context).checks}
            self.assertEqual("fail",checks["전략별 자본 한도"])
            for bad in (None, float("nan"), float("inf"), -5):
                with self.subTest(bad=bad):
                    row["broker_qty"]=bad
                    context = state.pre_trade_context({}, intent, dry_run=False)
                    self.assertEqual(0,context.max_order_value)
                    row["broker_qty"]=3
                    invalid = state.pre_trade_context({}, replace(intent, reference_price=bad), dry_run=False)
                    self.assertEqual(0,invalid.max_order_value)
            sell = replace(intent,side="SELL")
            with patch.object(state,"futures_risk_reducing_verified",return_value=True):
                context=state.pre_trade_context({},sell,dry_run=False)
                checks={check.label:check.status for check in state.PreTradeRiskGate().evaluate(sell,context).checks}
                self.assertEqual("pass",checks["전략별 자본 한도"])

    def test_live_portfolio_weight_uses_observed_equity(self) -> None:
        intent = OrderIntent("sleeve", "kr-stock", "005930", "BUY", 1, 100, "SMALL_LIVE", "test")
        gate = {
            "active": True,
            "allowed": True,
            "targetWeight": 0.1,
            "maxSymbolWeightPct": 10,
        }
        context = state.PreTradeContext(
            mode="SMALL_LIVE",
            dry_run=False,
            portfolio_equity=1000,
            symbol_exposure=50,
            strategy_exposure=50,
            strategy_capital_limit=5000,
            available_cash=800,
            real_orders_enabled=True,
            live_order_adapter_verified=True,
        )

        selected = state.apply_portfolio_gate_to_context(context, gate, intent)
        self.assertEqual(1000, selected.portfolio_equity)
        self.assertEqual(100, selected.strategy_capital_limit)
        checks = {check.label: check.status for check in state.PreTradeRiskGate().evaluate(intent, selected).checks}
        self.assertEqual("fail", checks["종목별 최대 비중"])
        self.assertEqual("fail", checks["전략별 자본 한도"])

        for equity in (None, 0, float("nan"), float("inf")):
            with self.subTest(equity=equity):
                unknown = state.apply_portfolio_gate_to_context(replace(context, portfolio_equity=equity), gate, intent)
                checks = {check.label: check.status for check in state.PreTradeRiskGate().evaluate(intent, unknown).checks}
                self.assertIsNone(unknown.portfolio_equity)
                self.assertEqual(0, unknown.strategy_capital_limit)
                self.assertEqual("fail", checks["전략별 자본 한도"])

        sell = replace(intent, side="SELL")
        held = replace(context, portfolio_equity=None, position_quantity=1)
        exit_context = state.apply_portfolio_gate_to_context(held, gate, sell)
        checks = {check.label: check.status for check in state.PreTradeRiskGate().evaluate(sell, exit_context).checks}
        self.assertEqual("pass", checks["전략별 자본 한도"])

        draft = state.apply_portfolio_gate_to_context(replace(context, dry_run=True, portfolio_equity=None), gate, intent)
        self.assertEqual(5000, draft.portfolio_equity)
        self.assertEqual(500, draft.strategy_capital_limit)

    def test_risk_settings_are_persisted_and_reloaded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            original_path = state.RISK_SETTINGS_PATH
            state.RISK_SETTINGS_PATH = Path(directory) / "risk-settings.json"
            try:
                values = dict(state.DEFAULT_RISK_SETTINGS)
                values["daily_loss_limit_pct"] = -10
                state.persist_risk_setting_values(values)
                loaded = state.load_risk_setting_values()
            finally:
                state.RISK_SETTINGS_PATH = original_path

        self.assertEqual(-10, loaded["daily_loss_limit_pct"])

    def test_risk_setting_publishes_and_invalidates_only_after_storage(self):
        risk_state = {
            "risk_settings": dict(state.DEFAULT_RISK_SETTINGS),
            "risk_policy_revision": 4,
            "config_revision": 5,
            "latest_preflight_snapshot_id": "preflight-before",
        }
        name = "max_open_orders"
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(state, "STATE", risk_state),
            patch.object(state, "snapshot", return_value={}),
            patch.object(state, "append_audit"),
            patch.object(state, "_revoke_kis_scoped_operational_authority") as revoke,
            patch.object(state, "_advance_kis_route_state_revision") as route_revision,
            patch.object(state, "RISK_SETTINGS_PATH", Path(directory) / "risk-settings.json"),
        ):
            for value in (True, float("nan"), float("inf"), float("-inf"), 101):
                with self.subTest(value=value):
                    self.assertFalse(state.set_risk_setting(name, value)["ok"])
            self.assertFalse(state.RISK_SETTINGS_PATH.exists())
            with patch.object(state, "write_json_document", side_effect=OSError("blocked")):
                self.assertFalse(state.set_risk_setting(name, 6)["ok"])
            with patch.object(state, "write_json_document", side_effect=ValueError("serialization")):
                self.assertFalse(state.set_risk_setting(name, 6)["ok"])
            self.assertEqual(state.DEFAULT_RISK_SETTINGS, state.STATE["risk_settings"])
            self.assertEqual(4, state.STATE["risk_policy_revision"])
            self.assertEqual(5, state.STATE["config_revision"])
            self.assertEqual("preflight-before", state.STATE["latest_preflight_snapshot_id"])
            revoke.assert_not_called()
            route_revision.assert_not_called()
            self.assertTrue(state.set_risk_setting(name, 6)["ok"])
            self.assertEqual(6, state.load_risk_setting_values()[name])
            self.assertEqual(6, state.STATE["risk_settings"][name])
            self.assertEqual(5, state.STATE["risk_policy_revision"])
            self.assertEqual(6, state.STATE["config_revision"])
            self.assertEqual("", state.STATE["latest_preflight_snapshot_id"])
            revoke.assert_called_once_with("set_risk_setting")
            route_revision.assert_called_once()

    def test_futures_live_context_uses_available_usdt_and_real_drawdown(self) -> None:
        now = datetime.now().astimezone()
        state.STATE["account_risk"] = {
            "budgets": {
                "binance-futures:USDT": {
                    "broker_id": "binance-futures",
                    "currency": "USDT",
                    "starting_equity": 100,
                    "current_equity": 90,
                    "available_cash": 84,
                    "daily_pnl_pct": -10,
                    "observed_epoch": now.timestamp(),
                }
            }
        }
        state.STATE["risk_settings"]["daily_loss_limit_pct"] = -10
        state.STATE["broker_reconciliation"]["positions"] = []
        intent = OrderIntent(
            strategy_id="short-live",
            asset="코인 USD-M 선물",
            symbol="BTCUSDT",
            side="SELL",
            quantity=0.001,
            reference_price=60_000,
            mode="SMALL_LIVE",
            reason="test",
            metadata={
                "broker_id": "binance-futures",
                "market_type": "futures",
                "position_direction": "short",
                "short_entries_requested": True,
                "broker_short_adapter_verified": True,
                "capital_rollout": {
                    "decision": {
                        "ready": True,
                        "maxNotional": 84,
                    }
                },
            },
        )

        context = state.pre_trade_context(
            {"summary": {"blocker_count": 0}},
            intent,
            dry_run=False,
        )

        self.assertEqual(84, context.max_order_value)
        self.assertEqual(84, context.available_cash)
        self.assertEqual(90, context.portfolio_equity)
        self.assertEqual(-10, context.daily_pnl_pct)
        self.assertTrue(context.api_healthy)

    def test_daily_loss_gate_latches_to_minimum_observed_equity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            original_path = state.ACCOUNT_RISK_BUDGET_PATH
            state.ACCOUNT_RISK_BUDGET_PATH = (
                Path(directory) / "account-risk.json"
            )
            state.STATE["risk_settings"]["daily_loss_limit_pct"] = -10
            state.STATE["new_entries_blocked"] = False
            try:
                with patch.object(state, "append_audit"):
                    state.refresh_account_risk_budget(
                        [
                            {
                                "broker_id": "binance-futures",
                                "currency": "USDT",
                                "broker_cash": 100,
                                "broker_equity": 100,
                            }
                        ]
                    )
                    state.refresh_account_risk_budget(
                        [
                            {
                                "broker_id": "binance-futures",
                                "currency": "USDT",
                                "broker_cash": 90,
                                "broker_equity": 90,
                            }
                        ]
                    )
                    state.refresh_account_risk_budget(
                        [
                            {
                                "broker_id": "binance-futures",
                                "currency": "USDT",
                                "broker_cash": 95,
                                "broker_equity": 95,
                            }
                        ]
                    )
            finally:
                state.ACCOUNT_RISK_BUDGET_PATH = original_path

        self.assertTrue(state.STATE["daily_loss_gate_tripped"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        risk = state.account_risk_for_intent(
            OrderIntent(
                strategy_id="risk-test",
                asset="코인",
                symbol="BTCUSDT",
                side="SELL",
                quantity=0.001,
                reference_price=60_000,
                mode="SMALL_LIVE",
                reason="risk latch test",
                metadata={"broker_id": "binance-futures"},
            )
        )
        self.assertEqual(-10, risk["minimum_daily_pnl_pct"])


if __name__ == "__main__":
    unittest.main()
