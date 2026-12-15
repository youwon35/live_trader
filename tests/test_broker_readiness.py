"""Offline account cache and local HTTP handler tests for the diagnostic panel."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from live_trader.broker_readiness_view import broker_readiness_view
from live_trader.status_observation import BROKER_IDS


class ReadinessViewTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.now = datetime(2026, 12, 15, 3, 45, 30, tzinfo=timezone.utc)
        self.configs = {key: SimpleNamespace(broker_id=key, status="connected", live_order_adapter_ready=True)
                        for key in BROKER_IDS}
        self.cache = {"accounts": [], "errors": [], "successful_account_brokers": [],
                      "account_observations": {}, "fetched_at": self.now.isoformat()}
        self.data = dict(account_configuration_revision=12, broker_reconciliation=self.cache, orders=[],
                         kill_switch=False, kill_switch_rearm_required=False, dry_run=False, mode="SMALL_LIVE",
                         operator_confirmed=True, daily_loss_entries_blocked=False, new_entries_blocked=False)
        self.state = SimpleNamespace(
            STATE=self.data, ACCOUNT_OBSERVATION_LOCK=threading.RLock(),
            PROGRAM_LEDGER=SimpleNamespace(path=Path(temp.name) / "missing.db"),
            broker_readiness=lambda: list(self.configs.values()), real_orders_enabled=lambda: True,
        )

    def observe(self, broker="kis", age=2, **changes):
        stamp = (self.now - timedelta(seconds=age)).isoformat()
        self.cache["account_observations"][broker] = dict(observedAt=stamp, lastSuccessAt=stamp, lastAttemptAt=stamp)
        self.cache["successful_account_brokers"].append(broker)
        row = dict(broker_id=broker, account="private-123", currency="KRW", broker_cash=0, broker_equity=0)
        self.cache["accounts"].append({**row, **changes})

    def view(self, broker="kis"):
        result = broker_readiness_view(self.state, now=self.now)
        self.assertNotIn("private", json.dumps(result))
        return next(row for row in result["brokers"] if row["broker_id"] == broker)

    def test_settings_alone_never_confirm_read_or_order(self):
        result = broker_readiness_view(self.state, now=self.now)
        self.assertEqual(12, result["account_revision"])
        self.assertIs(result["authority_granted"], False)
        self.assertIs(result["observation_only"], True)
        self.assertEqual(set(BROKER_IDS), {row["broker_id"] for row in result["brokers"]})
        for row in result["brokers"]:
            self.assertEqual("unknown", row["api"]["status"])
            self.assertEqual("unknown", row["balance"]["status"])
            self.assertNotEqual("verified", row["orders"]["status"])
        self.assertFalse(self.state.PROGRAM_LEDGER.path.exists())

    def test_valid_zero_distinct_currencies_and_no_side_effects(self):
        self.observe()
        self.observe(currency="USD", broker_cash=123456789)
        before = deepcopy(self.data)
        row = self.view()
        self.assertEqual("verified", row["api"]["status"])
        self.assertEqual("verified", row["balance"]["status"])
        self.assertIn("2건", row["balance"]["detail"])
        self.assertNotIn("123456789", str(row))
        self.assertEqual("attention", row["orders"]["status"])
        self.assertEqual(before, self.data)
        self.observe(currency=" usd ")
        self.assertEqual("중복 확인", self.view()["balance"]["label"])

    def test_freshness_is_per_broker_and_global_timestamp_never_repairs_it(self):
        self.observe(age=60)
        self.observe("upbit", age=60.01)
        self.observe("binance", age=-1)
        self.assertEqual("verified", self.view()["api"]["status"])
        self.assertEqual("기록 만료", self.view("upbit")["api"]["label"])
        self.assertEqual("unknown", self.view("binance")["api"]["status"])
        self.cache["account_observations"]["kis"]["lastAttemptAt"] = self.now.isoformat()
        self.assertEqual("unknown", self.view()["api"]["status"])
        self.cache["account_observations"].clear()
        self.assertEqual("unknown", self.view()["api"]["status"])

    def test_full_reconciliation_local_stamps_become_aware(self):
        self.observe()
        local = (self.now - timedelta(seconds=1)).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        self.cache["account_observations"]["kis"] = {"observedAt": local}
        self.assertEqual((self.now - timedelta(seconds=1)).isoformat(), self.view()["api"]["observed_at"])

    def test_missing_credentials_and_account_failure_clear_old_success_without_leaking_details(self):
        self.observe()
        self.observe("binance-futures")
        self.observe("binance")
        self.configs["kis"].status = "missing_credentials"
        self.cache["errors"] = [dict(scope="account", broker_id="binance-futures", detail="private-error")]
        self.assertEqual("blocked", self.view()["api"]["status"])
        self.assertEqual("unknown", self.view()["balance"]["status"])
        self.assertEqual("조회 실패", self.view("binance-futures")["api"]["label"])
        self.assertEqual("verified", self.view("binance")["balance"]["status"])

    def test_position_failure_does_not_fabricate_account_failure(self):
        self.observe()
        self.cache["errors"].append(dict(broker_id="kis", scope="position"))
        self.assertEqual("verified", self.view()["balance"]["status"])

    def test_cash_only_feed_is_not_verified_equity_even_if_the_numbers_match(self):
        for broker in ("kis", "upbit", "binance"):
            self.observe(broker, valuation_basis="cash_only", broker_cash=100, broker_equity=100)
            row = self.view(broker)
            self.assertEqual("verified", row["api"]["status"])
            self.assertEqual("현금만 확인", row["balance"]["label"])
            self.assertEqual("attention", row["balance"]["status"])
            self.assertNotEqual("verified", row["orders"]["status"])

    def test_toss_partial_buying_power_is_never_cash(self):
        power = dict(valuation_basis="buying_power_only", valuation_complete=False, broker_cash=None, broker_equity=None)
        self.observe("toss", buying_power=0, **power)
        self.assertEqual("주문가능액만", self.view("toss")["balance"]["label"])
        self.observe("toss", currency="USD", buying_power=None, **power)
        row = self.view("toss")
        self.assertEqual("verified", row["api"]["status"])
        self.assertEqual("일부 조회", row["balance"]["label"])
        self.assertEqual("attention", row["balance"]["status"])

    def test_invalid_or_partial_balance_is_not_confirmed(self):
        self.observe()
        for changes in [dict(currency=" "), dict(account=None), dict(broker_cash=False), dict(broker_cash="0"),
                        dict(broker_equity=float("nan")), dict(broker_cash=float("inf")), dict(valuation_complete=False)]:
            with self.subTest(changes=changes):
                self.cache["accounts"].clear()
                self.observe(**changes)
                self.assertNotEqual("verified", self.view()["balance"]["status"])

    def test_ordinary_dispatch_vetoes_do_not_grant_permission(self):
        self.observe()
        for key, value in dict(dry_run=True, mode="MONITOR", kill_switch=True, kill_switch_rearm_required=True,
                               new_entries_blocked=True, daily_loss_entries_blocked=True, operator_confirmed=False).items():
            with self.subTest(key=key), patch.dict(self.data, {key: value}):
                self.assertEqual("blocked", self.view()["orders"]["status"])
        self.state.real_orders_enabled = lambda: False
        self.assertEqual("blocked", self.view()["orders"]["status"])

    def test_active_pending_survives_missing_database_and_event_error_is_scoped(self):
        self.observe()
        self.data["orders"].append(dict(broker_id="kis", state="unknown", order_id="private-order"))
        self.data["execution_events"] = dict(errors=[dict(broker_id="kis", detail="private-error")])
        row = self.view()
        self.assertEqual("미해결 1건", row["unresolved"]["label"])
        self.assertIn("오류", row["fills"]["detail"])
        self.assertNotIn("오류", self.view("upbit")["fills"]["detail"])
        self.assertEqual("대조 필요", row["orders"]["label"])

    def test_account_switch_during_local_read_discards_report(self):
        def changed():
            self.data["account_configuration_revision"] += 1
            return True
        self.state.real_orders_enabled = changed
        with self.assertRaises(ValueError):
            self.view()

    def test_http_requires_authorization_and_exact_path_and_sanitizes_failures(self):
        from live_trader import server
        handler = object.__new__(server.LiveTraderHandler)
        handler.path = "/api/broker-readiness"
        handler.send_json = Mock()
        handler._authorize_functional_http = Mock(return_value=False)
        with patch.object(server, "state", self.state):
            handler.do_GET()
            handler._authorize_functional_http.assert_called_once_with(require_origin=False)
            handler.send_json.assert_not_called()
            handler._authorize_functional_http.return_value = True
            for suffix in ("?broker=kis", "?", "#private", ";x"):
                handler.path = "/api/broker-readiness" + suffix
                handler.do_GET()
                self.assertEqual(400, handler.send_json.call_args.kwargs["status"])
            handler.path = "/api/broker-readiness"
            handler.do_GET()
            self.assertEqual(5, len(handler.send_json.call_args.args[0]["brokers"]))
            self.state.real_orders_enabled = Mock(side_effect=ValueError("private-error"))
            handler.do_GET()
            self.assertEqual(503, handler.send_json.call_args.kwargs["status"])
            self.assertNotIn("private", str(handler.send_json.call_args))
