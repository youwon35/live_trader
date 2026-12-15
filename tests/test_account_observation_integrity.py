"""Synthetic cash observations only. A failed read must never become a zero deposit."""
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from live_trader import state
from live_trader.account_risk import broker_account_risk, load_account_risk_budget, update_account_risk_budget
from live_trader.program_ledger import ProgramLedger


class ObservationIntegrityTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "risk.json"
        self.ledger = ProgramLedger(Path(temp.name) / "ledger.db")
        self.now = datetime(2026, 5, 7, 9, tzinfo=timezone.utc)
        self.krw = dict(broker_id="kis", account="demo", currency="KRW", broker_cash=10, broker_equity=100)
        self.usd = dict(self.krw, currency="USD", broker_cash=7, broker_equity=9)

    def risk(self, currency="KRW", offset=1):
        return broker_account_risk(load_account_risk_budget(self.path), "kis",
                                   currency=currency, now_epoch=self.now.timestamp() + offset)

    def test_incomplete_observation_does_not_create_a_loss_or_reuse_previous_cash(self):
        update_account_risk_budget(self.path, [self.krw, self.usd], now=self.now)
        for patch_row in [dict(broker_equity=None), dict(valuation_complete=False),
                          dict(broker_cash=None), dict(broker_cash=True), dict(broker_cash=float("nan"))]:
            with self.subTest(patch_row=patch_row):
                update_account_risk_budget(self.path, [{**self.krw, **patch_row}], now=self.now)
                self.assertFalse(self.risk()["fresh"])
                self.assertTrue(self.risk("USD")["fresh"])
                update_account_risk_budget(self.path, [dict(self.krw, broker_equity=99)], now=self.now)
                self.assertEqual(-1, self.risk()["minimum_daily_pnl_pct"])
                self.assertTrue(self.risk()["fresh"])

    def test_duplicate_currency_or_missing_selection_or_future_timestamp_cannot_pick_a_budget(self):
        update_account_risk_budget(self.path, [self.krw, self.usd], now=self.now)
        self.assertFalse(self.risk("")["fresh"])
        self.assertFalse(self.risk(offset=-1)["fresh"])
        update_account_risk_budget(self.path, [self.krw, dict(self.krw, currency=" krw ", broker_cash=500)], now=self.now)
        self.assertFalse(self.risk()["fresh"])
        self.assertTrue(self.risk("USD")["fresh"])

    def test_auth_failure_and_empty_response_revoke_only_the_affected_budget_even_after_restart(self):
        for failure in (True, False):
            with self.subTest(failure=failure), patch.object(state, "ACCOUNT_RISK_BUDGET_PATH", self.path), \
                    patch.object(state, "account_observation_scopes", return_value={"kis":"a","upbit":"b"}), \
                    patch.dict(state.STATE, {"broker_reconciliation": {}, "account_risk": {}}):
                other = dict(self.krw, broker_id="upbit")
                state.refresh_account_risk_budget([self.krw, other])
                state.merge_broker_reconciliation_cache([], [], set() if failure else {"kis"},
                    [{"broker_id":"kis", "detail":"expired"}] if failure else [])
                cache = load_account_risk_budget(self.path, account_scopes={"kis":"a","upbit":"b"})
                self.assertFalse(broker_account_risk(cache, "kis")["fresh"])
                self.assertTrue(broker_account_risk(cache, "upbit")["fresh"])
                state.refresh_account_risk_budget([dict(self.krw, broker_equity=101)])
                self.assertTrue(broker_account_risk(state.STATE["account_risk"], "kis")["fresh"])

    def test_invalid_cash_does_not_replace_ledger_or_turn_into_zero(self):
        self.ledger.replace_cash_rows([self.krw, self.usd], "old")
        original = self.ledger.cash_rows()
        for edit in (None, True, float("inf"), "bad"):
            invalid = dict(self.krw, broker_cash=edit)
            for action in (lambda: self.ledger.replace_cash_rows([invalid], "new"),
                           lambda: self.ledger.sync_cash_rows([invalid], ["kis"], "new"),
                           lambda: self.ledger.seed_from_broker_snapshot([invalid], [])):
                with self.subTest(edit=edit), self.assertRaises(ValueError):
                    action()
                self.assertEqual(original, self.ledger.cash_rows())
        with self.assertRaises(ValueError):
            self.ledger.seed_from_broker_snapshot([self.krw, dict(self.krw, currency="krw")], [])
        self.ledger.seed_from_broker_snapshot([dict(self.krw, broker_cash=0), self.usd], [])
        self.assertEqual({"KRW": 0, "USD": 7}, {r["currency"]:r["cash"] for r in self.ledger.cash_rows()})

    def test_cash_only_is_not_a_portfolio_drawdown_and_locked_cash_is_not_spendable(self):
        update_account_risk_budget(self.path, [dict(self.krw, available_cash=8)], now=self.now)
        self.assertEqual(8, self.risk()["available_cash"])
        update_account_risk_budget(self.path, [dict(self.krw, valuation_basis="cash_only", broker_equity=10)], now=self.now)
        self.assertFalse(self.risk()["fresh"])
        update_account_risk_budget(self.path, [self.krw], now=self.now)
        self.assertEqual(0, self.risk()["minimum_daily_pnl_pct"])

    def test_unconfigured_broker_and_power_only_do_not_block_a_separate_valid_baseline(self):
        cache = dict(accounts=[self.krw, dict(broker_id="toss", valuation_basis="buying_power_only")],
                     positions=[], errors=[dict(broker_id="upbit")])
        with patch.dict(state.STATE, {"broker_reconciliation": cache, "program_ledger": {}}), \
                patch.object(state, "broker_readiness", return_value=[]), patch.object(state, "append_audit"), \
                patch.object(state, "PROGRAM_LEDGER", self.ledger), patch.object(state, "snapshot", return_value={}), \
                patch.object(state, "reconciliation_snapshot", return_value={}):
            self.assertTrue(state.seed_program_ledger_from_broker_snapshot(False)["ok"])
            self.assertEqual(["kis"], [row["broker_id"] for row in self.ledger.cash_rows()])

    def test_incomplete_positions_never_replace_valid_cash_or_positions(self):
        position = dict(broker_id="kis", symbol="ABC", broker_qty=2)
        self.ledger.seed_from_broker_snapshot([self.krw], [position])
        for rows in ([dict(position, broker_qty=None)], [dict(position, symbol="")], [position, position]):
            with self.assertRaises(ValueError):
                self.ledger.seed_from_broker_snapshot([self.usd], rows)
            self.assertEqual("KRW", self.ledger.cash_rows()[0]["currency"])
            self.assertEqual(2, self.ledger.position_rows()[0]["quantity"])

    def test_missing_values_are_distinct_from_observed_zero_in_poll_digest(self):
        digest = state.stable_broker_snapshot_digest
        for field in ("broker_cash", "broker_equity"):
            self.assertNotEqual(digest("kis", [{**self.krw, field: None}], []),
                                digest("kis", [{**self.krw, field: 0}], []))
        self.assertNotEqual(digest("kis", [], [{"broker_value":None}]),
                            digest("kis", [], [{"broker_value":0}]))

    def test_report_does_not_substitute_cash_for_total_or_seed_failed_read(self):
        row = dict(self.krw)
        del row["broker_equity"]
        cache = dict(accounts=[row], positions=[], errors=[])
        with patch.dict(state.STATE, {"broker_reconciliation": cache}), patch.object(state, "PROGRAM_LEDGER", self.ledger), \
                patch.object(state, "snapshot", return_value={}):
            current = next(r for r in state.account_reconciliation_rows() if r["broker_id"] == "kis")
            self.assertIsNone(current["broker_equity_value"])
            self.ledger.replace_cash_rows([self.usd], "previous")
            cache["accounts"] = [dict(self.krw, broker_cash=None)]
            self.assertFalse(state.seed_program_ledger_from_broker_snapshot(False)["ok"])
            cache["accounts"] = [self.krw]
            cache["errors"] = [dict(broker_id="upbit", scope="snapshot")]
            self.assertFalse(state.seed_program_ledger_from_broker_snapshot(False)["ok"])
            self.assertEqual("USD", self.ledger.cash_rows()[0]["currency"])
