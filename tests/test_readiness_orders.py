"""Synthetic SQLite and cached records only. No broker settings or runtime state."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

from live_trader.program_ledger import ProgramLedger
from live_trader.readiness_orders import build_readiness_orders
from live_trader.status_observation import BROKER_IDS


class ReadinessOrderTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "모의 원장 #1.db"
        self.ledger = ProgramLedger(self.path)
        self.now = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
        self.at = (self.now - timedelta(seconds=10)).isoformat()

    def view(self, broker="binance", **kwargs):
        return build_readiness_orders(self.ledger, now=self.now, **kwargs)[broker]

    def order(self, **changes):
        order = dict(broker_id="binance", order_id="secret-local", idempotency_key="secret-client",
                     broker_order_id="secret-remote", symbol="BTCUSDT", state="filled", side="BUY",
                     created_at=self.at, qty=2, filled_quantity=2, notional=200, expected_fee="0.2",
                     account="secret-account", dry_run=False)
        order.update(changes)
        self.ledger.checkpoint_order_dispatch(order)
        return order

    def event(self, **changes):
        item = dict(broker_id="binance", order_id="secret-client", event_id="secret-event",
                    broker_order_id="secret-remote", symbol="BTCUSDT", state="FILLED", side="BUY",
                    occurred_at=self.at, quantity=2, price=100, fee="0.2", fee_currency="USDT",
                    account="secret-account")
        item.update(changes)
        self.ledger.record_execution_events([item])

    def test_missing_or_unreadable_ledger_makes_no_database_or_accounts(self):
        path = self.path.with_name("absent.db")
        self.ledger = SimpleNamespace(path=path)
        for exists in (False, True):
            if exists:
                path.write_bytes(b"not sqlite")
            metrics = build_readiness_orders(self.ledger)
            self.assertEqual(set(metrics), set(BROKER_IDS))
            self.assertEqual({"unknown"}, {m["status"] for row in metrics.values() for m in row.values()})
            self.assertEqual(exists, path.exists())

    def test_empty_is_unknown_not_order_ready(self):
        self.assertEqual({"unknown"}, {v["status"] for v in self.view().values()})

    def test_matches_are_anonymous_and_read_only(self):
        self.order()
        self.event()
        before = self.path.read_bytes()
        data = self.view()
        self.assertEqual(before, self.path.read_bytes())
        self.assertEqual({"verified"}, {v["status"] for v in data.values()})
        self.assertEqual(self.at, data["fills"]["observed_at"])
        self.assertIn("원장", data["unresolved"]["label"])
        self.assertIn("기록", data["fills"]["label"])
        for word in ("secret", "BTCUSDT", "200", "0.2", "주문 가능"):
            self.assertNotIn(word, json.dumps(data, ensure_ascii=False))
        self.assertTrue(all(v["status"] == "unknown" for v in self.view("binance-futures").values()))
        self.assertEqual([self.path], list(self.path.parent.iterdir()))

    def test_nonterminal_entries_older_than_history_are_retained_and_deduplicated(self):
        pending = self.order(state="unknown", updated_at="2000-01-01", queue_state="completed")
        with self.ledger.connection() as db:
            db.executemany("INSERT INTO order_dispatch_journal VALUES(?,?,?,?,?,?,?,?)",
                           [(str(i), "dispatch"+str(i), "binance", "", "rejected", self.at, self.at, "{}")
                            for i in range(250)])
        active = [pending, dict(pending, order_id="second", state="cancel_pending")]
        result = self.view(active_orders=active)
        self.assertEqual(result["unresolved"]["status"], "attention")
        self.assertIn("2건", result["unresolved"]["label"])
        self.assertIn("200건", result["fills"]["detail"])

    def test_dry_run_paper_and_dry_execution_excluded(self):
        self.order(dry_run=True, state="unknown")
        self.order(order_id="paper", idempotency_key="paper-client", mode="PAPER")
        self.event(dry_run=True)
        result = self.view(active_orders=[dict(broker_id="binance", state="dry_run")])
        self.assertTrue(all(row["status"] == "unknown" for row in result.values()))

    def test_unreadable_storage_still_warns_about_active_orders(self):
        self.ledger = None
        metric = self.view(active_orders=[{"broker_id": "binance", "state": "unknown_cancel_result"}])
        self.assertEqual(metric["unresolved"]["status"], "attention")

    def test_partial_order_does_not_become_a_verified_fill(self):
        self.order(state="partially_filled", filled_quantity=1)
        self.event(quantity=1, state="partially_filled")
        self.assertTrue(all(r["status"] == "attention" for r in self.view().values()))

    def test_missing_ledger_keeps_recent_domestic_pending_observations(self):
        self.ledger = None
        key = dict(broker_id="kis", broker_order_id="101", order_date="20261215", organization_no="001")
        truth = dict(complete=True, fresh=True, observedAt=self.at, orders=[dict(key, state="accepted")])
        row = self.view("kis", kis_truth=truth)
        self.assertEqual("미해결 1건", row["unresolved"]["label"])
        self.assertEqual("unknown", row["fills"]["status"])
        self.assertEqual("unknown", self.view("kis", kis_truth={"orders": 42})["unresolved"]["status"])

    def test_displayed_fee_difference_agrees_with_detail_report_roundoff(self):
        self.order(expected_fee="0.20000000000000001")
        self.event()
        self.assertEqual("verified", self.view()["fees"]["status"])

    def test_fee_mismatch_and_currency_conflict(self):
        self.order()
        self.event(fee=1)
        self.assertIn("차이 1건", self.view()["fees"]["label"])
        self.event(fee_currency="BNB")
        self.assertNotEqual("verified", self.view()["fees"]["status"])
        self.event(fee=0, actual_fee_observed=False)
        self.assertEqual("unknown", self.view()["fees"]["status"])

    def test_zero_fee_is_valid_only_with_evidence(self):
        self.order(expected_fee=0)
        self.event(fee=0, actual_fee_observed=True)
        self.assertEqual("verified", self.view()["fees"]["status"])

    def test_aged_invalid_and_future_timestamps_do_not_verify(self):
        self.order(created_at=(self.now - timedelta(days=2)).isoformat())
        for value in ((self.now - timedelta(days=1)).isoformat(), (self.now + timedelta(seconds=1)).isoformat(),
                      "tomorrow", ""):
            with self.subTest(value=value):
                self.event(occurred_at=value)
                report = self.view()
                self.assertNotEqual(report["fees"]["status"], "verified")
                self.assertNotEqual(report["fills"]["status"], "verified")

    def test_ambiguous_or_cross_account_fill_never_verified(self):
        self.order()
        self.event(account="other")
        self.assertNotEqual("verified", self.view()["fills"]["status"])
        self.order(order_id="another", idempotency_key="another-id")
        self.event()
        self.assertNotEqual("verified", self.view()["fills"]["status"])

    def test_kis_newer_than_window_counts_only_additional_composite_keys(self):
        key = {"broker_id":"kis", "broker_order_id":"101", "order_date":"20261215", "organization_no":"001"}
        self.order(**key, state="cancel_pending")
        truth = dict(fresh=True, complete=True, observedAt=self.at,
                     orders=[dict(key, state="accepted"), dict(key, state="partially_filled", organization_no="002")])
        result = self.view("kis", kis_truth=truth)
        self.assertIn("2건", result["unresolved"]["label"])
        stale = self.view("kis", kis_truth=dict(truth, fresh=False))
        self.assertIn("1건", stale["unresolved"]["label"])
        self.assertIn("오래", stale["unresolved"]["detail"])

    def test_active_order_id_missing_or_malformed_stays_pending(self):
        report = self.view(active_orders=[{"broker_id": "binance", "order_id": [], "state":"unknown"},
                                          {"broker_id":"binance","order_id":{"id":3},"state":"cancel_pending"}])
        self.assertIn("2건", report["unresolved"]["label"])

    def test_corrupt_event_does_not_hide_pending_order(self):
        self.order(state="unknown")
        self.event()
        with self.ledger.connection() as db:
            db.execute("UPDATE execution_events SET raw_json='malformed'")
        self.assertIn("1건", self.view()["unresolved"]["label"])
        self.assertNotEqual("verified", self.view()["fees"]["status"])

    def test_old_execution_outside_window_cannot_certify_complete_history(self):
        self.order()
        self.event()
        self.ledger.record_execution_events([
            {"event_id": str(i), "broker_id": "binance", "occurred_at": "2024-01-01T09:00:00Z",
             "state": "account_snapshot"} for i in range(500)])
        result = self.view()
        self.assertEqual("attention", result["fills"]["status"])
        self.assertIn("500건", result["fees"]["detail"])

    def test_functional_execution_is_not_regular_execution_evidence(self):
        self.order(execution_purpose="FUNCTIONAL_TEST")
        self.event()
        self.assertIn("기능 시험", self.view()["fills"]["detail"])
        self.assertEqual("attention", self.view()["fees"]["status"])

    def test_ambiguous_broker_order_is_never_reported_as_clear(self):
        self.order(broker_id="kis", state="rejected")
        truth = dict(fresh=True, complete=True, observedAt=self.at, orders=[],
                     ambiguousBrokerOrderIds=["secret-order"])
        result = self.view("kis", kis_truth=truth)
        self.assertNotEqual(result["unresolved"]["status"], "verified")
        self.assertIn("중복", result["unresolved"]["detail"])
        self.assertNotIn("secret", json.dumps(result))
