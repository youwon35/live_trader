"""Temporary diagnostic storage only. No exchange credentials or real orders."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from live_trader.order_diagnostics import DiagnosticReports
from live_trader.program_ledger import ProgramLedger
from live_trader.verification_history import parameters, read_page, append_changes


class HistoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ledger = ProgramLedger(Path(temp.name) / "모의 #1.db")
        self.state = dict(account_configuration_revision=7, execution_events={}, broker_reconciliation={})
        self.reports = self.start()
        self.broker = "binance"
        self.at = (datetime.now(timezone.utc) - timedelta(seconds=20)).isoformat()
        self.order = dict(broker_id=self.broker, order_id="private-order", idempotency_key="private-key",
                          broker_order_id="private-ticket", mode="SMALL_LIVE", dry_run=False,
                          account="private-account", symbol="BTCUSDT", side="BUY", state="filled",
                          qty=2, filled_quantity=2, notional=200, expected_fee="0.2",
                          created_at="12:34:56", created_at_utc=self.at)
        self.ledger.checkpoint_order_dispatch(self.order)

    def start(self):
        return DiagnosticReports(self.ledger, self.state, threading.RLock())

    def event(self):
        self.ledger.record_execution_events([dict(
            broker_id=self.broker, order_id="private-key", event_id="private-event",
            broker_order_id="private-ticket", symbol="BTCUSDT", side="BUY", state="filled",
            occurred_at=(datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),
            quantity=2, price=100, fee="0.2", fee_currency="USDT",
            account="private-account", raw={"token": "private-secret"},
        )])

    def save(self):
        return self.reports._save(self.broker)

    def page(self, *args, **kwargs):
        return read_page(self.reports, self.broker, *args, **kwargs)

    def schedule(self, events=(), snapshots=(), dispatch=None):
        self.reports.schedule(events, set(snapshots), 7, dispatch_broker=dispatch)
        with self.reports._queue_lock:
            worker = self.reports._worker
        if worker:
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())

    def test_missing_and_pre_upgrade_store_are_read_only(self):
        self.assertEqual([], self.page()["entries"])
        self.assertFalse(self.reports.path.exists())
        with closing(sqlite3.connect(self.reports.path)) as conn, conn:
            conn.execute("CREATE TABLE legacy (v TEXT)")
        before = self.reports.path.read_bytes()
        self.assertEqual([], self.page()["entries"])
        self.assertEqual(before, self.reports.path.read_bytes())
        self.save()
        self.assertEqual(1, len(self.page()["entries"]))

    def test_stable_anonymous_changes_manual_and_automatic_survive_restart(self):
        self.schedule(dispatch=self.broker)
        first, = self.page()["entries"]
        self.assertEqual(self.at, first["ordered_at"])
        self.assertEqual("automatic", first["source"])
        self.assertNotEqual("verified", first["fill"]["status"])
        self.save()
        self.assertEqual([first], self.page()["entries"])
        self.event()
        self.save()
        old = self.reports.path.read_bytes()
        page = read_page(self.start(), self.broker)
        self.assertEqual(old, self.reports.path.read_bytes())
        latest, earlier = page["entries"]
        self.assertEqual("manual", latest["source"])
        self.assertEqual(first, earlier)
        self.assertEqual(first["order_ref"], latest["order_ref"])
        self.assertEqual("verified", latest["fill"]["status"])
        self.assertEqual("verified", latest["fee"]["status"])
        self.assertEqual("unknown", latest["settlement"]["status"])
        self.assertFalse(page["authority_granted"])
        self.assertTrue(page["observation_only"])
        self.assertEqual(7, page["account_revision"])
        for text in ("private", "order_key", "BTCUSDT", "token", "idempotency"):
            self.assertNotIn(text, json.dumps(page))
        self.assertNotIn(b"private", old)
        self.assertEqual([], read_page(self.reports, "binance-futures", ref=latest["order_ref"])["entries"])

    def test_after_a_completed_snapshot_a_new_fill_gets_one_followup_balance_read(self):
        self.schedule(snapshots=[self.broker])
        self.event()
        self.schedule(events=[{"broker_id": self.broker}])
        self.assertEqual("잔고 미확인", self.page()["entries"][0]["balance"]["label"])
        stamp = datetime.now(timezone.utc).isoformat()
        self.state["broker_reconciliation"] = {
            "errors": [], "positions": [],
            "successful_account_brokers": [self.broker], "account_observations": {self.broker: {"observedAt": stamp}},
            "accounts": [dict(broker_id=self.broker, account="private-account", currency="USDT", broker_cash=100)],
        }
        with self.ledger.connection() as db:
            db.execute("INSERT OR REPLACE INTO cash_balances VALUES(?,?,?,?,?,?)",
                       (self.broker, "private-account", "USDT", 100, self.at, "local"))
        with patch.object(self.reports, "_save", wraps=self.reports._save) as saved:
            for _ in range(3):
                self.schedule(snapshots=[self.broker])
            self.assertEqual(1, saved.call_count)
        row = self.page()["entries"][0]
        self.assertEqual("잔고 대조", row["balance"]["label"])
        self.assertEqual("attention", row["balance"]["status"])

    def test_checkpoint_does_not_move_when_report_row_numbers_change(self):
        self.save()
        row, = self.page()["entries"]
        self.ledger.checkpoint_order_dispatch(dict(self.order, order_id="other", idempotency_key="other",
                                                   broker_order_id="other", account="second"))
        self.save()
        self.assertEqual(2, len(self.page()["entries"]))
        self.assertEqual([row], self.page(ref=row["order_ref"])["entries"])

    def test_retention_is_independent_of_last_twenty_reports_and_pagination_stable(self):
        with patch("live_trader.verification_history.KEEP", 24):
            for i in range(26):
                self.order["state"] = "rejected" if i % 2 else "acknowledged"
                self.assertTrue(self.ledger.update_order_dispatch(self.order))
                self.save()
        first = self.page()
        self.assertEqual(20, len(first["entries"]))
        self.assertEqual(first["next_before"], first["entries"][-1]["seq"])
        earlier = self.page(before=first["next_before"])
        self.assertEqual(4, len(earlier["entries"]))
        self.assertIsNone(earlier["next_before"])
        all_rows = first["entries"] + earlier["entries"]
        self.assertEqual(1, len({row["order_ref"] for row in all_rows}))
        self.assertEqual(24, len({row["seq"] for row in all_rows}))
        self.assertEqual(20, len(self.reports.request({"broker_id": self.broker})["history"]))

    def test_switch_during_write_rolls_back_report_and_history(self):
        def changed(*args):
            append_changes(*args)
            self.state["account_configuration_revision"] += 1
        self.save()
        old = self.page()["entries"]
        self.event()
        with patch("live_trader.order_diagnostics.append_changes", side_effect=changed):
            with self.assertRaises(ValueError):
                self.save()
        self.assertEqual(old, self.page()["entries"])
        self.assertEqual(1, len(self.reports.request({"broker_id": self.broker})["history"]))

    def test_simulated_orders_are_excluded_from_history(self):
        self.ledger.update_order_dispatch(dict(self.order, dry_run=True))
        self.save()
        self.assertEqual([], self.page()["entries"])

    def test_strict_query_filter_and_invalid_cursors(self):
        for query in ({}, {"broker_id": ["other"]}, {"broker_id": ["kis", "kis"]},
                      {"broker_id": ["kis"], "extra": ["value"]}, {"broker_id": ["kis"], "order_ref": ["ABC"]}):
            with self.assertRaises(ValueError):
                parameters(query)
        for before in ("", "0", "-1", "1.0", " 1", "9007199254740992"):
            with self.assertRaises(ValueError):
                parameters({"broker_id": ["kis"], "before": [before]})
        self.assertEqual(("kis", 100, "0123456789ab"), parameters(
            {"broker_id": ["kis"], "before": ["100"], "order_ref": ["0123456789ab"]}))

    def test_authenticated_get_and_tampered_store_fail_without_account_or_order_leak(self):
        from live_trader import server
        self.save()
        handler = object.__new__(server.LiveTraderHandler)
        handler.send_json = Mock()
        handler._authorize_functional_http = Mock(return_value=False)
        path = "/api/verification-history?broker_id=binance"
        handler.path = path
        with patch.object(server.state, "ORDER_DIAGNOSTICS", self.reports):
            handler.do_GET()
            handler._authorize_functional_http.assert_called_once_with(require_origin=False)
            handler.send_json.assert_not_called()
            handler._authorize_functional_http.return_value = True
            for suffix in ("&broker_id=kis", "&order_ref=bogus", "&before=0", "#", ";", "&raw=1", "&"):
                handler.path = path + suffix
                handler.do_GET()
                self.assertEqual(400, handler.send_json.call_args.kwargs["status"])
            handler.path = path
            handler.do_GET()
            self.assertEqual(self.page(), handler.send_json.call_args.args[0])
            with closing(sqlite3.connect(self.reports.path)) as db, db:
                db.execute("UPDATE verification_changes SET body='private-corrupt'")
            handler.do_GET()
            self.assertEqual(503, handler.send_json.call_args.kwargs["status"])
            self.assertNotIn("private", str(handler.send_json.call_args))
