"""Exercise the report boundary with a real temporary ledger, no broker or credentials."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from live_trader.execution_streams import parse_binance_execution_report, parse_binance_futures_order_update
from live_trader.order_diagnostics import BROKERS, DiagnosticReports, HISTORY_LIMIT
from live_trader.program_ledger import ProgramLedger


class ReportTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ledger = ProgramLedger(Path(tmp.name) / "원장 1.sqlite3")
        self.data = {"account_configuration_revision": 11, "broker_reconciliation": {}, "execution_events": {}}
        self.reports = self.start()
        self.payload = {"broker_id": "binance"}

    def start(self):
        return DiagnosticReports(self.ledger, self.data, threading.RLock())

    def fill(self):
        order = dict(self.payload, order_id="local-private", broker_order_id="12345-private",
                     idempotency_key="client-private", qty="2", filled_quantity="2", notional="200",
                     side="BUY", symbol="BTCUSDT", state="filled", account="private-account",
                     reason="private-message", broker_response={"token": "private-token"})
        event = parse_binance_execution_report(
            {"e": "executionReport", "X": "FILLED", "i": order["broker_order_id"],
             "c": order["idempotency_key"], "s": order["symbol"], "S": "BUY",
             "t": "private-id", "l": "2", "L": "100", "n": "0.2", "N": "USDT"}
        )
        self.ledger.checkpoint_order_dispatch(order)
        self.ledger.record_execution_events([{**event, "raw": {**event, "token": "private-token"}}])

    def observe(self, age=8, cash=10000, identity="a"):
        source = dict(self.payload, account="private-account", currency="USDT")
        with self.ledger.connection() as conn:
            earlier = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            conn.execute("INSERT OR REPLACE INTO cash_balances VALUES(?,?,?,?,?,?)",
                         ("binance", source["account"], "USDT", 10000, earlier, "local"))
        stamp = (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat()
        self.data["broker_reconciliation"] = {
            "accounts": [dict(source, broker_cash=cash)], "positions": [], "errors": [],
            "successful_account_brokers": ["binance"], "successful_position_brokers": ["binance"],
            "account_observations": {"binance": {"observedAt": stamp}},
            "position_observations": {"binance": {"observedAt": stamp}},
            "account_review_scopes": {"binance": identity * 64},
        }

    def save(self, service=None, **args):
        result = (service or self.reports).request(dict(self.payload, **args), create=True)
        self.assertTrue(result["ok"], result)
        return result

    def join(self):
        with self.reports._queue_lock:
            worker = self.reports._worker
        if worker is not None:
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())

    def test_history_never_creates_database_or_generates_a_report(self):
        with patch.object(self.ledger, "diagnostic_rows", side_effect=AssertionError):
            for broker in BROKERS:
                result = self.reports.request({"broker_id": broker})
                self.assertEqual(result, {"ok": True, "history": [], "report_id": None, "report": None})
        self.assertFalse(self.reports.path.exists())

    def test_missing_data_is_not_a_zero_fill_or_a_pass(self):
        for broker in BROKERS:
            report = self.save(broker_id=broker)["report"]
            self.assertEqual(("review", [], None), (report["status"], report["order_rows"], report["fee_percent"]))
            self.assertEqual("review", report["restart"]["status"])
            self.assertTrue(report["warnings"])

    def test_saved_history_is_anonymous_unchanged_after_restart_and_isolated(self):
        self.fill()
        self.observe()
        state = deepcopy(self.data)
        original = hashlib.sha256(self.ledger.path.read_bytes()).digest()
        result = self.save(fee_percent="0.1")
        self.assertEqual(state, self.data)
        self.assertEqual(original, hashlib.sha256(self.ledger.path.read_bytes()).digest())
        self.assertEqual(result, self.start().request(self.payload))
        self.assertFalse(self.start().request({"broker_id": "kis", "report_id": result["report_id"]})["ok"])
        encoded = json.dumps(result)
        for forbidden in ("private", "BTCUSDT", "a" * 64, "baseline", "session", "idempotency", "event_id"):
            self.assertNotIn(forbidden, encoded)
        self.assertNotIn(b"private", self.reports.path.read_bytes())
        row, = result["report"]["order_rows"]
        self.assertEqual(("0.2", "0.2", "input", "USDT"),
                         (row["expected_fee"], row["actual_fee"], row["fee_basis"], row["expected_fee_currency"]))
        self.assertEqual("review", result["report"]["status"])  # Partial broker read coverage

    def test_short_history_is_per_broker_and_exact_selection_never_falls_back(self):
        other = self.save(broker_id="kis")
        ids = [self.save()["report_id"] for _ in range(HISTORY_LIMIT + 2)]
        self.assertEqual(ids[:1:-1], [x["report_id"] for x in self.reports.request(self.payload)["history"]])
        self.assertFalse(self.reports.request(dict(self.payload, report_id=ids[0]))["ok"])
        self.assertEqual(ids[2], self.reports.request(dict(self.payload, report_id=ids[2]))["report_id"])
        self.assertEqual(other, self.reports.request({"broker_id": "kis"}))

    def test_concurrent_saves_keep_independent_ids(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.save(), range(8)))
        self.assertEqual(8, len({x["report_id"] for x in results}))
        self.assertEqual(8, len(self.reports.request(self.payload)["history"]))

    def test_restart_compares_previous_process_not_earlier_clicks_or_stale_snapshots(self):
        self.observe(20)
        self.assertEqual("review", self.save()["report"]["restart"]["status"])
        self.observe(17)
        self.assertEqual("review", self.save()["report"]["restart"]["status"])
        later = self.start()
        self.observe(12)
        self.assertEqual("match", self.save(later)["report"]["restart"]["status"])
        self.observe(8, cash=9999)
        result = self.save(later)["report"]
        self.assertEqual("mismatch", result["restart"]["status"])
        self.assertEqual(("mismatch", "1"), (result["status"], result["balance_rows"][0]["delta"]))
        self.observe(120)
        self.assertEqual("review", self.save(later)["report"]["restart"]["status"])
        self.observe(6, cash=9999, identity="b")
        self.assertEqual("review", self.save(self.start())["report"]["restart"]["status"])

    def test_capture_does_not_cross_an_account_switch(self):
        def read(broker):
            self.data["account_configuration_revision"] += 1
            return {}
        with patch.object(self.ledger, "diagnostic_rows", side_effect=read):
            self.assertFalse(self.reports.request(self.payload, create=True)["ok"])
        self.assertFalse(self.reports.path.exists())

    def test_monitor_coalesces_first_snapshot_but_includes_new_events(self):
        self.reports.schedule([], set(), 11)
        self.assertFalse(self.reports.path.exists())
        self.reports.schedule([self.payload], set(), 11)
        self.join()
        self.observe()
        for _ in range(2):
            self.reports.schedule([], {"binance"}, 11)
            self.join()
        self.reports.schedule([self.payload, self.payload], {"binance"}, 11)
        self.join()
        result = self.reports.request(self.payload)
        self.assertEqual(["automatic"] * 3, [r["source"] for r in result["history"]])
        self.data["account_configuration_revision"] += 1
        self.reports.schedule([], {"binance"}, 12)
        self.join()
        self.assertEqual(4, len(self.reports.request(self.payload)["history"]))

    def test_missing_ledger_or_corrupt_record_returns_no_report_or_raw_diagnostics(self):
        self.save()
        with closing(sqlite3.connect(self.reports.path)) as conn, conn:
            conn.execute("UPDATE reports SET body=?", ('{"account":"private"}',))
        result = self.reports.request(self.payload)
        self.assertFalse(result["ok"])
        self.assertNotIn("private", str(result))
        self.ledger.path = self.ledger.path.with_name("not-present.sqlite3")
        self.assertFalse(self.reports.request(self.payload, create=True)["ok"])
        self.assertFalse(self.ledger.path.exists())

    def test_bad_requests_are_rejected_before_storage(self):
        for invalid in [None, [], {}, {"broker_id": []}, {"broker_id": "all"},
                        dict(self.payload, path="secret"), dict(self.payload, report_id="0" * 32),
                        *[dict(self.payload, fee_percent=x) for x in ("", "1e1", "101", None, False, 0)]]:
            with self.subTest(invalid=invalid):
                self.assertFalse(self.reports.request(invalid, create=True)["ok"])
        for bad_id in ("", "0", "0"*33, None, False, []):
            self.assertFalse(self.reports.request(dict(self.payload, report_id=bad_id))["ok"])
        self.assertFalse(self.reports.path.exists())

    def test_history_limit_cannot_produce_an_unqualified_match(self):
        self.fill()
        with self.ledger.connection() as conn:
            conn.executemany("""INSERT INTO order_dispatch_journal VALUES(?,?,?,?,?,?,?,?)""",
                             [(str(i), str(i), "binance", "", "unknown", "", "2000", "{}") for i in range(200)])
        report = self.save()["report"]
        self.assertEqual(200, len(report["order_rows"]))
        self.assertTrue(all(row["status"] == "review" for row in report["order_rows"]))
        self.assertIn("200", report["warnings"][0])

    def test_missing_fee_and_explicit_zero_are_different_in_each_parser(self):
        for value, observed in (("0", True), (0, True), (None, False), ("NaN", False),
                                ("invalid", False), ("1e-500", False)):
            raw = {"n": value, "N": "BNB", "s": "BTCUSDT", "i": "1"}
            for event in (parse_binance_execution_report({**raw, "e": "executionReport"}),
                          parse_binance_futures_order_update({"e": "ORDER_TRADE_UPDATE", "o": raw})):
                self.assertIs(event["actual_fee_observed"], observed)
                self.assertEqual(event["fee_currency"], "BNB")

    def test_domestic_partial_then_cancel_compares_composite_key_and_missing_orders(self):
        from live_trader.brokers import _kis_truth_events
        from trading_runtime.broker_execution import normalize_broker_execution

        stamp = datetime.now(timezone.utc).isoformat()
        local = {"broker_id": "kis", "broker_order_id": "0000000012",
                 "order_date": "20261215", "organization_no": "00022",
                 "order_time": "102300", "broker_order_key": "20261215:00022:0000000012",
                 "state": "canceled", "occurred_at": stamp, "symbol": "005930", "side": "BUY",
                 "qty": "3", "notional": "9,000", "requested_quantity": "3",
                 "filled_quantity": "2", "remaining_quantity": "0", "canceled_quantity": "1",
                 "rejected_quantity": "0", "average_fill_price": "3000"}
        self.ledger.checkpoint_order_dispatch(dict(local, idempotency_key="private", order_id="private"))
        events = []
        for wire in _kis_truth_events(local):
            event = normalize_broker_execution("kis", wire)
            events.append(dict(event_id=event.event_id, broker_id="kis", order_id=event.client_order_id,
                               broker_order_id=event.broker_order_id, symbol=event.symbol, side=wire["side"],
                               state=event.status, quantity=event.filled_quantity, price=event.fill_price,
                               fee=event.fee, occurred_at=event.occurred_at, raw=event.raw))
        self.ledger.record_execution_events(events)
        current = dict(complete=True, fresh=True, observedAt=stamp, orders=[local])
        self.data["broker_order_truth"] = {"kis": current}
        output = self.save(broker_id="kis", fee_percent="0.1")
        row, = output["report"]["order_rows"]
        self.assertEqual(("confirmed", "2", "1", "6000", "6", None),
                         tuple(row[k] for k in ("cancel_status", "filled_quantity", "remaining_quantity",
                                               "filled_amount", "expected_fee", "actual_fee")))
        # Same ODNO at a different branch is not the same order. A withheld
        # duplicate cannot disappear from the list of issues.
        current.update(ambiguousBrokerOrderIds=["0000000012"],
                       orders=[dict(local, organization_no="00333", broker_order_key="20261215:00333:0000000012")])
        report = self.save(broker_id="kis")["report"]
        self.assertIn("연결되지 않은 기록이 1건", str(report["warnings"]))
        self.assertIn("중복", str(report["warnings"]))
        self.assertIn("조회 기간", str(report["order_rows"][0]["issues"]))
        for text in ["private", "005930", "0000000012", "00333"]:
            self.assertNotIn(text, json.dumps(report))

    def test_routes_require_session_and_exact_broker_payload(self):
        from live_trader import server
        handler = object.__new__(server.LiveTraderHandler)
        handler.path = "/api/order-diagnostics?broker_id=binance"
        handler.send_json = Mock()
        handler._authorize_functional_http = Mock(return_value=False)
        handler.read_json = Mock(return_value=self.payload)
        with patch.object(server.state, "ORDER_DIAGNOSTICS", self.reports):
            handler.do_GET()
            handler.path = "/api/order-diagnostics"
            handler.do_POST()
            handler.send_json.assert_not_called()
            handler.read_json.assert_not_called()
            handler._authorize_functional_http.return_value = True
            handler.path = "/api/order-diagnostics?broker_id=kis&broker_id=binance"
            handler.do_GET()
            self.assertFalse(handler.send_json.call_args.args[0]["ok"])
            handler.do_POST()
            self.assertFalse(handler.send_json.call_args.args[0]["ok"])
            handler.path = "/api/order-diagnostics"
            handler.do_POST()
            saved = handler.send_json.call_args.args[0]
            self.assertTrue(saved["ok"])
            handler.path += "?broker_id=binance&report_id=" + saved["report_id"]
            handler.do_GET()
            self.assertEqual(saved, handler.send_json.call_args.args[0])
