"""Concurrency checks with independent SQLite connections and a fake transport."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from live_trader import brokers
from live_trader.order_coordination import LiveOrderCoordination
from trading_runtime.order_coordination import CoordinationError, OrderCoordinator, SubmissionBlocked


class OrderHaltRaceTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {"LOCALAPPDATA": str(root), "BINANCE_API_KEY": "fixture-key"}))
        self.enterContext(patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("offline")))
        self.orders = OrderCoordinator(root / "orders.sqlite3")
        self.control = OrderCoordinator(self.orders.path)
        self.live = LiveOrderCoordination(self.orders)
        self.owner = "live-short:race"
        self.rejection = {"ok": False, "statusCode": 400, "json": {"code": -1021}}
        self.ack = {"ok": True, "statusCode": 200, "json": {"status": "NEW", "orderId": 73}}

    def funds(self, _):
        return {"currency": "USDT", "available": "100", "required": "10.1", "observedAt": time.time()}

    def dispatch(self, submit, reader=None, key="test-1"):
        return self.live.dispatch(owner_id=self.owner, route="binance", submit=submit,
            intent={"broker_id": "binance", "symbol": "BTCUSDT", "side": "BUY",
                    "quantity": "1", "price": "10", "identifier": key},
            funds_reader=reader or self.funds)

    def change(self, resume=True):
        stopped = self.control.set_order_halt(halted=True, actor="hub_center")
        if resume:
            self.control.set_order_halt(halted=False, actor="live_trader", expected_revision=stopped["revision"])

    def test_stop_then_resume_during_funds_read_invalidates_old_request(self):
        entered, ready = Event(), Event()
        send = Mock(return_value=self.ack)

        def delayed(intent):
            entered.set()
            self.assertTrue(ready.wait(8))
            return self.funds(intent)

        with ThreadPoolExecutor(max_workers=1) as pool:
            work = pool.submit(self.dispatch, send, delayed)
            try:
                self.assertTrue(entered.wait(8))
                self.change()
            finally:
                ready.set()
            with self.assertRaisesRegex(SubmissionBlocked, "HALT_REVISION_CHANGED"):
                work.result(timeout=8)
        send.assert_not_called()
        aborted = self.orders.find_intent(owner_id=self.owner, intent_key="test-1")
        self.assertEqual("CANCELLED_BEFORE_SUBMIT", aborted["state"])
        self.assertTrue(aborted["reconciled"])
        self.dispatch(send, key="fresh")
        send.assert_called_once()

    def test_inflight_response_preserved_but_next_request_stops(self):
        def admitted():
            self.change(resume=False)
            return self.ack
        self.assertEqual(self.ack, self.dispatch(admitted))
        self.assertEqual("ACKNOWLEDGED", self.orders.find_intent(owner_id=self.owner, intent_key="test-1")["state"])
        with self.assertRaisesRegex(CoordinationError, "NEW_ORDERS_HALTED"):
            self.dispatch(lambda: self.fail("second send"), key="next")

    def test_retry_blocked_if_halt_during_time_sync_or_request_rebuild(self):
        for phase in ("refresh", "rebuild", "resumed", "unchanged"):
            with self.subTest(phase=phase):
                prepared = SimpleNamespace(method="POST")
                def refresh(**_):
                    if phase in ("refresh", "resumed"):
                        self.change(resume=phase == "resumed")
                def build():
                    if phase == "rebuild" and sender.called:
                        self.change(resume=False)
                    return prepared
                with patch.object(brokers, "send_prepared_request", side_effect=[self.rejection, self.ack]) as sender, \
                     patch.object(brokers, "refresh_binance_time_offset", side_effect=refresh):
                    result = self.dispatch(lambda: brokers.send_binance_signed_request(build), key=phase)
                if phase in ("refresh", "rebuild"):
                    status = self.control.get_order_halt()
                    self.control.set_order_halt(halted=False, actor="live_trader", expected_revision=status["revision"])
                self.assertEqual(2 if phase == "unchanged" else 1, sender.call_count)
                self.assertEqual(self.ack if phase == "unchanged" else self.rejection, result)
                self.assertEqual("ACKNOWLEDGED" if phase == "unchanged" else "REJECTED",
                                 self.orders.find_intent(owner_id=self.owner, intent_key=phase)["state"])

    def test_no_post_retry_on_ambiguous_or_malformed_time_error(self):
        for extra in ({"statusCode": 503}, {"outcomeAmbiguous": True}, {"redirectBlocked": True},
                      {"retryAllowed": False}, {"json": {"code": -1021.5}},
                      {"json": {"code": -1021, "orderId": 42}}, {"statusCode": 200, "ok": True}):
            failure = {**self.rejection, **extra}
            with self.subTest(extra=extra), \
                 patch.object(brokers, "send_prepared_request", side_effect=[failure, self.ack]) as send, \
                 patch.object(brokers, "refresh_binance_time_offset") as sync:
                result = brokers.send_binance_signed_request(lambda: SimpleNamespace(method="POST"))
                send.assert_called_once()
                sync.assert_not_called()
                self.assertIs(failure, result)
