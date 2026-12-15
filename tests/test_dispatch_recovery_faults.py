"""A lost broker reply must remain actionable even outside the recent order window."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from live_trader import state
from live_trader.program_ledger import ProgramLedger


def pending_order(**changes):
    order = {
        "order_id": "lost-submit",
        "idempotency_key": "lost-key",
        "broker_id": "binance",
        "symbol": "BTCUSDT",
        "broker_order_id": "-",
        "state": "unknown",
        "queue_state": "reconcile_required",
        "dry_run": False,
        "created_at": "2026-01-01 00:00:00",
    }
    return {**order, **changes}


class DispatchRecoveryFaultTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(state.STATE, orders=[]))
        self.enterContext(patch.object(state, "snapshot", return_value={}))
        self.enterContext(patch.object(state, "append_audit"))
        self.router = self.enterContext(patch.object(state, "LiveBrokerRouter"))
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {"LIVE_TRADER_EMERGENCY_STOP_PATH": str(root / "latch.json")}))
        self.ledger = ProgramLedger(root / "orders.sqlite3")
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", self.ledger))

    def test_unknown_submit_or_unverified_broker_identifier_cannot_be_locally_canceled(self):
        for status, queue, reference in [
            ("unknown", "reconcile_required", "-"),
            ("dispatch_pending", "reconcile_required", "-"),
            ("acknowledged", "submitted", "-"),
            ("partially_filled", "reconcile_required", "4411"),
            ("acknowledged", "reconcile_required", "4411"),
        ]:
            with self.subTest(status=status, queue=queue):
                order = pending_order(state=status, queue_state=queue, broker_order_id=reference)
                original = dict(order)
                state.STATE["orders"] = [order]
                for _ in range(2):
                    result = state.cancel_order(order["order_id"])
                    self.assertFalse(result["ok"])
                    self.assertTrue(result["reconciliation_required"])
                    self.assertEqual(order, original)
                self.router.assert_not_called()

    def test_dry_run_can_still_be_canceled_locally(self):
        order = pending_order(state="dry_run", queue_state="held", dry_run=True)
        state.STATE["orders"] = [order]
        self.assertTrue(state.cancel_order(order["order_id"])["ok"])
        self.assertEqual(order["state"], "canceled")
        self.router.assert_not_called()

    def test_ambiguous_cancel_needs_reconciliation_on_first_response_and_cannot_be_resent(self):
        cancel = self.router.return_value.cancel_order
        for i, reply in enumerate((TimeoutError("lost"), None, {"ok": False})):
            with self.subTest(reply=reply):
                order = pending_order(
                    order_id=f"order-{i}", idempotency_key=f"key-{i}",
                    state="acknowledged", queue_state="submitted", broker_order_id=str(4400 + i),
                )
                self.ledger.checkpoint_order_dispatch(order)
                state.STATE["orders"] = [order]
                cancel.reset_mock()
                cancel.side_effect = [reply]
                for _ in range(2):
                    result = state.cancel_order(order["order_id"])
                    self.assertFalse(result["ok"])
                    self.assertTrue(result["reconciliation_required"])
                    self.assertEqual(order["state"], "unknown_cancel_result")
                cancel.assert_called_once()
                self.assertEqual(cancel.call_args.args, ("binance", str(4400 + i)))
                self.assertEqual(self.ledger.order_dispatch_for_idempotency_key(f"key-{i}")["state"],
                                 "unknown_cancel_result")

    def test_missing_post_cancel_checkpoint_is_not_reported_as_success(self):
        order = pending_order(state="acknowledged", queue_state="submitted", broker_order_id="4412")
        state.STATE["orders"] = [order]
        state.STATE["new_entries_blocked"] = False
        cancel = self.router.return_value.cancel_order
        cancel.return_value = {"ok": True}
        with patch.object(self.ledger, "update_order_dispatch", side_effect=[True, False]):
            result = state.cancel_order(order["order_id"])
        cancel.assert_called_once()
        self.assertFalse(result["ok"])
        self.assertTrue(result["reconciliation_required"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertEqual(order["state"], "unknown_cancel_result")

    def working(self, **changes):
        order = pending_order(state="acknowledged", queue_state="submitted", broker_order_id="4412")
        order.update(changes)
        state.STATE["orders"] = [order]
        if order.get("idempotency_key"):
            self.assertTrue(self.ledger.checkpoint_order_dispatch(order)["created"])
        return order

    def test_process_exit_after_cancel_write_is_not_a_broker_ack(self):
        order = self.working()
        self.router.return_value.cancel_order.side_effect = SystemExit("power loss")
        with self.assertRaises(SystemExit):
            state.cancel_order(order["order_id"])
        state.STATE["orders"] = state.durable_dispatch_orders_for_restore()
        restored, = state.STATE["orders"]
        self.assertEqual(restored["state"], "unknown_cancel_result")
        result = state.cancel_order(order["order_id"])
        self.assertFalse(result["ok"])
        self.assertTrue(result["reconciliation_required"])
        self.router.return_value.cancel_order.assert_called_once()

    def test_stale_worker_cannot_repeat_a_cancel_after_lost_reply(self):
        order = self.working()
        stale = dict(order)
        cancel = self.router.return_value.cancel_order
        cancel.side_effect = TimeoutError("lost reply")
        self.assertFalse(state.cancel_order(order["order_id"])["ok"])
        state.STATE["orders"] = [stale]
        with patch.object(state, "PROGRAM_LEDGER", ProgramLedger(self.ledger.path)):
            self.assertFalse(state.cancel_order(order["order_id"])["ok"])
        cancel.assert_called_once()
        self.assertEqual(self.ledger.order_dispatch_for_idempotency_key("lost-key")["reason"],
                         "broker-cancel-outcome-unknown")

    def test_missing_original_key_does_not_lose_cancel_on_restart(self):
        order = self.working(idempotency_key="")
        self.router.return_value.cancel_order.side_effect = TimeoutError("lost reply")
        self.assertFalse(state.cancel_order(order["order_id"])["ok"])
        restored, = state.durable_dispatch_orders_for_restore()
        self.assertEqual(restored["state"], "unknown_cancel_result")
        self.assertEqual(restored["broker_order_id"], "4412")

    def test_concurrent_terminal_fill_wins_before_and_after_cancel_request(self):
        for when in ("before", "after"):
            with self.subTest(when=when):
                order = self.working(order_id=when, idempotency_key=when)
                def fill(*args, **kwargs):
                    current = self.ledger.order_dispatch_for_idempotency_key(when)
                    self.assertTrue(self.ledger.update_order_dispatch(
                        dict(current, state="filled", queue_state="completed", filled_quantity=1)))
                    return {"ok": True}
                cancel = self.router.return_value.cancel_order
                cancel.reset_mock()
                cancel.side_effect = fill
                if when == "before":
                    fill()
                result = state.cancel_order(order["order_id"])
                self.assertFalse(result["ok"])
                self.assertEqual(cancel.call_count, int(when == "after"))
                self.assertEqual(self.ledger.order_dispatch_for_idempotency_key(when)["state"], "filled")

    def test_cancel_receipt_checks_identity_and_stays_pending_until_reconciled(self):
        for broker, body, valid in (
            ("binance", {"orderId": 4412, "status": "CANCELED"}, True),
            ("binance-futures", {"orderId": 4412, "status": "PENDING_CANCEL"}, True),
            ("kis", {"rt_cd": "0"}, True),
            ("kis", {"rt_cd": "1"}, False),
            ("upbit", {"uuid": "4412", "state": "cancel"}, True),
            ("upbit", {"uuid": "4412", "state": "done"}, False),
            ("upbit", {"uuid": "other", "state": "cancel"}, False),
        ):
            with self.subTest(broker=broker, body=body):
                self.assertIs(valid, state._cancel_acknowledged(broker, "4412", {"ok": True, "statusCode": 200, "json": body}))
        order = self.working()
        cancel = self.router.return_value.cancel_order
        cancel.return_value = {"ok": True, "statusCode": 200, "json": {"orderId":4412, "status":"CANCELED"}}
        self.assertTrue(state.cancel_order(order["order_id"])["ok"])
        state.STATE["orders"] = state.durable_dispatch_orders_for_restore()
        self.assertEqual("cancel_pending", state.STATE["orders"][0]["state"])
        self.assertTrue(state.cancel_order(order["order_id"])["reconciliation_required"])
        cancel.assert_called_once()

    def test_http_success_alone_cannot_confirm_cancel(self):
        for i, reply in enumerate((
            {"json": {}}, {"outcomeAmbiguous": True}, {"statusCode": 503},
            {"json": {"orderId": 33, "status": "CANCELED"}}, {"json": {"status": "FILLED"}},
            {"json": {"code": -2011}}, {"json": {"orderId": 4412, "status": "NEW"}},
        )):
            with self.subTest(reply=reply):
                order = self.working(order_id=str(i), idempotency_key=str(i))
                self.router.return_value.cancel_order.return_value = {"ok":True, "statusCode":200, **reply}
                result = state.cancel_order(order["order_id"])
                self.assertFalse(result["ok"])
                self.assertEqual(order["state"], "unknown_cancel_result")
                self.assertNotIn("cancel_acknowledged_at", order)

    def test_dispatch_row_overrides_stale_checkpoint_even_after_many_closed_orders(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = ProgramLedger(Path(directory) / "orders.sqlite3")
            pending = pending_order()
            self.assertTrue(ledger.checkpoint_order_dispatch(pending)["created"])
            with ledger.connection() as db:
                db.executemany(
                    """INSERT INTO order_dispatch_journal
                       (order_id, idempotency_key, broker_id, broker_order_id,
                        state, created_at, updated_at, order_json)
                       VALUES (?, ?, 'binance', '4422', 'filled',
                               '2026-02-01', '2026-02-01', '{}')""",
                    [(f"closed-{i}", f"key-{i}") for i in range(5001)],
                )
            stale = dict(pending, state="canceled", queue_state="canceled")
            with patch.object(state, "PROGRAM_LEDGER", ledger):
                rows = state.durable_dispatch_orders_for_restore()
            restored = state.merge_recovered_orders([stale], rows)
            active = [r for r in restored if state._restore_order_is_pending_or_unknown(r)]
            self.assertEqual([(r["order_id"], r["state"]) for r in active], [("lost-submit", "unknown")])
            self.assertLessEqual(len(restored), 51)

    def test_local_queue_completion_cannot_settle_a_broker_order_on_restart(self):
        pending = [
            pending_order(order_id="lost", idempotency_key="k1", queue_state="completed"),
            pending_order(order_id="partial", idempotency_key="k2",
                          state="partially_filled", queue_state="failed", broker_order_id="44"),
        ]
        for row in pending:
            self.ledger.checkpoint_order_dispatch(row)
        with patch.object(state, "RECOVERY_JOURNAL") as journal:
            journal.load_latest.return_value = {}
            with patch.dict(state.STATE):
                state.restore_runtime_from_checkpoint()
                self.assertEqual(state.order_queue_summary()["active"], 2)
                self.assertTrue(state.STATE["new_entries_blocked"])
                for order in pending:
                    self.assertTrue(state.cancel_order(order["order_id"])["reconciliation_required"])
                self.router.assert_not_called()
                for i in range(60):
                    self.ledger.checkpoint_order_dispatch(pending_order(
                        order_id=f"filled-{i}", idempotency_key=f"filled-key-{i}",
                        state="filled", queue_state="completed", updated_at="2026-02-01",
                    ))
                for _ in range(2):
                    state.restore_runtime_from_checkpoint()
                    self.assertEqual(state.order_queue_summary()["active"], 2)
                    self.assertCountEqual(
                        [row["order_id"] for row in state.STATE["orders"]
                         if state._restore_order_is_pending_or_unknown(row)], ["lost", "partial"],
                    )
        self.assertFalse(state._restore_order_is_pending_or_unknown(
            pending_order(dry_run=True, queue_state="completed")))
        self.assertFalse(state._restore_order_is_pending_or_unknown(
            pending_order(state="canceled", queue_state="submitted")))

    def test_unresolved_partial_fills_and_cancels_are_not_truncated_on_recovery(self):
        pending = [
            pending_order(order_id=f"order-{i}", idempotency_key=f"idem-{i}",
                          state="partially_filled" if i % 2 else "cancel_pending")
            for i in range(53)
        ]
        recovered = state.merge_recovered_orders([], pending)
        self.assertCountEqual(recovered, pending)
