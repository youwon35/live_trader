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

    def test_unresolved_partial_fills_and_cancels_are_not_truncated_on_recovery(self):
        pending = [
            pending_order(order_id=f"order-{i}", idempotency_key=f"idem-{i}",
                          state="partially_filled" if i % 2 else "cancel_pending")
            for i in range(53)
        ]
        recovered = state.merge_recovered_orders([], pending)
        self.assertCountEqual(recovered, pending)
