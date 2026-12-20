"""Long synthetic ledgers, without broker credentials or network requests."""

from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from live_trader import state
from live_trader.program_ledger import ProgramLedger
from live_trader.readiness_orders import build_readiness_orders


class OperationalHistoryTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.ledger = ProgramLedger(Path(folder) / "history.sqlite3")
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", self.ledger))
        self.enterContext(patch.dict(state.STATE, orders=[], broker_order_truth={}, active_runtime_session_ids={}))
        self.enterContext(patch.object(state.LIVE_CONTINUOUS_CONTROLLER, "snapshot", return_value={}))
        self.pending = dict(
            broker_id="kis", order_id="local", idempotency_key="dispatch", broker_order_id="42",
            broker_order_key="20261012:001:42", state="acknowledged", updated_at="2026-10-12",
            execution_purpose=state.FUNCTIONAL_TEST_EXECUTION_PURPOSE,
        )
        self.truth = {"kis": {"orders": [dict(self.pending, state="open", remaining_quantity=1)]}}

    def test_pending_order_is_not_hidden_by_later_terminal_dispatches(self):
        self.ledger.checkpoint_order_dispatch(self.pending)
        state.STATE["orders"] = [dict(self.pending)]
        assessment = state.functional_test_authority_mutation_assessment()
        self.assertEqual(1, assessment["workingOrderCount"])
        state.STATE["orders"] = []
        with self.ledger.connection() as db:
            db.executemany(
                "INSERT INTO order_dispatch_journal VALUES (?,?,?,?,?,?,?,?)",
                ((str(i), "dispatch-" + str(i), "kis" if i % 2 else "upbit", str(i), "filled",
                  "2026-11-01", "2026-11-01", "{}") for i in range(5100)),
            )
        assessment = state.functional_test_authority_mutation_assessment()
        self.assertFalse(assessment["allowed"])
        self.assertIn("functional-test-working-orders-unresolved", assessment["blockers"])
        self.assertEqual(1, assessment["workingOrderCount"])
        state.STATE["broker_order_truth"] = self.truth
        check = state.functional_test_authority_mutation_assessment()
        self.assertFalse(check["allowed"])
        self.assertEqual(1, check["workingOrderCount"])
        self.assertEqual(1, check["kisOrderTruth"]["matchedWorkingOrderCount"])
        readiness = build_readiness_orders(self.ledger)
        self.assertIn("1건", readiness["kis"]["unresolved"]["label"])
        self.assertNotIn("1건", readiness["upbit"]["unresolved"]["label"])

    def test_order_key_from_another_broker_cannot_cover_a_kis_order(self):
        state.STATE["broker_order_truth"] = self.truth
        state.STATE["orders"] = [dict(self.pending, broker_id="toss", execution_purpose="manual")]
        truth = state.kis_order_truth_snapshot()
        self.assertEqual(0, truth["matchedWorkingOrderCount"])
        self.assertEqual(1, truth["unmatchedWorkingOrderCount"])
        self.assertEqual(2, state.combined_kis_working_order_count(state.STATE["orders"], order_truth=truth))

    def test_empty_official_orders_skip_historical_lookup_but_ledger_failure_blocks_mutation(self):
        with patch.object(self.ledger, "order_dispatch_rows", side_effect=sqlite3.OperationalError("locked")) as read:
            self.assertEqual(0, state.kis_order_truth_snapshot()["workingOrderCount"])
            read.assert_not_called()
            assessment = state.functional_test_authority_mutation_assessment()
        self.assertFalse(assessment["allowed"])
        self.assertFalse(assessment["durableOrderTruthAvailable"])

    def test_indexed_client_lookup_rejects_conflicting_direct_and_transformed_ids(self):
        order = dict(self.pending, broker_id="binance", broker_request={"identifier": "dispatch"})
        self.ledger.checkpoint_order_dispatch(order)
        with self.ledger.connection() as db:
            found = self.ledger.binance_dispatch_for_client_identifier("dispatch", connection=db)
        self.assertEqual("local", found["order_id"])
        self.ledger.checkpoint_order_dispatch(dict(order, order_id="second", idempotency_key="other"))
        with self.ledger.connection() as db:
            self.assertIsNone(self.ledger.binance_dispatch_for_client_identifier("dispatch", connection=db))

    def test_indexes_preserve_ties_and_update_historical_classification(self):
        with self.ledger.connection() as db:
            db.executemany(
                "INSERT INTO execution_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                [(key, "binance", key, "42", "BTCUSDT", "BUY", 1, 10, "FILLED", "2026-11-01", "", raw)
                 for key, raw in (("b", '{"raw":{"state":"position_snapshot"}}'), ("a", "invalid"))],
            )
        self.assertEqual(["b", "a"], [row["event_id"] for row in self.ledger.execution_event_rows()])
        self.assertEqual(["a", "b"], [row["event_id"] for row in self.ledger.diagnostic_rows("binance")["events"]])
        self.assertEqual(1, self.ledger.summary()["snapshot_event_count"])
        with self.ledger.connection() as db:
            db.execute("UPDATE execution_events SET raw_json = '{}' WHERE event_id = 'b'")
        reopened = ProgramLedger(self.ledger.path)
        self.assertEqual(2, reopened.summary()["fill_event_count"])
        self.assertEqual(0, reopened.summary()["snapshot_event_count"])
