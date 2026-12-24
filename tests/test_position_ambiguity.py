"""Position snapshots must never choose or total duplicate broker holdings."""
import unittest
from unittest.mock import patch

from live_trader import brokers, state, toss_adapter
from trading_runtime.artifact_governance import stable_sha256


def snapshots(quantities):
    yield brokers.parse_kis_positions({"output1": [
        {"pdno": "005930", "hldg_qty": str(q)} for q in quantities]})
    yield brokers.parse_kis_overseas_positions({"output1": [
        {"ovrs_pdno": "AAPL", "ovrs_cblc_qty": str(q)} for q in quantities]})
    yield toss_adapter.positions({"items": [
        {"symbol": "005930", "marketCountry": "KR", "quantity": q, "marketValue": {"amount": q},
         "averagePurchasePrice": 1, "lastPrice": 1} for q in quantities]})
    yield brokers.parse_upbit_positions([
        {"currency": "BTC", "unit_currency": "KRW", "balance": str(q), "locked": "0"}
        for q in quantities])
    yield brokers.parse_binance_positions({"balances": [
        {"asset": "BTC", "free": str(q), "locked": "0"} for q in quantities]})
    yield brokers.parse_binance_futures_positions([
        {"symbol": "BTCUSDT", "positionSide": "LONG", "positionAmt": str(q)} for q in quantities])


class PositionAmbiguityTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(state.STATE, broker_reconciliation={}))
        self.ledger = self.enterContext(patch.object(state.PROGRAM_LEDGER, "position_rows", return_value=[]))
        self.enterContext(patch.object(state, "account_reconciliation_rows", return_value=[]))
        self.enterContext(patch.object(state, "LiveBrokerRouter", side_effect=AssertionError("offline only")))

    def observe(self, rows, expected):
        self.ledger.return_value = expected
        observed = {row["broker_id"] for row in rows}
        state.STATE["broker_reconciliation"] = {}
        state.merge_broker_reconciliation_cache([], rows, observed, [])
        return state.reconciliation_snapshot()

    def test_normalized_duplicates_cannot_match_by_order_or_add_quantities(self):
        for quantities in ((8, 3), (3, 8), (3, 3), (3, 8, 3)):
            for rows in snapshots(quantities):
                self.assertEqual(len(quantities), len(rows))
                item = rows[0]
                symbol, broker = item["symbol"], item["broker_id"]
                with self.subTest(broker=broker, symbol=symbol, quantities=quantities):
                    view = self.observe(rows, [dict(item, quantity=3)])
                    self.assertEqual(1, view["summary"]["blocking_count"])
                    self.assertEqual("duplicate_position", view["positions"][0]["comparison_issue"])
                    self.assertIsNone(view["positions"][0]["broker_qty_value"])
                    self.assertEqual(1, state.reconciliation_summary_for_broker(broker)["mismatch_count"])
                    # Even an older clear summary must not override fresh ambiguous evidence.
                    truth = state.broker_position_truth_snapshot({"summary": {"mismatch_count": 0}})
                    self.assertTrue(truth["newEntriesBlocked"])
                    self.assertFalse(truth["matched"])
                    self.assertEqual(1, truth["mismatchCount"])
                    self.assertIn("duplicate-broker-position", truth["effectiveBlockers"])
                    self.assertIsNone(truth["lines"][0]["broker_quantity"])
                    self.assertFalse(truth["lines"][0]["matched"])
                    self.assertEqual(truth.pop("contentHash"), stable_sha256(truth))
                    with self.assertRaisesRegex(RuntimeError, "duplicate-broker-position"):
                        state.broker_position_quantity(symbol, broker, item.get("position_side", ""))

    def test_missing_ledger_and_zero_last_row_do_not_hide_ambiguity(self):
        rows = list(snapshots((5, 0)))[2]  # Toss normalizes a zero-quantity row too.
        self.assertEqual(2, len(rows))
        view = self.observe(rows, [])
        self.assertEqual("fail", view["summary"]["status"])
        self.assertEqual("duplicate_position", view["positions"][0]["comparison_issue"])
        self.assertIsNone(view["positions"][0]["broker_qty_value"])
        self.assertTrue(state.broker_position_truth_snapshot(view)["newEntriesBlocked"])

    def test_real_keys_remain_separate_and_a_new_observation_replaces_old_rows(self):
        # KIS KRW and USD, same stock at another broker and LONG/SHORT hedge legs.
        rows = [group[0] for group in snapshots((3,))]
        rows.append(dict(rows[-1], position_side="SHORT", broker_qty=-2))
        ledger = [dict(row, quantity=row["broker_qty"]) for row in rows]
        view = self.observe([*rows, dict(rows[0], broker_qty=8)], ledger)
        self.assertEqual(1, view["summary"]["mismatch_count"])
        self.assertEqual(len(rows)-1, view["summary"]["pass_count"])
        self.assertEqual(3, state.broker_position_quantity("005930", "toss"))
        self.assertEqual(3, state.broker_position_quantity("AAPL", "kis"))
        self.assertEqual(-2, state.broker_position_quantity("BTCUSDT", "binance-futures", "SHORT"))
        self.assertEqual(3, state.broker_position_quantity("BTCUSDT", "binance-futures", "LONG"))
        state.merge_broker_reconciliation_cache([], rows[:2], {"kis"}, [])
        fresh = state.reconciliation_snapshot()
        self.assertEqual(len(rows), fresh["summary"]["pass_count"])
        self.assertEqual(0, fresh["summary"]["blocking_count"])
        self.assertTrue(state.broker_position_truth_snapshot(fresh)["matched"])
        self.assertEqual(3, state.broker_position_quantity(rows[0]["symbol"], "kis"))

    def test_manual_only_position_and_unresolved_account_collision_remain_blocked(self):
        row = next(snapshots((5,)))[0]
        view = self.observe([row], [])
        self.assertEqual("external-or-manual-position",
                         state.broker_position_truth_snapshot(view)["lines"][0]["classification"])
        # The ledger has no account dimension for a position. Never guess who owns it.
        rows = [dict(row, account="one"), dict(row, account="two")]
        view = self.observe(rows, [dict(row, quantity=5)])
        self.assertEqual("duplicate_position", view["positions"][0]["comparison_issue"])
        self.assertTrue(state.broker_position_truth_snapshot(view)["newEntriesBlocked"])
