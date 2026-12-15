"""Synthetic late and coalesced terminal execution reports, without broker connections."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from live_trader import state
from live_trader.execution_streams import (
    parse_binance_execution_report, parse_binance_futures_order_update, parse_upbit_my_order,
)
from live_trader.program_ledger import ProgramLedger
from live_trader.order_diagnostic_rows import build_order_diagnostic_rows


def upbit(status, **details):
    return parse_upbit_my_order(dict(type="myOrder", uuid="44", code="KRW-BTC", ask_bid="BID",
                                     state=status, **details))


class TerminalExecutionTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(state.STATE, {"orders": []}))
        self.enterContext(patch.object(state, "LIVE_OMS", state.OrderManagementSystem()))

    def make_order(self, broker="upbit", *, managed=False):
        symbol = "KRW-BTC" if broker == "upbit" else "BTCUSDT"
        row = dict(order_id="local", idempotency_key="key", broker_id=broker, broker_order_id="44",
                   state="acknowledged", queue_state="submitted", symbol=symbol, side="BUY",
                   broker_request=dict(symbol=symbol, quantity=5, order_type="LIMIT", side="BUY"))
        state.STATE["orders"] = [row]
        if managed:
            intent = state.OrderIntent(strategy_id="fixture", symbol=symbol, asset="crypto", side="BUY",
                                       quantity=5, reference_price=100, mode="LIVE", reason="fixture")
            oms, _ = state.LIVE_OMS.create(intent, row["idempotency_key"])
            for status in ("RISK_APPROVED", "SUBMITTING"):
                state.LIVE_OMS.transition(oms.order_id, status, "fixture")
            state.LIVE_OMS.acknowledge(oms.order_id, "44")
            row["oms_order_id"] = oms.order_id
        return row

    def test_binance_fills_before_ack_use_the_saved_wire_id_and_keep_manual_trades_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ProgramLedger(Path(directory) / "fixture.sqlite")
            wire = {}
            for strategy in ("A", "B"):
                key = f"fixture:binance:BTCUSDT:BUY:{strategy}"
                intent = state.OrderIntent(
                    strategy_id=strategy, symbol="BTCUSDT", asset="crypto", side="BUY", quantity=5,
                    reference_price=100, mode="LIVE", reason="fixture",
                    metadata={"broker_id": "binance", "native_open_boundary": {}},
                )
                request = state.live_broker_payload(intent, idempotency_key=key)
                wire[strategy] = request["identifier"]
                self.assertNotEqual(key, wire[strategy])
                store.checkpoint_order_dispatch(dict(
                    strategy_id=strategy, trace_id="trace-" + strategy, order_id="local-" + strategy,
                    broker_id="binance", broker_order_id="-", idempotency_key=key, symbol="BTCUSDT",
                    side="BUY", state="dispatch_pending", broker_request=request,
                ))
            self.enterContext(patch.object(state, "PROGRAM_LEDGER", store))
            router = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
            router.poll_execution_events.return_value = dict(accounts=[], positions=[], events=[])
            self.enterContext(patch.object(state, "record_new_execution_traces"))
            self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
            self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))

            def trade(identifier, number, trade_id, quantity, cumulative):
                return parse_binance_execution_report(dict(
                    e="executionReport", s="BTCUSDT", c=identifier, i=number, t=trade_id, S="BUY",
                    X="PARTIALLY_FILLED", x="TRADE", L=100, l=quantity, z=cumulative,
                ))

            batch = [trade(wire["A"], 41, 1, 2, 2), trade("manual", 42, 2, 7, 7),
                     trade(wire["B"], 43, 3, 1, 1), trade(wire["A"], 41, 4, 1, 3)]
            for _ in range(2):
                with patch.object(state.LIVE_EXECUTION_STREAMS, "drain", return_value=[dict(e) for e in batch]):
                    state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
            self.assertEqual([], state.STATE["orders"])
            self.assertEqual({"A": ("41", 3), "B": ("43", 1)},
                             {o["strategy_id"]: (o["broker_order_id"], o.get("filled_quantity"))
                              for o in store.order_dispatch_rows()})
            events = store.execution_event_rows()
            self.assertEqual(4, len(events))
            self.assertEqual({"41": "trace-A", "42": "", "43": "trace-B"},
                             {e["broker_order_id"]: e["trace_id"] for e in events})

    def test_shared_cash_client_id_requires_consistent_and_unique_dispatch_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ProgramLedger(Path(directory) / "fixture.sqlite")
            wire = "sc-" + "a" * 32

            def persist(key, client, recorded):
                store.checkpoint_order_dispatch(dict(
                    order_id="local-" + key, idempotency_key=key, broker_id="binance",
                    state="dispatch_pending", broker_request=dict(identifier=client),
                    metadata=dict(shared_cash_intent_key=recorded),
                ))

            def resolve(identifier):
                with store.connection() as conn:
                    return store.binance_dispatch_for_client_identifier(identifier, connection=conn)

            persist("one", wire, wire)
            self.assertEqual("one", resolve(wire)["idempotency_key"])
            bad = "sc-" + "b" * 32
            persist("two", bad, wire)
            self.assertIsNone(resolve(bad))
            persist("three", wire, wire)
            self.assertIsNone(resolve(wire))
            wrong_hash = "lt-" + "a" * 32
            persist("four", wrong_hash, wrong_hash)
            self.assertIsNone(resolve(wrong_hash))

    def test_cancel_recovers_only_missing_partial_fill_and_survives_replay_after_restart(self):
        row = self.make_order(managed=True)
        first = upbit("trade", trade_uuid="one", volume=1, price=100, executed_volume=1,
                      remaining_volume=4, trade_fee=1, paid_fee=1)
        cancel = upbit("cancel", executed_volume=3, avg_price=120, paid_fee=3)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.sqlite"
            store = ProgramLedger(path)
            store.checkpoint_order_dispatch(row)
            self.enterContext(patch.object(state, "PROGRAM_LEDGER", store))
            router = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
            router.poll_execution_events.return_value = dict(accounts=[], positions=[], events=[])
            self.enterContext(patch.object(state, "record_new_execution_traces"))
            self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
            self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
            for batch in ([first], [cancel], [first, cancel]):
                with patch.object(state.LIVE_EXECUTION_STREAMS, "drain", return_value=batch):
                    state.poll_execution_events("upbit", force_snapshot=True, include_snapshot=False)
            saved = ProgramLedger(path).order_dispatch_rows()[0]
            for current in (row, saved):
                self.assertEqual(("canceled", 3, 120, 3),
                                 tuple(current[k] for k in ("state","filled_quantity","average_fill_price","fee")))
            managed = state.LIVE_OMS.orders[row["oms_order_id"]]
            self.assertEqual(("CANCELED", 3, 120, 3),
                             (managed.status, managed.filled_quantity, managed.average_fill_price, managed.fee))
            self.assertTrue(state.LIVE_OMS.verify_event_chain(managed.order_id))
            events = store.execution_event_rows()
            self.assertEqual(3, sum(e["quantity"] for e in events))
            self.assertEqual(360, sum(e["quantity"] * e["price"] for e in events))
            self.assertEqual(3, sum(e["raw"]["fee"] for e in events))

    def test_out_of_order_trade_recovers_skipped_quantity_and_cost_from_totals(self):
        row = self.make_order(managed=True)
        second = upbit("trade", trade_uuid="second", volume=1, price=200, executed_volume=2,
                       remaining_volume=3, avg_price=150, paid_fee=3, trade_fee=2)
        first = upbit("trade", trade_uuid="first", volume=1, price=100, executed_volume=1,
                      remaining_volume=4, avg_price=100, paid_fee=1, trade_fee=1)
        state.apply_execution_events_to_local_orders([second, first])
        self.assertEqual(("partially_filled", 2, 150, 3),
                         tuple(row.get(k) for k in ("state", "filled_quantity", "average_fill_price","fee")))
        self.assertEqual((0, 0), (first["quantity"], first["fee"]))
        self.assertTrue(state.LIVE_OMS.verify_event_chain(row["oms_order_id"]))

    def test_quantity_gap_with_no_average_waits_for_cumulative_recovery(self):
        row = self.make_order()
        late = upbit("trade", trade_uuid="second", volume=1, price=200, executed_volume=2,
                     remaining_volume=3, trade_fee=2, paid_fee=3)
        state.apply_execution_events_to_local_orders([late])
        self.assertEqual(("unknown", "reconcile_required"), (row["state"], row["queue_state"]))
        self.assertEqual((0, 0), (late["quantity"], late["fee"]))
        state.apply_execution_events_to_local_orders([upbit("cancel", executed_volume=2, avg_price=150, paid_fee=3)])
        self.assertEqual(("canceled", 2, 150, 3),
                         tuple(row.get(k) for k in ("state","filled_quantity","average_fill_price","fee")))

    def test_unpriced_cumulative_cancel_never_invents_a_fill_from_the_order_limit(self):
        row = self.make_order()
        event = upbit("cancel", executed_volume=3, price=180, paid_fee=3)
        state.apply_execution_events_to_local_orders([event])
        self.assertEqual(("unknown", "reconcile_required"), (row["state"],row["queue_state"]))
        self.assertEqual(0, event["quantity"])

    def test_cash_budget_does_not_cap_actual_units_at_the_pretrade_estimate(self):
        for actual in (4, 6):
            with self.subTest(units=actual):
                state.LIVE_OMS = state.OrderManagementSystem()
                row = self.make_order(managed=True)
                row["broker_request"].update(order_type="PRICE", price=600)
                done = upbit("done", executed_volume=actual, avg_price=600 / actual, paid_fee=0.3)
                state.apply_execution_events_to_local_orders([done])
                self.assertEqual(("filled", actual, 0.3),
                                 tuple(row.get(k) for k in ("state","filled_quantity","fee")))
                managed = state.LIVE_OMS.orders[row["oms_order_id"]]
                self.assertEqual(("FILLED", actual, 0.3), (managed.status, managed.filled_quantity, managed.fee))
                self.assertTrue(state.LIVE_OMS.verify_event_chain(managed.order_id))

    def test_unpriced_completion_does_not_book_the_cash_budget_as_a_unit_price(self):
        for prior in (0, 1):
            with self.subTest(prior=prior):
                row = self.make_order()
                row["broker_request"].update(order_type="PRICE", price=200000)
                if prior:
                    trade = upbit("trade", trade_uuid="one", volume=1, price=90000, executed_volume=1,
                                  remaining_volume=1, paid_fee=45, trade_fee=45)
                    state.apply_execution_events_to_local_orders([trade])
                missing = upbit("done", executed_volume=2, price=200000, paid_fee=100)
                state.apply_execution_events_to_local_orders([missing])
                self.assertEqual(("unknown", "reconcile_required"), (row["state"], row["queue_state"]))
                self.assertEqual((prior, prior * 45), (row.get("filled_quantity", 0), row.get("fee", 0)))
                final = upbit("done", executed_volume=2, price=200000, avg_price=100000, paid_fee=100)
                state.apply_execution_events_to_local_orders([final], {missing["event_id"]})
                self.assertEqual(("filled", 2, 100000, 100),
                                 tuple(row[k] for k in ("state", "filled_quantity", "average_fill_price", "fee")))

    def test_persisted_cancel_with_missed_fill_and_late_fee_preserves_both_facts(self):
        row = self.make_order()
        row.update(expected_fee=3, expected_fee_currency="KRW")
        row["broker_request"].update(price=150)
        events = [upbit("cancel", executed_volume=3, avg_price=120, paid_fee=2),
                  upbit("cancel", executed_volume=3, avg_price=120, paid_fee=3)]
        with tempfile.TemporaryDirectory() as directory:
            ledger = ProgramLedger(Path(directory) / "synthetic.sqlite")
            expected = ("canceled", "confirmed", "3", "360")
            for event, fee in zip(events, ("2", "3")):
                state.apply_execution_events_to_local_orders([event])
                ledger.record_execution_events([event])
                [diagnosis] = build_order_diagnostic_rows([row], ledger.execution_event_rows())
                self.assertEqual(expected, tuple(diagnosis[k] for k in
                    ("broker_state", "cancel_status", "filled_quantity", "filled_amount")))
                self.assertEqual(fee, diagnosis["actual_fee"])

    def test_cancel_can_add_confirmed_fee_without_another_fill(self):
        row = self.make_order(managed=True)
        state.apply_execution_events_to_local_orders([
            upbit("trade", trade_uuid="one", volume=3, price=100, remaining_volume=2, executed_volume=3),
            upbit("cancel", executed_volume=3, avg_price=100, paid_fee=1.5),
            upbit("cancel", executed_volume=3, avg_price=100, paid_fee=1.5, trades_count=2),
        ])
        self.assertEqual(("canceled", 3, 1.5), (row["state"],row["filled_quantity"],row["fee"]))
        self.assertEqual(1.5, state.LIVE_OMS.orders[row["oms_order_id"]].fee)

    def test_superseded_late_trade_does_not_charge_fee_again_or_reopen_order(self):
        row = self.make_order()
        row.update(state="canceled", queue_state="canceled", filled_quantity=3, average_fill_price=100, fee=1.5)
        late = upbit("trade", trade_uuid="one", volume=1, price=100, remaining_volume=4, executed_volume=1, trade_fee=.5)
        state.apply_execution_events_to_local_orders([late])
        self.assertEqual(("canceled", 3, 1.5), (row["state"],row["filled_quantity"],row["fee"]))
        self.assertEqual((0,0), (late["quantity"],late["fee"]))

    def test_unexpected_late_delta_after_cancel_needs_reconciliation_not_reopening(self):
        row = self.make_order("binance")
        row.update(state="canceled", queue_state="canceled")
        late = parse_binance_execution_report(dict(e="executionReport", s="BTCUSDT", i=44, S="BUY",
                                                  X="PARTIALLY_FILLED", x="TRADE", l="1", L="100", t=7))
        state.apply_execution_events_to_local_orders([late])
        self.assertEqual(("unknown", "reconcile_required"), (row["state"],row["queue_state"]))
        self.assertEqual(0, late["quantity"])

    def test_binance_terminal_reports_require_all_prior_trades_to_be_accounted_for(self):
        for futures in (False, True):
            for status in ("CANCELED", "EXPIRED"):
                with self.subTest(futures=futures, status=status):
                    row = self.make_order("binance-futures" if futures else "binance")
                    raw = dict(s="BTCUSDT", i=44, S="BUY", X=status, x=status, z="3", l="0", L="0")
                    event = (parse_binance_futures_order_update(dict(e="ORDER_TRADE_UPDATE", o=raw)) if futures
                             else parse_binance_execution_report(dict(e="executionReport", **raw)))
                    state.apply_execution_events_to_local_orders([event])
                    self.assertEqual(("unknown", "reconcile_required"), (row["state"], row["queue_state"]))

    def test_impossible_late_cancel_cannot_reverse_a_complete_fill(self):
        row = self.make_order()
        row.update(state="filled", queue_state="completed", filled_quantity=5, average_fill_price=100, fee=1)
        cancel = upbit("cancel", executed_volume=6, avg_price=100, paid_fee=2)
        state.apply_execution_events_to_local_orders([cancel])
        self.assertEqual(("filled", 5, 1), (row["state"],row["filled_quantity"],row["fee"]))
        self.assertEqual((0, 0), (cancel["quantity"],cancel["fee"]))

    def test_excess_cancel_fill_is_not_credited_or_marked_closed(self):
        row = self.make_order()
        cancel = upbit("cancel", executed_volume=6, avg_price=100, paid_fee=2)
        state.apply_execution_events_to_local_orders([cancel])
        self.assertEqual(("unknown", "reconcile_required"), (row["state"],row["queue_state"]))
        self.assertEqual((0, 0), (cancel["quantity"],cancel["fee"]))
        self.assertEqual(row["last_execution_event_id"], cancel["event_id"])

    def test_direct_cancel_acknowledgement_matches_oms_terminal_state(self):
        row = self.make_order(managed=True)
        state.apply_execution_events_to_local_orders([upbit("cancel", executed_volume=0, paid_fee=0)])
        self.assertEqual(("canceled","CANCELED"), (row["state"],row["oms_status"]))
