"""Synthetic broker reports exercise the normal local reconciliation path."""
from __future__ import annotations

from collections import deque
from itertools import product
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from live_trader import state
from live_trader.execution_streams import parse_binance_execution_report, parse_binance_futures_order_update
from live_trader.program_ledger import ProgramLedger


def order(symbol="BTCUSDT", broker="binance"):
    return {
        "order_id": f"local-{broker}-{symbol}", "idempotency_key": f"client-{symbol}",
        "broker_order_id": "44", "broker_id": broker, "symbol": symbol, "side": "BUY",
        "trace_id": f"{broker}-{symbol}", "qty": "2", "state": "acknowledged",
        "queue_state": "submitted",
        "broker_request": {"broker_id": broker, "symbol": symbol, "side": "BUY",
                           "quantity": 2, "order_type": "LIMIT"},
    }


def report(status="FILLED", symbol="BTCUSDT", units=2, trade=3, *, futures=False):
    item = {"s": symbol, "c": f"client-{symbol}", "S": "BUY", "x": "TRADE", "X": status,
            "i": 44, "l": str(units), "L": "100", "n": "0.01", "t": trade}
    if futures:
        return parse_binance_futures_order_update({"e": "ORDER_TRADE_UPDATE", "o": item})
    return parse_binance_execution_report({"e": "executionReport", **item})


class ExecutionEventIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(state.STATE, {"orders": [], "order_trace_index": {}}))
        self.enterContext(patch.object(state, "LIVE_OMS", state.OrderManagementSystem()))

    def test_same_broker_number_is_not_enough_across_markets_or_symbols(self):
        for other in (order(broker="binance-futures"), order("ETHUSDT"), order("BTCUSDC")):
            with self.subTest(trace=other["trace_id"]):
                correct = order()
                state.STATE["orders"] = [other, correct]
                self.assertEqual(correct["trace_id"], state.execution_event_trace_context(report())[0])
                self.assertEqual(1, state.apply_execution_events_to_local_orders([report()]))
                self.assertEqual("filled", correct["state"])
                self.assertEqual("acknowledged", other["state"])

    def test_client_binding_survives_lost_response_and_rejects_manual_stream_fills(self):
        from live_trader.verified_terminal_cache import spot_client_identifier
        for broker,stream in (("binance","binance_execution_report"),("upbit","upbit_my_order")):
            with self.subTest(broker=broker):
                item=order(broker=broker)
                key="deployment:member:instrument:1:REBALANCE"
                client=spot_client_identifier(broker,key)
                item.update(idempotency_key=key,broker_order_id="-")
                item["broker_request"]["identifier"]=client
                match=dict(report(),broker_id=broker,raw_type=stream,order_id=client)
                self.assertTrue(state.execution_event_matches_local_order(match,item))
                item["broker_order_id"]="44"
                for foreign in ("manual-order",""):
                    self.assertFalse(state.execution_event_matches_local_order(dict(match,order_id=foreign),item))
                self.assertTrue(state.execution_event_matches_local_order(match,item))

    def test_polled_and_archived_spot_fills_require_the_saved_client_id(self):
        from live_trader.verified_terminal_cache import spot_client_identifier
        from live_trader.execution_streams import parse_upbit_my_order

        fake = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
        self.enterContext(patch.object(state, "record_new_execution_traces"))
        self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
        self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
        key = "deployment:member:instrument:1:REBALANCE"
        for broker, symbol in (("binance", "BTCUSDT"), ("upbit", "KRW-BTC")):
            client = spot_client_identifier(broker, key)
            for actual, depth in product(("manual", "", client), (0, 9)):
                with self.subTest(broker=broker, client=actual, depth=depth), tempfile.TemporaryDirectory() as tmp:
                    store = ProgramLedger(Path(tmp) / "live.sqlite")
                    item = dict(order(symbol, broker), idempotency_key=key)
                    item["broker_request"]["identifier"] = client
                    store.checkpoint_order_dispatch(item)
                    state.STATE["orders"] = [item]
                    state.STATE["order_trace_index"] = {"44": dict(item)}
                    if broker == "binance":
                        event = dict(report(), order_id=actual)
                    else:
                        event = parse_upbit_my_order(dict(
                            type="myOrder", uuid="44", trade_uuid="fill-1", code=symbol, identifier=actual,
                            state="trade", ask_bid="BID", price=100, volume=2, executed_volume=2, remaining_volume=0,
                        ))
                    for _ in range(depth):
                        event = vars(state.normalize_broker_execution(broker, event))
                    fake.poll_execution_events.return_value = dict(broker_id=broker, accounts=[], positions=[], events=[])
                    with patch.object(state, "PROGRAM_LEDGER", store), patch.object(
                        state.LIVE_EXECUTION_STREAMS, "drain", return_value=[event]
                    ):
                        result = state.poll_execution_events(broker, force_snapshot=True, include_snapshot=False)
                    self.assertTrue(result["ok"], result.get("errors"))
                    saved, = store.order_dispatch_rows()
                    archived, = store.execution_event_rows()
                    ours = actual == client
                    self.assertEqual(saved["state"], "filled" if ours else "acknowledged")
                    self.assertEqual(saved.get("filled_quantity", 0), 2 if ours else 0)
                    self.assertEqual(archived["quantity"], 2)
                    self.assertEqual(archived["side"], "BUY")
                    self.assertEqual(archived["trace_id"], item["trace_id"] if ours else "")
                    state.STATE["orders"] = []
                    self.assertEqual(state.execution_event_trace_context(archived)[0], archived["trace_id"])

    def test_cyclic_or_conflicting_reports_cannot_claim_a_spot_order(self):
        item = order()
        item["broker_request"]["identifier"] = item["idempotency_key"]
        event = report()
        event.pop("raw_type")
        event["raw"] = {"raw": event}
        self.assertFalse(state.execution_event_matches_local_order(event, item))
        for conflict in (dict(order_id="manual"), dict(side="SELL")):
            event["raw"] = dict(report(), **conflict)
            event["side"] = ""
            self.assertFalse(state.execution_event_matches_local_order(event, item))

    def test_upbit_cancel_with_fill_evidence_requires_the_saved_client_id(self):
        from live_trader.execution_streams import parse_upbit_my_order

        item = order("KRW-BTC", "upbit")
        client = item["idempotency_key"]
        item["broker_request"]["identifier"] = client
        for units, fee in ((1, 0.05), (1, 0), (0, 0.05), (0, 0)):
            for actual in ("", "manual", client):
                with self.subTest(units=units, fee=fee, client=actual):
                    event = parse_upbit_my_order(dict(
                        type="myOrder", uuid="44", code="KRW-BTC", identifier=actual,
                        state="cancel", ask_bid="BID", avg_price=100, volume=2,
                        executed_volume=units, paid_fee=fee,
                    ))
                    expected = actual == client or (not actual and not units and not fee)
                    normalized = dict(event, state="CANCELED", raw=event)
                    normalized.pop("raw_type")
                    for row in (event, normalized, dict(normalized, raw=normalized)):
                        self.assertEqual(state.execution_event_matches_local_order(row, item), expected)

    def test_binance_cancel_can_have_a_new_or_empty_cancel_id(self):
        item = order()
        item["broker_request"]["identifier"] = "saved-id"
        for actual in ("", "cancel-id", "saved-id"):
            event = parse_binance_execution_report(dict(
                e="executionReport", s="BTCUSDT", c=actual, S="BUY", x="CANCELED", X="CANCELED", i=44,
            ))
            self.assertTrue(state.execution_event_matches_local_order(event, item))

    def test_binance_partial_cancel_uses_original_id_and_never_rebooks_prior_units(self):
        for original, terminal, expected in (
            ("saved-id", 1, "canceled"), ("", 1, "canceled"),
            ("manual", 1, "partially_filled"), ("saved-id", 2, "unknown"),
        ):
            with self.subTest(original=original, terminal=terminal):
                item = dict(order(), state="partially_filled", filled_quantity=1, fee=.05, average_fill_price=100)
                item["broker_request"]["identifier"] = "saved-id"
                state.STATE["orders"] = [item]
                raw = parse_binance_execution_report(dict(
                    e="executionReport", s="BTCUSDT", c="cancel-id", C=original, S="BUY",
                    x="CANCELED", X="CANCELED", i=44, z=terminal, l=1, L=100, n=.05,
                ))
                wrapped = dict(raw, state="CANCELED", raw={"raw": raw})
                wrapped.pop("raw_type")
                wrapped.pop("terminal_executed_quantity")
                state.apply_execution_events_to_local_orders([wrapped])
                self.assertEqual((item["state"], item["filled_quantity"], item["fee"]), (expected, 1, .05))

    def test_upbit_nested_cancel_keeps_cumulative_quantity_price_and_fee(self):
        from live_trader.execution_streams import parse_upbit_my_order

        item = order("KRW-BTC", "upbit")
        item["broker_request"]["identifier"] = item["idempotency_key"]
        state.STATE["orders"] = [item]
        raw = parse_upbit_my_order(dict(
            type="myOrder", uuid="44", code="KRW-BTC", identifier=item["idempotency_key"],
            state="cancel", ask_bid="BID", avg_price=100, volume=2, executed_volume=1, paid_fee=.05,
        ))
        wrapped = {key: raw[key] for key in ("broker_id", "broker_order_id", "order_id", "symbol", "event_id")}
        wrapped.update(state="CANCELED", raw={"raw": raw}, quantity=1, price=100, fee=.05)
        state.apply_execution_events_to_local_orders([wrapped])
        self.assertEqual((item["state"], item["filled_quantity"], item["average_fill_price"], item["fee"]),
                         ("canceled", 1, 100, .05))

    def test_spot_stream_ack_requires_the_saved_client_id(self):
        from live_trader.execution_streams import parse_upbit_my_order
        from live_trader.verified_terminal_cache import spot_client_identifier

        for broker, symbol in (("binance", "BTCUSDT"), ("upbit", "KRW-BTC")):
            client = spot_client_identifier(broker, "local-key")
            for actual in ("", "manual", client):
                with self.subTest(broker=broker, actual=actual):
                    item = dict(order(symbol, broker), state="dispatch_pending", idempotency_key="local-key")
                    item["broker_request"]["identifier"] = client
                    state.STATE["orders"] = [item]
                    if broker == "binance":
                        event = parse_binance_execution_report(dict(
                            e="executionReport", s=symbol, c=actual, S="BUY", x="NEW", X="NEW", i=44,
                        ))
                    else:
                        event = parse_upbit_my_order(dict(
                            type="myOrder", uuid="44", code=symbol, identifier=actual,
                            state="wait", ask_bid="BID", executed_volume=0,
                        ))
                    normalized = dict(event, state="ACKNOWLEDGED", raw=event)
                    normalized.pop("raw_type")
                    state.apply_execution_events_to_local_orders([normalized])
                    self.assertEqual(item["state"], "acknowledged" if actual == client else "dispatch_pending")
                    self.assertFalse(item.get("filled_quantity"))

    def test_conflicts_and_ambiguous_ids_do_not_mutate_or_inherit_a_trace(self):
        for orders in ([dict(order(), broker_order_id="45")], [order(), order()],
                       [dict(order(), side="SELL")], [dict(order(), dry_run=True)]):
            with self.subTest(orders=orders):
                state.STATE["orders"] = orders
                state.STATE["order_trace_index"] = {"44": {"trace_id": "unscoped"}}
                self.assertEqual(0, state.apply_execution_events_to_local_orders([report()]))
                self.assertEqual(("", None), state.execution_event_trace_context(report()))

    def test_wrong_instrument_cannot_be_used_for_small_live_evidence(self):
        scope = {"schemaVersion": state.CANARY_SCOPE_SCHEMA_VERSION, "eligible": True,
                 "strategyId": "synthetic", "beforeLiveSmallAt": "2026-01-01T00:00:00+00:00"}
        stamp = "2026-01-01T00:00:01+00:00"
        row = dict(order(), mode="SMALL_LIVE", strategy_id="synthetic", created_at=stamp, canary_scope=scope)
        state.STATE["orders"] = [row]
        gate = dict(row, occurred_at=stamp)
        gate.pop("symbol")
        gate.pop("broker_request")
        self.enterContext(patch.object(state, "current_live_canary_scope", return_value=scope))
        for symbol, expected in (("BTCUSDT", 1), ("ETHUSDT", 0)):
            with self.subTest(symbol=symbol):
                result = state.live_small_execution_summary(
                    "synthetic", execution_events=[dict(report(symbol=symbol), occurred_at=stamp)], order_gate_events=[gate]
                )
                self.assertEqual(expected, result["fills"])

    def test_separate_symbols_do_not_collapse_and_legacy_fill_is_not_replayed(self):
        for futures in (False, True):
            with self.subTest(futures=futures), tempfile.TemporaryDirectory() as tmp:
                store = ProgramLedger(Path(tmp) / "live.sqlite")
                events = [report(symbol=s, futures=futures) for s in ("BTCUSDT", "ETHUSDT")]
                self.assertEqual(2, len(state.deduplicate_execution_events(events + events)))
                prefix = "binance-futures" if futures else "binance"
                legacy = dict(events[0], event_id=f"{prefix}:44:3:FILLED:2.0")
                store.record_execution_events([legacy])
                ids = [e["event_id"] for e in events]
                self.assertEqual({ids[0]}, store.existing_execution_event_ids(ids))
                store.record_execution_events([events[1]])
                self.assertEqual(set(ids), store.existing_execution_event_ids(ids))
                self.assertEqual(2, len(store.execution_event_rows()))

    def test_late_updates_cannot_reverse_a_fill_or_reopen_an_inactive_order(self):
        for first, last, expected in (
            ("FILLED", "NEW", "filled"), ("FILLED", "REJECTED", "filled"),
            ("FILLED", "PARTIALLY_FILLED", "filled"), ("FILLED", "CANCELED", "filled"),
            ("CANCELED", "NEW", "canceled"),
            ("REJECTED", "NEW", "broker_rejected"), ("PARTIALLY_FILLED", "NEW", "partially_filled"),
        ):
            with self.subTest(first=first, last=last):
                row = order()
                state.STATE["orders"] = [row]
                quantity = {"FILLED": 2, "PARTIALLY_FILLED": 1}.get(first, 0)
                state.apply_execution_events_to_local_orders([
                    report(first, units=quantity), report(last, units=int(last == "PARTIALLY_FILLED"), trade=4)
                ])
                self.assertEqual(expected, row["state"])
                self.assertEqual(quantity, row.get("filled_quantity", 0))

    def test_partial_during_cancel_keeps_reconciliation_until_terminal_report(self):
        for prior in ("cancel_pending", "unknown_cancel_result"):
            row = dict(order(), state=prior, cancel_request_id="pending", queue_state="reconcile_required")
            state.STATE["orders"] = [row]
            state.apply_execution_events_to_local_orders([report("PARTIALLY_FILLED", units=1)])
            self.assertEqual(1, row["filled_quantity"])
            self.assertEqual((prior, "reconcile_required"), (row["state"], row["queue_state"]))
            state.apply_execution_events_to_local_orders([report("CANCELED", units=0, trade=4)])
            self.assertEqual(("canceled", 1), (row["state"], row["filled_quantity"]))

    def test_without_oms_reject_impossible_final_quantity_but_allow_quote_order(self):
        for quantity in (0, 1, 3):
            row = order()
            state.STATE["orders"] = [row]
            state.apply_execution_events_to_local_orders([report(units=quantity)])
            self.assertEqual(("unknown", "reconcile_required"), (row["state"], row["queue_state"]))
        row = order()
        row["broker_request"]["order_type"] = "MARKET"
        row["broker_request"]["notional"] = 100
        state.STATE["orders"] = [row]
        state.apply_execution_events_to_local_orders([report(units=1)])
        self.assertEqual(("filled", 1), (row["state"], row["filled_quantity"]))

    def test_storage_failure_does_not_publish_oms_fill_or_double_credit_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            state.STATE["new_entries_blocked"] = False
            store = ProgramLedger(Path(tmp) / "local.sqlite")
            self.enterContext(patch.object(state, "PROGRAM_LEDGER", store))
            row = order()
            intent = state.OrderIntent(strategy_id="fixture", symbol="BTCUSDT", asset="crypto",
                                       side="BUY", quantity=2, reference_price=100, mode="LIVE", reason="fixture")
            managed, _ = state.LIVE_OMS.create(intent, row["idempotency_key"])
            for status in ("RISK_APPROVED", "SUBMITTING"):
                state.LIVE_OMS.transition(managed.order_id, status, "fixture")
            state.LIVE_OMS.acknowledge(managed.order_id, "44")
            row["oms_order_id"] = managed.order_id
            self.assertTrue(store.checkpoint_order_dispatch(row)["created"])
            state.STATE["orders"] = [row]
            fake = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
            fake.poll_execution_events.return_value = {"broker_id": "binance", "accounts": [], "positions": [], "events": []}
            traces = self.enterContext(patch.object(state, "record_new_execution_traces"))
            self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
            self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
            event = report("PARTIALLY_FILLED", units=1)
            self.enterContext(patch.object(state.LIVE_EXECUTION_STREAMS, "drain", return_value=[event]))
            with store.connection() as conn:
                conn.execute("""CREATE TRIGGER fail_write BEFORE UPDATE ON order_dispatch_journal
                                BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END""")
            with self.assertRaises(sqlite3.Error):
                state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
            self.assertEqual([], store.execution_event_rows())
            self.assertTrue(state.STATE["new_entries_blocked"])
            self.assertEqual("acknowledged", row["state"])
            self.assertEqual(0, managed.filled_quantity)
            self.assertEqual("acknowledged", store.order_dispatch_rows()[0]["state"])
            traces.assert_not_called()
            with store.connection() as conn:
                conn.execute("DROP TRIGGER fail_write")
            for _ in range(2):
                state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
            self.assertEqual(1, len(store.execution_event_rows()))
            self.assertEqual(1, managed.filled_quantity)
            self.assertEqual(1, row["filled_quantity"])
            self.assertAlmostEqual(0.01, managed.fee)
            self.assertTrue(state.LIVE_OMS.verify_event_chain(managed.order_id))

    def _isolated_execution_poll(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ledger = ProgramLedger(directory / "local.sqlite")
        row = order()
        ledger.checkpoint_order_dispatch(row)
        streams = state.ExecutionStreamManager(directory)
        self.enterContext(patch.object(state, "_ENTRY_GAP_REVISION", 0))
        self.enterContext(patch.object(state, "LIVE_EXECUTION_STREAMS", streams))
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", ledger))
        self.enterContext(patch.object(state, "ORDER_DIAGNOSTICS", None))
        self.enterContext(patch.object(state, "record_new_execution_traces"))
        self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
        self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
        self.enterContext(patch.object(state, "append_audit"))
        fake = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
        fake.poll_execution_events.return_value = dict(broker_id="binance", accounts=[], positions=[], events=[])
        state.STATE.update(orders=[row], new_entries_blocked=False, manual_new_entries_blocked=False,
                           execution_events={}, program_ledger={})

        def poll():
            return state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)

        return ledger, row, streams, fake, poll

    def test_uncommitted_stream_fill_survives_a_write_error_without_broker_replay(self):
        ledger, row, streams, fake, poll = self._isolated_execution_poll()
        partial = report("PARTIALLY_FILLED", units=1)
        final = report("FILLED", units=1, trade=4)
        streams._record("binance", partial)
        with patch.object(ledger, "record_execution_events", side_effect=sqlite3.OperationalError("locked")):
            for _ in range(2):
                with self.assertRaises(sqlite3.OperationalError):
                    poll()
                self.assertEqual([], ledger.execution_event_rows())
                self.assertEqual("acknowledged", row["state"])
                self.assertEqual(1, streams.snapshot()["brokers"]["binance"]["queuedEvents"])
                self.assertTrue(streams.has_queue_gap())
                self.assertTrue(state.STATE["new_entries_blocked"])
                self.assertEqual("UNVERIFIED", state.STATE["execution_events"]["read_coverage"]["binance"]["coverage"])
        with patch("live_trader.account_profiles.account_observation_scopes", return_value={"binance": "different"}):
            self.assertFalse(poll()["ok"])
            self.assertEqual([], ledger.execution_event_rows())
        streams._record("binance", final)
        self.assertTrue(poll()["ok"])
        self.assertFalse(streams.has_queue_gap())
        for event in (partial, final):
            streams._record("binance", event)
        self.assertTrue(poll()["ok"])
        self.assertEqual(2, len(ledger.execution_event_rows()))
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        stored, = ledger.order_dispatch_rows()
        self.assertEqual(("filled", 2, .02), (stored["state"], stored["filled_quantity"], stored["fee"]))
        self.assertTrue(all(call[0] == "poll_execution_events" for call in fake.method_calls))

    def test_bad_stream_report_and_write_failure_do_not_pin_later_fills(self):
        ledger, row, streams, fake, poll = self._isolated_execution_poll()
        bad = dict(report(), quantity="SENSITIVE")
        partial = report("PARTIALLY_FILLED", units=1)
        final = report("FILLED", units=1, trade=4)
        streams._record("binance", bad)
        streams._record("binance", partial)
        with patch.object(ledger, "record_execution_events", side_effect=sqlite3.OperationalError("locked")):
            with self.assertRaises(sqlite3.OperationalError):
                poll()
        self.assertEqual(2, streams.snapshot()["brokers"]["binance"]["queuedEvents"])
        self.assertEqual([], ledger.execution_event_rows())
        streams._record("binance", final)
        failed = poll()
        self.assertFalse(failed["ok"])
        self.assertNotIn("SENSITIVE", str(failed["errors"]))
        self.assertEqual("UNVERIFIED", failed["execution_events"]["read_coverage"]["binance"]["coverage"])
        state.automatic_live_promotion_sweep.assert_not_called()
        self.assertEqual(0, streams.snapshot()["brokers"]["binance"]["queuedEvents"])
        self.assertEqual(2, len(ledger.execution_event_rows()))
        self.assertEqual(("filled", 2, .02), (row["state"], row["filled_quantity"], row["fee"]))
        fake.poll_execution_events.return_value["events"] = [partial, final]
        self.assertTrue(poll()["ok"])
        self.assertEqual(2, len(ledger.execution_event_rows()))
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        self.assertTrue(state.STATE["new_entries_blocked"])

    def test_invalid_socket_and_rest_amounts_block_entry_but_keep_valid_neighbors(self):
        ledger, row, streams, fake, poll = self._isolated_execution_poll()
        streams._record("binance", report(units="not-a-number", trade=100))
        streams._record("binance", report("PARTIALLY_FILLED", units=1))
        streams._record("binance", dict(report(trade=101), price=float("nan")))
        self.assertFalse(poll()["ok"])
        self.assertEqual(1, row["filled_quantity"])
        self.assertEqual(1, len(ledger.execution_event_rows()))
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        state.STATE.update(new_entries_blocked=False, manual_new_entries_blocked=False)
        fake.poll_execution_events.return_value["events"] = [
            dict(report(trade=102), fee=[]),
            dict(report(trade=103), quantity="Infinity"),
            report(units=1, trade=4),
            dict(report(trade=104), terminal_executed_quantity="NaN"),
            dict(report(trade=105), raw_type=None, raw=report(units="bad-price")),
            None,
        ]
        result = poll()
        self.assertFalse(result["ok"])
        self.assertEqual(1, len(result["errors"]))
        self.assertEqual("UNVERIFIED", result["execution_events"]["read_coverage"]["binance"]["coverage"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        self.assertEqual(2, len(ledger.execution_event_rows()))
        self.assertEqual(("filled", 2, .02), (row["state"], row["filled_quantity"], row["fee"]))
        state.automatic_live_promotion_sweep.assert_not_called()

    def test_contradictory_fill_is_not_traced_as_ack_or_position_applied(self):
        for prior in ("filled", "acknowledged"):
            with self.subTest(prior=prior), patch.object(state, "DECISION_TRACE_STORE") as traces:
                state.STATE["orders"] = [dict(order(), state=prior, filled_quantity=2 if prior == "filled" else 0)]
                event = report(units=3)
                state.apply_execution_events_to_local_orders([event])
                state.record_new_execution_traces([event], set())
                self.assertEqual(["BLOCKED"], [c.kwargs["stage"] for c in traces.append.call_args_list])

    def test_completed_upbit_trade_followed_by_confirmation_has_no_second_delta(self):
        row = order("KRW-BTC", "upbit")
        state.STATE["orders"] = [row]
        trade = dict(report(), broker_id="upbit", symbol="KRW-BTC", cumulative_quantity=2, cumulative_fee=0.01)
        confirmation = dict(trade, event_id="upbit-confirmed", quantity_mode="cumulative", fee_mode="cumulative")
        state.apply_execution_events_to_local_orders([trade, confirmation])
        self.assertEqual("filled", row["state"])
        self.assertEqual(2, row["filled_quantity"])
        self.assertEqual(0, confirmation["quantity"])
        self.assertEqual(0, confirmation["fee"])

    def test_market_buy_does_not_call_only_the_last_trade_a_complete_fill(self):
        row = order()
        row["broker_request"].update(order_type="MARKET", notional=200)
        state.STATE["orders"] = [row]
        final = report(units=1)
        final["terminal_executed_quantity"] = "2"
        state.apply_execution_events_to_local_orders([final])
        self.assertEqual(("unknown", "reconcile_required", 1),
                         (row["state"], row["queue_state"], row["filled_quantity"]))
        self.assertEqual("unknown", final["state"])

    def test_full_stream_preserves_fills_and_invalidates_pending_release(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ledger = ProgramLedger(directory / "live.sqlite")
        ledger.checkpoint_order_dispatch(order())
        manager = state.ExecutionStreamManager(directory, on_queue_gap=state._block_entries_on_stream_gap)
        self.enterContext(patch.object(state, "_ENTRY_GAP_REVISION", 0))
        self.enterContext(patch.object(state, "LIVE_EXECUTION_STREAMS", manager))
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", ledger))
        self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value.poll_execution_events.return_value = {
            "broker_id": "binance", "accounts": [], "positions": [], "events": []}
        for name in ("record_new_execution_traces", "notify_new_live_fills", "automatic_live_promotion_sweep",
                     "snapshot", "append_audit", "_upbit_functional_durable_authority_open",
                     "_binance_functional_durable_authority_open"):
            self.enterContext(patch.object(state, name, return_value=False))
        self.enterContext(patch.object(state, "_safety_confirmation_identity", return_value={
            "provider": "GLOBAL", "suffix": "TEST", "fingerprint": "offline",
        }))
        state.STATE.update(orders=[order()], new_entries_blocked=True, manual_new_entries_blocked=False,
                           selected_deployment_id="", selected_strategy_id="", mode="MONITOR", dry_run=True)

        def challenge():
            issued = state.issue_safety_confirmation("NEW_ENTRIES_BLOCKED_OFF")
            return {"challengeId": issued["challengeId"], "token": issued["token"],
                    "typedPhrase": issued["expectedPhrase"]}

        def release(proof):
            return state.set_flag("new_entries_blocked", False, confirmed=True, safety_confirmation=proof)["ok"]

        old = challenge()
        manager._events["binance"] = deque([report("PARTIALLY_FILLED", units=1)], maxlen=1)
        with patch.object(manager._queue_space, "wait_for", return_value=False), self.assertRaises(RuntimeError):
            manager._record("binance", report("FILLED", units=1, trade=4))
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        self.assertFalse(release(challenge()))
        result = state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
        self.assertFalse(result["ok"])
        self.assertEqual("UNVERIFIED", state.STATE["execution_events"]["read_coverage"]["binance"]["coverage"])
        row, = ledger.order_dispatch_rows()
        self.assertEqual(("filled", 2, .02), (row["state"], row["filled_quantity"], row["fee"]))
        self.assertFalse(release(old))
        current = challenge()
        consume = state.consume_safety_confirmation

        def gap_after_approval(*args, **kwargs):
            response = consume(*args, **kwargs)
            self.assertTrue(response["ok"])
            state._block_entries_on_stream_gap()
            return response

        with patch.object(state, "consume_safety_confirmation", gap_after_approval):
            self.assertFalse(release(current))
        state._clear_automatic_entry_block()
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertTrue(release(challenge()))
        self.assertFalse(state.STATE["new_entries_blocked"])

    def test_stale_poller_adds_to_committed_quantity_and_replay_refreshes_memory(self):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "live.sqlite"
        ledger = ProgramLedger(path)
        ledger.checkpoint_order_dispatch(order())
        self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value.poll_execution_events.return_value = {
            "broker_id": "binance", "accounts": [], "positions": [], "events": []}
        self.enterContext(patch.object(state, "record_new_execution_traces"))
        self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
        self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
        first = report("PARTIALLY_FILLED", units=1)
        final = report("FILLED", units=1, trade=4)
        final["price"] = 200
        for batch, status, quantity, average in (
            ([first], "partially_filled", 1, 100),
            ([final], "filled", 2, 150),
            ([first, final], "filled", 2, 150),
        ):
            stale = order()
            state.STATE["orders"] = [stale]
            with patch.object(state, "PROGRAM_LEDGER", ProgramLedger(path)), patch.object(
                state.LIVE_EXECUTION_STREAMS, "drain", return_value=batch
            ):
                state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
            for current in (stale, ledger.order_dispatch_rows()[0]):
                self.assertEqual((status, quantity, average, quantity * .01),
                                 tuple(current.get(k) for k in ("state","filled_quantity","average_fill_price","fee")))
        self.assertEqual(2, len(ledger.execution_event_rows()))

    def test_fill_before_http_ack_survives_delayed_pending_writer(self):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "live.sqlite"
        ledger = ProgramLedger(path)
        pending = dict(order(), state="dispatch_pending", queue_state="reconcile_required", broker_order_id="-")
        ledger.checkpoint_order_dispatch(pending)
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", ProgramLedger(path)))
        self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value.poll_execution_events.return_value = {
            "broker_id": "binance", "accounts": [], "positions": [], "events": []}
        self.enterContext(patch.object(state, "record_new_execution_traces"))
        self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
        self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
        with patch.object(state.LIVE_EXECUTION_STREAMS, "drain", return_value=[report()]):
            state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
        self.assertEqual("filled", ledger.order_dispatch_rows()[0]["state"])
        self.assertFalse(ledger.update_order_dispatch(order(), pending_only=True))
        self.assertEqual(2, ledger.order_dispatch_rows()[0]["filled_quantity"])

    def test_fill_in_gap_between_saved_ack_and_local_publication_matches_only_by_exact_client_key(self):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "live.sqlite"
        ledger = ProgramLedger(path)
        original = order()
        ledger.checkpoint_order_dispatch(original)
        self.enterContext(patch.object(state, "PROGRAM_LEDGER", ledger))
        self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value.poll_execution_events.return_value = {
            "broker_id": "binance", "accounts": [], "positions": [], "events": []}
        self.enterContext(patch.object(state, "record_new_execution_traces"))
        self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
        self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
        unrelated = dict(report(trade=88), order_id="other")
        for event, expected in ((unrelated, False), (report(), True)):
            with patch.object(state.LIVE_EXECUTION_STREAMS, "drain", return_value=[event]):
                state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
            self.assertEqual(expected, state._use_committed_execution(original))
        self.assertEqual(("filled", 2), (original["state"],original["filled_quantity"]))

    def test_quote_buy_exceeding_budget_preserves_observation_for_review(self):
        row = order()
        row["broker_request"].update(order_type="MARKET", notional=150)
        state.STATE["orders"] = [row]
        state.apply_execution_events_to_local_orders([report(units=2)])
        self.assertEqual(("unknown", "reconcile_required", 2),
                         (row["state"], row["queue_state"], row["filled_quantity"]))

    def test_polled_partial_and_final_survive_reopening_the_dispatch_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "live.sqlite"
            store = ProgramLedger(path)
            row = order()
            self.assertTrue(store.checkpoint_order_dispatch(row)["created"])
            state.STATE["orders"] = [row]
            fake = self.enterContext(patch.object(state, "LiveBrokerRouter")).return_value
            fake.poll_execution_events.return_value = {"broker_id": "binance", "accounts": [], "positions": [], "events": []}
            self.enterContext(patch.object(state, "record_new_execution_traces"))
            self.enterContext(patch.object(state, "notify_new_live_fills", return_value=0))
            self.enterContext(patch.object(state, "automatic_live_promotion_sweep", return_value=[]))
            first = report("PARTIALLY_FILLED", units=1)
            final = report("FILLED", units=1, trade=4)
            first["occurred_at"] = "2026-12-16 23:59:58"
            final["occurred_at"] = "2026-12-17 00:00:03"
            for batch, expected, filled in (
                ([first, first], "partially_filled", 1),
                ([first, final], "filled", 2),
                ([final], "filled", 2),
            ):
                with patch.object(state, "PROGRAM_LEDGER", ProgramLedger(path)), patch.object(
                    state.LIVE_EXECUTION_STREAMS, "drain", return_value=batch
                ):
                    result = state.poll_execution_events("binance", force_snapshot=True, include_snapshot=False)
                    self.assertTrue(result["ok"], result.get("errors"))
                    rows = state.merge_recovered_orders([], state.durable_dispatch_orders_for_restore())
                self.assertEqual(expected, rows[0]["state"])
                self.assertEqual(filled, rows[0]["filled_quantity"])
                self.assertAlmostEqual(filled * 0.01, rows[0]["fee"])
                state.STATE["orders"] = rows
            self.assertEqual(2, len(store.execution_event_rows()))
            self.assertEqual(
                [final["occurred_at"], first["occurred_at"]],
                [row["occurred_at"] for row in store.execution_event_rows()],
            )
            self.assertFalse(store.checkpoint_order_dispatch(order())["created"])
