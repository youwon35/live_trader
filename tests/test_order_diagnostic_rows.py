"""Synthetic dispatch/event rows only. No runtime state or broker connections."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from live_trader.execution_streams import parse_binance_execution_report, parse_upbit_my_order
from live_trader.order_diagnostic_rows import build_order_diagnostic_rows
from live_trader.program_ledger import ProgramLedger


def order(**changes):
    return {
        "broker_id": "binance", "broker_order_id": "broker-secret", "order_id": "local-secret",
        "idempotency_key": "client-secret", "symbol": "BTCUSDT", "side": "BUY", "state": "filled",
        "filled_quantity": "2", "expected_fee": "0.2", "qty": "2", "notional": "200",
        **changes,
    }


def event(**changes):
    return {
        "broker_id": "binance", "broker_order_id": "broker-secret", "order_id": "client-secret",
        "event_id": "event-secret", "symbol": "BTCUSDT", "side": "BUY", "state": "FILLED",
        "quantity": "2", "price": "100", "fee": "0.2", "fee_currency": "USDT",
        **changes,
    }


def diagnose(local, *events):
    return build_order_diagnostic_rows([local], list(events))[0]


class OrderDiagnosticsTest(unittest.TestCase):
    def test_fee_percent_is_only_a_quote_currency_estimate_for_the_filled_amount(self):
        local = order(expected_fee=None)
        for amount, expected in (("0", "0"), ("0.1", "0.2"), ("0.00000001", "0.00000002"), ("100", "200")):
            row = build_order_diagnostic_rows([local], [event()], fee_percent=amount)[0]
            self.assertEqual(("input", expected, "USDT"),
                             (row["fee_basis"], row["expected_fee"], row["expected_fee_currency"]))
            self.assertEqual("match" if amount == "0.1" else "review", row["status"])
        keep = build_order_diagnostic_rows([order()], [event()], fee_percent="1")[0]
        self.assertNotIn("fee_basis", keep)
        self.assertEqual("0.2", keep["expected_fee"])
        different = build_order_diagnostic_rows([local], [event(fee_currency="BNB")], fee_percent="1")[0]
        self.assertIsNone(different["expected_fee"])
        partial = build_order_diagnostic_rows(
            [dict(local, state="partially_filled", filled_quantity="0.5")],
            [event(quantity="0.5", state="partially_filled")], fee_percent="0.1"
        )[0]
        self.assertEqual(("review", "0.05"), (partial["status"], partial["expected_fee"]))
        self.assertIn("입력한", "".join(partial["issues"]))

    def test_invalid_percent_cannot_produce_an_estimate(self):
        for invalid in ("1e-5", "1,00", "0.000000001", "100.0001", "NaN", -1, True, "5%"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                build_order_diagnostic_rows([order()], [event()], fee_percent=invalid)

    def test_decimal_strings_are_preserved_and_private_fields_stay_hidden(self):
        local = order(account="account-secret", filled_quantity="0.123456789123456789",
                      broker_request={"quantity": "0.123456789123456789", "price": "100", "order_type": "LIMIT"})
        trade = event(quantity="0.123456789123456789", raw={"secret": "not for export"})
        before = deepcopy((local, trade))
        row = diagnose(local, trade)
        self.assertEqual((local, trade), before)
        self.assertEqual("match", row["status"])
        self.assertEqual("12.3456789123456789", row["requested_amount"])
        self.assertEqual(row["requested_amount"], row["filled_amount"])
        self.assertEqual("0", row["remaining_quantity"])
        self.assertNotIn("secret", json.dumps(row))
        self.assertNotIn("BTCUSDT", json.dumps(row))

    def test_real_ledger_envelope_reopens_without_fee_or_fill_loss(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "example.sqlite3"
            ledger = ProgramLedger(path)
            ledger.checkpoint_order_dispatch(order())
            wire = parse_binance_execution_report({
                "e": "executionReport", "i": "broker-secret", "c": "client-secret", "t": 123,
                "S": "BUY", "s": "BTCUSDT", "X": "FILLED", "l": "2", "L": "100", "n": "0.2", "N": "USDT",
            })
            ledger.record_execution_events([event(raw=wire, event_id=wire["event_id"])])
            fresh = ProgramLedger(path)
            row = build_order_diagnostic_rows(fresh.order_dispatch_rows(), fresh.execution_event_rows())[0]
            self.assertEqual("match", row["status"])
            self.assertEqual(("0.2", "USDT"), (row["actual_fee"], row["fee_currency"]))

    def test_pending_partial_and_later_confirmation_do_not_double_count(self):
        first = event(state="partially_filled", quantity="0.5", price="98", fee="0.05")
        local = order(state="cancel_pending", cancel_request_id="secret", filled_quantity="0.5")
        pending = diagnose(local, first)
        self.assertEqual(("review", "pending"), (pending["status"], pending["cancel_status"]))
        self.assertEqual(("0.5", "1.5", "49"),
                         (pending["filled_quantity"], pending["remaining_quantity"], pending["filled_amount"]))
        cancel = event(state="canceled", event_id="cancel", quantity=0, fee=0)
        done = diagnose(dict(local, state="canceled"), cancel, first)
        self.assertEqual("confirmed", done["cancel_status"])
        self.assertEqual("0.05", done["actual_fee"])
        self.assertEqual("1.5", done["remaining_quantity"])

    def test_cancel_ack_alone_and_conflicting_terminal_evidence_are_not_success(self):
        local = order(state="unknown_cancel_result", cancel_request_id="secret")
        self.assertEqual("unknown", diagnose(local)["cancel_status"])
        self.assertEqual("filled", diagnose(local, event())["cancel_status"])
        conflicting = diagnose(local, event(), event(event_id="cancel", quantity=0, state="canceled"))
        self.assertEqual("mismatch", conflicting["status"])
        self.assertEqual("unknown", conflicting["broker_state"])
        self.assertNotEqual("confirmed", conflicting["cancel_status"])

    def test_failed_join_never_donates_a_fill(self):
        for changes in ({"side": "SELL"}, {"symbol": "BTCUSDC"}, {"symbol": ""},
                        {"broker_id": "binance-futures"}, {"order_id": "wrong-client"},
                        {"account_fingerprint": "b"}, {"broker_order_id": "-"}, {"trace_id": "another"}):
            with self.subTest(changes=changes):
                row = diagnose(order(account_fingerprint="a", trace_id="first"), event(**changes))
                self.assertEqual("review", row["status"])
                self.assertIsNone(row["filled_quantity"])
        self.assertFalse(build_order_diagnostic_rows([order(dry_run=True)], []))
        missing = build_order_diagnostic_rows([], [event()])[0]
        self.assertEqual(("review", "missing", "E0001"),
                         (missing["status"], missing["local_state"], missing["reference"]))

    def test_duplicate_order_and_duplicate_event_do_not_inflate_totals(self):
        rows = build_order_diagnostic_rows([order(), order(order_id="b")], [event()])
        self.assertEqual(2, len(rows))
        self.assertTrue(all(r["status"] == "review" and r["filled_quantity"] is None for r in rows))
        duplicate = diagnose(order(), event(), event())
        self.assertEqual(("review", "2"), (duplicate["status"], duplicate["filled_quantity"]))

    def test_different_event_ids_cannot_book_the_same_trade_twice(self):
        a = event(raw_type="binance_execution_report", event_id="binance:44:3:FILLED:2:symbol=BTCUSDT")
        b = dict(a, event_id="binance:44:3:PARTIALLY_FILLED:2:symbol=BTCUSDT", state="partially_filled")
        row = diagnose(order(), a, b)
        self.assertEqual(("review", "2", "0.2"), (row["status"], row["filled_quantity"], row["actual_fee"]))

    def test_stale_partial_fee_is_not_the_final_fee_and_unknown_zero_stays_missing(self):
        early = event(quantity="1", cumulative_quantity="1", cumulative_fee="0.1", state="partially_filled")
        later = event(event_id="final", quantity="1", cumulative_quantity="2", actual_fee_observed=False)
        row = diagnose(order(), later, early)
        self.assertIsNone(row["actual_fee"])
        self.assertEqual("review", row["status"])
        unknown = event(fee=0, raw_type="binance_execution_report")
        self.assertIsNone(diagnose(order(), unknown)["actual_fee"])
        self.assertEqual("0", diagnose(order(), dict(unknown, actual_fee_observed=True))["actual_fee"])

    def test_nested_conflicting_account_or_invalid_cumulative_quantity_cannot_be_matched(self):
        row = diagnose(order(metadata={"native_account_fingerprint": "a"}), event(raw={"account_fingerprint": "b"}))
        self.assertIsNone(row["filled_amount"])
        self.assertIsNone(diagnose(order(), event(cumulative_quantity="NaN"))["filled_amount"])
        self.assertEqual("mismatch", diagnose(order(average_fill_price="98"), event())["status"])

    def test_budget_buy_uses_quote_and_never_guesses_requested_units(self):
        local = order(broker_request={"order_type": "MARKET", "quantity": 123, "native_spot_quote_amount": "198.2"})
        row = diagnose(local, event())
        self.assertEqual("mismatch", row["status"])
        self.assertEqual("198.2", row["requested_amount"])
        self.assertIsNone(row["requested_quantity"])
        self.assertIsNone(row["remaining_quantity"])

    def test_upbit_deltas_and_cumulative_confirmation_are_counted_once_in_either_order(self):
        local = order(broker_id="upbit", symbol="KRW-BTC", broker_request={"order_type": "price", "price": 200},
                      expected_fee_currency="KRW")
        common = {"type": "myOrder", "uuid": "broker-secret", "identifier": "client-secret",
                  "code": "KRW-BTC", "ask_bid": "BID", "paid_fee": "0.2", "executed_volume": "2"}
        trade = parse_upbit_my_order(dict(common, state="trade", trade_uuid="t", volume="2",
                                          remaining_volume=0, price=100, trade_fee="0.2"))
        terminal = parse_upbit_my_order(dict(common, state="done", price=200))
        for a, b in ((terminal, trade), (trade, terminal)):
            row = diagnose(local, a, b)
            self.assertEqual("match", row["status"])
            self.assertEqual(("2", "200", "0.2"), (row["filled_quantity"], row["filled_amount"], row["actual_fee"]))
        # A budget in the PRICE field is not the average unit price.
        row = diagnose(local, terminal)
        self.assertIsNone(row["filled_amount"])
        self.assertEqual("review", row["status"])

    def test_kis_requires_composite_identity_and_ignores_unobserved_zero_fee(self):
        local = order(symbol="005930.KS", broker_id="kis", broker_order_key="20260102:001:broker-secret")
        detail = {"quantity_mode": "cumulative", "cumulative_average_price": 100, "cumulative_quantity": 2,
                  "cost_status": "UNKNOWN", "broker_order_key": local["broker_order_key"]}
        broker = event(broker_id="kis", symbol=local["symbol"], order_id="", raw={"raw": detail}, fee=0)
        row = diagnose(local, broker)
        self.assertEqual(("2", "200", "KRW"), (row["filled_quantity"], row["filled_amount"], row["currency"]))
        self.assertIsNone(row["actual_fee"])
        self.assertIsNone(diagnose(dict(local, broker_order_identity_verified=False), broker)["filled_quantity"])
        for key in ("", "20260103:001:broker-secret", "20260102:002:broker-secret"):
            self.assertIsNone(diagnose(dict(local, broker_order_key=key), broker)["filled_quantity"])

    def test_missing_and_different_fee_assets_are_not_summed_or_guessed(self):
        for changes in ({"actual_fee_observed": False, "fee": 0}, {"fee_currency": None}, {"fee": "NaN"}):
            with self.subTest(changes=changes):
                row = diagnose(order(), event(**changes))
                self.assertIsNone(row["actual_fee"])
                self.assertEqual("review", row["status"])
        mixed = diagnose(order(), event(quantity=1), event(event_id="t2", quantity=1, fee_currency="BTC"))
        self.assertIsNone(mixed["actual_fee"])
        units = diagnose(order(), event(fee_currency="BNB"))
        self.assertEqual(("review", "USDT", "BNB"), (units["status"], units["expected_fee_currency"], units["fee_currency"]))
        self.assertEqual("mismatch", diagnose(order(), event(fee="0.3"))["status"])

    def test_incomplete_event_history_or_malformed_data_does_not_pass(self):
        self.assertEqual("review", diagnose(order(last_execution_event_id="absent"), event())["status"])
        self.assertEqual("review", diagnose({}, {})["status"])
        self.assertEqual("review", diagnose({})["status"])
        for value in (True, "NaN", "1e999999", -1, [], {}, "1_000", "1,00", "Infinity"):
            with self.subTest(value=value):
                row = diagnose(order(), event(quantity=value))
                self.assertIsNone(row["filled_quantity"])
                self.assertEqual("review", row["status"])
        self.assertEqual("mismatch", diagnose(order(), event(quantity="3"))["status"])

    def test_old_trade_before_order_date_cannot_fill_a_reused_number(self):
        local = order(created_at="2026-01-02T09:00:00+09:00")
        stale = diagnose(local, event(occurred_at="2026-01-01T23:59:59Z"))
        self.assertIsNone(stale["filled_quantity"])
        self.assertEqual("review", stale["status"])
        incomplete = diagnose(local, event(occurred_at="2026-01-02T00:00:01Z", quantity="1"))
        self.assertEqual(("mismatch", "1"), (incomplete["status"], incomplete["remaining_quantity"]))

    def test_applied_cumulative_and_zero_delta_confirmation_use_accepted_amount_once(self):
        a = event(event_id="a", quantity="0.5", price="98", fee="0.05", state="partially_filled")
        b = event(quantity="1.5", price="100", fee="0.15", applied_quantity_mode="incremental",
                  quantity_mode="cumulative", cumulative_quantity="2", cumulative_average_price="99.5")
        c = dict(b, event_id="c", quantity=0, price=0, fee=0)
        row = diagnose(order(), c, b, a)
        self.assertEqual(("match", "2", "199", "0.2"),
                         (row["status"], row["filled_quantity"], row["filled_amount"], row["actual_fee"]))
