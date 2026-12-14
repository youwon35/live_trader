"""Synthetic dispatch, fill and account observations only. Never import the runtime."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import unittest

from live_trader.order_diagnostics import _build_report
from live_trader.verification_evidence import build_verification_evidence


class VerificationEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 15, 1, 15, tzinfo=timezone.utc)
        self.broker = "binance"
        self.order = dict(broker_id=self.broker, order_id="private-client-1", idempotency_key="private-key",
                          broker_order_id="private-ticket", mode="SMALL_LIVE", dry_run=False,
                          account="private-account", symbol="BTCUSDT", side="BUY", state="filled",
                          qty=2, filled_quantity=2, notional=200, expected_fee="0.2", created_at=self.at(20))
        self.event = dict(broker_id=self.broker, order_id="private-key", event_id="private-event",
                          broker_order_id="private-ticket", symbol="BTCUSDT", side="BUY", state="filled",
                          occurred_at=self.at(10), quantity=2, price=100, fee="0.2", fee_currency="USDT",
                          account="private-account", raw={"token": "private-secret"})
        self.cache = {}
        self.execution = {}
        self.data = dict(orders=[self.order], events=[], cash=[], positions=[], truncated=set())
        self.percent = None

    def at(self, seconds):
        return (self.now - timedelta(seconds=seconds)).isoformat()

    def persisted(self, event):
        return {**event, "raw": deepcopy(event)}

    def capture(self, *events):
        self.data["events"] = [self.persisted(e) for e in events]
        report, _ = _build_report(self.broker, self.data, self.cache, self.execution, None,
                                  self.now, "manual", self.percent)
        args = (self.broker, self.data, self.cache, report, self.now)
        before = deepcopy(args)
        result = build_verification_evidence(*args)
        self.assertEqual(before, args)
        for value in ("private", "BTCUSDT", "0.2", "token", "idempotency", "account_id", "broker_order_id"):
            self.assertNotIn(value, json.dumps(result))
        return result

    def first(self):
        return self.capture(self.event)[0]

    def test_exact_buy_confirms_only_matched_stages(self):
        row = self.first()
        self.assertRegex(row["order_key"], r"^[a-f0-9]{64}$")
        self.assertEqual("ordinary", row["kind"])
        self.assertEqual("buy", row["side"])
        self.assertEqual(self.at(20), row["ordered_at"])
        for stage in ("acceptance", "fill", "fee"):
            self.assertEqual("verified", row[stage]["status"])
        for stage in ("sale", "settlement", "balance"):
            self.assertEqual("unknown", row[stage]["status"])

    def test_report_alias_and_late_ack_do_not_change_dispatch_key(self):
        original = self.first()
        self.order.update(state="dispatch_pending", broker_order_id="-")
        self.data["orders"].insert(0, dict(self.order, order_id="other", idempotency_key="second"))
        first, prior = self.capture()
        self.assertEqual(original["order_key"], prior["order_key"])
        self.assertNotEqual(first["order_key"], prior["order_key"])
        self.assertEqual("O0002", prior["reference"])
        self.assertEqual("unknown", prior["acceptance"]["status"])
        self.order["account"] = "other"
        self.assertNotEqual(original["order_key"], self.capture()[1]["order_key"])

    def test_same_instrument_sell_never_closes_unrelated_buy(self):
        sale = dict(self.order, side="SELL", broker_order_id="private-ticket-2",
                    order_id="private-order-2", idempotency_key="private-key-2")
        self.data["orders"].append(sale)
        buy, sold = self.capture(self.event, dict(self.event, side="SELL", event_id="private-event-2",
                                                  broker_order_id=sale["broker_order_id"], order_id="private-key-2"))
        self.assertEqual("unknown", buy["sale"]["status"])
        self.assertEqual("verified", sold["sale"]["status"])
        self.assertEqual("unknown", sold["settlement"]["status"])

    def test_skips_simulated_without_shifting_report_references(self):
        self.data["orders"] = [dict(self.order, dry_run=True), dict(self.order, mode="PAPER"),
                               dict(self.order, simulated=True), self.order]
        only, = self.capture(self.event)
        self.assertEqual("O0003", only["reference"])

    def test_simulated_or_unproven_events_cannot_verify_live_fill(self):
        for fields in (dict(dry_run=True), dict(mode="paper"), dict(simulated=True), dict(simulated="false"),
                       dict(raw={"simulated": True}), dict(financial_projection_proven=False)):
            with self.subTest(fields=fields):
                row = self.capture(dict(self.event, **fields))[0]
                self.assertNotEqual("verified", row["fill"]["status"])

    def test_unknown_modes_never_certify_and_functional_tests_are_separate(self):
        for changes in (dict(mode="MONITOR"), dict(dry_run="false"), dict(mode=None), dict(promotion_eligible=False)):
            with self.subTest(changes=changes):
                self.data["orders"] = [dict(self.order, **changes)]
                row = self.first()
                self.assertEqual("unclassified", row["kind"])
                self.assertNotEqual("verified", row["fill"]["status"])
        self.data["orders"] = [dict(self.order, execution_purpose="FUNCTIONAL_TEST", promotion_eligible=False)]
        row = self.first()
        self.assertEqual("functional", row["kind"])
        self.assertEqual("verified", row["fill"]["status"])

    def test_acceptance_is_not_a_fill(self):
        self.order.update(state="acknowledged", filled_quantity=0)
        self.event.update(state="accepted", quantity=0, price=0)
        row = self.first()
        self.assertEqual("verified", row["acceptance"]["status"])
        self.assertEqual("unknown", row["fill"]["status"])
        self.assertEqual("unknown", row["fee"]["status"])
        self.assertNotEqual("verified", self.capture()[0]["acceptance"]["status"])

    def test_rejection_and_pending_cancel_are_not_success(self):
        self.order["state"] = self.event["state"] = "rejected"
        self.event["quantity"] = 0
        self.assertEqual("blocked", self.first()["acceptance"]["status"])
        self.order["state"] = self.event["state"] = "cancel_pending"
        self.assertNotEqual("verified", self.first()["fill"]["status"])

    def test_terminal_cancellation_and_rejection_conflict_is_unverified(self):
        self.order["state"] = "canceled"
        self.event.update(state="canceled", quantity=0)
        row, = self.capture(self.event, dict(self.event, state="rejected", event_id="reject"))
        for key in ("acceptance", "fill", "fee", "sale"):
            self.assertNotEqual("verified", row[key]["status"])

    def test_unknown_side_uses_lowercase_and_cannot_confirm(self):
        self.order["side"] = self.event["side"] = "-"
        row = self.first()
        self.assertEqual("unknown", row["side"])
        self.assertEqual("unknown", row["fill"]["status"])

    def test_partial_fill_and_later_cancel_are_not_final_fill(self):
        self.order.update(state="partially_filled", filled_quantity=1)
        self.event.update(state="partial", quantity=1)
        row = self.first()
        self.assertEqual("부분 체결", row["fill"]["label"])
        self.assertEqual("attention", row["fee"]["status"])
        self.order["state"] = "canceled"
        row, = self.capture(self.event, dict(self.event, state="canceled", quantity=0, event_id="cancel"))
        self.assertEqual("부분 체결", row["fill"]["label"])
        self.assertEqual("unknown", row["settlement"]["status"])

    def test_legacy_time_only_never_assumes_todays_date(self):
        self.order["created_at"] = "17:21:22"
        self.assertIsNone(self.first()["ordered_at"])
        for stamp in (self.at(-2), self.at(30), "08:40:00", "unknown"):
            self.order["created_at"] = self.at(20)
            self.event["occurred_at"] = stamp
            self.assertNotEqual("verified", self.first()["fill"]["status"])

    def test_mismatched_or_duplicate_identifiers(self):
        for fields in (dict(account="other"), dict(order_id="other"), dict(symbol="OTHER"),
                       dict(raw={"broker_order_id": "other"}), dict(event_id="")):
            row, = self.capture(dict(self.event, **fields))
            self.assertNotEqual("verified", row["acceptance"]["status"])
            self.assertNotEqual("verified", row["fill"]["status"])
        self.assertNotEqual("verified", self.capture(self.event, self.event)[0]["fill"]["status"])
        self.data["orders"].append(dict(self.order, order_id="other", idempotency_key="other"))
        self.assertTrue(all(row["fill"]["status"] != "verified" for row in self.capture(self.event)))

    def test_truncated_history_never_confirms_order(self):
        for dimension in ("orders", "events"):
            self.data["truncated"] = {dimension}
            row = self.first()
            self.assertEqual("unknown", row["fill"]["status"])
            self.assertEqual("unknown", row["fee"]["status"])

    def test_kis_requires_exact_composite_identity_complete_read_and_confirmed_state(self):
        self.broker = "kis"
        identity = dict(broker_id="kis", broker_order_id="123", symbol="005930",
                        order_date="20261215", organization_no="0001")
        self.order.update(**identity)
        self.event.update(**identity, fee_currency="KRW", actual_fee_observed=False)
        self.assertNotEqual("verified", self.first()["fill"]["status"])
        truth = dict(complete=True, fresh=True, observedAt=self.at(5),
                     orders=[dict(identity, state="filled")])
        self.execution = dict(
            kis_truth=truth,
            broker_observations={"kis": dict(status="success", observedAt=self.at(5),
                                             executionReadScope="KIS_DOMESTIC_ONLY")},
            read_coverage={"kis": dict(status="success", coverage="COMPLETE_ORDER_EXECUTION_READ")},
        )
        self.assertEqual("verified", self.first()["fill"]["status"])
        for changes in (dict(fresh=False), dict(complete=False), dict(ambiguousBrokerOrderIds=["123"]),
                        dict(orders=[]), dict(orders=[dict(identity, state="canceled")]),
                        dict(orders=[dict(identity, state="filled", organization_no="9999")])):
            with self.subTest(changes=changes):
                self.execution["kis_truth"] = dict(truth, **changes)
                row = self.first()
                self.assertNotEqual("verified", row["acceptance"]["status"])
                self.assertNotEqual("verified", row["fill"]["status"])

    def test_price_or_state_disagreement_with_the_persisted_record_is_not_a_match(self):
        self.data["events"] = [self.persisted(self.event)]
        for changes in (dict(price=3), dict(state="partial"), dict(quantity=12), dict(occurred_at=self.at(-10))):
            event = self.data["events"][0]
            event["raw"] = {**self.event, **changes}
            report, _ = _build_report(self.broker, self.data, self.cache, {}, None, self.now, "automatic", None)
            row, = build_verification_evidence(self.broker, self.data, self.cache, report, self.now)
            self.assertNotEqual("verified", row["fill"]["status"])

    def test_input_rates_unobserved_zero_or_unmatched_currency_never_verify_fees(self):
        self.order.pop("expected_fee")
        self.percent = "0.1"
        self.assertEqual("입력률 비교", self.first()["fee"]["label"])
        self.percent = None
        self.order.update(expected_fee="0")
        self.event.update(fee="0", actual_fee_observed=True)
        self.assertEqual("verified", self.first()["fee"]["status"])
        self.event.update(actual_fee_observed=False)
        self.assertEqual("unknown", self.first()["fee"]["status"])
        self.event.update(actual_fee_observed=True, fee_currency="USDC")
        self.assertNotEqual("verified", self.first()["fee"]["status"])
        self.event.update(fee_currency="USDT", fee="0.3")
        self.assertEqual("차이 발견", self.first()["fee"]["label"])

    def test_fill_evidence_is_independent_of_fee_verification(self):
        for fields in (dict(actual_fee_observed=False), dict(fee_currency="USDC"),
                       dict(fee="0.3"), dict(fee=None), dict(fee_currency=None)):
            with self.subTest(fields=fields):
                row, = self.capture(dict(self.event, **fields))
                self.assertEqual("verified", row["fill"]["status"])
                self.assertNotEqual("verified", row["fee"]["status"])
        self.order.pop("expected_fee")
        row = self.first()
        self.assertEqual("verified", row["fill"]["status"])
        self.assertNotEqual("verified", row["fee"]["status"])

    def test_missing_fee_cannot_hide_quantity_or_price_mismatch(self):
        self.event.update(fee=None)
        for changes in (dict(filled_quantity=3), dict(qty=1), dict(average_fill_price="37"),
                        dict(last_execution_event_id="missing"), dict(state="partially_filled")):
            self.data["orders"] = [dict(self.order, **changes)]
            self.assertNotEqual("verified", self.first()["fill"]["status"])

    def test_balance_equality_or_posting_flags_cannot_prove_settlement(self):
        self.order.update(settlement_status="posted", settled=True)
        self.event.update(finalPostingAuthority=True)
        key = dict(broker_id=self.broker, account="private-account", currency="USDT")
        self.data["cash"] = [dict(key, cash=123, updated_at=self.at(7))]
        self.cache.update(accounts=[dict(key, broker_cash=123)], positions=[], errors=[],
                          successful_account_brokers=[self.broker],
                          account_observations={self.broker: dict(observedAt=self.at(5))})
        row = self.first()
        self.assertEqual("잔고 대조", row["balance"]["label"])
        self.assertEqual("attention", row["balance"]["status"])
        self.assertEqual("unknown", row["settlement"]["status"])
        self.cache["accounts"][0]["broker_cash"] = 400
        self.assertEqual("잔고 차이", self.first()["balance"]["label"])
        self.cache["account_observations"][self.broker]["observedAt"] = self.at(12)
        self.assertEqual("unknown", self.first()["balance"]["status"])

    def test_missing_ids_or_broker_mismatch_rejected(self):
        with self.assertRaises(ValueError):
            build_verification_evidence("kis", self.data, self.cache, {"broker_id": "upbit"}, self.now)
        self.order["idempotency_key"] = ""
        with self.assertRaises(ValueError):
            self.first()
