from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from live_trader import brokers
from live_trader.settled_cash_dispatch import recheck_kis_cash_wire
from trading_runtime.cash_reservations import CashReservationEvidence, cash_order_cost_units
from trading_runtime.order_coordination import NATIVE_TOSS_OWNER_PREFIX, OrderCoordinator, credential_account_identity, currency_units
from trading_runtime.toss_securities import TossClient


def _digest(value):
    return sha256(value.encode()).hexdigest()


def exact_synthetic_cash_evidence(wire, *, observed_at=None):
    return CashReservationEvidence(
        broker=wire.broker, account_identity=wire.account_identity, currency=wire.currency, unit_scale=8,
        request_hash=wire.request_hash, observed_at=time.time() if observed_at is None else observed_at,
        settled_cash_units=currency_units("1000000", unit_scale=8), outstanding_buy_units=0,
        order_cost_units=cash_order_cost_units(wire.quantity, wire.limit_price, "1", unit_scale=8),
        evidence_hash=_digest("complete synthetic settled cash and outstanding orders"),
        authority_hash=_digest("exact synthetic account and order authority"),
    )


_SETTINGS = {
    "KIS_ACCOUNT_NO": "12345678", "KIS_ACCOUNT_PRODUCT_CODE": "01", "KIS_APP_KEY": "fake-live-kis-key",
    "KIS_APP_SECRET": "fake-live-kis-secret", "KIS_BASE_URL": "", "KIS_ENV": "real",
    "KIS_OVERSEAS_FUNDING_MODE": "FOREIGN_CASH", "TOSS_CLIENT_ID": "fake-live-toss-id",
    "TOSS_CLIENT_SECRET": "fake-live-toss-secret", "TOSS_ACCOUNT_SEQ": "7",
}


class LiveCashFixture:
    def __init__(self, coordinator, broker, *, observe=None, owner="live-runtime:cash-live", before_kis_wire=None):
        self.coordinator, self.broker, self.owner = coordinator, broker, owner
        self.sent = []
        self.canceled = []
        self.reads = []
        self.account_number = "12345678901"
        self.settings = dict(_SETTINGS)
        self.observe = observe or self.default_snapshot
        self.before_kis_wire = before_kis_wire
        self.router = brokers.LiveBrokerRouter(order_coordinator=coordinator, coordination_owner_id=owner,
            cash_proof_reader=self.read_cash_proof,
            coordination_funds_reader=lambda _: self.unexpected_buying_power())

    @staticmethod
    def unexpected_buying_power():
        raise AssertionError("The ordinary buying-power fallback cannot authorize a cash buy")

    def default_snapshot(self, request_hash, amount_units, observed_at, *, account_identity):
        return CashReservationEvidence(
            broker=self.broker, account_identity=account_identity, currency="KRW", unit_scale=8,
            request_hash=request_hash, observed_at=observed_at,
            settled_cash_units=currency_units("100", unit_scale=8),
            outstanding_buy_units=currency_units("20", unit_scale=8), order_cost_units=amount_units,
            evidence_hash=_digest("synthetic settled cash and all pending buys"),
            authority_hash=_digest("synthetic same-account exact order permission"),
        )

    def read_cash_proof(self, wire):
        units = cash_order_cost_units(wire.quantity, wire.limit_price, "1", unit_scale=8)
        return self.observe(wire.request_hash, units, self.coordinator.clock(), account_identity=wire.account_identity)

    def fake_kis_send(self, prepared):
        if self.before_kis_wire:
            self.before_kis_wire()
        recheck_kis_cash_wire(prepared.url, prepared.body, prepared.headers)
        self.sent.append(dict(prepared.body))
        return {"ok": True, "json": {"rt_cd": "0", "output": {"ODNO": "1234567"}}}

    def toss_client(self, *, read_only=True, settings=None):
        return TossClient.from_settings(settings or self.settings, read_only=read_only,
            state_dir=self.coordinator.path.parent / "toss-fake", transport=self.toss_transport)

    def toss_transport(self, method, url, headers, data, timeout):
        if method == "POST" and url.endswith("/oauth2/token"):
            return 200, {}, {"access_token": "fixture-token", "token_type": "bearer", "expires_in": 3600}
        if method == "GET" and url.endswith("/api/v1/accounts"):
            self.reads.append(("accounts", None))
            return 200, {}, {"result": [{"accountSeq": 7, "accountType": "BROKERAGE", "accountNo": self.account_number}]}
        if method == "GET" and url.endswith("/api/v1/buying-power?currency=KRW"):
            self.reads.append(("buying-power", headers.get("X-Tossinvest-Account")))
            return 200, {}, {"result": {"currency": "KRW", "cashBuyingPower": "1000000"}}
        if method == "POST" and url.endswith("/api/v1/orders"):
            body = json.loads(data)
            self.sent.append(body)
            return 200, {}, {"result": {"clientOrderId": body["clientOrderId"], "orderId": "fixture-order", "status": "NEW"}}
        if method == "GET" and url.endswith("/api/v1/orders/fixture-order"):
            return 200, {}, {"result": {**self.sent[0], "orderId": "fixture-order", "status": "PENDING",
                                        "timeInForce": "DAY", "currency": "KRW",
                                        "execution": {"filledQuantity": "0"}}}
        if method == "POST" and url.endswith("/api/v1/orders/fixture-order/cancel"):
            self.canceled.append("fixture-order")
            return 200, {}, {"result": {"orderId": "fixture-order"}}
        raise AssertionError((method, url))

    @contextmanager
    def fake_broker(self):
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, self.settings))
            stack.enter_context(patch.object(brokers, "real_orders_enabled", return_value=True))
            stack.enter_context(patch.object(brokers, "kis_authenticated_mutation_preflight", return_value=nullcontext()))
            stack.enter_context(patch.object(brokers, "ordinary_kis_final_mutation_boundary", return_value=nullcontext()))
            stack.enter_context(patch.object(brokers, "issue_kis_access_token", return_value="fixture-token"))
            stack.enter_context(patch.object(brokers, "build_kis_mutation_authority_intent",
                return_value={"accountFingerprint": "fixture", "credentialConfigurationHash": "fixture"}))
            stack.enter_context(patch.object(brokers, "send_prepared_request", side_effect=self.fake_kis_send))
            stack.enter_context(patch("live_trader.toss_adapter.client", side_effect=self.toss_client))
            yield

    def place(self, symbol="000660", *, quantity="1", price="59", identifier="cash-fixture", **overrides):
        intent = {"broker_id": self.broker, "symbol": symbol, "side": "BUY", "quantity": quantity, "price": price,
                  "order_type": "00" if self.broker == "kis" else "LIMIT", "currency": "KRW", "identifier": identifier,
                  **({"asset": "KR_STOCK"} if self.broker == "kis" else {}),
                  **overrides}
        with self.fake_broker():
            return self.router.place_order(intent)


def make_live_fixture(coordinator, broker, *, observe=None, owner="live-runtime:cash-live", before_kis_wire=None):
    """Windows cross-app acceptance fixture for the normal LiveBrokerRouter order route."""
    return LiveCashFixture(coordinator, broker, observe=observe, owner=owner, before_kis_wire=before_kis_wire)


class LiveEquityCashReservationTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.now = 1_777_000_000.0
        self.coordinator = OrderCoordinator(root / "cash.sqlite3", clock=lambda: self.now)

    def test_kis_and_toss_require_settled_and_permission_evidence_before_transport(self):
        for broker in ("kis", "toss"):
            with self.subTest(broker=broker):
                fixture = make_live_fixture(self.coordinator, broker)
                fixture.router._cash_proof_reader = None
                with self.assertRaisesRegex(brokers.OrderAuthorityNotSent, "STOCK_CASH_EVIDENCE_REQUIRED"):
                    fixture.place()
                fixture.router._cash_proof_reader = fixture.read_cash_proof
                fixture.observe = lambda *args, **kwargs: replace(fixture.default_snapshot(*args, **kwargs), authority_hash="")
                with self.assertRaisesRegex(brokers.OrderAuthorityNotSent, "STOCK_CASH_EVIDENCE"):
                    fixture.place()
                self.assertEqual([], fixture.sent)
                self.assertEqual([], self.coordinator.list_owned(owner_id=fixture.owner)["intents"])

    def test_account_wide_outstanding_buys_and_existing_reservations_limit_other_symbols(self):
        for broker in ("kis", "toss"):
            with self.subTest(broker=broker):
                first = make_live_fixture(self.coordinator, broker, owner=f"live-runtime:{broker}:1")
                second = make_live_fixture(self.coordinator, broker, owner=f"live-runtime:{broker}:2")
                self.assertTrue(first.place(identifier="first-entry")["ok"])
                with self.assertRaisesRegex(brokers.OrderAuthorityNotSent, "STOCK_CASH_CAPACITY_EXCEEDED"):
                    second.place("005930", price="20", identifier="second-entry")
                self.assertTrue(second.place("005930", price="19", identifier="second-fit")["ok"])
                self.assertEqual(1, len(first.sent))
                self.assertEqual(1, len(second.sent))

    def test_kis_soxs_sector_limit_blocks_then_allows_exact_safe_order(self):
        from trading_runtime.kis_sector_risk import (KisSectorExposureLine, KisSectorObservation,
            configure_kis_semiconductor_limit, record_kis_sector_observation)

        self.now = datetime(2026, 12, 5, tzinfo=UTC).timestamp()
        fixture = make_live_fixture(self.coordinator, "kis")
        fixture.router._cash_proof_reader = lambda wire: exact_synthetic_cash_evidence(wire, observed_at=self.now)
        identity = credential_account_identity(broker="kis", account_number="12345678", account_product="01")
        configure_kis_semiconductor_limit(self.coordinator, account_identity=identity, gross_limit_usd="76",
                                          expected_revision=0)
        holdings = (KisSectorExposureLine("1" * 64, 18 * 10**8), KisSectorExposureLine("2" * 64, -8 * 10**8))
        pending = (KisSectorExposureLine("3" * 64, 7 * 10**8),)
        record_kis_sector_observation(self.coordinator,
            KisSectorObservation(identity, self.now, "USD", 8, holdings, pending, True, True, "4" * 64))
        wire = {"asset": "US_STOCK", "currency": "USD", "exchange": "AMEX"}
        with patch("live_trader.instrument_order_preflight.kis_submission_check", return_value=lambda: None):
            # $33 observed gross + 3 × ($14 limit + $1 fees) = $78, over the $76 cap.
            with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_SECTOR_GROSS_LIMIT_EXCEEDED"):
                fixture.place("SOXS", price="14", identifier="sector-over", **wire)
            self.assertEqual([], fixture.sent)
            self.assertTrue(fixture.place("SOXS", price="13", identifier="sector-fit", **wire)["ok"])
        self.assertEqual("SOXS", fixture.sent[0]["PDNO"])
        self.assertEqual(1, len(fixture.sent))

    def test_toss_official_buying_power_does_not_authorize_buy(self):
        fixture = make_live_fixture(self.coordinator, "toss")
        fixture.router = brokers.LiveBrokerRouter(order_coordinator=self.coordinator, coordination_owner_id=fixture.owner)
        with self.assertRaisesRegex(brokers.OrderAuthorityNotSent, "STOCK_CASH_SETTLED_BALANCE_UNVERIFIED"):
            fixture.place()
        self.assertIn(("buying-power", "7"), fixture.reads)
        self.assertEqual([], fixture.sent)
        self.assertEqual([], self.coordinator.list_owned(owner_id=fixture.owner)["intents"])

    def test_toss_official_reader_blocks_switched_account_before_buying_power(self):
        fixture = make_live_fixture(self.coordinator, "toss")
        fixture.router = brokers.LiveBrokerRouter(order_coordinator=self.coordinator, coordination_owner_id=fixture.owner)
        transport = fixture.toss_transport

        def changed_account(method, url, headers, data, timeout):
            if method == "GET" and url.endswith("/api/v1/accounts") and fixture.reads:
                fixture.account_number = "99999999999"
            return transport(method, url, headers, data, timeout)

        with (patch.object(fixture, "toss_transport", side_effect=changed_account),
              self.assertRaisesRegex(brokers.OrderAuthorityNotSent, "STOCK_CASH_ACCOUNT_PERMISSION_UNVERIFIED")):
            fixture.place()
        self.assertEqual([("accounts", None), ("accounts", None)], fixture.reads)
        self.assertEqual([], fixture.sent)
        self.assertEqual([], self.coordinator.list_owned(owner_id=fixture.owner)["intents"])

    def test_kis_official_reader_binds_account_and_fails_closed_on_partial_evidence(self):
        fixture = make_live_fixture(self.coordinator, "kis")
        fixture.router = brokers.LiveBrokerRouter(order_coordinator=self.coordinator, coordination_owner_id=fixture.owner)
        capacity = {"rt_cd": "0", "output": {
            "ord_psbl_cash": "1000000", "nrcvb_buy_amt": "1000000", "ruse_psbl_amt": "0",
        }}
        reusable = {**capacity, "output": {**capacity["output"], "ruse_psbl_amt": "100"}}
        balance = {"rt_cd": "0", "output2": [{"dnca_tot_amt": "1000000"}]}
        for evidence, failure in (
            ([(capacity, ""), (balance, "")], "STOCK_CASH_KIS_OFFICIAL_EVIDENCE_INCOMPLETE"),
            ([({"rt_cd": "1"}, "")], "STOCK_CASH_KIS_ACCOUNT_PERMISSION_UNVERIFIED"),
            ([(reusable, "")], "STOCK_CASH_KIS_SETTLEMENT_UNVERIFIED"),
            ([(capacity, ""), (balance, "M")], "STOCK_CASH_KIS_SETTLEMENT_UNVERIFIED"),
        ):
            with self.subTest(failure=failure):
                calls = []

                def request(provider, method, path, *, query, headers):
                    self.assertEqual(("kis", "GET"), (provider, method))
                    self.assertEqual(("12345678", "01"), (query["CANO"], query["ACNT_PRDT_CD"]))
                    self.assertEqual("Bearer fixture-token", headers["authorization"])
                    if not calls:
                        self.assertTrue(path.endswith("/inquire-psbl-order"))
                        self.assertEqual("TTTC8908R", headers["tr_id"])
                        self.assertEqual(("000660", "59", "00", "N", "N"), tuple(query[key] for key in
                            ("PDNO", "ORD_UNPR", "ORD_DVSN", "CMA_EVLU_AMT_ICLD_YN", "OVRS_ICLD_YN")))
                    else:
                        self.assertTrue(path.endswith("/inquire-balance"))
                        self.assertEqual("TTTC8434R", headers["tr_id"])
                    payload, continuation = evidence[len(calls)]
                    calls.append(path)
                    return payload, {"tr_cont": continuation}

                with (patch("live_trader.read_only_account.ReadOnlyTransport.request", side_effect=request),
                      patch("live_trader.read_only_account.ReadOnlyBrokerReader._pace_kis"),
                      self.assertRaisesRegex(brokers.OrderAuthorityNotSent, failure)):
                    fixture.place()
                self.assertEqual(len(evidence), len(calls))
                self.assertEqual([], fixture.sent)
                self.assertEqual([], self.coordinator.list_owned(owner_id=fixture.owner)["intents"])

    def test_expiry_after_reserving_blocks_kis_physical_wire_and_preserves_hold(self):
        def expire():
            self.now += 40

        fixture = make_live_fixture(self.coordinator, "kis", before_kis_wire=expire)
        with self.assertRaisesRegex(brokers.BrokerNotReadyError, "NOT_FRESH|STALE"):
            fixture.place()
        self.assertFalse(fixture.sent)
        intent, = self.coordinator.list_owned(owner_id=fixture.owner)["intents"]
        self.assertEqual("UNKNOWN", intent["state"])
        self.assertFalse(intent["reconciled"])

    def test_native_toss_buy_uses_same_reservation_and_does_not_infer_posted_settlement(self):
        from live_trader.toss_cash_operation import TossCashOperation
        from trading_runtime.order_coordination import CoordinationError
        from trading_runtime.stock_session_profile import normalize_stock_session_profile

        fixture = make_live_fixture(self.coordinator, "toss")
        owner = NATIVE_TOSS_OWNER_PREFIX + "cash-native-test"
        identity = credential_account_identity(broker="toss", api_key=fixture.settings["TOSS_CLIENT_ID"],
            account_number="12345678901", account_product="VERIFIED_ACCOUNT_NUMBER")
        operation = TossCashOperation(self.coordinator.path.parent / "toss-native", coordinator=self.coordinator,
            settings=lambda: fixture.settings, client_factory=lambda settings, read_only: fixture.toss_client(
                settings=settings, read_only=read_only))
        operation.owner = owner
        operation.prepared = {"identity": identity}
        operation.api = fixture.toss_client()
        request = {"side": "BUY", "symbol": "000660", "clientOrderId": "native-fixture", "quantity": "1",
                   "price": "59", "orderType": "LIMIT", "timeInForce": "DAY"}
        profile = normalize_stock_session_profile(None, market="KR", provider="toss")
        spec = SimpleNamespace(strategy_instance_id="native-fixture-sleeve")
        with self.assertRaisesRegex(CoordinationError, "STOCK_CASH_SETTLED_BALANCE_UNVERIFIED"):
            operation._submit_signal(spec, request, "KRW", profile, fixture.settings)
        self.assertEqual([], fixture.sent)
        operation._cash_proof_reader = fixture.read_cash_proof
        with patch.dict(os.environ, fixture.settings):
            response = operation._submit_signal(spec, request, "KRW", profile, fixture.settings)
        self.assertEqual(response["orderId"], "fixture-order")
        self.assertEqual(1, len(fixture.sent))
        intent, = self.coordinator.list_owned(owner_id=owner)["intents"]
        self.assertEqual("ACKNOWLEDGED", intent["state"])
        self.assertFalse(intent["reconciled"])
        self.assertEqual("fixture-order", operation.ledger.orders(owner)[0]["ack"]["orderId"])

    def test_toss_canonical_cancel_requires_the_same_authenticated_account(self):
        fixture = make_live_fixture(self.coordinator, "toss")
        self.assertTrue(fixture.place()["ok"])
        with fixture.fake_broker():
            fixture.account_number = "99999999999"
            with self.assertRaisesRegex(brokers.BrokerNotReadyError, "COORDINATION_ACCOUNT_CHANGED"):
                fixture.router.cancel_order("toss", "fixture-order", symbol="000660")
            self.assertEqual([], fixture.canceled)
            fixture.account_number = "12345678901"
            self.assertTrue(fixture.router.cancel_order("toss", "fixture-order", symbol="000660")["ok"])
        self.assertEqual(["fixture-order"], fixture.canceled)
        intent, = self.coordinator.list_owned(owner_id=fixture.owner)["intents"]
        self.assertFalse(intent["reconciled"])

    def test_native_toss_missing_buy_proof_does_not_stop_owned_sell(self):
        from live_trader import toss_cash_operation as native

        fixture = make_live_fixture(self.coordinator, "toss")
        identity = credential_account_identity(broker="toss", api_key=fixture.settings["TOSS_CLIENT_ID"],
                                               account_number=fixture.account_number,
                                               account_product="VERIFIED_ACCOUNT_NUMBER")
        operation = native.TossCashOperation(self.coordinator.path.parent / "toss-native-exit",
            coordinator=self.coordinator, settings=lambda: fixture.settings,
            client_factory=lambda settings, read_only: fixture.toss_client(settings=settings, read_only=read_only),
            resolver=lambda _config: (None, None, None, "same-source"), boundary=lambda: nullcontext({"active": False}))
        operation.owner = NATIVE_TOSS_OWNER_PREFIX + "cash-native-exit"
        operation.scopes = [self.coordinator.claim_scope(owner_id=operation.owner, broker="toss", account_identity=identity,
                                                         market="CASH", symbol="000660")]
        spec = SimpleNamespace(strategy_instance_id="owned-sleeve", symbol="000660", broker_id="toss", artifact={}, parameters={})
        operation.prepared = {"identity": identity, "config": {}, "sourceHash": "same-source", "baseline": {"000660": "0"},
                              "specs": [spec], "settingsHash": native.settings_fingerprint(fixture.settings)}
        operation.api = fixture.toss_client()
        # Registration rechecks durable ownership under the ledger write lock.
        # A mocked position snapshot alone cannot authorize a sale.
        ledger, owner = operation.ledger, operation.owner
        ledger.initialize(owner, {"identity": identity}, {"KRW": "1120"})
        buy_request = {"symbol": spec.symbol, "currency": "KRW", "side": "BUY", "quantity": "2"}
        ledger.register(owner, "prior", buy_request, spec.strategy_instance_id)
        ledger.acknowledge(owner, "prior", {"clientOrderId": "prior", "orderId": "prior-fill"})
        ledger.append(owner, "TERMINAL", owner + ":terminal:prior-fill", {
            **buy_request, "orderId": "prior-fill", "strategyInstanceId": spec.strategy_instance_id,
            "amount": "120", "fee": "0", "state": "filled",
        })
        self.assertEqual({"owned-sleeve": "2"}, ledger.project(owner)["positions"])
        with self.assertRaisesRegex(ValueError, "TOSS_SELL_EXCEEDS_OWNED_QUANTITY"):
            ledger.register(owner, "other-sell", {**buy_request, "side": "SELL"}, "other-sleeve")
        quote = {"executionModel": native.EXECUTION_MODEL, "symbol": "000660", "currency": "KRW", "bid": "59", "ask": "60"}
        with (patch.object(operation, "_guard"), patch.object(operation, "_sleeve_cash", return_value=Decimal(1000)),
              patch.object(operation.api, "sellable_quantity", return_value={"sellableQuantity": "1"}),
              patch.object(operation.api, "orderbook", return_value={}),
              patch.object(native, "holdings", return_value={"000660": "2"}),
              patch.object(native, "profile_open", return_value=True), patch.object(native, "signal_current", return_value=True),
              patch.object(native, "open_orders", return_value=[]), patch.object(native, "stock_metadata", return_value=[{}]),
              patch.object(native, "stock_session_eligible"), patch.object(native, "bar_matches_profile", return_value=True),
              patch.object(native, "commission_rates", return_value={"KR": "0"}),
              patch.object(native, "source_sizing", return_value=("1", None)),
              patch.object(native, "receipt_time", return_value=self.now), patch.object(native, "normalize_orderbook", return_value=quote)):
            buy = SimpleNamespace(signal="BUY", metadata={}, bar=SimpleNamespace(end_time=self.now))
            self.assertTrue(operation.dispatch_signal(spec, buy, self.now))
            self.assertEqual([], fixture.sent)
            self.assertEqual("ORDER_BLOCKED", operation.view["activity"][0]["kind"])
            self.assertEqual("STOCK_CASH_SETTLED_BALANCE_UNVERIFIED", operation.view["activity"][0]["detail"])
            sell = SimpleNamespace(signal="SELL", metadata={}, bar=SimpleNamespace(end_time=self.now))
            self.assertTrue(operation.dispatch_signal(spec, sell, self.now))
        self.assertFalse(operation.stop_event.is_set())
        posted, = fixture.sent
        self.assertEqual(("SELL", "1"), (posted["side"], posted["quantity"]))
