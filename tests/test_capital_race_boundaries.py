"""Isolated native order value, wallet contention, and pre-submit FX checks."""
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from trading_runtime.order_coordination import CoordinationError, OrderCoordinator
from live_trader.brokers import BrokerNotReadyError, LiveBrokerRouter
from live_trader.live_adapters import build_upbit_order_request
from live_trader.order_coordination import LiveOrderCoordination, read_dispatch_funds
from test_short_live_brokers import Fixture, NOW


class CapitalRaceBoundaries(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            "LOCALAPPDATA": root, "UPBIT_ACCESS_KEY": "synthetic-wallet-key",
            "UPBIT_SECRET_KEY": "", "UPBIT_BASE_URL": "",
        }))
        self.enterContext(patch("urllib.request.urlopen", side_effect=AssertionError("no network")))
        self.db = Path(root) / "orders.sqlite3"

    @staticmethod
    def buy(symbol, client_id, amount="6000", **override):
        return {"broker_id": "upbit", "symbol": symbol, "identifier": client_id,
                "side": "BUY", "order_type": "price", "price": amount, "quantity": "1",
                "notional": amount, **override}

    @staticmethod
    def prepared(order):
        request = build_upbit_order_request(order)
        return LiveBrokerRouter._prepared_coordination_intent(order, request)

    @staticmethod
    def funds(intent, available="10000"):
        balances = [{"currency": "KRW", "balance": available, "locked": "100000"}]
        with patch("live_trader.brokers.send_prepared_request", return_value={"ok": True, "json": balances}):
            return read_dispatch_funds(intent)

    def test_upbit_estimate_cannot_understate_native_buy_before_reservation(self):
        for overrides in ({"price": "11000"}, {"order_type": "limit", "quantity": "2"},
                          {"price": "NaN"}, {"order_type": "limit", "quantity": "0"},
                          {"risk_reducing": True}):
            with self.subTest(overrides=overrides), self.assertRaisesRegex(BrokerNotReadyError, "UPBIT_BUY"):
                self.prepared(self.buy("KRW-BTC", "malformed", **overrides))

    def test_upbit_price_is_total_quote_not_unit_price_and_limit_uses_wire_volume(self):
        for kind, qty, price in (("price", "5", "6000"), ("limit", "5", "1200")):
            with self.subTest(kind=kind):
                for estimate in ("6000", "5999.999999999999", None):
                    order = self.buy("KRW-BTC", "verified", order_type=kind, quantity=qty, price=price,
                                     notional=estimate)
                    funds = self.funds(self.prepared(order))
                    self.assertEqual(Decimal("6060"), Decimal(funds["required"]))

    def test_upbit_fee_reserve_requires_free_balance_down_to_one_won(self):
        order = self.prepared(self.buy("KRW-BTC", "boundary"))
        live = LiveOrderCoordination(OrderCoordinator(self.db))
        sender = Mock(return_value={"uuid": "mock", "state": "wait"})
        def send(cash):
            return live.dispatch(owner_id="live-runtime:fee-test", route="upbit", intent=order,
                submit=sender, budget_evidence=self.funds(order, cash))
        with self.assertRaisesRegex(CoordinationError, "ACCOUNT_CAPITAL_ALREADY_RESERVED"):
            send("6059")
        sender.assert_not_called()
        send("6060")
        sender.assert_called_once()

    def race(self, orders):
        barrier = threading.Barrier(len(orders))
        sent = []
        wallet_reads = [(owner, order, wallet, self.funds(order)) for owner, order, wallet in orders]
        # Both contenders act on the same simulated balance snapshot.
        for _, _, _, funds in wallet_reads:
            funds["observedAt"] = wallet_reads[0][-1]["observedAt"]

        def dispatch(values):
            owner, order, wallet, funds = values
            live = LiveOrderCoordination(OrderCoordinator(self.db))
            def submit():
                sent.append(order["identifier"])
                return {"uuid": "mock-" + order["identifier"], "state": "wait"}
            barrier.wait(timeout=10)
            try:
                live.dispatch(owner_id=owner, route="upbit", intent=order,
                              submit=submit, budget_evidence=funds, verified_identity=wallet)
                return "sent"
            except CoordinationError as exc:
                return exc.code
        with ThreadPoolExecutor(max_workers=len(orders)) as executor:
            outcomes = list(executor.map(dispatch, wallet_reads))
        self.assertEqual(outcomes.count("sent"), len(sent))
        return outcomes

    def test_one_owner_at_a_time_for_same_symbol_even_when_both_fit(self):
        outcomes = self.race([("live-runtime:" + name, self.buy("KRW-BTC", name, "4500"), "wallet")
                              for name in ("alpha", "beta")])
        self.assertCountEqual(["sent", "SCOPE_OWNED_BY_ANOTHER_RUN"], outcomes)

    def test_shared_wallet_rejects_second_buy_even_for_distinct_symbols(self):
        outcomes = self.race([("live-runtime:" + name, self.buy("KRW-" + name, name), "wallet")
                              for name in ("BTC", "ETH")])
        self.assertCountEqual(["sent", "ACCOUNT_CAPITAL_ALREADY_RESERVED"], outcomes)

    def test_wallets_remain_independent_even_for_same_symbol(self):
        outcomes = self.race([("live-runtime:" + name, self.buy("KRW-BTC", name), name)
                              for name in ("alpha", "beta")])
        self.assertEqual(["sent", "sent"], outcomes)

    def test_concurrent_identical_requests_submit_once(self):
        order = self.buy("KRW-BTC", "one-intent")
        outcomes = self.race([("live-runtime:alpha", order, "wallet")] * 2)
        self.assertCountEqual(["sent", "COORDINATION_ALREADY_SUBMITTED_RECONCILE_ONLY"], outcomes)

    def test_ten_thousand_krw_budget_rechecks_fx_and_fees_before_send(self):
        for rate, age, fee, expected in (
            ("1250", 0, "0.001", None),
            ("1600", 0, "0.001", "ROUTE_EXPOSURE_EXCEEDED"),
            ("1250", 16, "0.001", "FX_OBSERVATION_STALE"),
            (None, 0, "0.001", "NUMBER_UNKNOWN"),
            ("0", 0, "0.001", "NUMBER_INVALID"),
            ("NaN", 0, "0.001", "NUMBER_INVALID"),
            ("1250", 0, "0.01", "AVAILABLE_BUDGET_EXHAUSTED"),
        ):
            with self.subTest(rate=rate, age=age, fee=fee):
                fake = Fixture("BINANCE_SPOT")
                fake.manifest.update(routeBudgetKrw=10000, brokerBudgetKrw=10000, dailyLossStopKrw=200)
                fake.truth.update(availableNative="8", equityNative="8")
                fake.quote.update(nativePrice="1", minQuantity=".001", lotStep=".001",
                                  krwPerQuote="1250", minNotional="5")
                self.assertTrue(fake.adapter.readiness(fake.manifest)["ready"])
                order = fake.adapter.size_order(fake.proposal())
                self.assertEqual(Decimal("9999.99"), Decimal(order["requiredCapitalKrw"]))
                fake.quote.update(krwPerQuote=rate, fxObservedAt=NOW-age, feeRate=fee)
                result = fake.adapter.submit(order)
                if expected:
                    self.assertEqual([], fake.calls)
                    self.assertEqual([expected], result["blockers"])
                else:
                    self.assertEqual(1, len(fake.calls))
                    self.assertEqual("FILLED", result["status"])
