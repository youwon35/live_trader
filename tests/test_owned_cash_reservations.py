"""Synthetic ledger-only checks for multiple strategies sharing one balance."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import localcontext
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

import test_kis_equity_operational as kis
import test_native_spot_preflight as spot


class OwnedCashReservations(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("no network")))
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = spot.spec()
        self.reader = spot.Reader(self.source, cash="200")
        self.book = spot.cap.OwnedCapitalStore(self.root / "spot.sqlite")
        self.kis = kis.ledger.KisOwnedCapitalStore(self.root / "kis.sqlite")

    def scope(self, name, percent=50):
        deployment, account, scope = spot.deployment(self.source)
        deployment["deploymentId"] = name
        deployment["permissions"]["liveCapitalPolicy"]["percent"] = percent
        return spot.cap.reviewed_scope(deployment, account, scope["members"])

    def observe(self):
        return self.reader.observe_preparation("binance", self.source.symbol)

    def spot_trade(self, scope, side, price):
        member = scope["members"][0]
        dispatch = {"brokerOrderId": side, "persistedDispatchVerified": True,
                    "metadata": {"deployment_id": scope["deploymentId"], "strategy_instance_id": "member",
                                 "source_artifact_hash": member["sourceArtifactHash"],
                                 "portfolio_hash": member["portfolioHash"]}}
        fill = {"eventId": scope["deploymentId"] + side, "brokerOrderId": side, "strategyInstanceId": "member",
                "symbol": member["symbol"], "side": side, "quantity": "1", "price": price,
                "fee": "1", "feeCurrency": "USDT", "occurredAt": datetime.now(timezone.utc).isoformat(),
                "accountFingerprint": scope["accountFingerprint"]}
        self.book.append_verified_fill(scope, fill, dispatch)

    def test_reservation_keeps_realized_cash_and_allows_only_unowned_remainder(self):
        first = self.scope("first")
        self.book.initialize(first, self.observe())
        self.spot_trade(first, "BUY", "50")
        self.spot_trade(first, "SELL", "72")
        self.assertEqual("120", self.book.project(first, {})["ownedCash"])
        self.reader.cash = "220"
        with self.assertRaisesRegex(ValueError, "ALREADY_RESERVED"):
            self.book.initialize(self.scope("second"), self.observe())
        result = self.book.initialize(self.scope("second"), self.observe(), approved_principal="100")
        self.assertEqual("100", result["initialPrincipal"])

    def test_kis_sale_proceeds_stay_with_owner_and_other_currency_stays_independent(self):
        fixture = kis.KisEquityOperationalTests()
        first = fixture._scope()
        before = self.kis.initialize(first, fixture._observation(cash="100"), now=kis.NOW)
        for side, value in (("BUY", "50"), ("SELL", "72")):
            self.kis.append_terminal_receipt(first, {
                "deploymentId": first["deploymentId"], "accountFingerprint": first["accountFingerprint"],
                "currency": "USD", "terminalVerified": True, "actualFeeObserved": False,
                "costAccounting": "CONSERVATIVE_RESERVE_NOT_ACTUAL_FEE", "eventKey": side, "side": side,
                "strategyInstanceId": "member", "symbol": "AAPL", "quantity": "1",
                "filledNotional": value, "costReserve": "1",
            })
        self.assertEqual("120", self.kis.account_owned_totals(first)["ownedCash"])
        with self.assertRaisesRegex(ValueError, "RECEIPTS_CHANGED"):
            self.kis.account_owned_totals(first, expected=before)
        second = fixture._scope("USD", "second")
        second["capitalPercent"] = "50"
        second["scopeHash"] = kis.service.stable_sha256({k: v for k, v in second.items() if k != "scopeHash"})
        for cash in ("220", "240"):
            with self.subTest(cash=cash), self.assertRaisesRegex(ValueError, "ALREADY_RESERVED"):
                self.kis.initialize(second, fixture._observation(cash=cash), now=kis.NOW)
        self.kis.initialize(second, fixture._observation(cash="244"), now=kis.NOW)
        self.kis.initialize(fixture._scope("KRW", "won"), fixture._observation("KRW", "10000"), now=kis.NOW)
        self.assertEqual("242", self.kis.account_owned_totals(first)["ownedCash"])

    def two_strategies(self):
        deployment, _, _ = spot.deployment(self.source)
        deployment["permissions"]["liveCapitalPolicy"]["percent"] = 50
        runtime = spot.runtime_module.NativeSpotRuntime(
            self.root, "deployment", (self.source,), reader=self.reader, roots=[],
            deployment_reader=lambda *args: deployment, dispatch_reader=lambda: [])
        runtime.initialize_at_reviewed_manual_start()
        runtime.store.initialize(self.scope("second"), self.observe())
        self.book = runtime.store
        return runtime

    def test_runtime_checks_total_owned_cash_but_sizes_only_from_this_deployment(self):
        runtime = self.two_strategies()

        def context():
            return runtime.context(self.source, "BUY", 100, (self.source,), None)

        self.assertEqual("100", context()["availableCash"])
        self.reader.cash = "199"
        result = context()
        self.assertEqual("BLOCKED", result["status"])
        self.assertIn("EXTERNAL_CASH_CHANGE", result["reasons"][0])

    def test_two_claims_on_same_asset_cannot_use_one_remaining_unit(self):
        runtime = self.two_strategies()
        for name in ("deployment", "second"):
            self.spot_trade(self.scope(name), "BUY", "50")
        self.reader.cash = "98"
        result = runtime.context(self.source, "SELL", 100, (self.source,), None)
        self.assertEqual("BLOCKED", result.get("status"))
        self.assertIn("EXTERNAL_POSITION_CHANGE", result["reasons"][0])
        observation = self.observe()
        observation["availableAssetQuantity"] = "2"
        with patch.object(self.reader, "observe_preparation", return_value=observation):
            context = runtime.context(self.source, "SELL", 100, (self.source,), None)
            self.assertEqual("49", context["availableCash"])
            self.assertEqual({"member": "1"}, context["ownedPositions"])

    def test_intervening_fill_invalidates_previous_owner_snapshot(self):
        scope = self.scope("first")
        prior = self.book.initialize(scope, self.observe())
        self.spot_trade(scope, "BUY", "50")
        with self.assertRaisesRegex(ValueError, "CURRENT_BINDING_CHANGED"):
            self.book.account_owned_totals(scope, prior)

    def test_reservation_comparison_cannot_round_away_one_cent(self):
        with localcontext() as precision:
            precision.prec = 4
            self.book.initialize(self.scope("first"), self.observe())
            with self.assertRaisesRegex(ValueError, "ALREADY_RESERVED"):
                self.book.initialize(self.scope("second", 60), self.observe(), approved_principal="100.01")

    def test_concurrent_reservations_use_one_transaction_per_claim(self):
        barrier = threading.Barrier(2)
        observation = self.observe()

        def claim(name):
            scope = self.scope(name, 60)
            barrier.wait(timeout=10)
            try:
                self.book.initialize(scope, observation)
                return "allocated"
            except ValueError as exc:
                return str(exc)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(claim, ("first", "second")))
        self.assertCountEqual(["allocated", "OWNED_CAPITAL_ALREADY_RESERVED_FOR_ANOTHER_DEPLOYMENT"], results)
