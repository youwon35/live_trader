import ast
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
import importlib
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from test_native_spot_preflight import P, SHA, Reader, base, market, pre, spec, ticket
from trading_runtime.artifact_governance import stable_sha256
from trading_runtime.order_management import OrderIntent


NO_DISCOUNT = {"enabledForAccount": False, "enabledForSymbol": True, "discountAsset": "BNB"}


class SharedCashBinanceQuoteTests(TestCase):
    def setUp(self):
        self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("network forbidden")))

    def intent(self, *, allow_quote=True, position_percent=5, cash="700", discount=NO_DISCOUNT):
        member = spec()
        member.parameters["positionSize"] = position_percent
        source = member.artifact["executionSizing"]["quantityContract"]
        reader = Reader(member, cash=cash)
        reader.mutations["/api/v3/exchangeInfo"] = {"symbols": [dict(
            market(member), quoteOrderQtyMarketAllowed=allow_quote, quoteAssetPrecision=5,
        )]}
        commission, _ = reader._get("binance", "/api/v3/account/commission")
        reader.mutations["/api/v3/account/commission"] = {**commission, "discount": discount}
        observation = pre.observe_native_spot(reader, source, side="BUY")
        context = {
            **base.context(), "sourceArtifactHash": SHA, "portfolioHash": member.portfolio_hash,
            "asOf": observation["asOf"], "currentQuantityContract": observation["currentQuantityContract"],
            "nativeMarketObservation": observation, "actualFeeRate": observation["feeRate"],
            "notionalReferencePrice": observation["marketReference"]["price"],
            "accountFingerprint": "b" * 64, "capitalScopeHash": "c" * 64,
            "deploymentEquity": cash, "availableCash": cash,
        }
        price = "100.123456"
        sized = base.service.live_quantity(member, side="BUY", price=price, allocation_weight=1,
                                           identity={"deploymentId": "deployment"}, context=context)
        self.assertEqual(sized["status"], "READY", sized.get("reasons"))
        model = sized["modelResult"]
        timestamp = datetime.now(timezone.utc).isoformat()
        round_id = "e" * 64
        client_id = "sc-" + stable_sha256([round_id, member.strategy_instance_id, "BUY"])[:32]
        metadata = {
            "broker_id": "binance", "order_type": "MARKET", "deployment_id": "deployment",
            "strategy_instance_id": member.strategy_instance_id, "source_artifact_hash": SHA,
            "runtime_evaluation_key": "eval", "native_quantity_status": "READY", "native_quantity_model": model,
            "native_preflight": sized["preflightBinding"],
            "native_open_boundary": {
                "provider": "binance", "symbol": member.symbol, "attestation": "BINANCE_WEBSOCKET",
                "recoveryOnly": False, "promotionEligible": True, "evaluationKey": "eval",
                "sourceArtifactHash": SHA, "rawHash": "f" * 64, "closedBarHash": "d" * 64,
                "startTime": timestamp, "observedTime": timestamp, "open": price,
            },
            "shared_cash_rebalance": {"roundId": round_id, "intentKey": client_id, "quoteBudget": model["totalSpend"]},
        }
        return OrderIntent(member.strategy_id, "CRYPTO", member.symbol, "BUY", sized["quantityForSubmission"],
                           float(model["fillPrice"]), "SMALL_LIVE", "fixture", metadata)

    @staticmethod
    def payload(intent, key="native-quote-fixture"):
        function = next(node for node in ast.parse((base.APP / "live_trader/state.py").read_text(encoding="utf-8")).body
                        if isinstance(node, ast.FunctionDef) and node.name == "live_broker_payload")
        namespace = {"__name__": P + ".state", "__package__": P, "OrderIntent": OrderIntent, "Any": object,
                     "safe_float": lambda value, default=0: float(value) if value is not None else default}
        exec(compile(ast.Module(body=[function], type_ignores=[]), "<live-broker-payload>", "exec"), namespace)
        return namespace[function.name](intent, idempotency_key=key)

    def test_ordinary_oms_key_fits_binance_and_stays_unique_across_revisions(self):
        from trading_runtime.oms import build_idempotency_key
        intent=self.intent(position_percent=100, cash="700")
        intent.metadata.pop("shared_cash_rebalance")
        def key(revision):
            return build_idempotency_key(portfolio_id="strategy-portfolio-1", strategy_instance_id="member-one",
                instrument_id=intent.symbol, target_revision=revision, purpose="REBALANCE")
        payload=self.payload(intent,key(1))
        self.assertRegex(payload["identifier"],r"^lt-[a-f0-9]{32}$")
        self.assertEqual(payload,self.payload(intent,key(1)))
        self.assertNotEqual(payload["identifier"],self.payload(intent,key(2))["identifier"])
        router, requests, _ = self.fake_order_route(Decimal("700"))
        self.assertTrue(router.place_order(payload)["ok"])
        self.assertEqual(requests[-1][2]["newClientOrderId"],payload["identifier"])

    def test_market_buy_uses_exact_rounded_quote_and_round_key(self):
        intent = self.intent()
        payload = self.payload(intent)
        self.assertTrue(payload["shared_cash_order"])
        identifier = intent.metadata["shared_cash_rebalance"]["intentKey"]
        notional = Decimal(intent.metadata["native_quantity_model"]["notional"])
        expected = format(notional.quantize(Decimal("0.00001"), rounding=ROUND_DOWN), "f")
        self.assertLess(Decimal(expected), notional)
        self.assertEqual(payload["notional"], expected)
        self.assertEqual(payload["identifier"], identifier)
        cost = Decimal(payload["shared_cash_required_quote"])
        self.assertGreater(cost, Decimal(expected))
        self.assertLessEqual(cost, Decimal(intent.metadata["shared_cash_rebalance"]["quoteBudget"]))

        adapters = importlib.import_module(P + ".live_adapters")
        with patch.object(adapters, "binance_symbol_rules", return_value={"minNotional": Decimal("5")}), \
                patch.object(adapters, "env_value", return_value="fixture"), \
                patch.object(adapters, "binance_timestamp_ms", return_value=1000):
            normalized = adapters.normalize_binance_spot_intent(payload)
            request = adapters.build_binance_spot_order_request(normalized)
        self.assertEqual(request.query["quoteOrderQty"], expected)
        self.assertEqual(request.query["newClientOrderId"], identifier)
        self.assertNotIn("quantity", request.query)
        with self.assertRaisesRegex(ValueError, "EXACT_QUOTE_AMOUNT_REQUIRED"):
            adapters.build_binance_spot_order_request({**normalized, "quoteOrderQty": "10"})
        with patch.object(adapters, "binance_timestamp_ms", return_value=1000), \
                self.assertRaisesRegex(ValueError, "ORDER_EVIDENCE_EXPIRED"):
            adapters.build_binance_spot_order_request({**normalized, "shared_cash_valid_until_ms": 0})
        brokers = importlib.import_module(P + ".brokers")
        coordination = importlib.import_module(P + ".order_coordination")
        with patch.object(brokers, "send_binance_signed_request", return_value={
            "ok": True, "json": {"balances": [{"asset": "USDT", "free": str(cost)}]},
        }):
            funds = coordination.read_dispatch_funds(normalized)
        self.assertEqual(funds["currency"], "USDT")
        self.assertEqual(Decimal(funds["required"]), cost)
        self.assertEqual(Decimal(funds["available"]), cost)

    def fake_order_route(self, cash):
        from test_portfolio_risk_admission import FakePortfolioRiskReads
        from trading_runtime.order_coordination import OrderCoordinator
        from trading_runtime.portfolio_observation import approve_binance_spot_capital, binance_spot_binding

        adapters = importlib.import_module(P + ".live_adapters")
        brokers = importlib.import_module(P + ".brokers")
        authority = importlib.import_module(P + ".binance_order_authority")
        account = importlib.import_module(P + ".read_only_account")
        current_market = dict(market(spec()), quoteOrderQtyMarketAllowed=True, quoteAssetPrecision=5)
        notional_filter = next(row for row in current_market["filters"] if row["filterType"] == "NOTIONAL")
        notional_filter["applyMaxToMarket"] = True
        root = Path(self.enterContext(TemporaryDirectory()))
        owner = "live-runtime:tr18-test"
        coordinator = OrderCoordinator(root / "orders.sqlite3")
        spot_account = {"accountType": "SPOT", "uid": 65491237,
                        "balances": [{"asset": "USDT", "free": str(cash), "locked": "0"},
                                     {"asset": "BNB", "free": "5", "locked": "0"}]}
        fixture = FakePortfolioRiskReads("fixture-key", "fixture-secret", lambda: spot_account)
        fixture.responses["/api/v3/ticker/price"] = [
            {"symbol": symbol, "price": "10"} for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT")
        ]
        fixture.configure(coordinator)
        binding = binance_spot_binding(spot_account, credential_id=fixture.key, binding_slot="live-trader-binance-spot",
                                      observed_at=datetime.now(timezone.utc), live=True)
        approve_binance_spot_capital(binding, coordinator, owner_id=owner, mandate_id="fixture-native",
                                   approved_quote=cash.quantize(Decimal("0.00000001"), rounding=ROUND_DOWN))
        router = brokers.LiveBrokerRouter(
            coordination_owner_id=owner, order_coordinator=coordinator,
        )
        requests = []

        def send(request):
            requests.append((request.method, request.endpoint, request.query))
            if request.method == "GET":
                return {"ok": True, "json": spot_account}
            return {"ok": True, "json": {"orderId": 1, "status": "FILLED"}}

        def read(_reader, provider, path, *, query=None, headers=None):
            if path not in {"/api/v3/exchangeInfo", "/api/v3/depth", "/api/v3/referencePrice"}:
                return fixture.read(_reader, provider, path, query=query, headers=headers)
            self.assertEqual("binance", provider)
            self.assertEqual(current_market["symbol"], query["symbol"])
            self.assertIsNone(headers)
            if path == "/api/v3/exchangeInfo":
                return {"symbols": [current_market]}, {}
            if path == "/api/v3/depth":
                return {"asks": [["100", "1000"]]}, {}
            if path == "/api/v3/referencePrice":
                return {"symbol": query["symbol"], "referencePrice": "100",
                        "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000)}, {}
            self.fail(path)

        for condition in (
            patch.dict(os.environ, {"BINANCE_API_KEY": "fixture-key", "BINANCE_API_SECRET": "fixture-secret",
                                    "LIVE_TRADER_EMERGENCY_STOP_PATH": str(root / "stop.json")}),
            patch.object(adapters, "binance_symbol_rules", return_value={"minNotional": Decimal("5")}),
            patch.object(account.ReadOnlyBrokerReader, "_get", autospec=True, side_effect=read),
            patch.object(brokers, "real_orders_enabled", return_value=True),
            patch.object(brokers, "send_prepared_request", side_effect=send),
            patch.object(authority, "_snapshot", return_value={
                "applicationInstanceLeaseHeld": True, "functionalAuthorityOpen": False,
            }),
        ):
            self.enterContext(condition)
        return router, requests, notional_filter

    def test_ordinary_native_buy_uses_verified_higher_fee_once_and_reaches_fake_broker(self):
        cash = Decimal("7142.857142857143")
        intent = self.intent(position_percent=100, cash=str(cash))
        intent.metadata.pop("shared_cash_rebalance")
        payload = self.payload(intent)
        model = intent.metadata["native_quantity_model"]
        quote = Decimal(payload["native_spot_quote_amount"])
        rate = Decimal(model["feeRateUsed"])
        self.assertTrue(model["feeAssumptionAdjusted"])
        self.assertGreater(rate, Decimal(model["sourceFeeRate"]))
        self.assertGreater(quote * Decimal("1.01"), cash)
        self.assertEqual(Decimal(payload["native_spot_required_quote"]), quote * (1 + rate))
        self.assertLessEqual(quote * (1 + rate), cash)
        self.assertEqual(payload["identifier"], "native-quote-fixture")
        router, requests, notional_filter = self.fake_order_route(cash)
        brokers = importlib.import_module(P + ".brokers")
        notional_filter["maxNotional"] = "7000"
        with self.assertRaisesRegex(brokers.InstrumentOrderNotSent, "INSTRUMENT_MAX_NOTIONAL"):
            router.place_order(payload)
        self.assertEqual([], requests)
        notional_filter["maxNotional"] = str(quote)
        self.assertTrue(router.place_order(payload)["ok"])
        self.assertEqual([entry[:2] for entry in requests], [("GET", "/api/v3/account"), ("POST", "/api/v3/order")])
        self.assertEqual(requests[-1][2]["quoteOrderQty"], payload["native_spot_quote_amount"])
        self.assertNotIn("quantity", requests[-1][2])

    def test_shared_cash_discount_cannot_reach_the_fake_order_endpoint(self):
        cash = Decimal("700")
        router, requests, _ = self.fake_order_route(cash)
        for discount, reason in (({**NO_DISCOUNT, "enabledForAccount": True}, "BNB_FEE_UNSUPPORTED"),
                                 (None, "BNB_FEE_SETTING_UNVERIFIED"),
                                 ({**NO_DISCOUNT, "enabledForAccount": True, "discountAsset": None}, "BNB_FEE_SETTING_UNVERIFIED"),
                                 ({**NO_DISCOUNT, "enabledForAccount": "false"}, "BNB_FEE_SETTING_UNVERIFIED")):
            with self.subTest(discount=discount), self.assertRaisesRegex(ticket.SharedCashFeeCurrencyError, reason):
                router.place_order(self.payload(self.intent(discount=discount)))
            self.assertEqual(requests, [])

        # Having BNB in the mock account is compatible with this route if the
        # signed Binance fees say that the account/symbol discount is off.
        intent = self.intent()
        payload = self.payload(intent)
        self.assertTrue(router.place_order(payload)["ok"])
        self.assertEqual([entry[:2] for entry in requests], [("GET", "/api/v3/account"), ("POST", "/api/v3/order")])
        self.assertEqual(requests[-1][2]["newClientOrderId"], payload["identifier"])
        self.assertEqual(requests[-1][2]["quoteOrderQty"], payload["shared_cash_quote_amount"])

    def test_ordinary_native_buy_without_quote_capability_stays_blocked(self):
        intent = self.intent(allow_quote=False)
        intent.metadata.pop("shared_cash_rebalance")
        with self.assertRaisesRegex(ValueError, "NATIVE_SPOT_BINANCE_QUOTE_BUDGET_UNSUPPORTED"):
            self.payload(intent)

    def test_changed_round_or_insufficient_budget_cannot_become_a_ticket(self):
        high_spend = self.intent()
        high_spend.metadata["shared_cash_rebalance"]["quoteBudget"] = "1"
        with self.assertRaisesRegex(ValueError, "EXCEEDS_SETTLED_QUOTE_BUDGET"):
            ticket.validate_native_ticket(high_spend)
        other_round = self.intent()
        other_round.metadata["shared_cash_rebalance"]["roundId"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "INTENT_IDENTITY_INVALID"):
            ticket.validate_native_ticket(other_round)
        with self.assertRaisesRegex(ValueError, "QUOTE_BUDGET_UNSUPPORTED"):
            ticket.validate_native_ticket(self.intent(allow_quote=False))

    def test_shared_cash_mutation_does_not_replay_timestamp_error(self):
        brokers = importlib.import_module(P + ".brokers")
        prepared = SimpleNamespace(method="POST")
        rejection = {"json": {"code": -1021}}
        with patch.object(brokers, "send_prepared_request", return_value=rejection) as send, \
                patch.object(brokers, "refresh_binance_time_offset") as refresh:
            self.assertEqual(brokers.send_binance_signed_request(lambda: prepared, retry_timestamp_error=False), rejection)
        send.assert_called_once_with(prepared)
        refresh.assert_not_called()
