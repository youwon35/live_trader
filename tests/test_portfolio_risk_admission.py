from contextlib import ExitStack, nullcontext
from decimal import Decimal
from functools import partial
import hmac
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from live_trader import brokers, live_adapters
from live_trader.read_only_account import ReadOnlyBrokerReader
from trading_runtime.order_coordination import OrderCoordinator
from trading_runtime.portfolio_risk import configure_binance_risk_limits


class FakePortfolioRiskReads:
    def __init__(self, key, secret, account):
        self.key = key
        self.secret = secret
        self.account = account
        self.paths = []
        self.position_config = {"marginType": "ISOLATED", "leverage": 2, "maxNotionalValue": "10000"}
        self.responses = {}

    def read(self, _reader, route, path, *, query=None, headers=None):
        self.paths.append((route, path))
        public = {"/api/v3/ticker/price", "/api/v3/exchangeInfo", "/api/v3/referencePrice", "/api/v3/depth",
                  "/fapi/v1/premiumIndex"}
        if path not in public:
            if headers != {"X-MBX-APIKEY": self.key} or not isinstance(query, str):
                raise AssertionError("Private risk request did not use the order credential")
            encoded, separator, signature = query.rpartition("&signature=")
            if (not separator or not parse_qs(encoded).get("timestamp")
                    or signature != hmac.digest(self.secret.encode(), encoded.encode(), "sha256").hex()):
                raise AssertionError("Private risk request was not signed with the order secret")
        elif headers is not None:
            raise AssertionError("Public risk data should not carry credentials")

        if path in self.responses:
            return self.responses[path], {}
        if path == "/api/v3/account":
            return self.account(), {}
        if path == "/api/v3/ticker/price":
            return [{"symbol": symbol, "price": "10"} for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT")], {}
        if path == "/api/v3/exchangeInfo":
            return self.spot_market_rules(query["symbol"]), {}
        if path == "/api/v3/referencePrice":
            return {"symbol": query["symbol"], "referencePrice": "10", "timestamp": time.time_ns() // 1_000_000}, {}
        if path == "/api/v3/depth":
            return {"asks": [["10", "1000"]]}, {}
        if path == "/fapi/v1/accountConfig":
            return {"multiAssetsMargin": False}, {}
        if path in {"/api/v3/openOrders", "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders", "/fapi/v3/positionRisk"}:
            return [], {}
        if path == "/fapi/v1/premiumIndex":
            return {"symbol": query["symbol"], "markPrice": "10"}, {}
        if path == "/fapi/v1/symbolConfig":
            return [{"symbol": parse_qs(query)["symbol"][0], **self.position_config}], {}
        raise AssertionError(path)

    def spot_market_rules(self, symbol, maximum="1000"):
        lot = {"minQty": "0.1", "maxQty": "1000", "stepSize": "0.1"}
        return {"symbols": [{"symbol": symbol, "baseAsset": symbol.removesuffix("USDT"), "quoteAsset": "USDT",
                             "status": "TRADING", "orderTypes": ["MARKET", "LIMIT"], "quoteAssetPrecision": 8,
                             "isSpotTradingAllowed": True, "quoteOrderQtyMarketAllowed": True,
                             "filters": [{"filterType": "LOT_SIZE", **lot}, {"filterType": "MARKET_LOT_SIZE", **lot},
                                         {"filterType": "NOTIONAL", "minNotional": "1", "maxNotional": maximum,
                                          "applyMinToMarket": True, "applyMaxToMarket": True, "avgPriceMins": 5}]}]}

    def attach(self, stack):
        def reader(settings):
            result = ReadOnlyBrokerReader(settings)
            result._get = partial(self.read, result)
            return result

        stack.enter_context(patch("live_trader.portfolio_risk_admission.ReadOnlyBrokerReader", side_effect=reader))
        stack.enter_context(patch("live_trader.instrument_order_preflight.ReadOnlyBrokerReader", side_effect=reader))

    def configure(self, coordinator, *, gross="10000", margin="10000", revision=0):
        return configure_binance_risk_limits(coordinator, spot_account=self.account(), credential_id=self.key,
                                             gross_limit=gross, margin_limit=margin, expected_revision=revision)


class LivePortfolioRiskAdmissionTests(unittest.TestCase):
    def setUp(self):
        stack = self.enterContext(ExitStack())
        root = Path(stack.enter_context(TemporaryDirectory()))
        self.coordinator = OrderCoordinator(root / "coordinator.sqlite3")
        self.key, self.secret = "fake-live-risk-api-key", "fake-live-risk-secret"
        self.account = {"accountType": "SPOT", "uid": 64738201,
                        "balances": [{"asset": "USDT", "free": "1000", "locked": "0"}]}
        self.fake = FakePortfolioRiskReads(self.key, self.secret, lambda: self.account)
        self.fake.attach(stack)
        self.posts = []
        values = {"BINANCE_API_KEY": self.key, "BINANCE_API_SECRET": self.secret,
                  "BINANCE_BASE_URL": "", "BINANCE_FUTURES_BASE_URL": "", "LOCALAPPDATA": str(root)}
        stack.enter_context(patch.dict(os.environ, values))
        stack.enter_context(patch.object(brokers, "real_orders_enabled", return_value=True))
        stack.enter_context(patch.object(brokers, "ordinary_binance_final_mutation_boundary", return_value=nullcontext()))
        stack.enter_context(patch.object(brokers, "send_prepared_request", side_effect=self.transport))
        stack.enter_context(patch.object(live_adapters, "binance_symbol_rules", return_value={
            "minNotional": Decimal(0), "minQty": Decimal("0.1"), "maxQty": Decimal(100), "stepSize": Decimal("0.1"),
        }))
        self.router = brokers.LiveBrokerRouter(coordination_owner_id="live-short:portfolio-risk",
            order_coordinator=self.coordinator, coordination_funds_reader=lambda _: {
                "currency": "USDT", "required": "1", "available": "1000", "observedAt": self.coordinator.clock(),
            })
        stack.enter_context(patch.object(self.router, "_verify_futures_entry_bracket"))

    def transport(self, request):
        if request.method == "POST":
            self.posts.append((request.endpoint, parse_qs(urlsplit(request.url).query)))
            return {"ok": True, "json": {"orderId": len(self.posts), "status": "NEW"}}
        if request.endpoint == "/fapi/v1/positionSide/dual":
            return {"ok": True, "json": {"dualSidePosition": False}}
        if request.endpoint == "/fapi/v1/symbolConfig":
            return {"ok": True, "json": [{"symbol": "ETHUSDT", **self.fake.position_config}]}
        if request.endpoint == "/fapi/v3/positionRisk":
            return {"ok": True, "json": [{"symbol": "ETHUSDT", "positionSide": "BOTH", "positionAmt": "1"}]}
        raise AssertionError(request.endpoint)

    def spot(self, amount, order_id):
        return self.router.place_order({"broker_id": "binance", "symbol": "ETHUSDT", "side": "BUY",
            "order_type": "MARKET", "quantity": "1", "price": "10", "quote_order_qty": amount,
            "notional": amount, "identifier": order_id})

    def futures(self, quantity, order_id, **fields):
        return self.router.place_order({"broker_id": "binance-futures", "symbol": "ETHUSDT", "side": "BUY",
            "order_type": "LIMIT", "quantity": quantity, "price": "10", "position_direction": "long",
            "max_leverage": 2, "required_margin_type": "ISOLATED", "identifier": order_id, **fields})

    def test_spot_wire_quote_and_pending_exposure_use_shared_gross_cap(self):
        self.fake.configure(self.coordinator, gross="60", margin="0")
        self.account["balances"].append({"asset": "SOL", "free": "1", "locked": "1"})
        self.fake.responses["/api/v3/openOrders"] = [{
            "side": "BUY", "symbol": "SOLUSDT", "origQty": "2", "executedQty": "1", "price": "10",
        }]
        with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_GROSS_LIMIT_EXCEEDED"):
            self.spot("31", "gross-rejected")
        self.assertEqual([], self.posts)
        self.assertTrue(self.spot("30", "gross-accepted")["ok"])
        self.assertEqual("30", self.posts[0][1]["quoteOrderQty"][0])

    def test_futures_wire_quantity_charges_margin_and_uses_both_signed_wallets(self):
        self.fake.configure(self.coordinator, gross="100", margin="5")
        with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_MARGIN_LIMIT_EXCEEDED"):
            self.futures("1.1", "margin-rejected")
        self.assertEqual([], self.posts)
        self.assertTrue(self.futures("1.09", "margin-accepted")["ok"])
        self.assertEqual(("/fapi/v1/order", ["1"]), (self.posts[0][0], self.posts[0][1]["quantity"]))
        self.assertIn(("binance", "/api/v3/account"), self.fake.paths)
        self.assertIn(("binance-futures", "/fapi/v3/positionRisk"), self.fake.paths)

    def test_policy_revision_after_reservation_blocks_and_releases_untouched_order(self):
        self.fake.configure(self.coordinator, gross="100", margin="0")
        journal = self.router._order_coordination.retirement_journal
        register = journal.register

        def tighten(*args):
            register(*args)
            self.fake.configure(self.coordinator, gross="10", margin="0", revision=1)

        with patch.object(journal, "register", side_effect=tighten):
            with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_RISK_REVISION_CHANGED"):
                self.spot("20", "revision-blocked")
        receipt = self.coordinator.find_intent(owner_id="live-short:portfolio-risk", intent_key="revision-blocked")
        self.assertEqual("CANCELLED_BEFORE_SUBMIT", receipt["state"])
        self.assertEqual([], self.posts)
        self.assertTrue(self.spot("10", "new-revision")["ok"])

    def test_spot_notional_filter_change_releases_reservation_without_transport(self):
        self.fake.configure(self.coordinator, gross="100", margin="0")
        journal = self.router._order_coordination.retirement_journal
        register = journal.register

        def tighten(*args):
            register(*args)
            self.fake.responses["/api/v3/exchangeInfo"] = self.fake.spot_market_rules("ETHUSDT", maximum="20")

        with patch.object(journal, "register", side_effect=tighten):
            with self.assertRaisesRegex(brokers.InstrumentOrderNotSent, "INSTRUMENT_MAX_NOTIONAL"):
                self.spot("21", "venue-rules-changed")
        receipt = self.coordinator.find_intent(owner_id="live-short:portfolio-risk", intent_key="venue-rules-changed")
        self.assertEqual("CANCELLED_BEFORE_SUBMIT", receipt["state"])
        self.assertEqual([], self.posts)
        self.assertTrue(self.spot("20", "venue-cap-equality")["ok"])

    def test_missing_shared_limits_and_futures_terms_change_send_no_order(self):
        with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_RISK_LIMIT_REQUIRED"):
            self.spot("20", "no-policy")
        self.fake.configure(self.coordinator)
        self.fake.responses["/fapi/v1/symbolConfig"] = [{"symbol": "ETHUSDT", "leverage": 3, "marginType": "ISOLATED"}]
        with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_RISK_FUTURES_CONFIG_CHANGED"):
            self.futures("1", "changed-leverage")
        self.assertEqual([], self.posts)

    def test_unbounded_futures_entry_is_blocked_but_verified_market_reduction_passes(self):
        self.fake.configure(self.coordinator, gross="0", margin="0")
        with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_RISK_BOUNDED_ORDER_REQUIRED"):
            self.futures("1", "unbounded-entry", order_type="MARKET")
        self.assertEqual([], self.posts)
        self.router._order_coordination.claim("live-short:portfolio-risk", "binance-futures", ["ETHUSDT"])
        self.assertTrue(self.futures("1", "owned-reduction", order_type="MARKET", side="SELL", risk_reducing=True)["ok"])
        self.assertEqual(["true"], self.posts[0][1]["reduceOnly"])
        self.assertEqual([], self.fake.paths)
