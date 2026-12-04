from contextlib import ExitStack, nullcontext
from datetime import datetime, timezone
from decimal import Decimal
import re
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from live_trader import brokers, instrument_order_preflight as preflight
from live_trader.account_profiles import direct_account_route_blocker
from live_trader.short_live_brokers import OfficialBrokerTransport, ShortLiveBrokerBlocked


OPEN = datetime(2026, 12, 4, 15, tzinfo=timezone.utc)
SETTINGS = {
    "BINANCE_API_KEY": "synthetic-key",
    "BINANCE_API_SECRET": "synthetic-secret",
    "KIS_ACCOUNT_NO": "12345678",
    "KIS_ACCOUNT_PRODUCT_CODE": "01",
    "KIS_ENV": "real",
    "KIS_APP_KEY": "synthetic-kis-key",
    "KIS_APP_SECRET": "synthetic-kis-secret",
    "TOSS_ACCOUNT_SEQ": "7",
}


class FakeBrokerReader:
    def __init__(self):
        self.settings = dict(SETTINGS)
        self.status = "TRADING"
        self.permission = True
        self.symbol_permission = True
        self.minimum_notional = "5"
        self.price_filter = {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"}
        self.reads = []

    def _credentials(self, provider):
        if provider not in {"binance", "binance-futures", "kis"}:
            raise AssertionError(provider)

    def _kis_token(self):
        return "synthetic-token"

    def _pace_kis(self):
        pass

    def _get(self, provider, endpoint, *, query=None, headers=None):
        self._credentials(provider)
        self.reads.append(endpoint)
        if endpoint.endswith("/exchangeInfo"):
            futures = provider == "binance-futures"
            lot = {"minQty": "0.001", "maxQty": "100", "stepSize": "0.0001"}
            notional = ({"notional": self.minimum_notional} if futures else
                        {"minNotional": self.minimum_notional, "applyToMarket": True, "avgPriceMins": 0})
            return {"symbols": [{
                "symbol": "BTCUSDT", "baseAsset": "BTC", "quoteAsset": "USDT",
                "contractType": "PERPETUAL", "status": self.status, "orderTypes": ["MARKET", "LIMIT"],
                "isSpotTradingAllowed": True, "quoteOrderQtyMarketAllowed": True,
                "permissionSets": [["SPOT"], ["TRD_GRP_001"]],
                "filters": [{"filterType": "LOT_SIZE", **lot}, {"filterType": "MARKET_LOT_SIZE", **lot},
                            {"filterType": "MIN_NOTIONAL", **notional}, *([self.price_filter] if self.price_filter else [])],
            }]}, {}
        if endpoint.endswith("/time"):
            return {"serverTime": int(OPEN.timestamp() * 1000)}, {}
        if endpoint in {"/api/v3/account", "/fapi/v1/accountConfig", "/sapi/v1/account/apiRestrictions"}:
            if headers != {"X-MBX-APIKEY": SETTINGS["BINANCE_API_KEY"]} or "signature=" not in query:
                raise AssertionError("The order key must sign the read-only authority check")
            if endpoint == "/api/v3/account":
                groups = ["SPOT", "TRD_GRP_001"] if self.symbol_permission else ["SPOT"]
                return {"canTrade": True, "accountType": "SPOT", "permissions": groups}, {}
            if endpoint == "/fapi/v1/accountConfig":
                return {"canTrade": self.permission}, {}
            return {"enableSpotAndMarginTrading": self.permission, "enableFutures": True}, {}
        if endpoint == "/api/v3/depth" and query["symbol"] == "BTCUSDT":
            return {"asks": [["60000", "0.02"]]}, {}
        raise AssertionError(endpoint)


class InstrumentOrderPreflightTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.reader = FakeBrokerReader()
        self.now = OPEN
        self.posts = []
        self.admission_count = 0
        self.before_admission = lambda: None
        self.router = brokers.LiveBrokerRouter()
        stack.enter_context(patch.object(preflight, "_reader", return_value=self.reader))
        stack.enter_context(patch.object(preflight, "runtime_settings", return_value=dict(SETTINGS)))
        stack.enter_context(patch("live_trader.portfolio_risk_admission.runtime_settings",
                                  return_value={**SETTINGS, "BINANCE_BASE_URL": "", "BINANCE_FUTURES_BASE_URL": ""}))
        stack.enter_context(patch.object(preflight, "utc_now", side_effect=lambda: self.now))
        stack.enter_context(patch("live_trader.live_adapters.env_value", side_effect=lambda key: SETTINGS.get(key, "")))
        stack.enter_context(patch("live_trader.live_adapters.binance_symbol_rules",
                                  return_value={"minNotional": Decimal(0), "minQty": Decimal("0.0001"),
                                                "stepSize": Decimal("0.0001"), "maxQty": Decimal(100)}))
        stack.enter_context(patch("live_trader.live_adapters.refresh_binance_time_offset", return_value=0))
        stack.enter_context(patch.object(brokers, "real_orders_enabled", return_value=True))
        stack.enter_context(patch.object(brokers, "ordinary_binance_final_mutation_boundary", side_effect=null_boundary))
        stack.enter_context(patch.object(brokers, "send_prepared_request", side_effect=self.fake_send))
        stack.enter_context(patch.object(self.router, "_coordinated_send", side_effect=self.admit))
        stack.enter_context(patch.object(self.router, "_verify_futures_entry_bracket"))

    def fake_send(self, request):
        if request.method == "POST":
            self.posts.append(request)
            return {"ok": True, "json": {"orderId": 1}}
        if request.endpoint == "/fapi/v1/positionSide/dual":
            return {"ok": True, "json": {"dualSidePosition": False}}
        if request.endpoint == "/fapi/v1/symbolConfig":
            return {"ok": True, "json": [{"symbol": "BTCUSDT", "leverage": 1, "marginType": "ISOLATED"}]}
        raise AssertionError(request.endpoint)

    def admit(self, _intent, submit, **options):
        self.admission_count += 1
        self.before_admission()
        if options.get("portfolio_check"):
            options["portfolio_check"]()
        if options.get("instrument_check"):
            options["instrument_check"]()
        return submit()

    def assert_blocked(self, code, intent):
        with self.assertRaisesRegex((brokers.BrokerNotReadyError, ValueError), re.escape(code)):
            self.router.place_order(intent)
        self.assertEqual([], self.posts)

    def test_spot_wire_quote_quantity_and_checks(self):
        intent = {"broker_id": "binance", "symbol": "BTCUSDT", "side": "BUY",
                  "order_type": "MARKET", "quantity": "0.02", "identifier": "pm02-spot", "notional": "80"}
        self.reader.status = "BREAK"
        self.assert_blocked("INSTRUMENT_MARKET_CLOSED", intent)
        self.reader.status = "TRADING"
        self.assert_blocked("INSTRUMENT_MIN_QUANTITY", {**intent, "notional": "59"})
        self.reader.minimum_notional = "90"
        self.assert_blocked("INSTRUMENT_MIN_NOTIONAL", intent)
        self.reader.minimum_notional = "5"
        self.reader.permission = False
        self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_DENIED", intent)
        self.reader.permission = True
        self.reader.symbol_permission = False
        self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_DENIED", intent)
        self.reader.symbol_permission = True
        self.assertEqual(0, self.admission_count)
        self.assertTrue(self.router.place_order(intent)["ok"])
        self.assertEqual(1, len(self.posts))
        self.assertEqual("/api/v3/order", self.posts[0].endpoint)
        wire = parse_qs(urlsplit(self.posts[0].url).query)
        self.assertEqual(["80"], wire["quoteOrderQty"])
        self.assertNotIn("quantity", wire)

    def test_futures_reviewed_route_keeps_direct_admission_block(self):
        self.assertTrue(direct_account_route_blocker("binance-futures"))
        intent = {"broker_id": "binance-futures", "symbol": "BTC-USDT.PERP", "side": "SELL",
                  "order_type": "LIMIT", "quantity": "0.013", "price": "60000", "identifier": "pm02-futures",
                  "position_direction": "short", "max_leverage": 1, "required_margin_type": "ISOLATED"}
        self.reader.status = "SETTLING"
        self.assert_blocked("INSTRUMENT_MARKET_CLOSED", intent)
        self.reader.status = "TRADING"
        self.assert_blocked("INSTRUMENT_MIN_QUANTITY", {**intent, "quantity": "0.0009"})
        self.reader.permission = False
        self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_DENIED", intent)
        self.reader.permission = True
        self.assertEqual(0, self.admission_count)
        self.assertTrue(self.router.place_order(intent)["ok"])
        self.assertEqual(1, len(self.posts))
        self.assertEqual("/fapi/v1/order", self.posts[0].endpoint)
        wire = parse_qs(urlsplit(self.posts[0].url).query)
        self.assertEqual(["0.013"], wire["quantity"])
        self.assertEqual(["BTCUSDT"], wire["symbol"])

    def test_supervised_futures_preflight_checks_before_protection(self):
        transport = OfficialBrokerTransport(self.router, enabled_reader=lambda: True)
        native = {"symbol": "BTCUSDT", "side": "SELL", "position_mode": "ONE_WAY",
                  "position_direction": "short", "quantity": "0.013", "price": "60000",
                  "order_type": "LIMIT", "identifier": "pm02-supervised"}
        self.reader.permission = False
        with self.assertRaisesRegex(ShortLiveBrokerBlocked, "INSTRUMENT_ACCOUNT_PERMISSION_DENIED"):
            transport.preflight_reviewed_futures("BINANCE_USDM_FUTURES", native)
        self.reader.permission = True
        transport.preflight_reviewed_futures("BINANCE_USDM_FUTURES", native)
        self.assertEqual([], self.posts)

    def test_btc_limit_price_bounds_and_route_specific_ticks_before_post(self):
        spot = {"broker_id": "binance", "symbol": "BTCUSDT", "side": "BUY", "order_type": "LIMIT",
                "quantity": "0.013", "identifier": "pm02-spot-grid"}
        future = {**spot, "broker_id": "binance-futures", "side": "SELL", "identifier": "pm02-future-grid",
                  "position_direction": "short", "max_leverage": 1, "required_margin_type": "ISOLATED"}
        filter_values = {**self.reader.price_filter, "minPrice": "100.05", "maxPrice": "70000"}
        self.reader.price_filter = None
        self.assert_blocked("INSTRUMENT_ORDER_RULES_UNVERIFIED", {**spot, "price": "60000"})
        self.reader.price_filter = filter_values
        self.assert_blocked("INSTRUMENT_PRICE_RANGE", {**spot, "price": "100"})
        self.assert_blocked("INSTRUMENT_PRICE_RANGE", {**future, "price": "70000.05"})
        self.assert_blocked("INSTRUMENT_PRICE_STEP", {**spot, "price": "60000.05"})
        self.assert_blocked("INSTRUMENT_PRICE_STEP", {**future, "price": "60000"})
        self.assertEqual(0, self.admission_count)
        self.assertTrue(self.router.place_order({**spot, "price": "60000"})["ok"])
        self.assertTrue(self.router.place_order({**future, "price": "60000.05"})["ok"])
        self.assertEqual(
            [("/api/v3/order", ["60000"]), ("/fapi/v1/order", ["60000.05"])],
            [(request.endpoint, parse_qs(urlsplit(request.url).query)["price"]) for request in self.posts],
        )

    def test_soxs_kis_window_whole_share_and_exact_account_capacity(self):
        intent = {"broker_id": "kis", "symbol": "SOXS", "exchange": "AMEX", "side": "BUY",
                  "order_type": "00", "quantity": "5", "price": "8.50", "identifier": "pm02-kis"}
        calls = []
        available = {"value": "0"}

        def kis_get(provider, endpoint, *, query, headers):
            self.assertEqual("kis", provider)
            self.assertEqual("Bearer synthetic-token", headers["authorization"])
            self.assertEqual(SETTINGS["KIS_APP_KEY"], headers["appkey"])
            if endpoint.endswith("/price-detail"):
                self.assertEqual({"AUTH": "", "EXCD": "AMS", "SYMB": "SOXS"}, query)
                return {"rt_cd": "0", "output": {"rsym": "DAMSSOXS", "curr": "USD",
                    "e_ordyn": "거래가능", "last": "8.50", "e_hogau": "0.01", "vnit": "1", "zdiv": "2"}}, {}
            self.assertTrue(endpoint.endswith("/inquire-psamount"))
            self.assertEqual({"ITEM_CD": "SOXS", "OVRS_EXCG_CD": "AMEX", "CANO": "12345678",
                              "ACNT_PRDT_CD": "01", "OVRS_ORD_UNPR": "8.5"}, query)
            calls.append(query)
            return {"rt_cd": "0", "output": {"ord_psbl_qty": available["value"], "tr_crcy_cd": "USD"}}, {}

        with (patch.object(brokers, "kis_authenticated_mutation_preflight", side_effect=null_boundary),
              patch.object(brokers, "ordinary_kis_final_mutation_boundary", side_effect=null_boundary),
              patch.object(brokers, "issue_kis_access_token", return_value="synthetic-token"),
              patch.object(brokers, "build_kis_mutation_authority_intent",
                           return_value={"accountFingerprint": "fake", "credentialConfigurationHash": "fake"}),
              patch.object(self.reader, "_get", side_effect=kis_get)):
            self.now = OPEN.replace(hour=22)
            self.assert_blocked("INSTRUMENT_MARKET_CLOSED", intent)
            self.now = OPEN
            self.assert_blocked("INSTRUMENT_MIN_QUANTITY", {**intent, "quantity": 0})
            self.assert_blocked("INSTRUMENT_QUANTITY_STEP", {**intent, "quantity": "1.5"})
            self.assert_blocked("INSTRUMENT_ROUTE_UNVERIFIED", {**intent, "exchange": "NASD"})
            with self.subTest("off exchange tick"):
                self.assert_blocked("INSTRUMENT_PRICE_STEP", {**intent, "price": "8.505"})
            with self.subTest("silently rounded by the wire builder"):
                self.assert_blocked("INSTRUMENT_PRICE_STEP", {**intent, "price": "8.50001"})
            self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_DENIED", intent)
            available["value"] = "5"
            self.assertEqual(0, self.admission_count)
            self.assertTrue(self.router.place_order(intent)["ok"])
        self.assertEqual(2, len(calls))
        self.assertEqual(1, len(self.posts))
        self.assertEqual("5", self.posts[0].body["ORD_QTY"])
        self.assertEqual("SOXS", self.posts[0].body["PDNO"])
        self.assertEqual("AMEX", self.posts[0].body["OVRS_EXCG_CD"])
        self.assertEqual("8.5", self.posts[0].body["OVRS_ORD_UNPR"])

    def test_soxs_toss_session_cap_and_buy_authority(self):
        self.router.coordination_owner_id = "live-runtime:pm02"
        intent = {"broker_id": "toss", "symbol": "SOXS", "side": "SELL", "quantity": "2",
                  "order_type": "LIMIT", "price": "8.50", "currency": "USD", "identifier": "pm02-toss"}
        with (patch("live_trader.toss_adapter.client") as client,
              patch("live_trader.toss_adapter.owned_sell_quantity", return_value=Decimal(3)),
              patch("live_trader.toss_adapter.dispatch_funds", return_value={"required": "2", "available": "3"}),
              patch("trading_runtime.toss_session_scope.session_source") as sessions):
            api = client.return_value
            api.accounts.return_value = [{"accountSeq": "7", "accountType": "BROKERAGE", "accountNo": "12345678"}]
            api.stocks.return_value = [{"symbol": "SOXS", "market": "AMEX", "currency": "USD",
                                       "status": "ACTIVE", "securityType": "ETF"}]
            api.sellable_quantity.return_value = {"symbol": "SOXS", "sellableQuantity": "1"}
            api.place_order.return_value = {"clientOrderId": "pm02-toss", "orderId": "fake-toss"}
            sessions.return_value.current.return_value = None
            self.assert_blocked("INSTRUMENT_MARKET_CLOSED", intent)
            sessions.return_value.current.return_value = {"end": OPEN.replace(hour=21).isoformat()}
            self.assert_blocked("TOSS_INVALID_AMOUNT", {**intent, "quantity": "0"})
            self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_DENIED", intent)
            self.assert_blocked("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED", {**intent, "side": "BUY"})
            api.place_order.assert_not_called()
            api.sellable_quantity.return_value["sellableQuantity"] = "3"
            self.assertEqual(0, self.admission_count)
            self.assertTrue(self.router.place_order(intent)["ok"])
            api.place_order.assert_called_once()
            self.assertEqual("2", api.place_order.call_args.args[0]["quantity"])


def null_boundary(*_args, **_kwargs):
    return nullcontext({})
