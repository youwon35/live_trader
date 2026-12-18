"""Credential-scoped account reads. No order transport or private disk cache.

Only exact official read endpoints are reachable. OAuth tokenP authenticates reads;
it cannot mint a trading permit. Private responses and credentials stay in memory;
allowlisted unauthenticated public JSON may use the shared short-lived cache.
"""
from __future__ import annotations
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import weakref
from trading_runtime.kis_token_lifetime import token_deadline, token_http_error, token_rejected
from trading_runtime.request_opener import release_handlers

from trading_runtime.public_request_manager import (
    public_request_policy, shared_public_json, critical_request_scope, background_request_slot,
    remaining_request_seconds, PublicRequestUnavailable,
)
from trading_runtime.upbit_statement import UPBIT_STATEMENT_PATHS

from .live_adapters import build_upbit_authorization, sign_binance_query, split_kis_account
from .kis_overseas_funding import DEFAULT_MODE, MODE_KEY, funding_policy, parse_orderable_funding, resolve_funding_mode
from .kis_provisional_fees import SETTING_DEFAULTS as PROVISIONAL_FEE_DEFAULTS

ORIGINS = {"binance": "https://api.binance.com", "binance-futures": "https://fapi.binance.com",
           "upbit": "https://api.upbit.com", "kis": "https://openapi.koreainvestment.com:9443"}
READ_PATHS = {
 "binance": {"/api/v3/time", "/api/v3/account", "/api/v3/openOrders", "/api/v3/exchangeInfo", "/api/v3/account/commission", "/api/v3/avgPrice", "/api/v3/ticker/price", "/api/v3/myTrades", "/api/v3/order",
             "/api/v3/depth", "/api/v3/trades", "/api/v3/referencePrice", "/sapi/v1/account/apiRestrictions"},
 "binance-futures": {"/fapi/v1/time", "/fapi/v3/account", "/fapi/v1/openOrders", "/fapi/v1/exchangeInfo",
                     "/fapi/v1/accountConfig", "/fapi/v1/premiumIndex", "/fapi/v1/openAlgoOrders",
                     "/fapi/v3/positionRisk", "/fapi/v1/symbolConfig"},
 "upbit": {"/v1/accounts", "/v1/orders/chance", "/v1/orders/open", "/v1/ticker", "/v1/orderbook", "/v1/order"},
 "kis": {"/uapi/domestic-stock/v1/trading/intgr-margin",
         "/uapi/domestic-stock/v1/trading/order-resv-ccnl",
         "/uapi/overseas-stock/v1/trading/order-resv-list",
         "/uapi/domestic-stock/v1/trading/inquire-balance",
         "/uapi/overseas-stock/v1/trading/inquire-balance",
         "/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl",
         "/uapi/domestic-stock/v1/trading/inquire-psbl-order",
         "/uapi/overseas-stock/v1/trading/inquire-psamount",
         "/uapi/domestic-stock/v1/quotations/inquire-price",
         "/uapi/overseas-price/v1/quotations/price-detail",
         "/uapi/overseas-price/v1/quotations/inquire-time-indexchartprice",
         "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
         "/uapi/overseas-stock/v1/trading/inquire-ccnl",
         "/uapi/overseas-price/v1/quotations/price",
         "/uapi/overseas-stock/v1/trading/inquire-nccs",
         "/uapi/overseas-stock/v1/trading/foreign-margin",
         "/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance",
         "/uapi/overseas-stock/v1/trading/inquire-period-trans",
         "/uapi/overseas-stock/v1/trading/inquire-present-balance"},
}
STATEMENT_PATHS = {
    "binance": {"/api/v3/time", "/sapi/v1/capital/deposit/hisrec", "/sapi/v1/capital/withdraw/history",
                "/sapi/v1/asset/transfer"},
    "binance-futures": {"/fapi/v1/time", "/fapi/v1/accountConfig", "/fapi/v3/account", "/fapi/v1/income"},
    "upbit": UPBIT_STATEMENT_PATHS,
    "kis": {"/uapi/overseas-stock/v1/trading/inquire-period-trans", "/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance"},
}
KIS_TR_IDS = {
 "/uapi/domestic-stock/v1/trading/order-resv-ccnl": "CTSC0004R",
 "/uapi/overseas-stock/v1/trading/order-resv-list": "TTTT3039R",
 "/uapi/domestic-stock/v1/trading/intgr-margin": "TTTC0869R",
 "/uapi/overseas-stock/v1/trading/foreign-margin": "TTTC2101R",
 "/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance": "CTRP6010R",
 "/uapi/overseas-stock/v1/trading/inquire-period-trans": "CTOS4001R",
 "/uapi/overseas-stock/v1/trading/inquire-present-balance": "CTRP6504R",
 "/uapi/overseas-price/v1/quotations/inquire-time-indexchartprice": "FHKST03030200",
 "/uapi/overseas-price/v1/quotations/price-detail": "HHDFS76200200",
 "/uapi/domestic-stock/v1/trading/inquire-daily-ccld": "TTTC0081R",
 "/uapi/overseas-stock/v1/trading/inquire-ccnl": "TTTS3035R",
 "/uapi/domestic-stock/v1/quotations/inquire-price": "FHKST01010100",
 "/uapi/overseas-price/v1/quotations/price": "HHDFS00000300",
 "/uapi/domestic-stock/v1/trading/inquire-psbl-order": "TTTC8908R",
 "/uapi/overseas-stock/v1/trading/inquire-psamount": "TTTS3007R",
 "/uapi/domestic-stock/v1/trading/inquire-balance": "TTTC8434R",
 "/uapi/overseas-stock/v1/trading/inquire-balance": "TTTS3012R",
 "/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl": "TTTC0084R",
 "/uapi/overseas-stock/v1/trading/inquire-nccs": "TTTS3018R",
}
SETTING_KEYS = ("TOSS_CLIENT_ID", "TOSS_CLIENT_SECRET", "TOSS_ACCOUNT_SEQ", "TOSS_BASE_URL", "DEFAULT_STOCK_BROKER", "BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_BASE_URL", "BINANCE_FUTURES_BASE_URL",
 "UPBIT_ACCESS_KEY", "UPBIT_SECRET_KEY", "UPBIT_BASE_URL", "KIS_APP_KEY", "KIS_APP_SECRET",
 "KIS_ACCOUNT_NO", "KIS_ACCOUNT_PRODUCT_CODE", "KIS_BASE_URL", "KIS_ENV", MODE_KEY,
 *PROVISIONAL_FEE_DEFAULTS)
_TOKEN_CACHE = {}
_TOKEN_LOCK = threading.Lock()
_KIS_LOCK = threading.Lock()
_KIS_LAST = 0.0


class ReadBoundaryError(ValueError):
    pass


class ReadFailure(RuntimeError):
    """Safe status only. Never include a URL, remote response or credential."""
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ReadFailure("REDIRECT_BLOCKED")


class ReadOnlyTransport:
    def __init__(self, *, timeout=8, statements=False):
        self.timeout = timeout
        self._statements = statements
        self.events = []
        self._event_lock = threading.Lock()
        self._public_receipts = threading.local()
        self._opener = None
        self._opener_lock = threading.Lock()

    @property
    def opener(self):
        # Many account polls end before an HTTP read is needed. Keep one
        # private director per transport and detach its handler cycles when
        # the transport dies, without retaining the transport in the finalizer.
        with self._opener_lock:
            if self._opener is None:
                director = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
                weakref.finalize(self, release_handlers, director)
                self._opener = director
            return self._opener

    @opener.setter
    def opener(self, value):
        # An injected director is owned by the caller.
        with self._opener_lock:
            self._opener = value

    def _record_event(self, event):
        # Diagnostic trace only. Do not retain an unbounded list in a polling session.
        with self._event_lock:
            self.events.append(event)
            del self.events[:-1024]

    @property
    def last_public_observation(self):
        return getattr(self._public_receipts, "value", None)

    @last_public_observation.setter
    def last_public_observation(self, value):
        self._public_receipts.value = value

    def request(self, provider, method, path, *, query=None, headers=None, body=None):
        self.last_public_observation = None
        oauth = provider == "kis" and method == "POST" and path == "/oauth2/tokenP"
        paths = STATEMENT_PATHS if self._statements else READ_PATHS
        if not oauth and (method != "GET" or path not in paths.get(provider, ()) or body is not None):
            raise ReadBoundaryError("READ_ONLY_ENDPOINT_BLOCKED")
        if provider not in ORIGINS or (oauth and (
            query or set(body or {}) != {"grant_type", "appkey", "appsecret"}
            or body.get("grant_type") != "client_credentials")):
            raise ReadBoundaryError("READ_ONLY_ENDPOINT_BLOCKED")
        if provider == "kis" and not oauth and (headers or {}).get("tr_id") != KIS_TR_IDS[path]:
            raise ReadBoundaryError("READ_ONLY_TR_ID_BLOCKED")
        # Path is an exact constant, never URL input. A query cannot change the path.
        encoded = query if isinstance(query, str) else urllib.parse.urlencode(query or {}, doseq=True)
        url = ORIGINS[provider] + path + ("?" + encoded if encoded else "")
        req = urllib.request.Request(url, data=json.dumps(body).encode() if oauth else None,
                                     headers=headers or {}, method=method)
        event = {"provider": provider, "method": method, "path": path, "status": "UNKNOWN"}
        self._record_event(event)
        def load():
            try:
                response = self.opener.open(req, timeout=remaining_request_seconds(self.timeout))
            except urllib.error.HTTPError as error:
                if (provider, path, error.code) != ("binance", "/api/v3/referencePrice", 400):
                    try:
                        if provider == "kis" and method == "GET" and token_http_error(error):
                            raise ReadFailure("AUTH_REFRESH_REQUIRED") from None
                    finally:
                        error.close()
                    raise
                response = error
            with response:
                # Defense even for an injected opener which did not use NoRedirect.
                if response.geturl() != url:
                    raise ReadFailure("REDIRECT_BLOCKED")
                raw = response.read(4 * 1024 * 1024 + 1)
                if len(raw) > 4 * 1024 * 1024:
                    raise ReadFailure("RESPONSE_LIMIT")
                if not 200 <= response.status < 300:
                    absent = json.loads(raw) if (provider, path, response.status) == ("binance", "/api/v3/referencePrice", 400) else None
                    if (isinstance(absent, dict) and absent.get("code") == -2043
                            and isinstance(query, dict) and set(query) == {"symbol"}):
                        return {"symbol": query["symbol"], "referencePrice": None}, {}
                    raise ReadFailure("HTTP_ERROR")
                if provider == "kis" and path in {
                    "/uapi/domestic-stock/v1/trading/order-resv-ccnl",
                    "/uapi/overseas-stock/v1/trading/order-resv-list",
                }:
                    from .kis_reserved_order_observation import decode_reserved_order_response
                    payload = decode_reserved_order_response(raw)
                elif provider == "kis" and path == "/uapi/domestic-stock/v1/trading/intgr-margin":
                    from .kis_integrated_margin_observation import decode_integrated_margin_response
                    payload = decode_integrated_margin_response(raw)
                elif provider == "kis" and path == "/uapi/overseas-stock/v1/trading/foreign-margin":
                    from .kis_margin_observation import decode_margin_response
                    payload = decode_margin_response(raw)
                elif provider == "kis" and path in {
                    "/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance",
                    "/uapi/overseas-stock/v1/trading/inquire-period-trans",
                    "/uapi/overseas-stock/v1/trading/inquire-present-balance",
                }:
                    from .kis_usd_observations import decode_usd_response
                    payload = decode_usd_response(raw)
                elif provider == "kis" and path in {
                    "/uapi/domestic-stock/v1/trading/inquire-balance",
                    "/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl",
                    "/uapi/overseas-stock/v1/trading/inquire-balance",
                    "/uapi/overseas-stock/v1/trading/inquire-nccs",
                }:
                    from .kis_account_inventory_observation import decode_inventory_response
                    payload = decode_inventory_response(raw)
                else:
                    payload = json.loads(raw)
                if provider == "kis" and method == "GET" and token_rejected(response.status, payload):
                    raise ReadFailure("AUTH_REFRESH_REQUIRED")
                return payload, {str(k).lower(): str(v) for k, v in response.headers.items()}
        self.last_public_observation = None
        try:
            # The sealed FX HTTP clock proof needs its own physical response.
            # Authenticated/account requests never enter the public cache.
            if (not self._statements and method == "GET" and body is None and path != "/v1/orderbook"
                    and public_request_policy(url, headers)):
                observation = shared_public_json(url, headers or {}, load,
                    priority="ORDER", max_age_seconds=0.5, timeout_seconds=self.timeout)
                self.last_public_observation = observation
                result = observation.payload, dict(observation.response_headers)
            else:
                scope = (background_request_slot(provider, self.timeout) if self._statements else
                         critical_request_scope(provider, purpose="PROTECTION", timeout_seconds=self.timeout))
                with scope:
                    result = load()
            event["status"] = "AVAILABLE"
            return result
        except ReadFailure:
            event["status"] = "BLOCKED"
            raise
        except (OSError, ValueError, urllib.error.URLError, PublicRequestUnavailable):
            event["status"] = "UNAVAILABLE"
            raise ReadFailure("READ_UNAVAILABLE") from None


def runtime_settings():
    """Snapshot already loaded Live settings; never migrate or write settings."""
    values = {key: os.environ.get(key, "").strip() for key in SETTING_KEYS}
    values[MODE_KEY] = values[MODE_KEY] or DEFAULT_MODE
    return values


def decimal(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _complete_number(value):
    result = decimal(value)
    if result is None:
        raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
    return result


def upbit_chance_balances(chance, symbol):
    market = chance.get("market") if isinstance(chance, dict) else None
    bid = chance.get("bid_account") if isinstance(chance, dict) else None
    ask = chance.get("ask_account") if isinstance(chance, dict) else None
    quote, _, base = symbol.partition("-")
    if (not quote or not base or not isinstance(market, dict) or market.get("id") != symbol
            or not isinstance(bid, dict) or bid.get("currency") != quote
            or not isinstance(ask, dict) or ask.get("currency") != base):
        raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
    return _complete_number(bid.get("balance")), _complete_number(ask.get("balance"))


def _required_balance(provider, facts, side, quantity, limit_price):
    if side == "SELL":
        return quantity
    if side != "BUY" or quantity is None or limit_price is None:
        return None
    with localcontext() as context:
        context.prec = 80
        amount = quantity * limit_price
        if provider == "upbit":
            fee = decimal(facts.get("_fee"))
            if fee is None or fee >= 1:
                return None
            amount *= 1 + fee
        return amount


class ReadOnlyBrokerReader:
    def __init__(self, settings, *, transport=None, toss_client=None):
        self.settings = dict(settings)
        self.transport = transport or ReadOnlyTransport()
        self._toss_client = toss_client

    def _observe_toss(self, lane, symbol):
        """Connection facts only; buying power cannot stand in for cash or NAV."""
        result = {"status": "UNKNOWN", "account": "UNKNOWN", "openOrders": "UNKNOWN",
                  "orderability": "UNKNOWN", "fundsCheck": "UNKNOWN", "accountBinding": "NOT_VERIFIED",
                  "availableCash": None, "availableAssetQuantity": None, "feeRate": None,
                  "constraints": {}, "capitalBasis": "UNKNOWN", "capitalPercent": 100,
                  "currency": "", "privateValuesLocalOnly": True}
        try:
            if lane not in {"toss-kr", "toss-us"}:
                raise ReadFailure("TOSS_EXPLICIT_MARKET_REQUIRED")
            from trading_runtime.toss_securities import TossClient
            from .toss_adapter import prepare_read_only
            api = self._toss_client or TossClient.from_settings(self.settings, read_only=True)
            # Account verification takes the snapshot configuration, not mutable
            # process-global settings. No order method is reachable here.
            report = prepare_read_only(symbol=symbol, market_country="KR" if lane == "toss-kr" else "US",
                                       api=api, settings=self.settings)
            account = report["accounts"][0]
            result.update({"status": "PARTIAL", "account": "AVAILABLE", "currency": report["currency"],
                "accountBinding": "BROKER_ACCOUNT_OBSERVED", "maskedAccount": account["maskedAccount"],
                "buyingPower": account["buying_power"], "capitalBasis": "BUYING_POWER_NOT_ACCOUNT_EQUITY",
                "openOrders": "PRESENT" if report["openOrderCount"] else "REGULAR_SYMBOL_NONE_ALGO_UNKNOWN",
                "detail": "토스 계좌·일반 미체결 조회입니다. 주문 가능 금액은 예수금·총자산이 아니며 실행 승인이 아닙니다."})
        except (ValueError, RuntimeError, OSError, TypeError, KeyError, ArithmeticError):
            result["status"] = "TOSS_ACCOUNT_PREPARATION_UNAVAILABLE"
        result["asOf"] = datetime.now(timezone.utc).isoformat()
        return result

    def _get(self, provider, path, **kwargs):
        try:
            value, headers = self.transport.request(provider, "GET", path, **kwargs)
            if provider == "kis" and token_rejected(200, value):
                raise ReadFailure("AUTH_REFRESH_REQUIRED")
        except ReadFailure as error:
            if provider == "kis" and str(error) == "AUTH_REFRESH_REQUIRED":
                sent = next((v for k, v in (kwargs.get("headers") or {}).items()
                             if k.lower() == "authorization"), None)
                key = self._kis_token_key()
                with _TOKEN_LOCK:
                    cached = _TOKEN_CACHE.get(key)
                    if cached and sent == "Bearer " + cached[0]:
                        del _TOKEN_CACHE[key]
            raise
        if isinstance(value, dict) and (value.get("error") or ("code" in value and int(value.get("code") or 0) < 0)):
            raise ReadFailure("BROKER_READ_REJECTED")
        return value, headers

    def _credentials(self, provider):
        names = {"binance": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
                 "binance-futures": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
                 "upbit": ("UPBIT_ACCESS_KEY", "UPBIT_SECRET_KEY"),
                 "kis": ("KIS_APP_KEY", "KIS_APP_SECRET", "KIS_ACCOUNT_NO", "KIS_ACCOUNT_PRODUCT_CODE")}[provider]
        if any(not self.settings.get(key) for key in names):
            raise ReadFailure("CREDENTIALS_MISSING")
        base_key = {"binance": "BINANCE_BASE_URL", "binance-futures": "BINANCE_FUTURES_BASE_URL",
                    "upbit": "UPBIT_BASE_URL", "kis": "KIS_BASE_URL"}[provider]
        if self.settings.get(base_key, "").rstrip("/") not in ("", ORIGINS[provider]):
            raise ReadFailure("CONFIGURED_ORIGIN_BLOCKED")

    def read(self, lane, symbol, *, side="", quantity=None, limit_price=None):
        if str(lane).startswith("toss"):
            result = self._observe_toss(lane, symbol)
            return {k: v for k, v in result.items() if k not in {"buyingPower", "maskedAccount", "availableCash", "availableAssetQuantity"}}
        provider = "kis" if lane in {"kis-kr", "kis-us"} else lane
        if provider not in ORIGINS:
            return {"status": "UNSUPPORTED", "account": "UNKNOWN", "openOrders": "UNKNOWN",
                    "orderability": "UNKNOWN", "fundsCheck": "UNKNOWN"}
        result = {"status": "UNKNOWN", "account": "UNKNOWN", "openOrders": "UNKNOWN",
                  "orderability": "UNKNOWN", "fundsCheck": "UNKNOWN", "credentialSource": "LIVE_RUNTIME_SETTINGS",
                  "accountBinding": "NOT_VERIFIED", "currency": ""}
        try:
            self._credentials(provider)
            facts = self._binance(provider, symbol) if provider.startswith("binance") else (
                self._upbit(symbol) if provider == "upbit" else self._kis(lane, symbol))
            if lane == "kis-us":
                result["fundingDiagnostics"] = funding_policy(self.settings, exchange="NASD", currency="USD")
                if resolve_funding_mode(self.settings) == "INTEGRATED_MARGIN":
                    facts["_quote"] = None  # No USD-cash fallback for a shared KRW funding preference.
            result.update({key: value for key, value in facts.items() if not key.startswith("_")})
            available = facts.get("_quote") if side == "BUY" else facts.get("_base") if side == "SELL" else None
            needed = _required_balance(provider, facts, side, quantity, limit_price)
            if available is not None and needed is not None:
                result["fundsCheck"] = "WITHIN_OBSERVED_BALANCE" if needed <= available else "INSUFFICIENT_OBSERVED_BALANCE"
            if provider == "binance-futures":
                result["fundsCheck"] = "UNKNOWN"  # Margin/leverage/position-side risk is a separate live gate.
            result["status"] = "OBSERVED" if result["account"] == "AVAILABLE" else "PARTIAL"
        except ReadFailure as exc:
            result["status"] = str(exc)
        except (ValueError, TypeError, KeyError, ArithmeticError):
            result["status"] = "INVALID_ACCOUNT_RESPONSE"
        result["asOf"] = datetime.now(timezone.utc).isoformat()
        # No account balances, IDs, keys, raw broker responses, or tokens cross this boundary.
        return result

    def observe_preparation(self, lane, symbol, *, side="", quantity=None, limit_price=None):
        """Local explicit preview only. Private balances are never persisted by this reader."""
        if str(lane).startswith("toss"):
            return self._observe_toss(lane, symbol)
        from .account_profiles import saved_account_profiles
        provider = "kis" if lane in {"kis-kr", "kis-us"} else lane
        result = {"status": "UNKNOWN", "account": "UNKNOWN", "openOrders": "UNKNOWN",
                  "orderability": "UNKNOWN", "fundsCheck": "UNKNOWN", "accountBinding": "NOT_VERIFIED",
                  "availableCash": None, "availableAssetQuantity": None, "feeRate": None,
                  "constraints": {}, "capitalBasis": "ACCOUNT_AVAILABLE_CASH", "capitalPercent": 100,
                  "currency": "", "privateValuesLocalOnly": True}
        try:
            if provider not in {"binance", "upbit", "kis"}:
                raise ReadFailure("CASH_SPOT_SCOPE_REQUIRED")
            self._credentials(provider)
            profiles = [p for p in saved_account_profiles(self.settings) if p["brokerId"] == provider]
            if len(profiles) != 1:
                raise ReadFailure("SAVED_ACCOUNT_BINDING_UNAVAILABLE")
            facts = self._binance(provider, symbol) if provider == "binance" else self._upbit(symbol) if provider == "upbit" else self._kis(lane, symbol)
            if lane == "kis-us":
                facts["fundingDiagnostics"] = funding_policy(self.settings, exchange="NASD", currency="USD")
                if resolve_funding_mode(self.settings) == "INTEGRATED_MARGIN":
                    facts["_quote"] = None
                    facts["_maximumQty"] = None
            if provider == "kis" and limit_price is not None:
                facts.update(self._kis_cash(lane, symbol, limit_price))
            result.update({key: value for key, value in facts.items() if not key.startswith("_")})
            result.update({"accountAlias": profiles[0]["alias"], "maskedAccount": profiles[0]["maskedAccount"],
                           "profileId": profiles[0]["profileId"], "accountBinding": "SAVED_CREDENTIAL_CONFIGURATION_OBSERVED"})
            for field, key in (("availableCash", "_quote"), ("availableAssetQuantity", "_base")):
                if facts.get(key) is not None:
                    result[field] = format(facts[key], "f")
            if provider == "binance":
                fee = decimal(facts.get("_commission"))
                filters = facts.get("_filters")
                if not isinstance(filters, list):
                    raise ReadFailure("INVALID_MARKET_CONSTRAINTS")
                allowed = {"LOT_SIZE": ("minQty", "maxQty", "stepSize"), "PRICE_FILTER": ("minPrice", "maxPrice", "tickSize"),
                           "MIN_NOTIONAL": ("minNotional",), "NOTIONAL": ("minNotional", "maxNotional")}
                for row in filters:
                    if isinstance(row, dict) and row.get("filterType") in allowed:
                        kind = row["filterType"]
                        if kind in result["constraints"]:
                            raise ReadFailure("AMBIGUOUS_MARKET_CONSTRAINTS")
                        result["constraints"][kind] = {k: format(_complete_number(row.get(k)), "f") for k in allowed[kind]}
            elif provider == "upbit":
                fee = decimal(facts.get("_ask_fee" if side == "SELL" else "_fee"))
                market = facts.get("_chance", {})
                rules = market.get("ask" if side == "SELL" else "bid")
                if not isinstance(rules, dict):
                    raise ReadFailure("INVALID_MARKET_CONSTRAINTS")
                result["constraints"] = {"minNotional": format(_complete_number(rules.get("min_total")), "f"),
                    "maxNotional": format(_complete_number(market.get("max_total")), "f"),
                    "limitBuySupported": "limit" in market.get("bid_types", []),
                    "quantityStep": None, "priceTick": None}
                # Current chance API provides notional bounds, not an authoritative quantity/price grid.
            else:
                fee = None  # Contract fee assumptions remain distinct from actual broker commissions.
                result["constraints"] = {"quantityStep": "1", "minQuantity": "1", "priceTick": None,
                                          "maximumBuyQuantity": str(facts.get("_maximumQty")) if facts.get("_maximumQty") is not None else None}
            result["feeRate"] = format(fee, "f") if fee is not None else None
            available = facts.get("_quote") if side == "BUY" else facts.get("_base") if side == "SELL" else None
            needed = _required_balance(provider, facts, side, quantity, limit_price)
            if available is not None and needed is not None:
                result["fundsCheck"] = "WITHIN_OBSERVED_BALANCE" if needed <= available else "INSUFFICIENT_OBSERVED_BALANCE"
            result["status"] = "OBSERVED" if result["account"] == "AVAILABLE" else "PARTIAL"
        except ReadFailure as exc:
            result["status"] = str(exc)
        except (ValueError, TypeError, KeyError, ArithmeticError):
            result["status"] = "INVALID_ACCOUNT_RESPONSE"
        result["asOf"] = datetime.now(timezone.utc).isoformat()
        return result

    def observe_kis_account_inventory_preparation(self):
        """Explicit bounded KR/US inventory records, never whole-account authority."""
        from .kis_account_inventory_observation import (
            KisAccountInventoryReader, safe_inventory_summary, us_holdings_account_echo,
        )
        from .kis_account_verification import inventory_preparation
        try:
            capture = KisAccountInventoryReader(self).observe(max_pages=2)
            summary = safe_inventory_summary(capture)
            return inventory_preparation(summary, us_account_echo=us_holdings_account_echo(capture, summary, self.settings))
        except (ValueError, OSError, RuntimeError, TypeError, KeyError, ArithmeticError):
            return inventory_preparation()

    def observe_kis_reserved_order_preparation(self):
        """Explicit recent-date filtered facts; never all reserved/conditional orders."""
        from .kis_reserved_order_observation import KisReservedOrderReader, safe_reserved_order_summary
        from .kis_reserved_order_preparation import recent_reserved_window, reserved_preparation
        try:
            capture = KisReservedOrderReader(self).observe(**recent_reserved_window(), max_pages=2)
            return reserved_preparation(safe_reserved_order_summary(capture))
        except (ValueError, OSError, RuntimeError, TypeError, KeyError, ArithmeticError):
            return reserved_preparation()

    def observe_kis_settlement_history_preparation(self, *, start_date, end_date, max_pages=2):
        """Explicit caller dates, existing GET-only reader; no automatic lookback."""
        from .kis_usd_observations import KisUsdObservationReader
        from .kis_settlement_history_preparation import summarize_settlement_history, validate_history_request
        validate_history_request(start_date=start_date, end_date=end_date, max_pages=max_pages)
        capture = KisUsdObservationReader(self).observe('REPORTED_PERIOD_TRANSACTIONS',
            start_date=start_date, end_date=end_date, max_pages=max_pages)
        return summarize_settlement_history(capture, expected_start_date=start_date,
            expected_end_date=end_date, max_pages=max_pages)

    def read_kis_cash_buy_evidence(self, wire, *, access_token):
        """Read only the selected order's account using its prepared token."""
        from trading_runtime.kis_cash_reservation import KIS_CASH_READ_ROUTES, read_kis_cash_reservation_evidence
        from trading_runtime.order_coordination import CoordinationError, credential_account_identity

        self._credentials("kis")
        number, product = split_kis_account(self.settings["KIS_ACCOUNT_NO"], self.settings["KIS_ACCOUNT_PRODUCT_CODE"])
        account_identity = credential_account_identity(broker="kis", account_number=number, account_product=product)
        if (wire.broker != "kis" or wire.account_identity != account_identity or not access_token
                or self.settings.get("KIS_ENV", "").lower() not in {"", "real", "live"}):
            raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_REQUIRED")

        def get(path, tr_id, params, continuation):
            if ((path, tr_id) not in KIS_CASH_READ_ROUTES or KIS_TR_IDS.get(path) != tr_id or continuation not in {"", "N"}
                    or (params.get("CANO"), params.get("ACNT_PRDT_CD")) != (number, product)):
                raise ReadBoundaryError("READ_ONLY_CASH_SCOPE_BLOCKED")
            headers = {"authorization": f"Bearer {access_token}", "appkey": self.settings["KIS_APP_KEY"],
                       "appsecret": self.settings["KIS_APP_SECRET"], "tr_id": tr_id, "custtype": "P"}
            if continuation:
                headers["tr_cont"] = continuation
            self._pace_kis()
            payload, response_headers = self._get("kis", path, query=params, headers=headers)
            return payload, response_headers.get("tr_cont", "").strip().upper()

        return read_kis_cash_reservation_evidence(account_number=number, account_product=product,
            currency=wire.currency, symbol=wire.symbol, quantity=wire.quantity, limit_price=wire.limit_price,
            request_hash=wire.request_hash, get=get, exchange=wire.exchange)

    def observe_kis_integrated_financial_preparation(self):
        """Explicit preparation: one account GET and existing local books, no writes."""
        from .kis_integrated_margin_observation import (
            KisIntegratedMarginObservationReader, safe_observation_summary,
        )
        from .kis_shared_krw_readiness import (
            inspect_shared_krw_readiness, safe_shared_krw_readiness_summary,
        )
        from .kis_shared_krw_local import read_existing_owned_books
        from .kis_integrated_financial_preparation import validate_integrated_financial_preparation_diagnostic
        from .env_loader import default_runtime_data_root
        from .kis_shared_krw_paths import selected_capital_path
        report = {"schemaVersion": "kis-integrated-financial-preparation-v1",
            "status": "UNAVAILABLE", "integratedObservation": None,
            "sharedKrwReadiness": None, "localOwnedInventory": None,
            "productionReady": False, "orderAuthorityGranted": False,
            "sharedCashReservationVerified": False, "actualFeeObserved": False,
            "actualFxExecutionObserved": False, "settlementFinalityVerified": False}
        try:
            if resolve_funding_mode(self.settings) != "INTEGRATED_MARGIN":
                report["status"] = "NOT_REQUESTED_FOR_FOREIGN_CASH"
                return report
            capture = KisIntegratedMarginObservationReader(self).observe(max_pages=1)
            inventory = read_existing_owned_books(
                selected_capital_path(default_runtime_data_root(),self.settings),
                capture["accountBinding"])
            shared = inspect_shared_krw_readiness(integrated_observation=capture,
                owned_books=inventory["ownedBooks"], open_orders=None,
                now=datetime.now(timezone.utc))
            report.update(status="REPORTED_REFERENCE_AND_LOCAL_DEPENDENCIES_ONLY",
                integratedObservation=safe_observation_summary(capture),
                sharedKrwReadiness=safe_shared_krw_readiness_summary(shared),
                localOwnedInventory={key: inventory.get(key) for key in
                    ("status", "reasons", "localGeneration", "dependencyHash", "sourceMeaning")})
            report = validate_integrated_financial_preparation_diagnostic(report)
        except (ValueError, OSError, RuntimeError, TypeError, KeyError, ArithmeticError):
            # Private capture, local scope data and remote error text cannot escape.
            report.update(status="UNAVAILABLE", integratedObservation=None,
                sharedKrwReadiness=None, localOwnedInventory=None)
        return report

    def observe_kis_usd_financial_preparation(self):
        """One currency-margin GET, sanitized information only; no cash inference."""
        from .kis_margin_observation import KisMarginObservationReader, safe_observation_summary
        from .kis_usd_preparation import build_usd_preparation_diagnostic
        try:
            capture = KisMarginObservationReader(self).observe(max_pages=1)
            return build_usd_preparation_diagnostic(safe_observation_summary(capture))
        except (ValueError, OSError, RuntimeError, TypeError, KeyError):
            # Broker text and private response fields cannot enter the report.
            return build_usd_preparation_diagnostic()

    def kis_reference_price(self, lane, symbol):
        """Official GET quote, no draft selection. NASD scope stays explicit/unverified."""
        self._credentials("kis")
        if self.settings.get("KIS_ENV", "").lower() not in ("", "real", "live"):
            raise ReadFailure("LIVE_ACCOUNT_ENVIRONMENT_REQUIRED")
        token = self._kis_token()
        path = "/uapi/domestic-stock/v1/quotations/inquire-price" if lane == "kis-kr" else "/uapi/overseas-price/v1/quotations/price"
        query = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol} if lane == "kis-kr" else {"AUTH": "", "EXCD": "NAS", "SYMB": symbol}
        self._pace_kis()
        payload, headers = self._get("kis", path, query=query, headers={"authorization": "Bearer " + token,
            "appkey": self.settings["KIS_APP_KEY"], "appsecret": self.settings["KIS_APP_SECRET"], "tr_id": KIS_TR_IDS[path], "custtype": "P"})
        if not isinstance(payload, dict) or str(payload.get("rt_cd")) != "0" or headers.get("tr_cont", "").upper() in {"F", "M"}:
            raise ReadFailure("QUOTE_UNAVAILABLE")
        output = payload.get("output")
        if not isinstance(output, dict):
            raise ReadFailure("QUOTE_UNAVAILABLE")
        value = _complete_number(output.get("stck_prpr" if lane == "kis-kr" else "last"))
        if value <= 0:
            raise ReadFailure("QUOTE_UNAVAILABLE")
        return value

    def _kis_cash(self, lane, symbol, price):
        if price <= 0:
            raise ReadFailure("REFERENCE_PRICE_REQUIRED")
        token = self._kis_token()
        cano, product = split_kis_account(self.settings["KIS_ACCOUNT_NO"], self.settings["KIS_ACCOUNT_PRODUCT_CODE"])
        overseas = lane == "kis-us"
        path = "/uapi/overseas-stock/v1/trading/inquire-psamount" if overseas else "/uapi/domestic-stock/v1/trading/inquire-psbl-order"
        query = {"CANO": cano, "ACNT_PRDT_CD": product}
        query.update({"OVRS_EXCG_CD": "NASD", "OVRS_ORD_UNPR": format(price, "f"), "ITEM_CD": symbol} if overseas else {
            "PDNO": symbol, "ORD_UNPR": format(price, "f"), "ORD_DVSN": "00", "CMA_EVLU_AMT_ICLD_YN": "N", "OVRS_ICLD_YN": "N"})
        self._pace_kis()
        payload, response_headers = self._get("kis", path, query=query, headers={"authorization": "Bearer " + token,
            "appkey": self.settings["KIS_APP_KEY"], "appsecret": self.settings["KIS_APP_SECRET"], "tr_id": KIS_TR_IDS[path], "custtype": "P"})
        if not isinstance(payload, dict) or str(payload.get("rt_cd")) != "0" or response_headers.get("tr_cont", "").upper() in {"F", "M"}:
            raise ReadFailure("INCOMPLETE_ACCOUNT_RESPONSE")
        output = payload.get("output")
        if isinstance(output, list) and len(output) == 1:
            output = output[0]
        if not isinstance(output, dict):
            raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
        if overseas:
            if output.get("tr_crcy_cd") != "USD":
                raise ReadFailure("ACCOUNT_CURRENCY_MISMATCH")
            if resolve_funding_mode(self.settings) == "INTEGRATED_MARGIN":
                reported = parse_orderable_funding(self.settings, output, exchange="NASD", currency="USD")
                return {"_quote": None, "_maximumQty": None,
                        "fundingDiagnostics": reported, "cashScope": "KIS_INTEGRATED_MARGIN_REFERENCE_ONLY",
                        "cashReferencePrice": format(price, "f"), "cashReferencePriceSource": "USER_LIMIT_PRICE"}
            cash = min(_complete_number(output.get("ord_psbl_frcr_amt")), _complete_number(output.get("ovrs_ord_psbl_amt")))
            max_qty = _complete_number(output.get("ord_psbl_qty"))
        else:
            cash = min(_complete_number(output.get("ord_psbl_cash")), _complete_number(output.get("nrcvb_buy_amt")))
            max_qty = _complete_number(output.get("nrcvb_buy_qty"))
        return {"_quote": cash, "_maximumQty": max_qty, "cashScope": "KIS_NASD_USD_NO_AUTO_FX" if overseas else "KIS_NO_MARGIN_NO_CMA_NO_OVERSEAS",
                "cashReferencePrice": format(price, "f"), "cashReferencePriceSource": "USER_LIMIT_PRICE"}

    def _binance(self, provider, symbol):
        prefix = "/api/v3" if provider == "binance" else "/fapi/v1"
        clock, _ = self._get(provider, prefix + "/time")
        timestamp = int(clock["serverTime"])
        signed = lambda params: sign_binance_query({**params, "timestamp": timestamp, "recvWindow": 10000}, self.settings["BINANCE_API_SECRET"])
        headers = {"X-MBX-APIKEY": self.settings["BINANCE_API_KEY"]}
        account, _ = self._get(provider, "/api/v3/account" if provider == "binance" else "/fapi/v3/account",
                              query=signed({}), headers=headers)
        if not isinstance(account, dict) or not isinstance(account.get("balances" if provider == "binance" else "assets"), list):
            raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
        facts = {"account": "AVAILABLE", "openOrders": "UNKNOWN", "orderability": "UNKNOWN", "currency": "", "openOrdersScope": "SELECTED_SYMBOL_ONLY", "conditionalOrders": "UNKNOWN" if provider == "binance-futures" else "INCLUDED_IN_REGULAR_QUERY"}
        orders, _ = self._get(provider, prefix + "/openOrders", query=signed({"symbol": symbol}), headers=headers)
        if isinstance(orders, list):
            facts["openOrders"] = "PRESENT" if orders else ("REGULAR_SYMBOL_NONE_ALGO_UNKNOWN" if provider == "binance-futures" else "SYMBOL_NONE_OBSERVED")
        else:
            raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
        info, _ = self._get(provider, prefix + "/exchangeInfo", query={"symbol": symbol} if provider == "binance" else {})
        if not isinstance(info, dict) or not isinstance(info.get("symbols"), list) or any(not isinstance(row, dict) for row in info["symbols"]):
            raise ReadFailure("INVALID_MARKET_CONSTRAINTS")
        matches = [item for item in info.get("symbols", []) if item.get("symbol") == symbol]
        if len(matches) != 1:
            raise ReadFailure("AMBIGUOUS_MARKET_CONSTRAINTS")
        market = matches[0]
        facts["_filters"] = market.get("filters", [])
        facts["_commission"] = account.get("commissionRates", {}).get("taker") if isinstance(account.get("commissionRates"), dict) else None
        facts["currency"] = str(market.get("quoteAsset") or "")
        facts["orderability"] = ("MARKET_AND_ACCOUNT_ENABLED" if market.get("status") == "TRADING" and account.get("canTrade") is True
            else "BLOCKED" if market.get("status") not in (None, "TRADING") or account.get("canTrade") is False else "UNKNOWN")
        if provider == "binance":
            if market.get("isSpotTradingAllowed") is False:
                facts["orderability"] = "BLOCKED"
            base, quote = market.get("baseAsset"), market.get("quoteAsset")
            if (not base or not quote or not isinstance(base, str) or not isinstance(quote, str)
                    or base + quote != symbol or base == quote
                    or any(not isinstance(item, dict) for item in account["balances"])):
                raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
            for field, asset in (("_quote", market.get("quoteAsset")), ("_base", market.get("baseAsset"))):
                rows = [item for item in account["balances"] if item.get("asset") == asset]
                if len(rows) > 1:
                    raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
                if len(rows) == 1:
                    facts[field] = _complete_number(rows[0].get("free"))
        return facts

    def _upbit(self, symbol):
        def get(path, params=None):
            query = params or {}
            authorization = build_upbit_authorization(self.settings["UPBIT_ACCESS_KEY"], self.settings["UPBIT_SECRET_KEY"], query)
            return self._get("upbit", path, query=query, headers={"Authorization": authorization})[0]
        account = get("/v1/accounts")
        if not isinstance(account, list):
            raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
        facts = {"account": "AVAILABLE", "openOrders": "UNKNOWN", "orderability": "UNKNOWN", "currency": symbol.split("-")[0]}
        wait = get("/v1/orders/open", {"market": symbol, "state": "wait", "limit": 100})
        watch = get("/v1/orders/open", {"market": symbol, "state": "watch", "limit": 100})
        if not isinstance(wait, list) or not isinstance(watch, list):
            raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
        facts["openOrders"] = "PRESENT" if wait or watch else "SYMBOL_NONE_OBSERVED"
        facts["openOrdersScope"] = "SELECTED_SYMBOL_WAIT_AND_WATCH"
        chance = get("/v1/orders/chance", {"market": symbol})
        facts["_quote"], facts["_base"] = upbit_chance_balances(chance, symbol)
        facts["orderability"] = "MARKET_AND_ACCOUNT_ENABLED" if chance["market"].get("state") == "active" else "BLOCKED"
        facts["_chance"] = chance["market"]
        facts["_fee"] = chance.get("bid_fee")
        facts["_ask_fee"] = chance.get("ask_fee")
        return facts

    def _kis_token_key(self):
        import hashlib
        return hashlib.sha256((self.settings["KIS_APP_KEY"] + "\0" + self.settings["KIS_APP_SECRET"]).encode()).hexdigest()

    def _kis_token(self):
        key = self._kis_token_key()
        with _TOKEN_LOCK:
            cached = _TOKEN_CACHE.get(key)
            if cached and cached[1].valid(time.time(), time.monotonic()):
                return cached[0]
            self._pace_kis()
            wall, tick = time.time(), time.monotonic()
            payload, _ = self.transport.request("kis", "POST", "/oauth2/tokenP",
                headers={"content-type": "application/json"}, body={"grant_type": "client_credentials",
                "appkey": self.settings["KIS_APP_KEY"], "appsecret": self.settings["KIS_APP_SECRET"]})
            if (not isinstance(payload, dict) or token_rejected(200, payload)
                    or not isinstance(payload.get("access_token"), str) or not payload["access_token"].strip()):
                raise ReadFailure("AUTH_REFRESH_REQUIRED")
            try:
                deadline = token_deadline(payload, wall, tick)
            except ValueError:
                raise ReadFailure("AUTH_REFRESH_REQUIRED") from None
            if not deadline.valid(time.time(), time.monotonic()):
                raise ReadFailure("AUTH_REFRESH_REQUIRED")
            _TOKEN_CACHE.clear()  # Bounded, memory only; never touch operational token caches.
            _TOKEN_CACHE[key] = (payload["access_token"], deadline)
            return payload["access_token"]

    @staticmethod
    def _pace_kis():
        global _KIS_LAST
        with _KIS_LOCK:
            time.sleep(max(0, 2.1 - (time.monotonic() - _KIS_LAST)))
            _KIS_LAST = time.monotonic()

    def _kis(self, lane, symbol):
        if self.settings.get("KIS_ENV", "").lower() not in ("", "real", "live"):
            raise ReadFailure("LIVE_ACCOUNT_ENVIRONMENT_REQUIRED")
        token = self._kis_token()
        cano, product = split_kis_account(self.settings["KIS_ACCOUNT_NO"], self.settings["KIS_ACCOUNT_PRODUCT_CODE"])
        overseas = lane == "kis-us"
        balance_path = "/uapi/" + ("overseas" if overseas else "domestic") + "-stock/v1/trading/inquire-balance"
        pending_path = "/uapi/overseas-stock/v1/trading/inquire-nccs" if overseas else "/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl"
        context = "200" if overseas else "100"
        def pages(path, extra):
            rows = []; seen = set(); fk = nk = ""
            for index in range(20):
                params = {"CANO": cano, "ACNT_PRDT_CD": product, **extra,
                          "CTX_AREA_FK" + context: fk, "CTX_AREA_NK" + context: nk}
                headers = {"authorization": "Bearer " + token, "appkey": self.settings["KIS_APP_KEY"],
                           "appsecret": self.settings["KIS_APP_SECRET"], "tr_id": KIS_TR_IDS[path], "custtype": "P"}
                if index:
                    headers["tr_cont"] = "N"
                self._pace_kis()
                payload, response_headers = self._get("kis", path, query=params, headers=headers)
                if not isinstance(payload, dict) or str(payload.get("rt_cd")) != "0":
                    raise ReadFailure("BROKER_READ_REJECTED")
                output = payload.get("output1" if path == balance_path else "output")
                if not isinstance(output, list):
                    raise ReadFailure("INVALID_ACCOUNT_RESPONSE")
                rows.extend(output)
                if response_headers.get("tr_cont", "").strip().upper() not in ("F", "M"):
                    return rows
                fk, nk = str(payload.get("ctx_area_fk" + context) or ""), str(payload.get("ctx_area_nk" + context) or "")
                if not (fk or nk) or (fk, nk) in seen:
                    raise ReadFailure("INCOMPLETE_ACCOUNT_RESPONSE")
                seen.add((fk, nk))
            raise ReadFailure("INCOMPLETE_ACCOUNT_RESPONSE")
        balance_params = {"OVRS_EXCG_CD": "NASD", "TR_CRCY_CD": "USD"} if overseas else {
            "AFHR_FLPR_YN": "N", "OFL_YN": "", "INQR_DVSN": "02", "UNPR_DVSN": "01",
            "FUND_STTL_ICLD_YN": "N", "FNCG_AMT_AUTO_RDPT_YN": "N", "PRCS_DVSN": "00"}
        rows = pages(balance_path, balance_params)
        facts = {"account": "AVAILABLE", "openOrders": "UNKNOWN", "orderability": "UNKNOWN", "currency": "USD" if overseas else "KRW"}
        try:
            pending = pages(pending_path, {"OVRS_EXCG_CD": "NASD", "SORT_SQN": "DS"} if overseas else {"INQR_DVSN_1": "0", "INQR_DVSN_2": "0"})
            facts["openOrders"] = "PRESENT" if pending else "NONE_OBSERVED"
        except ReadFailure:
            pass
        facts["openOrdersScope"] = "KIS_NASD_QUERY" if overseas else "KIS_DOMESTIC_ACCOUNT"
        facts["exchangeBinding"] = "UNKNOWN" if overseas else "DOMESTIC"
        # Balance total is not orderable cash. KIS order-chance remains explicitly unknown.
        matches = [row for row in rows if str(row.get("ovrs_pdno" if overseas else "pdno") or "") == symbol]
        if len(matches) == 1 and not overseas:
            facts["_base"] = decimal(matches[0].get("ord_psbl_qty" if not overseas else "ord_psbl_qty"))
        return facts
