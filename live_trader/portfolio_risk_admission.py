"""Collect shared-risk evidence for the exact Binance order about to be reserved."""

import hmac
import re
from urllib.parse import parse_qsl

from trading_runtime.portfolio_observation import binance_credential_hash
from trading_runtime.portfolio_risk import PortfolioRiskError, binance_order_risk

from .live_adapters import (
    BINANCE_FUTURES_ORDER_ENDPOINT, BINANCE_ORDER_ENDPOINT, binance_timestamp_ms,
    sign_binance_query,
)
from .read_only_account import ORIGINS, ReadOnlyBrokerReader, runtime_settings


_BINANCE_SETTINGS = ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_BASE_URL", "BINANCE_FUTURES_BASE_URL")
_PUBLIC_MARKS = {("binance", "/api/v3/ticker/price"), ("binance-futures", "/fapi/v1/premiumIndex")}


def _wire_order(prepared, *, market, key, secret):
    provider = "binance" if market == "SPOT" else "binance-futures"
    endpoint = BINANCE_ORDER_ENDPOINT if market == "SPOT" else BINANCE_FUTURES_ORDER_ENDPOINT
    path, separator, query = prepared.url.partition("?")
    signed_query, signature_separator, signature = query.rpartition("&signature=")
    try:
        pairs = parse_qsl(signed_query, strict_parsing=True, keep_blank_values=True)
    except ValueError:
        raise PortfolioRiskError("PORTFOLIO_RISK_WIRE_UNVERIFIED") from None
    wire = dict(pairs)
    if (prepared.provider != provider or prepared.method != "POST" or not prepared.can_send
            or prepared.body is not None or prepared.endpoint != endpoint or path != ORIGINS[provider] + endpoint
            or not separator or not signature_separator or len(wire) != len(pairs) or "signature" in wire
            or not re.fullmatch(r"[0-9]+", wire.pop("timestamp", "")) or not re.fullmatch(r"[0-9a-f]{64}", signature)
            or not hmac.compare_digest(hmac.digest(secret.encode(), signed_query.encode(), "sha256").hex(), signature)
            or not hmac.compare_digest(prepared.headers.get("X-MBX-APIKEY", "").encode(), key.encode())
            or wire.get("type") not in {"LIMIT", "MARKET"}):
        raise PortfolioRiskError("PORTFOLIO_RISK_WIRE_UNVERIFIED")
    return wire


class BinanceRiskAdmission:
    def __init__(self, build_request, *, market, intent, clock, futures_symbol_config=None):
        self._build_request = build_request
        self._market = market
        self._clock = clock
        self._settings = runtime_settings()
        self._reader = ReadOnlyBrokerReader(self._settings)
        for provider in ("binance", "binance-futures"):
            self._reader._credentials(provider)
        self._key = self._settings["BINANCE_API_KEY"]
        self._secret = self._settings["BINANCE_API_SECRET"]
        self.credential_hash = binance_credential_hash(self._key)
        self.wire = _wire_order(build_request(), market=market, key=self._key, secret=self._secret)
        self._admitted = None
        self._futures_symbol_config = futures_symbol_config
        if (self.wire.get("symbol") != intent.get("symbol") or self.wire.get("side") != intent.get("side")
                or self.wire.get("newClientOrderId") != intent.get("identifier")
                or (market == "USDM_FUTURES" and self.wire.get("positionSide") != intent.get("position_side"))):
            raise PortfolioRiskError("PORTFOLIO_RISK_WIRE_CHANGED")
        if (market == "SPOT" and self.wire["type"] == "MARKET"
                and ("quoteOrderQty" not in self.wire or "quantity" in self.wire)):
            raise PortfolioRiskError("PORTFOLIO_RISK_BOUNDED_ORDER_REQUIRED")
        if market == "USDM_FUTURES" and self.wire["type"] != "LIMIT":
            raise PortfolioRiskError("PORTFOLIO_RISK_BOUNDED_ORDER_REQUIRED")

    def _assert_credential_current(self):
        current = runtime_settings()
        if any(current[key] != self._settings[key] for key in _BINANCE_SETTINGS):
            raise PortfolioRiskError("PORTFOLIO_RISK_CREDENTIAL_CHANGED")

    def _read(self, provider, path, params):
        if (provider, path) in _PUBLIC_MARKS:
            value, _ = self._reader._get(provider, path, query=params)
            return value
        query = sign_binance_query({**dict(params or {}), "timestamp": binance_timestamp_ms(), "recvWindow": 5000}, self._secret)
        value, _ = self._reader._get(provider, path, query=query, headers={"X-MBX-APIKEY": self._key})
        if provider == "binance-futures" and path == "/fapi/v1/symbolConfig" and self._futures_symbol_config is not None:
            from .brokers import normalize_binance_futures_symbol_config

            config = normalize_binance_futures_symbol_config(value, self.wire["symbol"])
            if config != self._futures_symbol_config:
                raise PortfolioRiskError("PORTFOLIO_RISK_FUTURES_CONFIG_CHANGED")
        return value

    def collect(self):
        self._assert_credential_current()
        try:
            risk = binance_order_risk(
                credential_id=self._key, market=self._market, symbol=self.wire["symbol"],
                quantity=self.wire.get("quantity"), price=self.wire.get("price"),
                quote_order_qty=self.wire.get("quoteOrderQty"),
                read_spot=lambda path, params: self._read("binance", path, params),
                read_futures=lambda path, params: self._read("binance-futures", path, params),
                clock=self._clock,
            )
        except PortfolioRiskError:
            raise
        except (RuntimeError, OSError, ValueError, TypeError, KeyError, ArithmeticError):
            raise PortfolioRiskError("PORTFOLIO_RISK_EVIDENCE_UNVERIFIED") from None
        self._assert_credential_current()
        return risk

    def checked_request(self):
        self._assert_credential_current()
        try:
            request = self._build_request()
            wire = _wire_order(request, market=self._market, key=self._key, secret=self._secret)
        except PortfolioRiskError:
            raise
        except (RuntimeError, OSError, ValueError, TypeError, AttributeError):
            raise PortfolioRiskError("PORTFOLIO_RISK_WIRE_UNVERIFIED") from None
        if wire != self.wire:
            raise PortfolioRiskError("PORTFOLIO_RISK_WIRE_CHANGED")
        return request

    def check(self):
        self._admitted = self.checked_request()

    def sender(self):
        request, self._admitted = self._admitted, None
        return request if request is not None else self.checked_request()
