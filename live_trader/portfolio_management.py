"""Read the shared portfolio-management projection from Live's observed data."""
from __future__ import annotations

from datetime import datetime, timezone
from math import isfinite
from threading import Lock

from trading_runtime.order_coordination import CoordinationError
from trading_runtime.portfolio_observation import (
    binance_credential_hash,
    binance_spot_binding,
    portfolio_account_view,
    portfolio_instrument_view,
)


BINANCE_SPOT_ORIGIN = "https://api.binance.com"
BINANCE_SPOT_ACCOUNT_PATH = "/api/v3/account"
BINANCE_SPOT_BINDING_SLOT = "live-trader:binance-spot"
PRIVATE_BINDING_KEY = "_portfolio_management_binding"


def binance_account_observation(payload, request, *, observed_at):
    """Use the exact signed request, including after a timestamp retry."""
    if (request is None or request.provider != "binance" or request.method != "GET"
            or request.endpoint != BINANCE_SPOT_ACCOUNT_PATH or not request.can_send
            or request.url.partition("?")[0] != BINANCE_SPOT_ORIGIN + BINANCE_SPOT_ACCOUNT_PATH):
        return None
    return binance_spot_binding(
        payload, credential_id=request.headers.get("X-MBX-APIKEY", ""),
        binding_slot=BINANCE_SPOT_BINDING_SLOT, observed_at=observed_at, live=True,
    )


def _instrument_route(row):
    broker = row.get("broker_id")
    symbol = row.get("symbol")
    quantity = row.get("broker_qty", 0)
    if (not isinstance(symbol, str) or not symbol or type(quantity) not in {int, float}
            or not isfinite(quantity) or not quantity):
        return None
    if broker == "binance" and quantity > 0:
        valuation = row.get("display_valuation")
        if isinstance(valuation, dict) and valuation.get("status") == "OBSERVED":
            observed_symbol = valuation.get("symbol")
            if observed_symbol == symbol + "USDT":
                return "BINANCE_SPOT", "binance", observed_symbol, "LONG"
        return "BINANCE_SPOT", "binance", symbol, "LONG"
    if broker == "binance-futures":
        side = row.get("position_side")
        if side in {"LONG", "SHORT", "BOTH"}:
            direction = "LONG" if quantity > 0 else "SHORT"
            if side == "BOTH" or side == direction:
                return "BINANCE_FUTURES", "binance", symbol, direction
        return "BINANCE_FUTURES", "binance", symbol, "UNKNOWN"
    if broker == "kis" and row.get("currency") == "USD" and quantity > 0:
        provider = "kis-ams" if row.get("exchange") in {"AMS", "AMEX"} else "kis"
        return "KIS_OVERSEAS", provider, symbol, "LONG"
    if broker == "toss" and row.get("market_country") == "US" and row.get("currency") == "USD" and quantity > 0:
        return "TOSS_OVERSEAS", "toss-us", symbol, "LONG"
    return None


class PortfolioManagementReads:
    def __init__(self, coordinator=None):
        self.coordinator = coordinator
        self._lock = Lock()
        self._sequence = 0
        self._binding = None

    def poll(self, router, broker_id):
        if broker_id != "binance":
            return router.poll_execution_events(broker_id)
        with self._lock:
            self._sequence += 1
            sequence = self._sequence
        binding = None
        try:
            result = router.poll_execution_events(broker_id)
            if isinstance(result, dict) and PRIVATE_BINDING_KEY in result:
                result = dict(result)
                binding = result.pop(PRIVATE_BINDING_KEY)
            return result
        finally:
            with self._lock:
                if sequence == self._sequence:
                    if binding is not None:
                        portfolio_account_view(binding, coordinator=self.coordinator)
                    self._binding = binding

    def snapshot(self, *, accounts, positions, credential_id="", origin="", as_of=None):
        now = as_of or datetime.now(timezone.utc)
        with self._lock:
            binding = self._binding
        try:
            current_credential = binance_credential_hash(credential_id) if credential_id else None
        except CoordinationError:
            current_credential = None
        if binding is not None and (binding.credential_hash != current_credential
                or origin.rstrip("/") not in {"", BINANCE_SPOT_ORIGIN}):
            binding = None

        brokers = {row["broker_id"] for row in accounts if isinstance(row, dict)
            and isinstance(row.get("broker_id"), str) and row["broker_id"]}
        if binding is not None or origin or credential_id:
            brokers.add("binance")
        account_views = []
        for broker in sorted(brokers):
            if broker == "binance":
                account_views.append({**portfolio_account_view(binding, coordinator=self.coordinator, persist=False),
                    "broker": "binance"})
            else:
                account_views.append({"broker": broker, "status": "UNKNOWN", "reason": "PHYSICAL_ACCOUNT_NOT_VERIFIED",
                    "physicalAccountId": None, "wallets": [], "orderAuthorityGranted": False})

        instruments = {}
        for row in positions:
            route = _instrument_route(row) if isinstance(row, dict) else None
            if route is None or route in instruments:
                continue
            venue, provider, symbol, direction = route
            instruments[route] = {"broker": row["broker_id"], "symbol": symbol,
                "instrumentExposure": portfolio_instrument_view(venue=venue, provider=provider, symbol=symbol,
                    as_of=now, position_direction=direction)}
        return {"schemaVersion": "portfolio-management-view-v1", "accounts": account_views,
            "instruments": [instruments[key] for key in sorted(instruments)], "orderAuthorityGranted": False}
