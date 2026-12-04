"""Read the shared portfolio-management projection from Live's observed data."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from math import isfinite
import os
from threading import Lock

from trading_runtime.order_coordination import CoordinationError
from trading_runtime.portfolio_account_ledger import binance_spot_wallet
from trading_runtime.portfolio_statement_collection import StatementCollector
from trading_runtime.portfolio_manager_feed import publish_portfolio_manager_report
from trading_runtime.portfolio_observation import (
    binance_credential_hash,
    binance_spot_binding,
    portfolio_account_view,
    portfolio_instrument_view,
)
from .account_profiles import account_observation_scopes, saved_account_profiles


BINANCE_SPOT_ORIGIN = "https://api.binance.com"
BINANCE_SPOT_ACCOUNT_PATH = "/api/v3/account"
BINANCE_SPOT_BINDING_SLOT = "live-trader:binance-spot"
PRIVATE_BINDING_KEY = "_portfolio_management_binding"
PRIVATE_KIS_WALLET_KEY = "_portfolio_statement_kis_wallet"
KIS_REPORT_SCOPE = "KIS_OWNED_ORDERS"
STATEMENT_BROKERS = ("binance", "upbit", "kis", "toss")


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


def _binance_spot_report_account(binding, view):
    account = {"status": "UNAVAILABLE"}
    if (view.get("status") == "VERIFIED" and binding.available_quote_units is not None
            and _current_binding(binding, os.getenv("BINANCE_API_KEY", "").strip(),
                                 os.getenv("BINANCE_BASE_URL", "").strip())):
        account = {
            "status": "OBSERVED",
            "asOf": datetime.fromtimestamp(binding.observed_at, timezone.utc),
            "currency": "USDT",
            "denominator": "AVAILABLE_CASH",
            "availableCash": format(Decimal(binding.available_quote_units).scaleb(-8), "f"),
        }
    return account


def _current_binding(binding, credential_id, origin):
    if binding is None or not credential_id or origin.rstrip("/") not in {"", BINANCE_SPOT_ORIGIN}:
        return False
    try:
        return binding.credential_hash == binance_credential_hash(credential_id)
    except CoordinationError:
        return False


def _unverified_wallet(broker, wallet, currency, reason):
    return {"broker": broker, "wallet": wallet, "currency": currency, "reason": reason}


class PortfolioManagementReads:
    def __init__(self, coordinator=None, *, statement_collector=None):
        self.coordinator = coordinator
        self._lock = Lock()
        self._binding = None
        self._binance_view = {}
        self._kis_reconciliation = None
        self._kis_wallet = None
        self._statements = statement_collector or StatementCollector("live_trader")
        self._statement_revision = 0
        self._statement_brokers = set()
        self._poll_sequence = dict.fromkeys(STATEMENT_BROKERS, 0)

    @staticmethod
    def _current_kis_profile_id():
        if os.getenv("KIS_ENV", "").strip().lower() not in {"", "live", "real"}:
            return None
        try:
            return next((profile["profileId"] for profile in saved_account_profiles()
                         if profile["brokerId"] == "kis"), None)
        except ValueError:
            return None

    def _kis_report_sections(self):
        last = self._kis_reconciliation
        if last is None or last[0] != self._current_kis_profile_id():
            return {"status": "UNAVAILABLE"}, {"status": "UNAVAILABLE"}
        # KIS order history is not evidence of an exchange-resident stop.
        return last[1], {"status": "UNAVAILABLE", "scope": KIS_REPORT_SCOPE}

    def _publish_manager_report(self):
        account = _binance_spot_report_account(self._binding, self._binance_view)
        reconciliation, protection = self._kis_report_sections()
        publish_portfolio_manager_report("live_trader", account=account, reconciliation=reconciliation,
                                         protection=protection)

    def _publish_account_ledger(self):
        from .read_only_account import runtime_settings
        from .statement_reads import live_statement_source

        settings = runtime_settings()
        configured = {profile["brokerId"] for profile in saved_account_profiles(settings)}
        wallets = []
        if "binance" in configured:
            binding = self._binding
            if _current_binding(binding, settings["BINANCE_API_KEY"], settings["BINANCE_BASE_URL"]):
                wallets.append(binance_spot_wallet(binding))
            else:
                wallets.append(_unverified_wallet("BINANCE", "SPOT", "USDT", "NOT_OBSERVED"))
            futures_origin = settings["BINANCE_FUTURES_BASE_URL"].rstrip("/")
            if futures_origin in {"", "https://fapi.binance.com"}:
                wallets.append(_unverified_wallet("BINANCE", "USDM_FUTURES", "USDT", "IDENTITY_UNVERIFIED"))
        for broker, wallet, currencies in (("kis", "CASH", ("KRW", "USD")),
                                          ("toss", "CASH", ("KRW", "USD")), ("upbit", "SPOT", ("KRW",))):
            if broker in configured:
                for currency in currencies:
                    if broker == "kis" and currency == "USD" and self._kis_wallet:
                        wallets.append(self._kis_wallet)
                    else:
                        wallets.append(_unverified_wallet(broker.upper(), wallet, currency, "IDENTITY_UNVERIFIED"))
        revision = self._statement_revision
        credential_scopes = account_observation_scopes(settings)

        def active():
            return self._statement_revision == revision and account_observation_scopes(runtime_settings()) == credential_scopes

        sources = []
        for broker in STATEMENT_BROKERS:
            if broker in configured and broker in self._statement_brokers:
                source = live_statement_source(broker, settings, active=active)
                if source is not None:
                    sources.append(source)
        self._statements.submit(wallets, sources, revision=(revision, tuple(credential_scopes.items())))

    def invalidate_accounts(self, brokers):
        with self._lock:
            self._statement_revision += 1
            self._statement_brokers.difference_update(brokers)
            if "binance" in brokers:
                self._binding = None
                self._binance_view = {}
            if "kis" in brokers:
                self._kis_reconciliation = None
                self._kis_wallet = None
            self._publish_manager_report()
            self._publish_account_ledger()

    def publish_kis_reconciliation(self, scope, observed_at, summary):
        profile_id = scope.get("accountProfileId")
        with self._lock:
            previous = self._kis_reconciliation
            current = self._current_kis_profile_id()
            if not profile_id or profile_id != current:
                if previous and previous[0] != current:
                    self._kis_reconciliation = None
                    self._publish_manager_report()
                return
            if previous and previous[0] == profile_id and previous[1]["asOf"] > observed_at:
                return
            self._kis_reconciliation = (
                profile_id, {**summary, "scope": KIS_REPORT_SCOPE, "asOf": observed_at},
            )
            self._publish_manager_report()

    def poll(self, router, broker_id, *, publish_manager_report=False, collect_statements=False):
        if broker_id not in STATEMENT_BROKERS:
            return router.poll_execution_events(broker_id)
        with self._lock:
            self._poll_sequence[broker_id] += 1
            sequence = self._poll_sequence[broker_id]
            revision = self._statement_revision
            credential_scope = account_observation_scopes()[broker_id]
        binding = None
        kis_wallet = None
        observed = False
        try:
            result = router.poll_execution_events(broker_id)
            if isinstance(result, dict):
                result = dict(result)
                binding = result.pop(PRIVATE_BINDING_KEY, None)
                kis_wallet = result.pop(PRIVATE_KIS_WALLET_KEY, None)
                observed = isinstance(result.get("accounts"), list)
            return result
        finally:
            with self._lock:
                current = (sequence == self._poll_sequence[broker_id] and revision == self._statement_revision
                           and credential_scope == account_observation_scopes()[broker_id])
                if current and broker_id == "binance":
                    previous = self._binding
                    view = (portfolio_account_view(binding, coordinator=self.coordinator)
                            if binding is not None else {})
                    self._binding = binding
                    self._binance_view = view
                    if publish_manager_report and (binding is not None or previous is not None):
                        self._publish_manager_report()
                elif current and broker_id == "kis":
                    self._kis_wallet = kis_wallet
                if current and observed and (publish_manager_report or collect_statements):
                    self._statement_brokers.add(broker_id)
                if current and (broker_id in {"binance", "kis"} or
                                observed and (publish_manager_report or collect_statements)):
                    self._publish_account_ledger()

    def snapshot(self, *, accounts, positions, credential_id="", origin="", as_of=None):
        now = as_of or datetime.now(timezone.utc)
        with self._lock:
            binding = self._binding
        if not _current_binding(binding, credential_id, origin):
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
