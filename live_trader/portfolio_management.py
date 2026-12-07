"""Read the shared portfolio-management projection from Live's observed data."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from math import isfinite
import os
from threading import Lock

from trading_runtime.artifact_governance import stable_sha256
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
from .owned_deployment_capital import SCHEMA as OWNED_CAPITAL_SCHEMA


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


def _report_time(value):
    observed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(observed, datetime) or observed.utcoffset() is None:
        raise ValueError("Shared cash report timestamp is not timezone aware")
    return observed.astimezone(timezone.utc)


@dataclass(frozen=True)
class _SharedCashReport:
    profile_id: str
    scope_hash: str
    deployment_id: str
    recorded_at: datetime
    observed_at: datetime
    round_revision: int | None
    sections: dict

    @property
    def order(self):
        return (self.recorded_at, self.deployment_id, self.sections["latestDecision"]["decisionId"], self.observed_at)


def _shared_cash_report(scope, profile, sections, now, round_revision):
    if round_revision is not None and (type(round_revision) is not int or not 0 <= round_revision < 2**63):
        raise ValueError("Invalid shared cash journal revision")
    if (not isinstance(scope, dict) or scope.get("schemaVersion") != OWNED_CAPITAL_SCHEMA
            or scope.get("quoteCurrency") != "USDT" or not profile):
        raise ValueError("Shared cash report requires a reviewed Binance scope")
    for source, current in (("accountProfileId", "profileId"), ("accountFingerprint", "accountFingerprint"),
                            ("credentialConfigurationHash", "credentialConfigurationHash")):
        if scope.get(source) != profile[current]:
            raise ValueError("Shared cash report account has changed")
    body = {key: value for key, value in scope.items() if key != "scopeHash"}
    deployment_id, scope_hash = scope.get("deploymentId"), scope.get("scopeHash")
    if not isinstance(deployment_id, str) or not deployment_id or scope_hash != stable_sha256(body):
        raise ValueError("Shared cash report scope seal does not match")

    if not isinstance(sections, dict) or set(sections) != {"latestDecision", "allocation"}:
        raise ValueError("Unexpected shared cash report sections")
    decision, allocation = sections["latestDecision"], sections["allocation"]
    if not isinstance(decision, dict) or not isinstance(allocation, dict):
        raise ValueError("Invalid shared cash report sections")
    for key in ("decisionId", "planId"):
        if not isinstance(decision.get(key), str) or not decision[key] or decision[key] != allocation.get(key):
            raise ValueError("Shared cash report decision and allocation do not match")
    recorded, observed = _report_time(decision.get("recordedAt")), _report_time(allocation.get("asOf"))
    if not recorded <= observed <= now:
        raise ValueError("Shared cash report timestamps do not match")
    members = scope.get("members")
    if (not isinstance(members, list) or not members or any(not isinstance(row, dict)
            or not isinstance(row.get("symbol"), str) for row in members)):
        raise ValueError("Invalid shared cash members")
    symbols = {row["symbol"] for row in members}
    rows = allocation.get("rows")
    if (not isinstance(rows, list) or any(not isinstance(row, dict) or row.get("venue") != "BINANCE_SPOT"
            or row.get("positionSide") != "LONG" or not isinstance(row.get("symbol"), str)
            or row["symbol"] not in symbols for row in rows)):
        raise ValueError("Shared cash report allocation crosses its Binance scope")
    return _SharedCashReport(profile["profileId"], scope_hash, deployment_id, recorded, observed, round_revision, deepcopy(sections))


class PortfolioManagementReads:
    def __init__(self, coordinator=None, *, statement_collector=None):
        self.coordinator = coordinator
        self._lock = Lock()
        self._binding = None
        self._binance_view = {}
        self._kis_reconciliation = None
        self._kis_wallet = None
        self._shared_cash_decision = None
        self._shared_cash_invalidated_at = None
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

    @staticmethod
    def _current_binance_profile():
        settings = {key: os.getenv(key, "") for key in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_BASE_URL")}
        return next(iter(saved_account_profiles(settings)), None)

    def _publish_manager_report(self):
        account = _binance_spot_report_account(self._binding, self._binance_view)
        reconciliation, protection = self._kis_report_sections()
        decision = self._shared_cash_decision
        profile = self._current_binance_profile() if decision else None
        sections = {}
        if profile and profile["profileId"] == decision.profile_id:
            sections = {"latestDecision": decision.sections["latestDecision"],
                        "deploymentAllocation": decision.sections["allocation"]}
        return publish_portfolio_manager_report("live_trader", account=account, reconciliation=reconciliation,
                                                protection=protection, **sections)

    def publish_shared_cash_decision(self, scope, sections, *, round_revision=None) -> bool:
        """Publish one complete decision view for the latest current Binance deployment."""
        with self._lock:
            try:
                report = _shared_cash_report(scope, self._current_binance_profile(), sections,
                                             datetime.now(timezone.utc), round_revision)
            except (TypeError, ValueError, OverflowError):
                return False
            invalidated_at = self._shared_cash_invalidated_at
            if invalidated_at is not None and report.observed_at <= invalidated_at:
                return False
            previous = self._shared_cash_decision
            if previous and previous.profile_id == report.profile_id:
                if previous == report:
                    return True
                if previous.deployment_id == report.deployment_id and previous.scope_hash != report.scope_hash:
                    return False
                previous_decision, next_decision = (item.sections["latestDecision"] for item in (previous, report))
                if previous_decision["decisionId"] == next_decision["decisionId"]:
                    if ((previous.scope_hash, previous.recorded_at, previous_decision["planId"]) !=
                            (report.scope_hash, report.recorded_at, next_decision["planId"])):
                        return False
                    if previous.round_revision != report.round_revision:
                        if report.round_revision is None or (previous.round_revision is not None
                                and report.round_revision < previous.round_revision):
                            return False
                    elif report.observed_at <= previous.observed_at:
                        return False
                elif report.order <= previous.order:
                    return False
                if previous.sections == report.sections:
                    self._shared_cash_decision = report
                    return True
            self._shared_cash_decision = report
            written = False
            try:
                written = self._publish_manager_report()
                return written
            finally:
                if not written:
                    self._shared_cash_decision = previous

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
                self._shared_cash_decision = None
                self._shared_cash_invalidated_at = datetime.now(timezone.utc)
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
