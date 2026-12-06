"""Bind Binance Spot trading capital to a reviewed Live deployment."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
import re
from urllib.parse import parse_qsl

from trading_runtime.order_coordination import CoordinationError, OrderCoordinator, currency_units
from trading_runtime.portfolio_observation import binance_credential_hash, portfolio_account_view

from .account_profiles import saved_account_profiles
from .binance_order_authority import binance_functional_authority_open_fail_closed, binance_route_authority_serialization
from .deployment_budget_review import ReviewBlocked, current_binance_capital_proposal
from .native_spot_quantity import decimal_value
from .owned_deployment_capital import OwnedCapitalStore
from .portfolio_management import BINANCE_SPOT_ORIGIN, binance_account_observation
from .read_only_account import runtime_settings


def is_operational_binance_buy(owner_id, route, intent):
    from .live_adapters import normalize_side

    return (isinstance(owner_id, str) and owner_id.startswith("live-runtime:")
            and route in {"binance", "BINANCE_SPOT"} and normalize_side(intent.get("side")) == "BUY")


def _exact_capital_read_request(prepared, endpoint, expected_credential_hash):
    url, separator, query = prepared.url.partition("?")
    try:
        pairs = parse_qsl(query, strict_parsing=True, keep_blank_values=True)
    except ValueError:
        raise CoordinationError("CAPITAL_BINANCE_SPOT_READ_UNVERIFIED") from None
    params = dict(pairs)
    if (prepared.provider != "binance" or prepared.method != "GET" or prepared.endpoint != endpoint
            or not prepared.can_send or url != BINANCE_SPOT_ORIGIN + endpoint or not separator
            or len(pairs) != 2 or set(params) != {"timestamp", "signature"}
            or not re.fullmatch(r"[0-9]+", params["timestamp"])
            or not re.fullmatch(r"[0-9a-f]{64}", params["signature"])
            or binance_credential_hash(prepared.headers.get("X-MBX-APIKEY", "")) != expected_credential_hash):
        raise CoordinationError("CAPITAL_BINANCE_SPOT_READ_UNVERIFIED")


def read_binance_spot_capital_account(*, expected_credential_hash=None):
    """Return a private identity observation from the exact authenticated read."""
    from . import brokers

    request = None
    request_started_at = None

    def build_account_request():
        nonlocal request, request_started_at
        request_started_at = datetime.now(timezone.utc)
        request = brokers.build_binance_account_request()
        if expected_credential_hash is not None:
            from .live_adapters import BINANCE_ACCOUNT_ENDPOINT

            _exact_capital_read_request(request, BINANCE_ACCOUNT_ENDPOINT, expected_credential_hash)
        return request

    account = brokers.ensure_response_ok("binance", brokers.send_binance_signed_request(build_account_request))
    binding = binance_account_observation(account, request, observed_at=request_started_at)
    if binding is None or binding.proof is None:
        raise CoordinationError("CAPITAL_BINANCE_SPOT_UID_UNAVAILABLE")
    return account, binding


def _read_binance_spot_open_orders(expected_credential_hash):
    from trading_runtime.capital_review import binance_spot_open_orders_proof
    from . import brokers
    from .live_adapters import BINANCE_SPOT_OPEN_ORDERS_ENDPOINT, build_binance_spot_open_orders_request

    request = None
    request_started_at = None

    def build_verified_request():
        nonlocal request, request_started_at
        request_started_at = datetime.now(timezone.utc)
        request = build_binance_spot_open_orders_request()
        _exact_capital_read_request(request, BINANCE_SPOT_OPEN_ORDERS_ENDPOINT, expected_credential_hash)
        return request

    try:
        rows = brokers.ensure_response_ok("binance", brokers.send_binance_signed_request(build_verified_request))
    except (brokers.BrokerNotReadyError, OSError):
        return None
    return binance_spot_open_orders_proof(
        rows, credential_id=request.headers["X-MBX-APIKEY"], observed_at=request_started_at, live=True,
    )


_CAPITAL_REVIEW_FIELDS = {
    "list": set(), "preview": {"event", "targets"}, "apply": {"reviewId"},
    "proposal-preview": {"proposal", "companionGrantId"}, "proposal-apply": {"proposal", "reviewId"},
}
_CAPITAL_EVENTS = {"INCREASE", "RECALL", "CLOSE", "TRANSFER"}
# One in-process review, protected by the Binance route lock. Retain a
# successfully applied ID for the shared ledger's idempotent receipt lookup.
_PENDING_CAPITAL_REVIEW = None


def live_capital_adjustment_request(action, payload, *, expected_account_binding=None):
    """Serve the native account panel using fresh, private signed reads."""
    from trading_runtime.capital_review import BinanceSpotCapitalReview
    from . import state

    global _PENDING_CAPITAL_REVIEW
    try:
        if not isinstance(payload, dict) or action not in _CAPITAL_REVIEW_FIELDS or set(payload) != _CAPITAL_REVIEW_FIELDS[action]:
            raise CoordinationError("CAPITAL_EXACT_REQUEST_REQUIRED")
        if action == "preview" and (
            not isinstance(payload["event"], str) or payload["event"] not in _CAPITAL_EVENTS
            or not isinstance(payload["targets"], list) or len(payload["targets"]) != (2 if payload["event"] == "TRANSFER" else 1)
            or any(not isinstance(row, dict) or set(row) != {"grantId", "activeQuote"}
                   or not all(isinstance(value, str) for value in row.values()) for row in payload["targets"])
        ):
            raise CoordinationError("CAPITAL_EXACT_REQUEST_REQUIRED")
        applying = action in {"apply", "proposal-apply"}
        if applying and (not isinstance(payload["reviewId"], str) or not re.fullmatch(r"[0-9a-f]{32}", payload["reviewId"])):
            raise CoordinationError("CAPITAL_EXACT_REQUEST_REQUIRED")
        if action == "proposal-preview" and (not isinstance(payload["companionGrantId"], str)
                                              or not re.fullmatch(r"[0-9a-f]{64}", payload["companionGrantId"])):
            raise CoordinationError("CAPITAL_EXACT_REQUEST_REQUIRED")

        with binance_route_authority_serialization():
            settings = runtime_settings()
            config_revision = state.STATE.get("config_revision")
            if not settings["BINANCE_API_KEY"] or not settings["BINANCE_API_SECRET"]:
                raise CoordinationError("CAPITAL_BINANCE_SPOT_CREDENTIALS_REQUIRED")
            if settings["BINANCE_BASE_URL"].rstrip("/") not in {"", BINANCE_SPOT_ORIGIN}:
                raise CoordinationError("CAPITAL_BINANCE_SPOT_READ_UNVERIFIED")
            if expected_account_binding is not None:
                accounts = [row for row in saved_account_profiles(settings) if row["brokerId"] == "binance"]
                if len(accounts) != 1 or accounts[0]["accountBindingId"] != expected_account_binding:
                    raise CoordinationError("CAPITAL_PROPOSAL_SCOPE_INVALID")
            credential_hash = binance_credential_hash(settings["BINANCE_API_KEY"])
            expected_review = (payload.get("reviewId"), config_revision, credential_hash)
            receipt_only = action == "proposal-apply" and _PENDING_CAPITAL_REVIEW != expected_review
            if action == "apply" and _PENDING_CAPITAL_REVIEW != expected_review:
                raise CoordinationError("CAPITAL_REVIEW_LOCAL_CONFIG_CHANGED")

        _, observation = read_binance_spot_capital_account(expected_credential_hash=credential_hash)
        open_orders = (_read_binance_spot_open_orders(credential_hash)
                       if (applying and not receipt_only) or action == "proposal-preview"
                       or (action == "preview" and payload["event"] != "INCREASE") else None)

        with binance_route_authority_serialization():
            if (observation.credential_hash != credential_hash or settings != runtime_settings()
                    or config_revision != state.STATE.get("config_revision")):
                raise CoordinationError("CAPITAL_BINDING_CREDENTIAL_CHANGED")
            receipt_only |= action == "proposal-apply" and _PENDING_CAPITAL_REVIEW != expected_review
            if action == "apply" and _PENDING_CAPITAL_REVIEW != expected_review:
                raise CoordinationError("CAPITAL_REVIEW_LOCAL_CONFIG_CHANGED")
            if action != "list" and binance_functional_authority_open_fail_closed():
                raise CoordinationError("CAPITAL_BINANCE_FUNCTIONAL_AUTHORITY_OPEN")
            service = BinanceSpotCapitalReview(OrderCoordinator(), app_id="live_trader")
            if action == "list":
                result = service.list_grants(observation)
            elif action == "preview":
                result = service.preview(observation, event=payload["event"], targets=payload["targets"], open_orders=open_orders)
                _PENDING_CAPITAL_REVIEW = (result["reviewId"], config_revision, credential_hash)
            elif action.startswith("proposal-"):
                accounts = [row for row in saved_account_profiles(settings) if row["brokerId"] == "binance"]
                if len(accounts) != 1:
                    raise CoordinationError("CAPITAL_PROPOSAL_SCOPE_INVALID")
                with current_binance_capital_proposal(payload["proposal"], account_binding_id=accounts[0]["accountBindingId"]) as proposal:
                    if action == "proposal-preview":
                        result = service.preview_deployment_transfer(observation, proposal=proposal,
                            companion_grant_id=payload["companionGrantId"], open_orders=open_orders)
                        _PENDING_CAPITAL_REVIEW = (result["reviewId"], config_revision, credential_hash)
                    elif receipt_only:
                        result = service.applied_deployment_receipt(observation, review_id=payload["reviewId"], proposal=proposal)
                    else:
                        result = service.apply(observation, review_id=payload["reviewId"], open_orders=open_orders,
                                               deployment_proposal_hash=proposal.proposal_hash)
            else:
                result = service.apply(observation, review_id=payload["reviewId"], open_orders=open_orders)
        return {"ok": True, **result, "orderAuthorityGranted": False}
    except CoordinationError as exc:
        return {"ok": False, "reasonCode": exc.code, "orderAuthorityGranted": False}
    except ReviewBlocked as exc:
        return {"ok": False, "reasonCode": str(exc), "orderAuthorityGranted": False}
    except (OSError, RuntimeError, ValueError):
        return {"ok": False, "reasonCode": "CAPITAL_BINANCE_SPOT_REVIEW_UNAVAILABLE", "orderAuthorityGranted": False}


def _reviewed_scope(deployment, scope, settings):
    accounts = [entry for entry in saved_account_profiles(settings) if entry["brokerId"] == "binance"]
    permissions = deployment.get("permissions") or {}
    policy = permissions.get("liveCapitalPolicy") or {}
    reviewed = permissions.get("liveReviewBindingHash")
    if (len(accounts) != 1 or deployment.get("route") != "binance" or deployment.get("environment") != "LIVE"
            or scope.get("brokerId") != "binance" or scope.get("capitalCurrency") not in {"", "USDT"}
            or deployment.get("deploymentId") != scope.get("deploymentId")
            or policy.get("basis") != "ACCOUNT_AVAILABLE_CASH" or not reviewed):
        raise ValueError("LIVE_CAPITAL_EXACT_REVIEW_REQUIRED")
    account = accounts[0]
    if (deployment.get("accountId") != scope.get("accountBindingId")
            or account["accountBindingId"] != scope.get("accountBindingId")
            or account["credentialConfigurationHash"] != scope.get("credentialConfigurationHash")
            or account["accountFingerprint"] != scope.get("accountFingerprint")
            or permissions.get("liveAccountProfileId") != account["profileId"]
            or permissions.get("liveAccountFingerprint") != account["accountFingerprint"]
            or permissions.get("liveAccountCredentialConfigurationHash") != account["credentialConfigurationHash"]):
        raise ValueError("LIVE_CAPITAL_EXACT_REVIEW_REQUIRED")
    percent = decimal_value(policy.get("percent"), "reviewed capital percent", positive=True)
    if percent > 100:
        raise ValueError("LIVE_CAPITAL_REVIEWED_PERCENT_OUT_OF_RANGE")
    return {
        "deploymentId": deployment["deploymentId"], "accountFingerprint": account["accountFingerprint"],
        "credentialConfigurationHash": account["credentialConfigurationHash"], "accountProfileId": account["profileId"],
        "reviewBindingHash": reviewed, "quoteCurrency": "USDT",
    }, percent


def approve_live_binance_capital(root, *, deployment, scope, session_id, coordinator=None, review_current=None):
    """Reserve shared capital before publishing or arming a real runtime session."""
    from trading_runtime.portfolio_observation import approve_binance_spot_capital

    coordinator = coordinator if coordinator is not None else OrderCoordinator()
    halt_revision = coordinator.get_order_halt()["revision"]
    coordinator.assert_new_orders_enabled(expected_halt_revision=halt_revision)
    settings = runtime_settings()
    reviewed, percent = _reviewed_scope(deployment, scope, settings)
    store = OwnedCapitalStore(Path(root) / "logs" / "native_owned_capital.sqlite3")
    prior_principal = store.reviewed_initial_principal(reviewed)
    _, observation = read_binance_spot_capital_account()
    if (observation.credential_hash != binance_credential_hash(settings["BINANCE_API_KEY"])
            or settings != runtime_settings()):
        raise CoordinationError("CAPITAL_BINDING_CREDENTIAL_CHANGED")
    if review_current is not None and not review_current():
        raise ValueError("LIVE_CAPITAL_EXACT_REVIEW_REQUIRED")
    available = observation.available_quote_units
    if type(available) is not int or available < 0:
        raise CoordinationError("CAPITAL_BINANCE_SPOT_USDT_CASH_UNKNOWN")
    with localcontext() as precision:
        precision.prec = 50
        approved = prior_principal if prior_principal is not None else Decimal(available).scaleb(-8) * percent / 100
    receipt = approve_binance_spot_capital(
        observation, coordinator, owner_id="live-runtime:" + session_id,
        mandate_id="live-deployment:" + deployment["deploymentId"], approved_quote=approved,
        expected_halt_revision=halt_revision,
    )
    if (prior_principal is not None
            and currency_units(prior_principal, unit_scale=receipt["unitScale"], reserve=False)
            != receipt["executionPrincipalUnits"]):
        raise ValueError("LIVE_CAPITAL_EXISTING_PRINCIPAL_MISMATCH")
    return receipt


def record_binance_dispatch_binding(coordinator, observation):
    """Stay tied to the key and account behind the current order funds."""
    from .live_adapters import env_value

    if observation.credential_hash != binance_credential_hash(env_value("BINANCE_API_KEY")):
        raise CoordinationError("CAPITAL_BINDING_CREDENTIAL_CHANGED")
    view = portfolio_account_view(observation, coordinator=coordinator)
    if view.get("status") != "VERIFIED":
        raise CoordinationError(view.get("reason") or "CAPITAL_BINDING_UNKNOWN")
    return observation.credential_hash
