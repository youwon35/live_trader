"""Bind Binance Spot trading capital to a reviewed Live deployment."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path
from urllib.parse import parse_qsl

from trading_runtime.order_coordination import CoordinationError, OrderCoordinator, currency_units
from trading_runtime.portfolio_observation import binance_credential_hash, portfolio_account_view

from .account_profiles import saved_account_profiles
from .native_spot_quantity import decimal_value
from .owned_deployment_capital import OwnedCapitalStore
from .portfolio_management import BINANCE_SPOT_ORIGIN, binance_account_observation
from .read_only_account import runtime_settings


def is_operational_binance_buy(owner_id, route, intent):
    from .live_adapters import normalize_side

    return (isinstance(owner_id, str) and owner_id.startswith("live-runtime:")
            and route in {"binance", "BINANCE_SPOT"} and normalize_side(intent.get("side")) == "BUY")


def read_binance_spot_capital_account():
    """Return a private identity observation from the exact authenticated read."""
    from . import brokers

    request = None

    def build_account_request():
        nonlocal request
        request = brokers.build_binance_account_request()
        return request

    account = brokers.ensure_response_ok("binance", brokers.send_binance_signed_request(build_account_request))
    binding = binance_account_observation(account, request, observed_at=datetime.now(timezone.utc))
    if binding is None or binding.proof is None:
        raise CoordinationError("CAPITAL_BINANCE_SPOT_UID_UNAVAILABLE")
    return account, binding


def spot_order_capital_wire(prepared):
    url, _, query = prepared.url.partition("?")
    if (prepared.provider != "binance" or prepared.method != "POST" or prepared.endpoint != "/api/v3/order"
            or not prepared.can_send or url != BINANCE_SPOT_ORIGIN + "/api/v3/order"):
        raise CoordinationError("CAPITAL_BINANCE_SPOT_PREPARED_ORDER_UNVERIFIED")
    try:
        pairs = parse_qsl(query, strict_parsing=True, keep_blank_values=True)
    except ValueError as exc:
        raise CoordinationError("CAPITAL_BINANCE_SPOT_PREPARED_ORDER_UNVERIFIED") from exc
    wire_order = dict(pairs)
    if len(wire_order) != len(pairs) or not wire_order.pop("signature", None) or not wire_order.pop("timestamp", None):
        raise CoordinationError("CAPITAL_BINANCE_SPOT_PREPARED_ORDER_UNVERIFIED")
    return binance_credential_hash(prepared.headers.get("X-MBX-APIKEY", "")), wire_order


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
