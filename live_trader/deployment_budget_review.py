"""Validate a central plan proposal against one saved Live deployment."""

from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import re

from trading_runtime import DeploymentStore
from trading_runtime.artifact_governance import stable_sha256

from .direct_strategy import SCHEMA as DIRECT_BINDING_SCHEMA
from .paper_candidate_inbox import _registry, configured_artifact_roots, verify_deployment_definition


SCHEMA = "live-deployment-budget-proposal-v1"
REVIEW_SCHEMA = "live-deployment-budget-review-v1"
PATH = "/api/portfolio-manager/deployment-budget-review"
BASIS = "ACCOUNT_AVAILABLE_CASH"
_ID = re.compile(r"[A-Za-z0-9가-힣][A-Za-z0-9가-힣_.:-]{0,127}")
_HASH = re.compile(r"[0-9a-f]{64}")
_PERCENT = re.compile(r"(?:0|[1-9][0-9]{0,2})(?:\.[0-9]{1,18})?")
_FIELDS = {"schemaVersion", "decisionId", "planId", "planVersion", "deploymentId", "deploymentRevision",
           "definitionHash", "capitalBasis", "observedPercent", "targetPercent", "expiresAt"}
_LIVE_LIFECYCLES = ("before-live-small", "live", "live-small", "live-full")


class ReviewBlocked(ValueError):
    pass


def _match(value, rule):
    return isinstance(value, str) and rule.fullmatch(value) is not None


def _revision(value):
    return type(value) is int and 0 < value <= 2**53 - 1


def _percent(value):
    if not _match(value, _PERCENT):
        raise ReviewBlocked("PROPOSAL_PERCENT_INVALID")
    result = Decimal(value)
    if result > 100:
        raise ReviewBlocked("PROPOSAL_PERCENT_INVALID")
    return result


def _matching_entries(deployment_id, roots):
    matches = []
    for root in roots:
        entry = _registry(root)["entries"].get(deployment_id)
        if entry is not None:
            matches.append((root, entry))
    return matches


def _published_scope(deployment_id, roots, *, with_entry=False):
    matches = _matching_entries(deployment_id, roots)
    if len(matches) != 1:
        raise ReviewBlocked("LIVE_DEPLOYMENT_NOT_UNIQUE")
    root, entry = matches[0]
    if entry.get("deploymentId") != deployment_id:
        raise ReviewBlocked("LIVE_DEPLOYMENT_ID_MISMATCH")
    verify_deployment_definition(root, entry)
    permissions = entry.get("permissions") or {}
    if not isinstance(permissions, dict):
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_UNVERIFIED")
    direct = permissions.get("directExecutionBinding")
    direct_verified = (
        isinstance(direct, dict) and direct.get("schemaVersion") == DIRECT_BINDING_SCHEMA
        and direct.get("bindingHash") == stable_sha256({key: value for key, value in direct.items() if key != "bindingHash"})
        and direct.get("accountBindingId") == entry.get("accountId") and direct.get("brokerId") == entry.get("route")
        and direct.get("strategyArtifact") == entry.get("strategyArtifact")
        and isinstance(direct.get("portfolioArtifact"), dict) and direct["portfolioArtifact"] == (entry.get("portfolioArtifact") or {})
    )
    lifecycle = entry.get("lifecycle")
    # Backtester direct registrations begin in backtested; that stage is not
    # enough to classify a legacy registry entry as a reviewable deployment.
    if (entry.get("environment") not in ("LIVE", "SMALL_LIVE", "FULL_LIVE")
            or (lifecycle not in _LIVE_LIFECYCLES and not (lifecycle == "backtested" and direct_verified))
            or not isinstance(entry.get("accountId"), str) or entry.get("accountId") in {"", "live-account-unresolved"}
            or (not _match(permissions.get("liveReviewBindingHash"), _HASH) and not direct_verified)):
        raise ReviewBlocked("LIVE_DEPLOYMENT_NOT_REVIEWABLE")
    policy = permissions.get("liveCapitalPolicy")
    if not isinstance(policy, dict) or policy.get("basis") != BASIS:
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_UNVERIFIED")
    if direct_verified and direct.get("capitalPolicy") != policy:
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_UNVERIFIED")
    raw_percent = policy.get("percent")
    try:
        text_percent = format(Decimal(str(raw_percent)), "f") if type(raw_percent) is float else str(raw_percent)
        percent = _percent(text_percent)
    except (ArithmeticError, ReviewBlocked) as exc:
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_UNVERIFIED") from exc
    if not percent:
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_UNVERIFIED")
    # Re-read after opening the definition. An interrupted publication remains
    # blocked by the existing read-only reader; this route never recovers it.
    if _matching_entries(deployment_id, roots) != matches:
        raise ReviewBlocked("LIVE_DEPLOYMENT_CHANGED_DURING_REVIEW")
    initial_percent = format(percent.normalize(), "f")
    scope = {"deploymentId": deployment_id, "deploymentRevision": entry["revision"],
             "definitionHash": entry["definitionHash"], "capitalBasis": BASIS,
             "initialAllocationPercent": initial_percent, "observedPercent": initial_percent,
             "grantTransferSupported": entry.get("route") == "binance"}
    return (scope, entry) if with_entry else scope


def _proposal_details(proposal, scope, now):
    if (not isinstance(proposal, dict) or set(proposal) != _FIELDS or proposal["schemaVersion"] != SCHEMA
            or not _revision(proposal["planVersion"]) or not _revision(proposal["deploymentRevision"])
            or any(not _match(proposal[key], _ID) for key in ("decisionId", "planId", "deploymentId"))
            or not _match(proposal["definitionHash"], _HASH)):
        raise ReviewBlocked("PROPOSAL_EXACT_FIELDS_REQUIRED")
    try:
        if not isinstance(proposal["expiresAt"], str) or len(proposal["expiresAt"]) > 40:
            raise ValueError()
        expires = datetime.fromisoformat(proposal["expiresAt"].replace("Z", "+00:00"))
        if expires.tzinfo is None:
            raise ValueError()
    except ValueError as exc:
        raise ReviewBlocked("PROPOSAL_EXPIRY_INVALID") from exc
    if expires <= now:
        raise ReviewBlocked("PROPOSAL_EXPIRED")
    if proposal["deploymentId"] != scope["deploymentId"]:
        raise ReviewBlocked("LIVE_DEPLOYMENT_ID_MISMATCH")
    if proposal["deploymentRevision"] != scope["deploymentRevision"] or proposal["definitionHash"] != scope["definitionHash"]:
        raise ReviewBlocked("LIVE_DEPLOYMENT_CHANGED")
    current, target = _percent(proposal["observedPercent"]), _percent(proposal["targetPercent"])
    if proposal["capitalBasis"] != scope["capitalBasis"]:
        raise ReviewBlocked("LIVE_CAPITAL_POLICY_CHANGED")
    return {"decisionId": proposal["decisionId"], "planId": proposal["planId"], "planVersion": proposal["planVersion"],
            "proposalHash": stable_sha256(proposal), "expiresAt": expires.astimezone(timezone.utc).isoformat(),
            "observedPercent": format(current.normalize(), "f"),
            "targetPercent": format(target.normalize(), "f"), "deltaPercentagePoints": format((target - current).normalize(), "f"),
            "direction": "INCREASE" if target > current else "RECALL" if target < current else "KEEP"}


def _read_current_binance_allocation(entry, observed_percent):
    from trading_runtime.capital_review import capital_allocation_matches_quote
    from trading_runtime.order_coordination import CoordinationError
    from .portfolio_capital import live_capital_adjustment_request

    result = live_capital_adjustment_request("list", {}, expected_account_binding=entry["accountId"])
    if not result["ok"]:
        raise ReviewBlocked(result["reasonCode"])
    mandate = f"live-deployment:{entry['deploymentId']}"
    matches = [grant for grant in result["grants"] if grant["mandateId"] == mandate]
    if len(matches) != 1:
        raise ReviewBlocked("CAPITAL_PROPOSAL_GRANTS_NOT_OWNED")
    try:
        matches_quote = capital_allocation_matches_quote(
            matches[0]["activeQuote"], result["availableQuote"], Decimal(observed_percent),
        )
    except CoordinationError as exc:
        raise ReviewBlocked(exc.code) from exc
    if not matches_quote:
        raise ReviewBlocked("CAPITAL_PROPOSAL_BASELINE_CHANGED")
    return {
        **matches[0], "quoteBasis": result["availableQuote"], "quoteBasisObservedAt": result["availableQuoteObservedAt"],
    }


def deployment_budget_review(payload, *, roots=None, now=None):
    result = {"schemaVersion": REVIEW_SCHEMA, "deploymentChanged": False,
              "capitalChanged": False, "orderAuthorityGranted": False, "ordersSubmitted": 0}
    try:
        if not isinstance(payload, dict) or set(payload) not in ({"deploymentId"}, {"deploymentId", "proposal"}) or not _match(payload["deploymentId"], _ID):
            raise ReviewBlocked("LIVE_DEPLOYMENT_EXACT_REQUEST_REQUIRED")
        roots = list(configured_artifact_roots() if roots is None else roots)
        scope, entry = _published_scope(payload["deploymentId"], roots, with_entry=True)
        if "proposal" not in payload:
            return {**result, "ok": True, "status": "SCOPE_ONLY", "scope": scope}
        review = _proposal_details(payload["proposal"], scope, now or datetime.now(timezone.utc))
        if scope["grantTransferSupported"]:
            scope["currentAllocation"] = _read_current_binance_allocation(entry, review["observedPercent"])
            _, current_entry = _published_scope(payload["deploymentId"], roots, with_entry=True)
            if current_entry != entry:
                raise ReviewBlocked("LIVE_DEPLOYMENT_CHANGED_DURING_REVIEW")
        elif review["observedPercent"] != scope["initialAllocationPercent"]:
            raise ReviewBlocked("LIVE_CAPITAL_POLICY_CHANGED")
        return {**result, "ok": True, "status": "BOUND_REVIEW_ONLY", "scope": scope, "review": review}
    except ReviewBlocked as exc:
        return {**result, "ok": False, "status": "REJECTED", "reasonCode": str(exc)}
    except (OSError, RuntimeError, ValueError, TypeError, OverflowError):
        return {**result, "ok": False, "status": "REJECTED", "reasonCode": "LIVE_DEPLOYMENT_EVIDENCE_UNAVAILABLE"}


@contextmanager
def current_binance_capital_proposal(proposal, *, account_binding_id):
    """Hold the deployment revision during a native shared grant operation."""
    from trading_runtime.capital_review import DeploymentCapitalProposal

    if not isinstance(proposal, dict) or not _match(proposal.get("deploymentId"), _ID):
        raise ReviewBlocked("PROPOSAL_EXACT_FIELDS_REQUIRED")
    deployment_id = proposal["deploymentId"]
    roots = configured_artifact_roots()
    _published_scope(deployment_id, roots)
    with ExitStack() as locks:
        for root in sorted(root for root in roots if (root / "deployments").is_dir()):
            locks.enter_context(DeploymentStore(root).locked())
        scope, entry = _published_scope(deployment_id, roots, with_entry=True)
        if entry.get("route") != "binance" or entry.get("accountId") != account_binding_id:
            raise ReviewBlocked("CAPITAL_PROPOSAL_SCOPE_INVALID")
        review = _proposal_details(proposal, scope, datetime.now(timezone.utc))
        # This object does not authorize any grant change. The only consumer
        # passes it into the shared ledger, which checks the signed cash basis
        # against the current grant and binds both revisions under its lock.
        yield DeploymentCapitalProposal(
            deployment_id=deployment_id, plan_id=review["planId"], decision_id=review["decisionId"],
            proposal_hash=review["proposalHash"], expires_at=datetime.fromisoformat(review["expiresAt"]).timestamp(),
            observed_percent=Decimal(review["observedPercent"]), target_percent=Decimal(review["targetPercent"]),
        )
