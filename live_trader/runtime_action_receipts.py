"""Local, read-only recovery records for exact runtime dispatch requests."""

from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from uuid import UUID, uuid4


REQUEST_ID_HEADER = "X-Live-Runtime-Request-Id"
_OWNER_ID = str(uuid4())
_SCOPE_KEYS = {"profile_id": "profileId", "deployment_id": "deploymentId", "strategy_id": "strategyId",
               "portfolio_id": "portfolioId", "runtime_id": "runtimeId", "mode": "mode"}
_RESULT_FLAGS = ("ok", "runtimeStarted", "runtimeStopped", "brokerSubmissionPerformed")
_REJECTION_CODES = frozenset({
    "RUNTIME_START_MARKET_GAP_PREPARATION_STALE", "RUNTIME_START_FUNCTIONAL_TEST_ROUTE_REQUIRED",
    "exact-runtime-stop-target-unavailable-or-ambiguous", "kis-account-shared-market-feed-owner-unavailable",
    "kis-operational-fresh-native-manual-start-required", "kis-operational-native-confirmation-invalid",
    "runtime-account-already-running-another-deployment", "runtime-account-native-prepared-start-pending",
    "runtime-account-native-start-read-inflight", "runtime-account-owned-stop-cleanup-reconciliation-required",
    "runtime-account-prior-dispatch-reconciliation-required", "runtime-profile-invalid", "runtime-profile-unknown",
    "runtime-start-confirmation-required", "runtime-start-current-deployment-missing",
    "runtime-start-deployment-unavailable", "runtime-start-fresh-preflight-required",
    "runtime-stopped-owned-pending-terminal-reconciliation-required",
})
_UNKNOWN_STOP_CODES = frozenset({
    "runtime-stop-current-owner-snapshot-unreadable", "runtime-stop-result-unreadable",
    "runtime-stop-session-binding-unreadable", "runtime-stop-worker-unverified",
})


class RuntimeActionReceiptError(ValueError):
    pass


def exact_runtime_request_id(value):
    if isinstance(value, str) and len(value) == 36:
        try:
            if str(UUID(value)) == value:
                return value
        except ValueError:
            pass
    raise RuntimeActionReceiptError("EXACT_RUNTIME_REQUEST_ID_REQUIRED")


def runtime_action_scope(action, payload):
    required = {"profile_id", "deployment_id"}
    if action == "start":
        required.add("mode")
        optional = {"strategy_id", "portfolio_id"}
    elif action in {"stop", "kis-stop-and-reconcile"}:
        required.add("runtime_id")
        optional = set()
    else:
        raise RuntimeActionReceiptError("EXACT_RUNTIME_ACTION_SCOPE_REQUIRED")
    scope = {"action": action}
    for field in sorted(required | optional):
        value = payload.get(field, "")
        if (not isinstance(value, str) or len(value) > 512 or value != value.strip()
                or any(ord(character) < 32 or ord(character) == 127 for character in value)
                or (field in required and not value)):
            raise RuntimeActionReceiptError("EXACT_RUNTIME_ACTION_SCOPE_REQUIRED")
        scope[_SCOPE_KEYS[field]] = value
    profiles = {"stock"} if action == "kis-stop-and-reconcile" else {"stock", "crypto"}
    if scope["profileId"] not in profiles or (
            action == "start" and scope["mode"] not in {"MONITOR", "SMALL_LIVE", "FULL_LIVE"}):
        raise RuntimeActionReceiptError("EXACT_RUNTIME_ACTION_SCOPE_REQUIRED")
    return scope


def _stamp():
    return datetime.now(timezone.utc).isoformat()


def _result_receipt(payload):
    if not isinstance(payload, dict) or type(payload.get("ok")) is not bool:
        return "UNKNOWN", {"reasonCode": "RUNTIME_ACTION_RESULT_UNCONFIRMED"}
    result = {key: payload[key] for key in _RESULT_FLAGS if type(payload.get(key)) is bool}
    cleanup_status = payload.get("cleanupStatus")
    if cleanup_status in ("CLEAN", "STOPPED_PENDING_RECONCILIATION"):
        result["cleanupStatus"] = cleanup_status
    reason = payload.get("reasonCode") or payload.get("reason")
    if isinstance(reason, str):
        if reason in _REJECTION_CODES:
            result["reasonCode"] = reason
        if reason in _UNKNOWN_STOP_CODES or reason.startswith("runtime-stop-failed:"):
            return "UNKNOWN", {**result, "reasonCode": "RUNTIME_ACTION_RESULT_UNCONFIRMED"}
    if result["ok"]:
        return "SUCCEEDED", result
    if result.get("runtimeStopped") or result.get("runtimeStarted"):
        return "PARTIAL", result
    result.setdefault("reasonCode", "RUNTIME_ACTION_REJECTED")
    return "REJECTED", result


class RuntimeActionReceipts:
    def __init__(self, path):
        self.path = Path(path)

    @staticmethod
    def _as_receipt(row):
        request_id, owner, status, scope, result, observed_at = row
        if status == "IN_PROGRESS" and owner != _OWNER_ID:
            status = "UNKNOWN"
            result = json.dumps({"reasonCode": "RUNTIME_ACTION_OWNER_RESTARTED"})
        return {"requestId": request_id, "status": status, "scope": json.loads(scope),
                "result": json.loads(result) if result else None, "observedAt": observed_at}

    @staticmethod
    def _find(connection, request_id):
        return connection.execute(
            "SELECT request_id, owner, status, scope, result, observed_at FROM runtime_actions WHERE request_id=?",
            (request_id,),
        ).fetchone()

    def claim(self, request_id, scope):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS runtime_actions (
                    request_id TEXT PRIMARY KEY, owner TEXT NOT NULL, status TEXT NOT NULL,
                    scope TEXT NOT NULL, result TEXT, observed_at TEXT NOT NULL
                )
            """)
            inserted = connection.execute(
                "INSERT OR IGNORE INTO runtime_actions VALUES (?, ?, 'IN_PROGRESS', ?, NULL, ?)",
                (request_id, _OWNER_ID, json.dumps(scope, sort_keys=True), _stamp()),
            ).rowcount == 1
            receipt = self._as_receipt(self._find(connection, request_id))
            if receipt["scope"] != scope:
                raise RuntimeActionReceiptError("RUNTIME_ACTION_RECEIPT_SCOPE_MISMATCH")
            return inserted, receipt

    def complete(self, request_id, payload):
        status, result = _result_receipt(payload)
        with closing(sqlite3.connect(self.path)) as connection, connection:
            updated = connection.execute(
                "UPDATE runtime_actions SET status=?, result=?, observed_at=? "
                "WHERE request_id=? AND owner=? AND status='IN_PROGRESS'",
                (status, json.dumps(result), _stamp(), request_id, _OWNER_ID),
            ).rowcount
            if updated != 1:
                raise RuntimeActionReceiptError("RUNTIME_ACTION_RECEIPT_CLAIM_UNAVAILABLE")

    def lookup(self, request_id):
        if not self.path.is_file():
            return None
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
            row = self._find(connection, request_id)
            return self._as_receipt(row) if row else None
