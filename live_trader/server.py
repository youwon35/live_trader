from __future__ import annotations

import argparse
import errno
import json
import math
import mimetypes
import os
import socket
import sqlite3
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from . import env_settings, state
from .deployment_budget_review import PATH as DEPLOYMENT_BUDGET_REVIEW_PATH, deployment_budget_review
from .functional_test_workspace import FUNCTIONAL_TEST_WORKSPACE
from .functional_http_session import (
    FunctionalHttpSessionAuthority,
    FunctionalHttpSessionError,
    normalize_loopback_bind_host,
)
from .runtime_action_receipts import (
    REQUEST_ID_HEADER, RuntimeActionReceiptError, RuntimeActionReceipts,
    exact_runtime_request_id, runtime_action_scope,
)
from trading_runtime.artifact_metadata import ArtifactMetadataStore
from trading_runtime.browser_port import bind_browser_server
from trading_runtime.http_mutation import MutationRequestError, read_mutation_object
from trading_runtime.order_coordination import CoordinationError, OrderCoordinator
from trading_runtime.shared_fx import read_shared_fx
from trading_runtime.telegram_notifications import save_shared_telegram_settings, verify_telegram_connection
from trading_runtime.toss_coordination import TossCoordinationError, process_lock


ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 18795
SETTINGS_DIR = Path(os.getenv("APPDATA") or Path.home()) / "LiveTrader"
UI_SETTINGS_FILE = SETTINGS_DIR / "ui-settings.json"
NOTIFICATION_STATE_FILE = SETTINGS_DIR / "notification-center-v1.json"
SHARED_SETTINGS_DIR = Path(os.getenv("APPDATA") or Path.home()) / "trading_programs"
STRATEGY_SEARCH_PRESETS_FILE = SHARED_SETTINGS_DIR / "strategy-search-presets.json"
STRATEGY_SEARCH_PRESET_SCHEMA = "strategy-search-presets-v1"
STRATEGY_SEARCH_PRESET_LIMIT = 30
_TRADINGVIEW_RESEARCH = None
_TRADINGVIEW_LOCK = threading.Lock()
_TOSS_OPERATION = None
_TOSS_OPERATION_LOCK = threading.Lock()


def toss_cash_operation():
    global _TOSS_OPERATION
    with _TOSS_OPERATION_LOCK:
        if _TOSS_OPERATION is None:
            from .toss_cash_operation import TossCashOperation
            _TOSS_OPERATION = TossCashOperation(SETTINGS_DIR / "toss-cash-operation")
        return _TOSS_OPERATION


def shutdown_toss_cash_operation():
    # Closing a hidden tray window does not reach this function. Explicit app
    # exit requests cleanup, never a guessed process kill or a new run.
    return _TOSS_OPERATION.shutdown() if _TOSS_OPERATION is not None else True


def tradingview_research():
    global _TRADINGVIEW_RESEARCH
    with _TRADINGVIEW_LOCK:
        if _TRADINGVIEW_RESEARCH is None:
            from trading_runtime.tradingview_research import TradingViewResearch
            _TRADINGVIEW_RESEARCH = TradingViewResearch(SETTINGS_DIR / "tradingview-research")
        return _TRADINGVIEW_RESEARCH


_FUNCTIONAL_STATUS_PATHS = frozenset(
    {
        "/api/broker-readiness",
        "/api/verification-history",
        "/api/order-diagnostics",
        "/api/tradingview/status",
        "/api/shared-order-halt",
        "/api/toss/operation/status", "/api/toss/operation/catalog", "/api/toss/operation/preferences",
        "/api/short-live-tests/snapshot",
        "/api/runtime/batches/status",
        "/api/runtime/action-receipt",
        "/api/notification-center/state",
        "/api/data-maintenance/status",
        "/api/short-live-tests/catalog",
        "/api/direct-strategies",
        "/api/paper-candidates",
        "/api/paper-candidates/accounts",
        "/api/preparation/sources",
        "/api/runtime/kis-native-prepare-status",
        "/api/preparation/market-gaps/status",
        "/api/upbit-functional/status",
        "/api/binance-spot-functional/status",
    }
)
_PORTFOLIO_CAPITAL_PATHS = frozenset(
    f"/api/portfolio-capital/{action}" for action in ("list", "preview", "apply", "proposal-preview", "proposal-apply")
)
_FUNCTIONAL_MUTATION_PATHS = frozenset(
    {
        "/api/shared-order-halt", "/api/shared-order-reconciliation",
        "/api/tradingview/connect", "/api/tradingview/disconnect", "/api/tradingview/analyze", "/api/tradingview/chart",
        "/api/toss/prepare", "/api/toss/accounts",
        "/api/toss/operation/prepare", "/api/toss/operation/start", "/api/toss/operation/stop", "/api/toss/operation/recover", "/api/toss/operation/close_owned", "/api/toss/operation/preferences",
        "/api/reconciliation/review",
        "/api/order-diagnostics",
        "/api/short-live-tests/prepare",
        "/api/runtime/batches/prepare",
        "/api/runtime/batches/start-member",
        "/api/short-live-tests/start",
        "/api/short-live-tests/stop",
        "/api/runtime/kis-manual-start-challenge",
        "/api/runtime/kis-native-prepare-cancel",
        "/api/preparation/market-gaps/begin",
        "/api/preparation/market-gaps/cancel",
        "/api/runtime/kis-stop-and-reconcile",
        "/api/direct-strategies/register",
        "/api/paper-candidates/import",
        "/api/paper-candidates/review",
        "/api/monitor-trial/run",
        "/api/preparation/preview",
        "/api/safety-confirmation/challenge",
        "/api/upbit-functional/start",
        "/api/upbit-functional/stop",
        "/api/upbit-functional/recover",
        "/api/binance-spot-functional/start",
        "/api/binance-spot-functional/stop",
        "/api/binance-spot-functional/recover",
        "/api/crypto-first-live/reprepare",
    }
) | _PORTFOLIO_CAPITAL_PATHS
_FUNCTIONAL_BOOTSTRAP_PATH = "/__lt_native_bootstrap"


def functional_test_control_scope() -> dict[str, object]:
    """Resolve exact pause/final-close authority after expiry or restart."""

    workspace_scope = FUNCTIONAL_TEST_WORKSPACE.authority_scope()
    runtime_scope = state.functional_test_runtime_authority_scope()
    workspace_resolved = workspace_scope.get("resolved") is True
    runtime_resolved = bool(
        str(runtime_scope.get("permitId") or "").strip()
        and str(runtime_scope.get("accountFingerprint") or "").strip()
    )
    if workspace_resolved:
        workspace_result = {
            "present": True,
            "resolved": True,
            "permitId": str(workspace_scope.get("permitId") or ""),
            "accountFingerprint": state.functional_test_account_fingerprint(
                workspace_scope.get("accountId")
            ),
            "source": str(workspace_scope.get("source") or "workspace"),
            "reason": "",
        }
        if runtime_resolved and (
            str(runtime_scope.get("permitId") or "")
            != workspace_result["permitId"]
            or str(runtime_scope.get("accountFingerprint") or "").lower()
            != str(workspace_result["accountFingerprint"]).lower()
        ):
            return {
                "present": True,
                "resolved": False,
                "permitId": "",
                "accountFingerprint": "",
                "source": "workspace+runtime",
                "reason": "functional-test-authority-scope-conflict",
            }
        return workspace_result
    if runtime_resolved:
        return {
            "present": True,
            "resolved": True,
            "permitId": str(runtime_scope.get("permitId") or ""),
            "accountFingerprint": str(
                runtime_scope.get("accountFingerprint") or ""
            ).lower(),
            "source": str(runtime_scope.get("source") or "runtime"),
            "reason": "",
        }
    return {
        "present": workspace_scope.get("present") is True,
        "resolved": False,
        "permitId": "",
        "accountFingerprint": "",
        "source": "",
        "reason": str(
            workspace_scope.get("reason")
            or "functional-test-authority-scope-unresolved"
        ),
    }


def create_functional_test_permit(payload: dict[str, object]) -> dict[str, object]:
    with state.FUNCTIONAL_TEST_LIFECYCLE_LOCK:
        workspace = FUNCTIONAL_TEST_WORKSPACE.snapshot()
        authority_scope = FUNCTIONAL_TEST_WORKSPACE.authority_scope()
        mutation = state.functional_test_authority_mutation_assessment()
        current = (
            workspace.get("current")
            if isinstance(workspace.get("current"), dict)
            else {}
        )
        blockers = list(mutation.get("blockers") or [])
        authority_reference_present = bool(
            current.get("permit") is not None
            or current.get("authorityReferencePresent") is True
            or authority_scope.get("present") is True
        )
        if authority_reference_present:
            blockers.insert(
                0,
                "functional-test-permit-replacement-requires-stop",
            )
        if (
            authority_scope.get("present") is True
            and authority_scope.get("resolved") is not True
        ):
            blockers.insert(
                1,
                str(
                    authority_scope.get("reason")
                    or "functional-test-authority-scope-unresolved"
                ),
            )
        if blockers:
            workspace["authorityMutation"] = mutation
            workspace["authorityScope"] = authority_scope
            return {
                "ok": False,
                "reason": "기존 기능시험을 안전 중지·대조한 뒤 새 허가서를 준비하세요: "
                + ", ".join(dict.fromkeys(blockers)),
                "brokerSubmissionPerformed": False,
                "workspace": workspace,
            }
        with state.FUNCTIONAL_TEST_AUTHORITY_DISPATCH_LOCK:
            return FUNCTIONAL_TEST_WORKSPACE.create_permit(payload)


def activate_functional_test_today(
    payload: dict[str, object],
) -> dict[str, object]:
    with state.FUNCTIONAL_TEST_LIFECYCLE_LOCK:
        try:
            activation_poll = state.poll_execution_events(
                "kis",
                force_snapshot=True,
                include_snapshot=False,
            )
        except Exception as exc:
            activation_poll = {
                "ok": False,
                "errors": [
                    {
                        "broker_id": "kis",
                        "detail": type(exc).__name__,
                    }
                ],
            }
        mutation = state.functional_test_authority_mutation_assessment(
            require_kis_reconciliation=True,
        )
        if (
            not isinstance(activation_poll, dict)
            or activation_poll.get("ok") is not True
            or activation_poll.get("coalesced") is True
            or activation_poll.get("errors")
            or mutation.get("allowed") is not True
        ):
            workspace = FUNCTIONAL_TEST_WORKSPACE.snapshot()
            workspace["authorityMutation"] = mutation
            return {
                "ok": False,
                "reason": "당일 활성화 전 runtime·주문·KIS 대조를 정리하세요: "
                + ", ".join(
                    str(item) for item in mutation.get("blockers", [])
                ),
                "brokerSubmissionPerformed": False,
                "reconciliationPoll": activation_poll,
                "workspace": workspace,
            }
        # Token replacement is serialized with the final KIS POST edge.
        with state.FUNCTIONAL_TEST_AUTHORITY_DISPATCH_LOCK:
            return FUNCTIONAL_TEST_WORKSPACE.activate_today(payload)


def start_functional_test_execution(
    payload: dict[str, object],
) -> dict[str, object]:
    with state.FUNCTIONAL_TEST_LIFECYCLE_LOCK:
        return state.start_functional_test_runtime(
            FUNCTIONAL_TEST_WORKSPACE.snapshot(),
            confirmed=payload.get("confirmed") is True,
            target_key=str(payload.get("targetKey") or ""),
            safety_confirmation=(
                dict(payload.get("safety_confirmation"))
                if isinstance(payload.get("safety_confirmation"), dict)
                else None
            ),
        )


def pause_functional_test_today(
    payload: dict[str, object],
) -> dict[str, object]:
    with state.FUNCTIONAL_TEST_LIFECYCLE_LOCK:
        if payload.get("confirmed") is not True:
            return FUNCTIONAL_TEST_WORKSPACE.begin_pause_today(payload)
        pause_scope = functional_test_control_scope()
        # Revoke activation at the same serialized edge used by KIS POST.
        # Runtime joins and network polling happen after this inner lock is
        # released, while the lifecycle lock prevents another control action.
        with state.FUNCTIONAL_TEST_AUTHORITY_DISPATCH_LOCK:
            revoke_result = FUNCTIONAL_TEST_WORKSPACE.begin_pause_today(
                payload
            )
        if revoke_result.get("ok") is not True:
            return revoke_result
        if pause_scope.get("resolved") is not True:
            result = FUNCTIONAL_TEST_WORKSPACE.record_pause_failed(
                pause_scope.get("reason")
            )
            result["safePause"] = {
                "ok": False,
                "status": "STOP_FAILED",
                "reason": pause_scope.get("reason"),
            }
            result["runtimeStopped"] = False
            return result
        safe_pause = state.pause_functional_test_runtime_safely(
            permit_id=str(pause_scope.get("permitId") or ""),
            account_fingerprint=str(
                pause_scope.get("accountFingerprint") or ""
            ),
        )
        if safe_pause.get("ok") is not True:
            result = FUNCTIONAL_TEST_WORKSPACE.record_pause_failed(
                safe_pause.get("reason")
            )
            result["safePause"] = safe_pause
            result["runtimeStopped"] = False
            return result
        result = FUNCTIONAL_TEST_WORKSPACE.complete_pause_today()
        result["safePause"] = safe_pause
        result["runtimeStopped"] = bool(
            isinstance(safe_pause.get("runtime"), dict)
            and safe_pause["runtime"].get("ok") is True
        )
        return result


def end_functional_test_plan(
    payload: dict[str, object],
) -> dict[str, object]:
    with state.FUNCTIONAL_TEST_LIFECYCLE_LOCK:
        if payload.get("confirmed") is not True:
            return FUNCTIONAL_TEST_WORKSPACE.stop(payload)
        stop_scope = functional_test_control_scope()
        if (
            stop_scope.get("present") is True
            and stop_scope.get("resolved") is not True
        ):
            result = FUNCTIONAL_TEST_WORKSPACE.record_stop_failed(
                stop_scope.get("reason")
            )
            result["safeStop"] = {
                "ok": False,
                "status": "STOP_FAILED",
                "reason": stop_scope.get("reason"),
            }
            result["runtimeStopped"] = False
            return result
        if stop_scope.get("resolved") is True:
            safe_stop = state.stop_functional_test_runtime_safely(
                permit_id=str(stop_scope.get("permitId") or ""),
                account_fingerprint=str(
                    stop_scope.get("accountFingerprint") or ""
                ),
            )
            if safe_stop.get("ok") is not True:
                result = FUNCTIONAL_TEST_WORKSPACE.record_stop_failed(
                    safe_stop.get("reason")
                )
                result["safeStop"] = safe_stop
                result["runtimeStopped"] = False
                return result
        else:
            safe_stop = {
                "ok": True,
                "reason": "functional-test-authority-not-present",
            }
        result = FUNCTIONAL_TEST_WORKSPACE.stop(payload)
        result["safeStop"] = safe_stop
        result["runtimeStopped"] = bool(
            isinstance(safe_stop.get("runtime"), dict)
            and safe_stop["runtime"].get("ok") is True
        )
        return result


def json_safe_value(value: object) -> object:
    """Return strict-JSON data so one non-finite metric cannot break the UI."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {str(key): json_safe_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe_value(item) for item in value]
    return value


def requests_real_order_enable(payload: dict[str, object]) -> bool:
    values = payload.get("values")
    if not isinstance(values, dict):
        return False
    requested = str(values.get("LIVE_TRADER_ENABLE_REAL_ORDERS", "")).strip().lower()
    return requested in {"true", "1", "yes", "on"}


def read_ui_settings() -> dict[str, object]:
    try:
        if UI_SETTINGS_FILE.exists():
            return json.loads(UI_SETTINGS_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return {}


def write_ui_settings(payload: dict[str, object]) -> dict[str, object]:
    current = read_ui_settings()
    current.update(payload)
    SETTINGS_DIR.mkdir(parents=True, exist_ok=True)
    UI_SETTINGS_FILE.write_text(json.dumps(current, ensure_ascii=False, indent=2), encoding="utf-8")
    return current


def read_strategy_search_presets() -> dict[str, object]:
    try:
        payload = json.loads(STRATEGY_SEARCH_PRESETS_FILE.read_text(encoding="utf-8")) if STRATEGY_SEARCH_PRESETS_FILE.exists() else {}
    except (OSError, json.JSONDecodeError):
        payload = {}
    presets = payload.get("presets") if isinstance(payload, dict) else []
    if not isinstance(presets, list):
        presets = []
    return {
        "schemaVersion": STRATEGY_SEARCH_PRESET_SCHEMA,
        "updatedAt": str(payload.get("updatedAt") or "") if isinstance(payload, dict) else "",
        "presets": [item for item in presets if isinstance(item, dict)][-STRATEGY_SEARCH_PRESET_LIMIT:],
        "path": str(STRATEGY_SEARCH_PRESETS_FILE),
    }


def _store_strategy_search_preset_document(document: dict[str, object]) -> None:
    directory = STRATEGY_SEARCH_PRESETS_FILE.parent
    directory.mkdir(parents=True, exist_ok=True)
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as stream:
            temp_path = Path(stream.name)
            json.dump(document, stream, ensure_ascii=False, indent=2)
        temp_path.replace(STRATEGY_SEARCH_PRESETS_FILE)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def write_strategy_search_presets(payload: dict[str, object]) -> dict[str, object]:
    presets = payload.get("presets")
    if not isinstance(presets, list):
        raise ValueError("presets 배열이 필요합니다.")
    document = {
        "schemaVersion": STRATEGY_SEARCH_PRESET_SCHEMA,
        "updatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "presets": [item for item in presets if isinstance(item, dict)][-STRATEGY_SEARCH_PRESET_LIMIT:],
    }
    with process_lock(STRATEGY_SEARCH_PRESETS_FILE.with_suffix(".lock"), timeout=3):
        if payload.get("migrationOnly") and STRATEGY_SEARCH_PRESETS_FILE.exists():
            return read_strategy_search_presets()
        _store_strategy_search_preset_document(document)
    return {**document, "path": str(STRATEGY_SEARCH_PRESETS_FILE)}


def _read_strategy_search_preset_document() -> dict[str, object]:
    try:
        document = json.loads(STRATEGY_SEARCH_PRESETS_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"schemaVersion": STRATEGY_SEARCH_PRESET_SCHEMA, "presets": []}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("저장 검색 파일 형식을 확인할 수 없어 변경을 중단했습니다.") from exc
    if not isinstance(document, dict) or not isinstance(document.get("presets"), list):
        raise ValueError("저장 검색 파일 형식을 확인할 수 없어 변경을 중단했습니다.")
    return document


def _strategy_preset_entity(preset: dict[str, object]) -> str:
    context = preset.get("context") if isinstance(preset.get("context"), dict) else {}
    entity = preset.get("entity") or preset.get("tab") or context.get("entity") or "strategy"
    return "portfolio" if str(entity).lower().startswith("portfolio") else "strategy"


def upsert_strategy_search_preset(payload: dict[str, object]) -> dict[str, object]:
    preset = payload.get("upsertPreset")
    if not isinstance(preset, dict) or not isinstance(preset.get("id"), str) or not preset["id"].strip():
        raise ValueError("저장할 검색 조건을 확인하세요.")
    with process_lock(STRATEGY_SEARCH_PRESETS_FILE.with_suffix(".lock"), timeout=3):
        document = _read_strategy_search_preset_document()
        remaining = [item for item in document["presets"] if not isinstance(item, dict) or item.get("id") != preset["id"]]
        document["presets"] = [*remaining, preset][-STRATEGY_SEARCH_PRESET_LIMIT:]
        document["updatedAt"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        _store_strategy_search_preset_document(document)
        return {**document, "path": str(STRATEGY_SEARCH_PRESETS_FILE)}


def remove_strategy_search_presets(payload: dict[str, object]) -> dict[str, object]:
    ids = payload.get("removeIds")
    if not isinstance(ids, list) or not (0 < len(ids) <= STRATEGY_SEARCH_PRESET_LIMIT) or any(
        not isinstance(item, str) or not item.strip() for item in ids
    ):
        raise ValueError("삭제할 저장 검색 ID를 확인하세요.")
    wanted = set(ids)
    with process_lock(STRATEGY_SEARCH_PRESETS_FILE.with_suffix(".lock"), timeout=3):
        document = _read_strategy_search_preset_document()
        removed = set()
        remaining = []
        for preset in document["presets"]:
            if isinstance(preset, dict):
                preset_id = preset.get("id")
                if _strategy_preset_entity(preset) == "strategy" and isinstance(preset_id, str) and preset_id in wanted:
                    removed.add(preset_id)
                    continue
            remaining.append(preset)
        if removed:
            document["presets"] = remaining
            document["updatedAt"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            _store_strategy_search_preset_document(document)
        return {
            "schemaVersion": STRATEGY_SEARCH_PRESET_SCHEMA,
            "updatedAt": str(document.get("updatedAt") or ""),
            "presets": [item for item in remaining if isinstance(item, dict)][-STRATEGY_SEARCH_PRESET_LIMIT:],
            "path": str(STRATEGY_SEARCH_PRESETS_FILE),
            "removedCount": len(removed),
            "missingCount": len(wanted - removed),
        }


class LiveTraderHandler(BaseHTTPRequestHandler):
    server_version = "LiveTraderHTTP/0.1"

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if self.path.startswith("/") is False or parsed.scheme or parsed.netloc:
            if parsed.path in (
                _FUNCTIONAL_STATUS_PATHS
                | _FUNCTIONAL_MUTATION_PATHS
                | {_FUNCTIONAL_BOOTSTRAP_PATH}
            ):
                self._send_functional_http_denial(
                    "absolute-form functional request targets are forbidden"
                )
                return
        if parsed.path == _FUNCTIONAL_BOOTSTRAP_PATH:
            self._handle_native_bootstrap(parsed)
            return
        if parsed.path in _PORTFOLIO_CAPITAL_PATHS:
            self.send_json({"ok": False, "reasonCode": "CAPITAL_NATIVE_POST_REQUIRED"}, status=405)
            return
        if parsed.path == DEPLOYMENT_BUDGET_REVIEW_PATH:
            self.send_json({"ok": False, "reasonCode": "LIVE_DEPLOYMENT_NATIVE_POST_REQUIRED"}, status=405)
            return
        if parsed.path in _FUNCTIONAL_STATUS_PATHS and not self._authorize_functional_http(
            require_origin=False
        ):
            return
        if parsed.path == "/api/verification-history":
            from .verification_history import parameters, read_page
            try:
                if parsed.params or parsed.fragment or "#" in self.path or ";" in self.path:
                    raise ValueError("invalid path")
                query = parse_qs(parsed.query, keep_blank_values=True, strict_parsing=True, max_num_fields=3)
                criteria = parameters(query)
            except ValueError:
                self.send_json({"ok": False, "reason": "이력 조회 조건을 확인하세요."}, status=400)
                return
            try:
                page = read_page(state.ORDER_DIAGNOSTICS, *criteria)
            except (OSError, sqlite3.Error, ValueError, TypeError, LookupError, ArithmeticError, AttributeError, RecursionError):
                self.send_json({"ok": False, "reason": "저장된 검증 이력을 확인하지 못했습니다."}, status=503)
                return
            self.send_json(page)
            return
        if parsed.path == "/api/broker-readiness":
            if self.path != parsed.path:
                self.send_json({"ok": False, "reason": "진단은 조회 조건을 받지 않습니다."}, status=400)
                return
            from .broker_readiness_view import broker_readiness_view
            try:
                report = broker_readiness_view(state)
            except Exception:
                self.send_json({"ok": False, "reason": "진단 기록을 확인할 수 없습니다."}, status=503)
                return
            self.send_json(report)
            return
        if parsed.path == "/api/order-diagnostics":
            query = parse_qs(parsed.query, keep_blank_values=True)
            if parsed.params or parsed.fragment or any(len(values) != 1 for values in query.values()):
                self.send_json({"ok": False, "reason": "보고서를 하나만 선택하세요."}, status=400)
                return
            self._order_diagnostic_response({key: values[0] for key, values in query.items()}, create=False)
            return
        if parsed.path == "/api/runtime/action-receipt":
            self._respond_runtime_action_receipt(parsed)
            return
        if parsed.path == "/api/data-maintenance/status":
            query = parse_qs(parsed.query, keep_blank_values=True)
            operation = query.get("operationId", [])
            if set(query) - {"operationId"} or len(operation) > 1:
                self.send_json({"ok": False, "reason": "정확한 작업 ID를 요청하세요."}, status=400)
                return
            self._respond_live_data_maintenance("status", {"operationId": operation[0]} if operation else {})
            return
        if parsed.path == "/api/shared-order-halt":
            self._shared_order_control(parsed)
            return
        if parsed.path == "/api/runtime/batches/status":
            query = parse_qs(parsed.query, keep_blank_values=True)
            if set(query) != {"batchId"} or len(query["batchId"]) != 1:
                self.send_json({"ok": False, "reasonCode": "EXACT_BATCH_ID_REQUIRED"})
                return
            self.send_json(state.runtime_batch_request("status", query["batchId"][0]))
            return
        if parsed.path in {"/api/toss/operation/status", "/api/toss/operation/catalog", "/api/toss/operation/preferences"}:
            if parsed.query:
                self.send_json({"ok": False, "reason": "TOSS_EXACT_REQUEST_REQUIRED"})
                return
            try:
                if parsed.path.endswith("/catalog"):
                    from .toss_cash_sources import source_catalog
                    result = source_catalog()
                elif parsed.path.endswith("/preferences"):
                    result = toss_cash_operation().preferences()
                else:
                    result = toss_cash_operation().status()
                self.send_json({"ok": True, **result})
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_json({"ok": False, "reason": str(getattr(exc,"code",type(exc).__name__))})
            return
        if parsed.path == "/api/tradingview/status":
            self.send_json({"ok": True, **tradingview_research().status()})
            return
        if parsed.path == "/api/short-live-tests/snapshot":
            self.send_json(state.short_live_test_request("snapshot"))
            return
        if parsed.path == "/api/short-live-tests/catalog":
            self.send_json(state.short_live_test_request("catalog"))
            return
        if parsed.path == "/api/preparation/market-gaps/status":
            query = parse_qs(parsed.query, keep_blank_values=True)
            if set(query) != {"preparationId"} or len(query["preparationId"]) != 1:
                self.send_json({"ok": False, "reasonCode": "EXACT_PREPARATION_ID_REQUIRED"})
                return
            self.send_json(state.public_market_gap_preparation_status(query["preparationId"][0]))
            return
        if parsed.path == "/api/runtime/kis-native-prepare-status":
            query = parse_qs(parsed.query, keep_blank_values=True)
            if set(query) != {"preparationId"} or len(query["preparationId"]) != 1:
                self.send_json({"ok": False, "reason": "kis-native-preparation-exact-id-required"})
                return
            self.send_json(state.kis_native_preparation_status(query["preparationId"][0]))
            return
        if parsed.path == "/api/operator-order-history":
            query = parse_qs(parsed.query)
            try:
                result = state.operator_order_history(query.get("order_id", [""])[0], int(query.get("offset", ["0"])[0]))
            except (OSError, sqlite3.Error, ValueError, RuntimeError):
                result = {"ok": False, "reason": "저장된 주문 조사 기록을 읽지 못했습니다."}
            self.send_json(result)
            return
        if parsed.path in {"/api/operator-review", "/api/operator-note"}:
            query = parse_qs(parsed.query)
            try:
                result = state.operator_review_document(query.get("deployment_id", [""])[0]) if parsed.path == "/api/operator-review" else state.operator_note_document(query.get("record_key", [""])[0])
            except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
                result = {"ok": False, "reason": "로컬 검토 기록을 읽지 못했습니다: " + type(exc).__name__}
            self.send_json(result)
            return
        if parsed.path == "/api/preparation/sources":
            self.send_json(state.read_only_preparation_sources())
            return
        if parsed.path == "/api/direct-strategies":
            self.send_json(state.direct_strategy_catalog())
            return
        if parsed.path == "/api/paper-candidates/accounts":
            self.send_json(state.saved_paper_candidate_accounts())
            return
        if parsed.path == "/api/paper-candidates":
            self.send_json(state.paper_candidate_evidence_inbox())
            return
        if parsed.path == "/api/snapshot":
            from .soak_monitor import latest_live_soak_report

            # PyWebView can engage the durable latch while this API thread is
            # unreachable. The first reconnect/snapshot becomes an idempotent
            # recovery safe point (MONITOR/cancel/reconcile/evidence once).
            state.recover_durable_emergency_stop()
            self.send_json(
                {
                    **state.snapshot(),
                    "soak_report": latest_live_soak_report(),
                    "shared_fx_reference": read_shared_fx(),
                }
            )
            return
        if parsed.path == "/api/notification-center/state":
            from .notification_storage import read_state

            try:
                value = read_state(NOTIFICATION_STATE_FILE)
                self.send_json({"ok": True, "state": value})
            except (OSError, ValueError):
                self.send_json({"ok": False, "reason": "알림 기록을 읽지 못했습니다."}, status=503)
            return
        if parsed.path == "/api/ui-settings":
            self.send_json({"ok": True, "settings": read_ui_settings()})
            return
        if parsed.path == "/api/search-presets":
            self.send_json(read_strategy_search_presets())
            return
        if parsed.path == "/api/artifact-metadata":
            self.send_json(ArtifactMetadataStore().read())
            return
        if parsed.path == "/api/env-settings":
            self.send_json({"ok": True, "settings": env_settings.env_settings_snapshot()})
            return
        if parsed.path == "/api/telegram":
            self.send_json({"ok": True, "telegram": state.TELEGRAM_DISPATCHER.status()})
            return
        if parsed.path == "/api/telegram/connection":
            self.send_json(
                {
                    "ok": True,
                    "connection": verify_telegram_connection(
                        state.TELEGRAM_DISPATCHER.settings,
                        api_client=state.TELEGRAM_DISPATCHER.api_client,
                    ),
                }
            )
            return
        if parsed.path == "/api/binance-futures-canary/status":
            self.send_json(
                {
                    "ok": True,
                    "canary": state.binance_futures_canary_status(),
                }
            )
            return
        if parsed.path == "/api/binance-futures-settings/status":
            self.send_json(
                {
                    "ok": True,
                    "settings": state.binance_futures_settings_status(),
                }
            )
            return
        if parsed.path == "/api/binance-futures-fill-soak/status":
            self.send_json(
                {
                    "ok": True,
                    "fill_soak": state.binance_futures_fill_soak_status(),
                }
            )
            return
        if parsed.path == "/api/doctor-diagnostics":
            self.send_json(
                {
                    "ok": True,
                    "doctor_diagnostics": state.doctor_diagnostics_document(),
                }
            )
            return
        if parsed.path == "/api/validation-small-live":
            self.send_json(
                {
                    "ok": True,
                    "validation": state.validation_small_live_snapshot(),
                }
            )
            return
        if parsed.path == "/api/functional-test":
            workspace = FUNCTIONAL_TEST_WORKSPACE.snapshot()
            workspace["effectiveCaps"] = (
                state.functional_test_effective_caps_snapshot()
            )
            workspace["authorityMutation"] = (
                state.functional_test_authority_mutation_assessment()
            )
            runtime_snapshot = state.LIVE_CONTINUOUS_CONTROLLER.snapshot()
            stock_runtime = (
                (runtime_snapshot.get("profiles") or {}).get("stock")
                if isinstance(runtime_snapshot.get("profiles"), dict)
                else {}
            )
            if not isinstance(stock_runtime, dict):
                stock_runtime = {}
            workspace["runtime"] = {
                "running": bool(stock_runtime.get("running")),
                "mode": str(stock_runtime.get("mode") or "MONITOR"),
                "executionPurpose": str(
                    stock_runtime.get("executionPurpose") or ""
                ),
                "functionalTestRunning": bool(stock_runtime.get("running"))
                and str(stock_runtime.get("executionPurpose") or "").upper()
                == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE,
                "strategyIds": list(stock_runtime.get("strategyIds") or []),
                "allowedSymbols": list(stock_runtime.get("allowedSymbols") or []),
            }
            self.send_json(workspace)
            return
        if parsed.path == "/api/upbit-functional/status":
            self.send_json(state.upbit_functional_backend_state_status())
            return
        if parsed.path == "/api/binance-spot-functional/status":
            self.send_json(
                state.binance_spot_functional_backend_state_status()
            )
            return
        if parsed.path == "/api/soak-report/latest":
            from .soak_monitor import latest_live_soak_report

            self.send_json(
                {
                    "ok": True,
                    "soak_report": latest_live_soak_report(),
                }
            )
            return
        self.serve_static(parsed.path)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if not self.path.startswith("/") or parsed.scheme or parsed.netloc:
            self._send_functional_http_denial("absolute-form API request targets are forbidden")
            return
        if not self._authorize_functional_http(require_origin=True):
            return
        shared_control = parsed.path in {"/api/shared-order-halt", "/api/shared-order-reconciliation"}
        try:
            payload = self.read_json()
        except MutationRequestError as exc:
            self.close_connection = True
            self.send_json(
                {"ok": False, "reason": str(exc)}, status=exc.status,
            )
            return
        if parsed.path == "/api/strategy-live-promotion":
            self.send_json({"ok": False, "reason": "legacy-live-promotion-retired"}, status=410)
            return
        if parsed.path in _PORTFOLIO_CAPITAL_PATHS:
            if self.path != parsed.path or not isinstance(payload, dict):
                self.send_json({"ok": False, "reasonCode": "CAPITAL_EXACT_REQUEST_REQUIRED"})
                return
            from .portfolio_capital import live_capital_adjustment_request

            self.send_json(live_capital_adjustment_request(parsed.path.rsplit("/", 1)[1], payload))
            return
        if parsed.path == DEPLOYMENT_BUDGET_REVIEW_PATH:
            self.send_json(deployment_budget_review(payload if self.path == parsed.path else None))
            return
        if shared_control:
            self._shared_order_control(parsed, payload=payload)
            return
        if parsed.path in {"/api/toss/operation/prepare", "/api/toss/operation/start", "/api/toss/operation/stop", "/api/toss/operation/recover", "/api/toss/operation/close_owned", "/api/toss/operation/preferences"}:
            if parsed.query or not isinstance(payload, dict):
                self.send_json({"ok": False, "reason": "TOSS_EXACT_REQUEST_REQUIRED"})
                return
            try:
                action = parsed.path.rsplit("/", 1)[1]
                result = getattr(toss_cash_operation(), "begin_prepare" if action == "prepare" else action)(payload)
                self.send_json(result)
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_json({"ok": False, "reason": str(getattr(exc,"code",str(exc))), "retryOrders": False})
            return
        if parsed.path.startswith("/api/tradingview/") or parsed.path in {"/api/toss/prepare", "/api/toss/accounts"}:
            if parsed.query or not isinstance(payload, dict):
                self.send_json({"ok": False, "reason": "현재 화면에서 정확한 요청으로 다시 확인하세요."})
                return
            try:
                if parsed.path == "/api/toss/accounts":
                    if payload:
                        raise ValueError("TOSS_ACCOUNT_DISCOVERY_EXACT_REQUEST_REQUIRED")
                    from .toss_adapter import account_choices
                    result = account_choices()
                elif parsed.path == "/api/toss/prepare":
                    from .toss_adapter import prepare_read_only
                    result = prepare_read_only(symbol=str(payload.get("symbol") or "").strip().upper(),
                        market_country=str(payload.get("marketCountry") or "").strip().upper())
                elif parsed.path == "/api/tradingview/connect":
                    result = tradingview_research().begin_connect()
                elif parsed.path == "/api/tradingview/disconnect":
                    result = tradingview_research().disconnect()
                elif parsed.path == "/api/tradingview/analyze":
                    result = tradingview_research().analyze(symbol=str(payload.get("symbol") or ""), interval=str(payload.get("interval") or "1h"))
                elif parsed.path == "/api/tradingview/chart":
                    from trading_runtime.chart_links import tradingview_chart_url
                    url = tradingview_chart_url(str(payload.get("symbol") or ""), provider=str(payload.get("provider") or ""),
                        exchange=str(payload.get("exchange") or ""), timeframe=str(payload.get("interval") or "1h"))
                    result = {"chartUrl": url, "researchOnly": True, "automaticExecution": False}
                else:
                    self.send_json({"ok": False, "reason": "지원하지 않는 분석 요청입니다."})
                    return
                self.send_json({"ok": True, **(result if isinstance(result, dict) else {})})
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_json({"ok": False, "reason": str(getattr(exc, "code", type(exc).__name__)), "ordersSubmitted": 0})
            return
        if parsed.path == "/api/order-diagnostics":
            self._order_diagnostic_response(payload if self.path == parsed.path else None, create=True)
            return
        if parsed.path == "/api/reconciliation/review":
            if parsed.query or not self.path.startswith("/") or parsed.scheme or parsed.netloc or not isinstance(payload, dict):
                self.send_json({"ok": False, "reason": "정확한 현재 항목으로 다시 확인하세요."})
                return
            self.send_json(state.review_reconciliation_difference(payload))
            return
        if parsed.path in {"/api/short-live-tests/prepare", "/api/short-live-tests/start", "/api/short-live-tests/stop"}:
            if parsed.query or not isinstance(payload, dict):
                self.send_json({"ok": False, "reasonCode": "EXACT_SHORT_LIVE_REQUEST_REQUIRED"})
                return
            self.send_json(state.short_live_test_request(parsed.path.rsplit("/", 1)[1], payload))
            return
        if parsed.path == "/api/direct-strategies/register":
            self.send_json(state.register_direct_strategy(payload))
            return
        if parsed.path == "/api/paper-candidates/review":
            self.send_json(state.review_paper_candidate_metadata(payload))
            return
        if parsed.path == "/api/paper-candidates/import":
            self.send_json(state.import_paper_candidate_metadata(payload))
            return
        if parsed.path == "/api/preparation/preview":
            self.send_json(state.read_only_order_preparation(payload))
            return
        if parsed.path in {"/api/data-maintenance/preview", "/api/data-maintenance/execute"}:
            action = parsed.path.rsplit("/", 1)[1]
            expected = {"scope", "planId", "operationId", "confirmation"} if action == "execute" else {"scope"}
            if self.path != parsed.path or set(payload) != expected:
                self.send_json({"ok": False, "reason": "정확한 초기화 범위를 요청하세요."}, status=400)
                return
            self._respond_live_data_maintenance(action, payload)
            return
        if parsed.path == "/api/monitor-trial/run":
            self.send_json(state.run_local_monitor_trial(payload))
            return
        if parsed.path == "/api/operator-note":
            if not isinstance(payload, dict):
                self.send_json({"ok": False, "reason": "메모 입력 형식이 올바르지 않습니다."})
                return
            try:
                self.send_json(state.operator_note_document(str(payload.get("record_key") or ""), payload))
            except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
                self.send_json({"ok": False, "reason": str(exc) if isinstance(exc, ValueError) else "로컬 메모 저장 실패"})
            return
        if parsed.path == "/api/safety-confirmation/challenge":
            self.send_json(
                state.issue_safety_confirmation(
                    payload.get("action"),
                    dict(payload.get("context"))
                    if isinstance(payload.get("context"), dict)
                    else {},
                )
            )
            return
        if parsed.path == "/api/telegram":
            values = payload.get("telegram") if isinstance(payload.get("telegram"), dict) else payload
            save_shared_telegram_settings(values)
            self.send_json({"ok": True, "telegram": state.TELEGRAM_DISPATCHER.status()})
            return
        if parsed.path == "/api/telegram/test":
            state.TELEGRAM_DISPATCHER.send_test()
            self.send_json({"ok": True, "telegram": state.TELEGRAM_DISPATCHER.status()})
            return
        if parsed.path == "/api/mode":
            self.send_json(state.set_mode(str(payload.get("mode", "MONITOR"))))
            return
        if parsed.path == "/api/flag":
            self.send_json(
                state.set_flag(
                    str(payload.get("name", "")),
                    bool(payload.get("value")),
                    confirmed=payload.get("confirmed") is True,
                    safety_confirmation=(
                        dict(payload.get("safety_confirmation"))
                        if isinstance(payload.get("safety_confirmation"), dict)
                        else None
                    ),
                )
            )
            return
        if parsed.path == "/api/automation":
            self.send_json(
                state.set_automation_profile(
                    str(payload.get("profile_id", "")),
                    bool(payload.get("enabled")),
                    str(payload.get("provider", "")) if payload.get("provider") is not None else None,
                    str(payload.get("mode", "")) if payload.get("mode") is not None else None,
                )
            )
            return
        if parsed.path == "/api/risk-setting":
            self.send_json(state.set_risk_setting(str(payload.get("name", "")), payload.get("value")))
            return
        if parsed.path == "/api/checklist":
            self.send_json(state.set_checklist_item(str(payload.get("name", "")), bool(payload.get("value"))))
            return
        if parsed.path == "/api/retry-policy":
            self.send_json(state.set_retry_policy(str(payload.get("name", "")), payload.get("value")))
            return
        if parsed.path == "/api/order-retry":
            self.send_json(state.retry_order(str(payload.get("order_id", ""))))
            return
        if parsed.path == "/api/order-cancel":
            self.send_json(state.cancel_order(str(payload.get("order_id", ""))))
            return
        if parsed.path == "/api/broker-check":
            self.send_json(state.run_broker_check(str(payload.get("broker_id", ""))))
            return
        if parsed.path == "/api/reconcile":
            display_only = payload.get("display_only") is True
            result = state.run_reconciliation(
                refresh_brokers=payload.get("refresh_brokers") is not False,
                include_snapshot=payload.get("include_snapshot") is not False,
                display_only=display_only,
                reconcile_stopped_owners=True,
            )
            if display_only and isinstance(result.get("snapshot"), dict):
                result = {**result, "snapshot": {**result["snapshot"], "shared_fx_reference": read_shared_fx()}}
            self.send_json(result)
            return
        if parsed.path == "/api/program-ledger-baseline":
            # Whole-ledger replacement can hide an external transfer or
            # unrelated broker drift and historically committed cash and
            # positions in separate transactions.  It is not a safe public
            # recovery primitive.  Reconciliation now stays fail-closed until
            # an exact scoped, append-only adjustment is reviewed.
            self.send_json(
                {
                    "ok": False,
                    "reason": "program-ledger-wholesale-baseline-disabled",
                    "brokerSubmissionPerformed": False,
                    "snapshot": state.snapshot(),
                }
            )
            return
        if parsed.path == "/api/execution-events":
            force_snapshot = payload.get("force_snapshot")
            self.send_json(
                state.poll_execution_events(
                    str(payload.get("broker_id", "all")),
                    force_snapshot=force_snapshot if isinstance(force_snapshot, bool) else None,
                    include_snapshot=payload.get("include_snapshot") is not False,
                    display_only=payload.get("display_only") is True,
                )
            )
            return
        if parsed.path == "/api/execution-streams/start":
            self.send_json(state.start_execution_streams(str(payload.get("broker_id", "all"))))
            return
        if parsed.path == "/api/execution-streams/stop":
            self.send_json(state.stop_execution_streams())
            return
        if parsed.path == "/api/preflight":
            self.send_json(state.run_final_preflight(
                str(payload.get("deployment_id", "")),
                str(payload.get("strategy_id", "")),
            ))
            return
        if parsed.path == "/api/crypto-first-live/reprepare":
            self.send_json(
                state.reprepare_crypto_first_live_functional_state(
                    dict(payload)
                )
            )
            return
        if parsed.path == "/api/upbit-functional/start":
            self.send_json(
                state.start_upbit_functional_backend_state(dict(payload))
            )
            return
        if parsed.path == "/api/upbit-functional/stop":
            self.send_json(
                state.stop_upbit_functional_backend_state(dict(payload))
            )
            return
        if parsed.path == "/api/upbit-functional/recover":
            self.send_json(
                state.recover_upbit_functional_backend_state(dict(payload))
            )
            return
        if parsed.path == "/api/binance-spot-functional/start":
            self.send_json(
                state.start_binance_spot_functional_backend_state(
                    dict(payload)
                )
            )
            return
        if parsed.path == "/api/binance-spot-functional/stop":
            self.send_json(
                state.stop_binance_spot_functional_backend_state(
                    dict(payload)
                )
            )
            return
        if parsed.path == "/api/binance-spot-functional/recover":
            self.send_json(
                state.recover_binance_spot_functional_backend_state(
                    dict(payload)
                )
            )
            return
        if parsed.path == "/api/upbit-smoke-preview":
            self.send_json(
                state.preview_upbit_smoke_order(
                    str(payload.get("strategy_id", "")),
                    payload.get("notional_krw", 5000),
                )
            )
            return
        if parsed.path == "/api/upbit-smoke-submit":
            self.send_json(
                state.submit_upbit_smoke_order(
                    payload.get("confirmation_token", ""),
                    confirmed=payload.get("confirmed") is True,
                )
            )
            return
        if parsed.path == "/api/upbit-smoke-refresh":
            self.send_json(state.refresh_upbit_smoke_order())
            return
        if parsed.path == "/api/binance-smoke-preview":
            self.send_json(state.preview_binance_smoke_order(str(payload.get("strategy_id", ""))))
            return
        if parsed.path == "/api/binance-smoke-submit":
            self.send_json(
                state.submit_binance_smoke_order(
                    payload.get("confirmation_token", ""),
                    confirmed=payload.get("confirmed") is True,
                )
            )
            return
        if parsed.path == "/api/binance-futures-canary/preview":
            self.send_json(
                state.preview_binance_futures_canary(
                    payload.get("strategy_id", ""),
                    payload.get("notional_usdt", 6),
                )
            )
            return
        if parsed.path == "/api/binance-futures-canary/test":
            self.send_json(
                state.test_binance_futures_canary_order(
                    payload.get("confirmation_token", ""),
                    confirmed=payload.get("confirmed") is True,
                )
            )
            return
        if parsed.path == "/api/binance-futures-settings/preview":
            self.send_json(
                state.preview_binance_futures_settings(
                    payload.get("symbol", "ETHUSDT"),
                    payload.get("margin_type", "ISOLATED"),
                    payload.get("leverage", 1),
                )
            )
            return
        if parsed.path == "/api/binance-futures-risk/preview":
            self.send_json(
                state.preview_binance_futures_order_risk(payload)
            )
            return
        if parsed.path == "/api/binance-futures-settings/apply":
            self.send_json(
                state.apply_binance_futures_settings(
                    payload.get("confirmation_token", ""),
                    confirmed=payload.get("confirmed") is True,
                )
            )
            return
        if parsed.path == "/api/binance-futures-fill-soak/preview":
            self.send_json(
                state.preview_binance_futures_fill_soak(
                    payload.get("symbol", "ETHUSDT"),
                )
            )
            return
        if parsed.path == "/api/binance-futures-fill-soak/start":
            self.send_json(
                state.start_binance_futures_fill_soak(
                    payload.get("confirmation_token", ""),
                    confirmed=payload.get("confirmed") is True,
                    safety_confirmation=(
                        dict(payload.get("safety_confirmation"))
                        if isinstance(payload.get("safety_confirmation"), dict)
                        else None
                    ),
                )
            )
            return
        if parsed.path == "/api/binance-futures-fill-soak/stop":
            self.send_json(state.stop_binance_futures_fill_soak())
            return
        if parsed.path == "/api/audit-export":
            self.send_json(state.export_audit(str(payload.get("format", "csv"))))
            return
        if parsed.path == "/api/test-intent":
            self.send_json(state.submit_test_intent())
            return
        if parsed.path == "/api/policy-replay":
            self.send_json(state.run_policy_replay(payload))
            return
        if parsed.path == "/api/shadow-live":
            self.send_json(state.run_shadow_live(payload))
            return
        if parsed.path == "/api/recovery-drill":
            self.send_json(state.run_recovery_drill())
            return
        if parsed.path == "/api/validation-small-live/evaluate":
            self.send_json(
                state.run_validation_small_live_once(
                    str(
                        payload.get(
                            "validation_strategy_instance_id",
                            "",
                        )
                    )
                )
            )
            return
        if parsed.path == "/api/functional-test/permit":
            self.send_json(create_functional_test_permit(payload))
            return
        if parsed.path == "/api/functional-test/activate":
            self.send_json(activate_functional_test_today(payload))
            return
        if parsed.path == "/api/functional-test/start":
            self.send_json(start_functional_test_execution(payload))
            return
        if parsed.path == "/api/functional-test/pause":
            self.send_json(pause_functional_test_today(payload))
            return
        if parsed.path == "/api/functional-test/stop":
            self.send_json(end_functional_test_plan(payload))
            return
        if parsed.path == "/api/strategy-cycle":
            self.send_json(state.run_strategy_cycle(str(payload.get("profile_id", "stock"))))
            return
        if parsed.path == "/api/preparation/market-gaps/begin":
            self.send_json(state.begin_public_market_gap_preparation(payload))
            return
        if parsed.path == "/api/preparation/market-gaps/cancel":
            if type(payload) is not dict or set(payload) != {"preparationId"}:
                self.send_json({"ok": False, "reasonCode": "EXACT_PREPARATION_ID_REQUIRED"})
                return
            self.send_json(state.cancel_public_market_gap_preparation(payload["preparationId"]))
            return
        if parsed.path == "/api/runtime/kis-native-prepare-cancel":
            if type(payload) is not dict or set(payload) != {"preparationId"}:
                self.send_json({"ok": False, "reason": "kis-native-preparation-exact-id-required"})
                return
            self.send_json(state.cancel_kis_native_preparation(payload["preparationId"]))
            return
        if parsed.path == "/api/runtime/kis-manual-start-challenge":
            self.send_json(state.prepare_kis_scoped_manual_start(
                str(payload.get("profile_id", "stock")), str(payload.get("mode", "MONITOR")),
                str(payload.get("portfolio_id", "")), str(payload.get("deployment_id", "")),
                str(payload.get("strategy_id", "")),
                **({"initialization_options": payload["initializationOptions"]} if "initializationOptions" in payload else {}),
            ))
            return
        if parsed.path in {"/api/runtime/batches/prepare", "/api/runtime/batches/start-member"}:
            if parsed.query or not isinstance(payload, dict):
                self.send_json({"ok": False, "reasonCode": "EXACT_BATCH_REQUEST_REQUIRED"})
                return
            self.send_json(state.runtime_batch_request(parsed.path.rsplit("/", 1)[-1], payload))
            return
        if parsed.path == "/api/runtime/start":
            self._dispatch_runtime_action(parsed, payload, lambda: self._runtime_start_response(payload))
            return
        if parsed.path == "/api/runtime/kis-stop-and-reconcile":
            if (not isinstance(payload, dict) or set(payload) != {"profile_id", "runtime_id", "deployment_id"}
                or payload.get("profile_id") != "stock"
                or any(type(payload.get(key)) is not str or not payload[key].strip() or len(payload[key]) > 512
                    for key in ("runtime_id", "deployment_id"))):
                self.send_json({"ok": False, "reason": "kis-stop-and-reconcile-exact-stock-runtime-required", "runtimeStopped": False})
                return
            self._dispatch_runtime_action(parsed, payload, lambda: state.stop_continuous_runtime(
                "stock", runtime_id=payload["runtime_id"], deployment_id=payload["deployment_id"],
                cleanup_requested=True,
            ))
            return
        if parsed.path == "/api/runtime/stop":
            self._dispatch_runtime_action(parsed, payload, lambda: state.stop_continuous_runtime(
                str(payload.get("profile_id", "")),
                runtime_id=str(payload.get("runtime_id", "")),
                deployment_id=str(payload.get("deployment_id", "")),
            ))
            return
        if parsed.path == "/api/strategy-lifecycle":
            self.send_json(state.set_strategy_lifecycle_status(
                str(payload.get("deploymentId", "")), str(payload.get("action", "")),
                expected_revision=payload.get("expectedRevision"),
                account_binding=payload.get("accountBinding"),
                source_hash=payload.get("sourceHash"),
                strategy_instance_id=payload.get("strategyInstanceId"),
            ))
            return
        if parsed.path == "/api/watchdog":
            self.send_json(state.run_watchdog())
            return
        if parsed.path == "/api/incidents/transition":
            self.send_json(
                state.transition_operational_incident(
                    payload.get("incident_id", ""),
                    payload.get("action", ""),
                    payload.get("note", ""),
                )
            )
            return
        if parsed.path == "/api/notification-center/state":
            from .notification_storage import write_state

            try:
                write_state(NOTIFICATION_STATE_FILE, payload.get("state"))
                self.send_json({"ok": True})
            except (OSError, ValueError):
                self.send_json({"ok": False, "reason": "알림 기록을 저장하지 못했습니다."}, status=503)
            return
        if parsed.path == "/api/ui-settings":
            self.send_json({"ok": True, "settings": write_ui_settings(payload)})
            return
        if parsed.path == "/api/search-presets":
            try:
                if "removeIds" in payload:
                    self.send_json(remove_strategy_search_presets(payload))
                elif "upsertPreset" in payload:
                    self.send_json(upsert_strategy_search_preset(payload))
                else:
                    self.send_json(write_strategy_search_presets(payload))
            except ValueError as exc:
                self.send_json({"ok": False, "error": str(exc)})
            except (OSError, TossCoordinationError):
                self.send_json({"ok": False, "error": "저장 검색 파일을 갱신하지 못했습니다. 잠시 후 다시 시도하세요."})
            return
        if parsed.path == "/api/artifact-metadata":
            artifact_id = str(payload.get("artifactId") or "").strip()
            changes = payload.get("changes") if isinstance(payload.get("changes"), dict) else {}
            if not artifact_id:
                self.send_json({"ok": False, "error": "artifactId가 필요합니다."})
                return
            entry = ArtifactMetadataStore().update(
                artifact_id,
                payload.get("artifactType") or "strategy",
                favorite=changes.get("favorite") if "favorite" in changes else None,
                tags=changes.get("tags") if "tags" in changes else None,
                note=changes.get("note") if "note" in changes else None,
                mark_used=changes.get("markUsed") is True,
                mark_promoted=changes.get("markPromoted") is True,
            )
            self.send_json({"ok": True, "entry": entry, "document": ArtifactMetadataStore().read()})
            return
        if parsed.path == "/api/env-settings":
            if requests_real_order_enable(payload) and payload.get("confirmed") is not True:
                self.send_json(
                    {
                        "ok": False,
                        "reason": "실전 주문 라우트 활성화는 명시 확인이 필요합니다.",
                        "settings": env_settings.env_settings_snapshot(),
                        "snapshot": state.snapshot(),
                    }
                )
                return
            values = payload.get("values", {}) if isinstance(payload.get("values"), dict) else payload
            self.send_json(toss_cash_operation().save_settings(values, lambda: state.save_environment_settings(
                values, confirmed=payload.get("confirmed") is True,
                safety_confirmation=dict(payload["safety_confirmation"]) if isinstance(payload.get("safety_confirmation"), dict) else None,
            )))
            return
        self.send_error(404, "Unknown API endpoint")

    @staticmethod
    def _runtime_start_response(payload):
        # A diagnostic note must still match the exact current selection.
        if "marketGapPreparationId" in payload:
            selection = {key: str(payload.get(key) or "") for key in (
                "profile_id", "mode", "portfolio_id", "deployment_id", "strategy_id")}
            if not state.public_market_gap_start_note_current(payload["marketGapPreparationId"], selection):
                return {"ok": False, "reason": "선택한 구성의 체결 공백 점검이 변경됐거나 오래됐습니다. 다시 점검해 주세요.",
                        "runtimeStarted": False, "brokerSubmissionPerformed": False}
        requested_purpose = str(payload.get("execution_purpose") or payload.get("executionPurpose") or "").strip().upper()
        if requested_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
            return {"ok": False, "reason": "FUNCTIONAL_TEST runtime은 /api/functional-test/start 전용 2단계 확인 경로만 사용할 수 있습니다.",
                    "runtimeStarted": False, "brokerSubmissionPerformed": False}
        context = payload.get("functional_test_context")
        if not isinstance(context, dict):
            context = payload.get("functionalTestContext")
        confirmation = payload.get("safety_confirmation")
        return state.start_continuous_runtime(
            str(payload.get("profile_id", "stock")), str(payload.get("mode", "MONITOR")),
            str(payload.get("portfolio_id", "")), str(payload.get("deployment_id", "")),
            str(payload.get("strategy_id", "")), requested_purpose,
            dict(context) if isinstance(context, dict) else None,
            safety_confirmation=dict(confirmation) if isinstance(confirmation, dict) else None,
        )

    def _dispatch_runtime_action(self, parsed, payload, perform):
        headers = getattr(self, "headers", None)
        request_ids = headers.get_all(REQUEST_ID_HEADER, []) if headers is not None else []
        if not request_ids:
            self.send_json(perform())
            return
        receipts = RuntimeActionReceipts(SETTINGS_DIR / "runtime-action-receipts-v1.sqlite3")
        try:
            if len(request_ids) != 1 or self.path != parsed.path:
                raise RuntimeActionReceiptError("EXACT_RUNTIME_REQUEST_ID_REQUIRED")
            request_id = exact_runtime_request_id(request_ids[0])
            scope = runtime_action_scope(parsed.path.rsplit("/", 1)[1], payload)
            claimed, receipt = receipts.claim(request_id, scope)
        except RuntimeActionReceiptError as exc:
            status = 409 if str(exc) == "RUNTIME_ACTION_RECEIPT_SCOPE_MISMATCH" else 400
            self.send_json({"ok": False, "reasonCode": str(exc)}, status=status)
            return
        except (OSError, sqlite3.Error, ValueError):
            self.send_json({"ok": False, "reasonCode": "RUNTIME_ACTION_RECEIPTS_UNAVAILABLE"}, status=503)
            return
        if not claimed:
            self.send_json({"ok": False, "reasonCode": "RUNTIME_ACTION_RECEIPT_ALREADY_EXISTS", "receipt": receipt}, status=409)
            return
        try:
            result = perform()
        except Exception:
            result = {"ok": False, "reasonCode": "RUNTIME_ACTION_RESULT_UNCONFIRMED"}
            try:
                receipts.complete(request_id, None)
            except (OSError, sqlite3.Error, RuntimeActionReceiptError):
                pass  # The earlier claim is still visible and cannot be reused.
            self.send_json(result, status=503)
            return
        try:
            receipts.complete(request_id, result)
        except (OSError, sqlite3.Error, RuntimeActionReceiptError):
            # A missing receipt does not undo or authorize redoing the existing operation.
            result = {**result, "receiptStatus": "UNKNOWN"} if isinstance(result, dict) else result
        self.send_json(result)

    def _respond_runtime_action_receipt(self, parsed):
        query = parse_qs(parsed.query, keep_blank_values=True)
        try:
            ids = query.get("requestId", [])
            if set(query) != {"requestId"} or len(ids) != 1:
                raise RuntimeActionReceiptError("EXACT_RUNTIME_REQUEST_ID_REQUIRED")
            request_id = exact_runtime_request_id(ids[0])
            receipt = RuntimeActionReceipts(SETTINGS_DIR / "runtime-action-receipts-v1.sqlite3").lookup(request_id)
        except RuntimeActionReceiptError as exc:
            self.send_json({"ok": False, "reasonCode": str(exc)}, status=400)
        except (OSError, sqlite3.Error, ValueError):
            self.send_json({"ok": False, "reasonCode": "RUNTIME_ACTION_RECEIPTS_UNAVAILABLE"}, status=503)
        else:
            if receipt is None:
                self.send_json({"ok": False, "reasonCode": "RUNTIME_ACTION_RECEIPT_NOT_FOUND"}, status=404)
                return
            self.send_json({"ok": True, "receipt": receipt})

    def do_OPTIONS(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path in _FUNCTIONAL_STATUS_PATHS | _FUNCTIONAL_MUTATION_PATHS:
            self._send_functional_http_denial(
                "functional HTTP CORS/preflight is forbidden"
            )
            return
        self.send_error(404, "Unknown API endpoint")

    def _functional_http_authority(self) -> FunctionalHttpSessionAuthority:
        authority = getattr(
            getattr(self, "server", None),
            "functional_http_session_authority",
            None,
        )
        if not isinstance(authority, FunctionalHttpSessionAuthority):
            raise FunctionalHttpSessionError(
                "trusted functional HTTP session is unavailable"
            )
        return authority

    def _handle_native_bootstrap(self, parsed: object) -> None:
        authority = self._functional_http_authority()
        query = str(getattr(parsed, "query", "") or "")
        expected_query = f"nonce={authority.bootstrap_nonce}"
        host_headers = list(self.headers.get_all("Host") or [])
        accepted = (
            query == expected_query
            and len(host_headers) == 1
            and authority.consume_native_bootstrap(
                nonce=query[len("nonce="):],
                host_header=host_headers[0],
                peer_host=(self.client_address or ("", 0))[0],
            )
        )
        if not accepted:
            self._send_functional_http_denial(
                "native functional HTTP bootstrap is invalid or consumed"
            )
            return
        self.send_response(303)
        self.send_header("Location", "/")
        self.send_header("Set-Cookie", authority.set_cookie_header)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Pragma", "no-cache")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _respond_live_data_maintenance(self, action: str, payload: dict) -> None:
        from trading_runtime.workspace_maintenance import WorkspaceMaintenanceError

        try:
            self.send_json({"ok": True, **state.live_data_maintenance(action, payload)})
        except WorkspaceMaintenanceError as error:
            self.send_json({"ok": False, "reason": str(error), "reasonCode": error.code}, status=409)
        except (OSError, ValueError) as error:
            self.send_json({"ok": False, "reason": str(error)}, status=400)

    def _authorize_functional_http(self, *, require_origin: bool) -> bool:
        try:
            authority = self._functional_http_authority()
            authority.assert_request(
                headers=self.headers,
                peer_host=(self.client_address or ("", 0))[0],
                require_origin=require_origin,
            )
        except (FunctionalHttpSessionError, AttributeError, TypeError, ValueError) as exc:
            self._send_functional_http_denial(str(exc))
            return False
        return True

    def _send_functional_http_denial(self, reason: str) -> None:
        body = json.dumps(
            {
                "ok": False,
                "reason": "trusted-app-session-required",
                "detail": str(reason or "functional HTTP request denied")[:240],
                "brokerSubmissionPerformed": False,
            },
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        self.send_response(403)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return

    def _shared_order_control(self, parsed, *, payload=None) -> None:
        try:
            if parsed.query:
                raise CoordinationError("COORDINATION_EXACT_CONTROL_REQUIRED")
            coordinator = OrderCoordinator()
            if payload is None:
                result = {"status": coordinator.get_order_halt()}
            else:
                body = payload
                if parsed.path == "/api/shared-order-reconciliation" and body == {"confirm": "reconcile"}:
                    from .order_coordination import LiveOrderCoordination
                    result = LiveOrderCoordination(coordinator).observe_interrupted_orders()
                elif parsed.path == "/api/shared-order-halt" and isinstance(body, dict):
                    if set(body) == {"halted"} and body["halted"] is True:
                        status = coordinator.set_order_halt(halted=True, actor="live_trader")
                    elif (set(body) == {"halted", "expectedRevision", "bothEnginesPaused"}
                            and body["halted"] is False and body["bothEnginesPaused"] is True
                            and type(body["expectedRevision"]) is int):
                        status = coordinator.set_order_halt(
                            halted=False, actor="live_trader", expected_revision=body["expectedRevision"]
                        )
                    else:
                        raise CoordinationError("COORDINATION_EXACT_CONTROL_REQUIRED")
                    result = {"status": status}
                else:
                    raise CoordinationError("COORDINATION_EXACT_CONTROL_REQUIRED")
            self.send_json({"ok": True, **result})
        except CoordinationError as exc:
            self.send_json({"ok": False, "reasonCode": exc.code})
        except (OSError, UnicodeError, sqlite3.Error):
            self.send_json({"ok": False, "reasonCode": "COORDINATION_ORDER_CONTROL_UNAVAILABLE"})

    def _order_diagnostic_response(self, payload, *, create):
        reports = state.ORDER_DIAGNOSTICS
        if reports is None:
            self.send_json({"ok": False, "reason": "주문 대조 기능이 준비되지 않았습니다."}, status=503)
            return
        self.send_json(reports.request(payload, create=create))

    def send_json(self, payload: dict[str, object], *, status: int = 200) -> None:
        body = json.dumps(json_safe_value(payload), ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_json(self) -> dict[str, object]:
        shared_control = urlparse(self.path).path in {"/api/shared-order-halt", "/api/shared-order-reconciliation"}
        maintenance = urlparse(self.path).path.startswith("/api/data-maintenance/")
        return read_mutation_object(self.headers, self.rfile,
                                    maximum_bytes=512 if shared_control or maintenance else 4 * 1024 * 1024)

    def serve_static(self, path: str) -> None:
        if path in {"", "/"}:
            path = "/index.html"
        target = (DIST / path.lstrip("/")).resolve()
        if not str(target).startswith(str(DIST.resolve())):
            self.send_error(403)
            return
        if not target.exists() or target.is_dir():
            target = DIST / "index.html"
        if not target.exists():
            self.send_setup_page()
            return
        content = target.read_bytes()
        content_type = mimetypes.guess_type(str(target))[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(content)

    def send_setup_page(self) -> None:
        body = (
            "<!doctype html><meta charset='utf-8'><title>Live Trader</title>"
            "<body style='font-family:Segoe UI,sans-serif;background:#0b0d10;color:#f3f4f6;padding:32px'>"
            "<h1>Live Trader build is missing</h1>"
            "<p>Run <code>npm install</code> and <code>npm run build</code>, then start the desktop app again.</p>"
            "</body>"
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


def _assert_application_instance_lease_held() -> None:
    """Reject embedded/standalone production servers without the app lease."""

    from .process_safety import (  # pylint: disable=import-outside-toplevel
        live_trader_instance_lease_status,
    )

    status = live_trader_instance_lease_status()
    if status.get("acquired") is not True:
        raise RuntimeError(
            "Live Trader application-instance lease is not held by this process"
        )


def prepare_server_state() -> None:
    # A hard-killed or crashed background monitor cannot execute its finally
    # block. Reconcile the persisted lease before the desktop/API reports any
    # previous RUNNING state.
    from .daemon import read_daemon_status  # pylint: disable=import-outside-toplevel

    _assert_application_instance_lease_held()
    from .data_maintenance import workspace

    workspace(state.APP_DATA_ROOT).reconcile_interrupted()
    state.disarm_real_orders_for_process_start(persist=True)
    read_daemon_status(persist=True)
    state.restore_runtime_from_checkpoint()
    # The shared crypto coordinator must audit any crash-left owner before
    # Kill recovery or either broker singleton can expose a cleanup/dispatch
    # reader.  A persisted Kill then revokes this global entry first.
    state.prepare_crypto_first_live_coordinator_state()
    state.recover_durable_emergency_stop()
    state.prepare_upbit_functional_backend_state()
    state.prepare_binance_spot_functional_backend_state()
    from .order_diagnostics import DiagnosticReports

    if state.ORDER_DIAGNOSTICS is None:
        state.ORDER_DIAGNOSTICS = DiagnosticReports(
            state.PROGRAM_LEDGER, state.STATE, state.ACCOUNT_OBSERVATION_LOCK
        )


def bind_server(host: str, port: int) -> ThreadingHTTPServer:
    normalized_host = normalize_loopback_bind_host(host)
    _assert_application_instance_lease_held()
    server_type: type[ThreadingHTTPServer] = ThreadingHTTPServer
    if normalized_host == "::1":
        class _IPv6LoopbackThreadingHTTPServer(ThreadingHTTPServer):
            address_family = socket.AF_INET6

        server_type = _IPv6LoopbackThreadingHTTPServer
    server = bind_browser_server(
        lambda candidate: server_type((normalized_host, candidate), LiveTraderHandler), port
    )
    try:
        bound_host, bound_port = server.server_address[:2]
        server.functional_http_session_authority = (  # type: ignore[attr-defined]
            FunctionalHttpSessionAuthority.mint(host=bound_host, port=bound_port)
        )
    except BaseException:
        server.server_close()
        raise
    return server


def create_server(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    prepare_server_state()
    return bind_server(host, port)


def is_recoverable_bind_error(exc: OSError) -> bool:
    """Return whether the desktop can safely retry on an OS-assigned port."""
    return getattr(exc, "winerror", None) in {10013, 10048} or exc.errno in {
        errno.EACCES,
        errno.EADDRINUSE,
    }


def create_desktop_server(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    """Bind the preferred desktop port, falling back when Windows blocks it."""
    prepare_server_state()
    try:
        return bind_server(host, port)
    except OSError as exc:
        if port == 0 or not is_recoverable_bind_error(exc):
            raise
        return bind_server(host, 0)


def watchdog_worker(interval_seconds: float = 15.0) -> None:
    while True:
        try:
            state.run_watchdog(include_snapshot=False)
        except Exception as exc:  # pragma: no cover - defensive desktop loop
            state.append_audit("danger", "Watchdog 오류", f"백그라운드 Watchdog 실행 실패: {exc}")
        time.sleep(max(5.0, interval_seconds))


def start_watchdog_thread() -> threading.Thread:
    thread = threading.Thread(target=watchdog_worker, daemon=True)
    thread.start()
    return thread


def start_in_thread(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> tuple[ThreadingHTTPServer, str]:
    server = create_desktop_server(host, port)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    start_watchdog_thread()
    authority = getattr(server, "functional_http_session_authority", None)
    if not isinstance(authority, FunctionalHttpSessionAuthority):
        raise RuntimeError("trusted functional HTTP session is unavailable")
    return server, authority.expected_origin


def main() -> None:
    from .process_safety import hold_live_trader_instance_lease

    instance = hold_live_trader_instance_lease()
    if instance.get("acquired") is not True:
        raise SystemExit(
            "Live Trader server 단일 인스턴스 잠금 실패: "
            + str(instance.get("reason") or "unknown")
        )
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", default=DEFAULT_PORT, type=int)
    args = parser.parse_args()
    server = create_server(args.host, args.port)
    start_watchdog_thread()
    authority = getattr(server, "functional_http_session_authority", None)
    origin = (
        authority.expected_origin
        if isinstance(authority, FunctionalHttpSessionAuthority)
        else "unavailable"
    )
    print(f"Live Trader server listening on {origin}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
