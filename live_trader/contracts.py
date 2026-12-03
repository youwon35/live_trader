from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _ensure_shared_runtime_path() -> None:
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "packages" / "trading_runtime"
        if candidate.exists():
            path = str(candidate)
            if path not in sys.path:
                sys.path.insert(0, path)
            return


_ensure_shared_runtime_path()

from trading_runtime.artifact_governance import (  # noqa: E402
    DeploymentStore,
    EvidenceStore,
    artifact_reference,
    verify_portfolio_artifact,
    verify_strategy_artifact,
)
from trading_runtime.paper_live_contract import (  # noqa: E402
    PAPER_LIVE_QUALIFICATION_SCHEMA_VERSION,
    validate_paper_live_evidence,
)
from trading_runtime.lifecycle import (  # noqa: E402
    ACTIVE_REVALIDATION_STAGES,
    LIFECYCLE_LABELS,
    lifecycle_at_least,
    lifecycle_rank,
    normalize_lifecycle_status,
    resolve_artifact_lifecycle,
)
from trading_runtime.professional_flow import validate_lineage_manifest  # noqa: E402
from trading_runtime.exposure_contract import exposure_contract_from_artifact  # noqa: E402
from trading_runtime.provider_reconciliation import (  # noqa: E402
    provider_reconciliation_from_artifact,
    provider_reconciliation_live_ready,
)
from trading_runtime.futures_execution_policy import (  # noqa: E402
    futures_execution_policy_from_artifact,
)
from trading_runtime.artifact_paths import (  # noqa: E402
    artifact_read_roots,
    migrate_artifact_tree,
    shared_artifact_root,
)


ARTIFACT_SCHEMA_VERSION = "strategy-artifact-v2"
SHARED_STRATEGY_SCHEMA_VERSION = "market-strategy-v1"
TRADER_STRATEGY_CONTRACT_VERSION = "trader-strategy-contract-v2"
UI_DEMO_ARTIFACT_ORIGIN = "live-trader-ui-demo"


PLUGIN_ALIASES = {
    "ma-cross": "moving_average_cross",
    "moving-average-cross": "moving_average_cross",
    "rsi-revert": "rsi_revert",
    "custom-draft": "strategy_builder_custom",
    "strategy-builder-custom": "strategy_builder_custom",
}

PLUGIN_LABELS = {
    "moving_average_cross": "Backtester Moving Average Cross",
    "rsi_revert": "Backtester RSI Revert",
    "breakout": "Backtester Breakout",
    "strategy_builder_custom": "Backtester Strategy Builder Custom",
    "threshold_momentum": "Threshold Momentum",
}


def resolve_trading_system_root() -> Path:
    configured = os.getenv("TRADING_SYSTEM_ROOT", "").strip()
    candidates: list[Path] = []
    if configured:
        candidates.append(Path(os.path.expandvars(configured)).expanduser())
    if getattr(sys, "frozen", False):
        executable = Path(sys.executable).resolve()
        candidates.extend(executable.parents)
    source_path = Path(__file__).resolve()
    candidates.extend(source_path.parents)
    candidates.extend(Path.cwd().resolve().parents)
    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate).lower()
        if key in seen:
            continue
        seen.add(key)
        if (candidate / "packages" / "strategy-core").is_dir():
            return candidate
    return source_path.parents[3]


TRADING_SYSTEM_ROOT = resolve_trading_system_root()
LEGACY_STRATEGY_ARTIFACT_DIR = TRADING_SYSTEM_ROOT / "packages" / "strategy-core"
PRIMARY_STRATEGY_ARTIFACT_DIR = shared_artifact_root()
_ARTIFACT_MIGRATION_LOCK = threading.Lock()
_ARTIFACT_MIGRATION_KEY = ""
IGNORED_STRATEGY_FILE_NAMES = {
    "package.json",
    "package-lock.json",
    "strategy-registry.json",
    "promotion-log.jsonl",
}
IGNORED_PORTFOLIO_FILE_NAMES = {
    "package.json",
    "package-lock.json",
    "portfolio-registry.json",
}
NON_BLOCKING_CAPABILITY_REASONS = {"live-activation-required"}


def _dict_value(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _dataset_lineage_snapshot(
    backtest_lineage: dict[str, Any],
    *,
    dataset: dict[str, Any],
    data_artifact: dict[str, Any],
    artifact: dict[str, Any],
) -> dict[str, Any]:
    """Validate and preserve the immutable dataset parent of a backtest.

    A hash-shaped string alone is not provenance.  New professional backtest
    manifests must point to a tracked Stock Data Scraper revision and bind the
    parent content hash to that exact revision identifier.
    """

    parent = _dict_value(backtest_lineage.get("parent"))
    schema_version = str(parent.get("schemaVersion") or "")
    dataset_id = str(parent.get("datasetId") or "")
    lineage_run_id = str(parent.get("lineageRunId") or "")
    source_stage = str(parent.get("sourceStage") or "")
    stage_revision_id = str(parent.get("stageRevisionId") or "")
    transformation_id = str(parent.get("transformationId") or "")
    content_hash = str(parent.get("contentHash") or "")
    dependencies = (
        [
            str(item)
            for item in parent.get("dependencyStageRevisionIds") or []
            if str(item)
        ]
        if isinstance(parent.get("dependencyStageRevisionIds"), list)
        else []
    )
    issues: list[str] = []
    if schema_version != "dataset-lineage-v1":
        issues.append("dataset-schema-version-invalid")
    if parent.get("tracked") is not True:
        issues.append("dataset-tracked-not-true")
    if not dataset_id:
        issues.append("dataset-id-missing")
    if not lineage_run_id:
        issues.append("dataset-lineage-run-id-missing")
    if not source_stage:
        issues.append("dataset-source-stage-missing")
    if not stage_revision_id:
        issues.append("dataset-stage-revision-id-missing")
    if not transformation_id:
        issues.append("dataset-transformation-id-missing")
    if not content_hash or content_hash != stage_revision_id:
        issues.append("dataset-content-hash-stage-revision-mismatch")
    return {
        "valid": not issues,
        "legacy": not bool(backtest_lineage),
        "issues": issues,
        "schemaVersion": schema_version,
        "tracked": parent.get("tracked") is True,
        "contentHash": content_hash,
        "producer": str(
            parent.get("producer")
            or dataset.get("provider")
            or artifact.get("datasetProvider")
            or ""
        ),
        "datasetId": dataset_id,
        "lineageRunId": lineage_run_id,
        "sourceStage": source_stage,
        "stageRevisionId": stage_revision_id,
        "parentStageRevisionId": str(
            parent.get("parentStageRevisionId") or ""
        ),
        "dependencyStageRevisionIds": dependencies,
        "rawContentSha256": str(parent.get("rawContentSha256") or ""),
        "rawMetadataSha256": str(parent.get("rawMetadataSha256") or ""),
        "transformationId": transformation_id,
        "datasetVersionId": str(
            parent.get("datasetVersionId")
            or _dict_value(data_artifact.get("version")).get("id")
            or ""
        ),
        "parent": parent,
    }


def _status_pass(value: Any) -> bool:
    return str(value or "").strip().lower() in {"pass", "passed", "ok", "success"}


def _is_ui_demo_artifact(artifact: dict[str, Any]) -> bool:
    source_markers = {
        str(artifact.get("artifact_origin") or "").strip().lower(),
        str(artifact.get("source_path") or "").strip().lower(),
        str(artifact.get("artifact_source_path") or "").strip().lower(),
    }
    return (
        artifact.get("ui_demo_only") is True
        or artifact.get("sample") is True
        or UI_DEMO_ARTIFACT_ORIGIN in source_markers
        or "sample" in source_markers
    )


def _evidence_passed(evidence: dict[str, Any], key: str) -> bool:
    item = evidence.get(key)
    if not isinstance(item, dict):
        return False
    return item.get("passed") is True or _status_pass(item.get("status"))


def _artifact_capabilities(
    artifact: dict[str, Any],
    permissions: dict[str, Any],
    lifecycle_status: str,
    final_test_status: str,
) -> dict[str, Any]:
    evidence = _dict_value(artifact.get("evidence"))
    fail_reasons = _reason_list(permissions.get("fail_reasons") or artifact.get("fail_reasons"))
    blocking_failures = [reason for reason in fail_reasons if str(reason) not in NON_BLOCKING_CAPABILITY_REASONS]
    final_test = _dict_value(artifact.get("finalTest") or artifact.get("final_test"))
    final_passed = (
        _status_pass(final_test_status)
        or _status_pass(final_test.get("status"))
        or _evidence_passed(evidence, "finalTest")
    )
    paper_verified = (
        permissions.get("paper_trader_verified") is True
        or artifact.get("paper_trader_verified") is True
        or _evidence_passed(evidence, "paper")
        or lifecycle_at_least(lifecycle_status, "papered")
    )
    live_small_verified = _evidence_passed(evidence, "liveSmall") or lifecycle_at_least(lifecycle_status, "live")
    paused_or_retired = lifecycle_status in {"paused", "retired"}
    quality_ok = not blocking_failures
    live_small_eligible = (
        not paused_or_retired
        and final_passed
        and paper_verified
        and quality_ok
        and lifecycle_at_least(lifecycle_status, "before-live-small")
    )
    live_eligible = (
        not paused_or_retired
        and final_passed
        and paper_verified
        and live_small_verified
        and quality_ok
        and lifecycle_at_least(lifecycle_status, "live")
    )
    return {
        "schemaVersion": "strategy-capabilities-v1",
        "lifecycleStatus": lifecycle_status,
        "finalTestPassed": final_passed,
        "paperTraderVerified": paper_verified,
        "liveSmallVerified": live_small_verified,
        "traderExportAllowed": final_passed and quality_ok and lifecycle_at_least(lifecycle_status, "before-shadow"),
        "liveSmallEligible": live_small_eligible,
        "liveEligible": live_eligible,
        "canSubmitOrder": False,
        "failReasons": fail_reasons,
        "blockingFailReasons": blocking_failures,
    }


def _normalize_plugin_id(plugin_id: Any) -> str:
    text = str(plugin_id or "").strip()
    return PLUGIN_ALIASES.get(text, text or "unknown")


def _custom_definition_from_artifact(artifact: dict[str, Any], strategy_contract: dict[str, Any]) -> dict[str, Any]:
    parameters = _dict_value(artifact.get("parameters"))
    settings = _dict_value(artifact.get("settings"))
    for candidate in (
        artifact.get("customStrategyDefinition"),
        artifact.get("custom_strategy_definition"),
        parameters.get("customStrategyDefinition"),
        parameters.get("custom_strategy_definition"),
        settings.get("customStrategyDefinition"),
        settings.get("custom_strategy_definition"),
        strategy_contract.get("customStrategyDefinition"),
        strategy_contract.get("custom_strategy_definition"),
    ):
        if isinstance(candidate, dict):
            return candidate
    return {}


def can_trader_use_artifact(artifact: dict[str, Any]) -> bool:
    permissions = _dict_value(artifact.get("permissions"))
    return permissions.get("trader_export_allowed") is True or artifact.get("trader_export_allowed") is True


def can_live_use_artifact(artifact: dict[str, Any]) -> bool:
    if _is_ui_demo_artifact(artifact):
        return False
    if _dict_value(artifact.get("revalidation")).get("expired") is True or artifact.get("revalidation_expired") is True:
        return False
    capabilities = _dict_value(artifact.get("capabilities"))
    permissions = _dict_value(artifact.get("permissions"))
    return (
        capabilities.get("liveEligible") is True
        or permissions.get("live_eligible") is True
        or permissions.get("live_allowed") is True
        or artifact.get("live_eligible") is True
        or artifact.get("live_allowed") is True
    )


def can_live_small_use_artifact(artifact: dict[str, Any]) -> bool:
    if _is_ui_demo_artifact(artifact):
        return False
    if _dict_value(artifact.get("revalidation")).get("expired") is True or artifact.get("revalidation_expired") is True:
        return False
    capabilities = _dict_value(artifact.get("capabilities"))
    permissions = _dict_value(artifact.get("permissions"))
    return (
        capabilities.get("liveSmallEligible") is True
        or capabilities.get("liveEligible") is True
        or permissions.get("live_small_eligible") is True
        or permissions.get("live_eligible") is True
        or permissions.get("live_allowed") is True
        or artifact.get("live_small_eligible") is True
        or artifact.get("live_eligible") is True
        or artifact.get("live_allowed") is True
    )


def _verification_badge(status: str, label: str, detail: str) -> dict[str, str]:
    return {"status": status, "label": label, "detail": detail}


def _reason_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if value in (None, ""):
        return []
    return [value]


def _safe_int(value: Any, fallback: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return fallback


def _safe_float(value: Any, fallback: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return fallback


def normalize_paper_portfolio_evidence(artifact: dict[str, Any]) -> dict[str, Any]:
    external = _dict_value(artifact.get("_external_paper_evidence"))
    if external:
        strategy_ref = _dict_value(external.get("strategyArtifact"))
        portfolio_ref = _dict_value(external.get("portfolioArtifact"))
        filled_count = _safe_int(external.get("filledCount"))
        rejected_count = _safe_int(external.get("rejectedCount"))
        status = str(external.get("status") or "")
        integrity = _dict_value(external.get("integrity"))
        valid = artifact.get("_external_paper_evidence_valid") is True
        ready = valid and str(external.get("result") or "").upper() == "PASS" and status.lower() == "submitted" and filled_count > 0 and rejected_count == 0
        details = _dict_value(external.get("details"))
        legacy_detail = _dict_value(details.get("portfolioEvidence"))
        return {
            "required": external.get("portfolioRequired") is True,
            "ready": ready,
            "portfolioId": str(portfolio_ref.get("artifactId") or ""),
            "portfolioHash": str(portfolio_ref.get("artifactHash") or ""),
            "strategyArtifactId": str(strategy_ref.get("artifactId") or ""),
            "strategyArtifactHash": str(strategy_ref.get("artifactHash") or ""),
            "deploymentId": str(external.get("deploymentId") or ""),
            "evidenceId": str(external.get("evidenceId") or ""),
            "evidenceHash": str(integrity.get("contentHash") or ""),
            "source": "external",
            "legacy": False,
            "submittedAt": str(external.get("endedAt") or external.get("createdAt") or ""),
            "status": status,
            "orderCount": _safe_int(external.get("orderCount")),
            "filledCount": filled_count,
            "rejectedCount": rejected_count,
            "targetWeight": _safe_float(external.get("targetWeight")),
            "detail": str(legacy_detail.get("detail") or details.get("performanceDetail") or "별도 Paper evidence 파일"),
            "validationIssues": list(artifact.get("_external_paper_evidence_issues") or []),
        }
    evidence = _dict_value(artifact.get("paperPortfolioEvidence") or artifact.get("paper_portfolio_evidence"))
    if not evidence:
        return {"required": False, "ready": True, "detail": "Portfolio paper evidence 없음"}
    return {
        "required": evidence.get("required") is True,
        "ready": evidence.get("ready") is True,
        "portfolioId": str(evidence.get("portfolioId") or evidence.get("portfolio_id") or ""),
        "portfolioName": str(evidence.get("portfolioName") or evidence.get("portfolio_name") or ""),
        "submittedAt": str(evidence.get("submittedAt") or evidence.get("submitted_at") or ""),
        "status": str(evidence.get("status") or ""),
        "orderCount": _safe_int(evidence.get("orderCount") or evidence.get("order_count")),
        "filledCount": _safe_int(evidence.get("filledCount") or evidence.get("filled_count")),
        "rejectedCount": _safe_int(evidence.get("rejectedCount") or evidence.get("rejected_count")),
        "targetWeight": _safe_float(evidence.get("targetWeight") or evidence.get("target_weight")),
        "detail": str(evidence.get("detail") or ""),
        "source": "legacy-embedded",
        "legacy": True,
    }


def _parse_datetime(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def strategy_revalidation_status(artifact: dict[str, Any], *, lifecycle_status: str | None = None, now: datetime | None = None) -> dict[str, Any]:
    revalidation = _dict_value(artifact.get("revalidation"))
    status = normalize_lifecycle_status(
        lifecycle_status
        or _dict_value(artifact.get("lifecycle")).get("status")
        or artifact.get("lifecycleStatus")
        or artifact.get("status")
        or _dict_value(artifact.get("promotion")).get("stage")
        or artifact.get("promotionStage")
    )
    required = bool(revalidation.get("required")) if revalidation else False
    if not revalidation and status in ACTIVE_REVALIDATION_STAGES and (artifact.get("validated_until") or artifact.get("validatedUntil")):
        required = True
    validated_until = str(revalidation.get("validatedUntil") or artifact.get("validated_until") or artifact.get("validatedUntil") or "")
    last_revalidated_at = str(
        revalidation.get("lastRevalidatedAt") or artifact.get("last_revalidated_at") or artifact.get("lastRevalidatedAt") or ""
    )
    expires_at = _parse_datetime(validated_until)
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    expired = bool(required and (expires_at is None or expires_at <= current))
    detail = (
        f"전략 재검증 기한이 만료되었습니다(validated_until={validated_until or 'missing'}). 신규 진입은 차단하고 기존 포지션 관리 주문만 허용합니다."
        if expired
        else f"전략 재검증 유효기간이 남아 있습니다(validated_until={validated_until or 'not-required'})."
    )
    return {
        "schemaVersion": "strategy-revalidation-status-v1",
        "required": required,
        "expired": expired,
        "status": "expired" if expired else "valid" if required else "not-required",
        "validatedUntil": validated_until,
        "lastRevalidatedAt": last_revalidated_at,
        "reason": str(revalidation.get("reason") or artifact.get("revalidation_reason") or ""),
        "detail": detail,
    }


def _backtester_verification_badge(
    permissions: dict[str, Any],
    final_test_status: str,
) -> dict[str, str]:
    fail_reasons = _reason_list(permissions.get("fail_reasons"))
    if permissions.get("trader_export_allowed") is True:
        return _verification_badge("pass", "Backtester 검증", "trader_export_allowed=true artifact입니다.")
    if fail_reasons:
        return _verification_badge("watch", "Backtester 미검증", "; ".join(str(reason) for reason in fail_reasons))
    if final_test_status.lower() in {"pass", "passed", "ok", "success"}:
        return _verification_badge("pass", "Backtester pass", f"final test 상태가 {final_test_status}입니다.")
    if final_test_status.lower() in {"fail", "failed", "error", "blocked"}:
        return _verification_badge("fail", "Backtester fail", f"final test 상태가 {final_test_status}입니다.")
    return _verification_badge("unknown", "Backtester 정보 없음", "artifact에 Backtester 검증 정보가 없습니다.")


def _paper_verification_badge(
    artifact: dict[str, Any],
    permissions: dict[str, Any],
    lifecycle_status: str,
) -> dict[str, str]:
    normalized_status = normalize_lifecycle_status(lifecycle_status)
    paper_verified = (
        permissions.get("paper_trader_verified") is True
        or artifact.get("paper_trader_verified") is True
        or lifecycle_at_least(normalized_status, "papered")
    )
    if paper_verified:
        return _verification_badge("pass", "Paper 검증", f"lifecycle={lifecycle_status or 'paper'}")
    if normalized_status in {"before-shadow", "shadowed"}:
        return _verification_badge("watch", "Shadow 검증 중", "Paper Trader 승급 전 Shadow 검증 단계입니다.")
    return _verification_badge("wait", "Paper 미검증", "Paper Trader 승인/성과 검증 정보가 아직 없습니다.")


def _live_verification_badge(capabilities: dict[str, Any]) -> dict[str, str]:
    if capabilities.get("liveEligible") is True:
        return _verification_badge("pass", "정식 Live 가능", "lifecycle=live와 검증 evidence를 확인했습니다.")
    if capabilities.get("liveSmallEligible") is True:
        return _verification_badge("watch", "Live-Small 가능", "소액 실거래 준비 단계입니다. doctor 통과 후 제한 운용만 허용합니다.")
    fail_reasons = _reason_list(capabilities.get("blockingFailReasons") or capabilities.get("failReasons"))
    detail = "; ".join(str(reason) for reason in fail_reasons) if fail_reasons else "Live-Small/Live eligibility가 없습니다."
    return _verification_badge("fail", "Live 차단", detail)


def _promotion_snapshot(artifact: dict[str, Any], permissions: dict[str, Any], lifecycle_status: str) -> dict[str, Any]:
    promotion = _dict_value(artifact.get("promotion"))
    release = _dict_value(artifact.get("release"))
    stage = normalize_lifecycle_status(
        lifecycle_status
        or promotion.get("stage")
        or artifact.get("promotionStage")
        or release.get("stage")
        or artifact.get("stage")
        or "unknown"
    )
    return {
        "stage": stage or "unknown",
        "stage_label": str(promotion.get("stageLabel") or _promotion_stage_label(stage)),
        "parameter_summary": str(promotion.get("parameterSummary") or artifact.get("parameterSummary") or ""),
        "promoted_at": str(promotion.get("promotedAt") or artifact.get("updatedAt") or artifact.get("createdAt") or ""),
        "promoted_by": str(promotion.get("promotedBy") or artifact.get("savedBy") or ""),
        "history": promotion.get("history") if isinstance(promotion.get("history"), list) else [],
        "paper_eligible": lifecycle_at_least(stage, "before-shadow") or permissions.get("trader_export_allowed") is True,
        "live_candidate": lifecycle_at_least(stage, "before-live-small") or permissions.get("live_small_eligible") is True or permissions.get("live_allowed") is True,
    }


def _release_snapshot(artifact: dict[str, Any]) -> dict[str, Any]:
    release = _dict_value(artifact.get("release"))
    return {
        "release_id": str(release.get("releaseId") or artifact.get("releaseId") or artifact.get("id") or artifact.get("strategy_id") or ""),
        "version_label": str(release.get("versionLabel") or artifact.get("name") or ""),
        "parameter_hash": str(release.get("parameterHash") or ""),
        "validation_hash": str(release.get("validationHash") or ""),
        "immutable": bool(release.get("immutable", bool(release))),
        "source_app": str(release.get("sourceApp") or artifact.get("savedBy") or ""),
    }


def _promotion_stage_label(stage: str) -> str:
    labels = {
        "draft": "Draft",
        "backtested": "Backtested",
        "before-shadow": "Before Shadow",
        "shadowed": "Shadowed",
        "papered": "Papered",
        "before-live-small": "Before Live-Small",
        "live": "Live",
        "paused": "Paused",
        "retired": "Retired",
        "final_tested": "Final Tested",
        "paper_candidate": "Paper Candidate",
        "live_candidate": "Live Candidate",
        "live_canary": "Live Canary",
        "live_active": "Live Active",
        "approved": "Approved",
        "paper": "Paper",
    }
    return labels.get(str(stage or "").lower(), str(stage or "unknown"))


def _env_paths(*keys: str) -> list[Path]:
    paths: list[Path] = []
    for key in keys:
        raw = os.getenv(key, "")
        for part in raw.split(os.pathsep):
            value = part.strip()
            if value:
                paths.append(Path(os.path.expandvars(value)).expanduser())
    return paths


def _dedupe_paths(paths: list[Path]) -> list[Path]:
    seen: set[str] = set()
    output: list[Path] = []
    for path in paths:
        key = str(path).lower()
        if key in seen:
            continue
        seen.add(key)
        output.append(path)
    return output


def strategy_artifact_dirs() -> list[Path]:
    global _ARTIFACT_MIGRATION_KEY

    configured = _env_paths("LIVE_TRADER_STRATEGY_ARTIFACT_DIR", "TRADER_STRATEGY_ARTIFACT_DIR")
    if configured:
        return _dedupe_paths(configured)
    migration_key = (
        f"{LEGACY_STRATEGY_ARTIFACT_DIR.resolve(strict=False)}"
        f"\0{PRIMARY_STRATEGY_ARTIFACT_DIR.resolve(strict=False)}"
    )
    if _ARTIFACT_MIGRATION_KEY != migration_key:
        with _ARTIFACT_MIGRATION_LOCK:
            if _ARTIFACT_MIGRATION_KEY != migration_key:
                try:
                    migrate_artifact_tree(LEGACY_STRATEGY_ARTIFACT_DIR, PRIMARY_STRATEGY_ARTIFACT_DIR)
                except OSError:
                    pass
                # Artifact migration is a startup compatibility step. Re-hashing
                # the entire legacy tree for every strategy normalized into a
                # UI snapshot made a read-only /api/snapshot take several
                # seconds and occasionally exceed the frontend health timeout.
                _ARTIFACT_MIGRATION_KEY = migration_key
    return artifact_read_roots(TRADING_SYSTEM_ROOT)


def strategy_plugin_dirs() -> list[Path]:
    configured = _env_paths("LIVE_TRADER_STRATEGY_PLUGIN_DIR", "TRADER_STRATEGY_PLUGIN_DIR")
    if configured:
        return _dedupe_paths(configured)
    return _dedupe_paths([folder / "plugins" for folder in strategy_artifact_dirs()])


def strategy_plugin_status() -> list[dict[str, Any]]:
    return [
        {
            "folder": str(folder),
            "exists": folder.exists(),
            "count": len([path for path in folder.glob("*.py") if path.is_file() and not path.name.startswith("_")])
            if folder.exists()
            else 0,
        }
        for folder in strategy_plugin_dirs()
    ]


def portfolio_artifact_dirs() -> list[Path]:
    return _dedupe_paths([folder / "portfolios" for folder in strategy_artifact_dirs()])


def _portfolio_artifact_integrity(
    artifact: dict[str, Any],
) -> dict[str, Any]:
    verification_payload = {
        key: value
        for key, value in artifact.items()
        if key not in {"_artifact_integrity", "_source_path"}
    }
    verification = verify_portfolio_artifact(verification_payload)
    return {
        "valid": verification.valid,
        "schemaVersion": verification.schema_version,
        "declaredHash": verification.declared_hash,
        "computedHash": verification.computed_hash,
        "issues": list(verification.issues),
        "requiresRepublication": verification.requires_republication,
    }


def _blocked_portfolio_strategy_identity(
    item: dict[str, Any],
) -> dict[str, Any]:
    """Keep display/matching identity without trusting allocation controls."""

    strategy_id = str(
        item.get("strategyId")
        or item.get("strategy_id")
        or item.get("sourceStrategyId")
        or ""
    )
    instance_id = str(
        item.get("instanceId")
        or item.get("strategyInstanceId")
        or ""
    )
    symbol = str(item.get("symbol") or item.get("qualifiedSymbol") or "")
    identity: dict[str, Any] = {}
    if strategy_id:
        identity["strategyId"] = strategy_id
    if instance_id:
        identity["instanceId"] = instance_id
    if symbol:
        identity["symbol"] = symbol
    return identity


def load_portfolio_artifacts(limit: int | None = None) -> list[dict[str, Any]]:
    effective_limit = None if limit is None else max(0, int(limit))
    if effective_limit == 0:
        return []
    artifacts: list[dict[str, Any]] = []
    seen_payloads: set[str] = set()
    for folder in portfolio_artifact_dirs():
        if not folder.exists():
            continue
        for path in sorted(folder.glob("*.json"), key=lambda item: item.stat().st_mtime, reverse=True):
            if path.name in IGNORED_PORTFOLIO_FILE_NAMES:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            if payload.get("artifactType") != "portfolio" and payload.get("schemaVersion") != "portfolio-artifact-v1":
                continue
            fingerprint = hashlib.sha256(
                json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            if fingerprint in seen_payloads:
                continue
            seen_payloads.add(fingerprint)
            payload["_source_path"] = str(path)
            artifacts.append(normalize_portfolio_artifact(payload))
            if effective_limit is not None and len(artifacts) >= effective_limit:
                return artifacts
    return artifacts


def normalize_portfolio_artifact(artifact: dict[str, Any]) -> dict[str, Any]:
    artifact_lifecycle = resolve_artifact_lifecycle(artifact)
    lifecycle = _dict_value(artifact.get("lifecycle"))
    framework = _dict_value(artifact.get("framework"))
    raw_permissions = _dict_value(artifact.get("permissions"))
    raw_strategy_instances = (
        artifact.get("strategyInstances")
        if isinstance(artifact.get("strategyInstances"), list)
        else []
    )
    raw_target_portfolio = (
        framework.get("targetPortfolio")
        if isinstance(framework.get("targetPortfolio"), list)
        else []
    )
    raw_risk_checks = (
        framework.get("riskChecks")
        if isinstance(framework.get("riskChecks"), list)
        else []
    )
    integrity = _portfolio_artifact_integrity(artifact)
    integrity_valid = integrity.get("valid") is True
    integrity_reasons = [
        f"artifact-integrity:{issue}"
        for issue in integrity.get("issues") or [
            "canonical-verification-failed"
        ]
    ]
    permissions = (
        raw_permissions
        if integrity_valid
        else {
            "paper_export_allowed": False,
            "live_small_allowed": False,
            "live_small_eligible": False,
            "live_allowed": False,
            "live_export_allowed": False,
            "fail_reasons": list(
                dict.fromkeys(
                    [
                        *_reason_list(raw_permissions.get("fail_reasons")),
                        *integrity_reasons,
                    ]
                )
            ),
        }
    )
    if integrity_valid:
        strategy_instances = [
            item for item in raw_strategy_instances if isinstance(item, dict)
        ]
        target_portfolio = [
            item for item in raw_target_portfolio if isinstance(item, dict)
        ]
        risk_checks = [
            item for item in raw_risk_checks if isinstance(item, dict)
        ]
        portfolio_policy = _dict_value(
            artifact.get("portfolioPolicy")
            or _dict_value(artifact.get("evidence")).get("portfolioPolicy")
        )
        advanced_operations = _dict_value(
            artifact.get("advancedOperations")
            or _dict_value(artifact.get("evidence")).get("advancedOperations")
        )
        operational_bundle = _dict_value(
            artifact.get("operationalReadinessBundle")
            or _dict_value(artifact.get("evidence")).get(
                "operationalReadinessBundle"
            )
        )
        risk_policy = _dict_value(
            artifact.get("riskPolicy") or artifact.get("risk_policy")
        )
    else:
        strategy_instances = [
            identity
            for item in raw_strategy_instances
            if isinstance(item, dict)
            and (identity := _blocked_portfolio_strategy_identity(item))
        ]
        target_portfolio = []
        risk_checks = [
            {
                "id": "artifact-integrity",
                "label": "Portfolio artifact integrity",
                "status": "fail",
                "detail": ", ".join(integrity.get("issues") or []),
            }
        ]
        portfolio_policy = {}
        advanced_operations = {}
        operational_bundle = {}
        risk_policy = {}
    lifecycle_status = normalize_lifecycle_status(
        lifecycle.get("status")
        or artifact.get("lifecycleStatus")
        or artifact.get("status")
        or _dict_value(artifact.get("promotion")).get("stage")
        or artifact.get("promotionStage")
        or "draft"
    )
    artifact_id = str(
        artifact.get("id")
        or artifact.get("portfolio_id")
        or artifact.get("_source_path")
        or "portfolio"
    )
    reference_payload = {
        key: value
        for key, value in artifact.items()
        if key not in {"_artifact_integrity", "_source_path"}
    }
    try:
        canonical_reference = artifact_reference(reference_payload)
    except ValueError:
        canonical_reference = {}
    artifact_reference_value = {
        "artifactId": str(
            canonical_reference.get("artifactId") or artifact_id
        ).strip(),
        "artifactHash": str(
            canonical_reference.get("artifactHash")
            or integrity.get("declaredHash")
            or ""
        ).strip().lower(),
        "contentHash": str(
            canonical_reference.get("contentHash") or ""
        ).strip().lower(),
    }
    return {
        "id": artifact_id,
        "name": str(artifact.get("name") or artifact.get("portfolioName") or artifact.get("id") or "Portfolio Artifact"),
        "schema_version": str(artifact.get("schemaVersion") or "portfolio-artifact-v1"),
        "artifact_type": str(artifact.get("artifactType") or "portfolio"),
        "artifactLifecycle": artifact_lifecycle,
        "lifecycle_status": lifecycle_status,
        "lifecycle": {
            "status": lifecycle_status,
            "label": str(lifecycle.get("label") or _promotion_stage_label(lifecycle_status)),
            "history": lifecycle.get("history") if isinstance(lifecycle.get("history"), list) else [],
        },
        "permissions": {
            "paper_export_allowed": permissions.get("paper_export_allowed") is True,
            "live_small_allowed": permissions.get("live_small_allowed") is True or permissions.get("live_small_eligible") is True,
            "live_allowed": permissions.get("live_allowed") is True or permissions.get("live_export_allowed") is True,
            "live_export_allowed": permissions.get("live_export_allowed") is True or permissions.get("live_allowed") is True,
            "fail_reasons": _reason_list(permissions.get("fail_reasons") or artifact.get("fail_reasons")),
        },
        "strategy_instances": strategy_instances,
        "target_portfolio": target_portfolio,
        "risk_policy": risk_policy,
        "risk_checks": risk_checks,
        "portfolio_policy": portfolio_policy,
        "portfolio_policy_hash": str(portfolio_policy.get("policyHash") or ""),
        "advanced_operations": advanced_operations,
        "advanced_operations_hash": str(advanced_operations.get("contentHash") or ""),
        "operational_readiness_bundle": operational_bundle,
        "operational_readiness_hash": str(operational_bundle.get("contentHash") or ""),
        "artifact_integrity": integrity,
        # Keep the canonical reference alongside the normalized portfolio.
        # Live must select the exact deployment-pinned artifact, never merely
        # the newest file that happens to reuse the same Portfolio ID.
        "artifact_reference": artifact_reference_value,
        "live_usable": integrity_valid,
        "source_path": str(artifact.get("_source_path") or ""),
    }


def enrich_strategy_artifact_runtime(
    folder: Path,
    path: Path,
    artifact: dict[str, Any],
    *,
    deployment_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    payload = dict(artifact)
    try:
        reference = artifact_reference(payload)
    except ValueError:
        reference = {"artifactId": "", "artifactHash": ""}
    integrity = verify_strategy_artifact(payload)
    payload["_artifact_integrity"] = {
        "valid": integrity.valid,
        "schemaVersion": integrity.schema_version,
        "declaredHash": integrity.declared_hash,
        "computedHash": integrity.computed_hash,
        "issues": list(integrity.issues),
        "requiresRepublication": integrity.requires_republication,
    }
    payload["_artifact_reference"] = dict(reference)
    deployments = [
        item
        for item in (DeploymentStore(folder).list() if deployment_rows is None else deployment_rows)
        if _dict_value(item.get("strategyArtifact")).get("artifactId") == reference.get("artifactId")
        and _dict_value(item.get("strategyArtifact")).get("artifactHash") == reference.get("artifactHash")
        and str(item.get("environment") or "").strip().upper()
        in {"LIVE", "SMALL_LIVE", "FULL_LIVE"}
        and not (item.get("lifecycle") == "retired" and _dict_value(item.get("permissions")).get("supersededByDeploymentId"))
    ]
    deployment = deployments[0] if deployments else {}
    if deployment:
        payload["_deployment"] = deployment
    portfolio_ref = _dict_value(deployment.get("portfolioArtifact"))
    from .direct_strategy import assess
    direct = assess(folder, {key: value for key, value in payload.items() if key not in {"_artifact_integrity", "_artifact_reference", "_deployment"}}, deployment)
    payload["_direct_execution"] = direct
    qualification = ({"required": False, "ready": False, "issues": [], "detail": "Paper simulation is optional"}
        if direct.get("required") else load_pinned_paper_live_qualification(
            folder, payload, deployment, strategy_reference=reference, portfolio_reference=portfolio_ref))
    payload["_paper_live_qualification_required"] = not direct.get("required", False)
    payload["_paper_live_qualification"] = qualification
    evidence_payload = qualification.get("evidencePayload")
    if isinstance(evidence_payload, dict):
        payload["_external_paper_evidence"] = evidence_payload
        payload["_external_paper_evidence_valid"] = qualification.get("ready") is True
        payload["_external_paper_evidence_issues"] = list(
            qualification.get("issues") or []
        )
    payload["_source_path"] = str(path)
    return payload


def load_pinned_paper_live_qualification(
    folder: Path,
    artifact: dict[str, Any],
    deployment: dict[str, Any],
    *,
    permissions: dict[str, Any] | None = None,
    strategy_reference: dict[str, Any] | None = None,
    portfolio_reference: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load only the exact Paper evidence pinned by Live deployment policy.

    An evidence file being newer, having the same Strategy ID, or merely
    passing the legacy evidence envelope is never enough.  The deployment
    must name the outer evidence-envelope hash, the inner EvidenceBundle hash,
    and the final binding hash.  Artifact permissions are never authority.
    """

    live_deployment_id = str(deployment.get("deploymentId") or "").strip()
    live_environment = str(deployment.get("environment") or "").strip().upper()
    deployment_permissions = deployment.get("permissions")
    if (
        not live_deployment_id
        or live_environment not in {"LIVE", "SMALL_LIVE", "FULL_LIVE"}
    ):
        return {
            "ready": False,
            "required": True,
            "schemaVersion": PAPER_LIVE_QUALIFICATION_SCHEMA_VERSION,
            "evidenceId": "",
            "evidenceHash": "",
            "evidenceBundleHash": "",
            "bindingHash": "",
            "issues": ["paper-live-live-environment-deployment-required"],
        }
    if not isinstance(deployment_permissions, dict):
        return {
            "ready": False,
            "required": True,
            "schemaVersion": PAPER_LIVE_QUALIFICATION_SCHEMA_VERSION,
            "evidenceId": "",
            "evidenceHash": "",
            "evidenceBundleHash": "",
            "bindingHash": "",
            "issues": ["paper-live-deployment-permissions-required"],
        }
    # The optional argument is retained for call compatibility, but it cannot
    # override authority. Even resume must use pins present on the persisted
    # Live Deployment itself; caller- or Artifact-supplied permissions are not
    # trusted.
    _ = permissions
    permission_source = deployment_permissions
    evidence_id = str(permission_source.get("paperEvidenceId") or "").strip()
    evidence_hash = str(permission_source.get("paperEvidenceHash") or "").strip().lower()
    evidence_bundle_hash = str(
        permission_source.get("paperEvidenceBundleHash") or ""
    ).strip().lower()
    binding_hash = str(
        permission_source.get("paperFinalBindingHash") or ""
    ).strip().lower()
    paper_governance_deployment_id = str(
        permission_source.get("paperGovernanceDeploymentId") or ""
    ).strip()
    strategy_instance_id = str(
        permission_source.get("paperStrategyInstanceId") or ""
    ).strip()
    deployment_strategy_ref = _dict_value(deployment.get("strategyArtifact"))
    portfolio_ref = _dict_value(deployment.get("portfolioArtifact"))
    portfolio_id = str(portfolio_ref.get("artifactId") or "").strip()
    portfolio_hash = str(portfolio_ref.get("artifactHash") or "").strip().lower()
    portfolio_required = bool(portfolio_id or portfolio_hash)
    portfolio_instance_id = str(
        permission_source.get("paperPortfolioInstanceId") or ""
    ).strip()
    missing = [
        key
        for key, value in (
            ("paperEvidenceId", evidence_id),
            ("paperEvidenceHash", evidence_hash),
            ("paperEvidenceBundleHash", evidence_bundle_hash),
            ("paperFinalBindingHash", binding_hash),
            ("paperGovernanceDeploymentId", paper_governance_deployment_id),
            ("paperStrategyInstanceId", strategy_instance_id),
            (
                "paperPortfolioInstanceId",
                portfolio_instance_id if portfolio_required else True,
            ),
        )
        if not value
    ]
    base = {
        "ready": False,
        "required": True,
        "schemaVersion": PAPER_LIVE_QUALIFICATION_SCHEMA_VERSION,
        "evidenceId": evidence_id,
        "evidenceHash": evidence_hash,
        "evidenceBundleHash": evidence_bundle_hash,
        "bindingHash": binding_hash,
        "issues": [],
    }
    if (
        not str(deployment_strategy_ref.get("artifactId") or "").strip()
        or not str(deployment_strategy_ref.get("artifactHash") or "").strip()
    ):
        base["issues"] = ["paper-live-deployment-strategy-reference-incomplete"]
        return base
    if missing:
        base["issues"] = [
            "paper-live-deployment-pin-missing:" + ",".join(missing)
        ]
        return base
    if portfolio_required and (not portfolio_id or not portfolio_hash):
        base["issues"] = ["paper-live-portfolio-artifact-reference-incomplete"]
        return base
    if not portfolio_required and portfolio_instance_id:
        base["issues"] = ["paper-live-standalone-portfolio-pin-not-empty"]
        return base
    if paper_governance_deployment_id == live_deployment_id:
        base["issues"] = ["paper-live-governance-deployment-not-distinct"]
        return base

    record = EvidenceStore(folder).get_paper(evidence_id)
    if record is None:
        base["issues"] = ["paper-live-pinned-evidence-not-found"]
        return base
    if not record.valid:
        base["issues"] = [
            f"paper-live-artifact-evidence-invalid:{issue}"
            for issue in (record.issues or ("integrity",))
        ]
        base["evidencePayload"] = record.payload
        return base

    current_strategy_ref = strategy_reference
    if not isinstance(current_strategy_ref, dict):
        try:
            current_strategy_ref = artifact_reference(artifact)
        except ValueError:
            current_strategy_ref = {}
    for key in ("artifactId", "artifactHash"):
        if str(current_strategy_ref.get(key) or "") != str(
            deployment_strategy_ref.get(key) or ""
        ):
            base["issues"] = [
                f"paper-live-current-deployment-strategy-{key}-mismatch"
            ]
            return base
    if isinstance(portfolio_reference, dict):
        for key in ("artifactId", "artifactHash"):
            if str(portfolio_reference.get(key) or "") != str(
                portfolio_ref.get(key) or ""
            ):
                base["issues"] = [
                    f"paper-live-current-deployment-portfolio-{key}-mismatch"
                ]
                return base
    validation = validate_paper_live_evidence(
        record.payload,
        expected_evidence_id=evidence_id,
        expected_evidence_hash=evidence_hash,
        expected_evidence_bundle_hash=evidence_bundle_hash,
        expected_binding_hash=binding_hash,
        expected_paper_governance_deployment_id=(
            paper_governance_deployment_id
        ),
        expected_strategy_artifact_id=str(
            deployment_strategy_ref.get("artifactId") or ""
        ),
        expected_strategy_artifact_hash=str(
            deployment_strategy_ref.get("artifactHash") or ""
        ),
        expected_strategy_instance_id=strategy_instance_id,
        expected_portfolio_artifact_id=portfolio_id,
        expected_portfolio_artifact_hash=portfolio_hash,
        expected_portfolio_instance_id=portfolio_instance_id,
        expected_promotion_policy_hash=str(permission_source.get("paperPromotionPolicyHash") or ""),
        expected_portfolio_required=portfolio_required,
    )
    snapshot = validation.snapshot()
    reviewed_profile_id = str(permission_source.get("liveAccountProfileId") or "")
    if reviewed_profile_id:
        from .account_profiles import saved_account_profiles
        matched = [item for item in saved_account_profiles() if item["profileId"] == reviewed_profile_id
            and item["accountFingerprint"] == permission_source.get("liveAccountFingerprint")
            and item["credentialConfigurationHash"] == permission_source.get("liveAccountCredentialConfigurationHash")
            and item["accountBindingId"] == deployment.get("accountId")]
        if len(matched) != 1:
            snapshot["ready"] = False
            snapshot["issues"] = [*snapshot.get("issues", []), "paper-live-reviewed-account-binding-changed"]
    snapshot.update(
        {
            "required": True,
            "evidencePayload": record.payload,
            "evidencePath": str(record.path),
        }
    )
    return snapshot


def load_strategy_artifacts(limit: int | None = None) -> list[dict[str, Any]]:
    effective_limit = None if limit is None else max(0, int(limit))
    if effective_limit == 0:
        return []
    artifacts: list[dict[str, Any]] = []
    seen_payloads: set[str] = set()
    for folder in strategy_artifact_dirs():
        if not folder.exists():
            continue
        # Reuse this folder's deployment projection only within this read.
        # The next load reads it again; artifact/evidence verification below
        # remains fresh for every candidate and every invocation.
        deployment_rows: list[dict[str, Any]] | None = None
        for path in sorted(folder.glob("*.json"), key=lambda item: item.stat().st_mtime, reverse=True):
            if path.name in IGNORED_STRATEGY_FILE_NAMES:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            fingerprint = hashlib.sha256(
                json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            if fingerprint in seen_payloads:
                continue
            seen_payloads.add(fingerprint)
            if deployment_rows is None:
                deployment_rows = DeploymentStore(folder).list()
            try:
                ref = artifact_reference(payload)
            except ValueError:
                ref = {}
            matching = [item for item in deployment_rows if item.get("strategyArtifact") == ref
                and item.get("environment") in {"LIVE", "SMALL_LIVE", "FULL_LIVE"}
                and not (item.get("lifecycle") == "retired" and (item.get("permissions") or {}).get("supersededByDeploymentId"))]
            for selected_deployment in matching or [None]:
                artifacts.append(normalize_strategy_artifact(enrich_strategy_artifact_runtime(
                    folder, path, dict(payload), deployment_rows=[selected_deployment] if selected_deployment else [],
                )))
            if effective_limit is not None and len(artifacts) >= effective_limit:
                return artifacts
    return artifacts


def normalize_strategy_artifact(artifact: dict[str, Any]) -> dict[str, Any]:
    # Display projection only: resolve raw metadata before the deployment's
    # operational lifecycle is selected. Never persist this DTO into an artifact.
    artifact_lifecycle = resolve_artifact_lifecycle(artifact)
    dataset = _dict_value(artifact.get("dataset"))
    data_artifact = _dict_value(artifact.get("dataArtifact") or artifact.get("data_artifact"))
    parameters = _dict_value(artifact.get("parameters"))
    settings = _dict_value(artifact.get("settings"))
    lifecycle = _dict_value(artifact.get("lifecycle"))
    final_test = _dict_value(artifact.get("finalTest") or artifact.get("final_test"))
    strategy_contract = _dict_value(artifact.get("strategy_contract") or artifact.get("strategyContract"))
    trader_contract = _dict_value(artifact.get("trader_contract") or artifact.get("traderContract"))
    trader_scope = _dict_value(trader_contract.get("scope"))
    raw_allowed_brokers = (
        trader_scope.get("allowed_brokers")
        or trader_scope.get("allowedBrokers")
        or artifact.get("allowed_brokers")
        or artifact.get("allowedBrokers")
        or []
    )
    allowed_brokers = [
        str(item).strip().lower()
        for item in raw_allowed_brokers
        if str(item).strip()
    ] if isinstance(raw_allowed_brokers, (list, tuple, set)) else []
    deployment = _dict_value(artifact.get("_deployment"))
    deployment_lifecycle_status = normalize_lifecycle_status(deployment.get("lifecycle"), default="") or "unknown"
    custom_definition = _custom_definition_from_artifact(artifact, strategy_contract)
    plugin_id = _normalize_plugin_id(
        artifact.get("plugin")
        or artifact.get("pluginId")
        or custom_definition.get("pluginId")
        or artifact.get("strategyId")
    )
    strategy_id = str(
        artifact.get("strategy_id")
        or artifact.get("strategyId")
        or artifact.get("id")
        or artifact.get("name")
        or "unknown-strategy"
    )
    permissions = dict(artifact.get("permissions") or {})
    permissions.update(_dict_value(deployment.get("permissions")))
    if "live_allowed" not in permissions and "live_allowed" in artifact:
        permissions["live_allowed"] = artifact.get("live_allowed") is True
    if "live_small_eligible" not in permissions and "live_small_eligible" in artifact:
        permissions["live_small_eligible"] = artifact.get("live_small_eligible") is True
    if "live_eligible" not in permissions and "live_eligible" in artifact:
        permissions["live_eligible"] = artifact.get("live_eligible") is True
    if "trader_export_allowed" not in permissions and "trader_export_allowed" in artifact:
        permissions["trader_export_allowed"] = artifact.get("trader_export_allowed") is True
    lifecycle_status = normalize_lifecycle_status(
        deployment.get("lifecycle")
        or lifecycle.get("status")
        or artifact.get("lifecycleStatus")
        or artifact.get("status")
        or artifact.get("stage")
        or _dict_value(artifact.get("promotion")).get("stage")
        or artifact.get("promotionStage")
        or "draft"
    )
    final_test_status = str(artifact.get("finalTestStatus") or final_test.get("status") or artifact.get("test_status") or "")
    direct_execution = _dict_value(artifact.get("_direct_execution"))
    if direct_execution.get("required"):
        # Backtester strategyId can name the plugin; the sealed id names this artifact.
        strategy_id = str(_dict_value(artifact.get("_artifact_reference")).get("artifactId") or strategy_id)
    revalidation = strategy_revalidation_status(artifact, lifecycle_status=lifecycle_status)
    if direct_execution.get("required"):
        revalidation = {**revalidation, "expired": False, "purpose": "independent-runtime-source-binding"}
    normalized_permissions = {
        "trader_export_allowed": permissions.get("trader_export_allowed") is True,
        "live_small_eligible": permissions.get("live_small_eligible") is True,
        "live_eligible": permissions.get("live_eligible") is True,
        "live_allowed": permissions.get("live_allowed") is True,
        "paper_trader_verified": permissions.get("paper_trader_verified") is True,
        "paperEvidenceId": str(permissions.get("paperEvidenceId") or ""),
        "paperEvidenceHash": str(permissions.get("paperEvidenceHash") or ""),
        "paperEvidenceBundleHash": str(
            permissions.get("paperEvidenceBundleHash") or ""
        ),
        "paperFinalBindingHash": str(
            permissions.get("paperFinalBindingHash") or ""
        ),
        "paperGovernanceDeploymentId": str(
            permissions.get("paperGovernanceDeploymentId") or ""
        ),
        "paperStrategyInstanceId": str(
            permissions.get("paperStrategyInstanceId") or ""
        ),
        "paperPortfolioInstanceId": str(
            permissions.get("paperPortfolioInstanceId") or ""
        ),
        "fail_reasons": _reason_list(permissions.get("fail_reasons") or artifact.get("fail_reasons")),
    }
    artifact_integrity = (
        dict(artifact.get("_artifact_integrity"))
        if isinstance(artifact.get("_artifact_integrity"), dict)
        else {}
    )
    if artifact_integrity and artifact_integrity.get("valid") is not True:
        integrity_reasons = [
            f"artifact-integrity:{item}"
            for item in artifact_integrity.get("issues") or [
                "canonical-verification-failed"
            ]
        ]
        normalized_permissions.update(
            {
                "live_small_eligible": False,
                "live_eligible": False,
                "live_allowed": False,
                "fail_reasons": list(
                    dict.fromkeys(
                        [
                            *normalized_permissions.get("fail_reasons", []),
                            *integrity_reasons,
                        ]
                    )
                ),
            }
        )
    capabilities = _artifact_capabilities(artifact, normalized_permissions, lifecycle_status, final_test_status)
    raw_capabilities = _dict_value(artifact.get("capabilities"))
    integrity_allows_capability_override = (
        not artifact_integrity
        or artifact_integrity.get("valid") is True
    )
    if (
        integrity_allows_capability_override
        and raw_capabilities.get("liveSmallEligible") is True
    ):
        capabilities["liveSmallEligible"] = True
    if (
        integrity_allows_capability_override
        and raw_capabilities.get("liveEligible") is True
    ):
        capabilities["liveEligible"] = True
        capabilities["liveSmallEligible"] = True
    portfolio_candidate = _dict_value(artifact.get("portfolioCandidate") or artifact.get("portfolio_candidate"))
    candidate_required = bool(portfolio_candidate)
    candidate_blockers = _reason_list(portfolio_candidate.get("blockers"))
    candidate_approved = (portfolio_candidate.get("approved") is True and not candidate_blockers) if candidate_required else True
    if candidate_required and not candidate_approved:
        candidate_reason = "portfolio-candidate-not-approved"
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(dict.fromkeys([*normalized_permissions["fail_reasons"], candidate_reason, *candidate_blockers]))
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(dict.fromkeys([*capabilities.get("blockingFailReasons", []), candidate_reason, *candidate_blockers]))
        capabilities["failReasons"] = list(dict.fromkeys([*capabilities.get("failReasons", []), candidate_reason, *candidate_blockers]))
    backtest_lineage = _dict_value(artifact.get("lineageManifest"))
    backtest_lineage_assessment = validate_lineage_manifest(backtest_lineage, expected_stage="backtest")
    dataset_lineage = _dataset_lineage_snapshot(
        backtest_lineage,
        dataset=dataset,
        data_artifact=data_artifact,
        artifact=artifact,
    )
    external_paper_evidence = _dict_value(artifact.get("_external_paper_evidence"))
    paper_details = _dict_value(external_paper_evidence.get("details"))
    paper_lineage = _dict_value(paper_details.get("lineageManifest"))
    paper_lineage_assessment = validate_lineage_manifest(paper_lineage, expected_stage="paper")
    lineage_issues = []
    if (
        backtest_lineage_assessment.valid
        and not backtest_lineage_assessment.legacy
        and not dataset_lineage["valid"]
    ):
        lineage_issues.extend(
            f"dataset:{issue}"
            for issue in dataset_lineage["issues"]
        )
    if not backtest_lineage_assessment.valid and not backtest_lineage_assessment.legacy:
        lineage_issues.extend(f"backtest:{issue}" for issue in backtest_lineage_assessment.issues)
    if not direct_execution.get("required") and not paper_lineage_assessment.valid and not paper_lineage_assessment.legacy:
        lineage_issues.extend(f"paper:{issue}" for issue in paper_lineage_assessment.issues)
    if lineage_issues:
        lineage_reasons = [f"lineage-invalid:{issue}" for issue in lineage_issues]
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(dict.fromkeys([*normalized_permissions["fail_reasons"], *lineage_reasons]))
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(dict.fromkeys([*capabilities.get("blockingFailReasons", []), *lineage_reasons]))
        capabilities["failReasons"] = list(dict.fromkeys([*capabilities.get("failReasons", []), *lineage_reasons]))
    release = _release_snapshot(artifact)
    paper_portfolio_evidence = normalize_paper_portfolio_evidence(artifact)
    execution_policy = _dict_value(artifact.get("executionPolicy") or artifact.get("execution_policy"))
    market_type = str(artifact.get("marketType") or artifact.get("market_type") or data_artifact.get("marketType") or dataset.get("marketType") or "spot").lower()
    direct_route = {}
    if direct_execution.get("required"):
        from trading_runtime.strategy_source_binding import resolve_strategy_source_route, canonical_source_parameters
        try:
            parameters = canonical_source_parameters(artifact)
            direct_route = resolve_strategy_source_route(artifact)
            market_type = direct_route["marketType"]
        except (ValueError, TypeError, KeyError) as error:
            direct_execution = {**direct_execution, "ready": False,
                                "issues": [*direct_execution.get("issues", []), str(error)]}
    futures_execution_policy = futures_execution_policy_from_artifact(artifact)
    if (
        market_type in {"future", "futures", "perpetual"}
        and futures_execution_policy.get("valid") is not True
    ):
        futures_policy_reasons = [
            f"futures-policy-invalid:{reason}"
            for reason in futures_execution_policy.get("blockers") or [
                "futures-policy-invalid"
            ]
        ]
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(
            dict.fromkeys(
                [
                    *normalized_permissions["fail_reasons"],
                    *futures_policy_reasons,
                ]
            )
        )
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(
            dict.fromkeys(
                [
                    *capabilities.get("blockingFailReasons", []),
                    *futures_policy_reasons,
                ]
            )
        )
        capabilities["failReasons"] = list(
            dict.fromkeys(
                [*capabilities.get("failReasons", []), *futures_policy_reasons]
            )
        )
    exposure_contract = exposure_contract_from_artifact(artifact)
    position_direction = str(exposure_contract.get("positionDirection") or "long")
    exposure_blockers = [str(item) for item in exposure_contract.get("blockers") or [] if str(item)]
    custom_direction = "short" if str(custom_definition.get("positionDirection") or "long").strip().lower() == "short" else "long"
    if custom_definition and custom_direction != position_direction:
        exposure_blockers.append("exposure-contract-custom-direction-mismatch")
    if exposure_blockers:
        exposure_reasons = [f"exposure-contract-invalid:{reason}" for reason in dict.fromkeys(exposure_blockers)]
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(dict.fromkeys([*normalized_permissions["fail_reasons"], *exposure_reasons]))
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(dict.fromkeys([*capabilities.get("blockingFailReasons", []), *exposure_reasons]))
        capabilities["failReasons"] = list(dict.fromkeys([*capabilities.get("failReasons", []), *exposure_reasons]))
    provider_reconciliation = provider_reconciliation_from_artifact(artifact)
    if not provider_reconciliation_live_ready(provider_reconciliation):
        provider_blockers = [
            str(item)
            for item in provider_reconciliation.get("blockers") or ["provider-reconciliation-not-passed"]
            if str(item)
        ]
        provider_reasons = [
            f"provider-reconciliation-invalid:{reason}"
            for reason in dict.fromkeys(provider_blockers)
        ]
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(dict.fromkeys([*normalized_permissions["fail_reasons"], *provider_reasons]))
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(dict.fromkeys([*capabilities.get("blockingFailReasons", []), *provider_reasons]))
        capabilities["failReasons"] = list(dict.fromkeys([*capabilities.get("failReasons", []), *provider_reasons]))
    paper_live_qualification = (
        dict(artifact.get("_paper_live_qualification"))
        if isinstance(artifact.get("_paper_live_qualification"), dict)
        else {
            "required": bool(artifact.get("_paper_live_qualification_required")),
            "ready": not bool(artifact.get("_paper_live_qualification_required")),
            "issues": [],
        }
    )
    if (
        paper_live_qualification.get("required") is True
        and paper_live_qualification.get("ready") is not True
    ):
        qualification_reasons = [
            f"paper-live-qualification:{issue}"
            for issue in (
                paper_live_qualification.get("issues")
                or ["exact-pinned-evidence-required"]
            )
        ]
        normalized_permissions["live_small_eligible"] = False
        normalized_permissions["live_eligible"] = False
        normalized_permissions["live_allowed"] = False
        normalized_permissions["fail_reasons"] = list(
            dict.fromkeys(
                [
                    *normalized_permissions["fail_reasons"],
                    *qualification_reasons,
                ]
            )
        )
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(
            dict.fromkeys(
                [
                    *capabilities.get("blockingFailReasons", []),
                    *qualification_reasons,
                ]
            )
        )
        capabilities["failReasons"] = list(
            dict.fromkeys(
                [
                    *capabilities.get("failReasons", []),
                    *qualification_reasons,
                ]
            )
        )
    if direct_execution.get("required"):
        # Runtime technical contracts still apply; performance/Paper outcomes do not grant execution authority.
        technical_ok = (artifact_integrity.get("valid") is True
            and not lineage_issues and not exposure_blockers
            and provider_reconciliation_live_ready(provider_reconciliation)
            and (market_type not in {"future", "futures", "perpetual"} or futures_execution_policy.get("valid") is True))
        direct_allowed = direct_execution.get("ready") is True and technical_ok
        capabilities.update(liveSmallEligible=direct_allowed, liveEligible=direct_allowed, canSubmitOrder=False)
        normalized_permissions.update(live_small_eligible=direct_allowed, live_eligible=direct_allowed, live_allowed=direct_allowed)
        if direct_allowed:
            normalized_permissions["fail_reasons"] = []
            capabilities["blockingFailReasons"] = []
        else:
            normalized_permissions["fail_reasons"] = list(dict.fromkeys([
                *normalized_permissions["fail_reasons"], *direct_execution.get("issues", [])]))
    if revalidation["expired"]:
        # Expose the result before the time gate for an independently
        # authorized owned exit. This field does not grant order authority.
        eligible_source = not _is_ui_demo_artifact(artifact)
        otherwise_live = eligible_source and capabilities["liveEligible"] is True
        revalidation = {**revalidation, "eligibilityBeforeExpiry": {
            "live_eligible": otherwise_live,
            "live_small_eligible": otherwise_live or (eligible_source and capabilities["liveSmallEligible"] is True),
        }}
        capabilities["liveSmallEligible"] = False
        capabilities["liveEligible"] = False
        capabilities["canSubmitOrder"] = False
        capabilities["blockingFailReasons"] = list(dict.fromkeys([*capabilities.get("blockingFailReasons", []), "revalidation-expired"]))
        capabilities["failReasons"] = list(dict.fromkeys([*capabilities.get("failReasons", []), "revalidation-expired"]))
    backtester_badge = _backtester_verification_badge(normalized_permissions, final_test_status)
    if direct_execution.get("required"):
        backtester_badge = (
            _verification_badge("pass", "Backtester Final PASS", "동결된 원본, 보고서와 검증 정책을 확인했습니다.")
            if direct_execution.get("backtesterQualified")
            else _verification_badge("fail", "Backtester 합격 확인 필요", "실행 연결에 필요한 Final 증거를 확인할 수 없습니다.")
        )
    verification = {
        "backtester": backtester_badge,
        "paper_trader": _paper_verification_badge(artifact, normalized_permissions, lifecycle_status),
        "live": _live_verification_badge(capabilities),
    }
    promotion = _promotion_snapshot(artifact, normalized_permissions, lifecycle_status)
    if deployment:
        promotion.update(
            {
                "stage": lifecycle_status,
                "stage_label": _promotion_stage_label(lifecycle_status),
                "source_stage": "deployment-registry",
            }
        )
    allow_short_requested = bool(
        position_direction == "short"
        or execution_policy.get("allowShort") is True
        or artifact.get("allowShort") is True
        or artifact.get("shortAllowed") is True
    )
    allow_short = allow_short_requested and market_type in {"margin", "futures", "future", "perpetual"}

    return {
        "strategy_id": strategy_id,
        "artifact_source_path": str(artifact.get("_source_path") or ""),
        "artifact_reference": dict(
            artifact.get("_artifact_reference")
            if isinstance(artifact.get("_artifact_reference"), dict)
            else {}
        ),
        "artifact_integrity": artifact_integrity,
        "deployment_id": str(deployment.get("deploymentId") or ""),
        "deployment_revision": _safe_int(deployment.get("revision")),
        "deployment_environment": str(deployment.get("environment") or ""),
        "deployment_mode": str(deployment.get("mode") or ""),
        "deployment_account_binding": str(deployment.get("accountId") or ""),
        "account_id": str(_dict_value(deployment.get("permissions")).get("liveAccountAlias") or "계좌 연결 전"),
        "live_capital_policy": _dict_value(_dict_value(deployment.get("permissions")).get("liveCapitalPolicy")),
        "deployment_source": "deployment-registry" if deployment else "legacy-artifact",
        "artifactLifecycle": artifact_lifecycle,
        "deploymentLifecycle": {
            "status": deployment_lifecycle_status,
            "source": "deployment-registry" if deployment else "missing",
            "label": _promotion_stage_label(deployment_lifecycle_status) if deployment else "배포 미등록",
            "updatedAt": str(deployment.get("updatedAt") or ""),
            "history": deployment.get("history") if isinstance(deployment.get("history"), list) else [],
        },
        "deployment_strategy_reference": dict(
            deployment.get("strategyArtifact")
            if isinstance(deployment.get("strategyArtifact"), dict)
            else {}
        ),
        "deployment_portfolio_reference": dict(
            deployment.get("portfolioArtifact")
            if isinstance(deployment.get("portfolioArtifact"), dict)
            else {}
        ),
        "direct_execution": direct_execution,
        "strategy_instance_id": str(
            next(iter((direct_execution.get("binding") or {}).get("members", [])), {}).get("strategyInstanceId")
            or paper_live_qualification.get("strategyInstanceId")
            or permissions.get("paperStrategyInstanceId")
            or artifact.get("strategyInstanceId")
            or artifact.get("instanceId")
            or ""
        ),
        "name": str(artifact.get("name") or artifact.get("strategyName") or strategy_id),
        "symbol": str(artifact.get("symbol") or dataset.get("symbol") or data_artifact.get("symbol") or artifact.get("ticker") or "UNKNOWN"),
        "asset": str(artifact.get("asset") or dataset.get("assetClass") or data_artifact.get("assetClass") or artifact.get("assetClass") or "unknown"),
        "dataset_provider": str(dataset.get("provider") or artifact.get("datasetProvider") or ""),
        "market_data_provider": str(
            direct_route.get("provider")
            or artifact.get("marketDataProvider")
            or artifact.get("market_data_provider")
            or data_artifact.get("marketDataProvider")
            or data_artifact.get("provider")
            or ""
        ),
        "provider": str(direct_route.get("provider") or artifact.get("provider") or ""),
        "broker_id": str(direct_route.get("brokerId") or artifact.get("brokerId") or artifact.get("broker_id") or trader_scope.get("brokerId") or ""),
        "allowed_brokers": allowed_brokers,
        "instrument_id": str(data_artifact.get("instrumentId") or artifact.get("instrumentId")
            or (direct_route.get("instrumentId") if direct_route.get("brokerId") != "toss" else "")
            or ("" if direct_route.get("brokerId") == "toss" else artifact.get("symbol") or artifact.get("ticker") or "UNKNOWN")),
        "market_type": market_type,
        "position_direction": position_direction,
        "exposure_contract": exposure_contract,
        "economic_exposure": str(exposure_contract.get("economicExposure") or ""),
        "signal_instrument": str(exposure_contract.get("signalInstrument") or ""),
        "execution_instrument": str(exposure_contract.get("executionInstrument") or ""),
        "provider_reconciliation": provider_reconciliation,
        "futures_execution_policy": futures_execution_policy,
        "allow_short_requested": allow_short_requested,
        "allow_short": allow_short,
        "timeframe": str(artifact.get("timeframe") or dataset.get("interval") or data_artifact.get("interval") or artifact.get("interval") or "-"),
        "plugin": plugin_id,
        "plugin_label": PLUGIN_LABELS.get(plugin_id, plugin_id),
        "plugin_source_dirs": [str(path) for path in strategy_plugin_dirs()],
        "plugin_version": str(artifact.get("plugin_version") or artifact.get("pluginVersion") or strategy_contract.get("strategyVersion") or "-"),
        "strategy_contract_version": str(strategy_contract.get("contractVersion") or artifact.get("strategy_plugin_contract_version") or ""),
        "strategy_engine_version": str(artifact.get("strategy_engine_version") or artifact.get("strategyEngineVersion") or ""),
        "lifecycle_status": lifecycle_status,
        "final_test_status": final_test_status,
        "score": artifact.get("score") or artifact.get("qualityScore") or "-",
        "parameters": parameters,
        "settings": settings,
        "promotion": promotion,
        "release": release,
        "lifecycle": {
            "status": lifecycle_status,
            "label": str(lifecycle.get("label") or _promotion_stage_label(lifecycle_status)),
            "updatedAt": str(lifecycle.get("updatedAt") or artifact.get("updatedAt") or ""),
            "history": lifecycle.get("history") if isinstance(lifecycle.get("history"), list) else [],
            "pausedFrom": str(
                lifecycle.get("pausedFrom")
                or permissions.get("pausedFrom")
                or artifact.get("pausedFrom")
                or ""
            ),
        },
        "promotion_stage": promotion["stage"],
        "release_id": release["release_id"],
        "executionSizing": _dict_value(artifact.get("executionSizing") or artifact.get("execution_sizing") or trader_contract.get("executionSizing")),
        "executionPolicy": _dict_value(artifact.get("executionPolicy")),
        "order_quantity": artifact.get("order_quantity") or artifact.get("orderQuantity") or parameters.get("positionSize") or settings.get("positionSize") or 1,
        "reference_price": artifact.get("reference_price") or artifact.get("referencePrice") or artifact.get("last_price") or artifact.get("price") or artifact.get("close_price"),
        "last_price": artifact.get("last_price") or artifact.get("reference_price") or artifact.get("price") or artifact.get("close_price"),
        "test_signal": str(artifact.get("test_signal") or artifact.get("manual_signal") or artifact.get("last_signal") or ""),
        "signals": _dict_value(artifact.get("signals")),
        "permissions": normalized_permissions,
        "capabilities": capabilities,
        "revalidation": revalidation,
        "revalidation_expired": revalidation["expired"],
        "validated_until": revalidation["validatedUntil"],
        "last_revalidated_at": revalidation["lastRevalidatedAt"],
        "live_small_eligible": capabilities["liveSmallEligible"],
        "live_eligible": capabilities["liveEligible"],
        "verification": verification,
        "paper_portfolio_evidence": paper_portfolio_evidence,
        "paper_live_qualification": paper_live_qualification,
        "lineage": {
            "dataset": dataset_lineage,
            "backtest": {
                "valid": backtest_lineage_assessment.valid,
                "legacy": backtest_lineage_assessment.legacy,
                "issues": list(backtest_lineage_assessment.issues),
                "contentHash": str(backtest_lineage.get("contentHash") or ""),
                "createdAt": str(backtest_lineage.get("createdAt") or ""),
                "producer": str(backtest_lineage.get("producer") or ""),
            },
            "paper": {
                "valid": paper_lineage_assessment.valid,
                "legacy": paper_lineage_assessment.legacy,
                "issues": list(paper_lineage_assessment.issues),
                "contentHash": str(paper_lineage.get("contentHash") or ""),
                "createdAt": str(paper_lineage.get("createdAt") or ""),
                "producer": str(paper_lineage.get("producer") or ""),
            },
            "live": {
                "valid": bool(
                    permissions.get("liveEvidenceHash")
                    or normalized_permissions.get("live_allowed")
                ),
                "contentHash": str(permissions.get("liveEvidenceHash") or ""),
                "producer": "live_trader",
            },
            "blockingIssues": lineage_issues,
        },
        "portfolio_candidate": {
            "required": candidate_required,
            "legacyGrandfathered": not candidate_required,
            "candidateId": str(portfolio_candidate.get("candidateId") or ""),
            "approved": candidate_approved,
            "blockers": candidate_blockers,
            "meaning": str(portfolio_candidate.get("meaning") or ("legacy-artifact-grandfathered" if not candidate_required else "portfolio-candidate-not-live-approval")),
        },
        "strategy_policy": _dict_value(artifact.get("strategyPolicy") or artifact.get("strategy_policy")),
        "backtester_verified": verification["backtester"]["status"] == "pass",
        "paper_trader_verified": verification["paper_trader"]["status"] == "pass",
        "contract_version": str(
            trader_contract.get("contract_version")
            or trader_contract.get("contractVersion")
            or artifact.get("contractVersion")
            or artifact.get("traderStrategyContractVersion")
            or TRADER_STRATEGY_CONTRACT_VERSION
        ),
        "data_mode": str(artifact.get("data_mode") or dataset.get("data_mode") or data_artifact.get("data_mode") or "real"),
        "source_app": str(artifact.get("savedBy") or artifact.get("sourceApp") or ""),
        "source_path": str(artifact.get("_source_path") or ""),
    }


def sample_strategy_artifacts() -> list[dict[str, Any]]:
    return [
        {
            "strategy_id": "KR-MOM-LIVE-01",
            "name": "KR Momentum Approved",
            "artifact_origin": UI_DEMO_ARTIFACT_ORIGIN,
            "ui_demo_only": True,
            "symbol": "069500.KS",
            "asset": "kr-stock",
            "timeframe": "1d",
            "lifecycle_status": "before-live-small",
            "final_test_status": "pass",
            "score": 87,
            "permissions": {
                "trader_export_allowed": True,
                "live_small_eligible": False,
                "live_eligible": False,
                "live_allowed": False,
                "fail_reasons": ["UI 데모 전략은 실주문 후보로 사용할 수 없습니다."],
            },
            "contract_version": TRADER_STRATEGY_CONTRACT_VERSION,
            "source_path": "sample",
        },
        {
            "strategy_id": "BTC-BRK-SHADOW-04",
            "name": "BTC Breakout v4",
            "artifact_origin": UI_DEMO_ARTIFACT_ORIGIN,
            "ui_demo_only": True,
            "symbol": "BTCUSDT",
            "asset": "crypto",
            "timeframe": "5m",
            "lifecycle_status": "papered",
            "final_test_status": "pass",
            "score": 91,
            "permissions": {
                "trader_export_allowed": True,
                "live_small_eligible": False,
                "live_eligible": False,
                "live_allowed": False,
                "fail_reasons": ["Paper 검증은 통과했지만 before-live-small 승급 증거가 없습니다."],
            },
            "contract_version": TRADER_STRATEGY_CONTRACT_VERSION,
            "source_path": "sample",
        },
        {
            "strategy_id": "US-ETF-ROT-02",
            "name": "US ETF Rotation",
            "artifact_origin": UI_DEMO_ARTIFACT_ORIGIN,
            "ui_demo_only": True,
            "symbol": "SPY",
            "asset": "us-stock",
            "timeframe": "1d",
            "lifecycle_status": "monitor",
            "final_test_status": "review",
            "score": 82,
            "permissions": {
                "trader_export_allowed": False,
                "live_allowed": False,
                "fail_reasons": ["최종 테스트 pass와 shadow/paper 증거가 필요합니다."],
            },
            "contract_version": TRADER_STRATEGY_CONTRACT_VERSION,
            "source_path": "sample",
        },
    ]
