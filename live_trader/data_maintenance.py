from __future__ import annotations

import json
import re
import stat
from pathlib import Path

from trading_runtime.artifact_governance import stable_sha256
from trading_runtime.workspace_maintenance import WorkspaceMaintenance, WorkspaceMaintenanceError, owned_file_stamp

SCOPE_REPORTS = "monitor-trial-reports"
SCOPE_OBSERVATIONS = "operational-observations"
SCOPE_ARTIFACTS = "shared-strategies"
SCOPES = {SCOPE_REPORTS, SCOPE_OBSERVATIONS, SCOPE_ARTIFACTS}
REPORT_NAME = re.compile(r"monitor-trial-[0-9a-f]{32}\.json")
REPORT_LIMIT = 16 * 1024 * 1024


def workspace(data_root: Path) -> WorkspaceMaintenance:
    return WorkspaceMaintenance(Path(data_root) / ".workspace-maintenance", "live-monitor-reports-v1")


def report_directory(data_root: Path) -> Path:
    target = Path(data_root).absolute() / "logs" / "monitor-trials"
    for part in (target, *target.parents):
        try:
            info = part.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise WorkspaceMaintenanceError("UNVERIFIED_REPORT_ROOT", "연결 또는 리디렉션된 시험 결과 저장소를 사용할 수 없습니다.")
    return target


def _report_stamp(root: Path, name: str) -> tuple:
    from .monitor_trial import EVIDENCE_CLASS, SCHEMA

    stamp = owned_file_stamp(root, name)
    if stamp[2] > REPORT_LIMIT:
        raise ValueError("시험 보고서 크기를 확인할 수 없습니다.")
    with (root / name).open("rb") as report:
        raw = report.read(REPORT_LIMIT + 1)
    if len(raw) > REPORT_LIMIT:
        raise ValueError("시험 보고서 크기를 확인할 수 없습니다.")
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise ValueError("시험 보고서 형식이 다릅니다.")
    digest = document.pop("reportHash", None)
    if (document.get("schemaVersion") != SCHEMA or document.get("evidenceClass") != EVIDENCE_CLASS
            or document.get("mode") != "MONITOR" or document.get("historicalOnly") is not True
            or any(document.get(flag) is not False for flag in (
                "promotionEligible", "useAsPromotionEvidence", "authorizationGranted",
                "tradingEnabled", "currentDeploymentChanged",
            ))
            or any(type(document.get(field)) is not int or document[field] != 0
                   for field in ("ordersSubmitted", "accountCalls"))
            or not isinstance(digest, str) or stable_sha256(document) != digest
            or owned_file_stamp(root, name) != stamp):
        raise ValueError("실주문·계좌 조회가 없는 봉인된 연결 시험 결과인지 확인할 수 없습니다.")
    return (*stamp, digest)


def inventory(scope: str, *, data_root: Path, preserved: list[dict], artifact_roots=(), owner: bool, recovering=False) -> dict:
    if scope not in SCOPES:
        raise ValueError("정리할 Live Trader 자료 범위를 선택하세요.")
    files = []
    blockers = []
    locations = []
    if scope == SCOPE_REPORTS:
        root = Path(data_root).absolute() / "logs" / "monitor-trials"
        locations.append({"path": str(root), "category": "종료된 로컬 연결 시험 결과"})
        if not owner:
            blockers.append("공식 Live Trader가 시험 폴더를 단독 사용 중인지 확인할 수 없습니다.")
        try:
            root = report_directory(data_root)
            for file in sorted(root.iterdir()) if root.is_dir() else ():
                if not REPORT_NAME.fullmatch(file.name):
                    blockers.append(f"시험 결과로 확인되지 않은 항목이 있습니다. {file.name}")
                    continue
                try:
                    file_stamp = _report_stamp(root, file.name)
                    files.append({"name": file.name, "bytes": file_stamp[2], "revision": list(file_stamp)})
                except (OSError, ValueError, WorkspaceMaintenanceError) as error:
                    blockers.append(f"{file.name} · {error}")
        except (OSError, WorkspaceMaintenanceError) as error:
            blockers.append(str(error))
    elif scope == SCOPE_OBSERVATIONS:
        blockers.append("계좌·시세 관측값과 체결 확정 증거가 운용 준비·중복 주문 검사에 사용됩니다. 독립 삭제 범위를 확인할 수 없습니다.")
        locations.extend(row for row in preserved if row["category"] in ("운용 원장·미확정 주문", "감사 기록", "운용 증빙·주문 대조"))
    else:
        blockers.append("활성 배포·보유·미결 주문과 Paper/Backtester 참조를 함께 확인해야 공유 전략을 지울 수 있습니다.")
        locations.extend({"path": str(path), "category": "공유 전략·인스턴스·배포 상태"} for path in artifact_roots)
    if scope == SCOPE_REPORTS and not files and not blockers and not recovering:
        blockers.append("정리할 연결 시험 결과가 없습니다.")
    return {
        "fileCount": len(files), "bytes": sum(file["bytes"] for file in files),
        "files": files, "blockers": blockers, "locations": locations, "preserved": preserved,
    }


def erase_reports(data_root: Path, plan: dict) -> dict:
    root = report_directory(data_root)
    removed = 0
    failures = []
    for expected in plan["files"]:
        name = expected["name"]
        try:
            if not REPORT_NAME.fullmatch(name) or list(_report_stamp(root, name)) != expected["revision"]:
                raise ValueError("미리보기 이후 파일이 변경됐습니다.")
            target = root / name
            target.unlink()
            try:
                target.lstat()
            except FileNotFoundError:
                removed += 1
            else:
                raise ValueError("삭제 확인 후 동일한 경로가 다시 나타났습니다.")
        except (OSError, ValueError, WorkspaceMaintenanceError) as error:
            failures.append({"file": name, "reason": str(error)})
    return {"deleted": removed, "remaining": len(plan["files"]) - removed, "failed": len(failures),
            "failureReasons": failures}
