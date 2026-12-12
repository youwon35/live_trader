const STORAGE_KEY = "liveTrader.runtimeActionRecovery.v1";

export function readRuntimeActionRecovery(storage) {
  try {
    const saved = JSON.parse(storage?.getItem(STORAGE_KEY) ?? "[]");
    if (!Array.isArray(saved)) return [];
    return saved.filter((row) => row && typeof row.requestId === "string"
      && typeof row.deploymentId === "string" && row.deploymentId && typeof row.brokerId === "string"
      && ["stock", "crypto"].includes(row.profileId) && ["start", "stop"].includes(row.kind)
      && Number.isFinite(row.sentAt) && (row.kind === "start" || row.runtimeId))
      .map((row) => ({ ...persistedFields(row), unknown: true, reason: "같은 운용의 상태를 다시 조회할 수 있습니다." }));
  } catch {
    return [];
  }
}

function persistedFields(row) {
  const { requestId, kind, profileId, deploymentId, strategyId, portfolioId, runtimeId, brokerId, mode, sentAt } = row;
  return { requestId, kind, profileId, deploymentId, strategyId, portfolioId, runtimeId, brokerId, mode, sentAt };
}

export function writeRuntimeActionRecovery(storage, rows) {
  try {
    if (!storage) return false;
    storage.setItem(STORAGE_KEY, JSON.stringify(rows.map(persistedFields)));
    return true;
  } catch {
    return false;
  }
}

export function observeRuntimeAction(snapshot, action) {
  const exact = Object.entries(snapshot?.continuous_runtime?.runtimes ?? {}).filter(([id, row]) =>
    row.profileId === action.profileId && row.deploymentId === action.deploymentId
    && row.brokerId === action.brokerId && (!action.runtimeId || id === action.runtimeId));
  if (exact.length !== 1) return null;
  const [, runtime] = exact[0];
  const time = Date.parse(action.kind === "start" ? runtime.startedAt : runtime.stoppedAt);
  // Some supervisors record timestamps at second precision.
  if (!Number.isFinite(time) || time < Math.floor(action.sentAt / 1000) * 1000) return null;
  if (action.kind === "start" && runtime.running === true && runtime.phase === "RUNNING" && runtime.mode === action.mode) {
    return "선택 운용이 요청한 모드로 실행 중입니다.";
  }
  if (action.kind === "stop" && runtime.running === false && runtime.phase === "STOPPED"
    && runtime.dispatch?.reconciliationRequired === false && !runtime.cleanupReconciliationRequired) {
    return "요청한 운용이 중지됐습니다.";
  }
  return null;
}

export function readRuntimeActionResult(response, action) {
  const receipt = response?.receipt;
  const scope = receipt?.scope;
  const actionName = action.kind === "stop" && action.profileId === "stock" && action.brokerId !== "toss"
    ? "kis-stop-and-reconcile" : action.kind;
  if (response?.ok !== true || receipt?.requestId !== action.requestId || scope?.action !== actionName
    || scope.profileId !== action.profileId || scope.deploymentId !== action.deploymentId
    || (action.kind === "start" ? scope.mode !== action.mode || (scope.strategyId || "") !== (action.strategyId || "")
      || (scope.portfolioId || "") !== (action.portfolioId || "") : scope.runtimeId !== action.runtimeId)) {
    return null;
  }
  if (receipt.status === "SUCCEEDED") return { ok: true, reason: "서버에 기록된 원래 요청이 완료됐습니다." };
  if (receipt.status === "REJECTED") return { ok: false, reason: receipt.result?.reasonCode || "서버에 기록된 원래 요청이 거절됐습니다." };
  if (receipt.status === "PARTIAL") return { ok: false, partial: true, runtimeStopped: receipt.result?.runtimeStopped === true, reason: receipt.result?.runtimeStopped
    ? "운용 중지 확인 · 남아 있는 주문·체결 대조가 필요합니다."
    : "시작 이후 완료되지 않은 단계가 있습니다. 현재 운용 상태를 확인하세요." };
  return null;
}
