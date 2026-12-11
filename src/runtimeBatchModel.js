import { runtimeOperationReason } from "./runtimeOperationReasons.js";

const RECOVERY_KEY = "live-trader-runtime-batch-recovery-v1";
const modes = new Set(["MONITOR", "SMALL_LIVE", "FULL_LIVE"]);
const memberStates = new Set(["PREPARED", "STARTED", "RUNNING", "BLOCKED", "FAILED", "UNKNOWN", "STARTING", "NOT_STARTED", "STOPPED", "EXPIRED"]);
const batchStates = new Set([...memberStates, "PARTIAL"]);
const definitiveMemberStates = new Set(["STARTED", "RUNNING", "BLOCKED", "FAILED", "STOPPED", "EXPIRED"]);
const selectionKeys = ["deployment_id", "strategy_id", "portfolio_id", "profile_id", "mode"];

function sameRuntimeBatch(batch, expected) {
  if (!expected) return true;
  if (batch.batchId !== expected.batchId || batch.scopeHash !== expected.scopeHash
    || batch.members.length !== expected.members.length) return false;
  return batch.members.every((member, index) => {
    const original = expected.members[index];
    return member.memberId === original.memberId
      && selectionKeys.every(key => (member.selection?.[key] ?? "") === (original.selection?.[key] ?? ""));
  });
}

export function runtimeBatchFromResponse(result, expectedBatch) {
  const batch = result?.batch;
  if (typeof result?.ok !== 'boolean' || !batch || typeof batch.batchId !== 'string'
      || !batch.batchId || typeof batch.scopeHash !== 'string' || !batch.scopeHash
      || !Array.isArray(batch.members) || !batch.members.length
      || batch.members.some(member => !member || typeof member.memberId !== 'string'
        || !member.memberId || typeof member.status !== 'string')
      || !sameRuntimeBatch(batch, expectedBatch)) {
    throw Error('같은 구성의 상태를 확인하지 못했습니다. 실행 결과를 다시 조회하세요.');
  }
  return batch;
}

export function pendingRuntimeBatchMember(batch, pendingMemberId) {
  const member = batch.members.find(row => row.memberId === pendingMemberId);
  return member && definitiveMemberStates.has(member.status) ? null : pendingMemberId;
}

function recoveryRecord(batch, mode, pendingMemberId) {
  const token = value => typeof value === "string" && /^[a-zA-Z0-9_:\-.]{1,128}$/.test(value) ? value : "";
  const selectionId = value => typeof value === "string" && /^[^\x00-\x1f\x7f]{1,512}$/.test(value) ? value : "";
  if (!token(batch?.batchId) || !/^[0-9a-f]{64}$/.test(batch.scopeHash) || !modes.has(mode)
      || !Array.isArray(batch.members) || !batch.members.length || batch.members.length > 20) return null;
  const members = batch.members.map(member => ({
    memberId: token(member?.memberId),
    status: memberStates.has(member?.status) ? member.status : "UNKNOWN",
    attempted: member?.attempted === true,
    brokerId: token(member?.brokerId),
    capitalCurrency: token(member?.capitalCurrency),
    reasonCode: token(member?.reasonCode),
    selection: {
      deployment_id: selectionId(member?.selection?.deployment_id),
      strategy_id: selectionId(member?.selection?.strategy_id),
      portfolio_id: selectionId(member?.selection?.portfolio_id),
      profile_id: ["crypto", "stock"].includes(member?.selection?.profile_id) ? member.selection.profile_id : "",
      mode: modes.has(member?.selection?.mode) ? member.selection.mode : "",
    },
  }));
  if (members.some(member => !member.memberId || !member.selection.deployment_id
      || !member.selection.profile_id || member.selection.mode !== mode)
      || new Set(members.map(member => member.memberId)).size !== members.length
      || (pendingMemberId && !members.some(member => member.memberId === pendingMemberId))) return null;
  const expiresAt = Date.parse(batch.expiresAt);
  return {
    batch: {
      batchId: batch.batchId,
      scopeHash: batch.scopeHash,
      status: batchStates.has(batch.status) ? batch.status : "UNKNOWN",
      expiresAt: Number.isFinite(expiresAt) ? new Date(expiresAt).toISOString() : "",
      members,
    },
    mode,
    pendingMemberId: pendingMemberId || null,
  };
}

export function loadRuntimeBatchRecovery() {
  try {
    const raw = JSON.parse(globalThis.window?.localStorage.getItem(RECOVERY_KEY) || "null");
    return raw && recoveryRecord(raw.batch, raw.mode, raw.pendingMemberId);
  } catch {
    return null;
  }
}

export function saveRuntimeBatchRecovery(batch, mode, pendingMemberId = null) {
  try {
    const record = recoveryRecord(batch, mode, pendingMemberId);
    if (record) {
      globalThis.window.localStorage.setItem(RECOVERY_KEY, JSON.stringify(record));
      return;
    }
  } catch {
    // A failed write must never be mistaken for a durable dispatch record.
  }
  throw Error("실행 결과 조회 정보를 저장하지 못했습니다.");
}

export function clearRuntimeBatchRecovery() {
  try {
    globalThis.window?.localStorage.removeItem(RECOVERY_KEY);
  } catch {
    // A stale recovery record can only restore a read-only result.
  }
}

export function runtimeBatchReview(batch) {
  const members = batch?.members || [];
  const ready = members.filter(member => member.status === 'PREPARED' && !member.attempted).length;
  const blocked = members.filter(member => member.status === 'BLOCKED').length;
  const running = members.filter(member => member.status === 'RUNNING').length;
  let message;
  if (running) message = `현재 ${running}개 경로가 실행 중입니다. 아래에서 각 경로의 상태를 확인하세요.`;
  else if (blocked === members.length && blocked) message = '모든 경로가 차단되어 시작할 수 없습니다. 아래 사유를 해결한 뒤 구성을 다시 확인하세요.';
  else if (blocked) message = `시작 전 구성 ${ready}개 · 차단 ${blocked}개입니다. 차단 사유와 실행 순서를 확인하세요.`;
  else if (ready === members.length && ready) message = `선택한 ${ready}개 구성의 연결 정보를 확인했습니다. 계좌·시장·운용 한도는 시작할 때 다시 검사합니다.`;
  else message = '아래 실행 결과를 확인하세요. 결과가 미확인이면 새 실행을 시작하지 않습니다.';
  return { ready, blocked, running, message, canStart: ready > 0 };
}

export function runtimeBatchReason(code) {
  return ({
    BATCH_MEMBER_SELECTION_BLOCKED: '전략과 계좌의 연결 범위를 확인하지 못했습니다. 운용 설정을 확인한 뒤 구성을 다시 확인하세요.',
    BATCH_PREPARATION_EXPIRED: '시작 요청이 접수되지 않은 채 구성이 만료되었습니다.',
    BATCH_MEMBER_BINDING_CHANGED: '전략 또는 계좌 연결이 변경되었습니다. 구성을 다시 확인하세요.',
    BATCH_DEPLOYMENT_ALREADY_ACTIVE: '같은 전략이 이미 실행 중이거나 종료를 확인하고 있습니다. 실시간 감시에서 확인하세요.',
    BATCH_DEPLOYMENT_START_PENDING_OR_UNKNOWN: '같은 전략의 시작 결과가 미확인입니다. 기존 실행 결과를 먼저 확인하세요.',
    BATCH_RUNTIME_OBSERVATION_UNAVAILABLE: '현재 실행 상태를 읽지 못했습니다. 연결 상태를 확인한 뒤 결과를 다시 조회하세요.',
    BATCH_OWNER_RESTARTED_NO_RESUME: '프로그램을 다시 열어 이전 시작 결과가 미확인입니다. 자동으로 재시작하지 않습니다.',
    BATCH_RESULT_PERSISTENCE_UNKNOWN: '시작 결과가 저장되었는지 확인하지 못했습니다. 새 실행 없이 기존 결과를 확인하세요.',
    BATCH_START_NOT_OBSERVED_RUNNING: '시작 요청 후 실제 실행 중인 상태를 아직 확인하지 못했습니다.',
  })[code] || runtimeOperationReason(code);
}
