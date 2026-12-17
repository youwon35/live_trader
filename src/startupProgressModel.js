import { summarizeDiagnostics } from '../../../packages/design/diagnostic-state.js';

export const STARTUP_STEPS = Object.freeze([
  { id: "connection", label: "프로그램 서버 연결", route: "settings" },
  { id: "preferences", label: "저장된 화면 설정 읽기", route: "settings" },
  { id: "strategies", label: "저장된 운용 전략 읽기", route: "gate" },
  { id: "accounts", label: "초기 계좌·잔고 조회", route: "accounts" },
]);

export const startupInitial = (runId = 0, startedAt = 0) => ({
  runId, startedAt,
  steps: Object.fromEntries(STARTUP_STEPS.map(row => [row.id, { state: "pending", attempt: 0 }])),
  completedAt: null,
  checkedAt: null,
});

export function startupTransition(state, event) {
  if (!Number.isFinite(event?.at) || event.at < 0) return state;
  if (event.type === 'restart') return event.runId > state.runId ? startupInitial(event.runId, event.at) : state;
  if (event.runId !== state.runId || !Object.hasOwn(state.steps, event.id)) return state;
  const previous = state.steps[event.id];
  const newAttempt = event.type === 'begin' || event.type === 'blocked';
  if (newAttempt ? event.attempt <= previous.attempt : event.type !== 'finish'
    || previous.state !== 'running' || event.attempt !== previous.attempt) return state;
  const stateName = event.type === 'begin' ? 'running' : event.type === 'blocked' ? 'unavailable' : event.state;
  const step = { state: stateName, attempt: event.attempt, detail: event.detail, observedAt: event.observedAt,
    ...(event.route ? { route: event.route } : {}) };
  const steps = { ...state.steps, [event.id]: step };
  const { total, processed } = summarizeDiagnostics(Object.values(steps));
  return { ...state, steps, startedAt: newAttempt && state.completedAt !== null ? event.at : state.startedAt,
    completedAt: processed === total ? event.at : null,
    checkedAt: processed === total ? event.checkedAt : null };
}

export function startupView(state) {
  const rows = STARTUP_STEPS.map(row => ({ ...row, ...state.steps[row.id] }));
  return { rows, ...summarizeDiagnostics(rows), checkedAt: state.checkedAt };
}

export function startupStrategyObservation(snapshot) {
  // strategy_rows supplies examples when there are no saved artifacts.
  // Match contracts._is_ui_demo_artifact, independently of trading permissions.
  const count = snapshot.strategies.filter(row => {
    if (row.ui_demo_only === true || row.sample === true) return false;
    return ![row.artifact_origin, row.source_path, row.artifact_source_path]
      .some(value => ["live-trader-ui-demo", "sample"].includes(String(value ?? "").trim().toLowerCase()));
  }).length;
  if (!count && snapshot.strategies.length) {
    return { ok: true, review: true, detail: "저장된 운용 전략이 없습니다. 예시 전략은 집계에서 제외했습니다." };
  }
  return count > 0
    ? { ok: true, detail: `저장된 전략 목록 ${count}개를 불러왔습니다.` }
    : { ok: true, review: true, detail: "등록된 운용 전략이 없습니다." };
}

export function startupAccountObservation(result) {
  const summary = result?.snapshot?.reconciliation?.summary;
  const accounts = result?.snapshot?.reconciliation?.accounts;
  if (typeof result?.ok !== "boolean" || !Array.isArray(accounts) || !summary
      || accounts.length !== summary.account_count
      || !accounts.every(row => row && typeof row === "object" && !Array.isArray(row))
      || !Number.isInteger(summary.account_count) || summary.account_count < 0
      || !Number.isInteger(summary.error_count) || summary.error_count < 0
      || !Number.isInteger(summary.api_required_count) || summary.api_required_count < 0
      || !Number.isFinite(Date.parse(summary.last_run || ""))) {
    return { ok: false, unavailable: true, detail: "계좌 조회 결과를 확인하지 못했습니다." };
  }
  if (summary.api_required_count > 0 || summary.account_count === 0) {
    return { ok: false, route: "settings", observedAt: summary.last_run, detail: "연결 정보가 필요한 계좌가 있습니다." };
  }
  if (summary.error_count !== 0 || summary.api_required_count !== 0) {
    return { ok: false, observedAt: summary.last_run, detail: "일부 계좌의 잔고 조회를 완료하지 못했습니다." };
  }
  if (result.syncWarning) {
    return { ok: true, review: true, observedAt: summary.last_run, detail: "잔고를 읽었습니다. 체결 동기화 상태를 확인하세요." };
  }
  // Startup reports reads. Reconciliation remains part of the trading preflight.
  return { ok: true, observedAt: summary.last_run, detail: "계좌·잔고 자료를 읽었습니다. 대조 결과는 계좌·잔고에서 확인할 수 있습니다." };
}
