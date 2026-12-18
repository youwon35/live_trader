import { applyNotificationObservation, recordNotificationEvent } from "../../../packages/design/notification-state.js";
import { reconciliationReferenceView } from "./reconciliationReferenceView.js";
import { runtimeRows } from "./runtimeSelection.js";

const APP = "live_trader";
const SCOPES = ["orders", "risk", "account-reconciliation", "account-refresh", "watchdog", "incidents"];
const PROVIDERS = { kis: "한국투자증권", toss: "토스증권", binance: "Binance 현물", "binance-futures": "Binance 선물", upbit: "Upbit" };
const OPEN_UNCERTAIN = new Set(["unknown", "unknown_cancel_result", "reconciliation_required", "reconcile_required", "partial_unknown"]);
const TERMINAL_ORDER = new Set(["filled", "canceled", "cancelled", "broker_rejected", "expired"]);
const FILLS = new Set(["partial", "partially_filled", "filled", "done", "executed"]);
const WATCHDOG = {
  "Watchdog heartbeat": ["monitor-delayed", "운용 상태 점검이 지연됐습니다.", "자동 상태 감시의 최근 점검을 확인하세요."],
  "시장 데이터 신선도": ["market-data-stale", "실행에 필요한 시세를 확인할 수 없습니다.", "실시간 감시에서 실제 시세와 봉 시각을 확인하세요."],
  "브로커/API 상태": ["active-provider-unavailable", "활성 거래 경로의 연결을 확인하세요.", "운용 중인 공급자의 연결 상태를 확인하세요."],
  "과도 주문 감시": ["order-rate-limit", "최근 주문 시도가 한도를 넘었습니다.", "주문·체결에서 최근 요청을 확인하세요."],
  "재시도 큐": ["order-retry-queue", "처리할 주문이 남아 있습니다.", "주문·체결에서 현재 대기 항목을 확인하세요."],
  "체결 이벤트 동기화": ["execution-sync", "체결 정보를 최신 상태로 확인할 수 없습니다.", "체결 이벤트와 마지막 동기화 시각을 확인하세요."],
};
const INCIDENTS = {
  KILL_CANCEL_INCOMPLETE: ["kill-cleanup-incomplete", "긴급 정지 후 주문 확인이 필요합니다."],
};
const rows = value => Array.isArray(value) ? value : [];
const tag = value => typeof value === "string" && /^[a-z0-9][a-z0-9:._/-]{0,127}$/i.test(value) ? value : "";
const modeName = value => String(value || "").toUpperCase();
const actualTradeMode = mode => ["SMALL_LIVE", "FULL_LIVE", "LIVE"].includes(modeName(mode));
const providerName = provider => PROVIDERS[provider] || "거래 경로 미확인";
const providerId = value => Object.hasOwn(PROVIDERS, value) ? value : "";
const liveScope = provider => ({ environment: "live", ...(provider ? { provider } : {}) });

function stamp(value) {
  if (typeof value !== "string" || !/^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d/.test(value)) return null;
  const number = Date.parse(value.replace(" ", "T"));
  return Number.isFinite(number) ? new Date(number).toISOString() : null;
}

function record(issueCode, title, options) {
  const { scope = liveScope(), scopeLabel = "실거래", severity = "warning", status = "open", observedAt,
    freshness, detail, nextStep, actionTarget = "incidents", actionLabel = "관련 화면으로 이동", evidence } = options;
  return { issueCode, title, scope, scopeLabel, severity, status, observedAt, freshness, detail, nextStep, actionTarget, actionLabel, evidence };
}

function controlIssues(snapshot, observedAt, running) {
  const result = [];
  if (typeof snapshot.kill_switch === "boolean") {
    result.push(record("emergency-stop", "전체 긴급 정지가 작동 중입니다.", {
      severity: "critical", status: snapshot.kill_switch ? "open" : "resolved", observedAt,
      detail: "프로그램이 보고한 전체 긴급 정지 상태입니다.", actionTarget: "overview", actionLabel: "실거래 점검 보기",
    }));
  }
  if (typeof snapshot.central_control?.halted === "boolean") {
    result.push(record("shared-order-halt", "Hub의 공통 주문 차단이 작동 중입니다.", {
      severity: "critical", status: snapshot.central_control.halted ? "open" : "resolved", observedAt,
      detail: "신규 주문에 공통 차단 정책이 적용됩니다.", actionTarget: "overview", actionLabel: "실거래 점검 보기",
    }));
  }
  if ((running && snapshot.new_entries_blocked === true && snapshot.kill_switch === false && snapshot.central_control?.halted === false)
    || snapshot.new_entries_blocked === false) {
    result.push(record("new-entries-blocked", "일반 운용의 신규 진입이 차단됐습니다.", {
      status: snapshot.new_entries_blocked ? "open" : "resolved", observedAt, actionTarget: "automation",
      detail: "앱이 신규 진입 차단을 보고했습니다.", actionLabel: "실거래 운용 보기",
    }));
  }
  return result;
}

function orderIssues(snapshot, snapshotAt) {
  return rows(snapshot.orders).flatMap(row => {
    const order = tag(row?.order_id);
    if (!order || row.dry_run === true || row.state === "dry_run") return [];
    const provider = providerId(row.broker_id);
    const state = String(row.state || "").toLowerCase();
    const uncertain = OPEN_UNCERTAIN.has(state) || OPEN_UNCERTAIN.has(String(row.queue_state || "").toLowerCase());
    if (!uncertain && !TERMINAL_ORDER.has(state)) return [];
    return [record("order-outcome-uncertain", "주문의 처리 결과를 확인해야 합니다.", {
      scope: { ...liveScope(provider), order }, scopeLabel: `실거래 · ${providerName(provider)}`,
      severity: "critical", status: uncertain ? "open" : "resolved", observedAt: stamp(row.updated_at) || snapshotAt,
      detail: "접수·체결 또는 취소 결과를 원천 기록과 대조해야 합니다.",
      nextStep: "같은 주문을 다시 보내기 전에 주문·체결의 대조 결과를 확인하세요.",
      actionTarget: "orders", actionLabel: "주문·체결 보기",
    })];
  });
}

function accountIssues(snapshot, activeProviders, now) {
  const reconciliation = snapshot.reconciliation;
  const references = reconciliationReferenceView(snapshot);
  const accountScopes = snapshot.notification_observation?.account_scopes || {};
  return rows(reconciliation?.accounts).flatMap(row => {
    const provider = providerId(row?.broker_id);
    const account = tag(accountScopes[provider]);
    if (!provider || !account) return [];
    const currency = /^[A-Z]{3,8}$/.test(row.currency || "") ? row.currency : "";
    const scope = { ...liveScope(provider), account, currency };
    const observedAt = stamp(row.observed_at);
    const seconds = Number(row.observation_max_age_seconds);
    const age = observedAt ? now - Date.parse(observedAt) : Infinity;
    const current = row.lookup_status === "success" && row.account_observation_fresh === true
      && seconds > 0 && age >= 0 && age <= seconds * 1000;
    if (row.status === "pass" && current) {
      return [record("account-reconciliation", "계좌 대조 확인", { scope, status: "resolved", observedAt })];
    }
    if (!activeProviders.has(provider) || !["mismatch", "api_required", "capability_unavailable"].includes(row.status)) return [];
    const reference = references.referenceRows.some(item => item.row === row);
    const scopeLabel = ["실거래", providerName(provider), currency, /^[•*]{4}\d{4}$/.test(row.account || "") ? row.account : ""].filter(Boolean).join(" · ");
    return [record("account-reconciliation", "계좌 잔고와 프로그램 기록을 확인하세요.", {
      scope, scopeLabel, observedAt, freshness: current ? "current" : row.lookup_status === "error" ? "unavailable" : "previous",
      detail: reference
        ? "과거 잔고 기준 차이가 있습니다. 해당 거래 경로의 실제 대조 조건을 확인하세요."
        : row.status === "mismatch" ? "브로커와 프로그램의 대조 결과가 일치하지 않습니다." : "현재 운용에 필요한 계좌 대조 근거를 확인하지 못했습니다.",
      actionTarget: "accounts", actionLabel: "계좌 대조 상세 보기",
      evidence: ["계좌·포지션 대조", "실행 준비 및 자동 감시의 대조 항목"],
    })];
  });
}

function positionIssues(snapshot, activeProviders, now) {
  const facts = snapshot.notification_observation;
  const references = reconciliationReferenceView(snapshot);
  return rows(snapshot.reconciliation?.positions).flatMap(row => {
    const provider = providerId(row?.broker_id);
    const account = tag(facts?.account_scopes?.[provider]);
    const instrument = tag(row?.symbol);
    const observedAt = stamp(facts?.position_observed_at?.[provider]);
    const maximumAge = Number(facts?.position_max_age_seconds);
    if (!provider || !account || !instrument) return [];
    const age = observedAt ? now - Date.parse(observedAt) : Infinity;
    const current = maximumAge > 0 && age >= 0 && age <= maximumAge * 1000
      && !rows(snapshot.reconciliation?.errors).some(error => error?.broker_id === provider && ["snapshot", "positions", "position"].includes(error.scope));
    const failed = ["mismatch", "api_required", "capability_unavailable"].includes(row.status);
    if ((!failed || !activeProviders.has(provider)) && (row.status !== "pass" || !current)) return [];
    const reference = references.referenceRows.some(item => item.row === row);
    return [record("position-reconciliation", "보유 포지션과 프로그램 기록을 확인하세요.", {
      scope: { ...liveScope(provider), account, instrument, side: tag(row.position_side) },
      scopeLabel: `실거래 · ${providerName(provider)} · ${instrument}`,
      observedAt, freshness: current ? "current" : "previous",
      detail: reference ? "기존 보유 참고 항목입니다. 실제 실행에 남은 대조 조건을 확인하세요." : "해당 종목의 포지션 확인이 필요합니다.",
      actionTarget: "accounts", actionLabel: "포지션 대조 상세 보기",
      evidence: ["계좌·포지션 대조", "실행 준비 및 자동 감시의 대조 항목"],
    })];
  });
}

function providerIssues(snapshot, activeProviders, snapshotAt) {
  return rows(snapshot.brokers).flatMap(broker => {
    const provider = providerId(broker?.broker_id);
    if (!provider || !activeProviders.has(provider) || typeof broker.order_ready !== "boolean") return [];
    return [record("active-provider-unavailable", "활성 거래 경로의 연결을 확인하세요.", {
      scope: liveScope(provider), scopeLabel: `실거래 · ${providerName(provider)}`,
      severity: "critical", status: broker.order_ready ? "resolved" : "open", observedAt: snapshotAt,
      detail: "운용 중인 공급자의 주문 준비 조건을 확인하세요.", actionTarget: "settings", actionLabel: "연결 설정 보기",
    })];
  });
}

function watchdogIssues(snapshot, running, activeProviders) {
  const watchdog = snapshot.watchdog;
  const observedAt = stamp(watchdog?.last_run);
  // The app re-evaluates a cached Watchdog view on every snapshot. Only the
  // actual scheduled check can supply positive recovery evidence.
  const recorded = snapshot.notification_observation?.watchdog_checks;
  return rows(watchdog?.checks).flatMap(check => {
    const definition = WATCHDOG[check?.label];
    if (!definition || (check.label === "브로커/API 상태" && activeProviders.size)) return [];
    const [code, title, detail] = definition;
    const originalStatus = rows(recorded).find(item => item?.label === check.label)?.status;
    const passConfirmed = check.status === "pass" && originalStatus === "pass" && observedAt;
    const open = (running || code === "order-rate-limit" || code === "order-retry-queue") && ["warn", "fail"].includes(check.status);
    if (!open && !passConfirmed) return [];
    return [record(code, title, {
      status: open ? "open" : "resolved", observedAt, freshness: observedAt && originalStatus === check.status ? "current" : "previous",
      detail, severity: check.status === "fail" ? "critical" : "warning", actionTarget: "automation", actionLabel: "자동 감시 상세 보기",
    })];
  });
}

export function governanceIntegrityOk(integrity) {
  // Accept the store's "ok" and legacy "valid" only when all supplied flags agree.
  return (integrity?.ok === true || integrity?.valid === true)
    && (integrity.ok === undefined || integrity.ok === true)
    && (integrity.valid === undefined || integrity.valid === true);
}

function incidentIssues(snapshot) {
  const latest = new Map();
  for (const incident of rows(snapshot.incidents)) {
    const scoperef = tag(incident?.scopeId);
    if (!scoperef || !Object.hasOwn(INCIDENTS, incident.code)) continue;
    const key = `${incident.code}:${scoperef}`;
    if (!latest.has(key) || (stamp(incident.openedAt) || "") > (stamp(latest.get(key).openedAt) || "")) latest.set(key, incident);
  }
  return [...latest.values()].flatMap(incident => {
    const spec = INCIDENTS[incident?.code];
    const sourceId = tag(incident?.scopeId);
    if (!spec || !sourceId) return [];
    const [code, title] = spec;
    const resolved = incident.state === "RESOLVED" && incident.latestEvent?.actor === "live_trader.runtime";
    if (incident.state === "RESOLVED" && !resolved) return [];
    // Closed incidents need their transition event time. The opened time
    // alone cannot prove a subsequent resolution.
    const observedAt = stamp(resolved ? incident.latestEvent?.occurredAt : incident.openedAt);
    if (resolved && !observedAt) return [];
    return [record(code, title, {
      scope: { ...liveScope(), incidentScope: sourceId }, observedAt, severity: "critical", status: resolved ? "resolved" : "open",
      detail: "긴급 정지 후 미체결 주문의 취소나 상태 확인이 끝나지 않았습니다.",
      actionTarget: "orders", actionLabel: "주문·체결 보기",
    })];
  });
}

function fillHistory(snapshot, observedAt) {
  return rows(snapshot.execution_events?.recent).flatMap(event => {
    const broker = providerId(event?.broker_id);
    const eventId = tag(event?.event_id);
    const kind = String(event?.state || "").toLowerCase();
    const occurredAt = stamp(event?.occurred_at);
    if (!broker || !eventId || !occurredAt || !FILLS.has(kind) || !(Number.isFinite(Number(event.quantity)) && Number(event.quantity) > 0)) return [];
    return [{
      id: `live-fill:${broker}:${eventId}`, sourceApp: APP, recordedAt: observedAt, occurredAt,
      kind: ["partial", "partially_filled"].includes(kind) ? "partial-fill" : "fill",
      title: ["partial", "partially_filled"].includes(kind) ? "실주문 부분 체결이 확인됐습니다." : "실주문 체결이 확인됐습니다.",
      scopeLabel: `실거래 · ${providerName(broker)}`,
      detail: "체결 원천의 기록입니다.", actionTarget: "orders", actionLabel: "주문·체결 보기",
    }];
  });
}

export function applyLiveNotificationSnapshot(state, snapshot, { connectionFailed = false, accountRefreshFailed = false, accountRefreshConfirmedAt = "", now = Date.now() } = {}) {
  const connected = snapshot.api_connected === true;
  const snapshotAt = stamp(snapshot.notification_observation?.observed_at) || stamp(snapshot.generated_at);
  const detectedAt = new Date(now).toISOString();
  let next = state;
  function apply(scopeKey, observedAt, available, complete, issues) {
    next = applyNotificationObservation(next, { sourceApp: APP, scopeKey, observedAt, available, complete, issues });
  }
  if (connectionFailed) {
    apply("server", detectedAt, true, true, [record("connection-unavailable", "프로그램 서버 연결을 확인하세요.", {
      detail: "마지막 문제를 보관하고 있습니다. 진행 중인 거래 상태는 현재 확인할 수 없습니다.",
      observedAt: detectedAt, actionTarget: "overview", actionLabel: "실거래 점검 보기",
    })]);
    for (const key of SCOPES) apply(key, detectedAt, false, false, []);
    for (const key of Object.keys(state.frames)) {
      const [, , scopeKey] = JSON.parse(key);
      if (scopeKey.startsWith("start:")) apply(scopeKey, detectedAt, false, false, []);
    }
    return next;
  }
  if (!connected || !snapshotAt) return next;
  apply("server", snapshotAt, true, true, [record("connection-unavailable", "프로그램 서버 연결", { observedAt: snapshotAt, status: "resolved" })]);
  const runtimes = runtimeRows(snapshot.continuous_runtime).filter(row => row.running === true && actualTradeMode(row.mode));
  const running = Boolean(runtimes.length || snapshot.watchdog?.active_live === true || snapshot.short_live_test_status?.active === true);
  const activeProviders = new Set([
    ...runtimes.map(row => row.brokerId), ...rows(snapshot.watchdog?.active_brokers),
    ...rows(snapshot.orders).filter(row => row && row.dry_run !== true
      && OPEN_UNCERTAIN.has(String(row.queue_state || row.state || "").toLowerCase())).map(row => row.broker_id),
  ].map(providerId).filter(Boolean));
  const completeOrders = Array.isArray(snapshot.orders) && snapshot.orders.length === snapshot.order_queue?.total;
  apply("orders", snapshotAt, Array.isArray(snapshot.orders), completeOrders, orderIssues(snapshot, snapshotAt));
  apply("risk", snapshotAt, typeof snapshot.kill_switch === "boolean", typeof snapshot.kill_switch === "boolean" && typeof snapshot.central_control?.halted === "boolean", controlIssues(snapshot, snapshotAt, running));
  const accountRows = rows(snapshot.reconciliation?.accounts);
  const scopedRows = accountRows.filter(row => activeProviders.has(row.broker_id));
  const completeAccounts = Array.isArray(snapshot.reconciliation?.accounts) && !accountRefreshFailed
    && snapshot.reconciliation?.summary?.account_count === accountRows.length
    && snapshot.reconciliation.summary.error_count === 0
    && [...activeProviders].every(provider => scopedRows.some(row => provider === row.broker_id
      && row.lookup_status === "success" && row.account_observation_fresh === true));
  apply("account-reconciliation", accountRefreshFailed ? detectedAt : snapshotAt,
    !accountRefreshFailed && Array.isArray(snapshot.reconciliation?.accounts), completeAccounts,
    accountRefreshFailed ? [] : [...accountIssues(snapshot, activeProviders, now), ...positionIssues(snapshot, activeProviders, now)]);
  const accountReadStamp = stamp(accountRefreshConfirmedAt);
  const accountRefreshIssue = accountRefreshFailed || accountReadStamp
    ? [record("account-refresh-unconfirmed", "요청한 계좌 확인을 완료하지 못했습니다.", {
      observedAt: accountRefreshFailed ? detectedAt : accountReadStamp,
      freshness: accountRefreshFailed ? "unavailable" : "current", status: accountRefreshFailed ? "open" : "resolved",
      detail: "마지막 조회 자료를 보존하고 있습니다.", actionTarget: "accounts", actionLabel: "계좌·잔고 보기",
    })] : [];
  apply("account-refresh", accountRefreshFailed ? detectedAt : snapshotAt, true, true, accountRefreshIssue);
  const fullWatchdog = Array.isArray(snapshot.watchdog?.checks) && snapshot.watchdog.checks.length === snapshot.watchdog.check_count;
  apply("watchdog", snapshotAt, Array.isArray(snapshot.watchdog?.checks), fullWatchdog, [...watchdogIssues(snapshot, running, activeProviders), ...providerIssues(snapshot, activeProviders, snapshotAt)]);
  const verified = Array.isArray(snapshot.incidents) && governanceIntegrityOk(snapshot.live_governance?.integrity);
  apply("incidents", snapshotAt, verified, verified, incidentIssues(snapshot));
  for (const issue of Object.values(state.conditions)) {
    if (issue.issueCode !== "requested-start-blocked" || issue.status !== "open") continue;
    const [, , scopeKey] = JSON.parse(issue.frameId);
    const scope = Object.fromEntries(JSON.parse(issue.conditionId)[3]);
    const actual = runtimes.some(row => row.deploymentId === scope.deployment
      && (!scope.provider || row.brokerId === scope.provider));
    apply(scopeKey, snapshotAt, true, true, [{ ...issue, scope, status: actual ? "resolved" : "open",
      freshness: actual ? "current" : "previous", observedAt: actual ? snapshotAt : issue.observedAt }]);
  }
  for (const event of fillHistory(snapshot, snapshotAt)) next = recordNotificationEvent(next, event);
  return next;
}

export function recordLiveStartResult(state, result, context = {}, now = Date.now()) {
  const deployment = tag(context.id);
  if (!deployment || !actualTradeMode(context.mode) || !result || result.cancelled || result.busy
    || result.ok !== false) return state;
  const safeProvider = providerId(context.brokerId);
  const observedAt = new Date(now).toISOString();
  return applyNotificationObservation(state, {
    sourceApp: APP, scopeKey: `start:${deployment}`, observedAt, available: true, complete: true,
    issues: [record("requested-start-blocked", result.outcomeUnknown ? "운용 시작의 처리 결과를 확인해야 합니다." : "요청한 실거래 시작이 보류됐습니다.", {
      scope: { ...liveScope(safeProvider), deployment }, scopeLabel: `실거래 시작 · ${providerName(safeProvider)}`,
      observedAt,
      detail: result.outcomeUnknown ? "요청이 처리됐는지 현재 확인할 수 없습니다." : "요청한 운용의 시작 조건을 충족하지 못했습니다.",
      nextStep: "실거래 운용에서 선택한 배포의 제약과 필요한 확인 절차를 확인하세요.",
      actionTarget: "automation", actionLabel: "실거래 운용 보기",
    })],
  });
}

export function recordLiveSettingResult(state, outcome, { id, title }, now = Date.now()) {
  if (!outcome) return state;
  const recordedAt = new Date(now).toISOString();
  return recordNotificationEvent(state, {
    id, recordedAt, occurredAt: recordedAt, sourceApp: APP,
    kind: "setting-result", severity: outcome.status === "saved" ? "info" : "warning",
    scope: liveScope(), scopeLabel: title, title: `${title} · ${outcome.label}`,
    detail: outcome.detail, actionTarget: "risk", actionLabel: "리스크 정책 보기",
  });
}
