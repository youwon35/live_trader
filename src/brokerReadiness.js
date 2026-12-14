import { diagnosticBrokers } from "./orderDiagnostics.js";
import { ordinaryExecutionView } from "./executionAvailability.js";

export const checks = {
  api: "API 연결", balance: "잔고 조회", orders: "신규 주문",
  unresolved: "미해결 주문", fills: "체결 확인", fees: "수수료",
};

const ids = Object.keys(diagnosticBrokers);
const states = new Set(["verified", "attention", "blocked", "unknown"]);
const validTime = value => typeof value === "string"
  && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(value)
  && Number.isFinite(Date.parse(value));
const invalid = () => { throw new Error("진단 자료를 확인할 수 없습니다."); };

export function readBrokerReport(data, revision, now = Date.now()) {
  if (data?.ok !== true || data.version !== 1 || data.observation_only !== true
    || data.authority_granted !== false || !Number.isSafeInteger(revision) || revision < 0
    || data.account_revision !== revision || !validTime(data.as_of)
    || Date.parse(data.as_of) > now || now - Date.parse(data.as_of) > 40000
    || !Array.isArray(data.brokers) || data.brokers.length !== ids.length) invalid();
  return ids.map(id => {
    const source = data.brokers.find(row => row?.broker_id === id);
    const row = { broker_id: id };
    for (const key of Object.keys(checks)) {
      const item = source?.[key];
      if (!states.has(item?.status) || typeof item.label !== "string" || !item.label.trim()
        || typeof item.detail !== "string" || !item.detail.trim()
        || (item.observed_at != null && (!validTime(item.observed_at)
          || Date.parse(item.observed_at) > Date.parse(data.as_of)))
        || (key === "orders" && item.status === "verified")) invalid();
      const current = key === "api" || key === "balance";
      if (current && item.status === "verified" && !item.observed_at) invalid();
      const historical = key === "fees" || key === "fills";
      row[key] = (current || historical) && item.observed_at && now - Date.parse(item.observed_at) > 60000
        && item.status === "verified"
        ? historical
          ? { ...item, status: "attention", detail: item.detail + " 최근 체결 후 60초가 지났습니다." }
          : { ...item, status: "unknown", label: "기록 만료", detail: "조회 후 60초가 지났습니다. 계좌·잔고에서 다시 조회하세요." }
        : item;
    }
    if (row.api.status !== "verified" && row.balance.status === "verified") invalid();
    return row;
  });
}

// These are vetoes from the existing app snapshot. No value here can enable execution.
export function orderDisplay(row, snapshot) {
  const control = snapshot?.central_control;
  const shared = control?.sharedOrderHalt;
  const scopes = control?.scopedKills;
  const blocked = (label, detail) => ({ status: "blocked", label, detail });
  const unknown = { status: "unknown", label: "제어 미확인", detail: "현재 주문 정지 상태를 확인할 수 없습니다." };
  if (snapshot?.api_connected !== true) return unknown;
  if (snapshot.kill_switch === true || snapshot.emergency_stop?.active === true) {
    return blocked("긴급 정지", "프로그램의 주문 정지가 적용 중입니다.");
  }
  if (shared?.available === false) return unknown;
  if (control?.globalKill === true || shared?.halted === true || control?.halted === true) {
    return blocked("긴급 정지", "프로그램 또는 공통 주문 정지가 적용 중입니다.");
  }
  if (scopes?.["app:live_trader"] || scopes?.["route:" + row.broker_id]) {
    return blocked("경로 정지", "중앙 제어에서 이 앱 또는 거래 경로를 정지했습니다.");
  }
  if (snapshot.kill_switch_rearm_required === true) {
    return blocked("재승인 필요", "정지 해제 후 운영자 재승인이 필요합니다.");
  }
  if (snapshot.new_entries_blocked === true) {
    return blocked("신규 차단", "현재 운용 설정에서 신규 진입을 차단했습니다.");
  }
  if (row.orders.status === "blocked") return row.orders;
  const route = ordinaryExecutionView(snapshot);
  if (!route.known) return unknown;
  if (!route.liveDispatchAvailable) {
    return blocked("전송 보류", "일반 자동매매 전송을 보류 중입니다. 아래 실행 범위와 주문 대기열을 확인하세요.");
  }
  if (snapshot.dry_run === true || (snapshot.mode && !["SMALL_LIVE", "FULL_LIVE"].includes(snapshot.mode))) {
    return blocked("운용 제한", "현재 모드에서는 일반 실주문을 전송할 수 없습니다.");
  }
  if (snapshot.operator_confirmed === false) return blocked("승인 필요", "운용자 확인이 필요합니다.");
  if (snapshot.kill_switch !== false || snapshot.emergency_stop?.active !== false
    || snapshot.kill_switch_rearm_required !== false || control?.halted !== false || control?.globalKill !== false
    || shared?.available !== true || shared.halted !== false || !Number.isSafeInteger(shared.revision) || shared.revision < 0
    || !scopes || typeof scopes !== "object" || Array.isArray(scopes)) {
    return unknown;
  }
  if (row.api.status !== "verified" || row.balance.status !== "verified") {
    return { status: "attention", label: "조회 필요", detail: "최근 계좌 응답과 잔고를 모두 확인해야 합니다." };
  }
  return row.orders;
}
