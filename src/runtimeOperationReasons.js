const messages = {
  "runtime-account-already-running-another-deployment": "같은 계좌에서 다른 운용이 실행 중입니다. 실행 중인 운용을 확인한 뒤 이 운용의 시작 조건을 다시 확인하세요.",
  "runtime-account-native-start-read-inflight": "같은 계좌의 시작 확인이 진행 중입니다. 원래 요청의 결과를 먼저 확인하세요.",
  "runtime-account-native-prepared-start-pending": "같은 계좌의 이전 시작 준비가 남아 있습니다. 해당 준비 또는 실행 결과를 먼저 확인하세요.",
  "runtime-account-owned-stop-cleanup-reconciliation-required": "같은 계좌의 중지 후 주문 대조가 남아 있습니다. 중지 결과를 먼저 확인하세요.",
  "runtime-account-prior-dispatch-reconciliation-required": "같은 계좌의 이전 주문 결과를 먼저 대조하세요.",
  "kis-account-shared-market-feed-owner-unavailable": "한국투자증권 계좌의 국내·해외 운용에 필요한 공용 시세 연결 조건을 확인하지 못했습니다.",
};

export function runtimeOperationReason(reason) {
  const value = typeof reason === "string" ? reason.trim() : "";
  return Object.hasOwn(messages, value) ? messages[value] : value;
}
