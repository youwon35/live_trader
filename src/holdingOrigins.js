// Reconciliation compares two observations. Neither observation allocates a sell budget.
const brokers = new Set(['kis', 'toss', 'binance', 'upbit']);
const quantity = n => Number.isFinite(n) && n >= 0 ? String(n) : '미확인';
const labels = {
  EXISTING_HOLDING: '기존 보유 · 사용자 확인',
  EXTERNAL_TRADE: '외부 거래 · 사용자 확인',
  TRANSFER: '외부 입고 · 사용자 확인',
};

export function holdingOrigins(snapshot, issues = []) {
  const positions = snapshot?.reconciliation?.positions;
  if (!Array.isArray(positions)) return [];
  const rows = positions.filter(row => brokers.has(row?.broker_id));
  const counts = new Map();
  const key = row => JSON.stringify([row.broker_id, row.symbol]);
  for (const row of rows) counts.set(key(row), (counts.get(key(row)) || 0) + 1);
  return rows.map(row => {
    const { broker_id: broker, symbol, currency, program_source: source,
      program_qty_value: before, broker_qty_value: after } = row;
    const entry = { broker, symbol, currency, observed: quantity(after),
      ledger: source === 'missing' && before === 0 ? '기록 없음' : quantity(before) };
    if (snapshot.api_connected !== true || !symbol || !currency || row.comparison_issue || row.position_side
        || !['pass','mismatch'].includes(row.status) || counts.get(key(row)) !== 1
        || [before,after].some(q => !Number.isFinite(q) || q < 0)) {
      return {...entry, label: '계좌·수량 확인 필요'};
    }
    if (source === 'missing' && before === 0 && after > 0 && row.status === 'mismatch') {
      const matched = issues.filter(issue => issue.kind === 'position' && issue.brokerId === broker
        && issue.symbol === symbol && issue.currency === currency && !issue.side && issue.source === source
        && issue.before === before && issue.after === after && issue.reviewFingerprint);
      const review = matched.length === 1 && matched[0];
      const confirmed = review?.reviewed === true && Object.hasOwn(labels, review.reviewReason);
      return {...entry, label: confirmed ? labels[review.reviewReason] : '계좌에만 있음 · 매수 경로 미확인'};
    }
    if (source === 'event_poll' || source === 'broker_snapshot')
      return {...entry, label: '과거 조회 수량 · 자동매매 귀속 미확인'};
    if (row.status === 'mismatch')
      return {...entry, label: after > before ? '원장 초과 보유 · 초과분 귀속 미확인' : '수량 차이 · 체결 내역 확인 필요'};
    return {...entry, label: '원장 수량 일치 · 전략별 체결 확인 필요'};
  });
}
