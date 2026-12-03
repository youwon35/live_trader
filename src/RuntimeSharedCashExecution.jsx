import React from 'react';

const states = {
  WAITING_OPEN: '동기화된 시가 대기',
  WAITING_PREFLIGHT: '주문 전 점검 대기',
  WAITING_SALE_TERMINAL: '매도 주문 종결 확인 중',
  WAITING_ORDER_TERMINAL: '매수 주문 종결 확인 중',
  WAITING_SETTLED_CASH: '정산 현금 확인 대기',
  PURCHASES_STAGED: '후속 매수 준비',
  RECONCILIATION_REQUIRED: '주문·체결 대조 필요',
  EXPIRED_PENDING_RECONCILIATION: '재조정 시점 만료 · 주문 대조 필요',
  CAPITAL_SCOPE_BUSY: '앞선 재조정이 같은 소유 자금을 사용 중',
  ROUND_ALREADY_ADVANCED: '재조정 원장 갱신 확인 중',
  NO_SETTLED_SALE: '정산된 매도 없음',
  COMPLETE: '재조정 회차 종결',
  STOPPED: '재조정 중지',
  EXPIRED: '재조정 시점 만료',
  CONFLICT: '재조정 증빙 불일치',
  BLOCKED: '재조정 실행 차단',
};

const reviewStates = new Set([
  'WAITING_SALE_TERMINAL', 'WAITING_ORDER_TERMINAL', 'WAITING_SETTLED_CASH',
  'RECONCILIATION_REQUIRED', 'EXPIRED_PENDING_RECONCILIATION', 'CAPITAL_SCOPE_BUSY', 'CONFLICT',
]);

export default function RuntimeSharedCashExecution({ execution, onOpenReconciliation }) {
  if (!execution?.status) return null;
  const { status, reason, opening, count, settlement } = execution;
  return (
    <div className="runtime-shared-cash" role="group" aria-label="공유 현금 재조정 주문·정산">
      <strong>{Object.hasOwn(states, status) ? states[status] : '주문·정산 상태 확인 필요'}</strong>
      {typeof opening === 'string' && opening && <small><time dateTime={opening}>{opening}</time></small>}
      {status === 'PURCHASES_STAGED' && Number.isInteger(count) && count > 0 && <small>준비한 매수 {count}건</small>}
      {settlement && <small>정산 기준 배포 소유 현금 {settlement.ownedCash} {settlement.quoteCurrency} · <time dateTime={settlement.asOf}>{settlement.asOf}</time></small>}
      {typeof reason === 'string' && reason && <small>{reason}</small>}
      {reviewStates.has(status) && onOpenReconciliation && (
        <div><button className="ts-action-button" type="button" onClick={onOpenReconciliation}>계좌·주문 대조 보기</button></div>
      )}
    </div>
  );
}
