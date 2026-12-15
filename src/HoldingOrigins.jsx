import * as React from 'react';
import {brokerLabel} from './ReconciliationChanges.jsx';
import {holdingOrigins} from './holdingOrigins.js';

export default function HoldingOrigins({snapshot, issues, fresh}) {
  const rows = holdingOrigins(snapshot, issues);
  if (!rows.length) return null;
  return <details className="ts-disclosure">
    <summary className="ts-disclosure-summary">주식·현물 보유 구분 · {rows.length}개{fresh && snapshot.api_connected === true ? '' : ' · 최근 잔고 재조회 필요'}</summary>
    <p className="workflow-copy">계좌에는 직접 매수분과 자동매매분이 함께 표시됩니다. 원장 수량은 매도 가능 수량이 아닙니다. 전략별 주문과 체결로 확인한 수량만 자동매매에 사용할 수 있습니다.</p>
    <div className="ts-disclosure-body">
      {rows.map((row,index)=><div className="compact-row reconciliation-entry" key={[row.broker,row.symbol,row.currency,index].join('/')}>
        <strong>{brokerLabel(row.broker)} · {row.symbol || '종목 미확인'} {row.currency} · {row.label}</strong>
        <span>계좌 조회 수량 {row.observed} · 앱 원장 {row.ledger}</span>
      </div>)}
    </div>
  </details>;
}
