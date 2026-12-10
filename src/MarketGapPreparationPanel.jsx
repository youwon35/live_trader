import * as React from 'react';

function MarketGapProgress({ completed, total }) {
  const measured = Number.isSafeInteger(completed) && Number.isSafeInteger(total)
    && total > 0 && completed >= 0 && completed <= total;
  return <div className="market-gap-progress">
    <p role="status">공개 체결 자료 확인 중{measured && ` · ${completed} / ${total}개 종목`}</p>
    <progress aria-label="공개 체결 자료 확인 종목 수" value={measured ? completed : undefined} max={measured ? total : undefined} />
  </div>;
}

const historicalLabel = (row) => row.status === 'WARNING' ? row.currentIdleWarning && !row.recentDeadlineMisses ? '최근 체결 공백이 시가 기한보다 김' : '기한 안 체결이 없는 구간 관측'
  : row.status === 'OBSERVED' ? '최근 관측 구간 내 체결 확인' : '관측 자료 부족';
const preparationLabel = {
  PREPARING: '공개 체결 자료 확인 중', REVIEW: '종목별 관측 검토 필요',
  CONTINUING: '기존 시작 조건 확인 중', FAILED: '준비 결과 확인 실패', EXPIRED: '관측 유효시간 만료',
};
export default function MarketGapPreparationPanel({ views = {}, onCancel, onContinue, onOpen, compact = false }) {
  return Object.values(views).filter((view) => !['COMPLETE', 'CANCELLED'].includes(view.phase)).map((view) => (
    <section key={view.scopeKey} className="panel" aria-label="종목별 최근 체결 공백" data-testid="market-gap-preparation">
      <strong>{view.label || '선택한 구성'} · 최근 체결 공백</strong>
      {compact ? <div className="panel-action-line"><span role="status">{preparationLabel[view.phase] || '상태 미확인'}</span>
        {onOpen && <button type="button" className="secondary-button" onClick={onOpen}>준비 검토로 이동</button>}</div>
        : view.phase === 'PREPARING' ? <MarketGapProgress completed={view.completedMembers} total={view.memberCount} />
        : view.phase === 'REVIEW' ? <>
          {view.result?.members?.length ? <ul>{view.result.members.map((row) => <li key={row.strategyInstanceId}>
            <strong>{row.symbol}</strong> · {historicalLabel(row)}
          </li>)}</ul> : <p>최근 체결 자료를 확인하지 못했습니다. 유동성을 확인하거나 나중에 다시 준비해 주세요.</p>}
          <p>체결이 드문 종목은 구성을 다시 확인하세요. 현재 관측만으로 검증 통과를 보장하지 않습니다.</p>
          <button type="button" className="primary-button" onClick={() => onContinue(view.scopeKey)}>기존 시작 절차 계속</button>
          {view.result?.members?.length > 0 && <details className="ts-disclosure"><summary>관측·계산 근거</summary>
            <p>최근 네 번의 5분봉 시작 구간을 관측했습니다.</p>
            <ul>{view.result.members.map((row) => <li key={row.strategyInstanceId}><strong>{row.symbol}</strong>
              {row.sampleBoundaries?.[0]?.boundaryUtc && <p>관측한 봉 시작 {row.sampleBoundaries[0].boundaryUtc} ~ {row.sampleBoundaries.at(-1).boundaryUtc}</p>}
              {Number.isFinite(row.openingLimitSeconds) && <> · 원래 시가 기한 {row.openingLimitSeconds}초</>}
              {Number.isFinite(row.latestTrade?.idleSeconds) && <> · 최근 체결 후 {row.latestTrade.idleSeconds.toFixed(1)}초</>}
              {row.sixHourScenario && (row.recentDeadlineMisses > 0 ? <p>같은 누락이 6시간에 발생한다고 가정한 최대 관측률 {(row.sixHourScenario.upperBoundIfTheseMissesOccurred * 100).toFixed(2)}% · 원래 기준 {(row.sixHourScenario.coverageThreshold * 100).toFixed(0)}%. 시가 기한을 놓친 판단은 관측률과 별개로 최종 검증을 막을 수 있습니다.</p> : <p>6시간 검증 통과 여부 미확인 · 원래 관측률 기준 {(row.sixHourScenario.coverageThreshold * 100).toFixed(0)}%.</p>)}
            </li>)}</ul>
          </details>}
        </> : <p role="status">{preparationLabel[view.phase] || '준비 상태 미확인'}{view.phase !== 'CONTINUING' && ' · 현재 구성으로 다시 확인해 주세요.'}</p>}
      {!compact && ['PREPARING', 'REVIEW'].includes(view.phase) && <button type="button" className="secondary-button" onClick={() => onCancel(view.scopeKey)}>준비 취소</button>}
    </section>
  ));
}
