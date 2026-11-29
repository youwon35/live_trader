import React, { useCallback, useEffect, useReducer, useRef, useState } from 'react';
import { startupInitial, startupTransition, startupView } from './startupProgressModel.js';
import './StartupProgress.css';

const statusLabels = {
  pending: '대기',
  running: '확인 중',
  done: '완료',
  failed: '읽기 실패',
  review: '확인 필요',
};

const actionLabels = {
  settings: '설정 열기',
  gate: '운용 전략 열기',
  accounts: '계좌·잔고 열기',
};

export function useStartupProgress() {
  const [state, dispatch] = useReducer(startupTransition, undefined, startupInitial);
  const started = useRef(performance.now());
  const [now, setNow] = useState(() => performance.now());

  useEffect(() => {
    if (state.completedAt !== null) return;
    const timer = setInterval(() => setNow(performance.now()), 1000);
    return () => clearInterval(timer);
  }, [state.completedAt]);

  const restart = useCallback(() => {
    started.current = performance.now();
    setNow(started.current);
    dispatch({ type: 'restart' });
  }, []);
  const begin = useCallback(id => dispatch({ type: 'begin', id, at: performance.now() }), []);
  const finish = useCallback((id, ok, detail, { review = false, route } = {}) => {
    dispatch({ type: ok ? review ? 'review' : 'done' : 'fail', id, detail, route, at: performance.now() });
  }, []);

  return {
    ...startupView(state),
    restart,
    begin,
    finish,
    elapsedSeconds: Math.max(0, Math.floor(((state.completedAt ?? now) - started.current) / 1000)),
  };
}

export default function StartupProgress({ view, onRecheck, recheckDisabled, onRetryConnection, onRetryPreferences, onRetryAccounts, onNavigate }) {
  const retry = { connection: onRetryConnection, preferences: onRetryPreferences, accounts: onRetryAccounts };
  const checking = view.rows.some(row => row.status === 'running' || row.status === 'pending');
  const status = checking ? '확인 중' : view.failed || view.review ? '확인 필요' : '기본 준비 완료';

  return <section className={`startup-progress ${view.failed ? 'is-failed' : view.review ? 'is-review' : view.ready ? 'is-ready' : 'is-loading'}`}
    aria-labelledby="live-startup-heading">
    <div className="startup-progress-heading">
      <div>
        <h2 id="live-startup-heading">시작 점검</h2>
        <p role="status">{status} · {view.completed}/{view.total}단계 완료 · {view.elapsedSeconds}초 경과</p>
      </div>
      {onRecheck && <button type="button" className="secondary-button"
        disabled={checking || recheckDisabled} onClick={onRecheck}>다시 점검</button>}
    </div>
    <progress max="100" value={view.percent} aria-label="초기 점검 단계 완료율" />
    <ol>{view.rows.map(row => {
      const needsAction = row.status === 'failed' || row.status === 'review';
      const retryStep = retry[row.id];
      return <li key={row.id} data-status={row.status}>
        <div>
          <span>{row.label}</span>
          <strong>{statusLabels[row.status]}</strong>
          {needsAction && typeof retryStep === 'function' && <button type="button" className="secondary-button"
            aria-label={`${row.label} 다시 조회`} onClick={retryStep}>다시 조회</button>}
          {needsAction && typeof onNavigate === 'function' && <button type="button" className="secondary-button"
            onClick={() => onNavigate(row.route)}>{actionLabels[row.route]}</button>}
        </div>
        {row.detail && <p>{row.detail}</p>}
      </li>;
    })}</ol>
    <small>주문을 시작하기 위한 확인은 ‘실거래 점검’에서 진행합니다.</small>
  </section>;
}
