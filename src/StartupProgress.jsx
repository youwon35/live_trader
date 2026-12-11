import React, { useCallback, useEffect, useReducer, useRef, useState } from 'react';
import { createDiagnosticChecklist } from '../../../packages/design/diagnostic-checklist.js';
import '../../../packages/design/diagnostic-checklist.css';
import { startupInitial, startupTransition, startupView } from './startupProgressModel.js';
import './StartupProgress.css';

const DiagnosticChecklist = createDiagnosticChecklist(React);
const actionLabels = { settings: '설정 열기', gate: '운용 전략 열기', accounts: '계좌·잔고 열기' };

export function useStartupProgress() {
  const [state, dispatch] = useReducer(startupTransition, null, () => startupInitial(0, performance.now()));
  const run = useRef(0);
  const attempt = useRef(0);
  const [now, setNow] = useState(() => performance.now());

  useEffect(() => {
    if (state.completedAt !== null) return;
    const timer = setInterval(() => setNow(performance.now()), 1000);
    return () => clearInterval(timer);
  }, [state.completedAt]);

  const restart = useCallback(() => {
    const at = performance.now();
    const runId = ++run.current;
    dispatch({ type: 'restart', runId, at });
    setNow(at);
    return runId;
  }, []);
  const begin = useCallback((id, runId = run.current) => {
    const ticket = { id, runId, attempt: ++attempt.current };
    const at = performance.now();
    dispatch({ type: 'begin', ...ticket, at });
    setNow(at);
    return ticket;
  }, []);
  const finish = useCallback((ticket, { ok, review, unavailable, detail, route, observedAt }) => {
    const state = ok ? review ? 'warning' : 'ok' : unavailable ? 'unavailable' : 'error';
    dispatch({ type: 'finish', ...ticket, state, detail, route, observedAt, at: performance.now(), checkedAt: Date.now() });
  }, []);
  const block = useCallback((id, runId, detail, route) => {
    dispatch({ type: 'blocked', id, runId, attempt: ++attempt.current, detail, route, at: performance.now(), checkedAt: Date.now() });
  }, []);

  return { ...startupView(state), restart, begin, finish, block,
    elapsedSeconds: Math.max(0, Math.floor(((state.completedAt ?? now) - state.startedAt) / 1000)) };
}

export default function StartupProgress({ view, onRecheck, recheckDisabled, onRetryConnection, onRetryPreferences, onRetryAccounts, onNavigate }) {
  const retry = { connection: onRetryConnection, preferences: onRetryPreferences, accounts: onRetryAccounts };
  const rows = view.rows.map(row => {
    if (!['warning', 'error', 'unavailable'].includes(row.state)) return row;
    return { ...row, action: <>
      {retry[row.id] && <button type="button" className="secondary-button" disabled={recheckDisabled}
        aria-label={`${row.label} 다시 조회`} onClick={retry[row.id]}>다시 조회</button>}
      {onNavigate && <button type="button" className="secondary-button"
        onClick={() => onNavigate(row.route)}>{actionLabels[row.route]}</button>}
    </> };
  });
  return <DiagnosticChecklist className="startup-progress" ariaLabel="시작 점검" rows={rows}
    checkedAt={view.checkedAt} onRetry={onRecheck} busy={recheckDisabled || view.processed < view.total}
    subtitle={`${view.elapsedSeconds}초 경과`}>
    <p className="startup-progress-note">주문을 시작하기 위한 확인은 ‘실거래 점검’에서 진행합니다.</p>
  </DiagnosticChecklist>;
}
