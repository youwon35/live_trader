import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import test from 'node:test';
import { runInNewContext } from 'node:vm';
import { transformSync } from 'esbuild';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createDiagnosticChecklist } from '../../../packages/design/diagnostic-checklist.js';
import { startupInitial, startupTransition, startupView, startupAccountObservation, startupStrategyObservation } from '../src/startupProgressModel.js';

function begin(state, id, at) {
  return startupTransition(state, { type: 'begin', id, at, runId: state.runId, attempt: state.steps[id].attempt + 1 });
}

function finish(state, id, at, changes = {}) {
  return startupTransition(state, { type: 'finish', id, at, checkedAt: at * 1000, runId: state.runId,
    attempt: state.steps[id].attempt, state: 'ok', ...changes });
}

function finishOtherSteps(ids) {
  return ids.reduce((state, id, index) => finish(begin(state, id, index + 1), id, index + 2), startupInitial());
}

test('actual requests advance one or more matching rows, never by elapsed time', () => {
  let state = startupInitial();
  assert.equal(startupView(state).processed, 0);
  state = begin(state, 'connection', 600000);
  state = begin(state, 'preferences', 600000);
  assert.equal(startupView(state).processed, 0);
  state = finish(state, 'preferences', 600001);
  assert.equal(startupView(state).processed, 1);
  assert.equal(finish(state, 'preferences', 600002), state);
  state = finish(state, 'connection', 600010);
  state = finish(begin(state, 'strategies', 600011), 'strategies', 600012);
  assert.equal(startupView(state).phase, 'pending');
  state = finish(begin(state, 'accounts', 600013), 'accounts', 700000);
  assert.equal(startupView(state).processed, 4);
  assert.equal(state.completedAt, 700000);
});

test('a failed read stops the timer and retry tracks a new attempt', () => {
  let state = finishOtherSteps(['connection', 'preferences', 'strategies']);
  state = finish(begin(state, 'accounts', 150), 'accounts', 200, { state: 'error', detail: 'safe' });
  assert.equal(startupView(state).processed, 4);
  assert.equal(startupView(state).counts.error, 1);
  assert.equal(state.completedAt, 200);
  const previous = state.steps.accounts.attempt;
  state = begin(state, 'accounts', 250);
  assert.equal(state.completedAt, null);
  assert.equal(state.startedAt, 250);
  assert.equal(finish(state, 'accounts', 260, { attempt: previous }), state);
  for (const at of [undefined, NaN, Infinity, -1]) assert.equal(finish(state, 'accounts', at), state);
  state = finish(state, 'accounts', 300);
  assert.equal(startupView(state).phase, 'ok');
  assert.equal(state.checkedAt, 300000);
  assert.equal(finish(state, 'connection', 500, { state: 'error' }), state);
});

test('manual recheck starts over and unavailable dependent observations still terminate', () => {
  const complete = finishOtherSteps(['connection', 'preferences', 'strategies', 'accounts']);
  let state = startupTransition(complete, { type: 'restart', runId: 1, at: 700 });
  assert.deepEqual(state, startupInitial(1, 700));
  state = begin(state, 'connection', 750);
  assert.equal(finish(state, 'connection', 800, { runId: 0 }), state);
  state = finish(state, 'connection', 800, { state: 'unavailable' });
  state = finish(begin(state, 'strategies', 801), 'strategies', 802, { state: 'unavailable' });
  state = finish(begin(state, 'preferences', 801), 'preferences', 802);
  state = startupTransition(state, { type: 'blocked', runId: 1, id: 'accounts', attempt: 1,
    at: 820, detail: '선행 확인 불가' });
  assert.equal(startupView(state).counts.unavailable, 3);
  assert.equal(startupView(state).processed, 4);
  assert.equal(state.completedAt, 820);
});

const summary = { account_count: 4, error_count: 0, api_required_count: 0, last_run: '2026-10-30T00:00:00Z', mismatch_count: 5, status: 'mismatch' };
const accountResult = (state, accounts = Array.from({ length: 4 }, () => ({ status: 'mismatch' }))) => ({
  ok: false, snapshot: { reconciliation: { summary: state, accounts } },
});

test('account reads do not grant reconciliation authority or infer cash changes', () => {
  assert.equal(startupAccountObservation(accountResult(summary)).ok, true);
  assert.equal(accountResult(summary).ok, false);
  assert.equal(summary.mismatch_count, 5);
  assert.equal(startupAccountObservation(accountResult(summary, [])).unavailable, true);
  for (const key of ['error_count', 'api_required_count']) {
    assert.equal(startupAccountObservation(accountResult({ ...summary, [key]: undefined })).unavailable, true);
    assert.equal(startupAccountObservation(accountResult({ ...summary, [key]: -1 })).unavailable, true);
  }
  for (const invalid of [null, {}, { ...summary, account_count: 0 }, { ...summary, account_count: '4' },
    { ...summary, error_count: 1 }, { ...summary, api_required_count: 1 },
    { ...summary, last_run: 'invalid' }, { ...summary, error_count: undefined }]) {
    assert.equal(startupAccountObservation(accountResult(invalid)).ok, false);
  }
  const incomplete = startupAccountObservation(accountResult({ ...summary, error_count: 1 }));
  assert.equal(incomplete.route, undefined);
  assert.equal(incomplete.ok, false);
  const warning = startupAccountObservation({ ...accountResult(summary), syncWarning: 'technical details' });
  assert.equal(warning.review, true);
  assert.doesNotMatch(warning.detail, /technical details/);
});

const require = createRequire(import.meta.url);
const jsx = readFileSync(new URL('../src/StartupProgress.jsx', import.meta.url), 'utf8');
const compiled = transformSync(jsx.replace(/^import '[^']+\.css';\s*$/gm, ''), {loader: 'jsx', format: 'cjs', jsx: 'automatic'}).code;
const box = { exports: {} };
const localRequire = name => name === './startupProgressModel.js' ? { startupInitial, startupTransition, startupView }
  : name.endsWith('/diagnostic-checklist.js') ? { createDiagnosticChecklist } : require(name);
runInNewContext(compiled, { module: box, exports: box.exports, require: localRequire });
const Component = box.exports.default;
const render = (state, props = {}) => renderToStaticMarkup(React.createElement(Component, {
  view: { ...startupView(state), elapsedSeconds: 12 }, ...props,
}));

test('actual startup view keeps all rows, truthful progress and the execution boundary', () => {
  const html = render(startupInitial());
  assert.match(html, /value="0"/);
  assert.match(html, /0\/4 처리/);
  assert.match(html, /12초 경과/);
  assert.match(html, /주문을 시작하기 위한 확인은 ‘실거래 점검’에서 진행합니다/);
  assert.equal((html.match(/data-state="pending"/g) ?? []).length, 1);
  const ready = render(finishOtherSteps(['accounts', 'connection', 'preferences', 'strategies']), { onRecheck() {} });
  assert.match(ready, /점검 종료 · 4\/4 처리 · 정상 4개/);
  assert.match(ready, /value="4"/);
  assert.match(ready, /다시 점검/);
  assert.equal((ready.match(/data-state="ok"/g) ?? []).length, 4);
  for (const rendered of [html, ready]) {
    assert.equal((rendered.match(/class="ts-diagnostics__line"/g) ?? []).length, 4);
    for (const { label } of startupView(startupInitial()).rows) {
      assert.equal(rendered.split(label).length - 1, 1, label);
    }
  }
});

test('empty saved strategies and incomplete credentials preserve their actual remedy', () => {
  const evidence = startupStrategyObservation({ strategies: [] });
  assert.equal(evidence.review, true);
  assert.equal(startupStrategyObservation({ strategies: [{ strategy_id: 'draft' }] }).detail, '저장된 전략 목록 1개를 불러왔습니다.');
  const warning = finish(begin(startupInitial(), 'strategies', 120), 'strategies', 140, { state: 'warning', detail: evidence.detail });
  assert.match(render(warning, { onNavigate() {} }), /운용 전략 열기/);
  const observation = startupAccountObservation(accountResult({ ...summary, api_required_count: 1 }));
  const state = finish(begin(startupInitial(), 'accounts', 80), 'accounts', 90, { state: 'error', ...observation });
  const html = render(state, { onNavigate() {}, onRetryAccounts() {} });
  assert.match(html, /설정 열기/);
  assert.match(html, /초기 계좌·잔고 조회 다시 조회/);
});

test('startup distinguishes built-in examples from saved strategies', () => {
  const examples = [
    { strategy_id: 'demo-1', ui_demo_only: true },
    { strategy_id: 'demo-2', artifact_origin: 'live-trader-ui-demo' },
    { strategy_id: 'demo-3', source_path: 'sample' },
    { strategy_id: 'demo-4', artifact_source_path: ' SAMPLE ' },
    { strategy_id: 'demo-5', sample: true },
  ];
  const evidence = startupStrategyObservation({ strategies: examples });
  assert.equal(evidence.review, true);
  const warning = finish(begin(startupInitial(), 'strategies', 120), 'strategies', 140, { state: 'warning', detail: evidence.detail });
  const html = render(warning, { onNavigate() {} });
  assert.match(html, /저장된 운용 전략이 없습니다/);
  assert.match(html, /운용 전략 열기/);
  assert.doesNotMatch(html, /목록 5개/);
  const saved = { strategy_id: 'mine', source_path: 'strategies/sample.json', live_allowed: false };
  assert.deepEqual(startupStrategyObservation({ strategies: [...examples, saved] }), {
    ok: true, detail: '저장된 전략 목록 1개를 불러왔습니다.',
  });
});

test('App uses existing reads without adding broker polling or allowing order actions', () => {
  const app = readFileSync(new URL('../src/App.jsx', import.meta.url), 'utf8');
  assert.equal(app.match(/await getSnapshot\(\)/g).length, 1);
  assert.equal(app.match(/accountRefreshCoordinatorRef\.current\.run\(\)/g).length, 1);
  assert.doesNotMatch(app.slice(app.indexOf('function refresh()'), app.indexOf('function checkStartupAccounts(')), /startup\.finish\(/);
  assert.match(app, /startup\.finish\(connection, \{ ok: true/);
  assert.match(app, /startupStrategyObservation\(next\)/);
  assert.match(app, /startupContent=\{showingProgramDiagnostics && <StartupProgress[\s\S]+?onNavigate=\{navigateWorkspace\}/);
  assert.match(app, /if \(selectedNav === LIVE_STARTUP_ROUTE\) \{\s+return renderPage\(startupContent\)/);
  assert.match(app, /onRetryAccounts=\{snapshot\.api_connected \? \(\) => checkStartupAccounts\(\) : undefined\}/);
  assert.match(app, /startupAccountReadRef\.current\(snapshot\.api_connected === true, refreshBrokerAccounts\)/);
  assert.doesNotMatch(jsx, /\/api\/|fetch\(|startShortLive|onStart|onConfirm|killSwitch/);
});
