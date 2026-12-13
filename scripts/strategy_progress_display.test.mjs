import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import React from 'react';
import { transformSync } from 'esbuild';
import { executionApprovalLabel, strategyLifecycleRank } from '../../../packages/design/strategy-progress.js';
import { readArtifactLifecycle } from '../../../packages/design/artifact-lifecycle.js';
import { verifiedCanaryExecution } from '../src/executionAvailability.js';
import { buildCurrentDeploymentOptions, deploymentContextMatchesPreflight, strategyDeploymentIdentity } from '../src/deploymentSelection.js';
import {
  buildLiveStrategyProgress, liveDeploymentLifecycleLabel, liveStrategyLifecycleStage, liveStrategyValidationStage, liveStrategyPhaseFilter,
  liveStrategyPhaseId, liveStrategyPhaseLabel, liveStrategyPhaseOptions, liveStrategyProgressLabel, liveRuntimeModeLabel,
} from '../src/strategyProgressDisplay.js';

const projection = (status) => ({ status: status || 'unknown', source: status ? 'lifecycle.status' : 'missing', conflicts: [] });

test('live lifecycle heading and four-step display use canonical evidence, not approval', () => {
  const strategy = { artifactLifecycle: projection('backtested'), lifecycle: { status: 'live' }, promotion: { stage: 'LIVE' } };
  assert.equal(liveStrategyProgressLabel(strategy), '백테스트 완료');
  const steps = buildLiveStrategyProgress(strategy);
  assert.equal(steps.length, 4);
  assert.equal(steps[0].state, 'current');
  assert.equal(steps[1].state, 'pending');
});

test('missing lifecycle does not infer passed phases from PAPER or LIVE approvals', () => {
  for (const stage of ['PAPER', 'LIVE', 'LIVE_SMALL']) {
    const strategy = { promotion: { stage } };
    assert.equal(liveStrategyProgressLabel(strategy), '검증 상태 미확인');
    assert.ok(buildLiveStrategyProgress(strategy).every(({ state }) => state === 'pending'));
  }
});

test('UI exposes validation progress and legacy approval history separately from execution scope', () => {
  const source = readFileSync(new URL('../src/App.jsx', import.meta.url), 'utf8');
  assert.match(source, /label="저장본 검증 단계" value=\{liveStrategyProgressLabel\(selectedStrategy\)\}/);
  assert.match(source, /label="배포 운용 상태" value=\{liveDeploymentLifecycleLabel\(selectedStrategy\)\}/);
  assert.match(source, /기존 배포 승인: \$\{executionApprovalLabel\(promotionStage\)\}/);
});

test('runtime mode labels simplify display without treating missing or unknown modes as monitor', () => {
  assert.equal(liveRuntimeModeLabel('SMALL_LIVE'), '제한 실거래');
  assert.equal(liveRuntimeModeLabel('FULL_LIVE'), '실전 운용');
  assert.equal(liveRuntimeModeLabel('MONITOR'), '관찰 (주문 없음)');
  assert.equal(liveRuntimeModeLabel(), '모드 미확인');
  assert.match(liveRuntimeModeLabel('other'), /확인 필요/);
});

test('discovery groups the seven saved validation states into four shared phases', () => {
  const states = ['draft', 'backtested', 'before-shadow', 'shadowed', 'papered', 'before-live-small', 'live'];
  const phases = states.map((status) => liveStrategyPhaseId({ artifactLifecycle: projection(status), lifecycle_status: 'live' }));
  assert.deepEqual(phases, ['backtest', 'backtest', 'paper', 'paper', 'paper', 'live-check', 'live']);
  assert.deepEqual([...new Set(phases)].map(liveStrategyPhaseLabel), ['백테스트', '모의 운용', '실거래 준비', '실거래 운용']);
  assert.equal(liveStrategyPhaseFilter('shadowed'), 'paper');
  assert.equal(liveStrategyPhaseFilter('before-live-small'), 'live-check');
  assert.equal(liveStrategyPhaseFilter('all'), 'all');
  assert.equal(liveStrategyPhaseId({ promotion: { stage: 'LIVE' } }), 'unknown');
  assert.deepEqual(liveStrategyPhaseOptions([...states, 'retired', 'paused', ''].reverse()
    .map((status) => ({ artifactLifecycle: projection(status), lifecycle_status: 'live' }))),
  ['backtest', 'paper', 'live-check', 'live', 'paused', 'retired', 'unknown']);
});

test('runtime-only or malformed projected rows cannot supply stored validation metadata', () => {
  for (const row of [
    { lifecycle: { status: 'live' }, lifecycle_status: 'live' },
    { artifactLifecycle: null, lifecycle_status: 'live' },
    { artifactLifecycle: { ...projection('live'), source: 'deployment.lifecycle' }, lifecycle_status: 'live' },
    { artifactLifecycle: { ...projection('live'), conflicts: {} }, lifecycle_status: 'live' },
  ]) {
    assert.equal(liveStrategyValidationStage(row), 'unknown');
    assert.equal(liveStrategyProgressLabel(row), '검증 상태 미확인');
    assert.equal(liveStrategyPhaseId(row), 'unknown');
    assert.equal(liveStrategyPhaseLabel(liveStrategyPhaseId(row)), '검증 상태 미확인');
    assert.ok(buildLiveStrategyProgress(row).every(({ state }) => state === 'pending'));
    assert.equal(liveStrategyLifecycleStage(row), 'live');
  }
  const incompleteDeployment = { artifactLifecycle: projection('live'), lifecycle_status: 'live', deploymentLifecycle: { status: 'unknown', source: 'deployment-registry' } };
  assert.equal(liveStrategyProgressLabel(incompleteDeployment), '실전 운용 단계');
  assert.equal(liveDeploymentLifecycleLabel(incompleteDeployment), '배포 상태 미확인');
  assert.equal(liveStrategyLifecycleStage(incompleteDeployment), '');
});

// Compile the selector, its helpers and the separate preflight panel. App module initialization,
// native bridges, backend imports and network requests are never executed.
const appSource = readFileSync(new URL('../src/App.jsx', import.meta.url), 'utf8');
const selectorSource = [
  appSource.slice(appSource.indexOf('function strategyDeploymentContext('), appSource.indexOf('export function shortLiveHeaderState(')),
  appSource.slice(appSource.indexOf('function liveOperationFacts('), appSource.indexOf('function LiveOperationTable(')),
  appSource.slice(appSource.indexOf('function PreflightScopePanel('), appSource.indexOf('function OperationsOverviewPage(')),
  appSource.slice(appSource.indexOf('function LiveStrategySelectorPanel('), appSource.indexOf('function StrategyDiscoveryToolbar(')),
].join('\n');
const compiledSelector = transformSync(selectorSource, { loader: 'jsx', jsx: 'transform', jsxFactory: 'React.createElement', jsxFragment: 'React.Fragment' }).code;
const selectorDependencies = {
  React, executionApprovalLabel, strategyLifecycleRank, verifiedCanaryExecution, readArtifactLifecycle, strategyDeploymentIdentity, deploymentContextMatchesPreflight,
  liveStrategyLifecycleStage, buildLiveStrategyProgress, liveStrategyProgressLabel, liveDeploymentLifecycleLabel,
  formatKeyValueMap: () => '', liveArtifactFailureReasons: () => [],
  PanelHeader: 'header', MetricCard: 'metric', StatusPill: 'status', ActionButton: 'action',
  CompactDisclosure: 'details', BadgeCheck: 'icon', Play: 'icon', Pause: 'icon', Trash2: 'icon', EmptyRow: 'empty',
};
const [Selector, Preflight] = new Function(...Object.keys(selectorDependencies),
  `${compiledSelector}; return [LiveStrategySelectorPanel, PreflightScopePanel];`)(...Object.values(selectorDependencies));
function viewNodes(node, type) {
  if (!node || typeof node !== 'object') return [];
  if (Array.isArray(node)) return node.flatMap((child) => viewNodes(child, type));
  return [...(node.type === type ? [node.props] : []), ...viewNodes(node.props?.children, type)];
}
const eligible = {
  strategy_id: 'current-strategy', lifecycle_status: 'before-live-small', live_small_eligible: true,
  artifactLifecycle: projection('backtested'),
  canary_execution: { verified: true, scope: { eligible: true }, successful: 3, blocked: 0 },
};
function selectorView(strategy, overrides = {}) {
  return Selector({ strategies: [strategy], selectedStrategy: strategy, ...overrides });
}
function selectorActions(strategy, overrides = {}) {
  return viewNodes(selectorView(strategy, overrides), 'action');
}

test('rendered selector keeps legacy history and retires its approval action', () => {
  for (const status of ['before-live-small', 'live', 'paused', 'retired']) {
    const current = { ...eligible, lifecycle: { status: 'before-live-small' }, lifecycle_status: status, promotion: { stage: 'LIVE' } };
    assert.equal(viewNodes(selectorView(current), 'details').some((item) => item.title === '기존 배포 검증 기록'), true);
    const controls = selectorActions(current);
    assert.equal(controls.some((action) => action.label === '기존 배포 실전 운용 승인'), false);
    assert.equal(controls.some((action) => action.label === '운용 설정 다시 활성화'), status === 'paused');
    if (status === 'retired') assert.ok(controls.every((action) => action.disabled));
  }
});

test('direct bindings show connection state and use the separate preflight panel without Paper progression', () => {
  const direct = { ...eligible, deployment_id: 'direct-test', deployment_source: 'deployment-registry', lifecycle_status: 'backtested',
    direct_execution: { required: true, ready: true, binding: { brokerId: 'kis', portfolioArtifact: { artifactId: 'portfolio-test' } } } };
  let calls = 0;
  const findPreflight = (strategy) => viewNodes(selectorView(strategy), 'button')
    .find((button) => String(button.children).includes('시작 점검'));
  const view = selectorView(direct);
  assert.equal(viewNodes(view, 'metric').find((card) => card.label === '배포 상태').value, '연결 완료');
  assert.equal(viewNodes(view, 'details').some((item) => item.title === '기존 배포 검증 기록'), false);
  assert.equal(viewNodes(view, 'action').some((item) => item.label.includes('승인')), false);
  assert.equal(calls, 0);
  assert.equal(findPreflight(direct), undefined);
  const preflight = (selectedDeploymentId) => viewNodes(Preflight({
    selectedDeploymentId, onPreflight: () => calls++,
  }), 'button').find((button) => button.children.includes('새 시작 점검 실행'));
  assert.equal(preflight('').disabled, true);
  const [option] = buildCurrentDeploymentOptions([direct]);
  assert.equal(option.id, 'direct-test');
  const run = preflight(option.id);
  assert.equal(run.disabled, false);
  run.onClick();
  assert.equal(calls, 1);
  const unavailable = { ...direct, direct_execution: { ...direct.direct_execution, ready: false } };
  assert.equal(liveDeploymentLifecycleLabel(unavailable), '연결 확인 필요');
  assert.equal(findPreflight(unavailable), undefined);
  const paused = { ...direct, lifecycle_status: 'paused' };
  assert.equal(findPreflight(paused), undefined);
  for (const blocked of [unavailable, paused]) {
    assert.deepEqual(buildCurrentDeploymentOptions([blocked]), []);
    assert.equal(buildCurrentDeploymentOptions([blocked], { includeReviewOnly: true })[0].reviewOnly, true);
  }
  assert.ok(viewNodes(selectorView(paused), 'span').some(({ children }) => children === '재개하면 원본과 계좌 연결을 다시 확인합니다.'));
  const standalone = { ...direct, direct_execution: { ...direct.direct_execution, binding: { brokerId: 'kis' } } };
  assert.equal(findPreflight(standalone), undefined);
  assert.ok(viewNodes(selectorView(standalone), 'metric').some(({ detail }) => detail === 'KIS 단일 전략 · 관찰용'));
});

test('rendered metadata and deployment cards remain distinct for the same artifact identity', () => {
  const metrics = (node) => {
    if (!node || typeof node !== 'object') return [];
    if (Array.isArray(node)) return node.flatMap(metrics);
    return [...(node.type === 'metric' ? [node.props] : []), ...metrics(node.props?.children)];
  };
  for (const status of ['live', 'paused', 'retired']) {
    const strategy = { ...eligible, lifecycle_status: status,
      artifact_reference: { artifactId: 'same-artifact', artifactHash: 'a'.repeat(64) } };
    const cards = metrics(Selector({ strategies: [strategy], selectedStrategy: strategy }));
    assert.equal(cards.find((card) => card.label === '저장본 검증 단계').value, '백테스트 완료');
    assert.equal(cards.find((card) => card.label === '배포 운용 상태').value, liveDeploymentLifecycleLabel(strategy));
  }
  assert.doesNotThrow(() => Selector({ strategies: [eligible], selectedStrategy: { ...eligible,
    artifactLifecycle: { ...projection('live'), conflicts: {} } } }));
});
