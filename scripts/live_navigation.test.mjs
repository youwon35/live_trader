import assert from 'node:assert/strict';
import test from 'node:test';
import { LIVE_STARTUP_ROUTE, LIVE_WORKSPACE_ROUTE_IDS, liveNavigationRoot, liveNavigationRoute, liveSectionTabs } from '../src/liveNavigation.js';

test('every old stored or diagnostic route remains addressable', () => {
  const legacy = ['overview', 'gate', 'functional-test', 'monitor', 'risk', 'automation', 'accounts', 'orders', 'progress', 'incidents', 'audit', 'settings'];
  assert.deepEqual([...LIVE_WORKSPACE_ROUTE_IDS].filter(id => legacy.includes(id)), legacy);
  assert.equal(liveNavigationRoot("monitor"), "monitor");
  assert.equal(liveNavigationRoute("monitor"), "monitor");
  for (const route of legacy) assert.equal(liveNavigationRoute(route), route);
  assert.equal(liveNavigationRoute('unknown'), 'overview');
});

test('program diagnostics is grouped under settings while the live preflight keeps its route', () => {
  assert.equal(liveNavigationRoot(LIVE_STARTUP_ROUTE), 'settings');
  assert.equal(liveNavigationRoute(LIVE_STARTUP_ROUTE), LIVE_STARTUP_ROUTE);
  assert.deepEqual(liveSectionTabs(LIVE_STARTUP_ROUTE), [
    { id: 'settings', label: '연결·설정' },
    { id: LIVE_STARTUP_ROUTE, label: '프로그램 진단' },
  ]);
  assert.equal(liveNavigationRoot('overview'), 'overview');
});

test('risk keeps its action tabs and both record routes share a single workspace', () => {
  assert.equal(liveNavigationRoot('risk'), 'automation');
  assert.equal(liveNavigationRoot('audit'), 'incidents');
  assert.deepEqual(liveSectionTabs('risk').map(({ id, label }) => [id, label]), [
    ['automation', '실행·중지'], ['automation-batch', '여러 거래소 함께 실행'], ['automation-toss', '토스 현금 운용'],
    ['risk', '한도·안전장치'], ['functional-test', '주문 연결 시험'],
  ]);
  assert.deepEqual(liveSectionTabs('audit'), []);
  assert.deepEqual(liveSectionTabs('incidents'), []);
});

test('batch and Toss routes share the execution tabs and remain directly addressable', () => {
  for (const route of ['automation-batch', 'automation-toss']) {
    assert.equal(liveNavigationRoute(route), route);
    assert.equal(liveNavigationRoot(route), 'automation');
    assert.deepEqual(liveSectionTabs(route), liveSectionTabs('automation'));
  }
});

test('broker testing is reachable inside execution without becoming a strategy phase', () => {
  assert.equal(liveNavigationRoot('functional-test'), 'automation');
  assert.equal(liveNavigationRoute('functional-test'), 'functional-test');
  assert.ok(liveSectionTabs('automation').some(({ id }) => id === 'functional-test'));
  assert.deepEqual(liveSectionTabs('gate'), []);
});
