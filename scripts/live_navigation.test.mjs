import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { LIVE_STARTUP_ROUTE, LIVE_WORKSPACE_ROUTE_IDS, liveNavigationRoot, liveNavigationRoute, liveSectionTabs } from '../src/liveNavigation.js';

const app = readFileSync(new URL('../src/App.jsx', import.meta.url), 'utf8');

test('every old stored or diagnostic route remains addressable', () => {
  const legacy = ['overview', 'gate', 'functional-test', 'monitor', 'risk', 'automation', 'accounts', 'orders', 'progress', 'incidents', 'audit', 'settings'];
  assert.deepEqual([...LIVE_WORKSPACE_ROUTE_IDS].filter(id => legacy.includes(id)), legacy);
  assert.equal(liveNavigationRoot("monitor"), "monitor");
  assert.equal(liveNavigationRoute("monitor"), "monitor");
  for (const route of legacy) assert.equal(liveNavigationRoute(route), route === 'gate' ? 'automation' : route);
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

test('the operation workspace exposes all four actions and both record routes share one workspace', () => {
  assert.equal(liveNavigationRoot('risk'), 'automation');
  assert.equal(liveNavigationRoot('audit'), 'incidents');
  assert.deepEqual(liveSectionTabs('risk'), []);
  const tools = app.slice(app.indexOf('key="single-automation"'), app.indexOf('<LivePreparationPanel'));
  assert.deepEqual([...tools.matchAll(/onNavigate\("([^"]+)"\)\}>([^<]+)<\/button>/g)].map(([, id, label]) => [id, label]), [
    ['automation', '내 운용'], ['automation-batch', '여러 운용 함께 검토'],
    ['automation-toss', '토스 현금 운용 도구'], ['risk', '한도·안전장치'],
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

test('broker testing is reachable under settings without becoming a strategy phase', () => {
  assert.equal(liveNavigationRoot('functional-test'), 'settings');
  assert.equal(liveNavigationRoute('functional-test'), 'functional-test');
  assert.match(app, /onNavigate\("functional-test"\)\}>주문 연결 시험 열기<\/button>/);
  assert.deepEqual(liveSectionTabs('automation'), []);
  assert.deepEqual(liveSectionTabs('gate'), []);
});
