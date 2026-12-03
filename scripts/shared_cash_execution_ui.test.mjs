import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { buildSync } from 'esbuild';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

const { outputFiles } = buildSync({
  entryPoints: [fileURLToPath(new URL('../src/RuntimeSharedCashExecution.jsx', import.meta.url))],
  bundle: true, write: false, platform: 'node', format: 'cjs', external: ['react'],
});
const component = { exports: {} };
new Function('require', 'module', 'exports', outputFiles[0].text)(createRequire(import.meta.url), component, component.exports);
const render = (execution) => renderToStaticMarkup(React.createElement(component.exports.default, { execution, onOpenReconciliation() {} }));

test('shared cash display reflects backend states and exposes only review navigation', () => {
  assert.equal(render(undefined), '');
  assert.match(render({ status: 'WAITING_SALE_TERMINAL' }), /매도 주문 종결 확인 중/);
  assert.match(render({ status: 'WAITING_SETTLED_CASH' }), /정산 현금 확인 대기/);
  assert.match(render({ status: 'CAPITAL_SCOPE_BUSY' }), /같은 소유 자금/);
  const unknown = render({ status: 'EXPIRED_PENDING_RECONCILIATION', reason: '미확정 주문' });
  assert.match(unknown, /미확정 주문/);
  assert.match(unknown, /계좌·주문 대조 보기/);
  assert.doesNotMatch(unknown, /재전송|재주문|회차 종결/);
  assert.doesNotMatch(unknown, /배포 소유 현금/);
  const staged = render({ status: 'PURCHASES_STAGED', count: 2, settlement: {
    ownedCash: '120.00', quoteCurrency: 'USDT', asOf: '2026-12-03T09:00:00Z',
  } });
  assert.match(staged, /준비한 매수 2건/);
  assert.match(staged, /정산 기준 배포 소유 현금 120\.00 USDT/);
  assert.match(staged, /dateTime="2026-12-03T09:00:00Z"/i);
  assert.doesNotMatch(render({ status: 'STOPPED' }), /청산 완료/);
  assert.match(render({ status: 'toString' }), /주문·정산 상태 확인 필요/);
});
