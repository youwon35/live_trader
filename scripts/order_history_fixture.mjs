// Browser regression against a production bundle using only synthetic order history.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { extname, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';
import { chromium } from 'playwright-core';

const root = fileURLToPath(new URL('../', import.meta.url));
const dist = resolve(process.env.LIVE_OFFLINE_DIST || resolve(root, 'dist'));
const output = resolve(process.env.LIVE_OFFLINE_OUTPUT || resolve(root, 'output/playwright/order-history'));
const baseline = process.argv.includes('--baseline');
const source = await readFile(resolve(root, 'src/App.jsx'), 'utf8');
const fallback = source.match(/const fallbackSnapshot = (\{[\s\S]*?\n\});\s*const PANEL_SIZE_STORAGE_KEY/);
assert.ok(fallback, 'missing static fail-closed snapshot');
const snapshot = JSON.parse(JSON.stringify(runInNewContext(`(${fallback[1]})`, {}, { timeout: 500 })));
snapshot.api_connected = true;
const time = '2026-12-05T01:00:00Z';
const common = { broker_order_id: '42', time, updated_at: time, side: 'BUY', quantity: 3 };
snapshot.orders = [
  { ...common, order_id: 'fixture-spot', broker_id: 'binance', symbol: 'BTCUSDT', state: 'PARTIALLY_FILLED' },
  { ...common, order_id: 'fixture-futures', broker_id: 'binance-futures', symbol: 'BTCUSDT', state: 'FILLED' },
  { ...common, order_id: 'fixture-eth', broker_id: 'binance', symbol: 'ETHUSDT', state: 'FILLED' },
];
const fill = (event_id, broker_id, symbol, price, detail) => ({
  event_id, broker_id, symbol, price, detail, broker_order_id: '42',
  occurred_at: time, quantity: 1, side: 'BUY', state: 'FILLED',
});
snapshot.execution_events = { recent: [
  fill('spot-fill', 'binance', 'BTCUSDT', 1111, '합성 현물 체결'),
  fill('futures-fill', 'binance-futures', 'BTCUSDT', 2222, '합성 선물 체결'),
  fill('eth-fill', 'binance', 'ETHUSDT', 3333, '합성 이더리움 체결'),
  fill('unmatched-fill', 'binance', 'ORPHANUSDT', 4444, '합성 미연결 체결'),
  { ...fill('spot-cancel', 'binance', 'BTCUSDT', 5555, '합성 취소 기록'), order_id: 'fixture-spot', state: 'CANCELED' },
] };

const report = { ok: false, baseline, external: [], unexpectedPosts: [], browserErrors: [], reads: [], checks: [] };
const mime = { '.html': 'text/html', '.js': 'application/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };
const server = createServer(async (request, response) => {
  const pathname = new URL(request.url, 'http://127.0.0.1').pathname;
  const file = resolve(dist, pathname === '/' ? 'index.html' : pathname.slice(1));
  if (request.method !== 'GET' || pathname.startsWith('/api/') || !file.startsWith(dist + sep)) {
    response.writeHead(403).end();
    return;
  }
  try {
    const bytes = await readFile(file);
    response.writeHead(200, { 'Content-Type': mime[extname(file)] || 'application/octet-stream' }).end(bytes);
  } catch {
    response.writeHead(404).end();
  }
});
await mkdir(output, { recursive: true });
await new Promise(done => server.listen(0, '127.0.0.1', done));
const origin = `http://127.0.0.1:${server.address().port}`;
let browser;
try {
  const executablePath = process.env.CHROME_PATH;
  browser = await chromium.launch(executablePath ? { executablePath, headless: true } : { channel: 'msedge', headless: true });
  const context = await browser.newContext({ viewport: { width: 1440, height: 1050 }, serviceWorkers: 'block' });
  context.setDefaultTimeout(8_000);
  const changedAt = '2026-12-05T01:15:00Z';
  let spotReads = 0;
  let pageReads = 0;
  await context.route('**/*', async route => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin !== origin) {
      report.external.push(url.origin);
      await route.abort();
      return;
    }
    if (!url.pathname.startsWith('/api/')) {
      await route.continue();
      return;
    }
    if (request.method() !== 'GET' && !['/api/execution-events', '/api/reconcile'].includes(url.pathname)) {
      report.unexpectedPosts.push(`${request.method()} ${url.pathname}`);
      await route.fulfill({ status: 403, json: { ok: false, reason: 'offline fixture' } });
      return;
    }
    let json = { ok: true };
    if (url.pathname === '/api/snapshot') json = snapshot;
    if (url.pathname === '/api/reconcile' || url.pathname === '/api/execution-events') json = { ok: true, snapshot };
    if (url.pathname === '/api/operator-order-history') {
      const order = url.searchParams.get('order_id');
      const offset = Number(url.searchParams.get('offset') || 0);
      report.reads.push({ order, offset });
      json = { ok: true, events: [], total: 0, nextOffset: null };
      if (order === 'fixture-spot') {
        const audit = (event_id, message) => ({ event_id, timestamp: time, message });
        if (offset > 0) {
          json = ++pageReads === 1
            ? { ok: false, reason: '합성 다음 페이지 조회 실패' }
            : { ok: true, events: [audit('audit-2', '합성 이전 조사 기록')], total: 2, nextOffset: null };
        } else {
          json = ++spotReads === 1
            ? { ok: false, reason: '합성 첫 페이지 조회 실패' }
            : { ok: true, events: [audit('audit-1', '합성 최신 조사 기록')], total: 2, nextOffset: 1 };
        }
      }
    }
    await route.fulfill({ json });
  });
  const page = await context.newPage();
  page.on('pageerror', error => report.browserErrors.push(error.message));
  await page.clock.install();
  await page.goto(origin);
  await page.locator('.nav-list').getByRole('button', { name: '주문·체결', exact: true }).click();
  const grid = page.getByRole('grid', { name: '주문 상태 원장 목록' });
  const selected = page.getByRole('table', { name: '선택한 주문의 체결 원장', exact: true });
  const investigation = page.getByRole('button', { name: /주문 조사 내역 · 마지막 대조/ });
  const emptyHistory = page.getByText('이 주문 번호에 직접 연결된 저장 조사 기록이 없습니다.', { exact: true });
  await page.getByText(/합성 첫 페이지 조회 실패/).waitFor();
  await selected.getByText('1 @ 1111', { exact: true }).waitFor();
  if (baseline) {
    assert.equal(await selected.locator('tbody tr').count(), 5);
    await emptyHistory.waitFor();
    assert.equal(await page.getByRole('button', { name: '조사 기록 다시 읽기' }).count(), 0);
    report.checks.push('unrelated orders and cancellation shown as fills', 'failed history request shown as empty');
    await page.screenshot({ path: resolve(output, 'order-history-before.png') });
  } else {
    assert.equal(await selected.locator('tbody tr').count(), 1);
    const timeline = page.getByRole('table', { name: '주문 타임라인', exact: true });
    await timeline.getByText('합성 취소 기록', { exact: true }).waitFor();
    assert.doesNotMatch(await timeline.innerText(), /합성 선물 체결|합성 이더리움 체결|합성 미연결 체결/);
    assert.equal(await emptyHistory.count(), 0);
    await page.getByRole('button', { name: '조사 기록 다시 읽기' }).click();
    await page.getByText('합성 최신 조사 기록', { exact: true }).waitFor();
    const older = page.getByRole('button', { name: '이전 조사 기록 더 보기' });
    await older.click();
    await page.getByText(/합성 다음 페이지 조회 실패/).waitFor();
    assert.equal(await page.getByText('합성 최신 조사 기록', { exact: true }).count(), 1);
    await older.click();
    await page.getByText('합성 이전 조사 기록', { exact: true }).waitFor();
    await page.getByText('저장 조사 기록 2/2건', { exact: true }).waitFor();
    const snapshotRefresh = page.waitForResponse(async response => new URL(response.url()).pathname === '/api/snapshot'
      && (await response.json()).generated_at === changedAt);
    snapshot.orders[0].updated_at = changedAt;
    snapshot.generated_at = changedAt;
    await page.clock.fastForward(61_000);
    await snapshotRefresh;
    const updatedStamp = await page.evaluate(date => new Date(date).toLocaleString('ko-KR', { timeZone: 'Asia/Seoul' }), changedAt);
    await page.getByText(updatedStamp, { exact: true }).waitFor();
    assert.equal(await page.getByText('저장 조사 기록 2/2건', { exact: true }).count(), 1);
    assert.equal(spotReads, 2);
    await investigation.press('Enter');
    assert.equal(await investigation.getAttribute('aria-expanded'), 'false');
    await investigation.press('Enter');
    await page.getByText('합성 이전 조사 기록', { exact: true }).waitFor();
    await page.screenshot({ path: resolve(output, 'order-history-after.png') });

    await grid.getByRole('row').filter({ hasText: 'fixture-futures' }).click();
    await selected.getByText('1 @ 2222', { exact: true }).waitFor();
    assert.equal(await selected.locator('tbody tr').count(), 1);
    await emptyHistory.waitFor();
    await grid.getByRole('row').filter({ hasText: 'fixture-futures' }).press('ArrowDown');
    await selected.getByText('1 @ 3333', { exact: true }).waitFor();
    assert.equal(await selected.locator('tbody tr').count(), 1);

    await page.getByRole('button', { name: /전체 최근 체결 이벤트/ }).click();
    const recent = page.getByRole('table', { name: '전체 최근 체결 이벤트', exact: true });
    await recent.getByText('ORPHANUSDT · BUY', { exact: true }).waitFor();
    assert.equal(await recent.locator('tbody tr').count(), 4);
    assert.equal(await recent.getByRole('columnheader', { name: '거래소', exact: true }).count(), 1);

    await page.getByRole('combobox', { name: '브로커 필터' }).selectOption('binance');
    await page.getByRole('combobox', { name: '주문 상태 필터' }).selectOption('FILLED');
    const search = page.getByRole('textbox', { name: '주문 검색' });
    await search.fill('ETH');
    assert.equal(await grid.locator('tbody tr').count(), 1);
    await grid.getByText('fixture-eth', { exact: true }).waitFor();
    const downloadPromise = page.waitForEvent('download');
    const csvButton = page.getByRole('button', { name: 'CSV', exact: true });
    await csvButton.click();
    const download = await downloadPromise;
    assert.match(download.suggestedFilename(), /^live-trader-orders-/);
    const csv = await readFile(await download.path(), 'utf8');
    assert.match(csv, /fixture-eth/);
    assert.doesNotMatch(csv, /fixture-spot|fixture-futures/);
    await search.fill('no-such-order');
    await grid.getByText('검색 조건에 맞는 주문이 없습니다.', { exact: true }).waitFor();
    assert.equal(await csvButton.isDisabled(), true);
    report.checks.push('spot/futures/symbol isolation', 'timeline cancellation without fill', 'audit failure and retry',
      'pagination failure with previous data retained', 'pagination survives order refresh', 'keyboard disclosure and row selection',
      'recent unmatched fills', 'combined filters', 'filtered CSV and empty state');
  }
  assert.deepEqual(report.external, []);
  assert.deepEqual(report.unexpectedPosts, []);
  assert.deepEqual(report.browserErrors, []);
  report.ok = true;
} finally {
  await browser?.close();
  await new Promise(done => server.close(done));
  await writeFile(resolve(output, `order-history-${baseline ? 'before' : 'after'}.json`), JSON.stringify(report, null, 2));
}
console.log(JSON.stringify(report));
