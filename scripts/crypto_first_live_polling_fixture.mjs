import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { chromium } from 'playwright-core';

const { outputFiles: [bundle] } = await build({
  stdin: {
    contents: `
      import React from 'react';
      import { createRoot } from 'react-dom/client';
      import CryptoFirstLivePanel from './src/CryptoFirstLivePanel.jsx';
      import { registerSafetyConfirmationPresenter } from './src/api.js';
      registerSafetyConfirmationPresenter(async ({ expectedPhrase }) => ({ confirmed: true, typedPhrase: expectedPhrase }));
      const root = createRoot(document.querySelector('main'));
      root.render(<CryptoFirstLivePanel onSafetyStateChange={(view) => { window.qaSafety = view; }} />);
      window.qaUnmount = () => root.unmount();
    `,
    loader: 'jsx',
    resolveDir: fileURLToPath(new URL('../', import.meta.url)),
  },
  bundle: true,
  write: false,
  define: { 'process.env.NODE_ENV': '"production"' },
});
const server = createServer((request, response) => {
  if (request.method === 'GET' && request.url === '/') {
    response.writeHead(200, { 'Content-Type': 'text/html;charset=utf-8' }).end('<!doctype html><main></main><script src="/fixture.js"></script>');
  } else if (request.method === 'GET' && request.url === '/fixture.js') {
    response.writeHead(200, { 'Content-Type': 'text/javascript' }).end(bundle.contents);
  } else {
    response.writeHead(403).end();
  }
});
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
let browser;
try {
  browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_BROWSER_CHANNEL || 'msedge', headless: true });
  const page = await browser.newPage();
  await page.addInitScript(() => {
    const schedule = window.setInterval;
    const clear = window.clearInterval;
    window.setInterval = (callback, milliseconds, ...args) => {
      if (milliseconds !== 5000) return schedule(callback, milliseconds, ...args);
      window.qaPoll = callback;
      return -1;
    };
    window.clearInterval = (timer) => timer === -1 ? delete window.qaPoll : clear(timer);
    window.pywebview = { api: { functional_http_session: async () => (
      { ok: true, available: true, csrfHeader: 'X-LiveTrader-CSRF', csrfToken: 'fixture-'.repeat(8) }
    ) } };
  });
  const origin = `http://127.0.0.1:${server.address().port}`;
  const release = { rootCompositionReleased: true, coordinatorActivationReleased: true,
    coordinatorRollbackProtectionReleased: true, externalWormAuthorityReleased: true };
  const upbit = (active) => ({ prepared: true, available: true, networkOrderPostAllowed: true,
    firstLiveBootstrapEligible: true, liveEnableGate: true, schedulerRunning: active,
    terminalState: active ? 'RUNNING' : 'IDLE', sessionId: active ? 'isolated-session' : '',
    cryptoFirstLive: { release, coordinator: { phase: 'IDLE' } } });
  let active = false;
  let delayedPoll;
  let upbitRequests = 0;
  const commands = [];
  const unexpected = [];
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) {
      unexpected.push(url.origin);
      return route.abort();
    }
    const json = (payload) => route.fulfill({ json: payload });
    if (url.pathname === '/api/upbit-functional/status') {
      upbitRequests += 1;
      if (delayedPoll) {
        const wait = delayedPoll;
        delayedPoll = null;
        wait.requested();
        await wait.reply;
        await json(wait.status);
        return wait.delivered();
      }
      return json(upbit(active));
    }
    if (url.pathname === '/api/binance-spot-functional/status') return json({ prepared: true, terminalState: 'IDLE' });
    if (url.pathname === '/api/safety-confirmation/challenge') return json({ ok: true, token: 'fixture-token',
      challengeId: 'qa-only', expectedPhrase: 'QA only', expiresAt: new Date(Date.now() + 60_000).toISOString(),
      approvalId: 'fixture-approval' });
    if (['/api/upbit-functional/start', '/api/upbit-functional/stop'].includes(url.pathname)) {
      commands.push(url.pathname);
      active = url.pathname.endsWith('/start');
      return json({ ok: true });
    }
    if (url.pathname.startsWith('/api/')) {
      unexpected.push(url.pathname);
      return route.abort();
    }
    return route.continue();
  });
  const nextPoll = (status) => {
    const requested = Promise.withResolvers();
    const reply = Promise.withResolvers();
    const delivered = Promise.withResolvers();
    delayedPoll = { status, requested: requested.resolve, reply: reply.promise, delivered: delivered.resolve };
    return { requested: requested.promise, resolve: reply.resolve, delivered: delivered.promise };
  };
  await page.goto(origin);
  await page.waitForFunction(() => window.qaSafety?.safeToLeave);
  const lane = page.locator('article').filter({ hasText: 'Upbit' });
  const start = lane.getByRole('button', { name: '시작', exact: true });
  const stop = lane.getByRole('button', { name: '중지·정리', exact: true });
  const frames = () => page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  const staleIdle = nextPoll(upbit(false));
  await page.evaluate(() => window.qaPoll());
  await staleIdle.requested;
  await page.evaluate(() => { window.qaPoll(); window.qaPoll(); });
  await frames();
  assert.equal(upbitRequests, 2, 'a slow poll must be shared by timer ticks');
  await start.click();
  await page.waitForFunction(() => window.qaSafety?.upbit.sessionId === 'isolated-session');
  staleIdle.resolve();
  await staleIdle.delivered;
  await frames();
  assert.equal(await start.isDisabled(), true);
  assert.equal(await stop.isEnabled(), true);
  assert.equal(await page.evaluate(() => window.qaSafety.safeToLeave), false);
  const staleRunning = nextPoll(upbit(true));
  await page.evaluate(() => window.qaPoll());
  await staleRunning.requested;
  await stop.click();
  await page.waitForFunction(() => window.qaSafety?.safeToLeave && window.qaSafety.upbit.terminalState === 'IDLE');
  staleRunning.resolve();
  await staleRunning.delivered;
  await frames();
  assert.equal(await start.isEnabled(), true);
  assert.equal(await stop.isDisabled(), true);
  assert.equal(await page.evaluate(() => window.qaSafety.upbit.sessionId), '');
  assert.deepEqual(commands, ['/api/upbit-functional/start', '/api/upbit-functional/stop']);
  assert.deepEqual(unexpected, []);
  const afterUnmount = nextPoll(upbit(true));
  await page.evaluate(() => window.qaPoll());
  await afterUnmount.requested;
  await page.evaluate(() => window.qaUnmount());
  afterUnmount.resolve();
  await afterUnmount.delivered;
  await frames();
  assert.equal(await page.evaluate(() => window.qaSafety.upbit.terminalState), 'IDLE');
  console.log('Coin control: single in-flight polling, stale IDLE ignored after Start, stale RUNNING ignored after Stop and unmount.');
} finally {
  await browser?.close();
  await new Promise((resolve) => server.close(resolve));
}
