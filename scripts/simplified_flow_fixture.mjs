import { verifyAppearancePolish } from './surface_polish_probe.mjs';
// Offline production-bundle regression. Never starts Python or reads account state.
// All API responses are intercepted in the browser; the static server rejects /api/.
import assert from 'node:assert/strict';
import { probeRestoredUi, inspectRestoredTabs } from './font_restore_probe.mjs';
const fontReview=process.env.FONT_RESTORE_REVIEW==='1';
const settingsReview = process.env.LIVE_SETTINGS_REVIEW === '1';
const diagnosticsOnly = process.env.LIVE_DIAGNOSTICS_ONLY === '1';
const brokerReadinessReview = process.argv.includes('--broker-readiness');
const orderDiagnosticsReview = process.argv.includes('--order-diagnostics');
const orderLayoutReview = process.argv.includes('--order-layout') || orderDiagnosticsReview;
const savedSearchReview = process.argv.includes('--saved-search-cleanup');
const tossAllocationReview = process.argv.includes('--toss-allocation');
const operationWorkspaceReview = process.argv.includes('--operation-workspace');
import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { extname, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';
import { chromium } from 'playwright-core';
import { EMPTY_FUNCTIONAL_TEST_WORKSPACE } from '../src/functionalTestModel.js';

const root = fileURLToPath(new URL('../', import.meta.url));
const dist = process.env.LIVE_OFFLINE_DIST || resolve(root, 'dist');
const output = process.env.LIVE_OFFLINE_OUTPUT || resolve(root, 'output/playwright/simplified-flow');
const sealedPreparation = process.env.SEALED_PREPARATION === '1' ? JSON.parse(await readFile(resolve(root,'output/live-tabs-20261012/preparation-ui-fixture.json'),'utf8')) : null;
const candidateReview = process.env.CANDIDATE_REVIEW === '1' ? JSON.parse(await readFile(resolve(root,'output/sep11-functional-audit/candidate-ui/responses.json'),'utf8')) : null;
const appSource = await readFile(resolve(root, 'src/App.jsx'), 'utf8');
const fallbackLiteral = appSource.match(/const fallbackSnapshot = (\{[\s\S]*?\n\});\s*const PANEL_SIZE_STORAGE_KEY/);
assert.ok(fallbackLiteral, 'the fail-closed fixture base must be an explicit static literal');
const snapshot = JSON.parse(JSON.stringify(runInNewContext(`(${fallbackLiteral[1]})`, {}, { timeout: 500 })));
snapshot.api_connected = true;
snapshot.account_configuration_revision = brokerReadinessReview ? 12 : 0;
if (orderLayoutReview) snapshot.orders = [{
  order_id: 'offline-layout-order', client_order_id: 'offline-layout-client', broker_id: 'kis',
  symbol: 'FIXTURE-LONG-INSTRUMENT-NAME', quantity: 3, executed_quantity: 1, side: 'BUY',
  state: 'PARTIALLY_FILLED', updated_at: '2026-12-01T00:00:00Z',
}];
if (settingsReview) {
  snapshot.brokers = [{
    broker_id: 'toss', name: '토스증권', status: 'missing_credentials',
    order_ready: false, detail: '인증 정보를 저장하세요.',
  }];
  snapshot.technical_logs = [{
    level: 'WARNING', event_id: 'korean-label-fixture', timestamp: '2026-12-02T01:00:00Z',
    source: '가상 주문 점검', message: '합성 결과', strategy_id: 'FIXTURE-STRATEGY',
    order_id: 'FIXTURE-ORDER-123', decision: 'HOLD',
  }];
}
snapshot.doctor_diagnostics = { latest: {
  run_id: 'fixture-stored-doctor',
  generated_at: '2026-09-05T00:00:00Z',
  issues: [{ issue_code: 'fixture-cause', severity: 'hard_stop', problem: '이전 준비 검사에서 확인한 문제', remediation: '계좌 대조 기록을 확인하세요.', related_tab: 'accounts' }],
} };
if(fontReview) snapshot.technical_logs=['INFO','WARN','ERROR'].map((level,i)=>({level,event_id:`font-log-${i}`,timestamp:'2026-09-08T01:00:00Z',source:'오프라인 글꼴 검사',message:`${level} 의미색 검증` }));
snapshot.execution_availability = {
  schemaVersion: 'live-execution-availability-v1', authorizationGranted: false,
  ordinaryContinuous: { monitorSupported: true, liveDispatchAvailable: false,
    detail: '현재 일반 자동매매의 실주문 전송은 차단되어 있습니다.',
    nextAction: '관찰 모드에서 시세 수신과 전략 판단을 확인할 수 있습니다.' },
};
if (brokerReadinessReview) {
  // Browser-only data to exercise per-broker restrictions without a global veto.
  snapshot.mode = 'SMALL_LIVE';
  snapshot.dry_run = false;
  snapshot.operator_confirmed = true;
  snapshot.central_control = {
    globalKill: false, halted: false, sharedOrderHalt: { available: true, halted: false, revision: 1 }, scopedKills: {},
  };
  snapshot.kill_switch = false;
  snapshot.new_entries_blocked = false;
  snapshot.order_queue = { ...snapshot.order_queue, total: 2, active: 2 };
  snapshot.emergency_stop = { active: false };
  snapshot.kill_switch_rearm_required = false;
  snapshot.execution_availability.ordinaryContinuous = {
    monitorSupported: true, liveDispatchAvailable: true,
    detail: '화면 점검용 가상 환경에서 주문 경로를 지원하며 실행 권한은 부여되지 않았습니다.',
    nextAction: '증권사별 차단 사유와 실행 승인 여부를 확인하세요.',
  };
}
snapshot.checklist = [
  { key: 'api_keys_reviewed', label: 'API·계좌 자동 확인', source: 'automatic', checked: false, required: true },
  { key: 'risk_limits_reviewed', label: '위험 한도 검토', source: 'pending', checked: false, required: true },
  { key: 'notification_channel_reviewed', label: '알림 채널 확인', source: 'pending', checked: false, required: true },
  { key: 'operator_takeover_ready', label: '수동 개입 준비', source: 'pending', checked: false, required: true },
  { key: 'position_reconcile_reviewed', label: '포지션 대조 자동 확인', source: 'automatic', checked: false, required: true },
];
snapshot.generated_at = '2026-09-05T00:00:00Z';
snapshot.live_governance.deploymentId = 'fixture-deployment';
snapshot.live_governance.activeSession = { lifecycleState: 'DRAINING', healthStatus: 'TAINTED', sessionId: 'fixture-session' };
snapshot.strategies = [{ strategy_id: 'fixture-strategy', deployment_id: 'fixture-deployment', name: '화면 검증용 전략', asset: 'KR_STOCK', broker_id: 'kis', symbol: '005930', timeframe: '1d', plugin: 'moving_average_cross', lifecycle: { status: 'before-live-small' }, lifecycle_status: 'before-live-small', promotion: { stage: 'LIVE_SMALL' }, live_small_eligible: false, parameters: {} }];
snapshot.strategies[0].artifactLifecycle = { status: 'backtested', source: 'lifecycle.status', conflicts: [] };
snapshot.strategies[0].artifact_reference = { artifactId: 'fixture-artifact', artifactHash: 'a'.repeat(64) };
snapshot.strategies[0].deploymentLifecycle = { status: 'before-live-small', source: 'deployment-registry', updatedAt: '', history: [] };
const originalStrategy = snapshot.strategies[0];
originalStrategy.account_id = 'live-account:kis:fixture';
const directCandidate = { rootKey: 'fixture-root', candidateId: 'portfolio:fixture', identityHash: 'fixture-identity',
  registryHash: 'fixture-registry', name: '합성 Backtester 포트폴리오', brokerId: 'kis', members: [{}], paperRequired: false };
const directAccount = { profileId: 'fixture-account-kis', brokerId: 'kis', alias: '가상 KIS 계좌', maskedAccount: '••21' };
const directDeployment = { ...originalStrategy, name: directCandidate.name, strategy_id: 'direct-fixture-strategy',
  deployment_id: 'direct:fixture-deployment', lifecycle_status: 'backtested', lifecycle: { status: 'backtested' },
  deploymentLifecycle: { ...originalStrategy.deploymentLifecycle, status: 'backtested' }, live_small_eligible: true,
  live_eligible: true, paper_trader_verified: false, promotion: { stage: 'unknown' },
  direct_execution: { required: true, ready: true, binding: { brokerId: 'kis', portfolioArtifact: { artifactId: 'fixture' } } } };
const cryptoAccount = 'live-account:binance:fixture';
const operationA = { ...originalStrategy, account_id: cryptoAccount, strategy_id: 'fixture-strategy-a',
  deployment_id: 'fixture-deployment-a', name: '시험 운용 A', broker_id: 'binance', asset: 'CRYPTO', symbol: 'BTCUSDT', timeframe: '1h' };
const operationB = { ...operationA, strategy_id: 'fixture-strategy-b', deployment_id: 'fixture-deployment-b', name: '시험 운용 B' };
const runtimeAId = 'runtime-fixture-operation-a';
snapshot.automation_profiles = [{ id: 'stock', title: '화면 검증용 프로필', provider: 'kis', provider_label: 'KIS fixture', asset_scope: ['KR_STOCK'], broker_ids: ['kis'], strategy_count: 1, live_strategy_count: 0, ready: false, mode: 'MONITOR', enabled: false, detail: '브로커 연결 없는 화면 테스트', last_action: '대기' }];
snapshot.continuous_runtime = { running: false, phase: 'STOPPED', profiles: {} };
if (settingsReview) {
  snapshot.continuous_runtime = { running: true, phase: 'DEGRADED', runtimes: {
    'fixture-shared-cash': {
      running: true, phase: 'DEGRADED', mode: 'SMALL_LIVE', profileId: 'crypto', brokerId: 'binance',
      deploymentId: 'fixture-shared-cash-deployment', portfolioId: 'fixture-shared-cash-portfolio',
      sharedCashExecution: { status: 'RECONCILIATION_REQUIRED' },
    },
  } };
}
snapshot.shared_fx_reference = {
  schemaVersion: 'trading-system-shared-fx-v1',
  quotes: {
    USD: { currency: 'USD', quoteCurrency: 'KRW', rate: 1325.5, source: 'frankfurter-ecb', kind: 'daily-reference',
      status: 'fresh', asOf: '2026-09-05', fetchedAt: '2026-09-05T00:00:00Z' },
    USDT: { currency: 'USDT', quoteCurrency: 'KRW', rate: 1400, source: 'upbit', kind: 'last-trade',
      status: 'stale', asOf: '2026-09-05T00:00:00Z', lastRefreshStatus: 'failed' },
  },
};

snapshot.accounts = [
  { broker_id: 'kis', broker_name: 'KIS 국내', account: '합성 국내계좌', currency: 'KRW', broker_cash_value: 100000, broker_equity_value: 400000, valuation_basis: 'broker_equity' },
  { broker_id: 'upbit', broker_name: 'Upbit', account: '합성 현물계좌', currency: 'KRW', broker_cash_value: 50000, broker_equity_value: 50000, valuation_basis: 'cash_only' },
  { broker_id: 'binance-futures', broker_name: 'Binance 선물', account: '합성 선물계좌', currency: 'USDT', broker_cash_value: 80, broker_equity_value: 100, valuation_basis: 'margin_balance' },
];
snapshot.positions = [
  { broker_id: 'kis', broker_name: 'KIS', asset: '한국주식', symbol: '005930', broker_qty_value: 2, broker_qty: '2', program_qty: '2', broker_value: 200000, current_price: 100000, currency: 'KRW', valuation_basis: 'market_value' },
  { broker_id: 'kis', broker_name: 'KIS', asset: '한국주식', symbol: '035420', broker_qty_value: 1, broker_qty: '1', program_qty: '1', broker_value: 100000, current_price: 100000, currency: 'KRW', valuation_basis: 'market_value' },
  { broker_id: 'upbit', broker_name: 'Upbit', asset: '코인', symbol: 'KRW-BTC', broker_qty_value: .1, broker_qty: '.1', program_qty: '.1', broker_value: 50000, current_price: 500000, currency: 'KRW', valuation_basis: 'market_value' },
  { broker_id: 'binance-futures', broker_name: 'Binance 선물', asset: '코인', symbol: 'BTCUSDT', position_side: 'LONG', broker_qty_value: .01, broker_qty: '.01', program_qty: '.01', broker_value: 400, current_price: 40000, currency: 'USDT', valuation_basis: 'market_notional' },
];
if (tossAllocationReview) {
  const account = {
    broker_id: 'toss', account: '토스증권 ••••1234', observed_at: new Date().toISOString(),
    account_identity_verified: true, toss_holdings_observed: true, lookup_status: 'success',
    valuation_basis: 'buying_power_only', valuation_complete: false,
  };
  snapshot.accounts.push(
    { ...account, currency: 'KRW', broker_available_cash_value: 672 },
    { ...account, currency: 'USD', broker_available_cash_value: 0 },
  );
  const holding = { broker_id: 'toss', account: account.account, valuation_basis: 'market_value' };
  snapshot.positions.push(
    { ...holding, symbol: '005930', name: '삼성전자', currency: 'KRW', broker_qty_value: 2, broker_value: 150000 },
    { ...holding, symbol: '035420', name: 'NAVER', currency: 'KRW', broker_qty_value: 1, current_price: 300000 },
    { ...holding, symbol: 'AAPL', name: 'Apple', currency: 'USD', broker_qty_value: 1, broker_value: 220 },
  );
}
const server = createServer(async (request, response) => {
  try {
    const pathname = decodeURIComponent(new URL(request.url, 'http://127.0.0.1').pathname);
    if (pathname.startsWith('/api/') || request.method !== 'GET') {
      response.writeHead(403).end('No backend in fixture server');
      return;
    }
    const target = resolve(dist, `.${pathname === '/' ? '/index.html' : pathname}`);
    if (!target.startsWith(`${dist}${sep}`)) {
      response.writeHead(403).end();
      return;
    }
    const content = await readFile(target);
    response.writeHead(200, { 'Content-Type': { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml' }[extname(target)] || 'application/octet-stream' });
    response.end(content);
  } catch {
    response.writeHead(404).end();
  }
});
await new Promise((resolveListen) => server.listen(0, '127.0.0.1', resolveListen));
const origin = `http://127.0.0.1:${server.address().port}`;
await mkdir(output, { recursive: true });
async function singleRowTabMetrics(tablist) {
  return tablist.evaluate((row) => {
    const tabs = [...row.querySelectorAll(':scope > [role=tab]')];
    const tops = tabs.map((tab) => tab.getBoundingClientRect().top);
    const clipped = tabs.flatMap((tab) => [...tab.querySelectorAll('.ts-nested-tabs__label, .ts-nested-tabs__detail')]
      .filter((label) => label.scrollWidth > label.clientWidth + 1 || label.getClientRects().length > 1)
      .map((label) => label.textContent));
    return {
      label: row.getAttribute('aria-label'),
      tabs: tabs.length,
      rowDifference: Math.max(...tops) - Math.min(...tops),
      clipped,
      nowrap: tabs.every((tab) => getComputedStyle(tab).whiteSpace === 'nowrap'),
    };
  });
}

// Provider tabs wrap into a grid. The section tabs above them still scroll as one row.
async function providerGridProbe(tablist) {
  return tablist.evaluate(list => {
    const original = list.getAttribute('style');
    const measure = () => {
      const bounds = list.getBoundingClientRect();
      const tabs = [...list.querySelectorAll(':scope > [role=tab]')];
      const rects = tabs.map(tab => tab.getBoundingClientRect());
      return {
        tabs: tabs.length,
        rows: new Set(rects.map(rect => Math.round(rect.top))).size,
        overflow: list.scrollWidth - list.clientWidth,
        clipped: tabs.flatMap((tab, index) => {
          const rect = rects[index];
          const label = tab.querySelector('.ts-nested-tabs__label');
          return !rect.width || !rect.height || rect.left < bounds.left - 1 || rect.right > bounds.right + 1 ||
            rect.top < bounds.top - 1 || rect.bottom > bounds.bottom + 1 ||
            !label || label.scrollWidth > label.clientWidth + 1 || label.scrollHeight > label.clientHeight + 1 ||
            tab.scrollWidth > tab.clientWidth + 1 || tab.scrollHeight > tab.clientHeight + 1 ? [tab.innerText] : [];
        }),
      };
    };
    try {
      const normal = measure();
      list.style.setProperty('inline-size', '180px', 'important');
      list.style.setProperty('max-inline-size', '180px', 'important');
      return { normal, narrow: measure() };
    } finally {
      if (original === null) list.removeAttribute('style');
      else list.setAttribute('style', original);
    }
  });
}

async function singleRowKeyboardProbe(tablist) {
  const tabs = tablist.locator(':scope > [role=tab]:not(:disabled)');
  const first = tabs.first();
  const last = tabs.last();
  const saved = await tablist.evaluate((row) => {
    const original = row.getAttribute('style');
    row.style.setProperty('inline-size', '96px', 'important');
    row.style.setProperty('max-inline-size', '96px', 'important');
    row.scrollLeft = 0;
    return original;
  });
  const inspect = (tab) => {
    const row = tab.parentElement;
    const viewport = row.getBoundingClientRect();
    const button = tab.getBoundingClientRect();
    return {
      focused: document.activeElement === tab,
      scrollLeft: row.scrollLeft,
      overflow: row.scrollWidth - row.clientWidth,
      visible: button.right > viewport.left && button.left < viewport.right,
    };
  };
  try {
    await first.focus();
    await first.press('End');
    const end = await last.evaluate(inspect);
    await last.press('Home');
    const home = await first.evaluate(inspect);
    return { ...end, home: home.focused && home.visible && home.scrollLeft < end.scrollLeft, homeScrollLeft: home.scrollLeft };
  } finally {
    await tablist.evaluate((row, original) => {
      if (original === null) row.removeAttribute('style');
      else row.setAttribute('style', original);
    }, saved);
  }
}

const browser = await chromium.launch({ channel: 'msedge', headless: true });
const report = { ok: false, brokerIO: 0, externalRequests: [], views: [], apiRequests: [], telegram: [], directDeployment: [], styles: [], fxPopup: [], tossSettings: [], koreanLabels: [], singleRows: [], tabKeyboard: [] };
try {
  const configurations = fontReview
    ? [1024, 1920].flatMap(width => ['light', 'dark'].map(theme => ({ viewport: { width, height: 1000 }, theme })))
    : [
      { viewport: { width: 1280, height: 800 }, theme: 'light' },
      { viewport: { width: 1920, height: 1080 }, theme: settingsReview ? 'dark' : 'light' },
    ];
  if (brokerReadinessReview) {
    configurations.splice(0, configurations.length, ...[
      [1600, 1, 'light'], [1280, 1.25, 'dark'], [1180, 1.5, 'light'],
    ].map(([width, deviceScaleFactor, theme]) => ({ viewport: { width, height: 850 }, theme, deviceScaleFactor })));
  } else if (diagnosticsOnly) {
    configurations.unshift({ viewport: { width: 780, height: 800 }, theme: 'light', deviceScaleFactor: 1.5 });
  } else if (operationWorkspaceReview) {
    configurations.unshift({ viewport: { width: 780, height: 840 }, theme: 'light' });
  } else if (orderLayoutReview || savedSearchReview) {
    configurations.splice(0, configurations.length, ...[[1600, 1], [1280, 1.25], [1180, 1.5]].map(([width, deviceScaleFactor]) => ({ viewport: { width, height: 850 }, theme: 'dark', deviceScaleFactor })));
  } else if (settingsReview && process.env.LIVE_SETTINGS_NARROW === '1') {
    configurations.splice(0, configurations.length, { viewport: { width: 1180, height: 760 }, theme: 'dark' });
  }
  for (const {viewport,theme,deviceScaleFactor=1} of configurations) {
    snapshot.strategies = [originalStrategy];
    if (operationWorkspaceReview) {
      snapshot.strategies.push(operationA, operationB);
      snapshot.automation_profiles = [snapshot.automation_profiles[0], { ...snapshot.automation_profiles[0], id: 'crypto', provider: 'upbit' }];
      snapshot.continuous_runtime = { running: true, runtimes: { [runtimeAId]: {
        profileId: 'crypto', running: true, phase: 'RUNNING', mode: 'MONITOR', brokerId: 'binance',
        accountBindingId: cryptoAccount, deploymentId: operationA.deployment_id, strategyName: operationA.name,
        engine: { barCount: 2, decisionCount: 1, recentCycles: [{ cycleId: 'operation-a-cycle', occurredAt: '2026-12-10T20:00:00Z',
          decisions: [{ strategyId: operationA.strategy_id, signal: 'HOLD', reason: '운용 A 신호 기록', bar: { symbol: 'BTCUSDT' } }] }] },
        dispatch: { recent: [{ command_id: 'operation-a-order-command' }] },
      } } };
      snapshot.orders = [{ order_id: 'operation-a-order', symbol: 'BTCUSDT', broker_id: 'binance', state: 'FILLED',
        continuous_dispatch: { commandId: 'operation-a-order-command' }, side: 'BUY' },
      { order_id: 'operation-b-order', symbol: 'BTCUSDT', broker_id: 'binance', state: 'REJECTED', side: 'SELL' }];
      snapshot.execution_events = { recent: [{ event_id: 'operation-a-fill', order_id: 'operation-a-order', symbol: 'BTCUSDT',
        broker_id: 'binance', state: 'filled', quantity: 2, price: 90000 }] };
    }
    const context = await browser.newContext({ viewport, deviceScaleFactor, serviceWorkers: 'block' });
    await context.addInitScript(()=>{window.pywebview={api:{functional_http_session:async()=>({ok:true,available:true,csrfHeader:'X-LiveTrader-CSRF',csrfToken:'fixture-csrf-'.repeat(4)})}};});
    const page = await context.newPage();
    const errors = [];
    let failAccountRead = false;
    let telegramChecks = 0;
    let telegramState = 'not_configured';
    let directRegistrations = 0;
    const runtimeMutations = [];
    let lostStopReceipt;
    let receiptLookups = 0;
    let tossCredentialSaves = 0;
    let tossSavedAccount = '1';
    let presets = savedSearchReview ? Array.from({ length: 10 }, (_, index) => ({
      id: `fixture-search-${index + 1}`, name: `시험 검색 ${index + 1}`, entity: 'strategy', sourceApp: 'fixture',
      filters: { query: `query-${index + 1}` }, updatedAt: new Date(Date.UTC(2026, 11, 8, 0, index)).toISOString(),
    })).concat({ id: 'fixture-portfolio', name: '포트폴리오 검색 보존', entity: 'portfolio' }) : [];
    const deleteRequests = [];
    const tossSettings = () => ({
      groups: [{ id: 'toss', label: '토스증권' }, { id: 'kis', label: '한국투자증권' }],
      fields: [
        { key: 'KIS_APP_KEY', label: 'KIS app key', detail: '', group: 'kis', kind: 'secret', configured: true },
        { key: 'TOSS_CLIENT_ID', label: '토스증권 Client ID', detail: '', group: 'toss', kind: 'secret', required: true, configured: tossCredentialSaves > 0 },
        { key: 'TOSS_CLIENT_SECRET', label: '토스증권 Client Secret', detail: '', group: 'toss', kind: 'secret', required: true, configured: tossCredentialSaves > 0 },
        { key: 'TOSS_ACCOUNT_SEQ', label: '토스 공식 API 계좌 식별값', detail: '', group: 'toss', kind: 'secret', configured: true },
      ],
    });
    page.on('pageerror', (error) => errors.push(error.message));
    await context.route('**/*', async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      if (url.origin !== origin) {
        report.externalRequests.push(url.origin);
        await route.abort();
        return;
      }
      if (!url.pathname.startsWith('/api/')) {
        await route.continue();
        return;
      }
      report.apiRequests.push({ path: url.pathname, method: request.method(), viewport: viewport.width });
      if ((diagnosticsOnly || tossAllocationReview || brokerReadinessReview) && request.method() !== 'GET') {
        assert.ok(['/api/execution-events', '/api/reconcile'].includes(url.pathname));
        assert.equal(request.postDataJSON().display_only, true);
      }
      let body = { ok: true };
      if(url.pathname === '/api/preparation/sources' && sealedPreparation) body = sealedPreparation.sources;
      else if(url.pathname === '/api/preparation/preview' && sealedPreparation) {
        assert.equal(request.method(),'POST');const input=request.postDataJSON();assert.equal(input.readAccount,false);
        const key=JSON.stringify(input.source);const value=sealedPreparation.previews[key];assert.ok(value,'exact20 sealed source preview only');
        body={...value,asOf:new Date().toISOString(),expiresAt:new Date(Date.now()+60000).toISOString()};
      }
      else if (url.pathname === '/api/paper-candidates' && candidateReview) body = candidateReview.before;
      else if(url.pathname === '/api/monitor-trial/run' && candidateReview){assert.equal(request.method(),'POST');assert.deepEqual(request.postDataJSON(),candidateReview.trialRequest);body=candidateReview.trialResult;}
      else if (url.pathname === '/api/snapshot') body = snapshot;
      else if (url.pathname === '/api/broker-readiness') {
        assert.equal(request.method(), 'GET');
        const { brokerReadinessSample } = await import('./broker_readiness_fixture.mjs');
        body = brokerReadinessSample(snapshot.account_configuration_revision);
      }
      else if (url.pathname === '/api/ui-settings') body = { ok: true, settings: {} };
      else if (url.pathname === '/api/toss/operation/catalog') body = { ok: true, items: [] };
      else if (url.pathname === '/api/toss/operation/preferences') body = { ok: true, budgetKrwByMarket: { KR: 5000, US: 5000 }, durationHours: 2 };
      else if (url.pathname === '/api/toss/accounts') {
        assert.equal(request.method(), 'POST');
        assert.deepEqual(request.postDataJSON(), {});
        assert.ok(tossCredentialSaves > 0);
        const accounts = tossCredentialSaves === 1 ? ['1', '2'] : ['3'];
        body = { ok: true, detail: '모의 계좌 목록', accounts: accounts.map(accountSeq =>
          ({ accountSeq, label: `토스증권 · ••••${accountSeq.repeat(4)}`, selected: tossSavedAccount === accountSeq })) };
      }
      else if (url.pathname === '/api/functional-test') body = EMPTY_FUNCTIONAL_TEST_WORKSPACE;
      else if (url.pathname === '/api/search-presets') {
        body = { schemaVersion: 1, presets, updatedAt: savedSearchReview ? '2026-12-08T01:00:00Z' : '' };
        if (savedSearchReview && request.method() === 'POST') {
          const { removeIds } = request.postDataJSON();
          assert.deepEqual(removeIds, ['fixture-search-2', 'fixture-search-4', 'fixture-search-6', 'fixture-search-8', 'fixture-search-10']);
          deleteRequests.push(removeIds);
          if (deleteRequests.length === 1) body = { ok: false, error: '모의 저장 실패 · 다시 시도하세요.' };
          else {
            presets = presets.filter(preset => !removeIds.includes(preset.id));
            body = { ...body, presets, removedCount: 5, missingCount: 0 };
          }
        }
      }
      else if (url.pathname === '/api/artifact-metadata') body = { items: {} };
      else if (url.pathname === '/api/env-settings') {
        if (request.method() === 'POST') {
          const { values, confirmed } = request.postDataJSON();
          assert.equal(confirmed, false);
          if (Object.hasOwn(values, 'TOSS_ACCOUNT_SEQ')) {
            assert.equal(tossCredentialSaves, 1);
            assert.deepEqual(values, { TOSS_ACCOUNT_SEQ: '2' });
            tossSavedAccount = '2';
          } else {
            const expected = tossCredentialSaves === 0
              ? { TOSS_CLIENT_ID: 'fixture-id', TOSS_CLIENT_SECRET: 'fixture-secret' }
              : { TOSS_CLIENT_SECRET: 'fixture-new-secret' };
            assert.deepEqual(values, expected);
            tossCredentialSaves++;
          }
        }
        body = { ok: true, settings: { ...tossSettings(), tossAccountDisplay: tossCredentialSaves === 1 && tossSavedAccount === '2' ? '••••2222' : '' } };
      }
      else if (url.pathname === '/api/direct-strategies') {
        assert.equal(request.method(), 'GET');
        body = { ok: true, candidates: [directCandidate], accounts: [directAccount], ordersSubmitted: 0,
          unavailable: operationWorkspaceReview ? [{ rootKey: 'fixture-root', candidateId: 'portfolio:mixed',
            name: 'Binance와 KIS 혼합 포트폴리오', reason: '서로 다른 거래소를 포함하는 포트폴리오는 한 운용에 연결할 수 없습니다.' }] : [] };
      }
      else if (operationWorkspaceReview && ['/api/runtime/start', '/api/runtime/stop'].includes(url.pathname)) {
        assert.equal(request.method(), 'POST');
        const input = request.postDataJSON();
        runtimeMutations.push({ path: url.pathname, input });
        if (url.pathname.endsWith('/stop')) {
          assert.equal(input.profile_id, 'crypto');
          assert.equal(input.runtime_id, runtimeAId);
          assert.equal(input.deployment_id, operationA.deployment_id);
          snapshot.continuous_runtime.runtimes[runtimeAId].running = false;
          snapshot.continuous_runtime.runtimes[runtimeAId].phase = 'STOPPED';
          snapshot.continuous_runtime.running = false;
          const requestId = request.headers()['x-live-runtime-request-id'];
          assert.match(requestId ?? '', /^[a-f0-9-]{36}$/);
          lostStopReceipt = { requestId, status: 'SUCCEEDED', scope: { action: 'stop', profileId: 'crypto',
            runtimeId: runtimeAId, deploymentId: operationA.deployment_id } };
          await route.abort('failed');
          return;
        } else {
          assert.equal(input.profile_id, 'stock');
          assert.equal(input.mode, 'MONITOR');
          assert.equal(input.deployment_id, originalStrategy.deployment_id);
          assert.equal(input.strategy_id, originalStrategy.strategy_id);
          const id = 'runtime-fixture-stock';
          snapshot.continuous_runtime.runtimes[id] = { runtimeId: id, profileId: 'stock', running: true, phase: 'RUNNING',
            mode: 'MONITOR', brokerId: 'kis', accountBindingId: originalStrategy.account_id, deploymentId: originalStrategy.deployment_id };
          snapshot.continuous_runtime.running = true;
        }
        body = { ok: true, snapshot };
      }
      else if (operationWorkspaceReview && url.pathname === '/api/runtime/action-receipt') {
        assert.equal(request.method(), 'GET');
        assert.equal(url.searchParams.get('requestId'), lostStopReceipt?.requestId);
        receiptLookups++;
        body = { ok: true, receipt: lostStopReceipt };
      }
      else if (url.pathname === '/api/direct-strategies/register') {
        assert.equal(request.method(), 'POST');
        assert.deepEqual(request.postDataJSON(), { rootKey: directCandidate.rootKey, candidateId: directCandidate.candidateId,
          identityHash: directCandidate.identityHash, registryHash: directCandidate.registryHash,
          accountProfileId: directAccount.profileId, capitalPercent: 10 });
        directRegistrations++;
        snapshot.strategies = [originalStrategy, directDeployment];
        body = { ok: true, deploymentId: directDeployment.deployment_id, authorizationGranted: false, ordersSubmitted: 0, mode: 'MONITOR' };
      }
      else if (url.pathname === '/api/telegram/connection') {
        assert.equal(request.method(), 'GET');
        const checkedAt = '2026-12-02T06:00:00Z';
        telegramChecks++;
        const connection = telegramState === 'not_configured'
          ? { status: 'not_configured', connected: false, notificationsEnabled: false, checkedAt }
          : telegramState === 'error'
            ? { status: 'error', connected: false, notificationsEnabled: false, checkedAt, detail: '가상 텔레그램 연결 오류' }
            : { status: 'connected', connected: true, notificationsEnabled: false, checkedAt, detail: '가상 봇 · 가상 채팅 접근 확인' };
        body = { ok: true, connection };
      }
      else if (url.pathname === '/api/checklist' && request.method() === 'POST') {
        const input = request.postDataJSON();
        const item = snapshot.checklist.find((row) => row.key === input.name);
        assert.ok(item && ['manual', 'pending'].includes(item.source), 'only an explicit operator acknowledgement can change');
        item.checked = input.value;
        item.source = 'manual';
        body = { ok: true, snapshot };
      }
      else if (url.pathname === '/api/execution-events' || url.pathname === '/api/reconcile') {
        assert.equal(request.postDataJSON().display_only, true);
        body = { ok: true, snapshot: {
          ...snapshot,
          reconciliation: {
            accounts: [{}],
            summary: { account_count: 1, error_count: Number(failAccountRead), api_required_count: 0, last_run: '2026-11-30T00:00:00Z' },
          },
        } };
      }
      else if (url.pathname.includes('validation')) body = { ok: true, validation: { ok: true, candidates: [] } };
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });
    });
    await page.goto(origin);
    if (brokerReadinessReview) {
      const { checkBrokerReadiness } = await import('./broker_readiness_fixture.mjs');
      report.views.push(await checkBrokerReadiness({
        page, origin, output, viewport, deviceScaleFactor, theme, apiRequests: report.apiRequests,
        accountRevision: snapshot.account_configuration_revision,
      }));
      assert.deepEqual(errors, [], 'no runtime errors');
      await context.close();
      continue;
    }
    if (operationWorkspaceReview) {
      const nav = page.locator('.nav-list');
      await nav.getByRole('button', { name: '자동매매', exact: true }).click();
      const table = page.getByRole('table', { name: '내 운용', exact: true });
      const selectA = table.getByRole('button', { name: operationA.name, exact: true });
      const selectB = table.getByRole('button', { name: operationB.name, exact: true });
      const selectStock = table.getByRole('button', { name: originalStrategy.name, exact: true });
      const start = page.getByRole('button', { name: '관찰 (주문 없음) 시작', exact: true });
      const activity = page.getByRole('region', { name: '선택 운용의 최근 기록' });
      const topbar = page.locator('.topbar');
      await selectA.waitFor();
      assert.equal(await table.getByRole('button', { pressed: true }).count(), 0);
      assert.equal(await start.isDisabled(), true);
      await topbar.getByText('실행 중 1개', { exact: true }).waitFor();
      assert.equal(await topbar.getByText(/조회 중인 배포/).count(), 0);
      assert.equal(await page.getByRole('tablist', { name: '자동화 자산군' }).count(), 0);

      await page.getByRole('button', { name: /전략·포트폴리오 추가/ }).click();
      await page.getByRole('table', { name: '저장본별 연결 차단 사유' }).getByText(/서로 다른 거래소/).waitFor();
      await page.getByRole('button', { name: /전략·포트폴리오 추가/ }).click();
      await selectA.press('Enter');
      await activity.getByText('운용 A 신호 기록', { exact: true }).waitFor();
      await activity.getByText('2 @ 90000', { exact: true }).waitFor();
      assert.equal(await activity.getByText('거부됨', { exact: true }).count(), 0);
      await selectB.click();
      await page.getByText(/같은 계좌에서 실행 중인 운용/).waitFor();
      assert.equal(await start.isDisabled(), true);
      assert.equal(await activity.getByText('운용 A 신호 기록', { exact: true }).count(), 0);
      assert.equal(await selectB.getAttribute('aria-pressed'), 'true');
      await topbar.getByText('실행 중 1개', { exact: true }).waitFor();
      assert.equal(runtimeMutations.length, 0);

      await page.getByRole('button', { name: /^이 실행 중지 · 시험 운용 A/ }).click();
      const receiptCheck = page.getByRole('button', { name: '같은 요청 결과 확인', exact: true });
      await receiptCheck.waitFor();
      await page.reload();
      await nav.getByRole('button', { name: '자동매매', exact: true }).click();
      await receiptCheck.waitFor();
      const receiptDetails = page.locator('details.live-page-status-detail > summary');
      await receiptDetails.click();
      await page.getByText(lostStopReceipt.requestId, { exact: true }).waitFor();
      await receiptDetails.click();
      assert.equal(await selectB.getAttribute('aria-pressed'), 'true');
      assert.equal(runtimeMutations.length, 1);
      await receiptCheck.click();
      await page.getByRole('status').filter({ hasText: /^운용 중지 · 상태 확인$/ }).waitFor();
      await topbar.getByText('실행 대기', { exact: true }).waitFor();
      assert.equal(receiptLookups, 1);
      assert.equal(runtimeMutations.length, 1);
      await selectStock.click();
      assert.equal(await start.isEnabled(), true);
      await start.click();
      await topbar.getByText('실행 중 1개', { exact: true }).waitFor();
      assert.deepEqual(runtimeMutations.map(({ path }) => path), ['/api/runtime/stop', '/api/runtime/start']);

      for (const [tool, destination] of [['여러 운용 함께 검토', '#live-operation-batch'],
        ['토스 현금 운용 도구', '#live-operation-toss'], ['한도·안전장치', '#live-operation-risk']]) {
        await page.getByRole('button', { name: tool, exact: true }).click();
        await page.locator(destination).waitFor();
        assert.equal(await nav.getByRole('button', { name: '자동매매', exact: true }).getAttribute('aria-current'), 'page');
        assert.equal(await selectStock.getAttribute('aria-pressed'), 'true');
      }
      await page.getByRole('button', { name: '내 운용', exact: true }).click();
      await page.screenshot({ path: resolve(output, `operation-workspace-${viewport.width}.png`) });
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      assert.equal(runtimeMutations.length, 2);
      assert.deepEqual(errors, []);
      report.views.push({ viewport: viewport.width, label: '자동매매', selectionChangedWithoutStarting: true,
        sameAccountBlocked: true, mixedBrokerRejected: true, exactStartAndStopMockCalls: runtimeMutations.length, originalReceiptLookups: receiptLookups });
      await context.close();
      continue;
    }
    if (tossAllocationReview) {
      await page.locator('.nav-list').getByRole('button', { name: '계좌·잔고', exact: true }).click();
      const allocation = page.getByRole('region', { name: /^내 실계좌 구성(?: · 이전 관측값)?$/ });
      const card = label => allocation.locator('.ts-allocation-card').filter({ has: page.getByText(label, { exact: false }) });
      const kr = card('토스증권 국내');
      const us = card('토스증권 미국');
      const legendItems = account => account.locator('.ts-allocation-legend li');
      await kr.getByRole('img', { name: /KRW 보유 주식 구성 450,000원/ }).waitFor();
      await us.getByRole('img', { name: /USD 보유 주식 구성 220 USD/ }).waitFor();
      assert.deepEqual(await legendItems(kr).allTextContents(), ['NAVER66.7%', '삼성전자33.3%']);
      assert.deepEqual(await legendItems(us).allTextContents(), ['Apple100.0%']);
      for (const [account, buyingPower] of [[kr, '672원'], [us, '0 USD']]) {
        assert.equal(await account.locator('.ts-allocation-center-label').textContent(), '주식 소계');
        assert.equal(await account.locator('.ts-allocation-holdings-basis div').filter({ hasText: '예수금·현금 비중' }).locator('dd').textContent(), '미확인');
        assert.equal(await account.locator('.ts-allocation-holdings-basis div').filter({ hasText: '매수 가능 금액' }).locator('dd').textContent(), buyingPower);
        assert.doesNotMatch(await account.locator('.ts-allocation-legend').innerText(), /현금|예수금|매수 가능/);
      }
      const kis = card('KIS 국내');
      const upbit = card('Upbit 현물');
      await kis.getByRole('img', { name: /KRW 자산 구성 400,000원/ }).waitFor();
      await upbit.getByRole('img', { name: /KRW 자산 구성 100,000원/ }).waitFor();
      assert.match((await legendItems(kis).allTextContents()).join(' '), /현금25.0%/);
      assert.match((await legendItems(upbit).allTextContents()).join(' '), /현금50.0%/);
      const scope = allocation.getByRole('combobox', { name: '계좌 범위' });
      await scope.selectOption({ label: '토스증권 국내 · ••••1234' });
      assert.equal(await allocation.locator('.ts-allocation-card').count(), 1);
      const positions = allocation.locator('tbody tr');
      assert.equal(await positions.count(), 2);
      for (const [stock, value] of [['NAVER', '300,000원'], ['삼성전자', '150,000원']]) {
        const row = positions.filter({ hasText: stock });
        assert.equal(await row.getByRole('cell', { name: value, exact: true }).count(), 1);
        assert.equal(await row.getByRole('cell').last().textContent(), '—', 'the account-wide ratio remains unknown');
      }
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      await allocation.screenshot({ path: resolve(output, `toss-holdings-kr-${viewport.width}.png`) });
      await scope.selectOption({ label: '토스증권 미국 · ••••1234' });
      assert.equal(await positions.count(), 1);
      assert.match(await positions.first().innerText(), /Apple[\s\S]*220 USD/);
      assert.equal(await positions.first().getByRole('cell').last().textContent(), '—');
      await allocation.screenshot({ path: resolve(output, `toss-holdings-us-${viewport.width}.png`) });
      assert.deepEqual(errors, [], 'no runtime errors');
      report.views.push({ viewport: viewport.width, label: '토스증권 보유 주식 구성',
        krHoldings: 2, krBuyingPower: 672, usHoldings: 1, usBuyingPower: 0, fullCashRatiosShown: false, kisAndUpbitPreserved: true });
      await context.close();
      continue;
    }
    if (savedSearchReview) {
      await page.locator('.nav-list').getByRole('button', { name: '자동매매', exact: true }).click();
      await page.getByRole('button', { name: /운용 검색·저장한 검색/ }).click();
      const manager = page.locator('.saved-strategy-search-manager');
      await manager.locator('summary').click();
      const boxes = manager.locator('li input[type=checkbox]');
      assert.equal(await boxes.count(), 10);
      assert.equal(await manager.getByText('포트폴리오 검색 보존', { exact: false }).count(), 0);
      const apply = page.getByRole('combobox', { name: '저장된 전략 검색' });
      const query = page.locator('.strategy-discovery-search input');
      await apply.selectOption('fixture-search-1');
      assert.equal(await query.inputValue(), 'query-1');
      for (const index of [1, 3, 5, 7, 9]) await boxes.nth(index).check();
      const header = manager.getByRole('checkbox', { name: '전체 선택' });
      assert.equal(await header.evaluate(input => input.indeterminate), true);
      const submit = manager.getByRole('button', { name: '선택 5개 삭제' });
      let confirmations = 0;
      page.on('dialog', async dialog => {
        assert.match(dialog.message(), /5개/);
        confirmations++;
        if (confirmations === 1) await dialog.dismiss();
        else await dialog.accept();
      });
      await submit.click();
      assert.equal(deleteRequests.length, 0);
      await submit.click();
      await page.getByRole('alert').filter({ hasText: '모의 저장 실패' }).waitFor();
      assert.equal(await boxes.count(), 10);
      assert.equal(await manager.locator('li input:checked').count(), 5);
      await submit.focus();
      await page.screenshot({ path: resolve(output, `saved-search-retry-${viewport.width}.png`) });
      await submit.click();
      await page.getByRole('status').filter({ hasText: '5개 삭제 · 5개 남음' }).waitFor();
      assert.equal(await boxes.count(), 5);
      assert.deepEqual(await apply.locator('option').evaluateAll(options => options.map(option => option.value)),
        ['', 'fixture-search-1', 'fixture-search-3', 'fixture-search-5', 'fixture-search-7', 'fixture-search-9']);
      assert.equal(await query.inputValue(), 'query-1');
      assert.ok(presets.some(preset => preset.id === 'fixture-portfolio'));
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      assert.deepEqual(errors, []);
      report.views.push({ viewport: viewport.width, deviceScaleFactor, label: '저장 검색 정리', confirmations, deleteRequests: deleteRequests.length, portfolioPreserved: true });
      await context.close();
      continue;
    }
    if (orderLayoutReview) {
      await page.locator('.nav-list').getByRole('button', { name: '주문·체결', exact: true }).click();
      await page.getByRole('button', { name: /주문 근거·이력/ }).click();
      const investigation = page.getByRole('button', { name: '주문 조사 내역 · 마지막 대조' });
      await investigation.click();
      assert.equal(await investigation.getAttribute('aria-expanded'), 'true');
      await investigation.scrollIntoViewIfNeeded();
      await investigation.focus();
      const spacing = await investigation.evaluate(button => {
        const pane = button.closest('.order-workspace-detail').getBoundingClientRect();
        const control = button.getBoundingClientRect();
        return [control.left - pane.left, pane.right - control.right];
      });
      assert.ok(spacing.every(inset => inset >= 8), `order investigation focus must clear both edges: ${spacing}`);
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      await investigation.press('Enter');
      assert.equal(await investigation.getAttribute('aria-expanded'), 'false');
      if (orderDiagnosticsReview) {
        const { checkOrderDiagnostics } = await import('./order_diagnostics_fixture.mjs');
        report.views.push(await checkOrderDiagnostics({ page, output, viewport }));
      }
      assert.deepEqual(errors, [], 'no runtime errors');
      report.views.push({ viewport: viewport.width, deviceScaleFactor, label: '주문 조사 내역', spacing });
      await context.close();
      continue;
    }
    await page.getByRole('heading', { name: '시작 점검', exact: true }).waitFor();
    const startupPanel = page.getByRole('region', { name: '시작 점검', exact: true });
    await page.getByRole('heading', { name: '설정·진단', exact: true }).waitFor();
    assert.equal(await page.getByRole('tab', { name: '프로그램 진단' }).getAttribute('aria-selected'), 'true');
    const diagnosticsTabs = page.getByRole('tablist', { name: '설정·진단 보기' });
    assert.ok((await diagnosticsTabs.boundingBox()).width >= (await startupPanel.boundingBox()).width - 2);
    assert.ok(await diagnosticsTabs.locator('.ts-nested-tabs__label').evaluateAll(labels =>
      labels.every(label => label.scrollWidth <= label.clientWidth + 1)));
    const retry = startupPanel.getByRole('button', { name: '다시 점검' });
    await startupPanel.getByText(/점검 종료 · 4\/4 처리 · 정상 4개/).waitFor();
    await page.screenshot({ path: resolve(output, `startup-diagnostics-${theme}-${viewport.width}.png`) });
    const priorRequests = report.apiRequests.length;
    failAccountRead = viewport.width === 1920;
    const refreshed = page.waitForResponse(response => new URL(response.url()).pathname === '/api/reconcile');
    await retry.click();
    await page.getByRole('tab', { name: '연결·설정' }).click();
    await refreshed;
    assert.equal(await page.getByRole('tab', { name: '연결·설정' }).getAttribute('aria-selected'), 'true');
    assert.equal(await startupPanel.count(), 0);
    const retryPaths = report.apiRequests.slice(priorRequests).map(request => request.path);
    assert.ok(retryPaths.includes('/api/snapshot') && retryPaths.includes('/api/ui-settings'));
    assert.ok(!report.apiRequests.filter(request => request.viewport === viewport.width).some(request => request.path === '/api/preflight'));
    await page.getByRole('tab', { name: '프로그램 진단' }).click();
    if (failAccountRead) {
      await startupPanel.getByText(/점검 종료 · 4\/4 처리 · 정상 3개 · 오류 1개/).waitFor();
      const timer = startupPanel.getByText(/초 경과/);
      const elapsed = await timer.textContent();
      const endedAt = await startupPanel.getByText(/마지막 확인/).locator('time').getAttribute('datetime');
      await page.waitForTimeout(1200);
      assert.equal(await timer.textContent(), elapsed, '실패한 회차가 종료되면 경과 시간을 멈춰야 합니다.');
      await page.screenshot({ path: resolve(output, `startup-error-${theme}-${viewport.width}.png`) });
      failAccountRead = false;
      await startupPanel.getByRole('button', { name: '초기 계좌·잔고 조회 다시 조회' }).click();
      await startupPanel.getByText(/점검 종료 · 4\/4 처리 · 정상 4개/).waitFor();
      assert.notEqual(await startupPanel.getByText(/마지막 확인/).locator('time').getAttribute('datetime'), endedAt);
    }
    await startupPanel.getByText(/점검 종료 · 4\/4 처리 · 정상 4개/).waitFor();
    report.views.push({ viewport: viewport.width, label: '프로그램 진단', rechecked: true, accountRetryExercised: viewport.width === 1920 });
    if (diagnosticsOnly) {
      assert.equal(await startupPanel.getByRole('listitem').count(), 4);
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      assert.deepEqual(errors, [], 'no runtime errors');
      await context.close();
      continue;
    }
    const navLabels = ['실거래 점검', '자동매매', '실시간 감시', '계좌·잔고', '주문·체결', '작업 상태', '작업 기록', '설정·진단'];
    assert.deepEqual(await page.locator('.nav-list .nav-item').allTextContents().then((items) => items.map((text) => text.trim())), navLabels);
    for (const label of (process.env.CARD_ACCENT_ONLY === '1' ? ['실거래 점검'] : [...navLabels, '주문 연결 시험'])) {
      const checksBeforeNavigation = telegramChecks;
      const parent = label === '주문 연결 시험' ? '설정·진단' : label;
      await page.locator('.nav-list').getByRole('button', { name: parent, exact: true }).click();
      if (label === '주문 연결 시험') {
        await page.getByRole('tab', { name: '연결·설정', exact: true }).click();
        await page.getByRole('button', { name: /고급 검증 도구/ }).click();
        await page.getByRole('button', { name: '주문 연결 시험 열기', exact: true }).click();
      }
      await page.getByRole('heading', { name: label, exact: true }).waitFor();
      if (label === '실거래 점검') {
        await page.getByRole('region', { name: '증권사별 실거래 준비 상태' }).getByRole('table').waitFor();
        await page.getByRole('button', { name: /시작 점검·실행 엔진 기술 근거/ }).click();
        await page.getByRole('button', { name: '새 시작 점검 실행', exact: true }).waitFor();
        assert.equal(await startupPanel.count(), 0);
        await page.getByRole('button', { name: /시작 점검·실행 엔진 기술 근거/ }).click();
      }
      await page.evaluate(() => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))));
      assert.equal(await page.locator('.nav-list [aria-current="page"]').textContent().then((value) => value.trim()), parent);
      assert.equal(await page.getByText('TradingView 추가 분석·차트', { exact: true }).count(), 0);
      assert.equal(await page.getByRole('region', { name: '토스증권 계좌·종목 확인' }).count(), 0);
      assert.equal(await page.getByRole('heading', { name: '저장된 일반 운용 진단', exact: true }).count(), Number(label === '작업 기록'));
      if (label === '자동매매') {
        await page.getByRole('button', { name: '기능 설명', exact: true }).click();
        const help = page.getByRole('dialog', { name: label + ' 기능 설명' });
        await help.getByRole('heading', { name: '주식 정규장·시간외 지원 범위' }).waitFor();
        await help.getByRole('button', { name: '닫기', exact: true }).click();
      } else if (label === '주문 연결 시험') {
        await page.getByRole('button', { name: '기능 설명', exact: true }).click();
        const help = page.getByRole('dialog', { name: '주문 연결 시험 기능 설명' });
        await help.getByText(/실제 자금과 별도 시작 승인이 필요합니다/).waitFor();
        await help.getByText(/약 1~2시간/).waitFor();
        await help.getByRole('button', { name: '닫기', exact: true }).click();
      } else if (!['실시간 감시', '계좌·잔고'].includes(label)) {
        assert.equal(await page.getByRole('button', { name: '기능 설명', exact: true }).count(), 0, label);
      }
      assert.equal(await page.locator('.live-page-purpose').count(), 0);
      if (await page.locator('.live-environment-bar').count()) assert.equal(await page.locator('.live-environment-bar').evaluate(element => getComputedStyle(element).backgroundImage), 'none');
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1);
      assert.equal(overflow, false, `${label} horizontal viewport overflow at ${viewport.width}`);
      if (label === '계좌·잔고') {
        assert.equal(await page.getByText('프로그램 기준 원장', { exact: true }).count(), 0);
        const fxTheme = viewport.width <= 1280 ? 'light' : 'dark';
        await page.evaluate(value => { document.documentElement.dataset.uiTheme = value; }, fxTheme);
        const fx = page.locator('.live-shared-fx details');
        const trigger = fx.locator('summary');
        await trigger.press('Enter');
        await page.locator('.live-shared-fx [role="dialog"]').waitFor();
        await fx.getByText(/1,325.5원.*Frankfurter/).waitFor();
        await fx.getByText(/기한 지난 자료.*Upbit.*최근 갱신 실패/).waitFor();
        await fx.getByText(/외화 현금의 참고 환산/).waitFor();
        const bounds = await fx.evaluate(node => {
          const style = getComputedStyle(node);
          const canvas = document.createElement('canvas');
          canvas.width = 1;
          canvas.height = 1;
          const context = canvas.getContext('2d');
          context.fillStyle = style.backgroundColor;
          context.fillRect(0, 0, 1, 1);
          const rect = node.getBoundingClientRect();
          return { alpha: context.getImageData(0, 0, 1, 1).data[3], border: parseFloat(style.borderTopWidth),
            width: rect.width, height: rect.height, overflow: node.scrollWidth - node.clientWidth };
        });
        assert.ok(bounds.alpha === 255 && bounds.border >= 1 && bounds.overflow <= 1, JSON.stringify(bounds));
        assert.ok(bounds.width <= 740 && bounds.height < 260, JSON.stringify(bounds));
        await fx.screenshot({ path: resolve(output, `shared-fx-${fxTheme}-${viewport.width}.png`) });
        await page.keyboard.press('Escape');
        await page.locator('.live-shared-fx [role="dialog"]').waitFor({ state: 'detached' });
        assert.equal(await trigger.evaluate(node => document.activeElement === node), true);
        await page.evaluate(value => { document.documentElement.dataset.uiTheme = value; }, theme);
        report.fxPopup.push({ viewport: viewport.width, theme: fxTheme, keyboardClosed: true, ...bounds });
      }
      if (label === '작업 기록') {
        await page.getByText('기록 당시 미충족 1건 · 주의 0건 · 세부 기록 보기', { exact: true }).click();
        await page.getByText('이전 준비 검사에서 확인한 문제', { exact: true }).waitFor();
        await page.getByRole('combobox', { name: '기록 종류', exact: true }).selectOption('audit');
        await page.getByRole('heading', { name: '기술 로그', exact: true }).waitFor();
        assert.equal(await page.locator('.nav-list [aria-current="page"]').textContent().then((value) => value.trim()), '작업 기록');
        if (settingsReview) {
          const technical = page.getByRole('grid', { name: '기술 로그 목록' });
          await technical.getByText('주의', { exact: true }).waitFor();
          await technical.getByText('주문', { exact: true }).waitFor();
          assert.equal(await technical.getByText(/^(WARN|ORDER)$/).count(), 0);
          await page.getByText('FIXTURE-ORDER-123', { exact: true }).waitFor();
          for (const query of ['주의', 'WARN', '주문', 'ORDER']) {
            await page.getByRole('textbox', { name: '기술 로그 검색', exact: true }).fill(query);
            await technical.getByText('합성 결과', { exact: true }).waitFor();
          }
          const downloaded = page.waitForEvent('download');
          await page.getByRole('button', { name: 'CSV', exact: true }).click();
          const csv = await readFile(await (await downloaded).path(), 'utf8');
          assert.match(csv, /ORDER,WARN,/);
          await page.getByRole('textbox', { name: '기술 로그 검색', exact: true }).clear();
          await technical.screenshot({ path: resolve(output, `korean-log-${viewport.width}.png`) });
        }
      }
      if (settingsReview && label === '자동매매') {
        const fromRequest = report.apiRequests.length;
        await page.getByRole('table', { name: '내 운용', exact: true }).getByRole('button', { name: originalStrategy.name, exact: true }).click();
        await page.getByRole('button', { name: /전략·포트폴리오 추가/ }).click();
        await page.getByText('계좌 연결 기준', { exact: true }).click();
        await page.getByText(/Paper Trader 모의운용은 선택 사항/).waitFor();
        await page.getByRole('dialog').filter({ hasText: '계좌 연결 기준' }).waitFor();
        await page.keyboard.press('Escape');
        await page.getByText(/Paper Trader 모의운용은 선택 사항/).waitFor({ state: 'hidden' });
        const selector = page.locator('.live-strategy-selector-panel');
        await selector.getByRole('button', { name: /^기존 배포 검증 기록/ }).click();
        const legacyApproval = selector.getByRole('button', { name: '기존 배포 실전 운용 승인', exact: true });
        await selector.getByText(/기존 배포 승인 기능은 종료되었습니다/).waitFor();
        assert.equal(await legacyApproval.count(), 0);
        await page.getByRole('combobox', { name: /^전략 또는 포트폴리오/ }).selectOption('fixture-root:portfolio:fixture');
        await page.getByRole('combobox', { name: /^사용할 계좌/ }).selectOption(directAccount.profileId);
        assert.equal(directRegistrations, 0);
        await page.getByRole('button', { name: '전략과 계좌 연결', exact: true }).click();
        await page.getByRole('heading', { name: `선택 운용 · ${directDeployment.name}`, exact: true }).waitFor();
        assert.equal(await selector.getByRole('button', { name: /^기존 배포 검증 기록/ }).count(), 0);
        assert.equal(await legacyApproval.count(), 0);
        await page.screenshot({ path: resolve(output, `direct-connection-${viewport.width}.png`) });
        await page.locator('#live-operation-start-review').waitFor();
        assert.equal(directRegistrations, 1);
        assert.ok(!report.apiRequests.slice(fromRequest).some((request) =>
          /^\/api\/(paper-candidates|preflight|runtime\/start|short-live-tests\/start)/.test(request.path)));
        report.directDeployment.push({ viewport: viewport.width, registrations: directRegistrations, paperCalls: 0, orders: 0 });
      }
      if (label === '설정·진단') {
        await page.getByRole('tab', { name: '연결·설정', exact: true }).click();
        assert.equal(report.apiRequests.filter(request => request.viewport === viewport.width &&
          ['/api/toss/accounts', '/api/toss/prepare'].includes(request.path)).length, 0);
        const settings = page.locator('.live-connection-assistant-panel');
        await settings.getByRole('tab', { name: '토스증권', exact: true }).click();
        if (settingsReview) {
          const overview = settings.getByRole('tabpanel').getByRole('status').filter({ hasText: '필수 인증정보를 입력하고 저장하세요.' });
          await overview.getByText('미설정', { exact: true }).waitFor();
          assert.doesNotMatch(await overview.innerText(), /missing_credentials/);
        }
        const toss = settings.getByRole('region', { name: '사용할 계좌', exact: true });
        assert.equal(await toss.count(), 1);
        const readAccounts = toss.getByRole('button', { name: '변경', exact: true });
        const accountSelect = toss.getByLabel('토스에서 사용할 계좌');
        const saveCredentials = settings.getByRole('button', { name: '연결 설정 저장', exact: true });
        const clientId = settings.getByLabel('Client ID', { exact: true });
        const secret = settings.getByLabel('Client Secret', { exact: true });
        await toss.getByText('Client ID와 Client Secret을 먼저 저장하세요.', { exact: true }).waitFor();
        assert.equal(await readAccounts.isDisabled(), true);
        assert.ok(await clientId.isVisible() && await secret.isVisible());
        await clientId.fill('fixture-id');
        await secret.fill('fixture-secret');
        await toss.getByText(/변경한 Client ID·Client Secret을 저장한 뒤/).waitFor();
        assert.equal(await readAccounts.isDisabled(), true);
        await saveCredentials.click();
        await settings.getByText(/‘사용할 계좌’에서 계좌를 확인하세요/).waitFor();
        await readAccounts.click();
        await accountSelect.getByRole('option', { name: /••••1111/ }).waitFor({ state: 'attached' });
        assert.equal(await accountSelect.inputValue(), '');
        await accountSelect.selectOption({ label: '토스증권 · ••••2222' });
        await toss.getByRole('button', { name: '선택한 계좌 저장', exact: true }).click();
        await toss.getByText('••••2222', { exact: true }).waitFor();
        assert.equal(await toss.getByLabel('종목', { exact: true }).count(), 0);
        await readAccounts.click();
        await accountSelect.waitFor();
        await secret.fill('fixture-new-secret');
        assert.equal(await accountSelect.isDisabled(), true);
        await secret.fill('');
        await toss.getByRole('button', { name: '취소', exact: true }).click();
        await secret.fill('fixture-new-secret');
        await saveCredentials.click();
        await settings.getByText(/‘사용할 계좌’에서 계좌를 확인하세요/).waitFor();
        await accountSelect.waitFor({ state: 'detached' });
        await readAccounts.click();
        await accountSelect.getByRole('option', { name: /••••3333/ }).waitFor({ state: 'attached' });
        assert.equal(await accountSelect.getByRole('option', { name: /••••(1111|2222)/ }).count(), 0);
        assert.equal(await accountSelect.inputValue(), '');
        const requests = report.apiRequests.filter(request => request.viewport === viewport.width &&
          ['/api/toss/accounts', '/api/toss/prepare'].includes(request.path));
        assert.deepEqual(requests.map(request => request.path), Array(3).fill('/api/toss/accounts'));
        assert.equal(tossSavedAccount, '2');
        assert.equal(tossCredentialSaves, 2);
        report.tossSettings.push({ viewport: viewport.width, accountReads: 3, accountSaved: tossSavedAccount === '2',
          symbolChecks: 0, staleAccountsCleared: true, credentialSaves: tossCredentialSaves });
        await page.screenshot({ path: resolve(output, `toss-settings-${viewport.width}.png`) });
        assert.equal(await page.getByRole('button', { name: /^화면·레이아웃/ }).count(), 1);
        if (settingsReview) assert.equal(await page.locator('html').getAttribute('data-ui-theme'), theme);
        const telegram = page.locator('#live-telegram-settings');
        await telegram.getByRole('heading', { name: '텔레그램 알림', exact: true }).waitFor();
        await telegram.getByRole('heading', { name: '연결 정보', exact: true }).waitFor();
        await telegram.getByRole('heading', { name: '알림 범위', exact: true }).waitFor();
        await telegram.getByText('실주문 체결 · 주문 대조 문제 · 긴급 정지', { exact: true }).waitFor();
        await telegram.getByText('연결 설정 필요', { exact: true }).waitFor();
        await telegram.getByText('Hub Center에서 관리', { exact: true }).waitFor();
        const check = telegram.getByRole('button', { name: '연결 확인', exact: true });
        assert.equal(telegramChecks, checksBeforeNavigation + 1, 'opening settings loads the connection once');
        telegramState = 'connected';
        await check.click();
        await telegram.getByText('연결 정상', { exact: true }).waitFor();
        await telegram.getByText('알림 꺼짐', { exact: true }).waitFor();
        await telegram.getByText('가상 봇 · 가상 채팅 접근 확인', { exact: true }).waitFor();
        const summary = telegram.getByRole('status').filter({ hasText: '연결 정상' });
        assert.equal(await summary.locator('time').getAttribute('datetime'), '2026-12-02T06:00:00Z');
        const rowHeight = await summary.evaluate(row => row.getBoundingClientRect().height);
        assert.ok(rowHeight <= 50, 'connection status is a compact row');
        assert.equal(telegramChecks, checksBeforeNavigation + 2, 'the first explicit check sends one request');
        telegramState = 'error';
        await check.click();
        await telegram.getByRole('alert').getByText('가상 텔레그램 연결 오류').waitFor();
        assert.equal(telegramChecks, checksBeforeNavigation + 3, 'the failed check sends one request');
        const checksBeforeReconnect = telegramChecks;
        telegramState = 'connected';
        await page.evaluate(() => {
          window.dispatchEvent(new Event('offline'));
          window.dispatchEvent(new Event('online'));
          window.dispatchEvent(new Event('online'));
        });
        await telegram.getByText('연결 정상', { exact: true }).waitFor();
        assert.equal(telegramChecks, checksBeforeReconnect + 1, 'a recovered network performs one status refresh');
        assert.equal(await telegram.locator('input').count(), 0);
        assert.equal(await telegram.getByRole('button').count(), 2, 'this client only checks and expands the shared connection');
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
        const panelOverflow = await telegram.evaluate(panel => panel.scrollWidth - panel.clientWidth);
        assert.ok(panelOverflow <= 1, 'Telegram settings fit the panel width');
        report.telegram.push({ viewport: viewport.width, theme, rowHeight, panelOverflow, readOnlyChecks: telegramChecks,
          hasScope: true, hasConnectionTime: true });
        await page.screenshot({ path: resolve(output, `telegram-settings-${viewport.width}.png`) });
        await telegram.screenshot({ path: resolve(output, `telegram-panel-${viewport.width}.png`) });
      }
      if (settingsReview && label !== '주문 연결 시험') {
        if (label === '실시간 감시') await page.getByRole('tablist', { name: '실시간 감시 종류' }).waitFor();
        const rows = page.locator(':is(.ts-nested-tabs--single-row, .functional-test-route-tabs):visible');
        const count = await rows.count();
        for (let index = 0; index < count; index++) {
          const strip = rows.nth(index);
          const result = await singleRowTabMetrics(strip);
          assert.ok(result.tabs > 0 && result.rowDifference <= 1 && !result.clipped.length && result.nowrap, JSON.stringify(result));
          report.singleRows.push({ viewport: viewport.width, view: label, ...result });
        }
        if (label === '설정·진단') {
          const providerList = page.getByRole('tablist', { name: '실거래 연결 설정' });
          const grid = await providerGridProbe(providerList);
          for (const layout of [grid.normal, grid.narrow]) {
            assert.ok(layout.tabs > 1 && layout.overflow <= 1 && !layout.clipped.length, JSON.stringify(layout));
          }
          assert.equal(grid.narrow.rows, grid.normal.tabs, 'provider labels wrap onto separate rows in a narrow panel');
          const providers = providerList.getByRole('tab', { disabled: false });
          assert.ok(await providers.count() > 1);
          await providers.first().press('End');
          assert.ok(await providers.last().evaluate(tab => document.activeElement === tab));
          await providers.last().press('Home');
          assert.ok(await providers.first().evaluate(tab => document.activeElement === tab));
          const res = await singleRowKeyboardProbe(page.getByRole('tablist', { name: '설정·진단 보기' }));
          assert.ok(res.focused && res.visible && res.scrollLeft > 0 && res.home, JSON.stringify(res));
          report.tabKeyboard.push({ viewport: viewport.width, ...res, providerGrid: grid });
        }
        report.views.push({ viewport: viewport.width, label, overflow });
        continue;
      }
      if(process.env.CARD_ACCENT_REVIEW==='1' && label==='실거래 점검') {
    await page.evaluate(theme=>{document.documentElement.dataset.uiTheme=theme;},theme);
        const checks = page.getByRole('table', { name: '실거래 시작 점검 항목' });
        const choices = checks.getByRole('button');
        assert.ok(await choices.count() >= 2);
        const statuses = await checks.locator('.status-pill').allTextContents();
        for (let index = 0; index < 2; index++) {
          await choices.nth(index).focus();
          await page.keyboard.press('Enter');
          assert.equal(await choices.nth(index).getAttribute('aria-pressed'), 'true');
          assert.equal(await choices.nth(1 - index).getAttribute('aria-pressed'), 'false');
          assert.equal(await page.getByRole('table', { name: '선택한 점검 상세' }).count(), 1);
          assert.deepEqual(await checks.locator('.status-pill').allTextContents(), statuses);
        }
        await page.screenshot({path:resolve(output,`selected-doctor-${theme}-${viewport.width}.png`)});
      }
      if (label === '자동매매') {
        await page.getByRole('table', { name: '내 운용', exact: true }).getByRole('button', { name: originalStrategy.name, exact: true }).click();
        const legacyReview = page.getByRole('button', { name: /^기존 배포 검증 기록/ });
        if (await legacyReview.getAttribute('aria-expanded') !== 'true') await legacyReview.click();
        assert.deepEqual(await page.locator('.live-lifecycle-timeline strong').allTextContents(), ['백테스트', '모의 운용', '실거래 준비', '실거래 운용']);
        assert.equal(await page.locator('.live-lifecycle-timeline article.current strong').textContent(), '백테스트');
        const cards = page.locator('.live-strategy-summary-grid');
        assert.equal(await cards.getByText('저장본 검증 단계', { exact: true }).count(), 1);
        assert.equal(await cards.getByText('백테스트 완료', { exact: true }).count(), 1);
        assert.equal(await cards.getByText('배포 운용 상태', { exact: true }).count(), 1);
        assert.equal(await cards.getByText('제한 실거래 대기', { exact: true }).count(), 1);
        assert.equal(await page.getByRole('button', { name: '기존 배포 실전 운용 승인', exact: true }).count(), 0);
        await page.screenshot({ path: resolve(output, `strategy-${viewport.width}.png`) });
        if(sealedPreparation) {
          await page.getByText('모의거래 검증 근거 확인',{exact:true}).click();
          await page.getByRole('button',{name:'준비 자료 새로고침',exact:true}).click();
          const choices=page.getByLabel('준비할 원본');await choices.locator('option').nth(20).waitFor({state:'attached'});
          const values=await choices.locator('option').evaluateAll(nodes=>nodes.map(n=>n.value).filter(Boolean));
          assert.equal(values.length,20);assert.equal(new Set(values).size,20);
          for(const value of values){await choices.selectOption(value);await page.getByRole('button',{name:'원본 확인 · 계좌 조회 없음',exact:true}).click();
            await page.getByText('Paper 승인 Source · 실제 Paper 승급 근거 대기',{exact:true}).waitFor();
            assert.equal(await page.getByRole('button',{name:'검토 대기 후보 등록',exact:true}).count(),0);
            assert.equal(await page.getByText(/역사 승인 기록에 Source hash 결합이 기록되지 않았습니다/).count(),1);
          }
          await page.screenshot({path:resolve(output,`sealed-preparation-${viewport.width}.png`),fullPage:true});
          report.views.push({viewport:viewport.width,label:'12 실행단위·8 Portfolio Source 준비',exactSourcePreviewCount:20,liveEvidencePending:true,authorityGranted:false});
          await page.keyboard.press('Escape');
        }
        if(candidateReview){
          await page.getByText('모의거래 검증 근거 확인',{exact:true}).click();
          await page.getByRole('button',{name:'Paper 검증 근거 새로고침',exact:true}).click();
          await page.getByRole('button',{name:'검토 대기 후보 등록',exact:true}).waitFor();
          const beforeSelection=await page.evaluate(()=>localStorage.getItem('live_trader.deploymentContext.v1'));
          await page.getByLabel('시험용 구성 선택').selectOption(`${candidateReview.trialRequest.rootKey}:${candidateReview.trialRequest.portfolioId}`);
          await page.getByRole('button',{name:'주문 없이 연결 시험',exact:true}).click();
          await page.getByText('입력 근거와 한계 보기',{exact:true}).waitFor();
          assert.equal(await page.evaluate(()=>localStorage.getItem('live_trader.deploymentContext.v1')),beforeSelection);
          await page.evaluate(()=>{document.documentElement.dataset.uiTheme='light';});
          await page.screenshot({path:resolve(output,`candidate-trial-full-app-${viewport.width}.png`),fullPage:true});
          report.views.push({viewport:viewport.width,label:'후보 및 연결 시험 실제 앱',currentSelectionPreserved:true});
          await page.keyboard.press('Escape');
        }

      }
      if (label === '자동매매') {
        assert.equal(report.apiRequests.filter(({ path, viewport: width }) => path.includes('validation-small-live') && width === viewport.width).length, 0, 'advanced diagnostics must not load passively');
        const before = report.apiRequests.length;
        await page.getByRole('button', { name: '제한 실거래', exact: true }).click();
        assert.equal(await page.getByRole('button', { name: '제한 실거래 시작', exact: true }).isDisabled(), true);
        assert.equal(await page.getByRole('button', { name: '1회 진단', exact: true }).count(), 0);
        assert.equal(await page.getByText('API 요청 미리보기', { exact: true }).count(), 0);
        assert.ok(report.apiRequests.slice(before).every(({ method }) => method === 'GET'), 'mode selection alone must not mutate runtime');
        const safety = page.getByRole('button', { name: '한도·안전장치', exact: true });
        await safety.click();
        await page.getByRole('heading', { name: '현재 리스크 사용량', exact: true }).waitFor();
        const checklist = page.getByRole('region', { name: '운영 체크리스트', exact: true });
        assert.equal(await checklist.getByRole('checkbox').count(), 3);
        const automatic = checklist.getByRole('region', { name: '자동 검사', exact: true });
        assert.equal(await automatic.getByRole('checkbox').count(), 0);
        await automatic.getByText(/API·계좌 자동 확인/).waitFor();
        const manualCheck = checklist.getByRole('checkbox', { name: '위험 한도 검토', exact: true });
        const originalCheck = await manualCheck.isChecked();
        // This controlled checkbox changes only after the API acknowledges it.
        await manualCheck.click();
        await page.getByText(/위험 한도 검토 .*저장했습니다/).waitFor();
        assert.equal(await manualCheck.isChecked(), !originalCheck);
        assert.equal(await safety.isDisabled(), true);
        report.views.push({ viewport: viewport.width, label: '한도·안전장치', currentTool: await safety.isDisabled() });
        assert.equal(await page.locator('.nav-list [aria-current="page"]').textContent().then((value) => value.trim()), '자동매매');
        await page.screenshot({ path: resolve(output, `safety-${viewport.width}.png`) });
        await page.getByRole('button', { name: '내 운용', exact: true }).click();
        assert.equal(await page.getByRole('table', { name: '내 운용', exact: true })
          .getByRole('button', { name: originalStrategy.name, exact: true }).getAttribute('aria-pressed'), 'true');
      }
      if (label === '계좌·잔고') {
        const allocation = page.getByRole('region', { name: /^내 실계좌 구성(?: · 이전 관측값)?$/ });
        await allocation.getByLabel('계좌 범위', { exact: true }).selectOption('kis');
        assert.equal(await allocation.locator('tbody tr').count(), 2);
        assert.equal(await allocation.locator('.ts-allocation-center-value').textContent(), '400,000원');
        assert.match(await allocation.locator('tbody tr').first().innerText(), /50.00%/);
        await allocation.getByLabel('정렬', { exact: true }).selectOption('value-asc');
        assert.match(await allocation.locator('tbody tr').first().innerText(), /035420/);
        await page.screenshot({ path: resolve(output, `allocation-${viewport.width}.png`) });
        await page.evaluate(() => { document.documentElement.dataset.uiTheme = 'light'; });
        assert.equal(await allocation.evaluate(element => getComputedStyle(element).backgroundImage), 'none');
        await page.screenshot({ path: resolve(output, `allocation-light-${viewport.width}.png`) });
        await page.evaluate(() => { document.documentElement.dataset.uiTheme = 'dark'; });

        const originalAccounts = snapshot.accounts;
        const originalPositions = snapshot.positions;
        snapshot.accounts = snapshot.accounts.map(account => account.broker_id === 'kis' ? { ...account, broker_cash_value: 0, broker_equity_value: 0 } : account);
        snapshot.positions = snapshot.positions.map(position => position.broker_id === 'kis' ? { ...position, current_price: 0, broker_value: 0 } : position);
        await allocation.getByRole('button', { name: '계좌 새로고침', exact: true }).click();
        await allocation.getByText(/평가 정보가 부족해|조회가 완전하지|부분 조회/).first().waitFor();
        assert.equal(await allocation.getByText('보유 자산이 없습니다.', { exact: true }).count(), 0);
        assert.equal(await allocation.locator('tbody tr').count(), 2);
        assert.match(await allocation.locator('tbody tr').first().innerText(), /평가 미확인/);
        await page.screenshot({ path: resolve(output, `allocation-missing-price-${viewport.width}.png`) });
        snapshot.accounts = originalAccounts;
        snapshot.positions = originalPositions;
        await allocation.getByRole('button', { name: '계좌 새로고침', exact: true }).click();
        await allocation.locator('.ts-allocation-center-value').filter({ hasText: '400,000원' }).waitFor();
        report.views.push({ viewport: viewport.width, label: '시세·총액 누락 계좌', missingValueHidden: true });
        await page.getByRole('button', { name: /^계좌 조회·대조 상세/ }).click();
        const reconciliation = page.locator('.three-way-reconciliation-panel');
        assert.equal(await reconciliation.getByText('조회됨', { exact: true }).count(), 0);
        await reconciliation.getByText(/대조 미확인/).first().waitFor();
      }
      if (label === '주문 연결 시험') {
        await page.getByRole('button', {name:'기존 개별 연결 시험 열기',exact:true}).click();
        const boundary = page.locator('.functional-test-safety-strip');
        await boundary.getByText('실계좌', { exact: true }).waitFor();
        await boundary.getByText('승급 대상 아님', { exact: true }).waitFor();
        assert.doesNotMatch(await boundary.innerText(), /LIVE · 실계좌|promotionEligible=false/);
        if (settingsReview) report.koreanLabels.push({ viewport: viewport.width, logDisplay: true, csvCodes: true, safetyStrip: true });
        await page.locator('.functional-test-safety-strip').waitFor();
        if (settingsReview) {
          const result = await singleRowTabMetrics(page.getByRole('tablist', { name: '기능시험 경로' }));
          assert.ok(result.tabs === 2 && result.rowDifference <= 1 && !result.clipped.length && result.nowrap, JSON.stringify(result));
          report.singleRows.push({ viewport: viewport.width, view: label, ...result });
        }
        await page.screenshot({ path: resolve(output, `broker-test-${viewport.width}.png`) });
      }
      if(fontReview){
        await page.evaluate(theme=>{document.documentElement.dataset.uiTheme=theme;},theme);
        report.styles.push(await probeRestoredUi(page,label));
        if(label==='작업 기록') {
          assert.ok(new Set(report.styles.at(-1).logs.map(log=>log.background)).size>=3,'info/warning/error retain distinct semantic colors');
          await page.screenshot({path:resolve(output,`restored-logs-${theme}-${viewport.width}.png`)});
        }
        if(label==='설정·진단') {
          await page.getByRole('tab', { name: '연결·설정' }).click();
          await page.getByRole('button',{name:/^화면·레이아웃/}).click();
          report.styles.push(await probeRestoredUi(page,`${label} / 화면 설정`));
          await page.screenshot({path:resolve(output,`restored-settings-${theme}-${viewport.width}.png`)});
          if(process.env.SURFACE_POLISH_REVIEW==='1'){
            const openPanel=async()=>{await page.locator('.nav-list').getByRole('button',{name:'설정·진단',exact:true}).click();await page.getByRole('tab',{name:'연결·설정',exact:true}).click();if(!await page.locator('.ts-appearance-settings').count())await page.getByRole('button',{name:/^화면·레이아웃/}).click();};
            report.appearance??=[];report.appearance.push(...await verifyAppearancePolish(page,'Live 화면 테마',theme,openPanel));
            await page.screenshot({path:resolve(output,`polished-settings-${theme}-${viewport.width}.png`)});
          }
        }
        await inspectRestoredTabs(page,label,report.styles,theme);
      }
      report.views.push({ viewport: viewport.width, label, overflow });
    }
    if (settingsReview && process.env.CARD_ACCENT_ONLY !== '1') {
      const fromRequest = report.apiRequests.length;
      await page.locator('.nav-list').getByRole('button', { name: '자동매매', exact: true }).click();
      const execution = page.getByRole('group', { name: '공유 현금 재조정 주문·정산' });
      await execution.getByText('주문·체결 대조 필요', { exact: true }).waitFor();
      await execution.getByRole('button', { name: '계좌·주문 대조 보기', exact: true }).click();
      await page.getByRole('heading', { name: '계좌·포지션 3자 대조', exact: true }).waitFor();
      assert.ok(report.apiRequests.slice(fromRequest).every(({ method }) => method === 'GET'));
      report.views.push({ viewport: viewport.width, label: '공유 현금 주문·체결 대조', writes: 0 });
    }
    assert.deepEqual(errors, [], 'no runtime errors');
    await context.close();
  }
  const tossCalls = report.apiRequests.filter(({ path }) => path.startsWith('/api/toss/') && !path.startsWith('/api/toss/operation/') );
  if (tossAllocationReview || brokerReadinessReview) {
    assert.deepEqual(tossCalls, [], 'account composition consumes the observed snapshot without broker commands');
  } else if (!diagnosticsOnly && !orderLayoutReview && !savedSearchReview && !operationWorkspaceReview && process.env.CARD_ACCENT_ONLY !== '1') {
    assert.equal(tossCalls.length, configurations.length * 3);
    assert.ok(tossCalls.every(({ method, path }) => method === 'POST' && ['/api/toss/accounts', '/api/toss/prepare'].includes(path)));
  }
  assert.deepEqual(report.externalRequests, [], 'all requests stay in the fixture origin');
  assert.deepEqual(report.styles.flatMap(s=>s.fontFailures),[]);
  report.ok = true;
} finally {
  await browser.close();
  await new Promise((done) => server.close(done));
  const fileName = operationWorkspaceReview ? 'operation-workspace-report.json' : tossAllocationReview ? 'toss-allocation-report.json' : savedSearchReview ? 'saved-search-report.json' : orderLayoutReview ? 'order-layout-report.json' : process.env.CARD_ACCENT_ONLY === '1' ? 'selected-card-report.json' : 'report.json';
  const reportName = brokerReadinessReview ? 'broker-readiness-report.json'
    : orderDiagnosticsReview ? 'order-diagnostics-report.json' : fileName;
  await writeFile(resolve(output, reportName), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
}
