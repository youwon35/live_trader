import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { checkVerificationHistory } from './verification_history_fixture.mjs';

const pendingDetail = '체결 상태를 확인할 주문 2건이 남아 있습니다. 주문·체결에서 접수와 취소 결과를 대조하세요.';

export function brokerReadinessSample(accountRevision) {
  const observed_at = new Date(Date.now() - 2000).toISOString();
  const metric = (status, label, detail) => ({ status, label, detail });
  const verified = (label, detail) => ({ ...metric('verified', label, detail), observed_at });
  const connected = {
    api: verified('응답 확인', '최근 60초 내 인증된 계좌 조회 응답이 있습니다.'),
    balance: verified('조회 성공', '최근 잔고 조회에 성공했습니다.'),
  };
  const noHistory = {
    unresolved: metric('unknown', '기록 없음', '대조할 프로그램 주문이 없습니다.'),
    fills: metric('unknown', '체결 미확인', '저장된 주문과 연결된 체결을 확인할 수 없습니다.'),
    fees: metric('unknown', '자료 없음', '실제 수수료 미확인은 0원을 뜻하지 않습니다.'),
  };
  const setup = metric('blocked', '설정 필요', '인증 설정 또는 주문 전송 기능이 준비되지 않았습니다.');
  const individual = metric('attention', '주문별 확인', '종목·계좌별 권한, 미체결 내역과 위험 한도는 주문마다 별도로 검사합니다.');
  const history = {
    unresolved: metric('verified', '원장 미결 0건', '프로그램 원장에 미해결 주문이 없습니다.'),
    fills: verified('기록 3건', '저장된 체결이 연결된 주문이 3건 있습니다.'),
    fees: verified('대조 3건', '동일 통화의 예상 수수료와 실제 수수료가 일치합니다.'),
  };
  return {
    ok: true, version: 1, as_of: new Date().toISOString(), account_revision: accountRevision,
    observation_only: true, authority_granted: false,
    brokers: [
      { broker_id: 'kis', ...connected, orders: setup, ...history },
      { broker_id: 'toss', ...connected, orders: metric('attention', '조회 필요', '최근 계좌 응답과 잔고 확인이 필요합니다.'), ...noHistory,
        balance: metric('attention', '일부 조회', '일부 통화의 잔고를 확인할 수 없습니다.') },
      { broker_id: 'upbit', ...connected, ...history,
        orders: metric('attention', '대조 필요', '미해결 주문을 먼저 확인하세요.'),
        unresolved: metric('attention', '미해결 2건', pendingDetail),
        fees: { ...metric('attention', '차이 1건', '예상 수수료와 실제 수수료가 다른 주문이 1건 있습니다.'), observed_at } },
      { broker_id: 'binance', ...connected, orders: individual, ...noHistory },
      { broker_id: 'binance-futures', ...noHistory,
        api: metric('unknown', '미확인', '인증된 조회 기록이 없습니다.'),
        balance: metric('unknown', '미확인', '확인할 잔고 기록이 없습니다.'),
        orders: setup },
    ],
  };
}

// Run with simplified_flow_fixture.mjs --broker-readiness. The fixture serves a local static bundle only.
export async function checkBrokerReadiness({ page, origin, output, viewport, deviceScaleFactor, theme, apiRequests, accountRevision }) {
  const startup = page.getByRole('region', { name: '시작 점검', exact: true });
  await startup.getByText(/점검 종료 · 4\/4 처리 · 정상 4개/).waitFor();
  const start = apiRequests.length;
  let scenario = 'ok';
  const reads = [];
  const started = [];
  await page.route(origin + '/api/broker-readiness*', async route => {
    const request = route.request();
    assert.equal(request.method(), 'GET');
    assert.equal(request.url(), origin + '/api/broker-readiness');
    apiRequests.push({ path: '/api/broker-readiness', method: request.method(), viewport: viewport.width });
    reads.push(scenario);
    started.push(Date.now());
    if (scenario === 'unavailable') return route.fulfill({ status: 503, json: { ok: false, reason: 'PRIVATE_ERROR' } });
    const revision = scenario === 'obsolete' ? accountRevision - 1 : accountRevision;
    const result = brokerReadinessSample(revision);
    if (scenario === 'periodic') {
      const fees = result.brokers.find(item => item.broker_id === 'upbit').fees;
      fees.label = '차이 2건';
      fees.detail = '예상 수수료와 실제 수수료가 다른 주문이 2건 있습니다.';
    }
    return route.fulfill({ json: result });
  });

  const overview = page.locator('.nav-list').getByRole('button', { name: '실거래 점검', exact: true });
  const panel = page.getByRole('region', { name: '증권사별 실거래 준비 상태', exact: true });
  const table = panel.getByRole('table');
  const button = name => panel.getByRole('button', { name, exact: true });
  const upbit = button('업비트 상세 보기');
  const refresh = button('진단 갱신');
  const alert = panel.getByRole('alert');
  await overview.click();
  await table.getByText('미해결 2건', { exact: true }).waitFor();
  await page.evaluate(value => { document.documentElement.dataset.uiTheme = value; }, theme);
  const headers = await table.getByRole('columnheader').allTextContents();
  assert.deepEqual(headers.map(text => text.trim()).slice(-6), ['API 연결', '잔고 조회', '신규 주문', '미해결 주문', '체결 확인', '수수료']);
  const brokers = ['한국투자증권', '토스증권', '업비트', '바이낸스 현물', '바이낸스 선물'];
  assert.deepEqual(await table.getByRole('rowheader').allTextContents(), brokers);
  const metrics = ['api', 'balance', 'orders', 'unresolved', 'fills', 'fees'];
  const expected = brokerReadinessSample(accountRevision).brokers.flatMap(row => metrics.map(key => row[key].label));
  assert.deepEqual(await table.getByRole('cell').allTextContents(), expected);
  assert.equal(await button('한국투자증권 상세 보기').getAttribute('aria-pressed'), 'true');
  for (const broker of brokers.slice(1)) {
    await button(broker + ' 상세 보기').click();
    await panel.getByRole('heading', { name: broker + ' 상세', exact: true }).waitFor();
    assert.equal(await table.getByRole('button', { pressed: true }).count(), 1);
    assert.equal(await panel.locator('dd').count(), 6);
  }
  await upbit.press('Enter');
  await panel.getByText(pendingDetail, { exact: true }).waitFor();
  assert.equal(await upbit.getAttribute('aria-pressed'), 'true');
  assert.deepEqual(reads, ['ok'], 'changing the selected broker must not trigger new reads');
  await table.getByText('미해결 2건', { exact: true }).click();
  await panel.locator('h2').hover();
  const layout = await panel.evaluate(node => ({
    pageOverflow: document.documentElement.scrollWidth - innerWidth,
    panelOverflow: node.scrollWidth - node.clientWidth,
    statusColors: [...new Set([...node.querySelectorAll('.br-state')].map(el => getComputedStyle(el).color))],
    clipped: [...node.querySelectorAll('th, td, button')].filter(cell => cell.scrollWidth > cell.clientWidth + 1)
      .map(cell => cell.textContent.trim()),
  }));
  assert.ok(layout.pageOverflow <= 1 && layout.panelOverflow <= 1);
  assert.deepEqual(layout.clipped, []);
  assert.equal(layout.statusColors.length, 4, 'each diagnostic status has a distinct color');
  const name = 'broker-readiness-' + viewport.width;
  await panel.screenshot({ path: resolve(output, name + '.png'), animations: 'disabled' });
  if (deviceScaleFactor === 1) await page.screenshot({ path: resolve(output, name + '-overview.png') });

  if (deviceScaleFactor === 1) {
    scenario = 'periodic';
    await table.getByText('차이 2건', { exact: true }).waitFor({ timeout: 28000 });
    assert.deepEqual(reads, ['ok', 'periodic']);
    assert.ok(started[1] - started[0] >= 19000, 'background polling should wait for the scheduled interval');
  }

  for (const failure of ['unavailable', 'obsolete']) {
    scenario = failure;
    await refresh.click();
    await alert.waitFor();
    assert.equal(reads.at(-1), failure);
    assert.equal(await table.count(), 0);
    assert.doesNotMatch(await panel.innerText(), /PRIVATE_ERROR|응답 확인|조회 성공|미해결 2건|기록 3건/);
    if (deviceScaleFactor === 1) await panel.screenshot({ path: resolve(output, name + '-' + failure + '.png') });
    scenario = 'ok';
    await refresh.click();
    await alert.waitFor({ state: 'hidden' });
    await table.getByText('미해결 2건', { exact: true }).waitFor();
  }

  const history = await checkVerificationHistory({ page, panel, output, viewport, origin, apiRequests, accountRevision });
  for (const destination of ['계좌·잔고', '주문·체결']) {
    if (destination === '주문·체결') await overview.click();
    await upbit.click();
    await panel.getByText(pendingDetail, { exact: true }).waitFor();
    await button(destination + ' 열기').click();
    await page.getByRole('heading', { name: destination, exact: true }).waitFor();
    assert.equal((await page.locator('.nav-list [aria-current="page"]').innerText()).trim(), destination);
    await panel.waitFor({ state: 'hidden' });
  }
  const allowed = ['/api/broker-readiness', '/api/verification-history', '/api/snapshot', '/api/operator-review'];
  assert.deepEqual(apiRequests.slice(start).filter(item => item.method !== 'GET' || !allowed.includes(item.path)), [],
    'the dashboard may read local diagnostics and status only');
  const intervalMs = reads[1] === 'periodic' ? started[1] - started[0] : null;
  return { viewport: viewport.width, deviceScaleFactor, theme, reads, intervalMs, layout, history, destinations: ['계좌·잔고', '주문·체결'] };
}
