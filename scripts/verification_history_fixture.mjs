import assert from 'node:assert/strict';
import { resolve } from 'node:path';

// Offline checkpoints. A sale has its own evidence; it is not linked to the earlier buy.
const metric = (status, label, detail) => ({ status, label, detail });
const purchase = {
  seq: 100, order_ref: 'b265a28c49f0', reference: 'O0002', source: 'automatic',
  created_at: '2026-12-14T04:55:32Z', ordered_at: '2026-12-14T04:52:43Z', side: 'buy', kind: 'ordinary',
  acceptance: metric('verified', '접수 확인', '주문과 연결된 증권사 접수 또는 후속 처리 기록이 있습니다.'),
  fill: metric('verified', '체결 확인', '원장과 증권사의 최종 체결 내역이 일치합니다.'),
  balance: metric('attention', '잔고 대조', '체결 후 현금과 원장이 일치합니다. 이 주문의 개별 입출금 반영은 미확인입니다.'),
  fee: metric('verified', '일치', '기록된 실제 수수료와 같은 통화의 예상액이 일치합니다.'),
  sale: metric('unknown', '연결 미확인', '이 주문과 특정 매도 주문의 연결 근거가 없습니다. 매도 이력을 별도로 확인하세요.'),
  settlement: metric('unknown', '정산 미확인', '체결·잔고 대조와 별도로 이 주문에 연결된 최종 정산 증빙이 필요합니다.'),
};
const earlier = {
  ...purchase, seq: 99, created_at: '2026-12-14T04:53:28Z',
  fill: metric('attention', '부분 체결', '부분 체결 기록이 있습니다. 남은 수량과 취소 결과를 별도로 확인하세요.'),
  balance: metric('unknown', '잔고 미확인', '체결 이후 같은 계좌·통화의 별도 잔고 조회와 원장 대조가 필요합니다.'),
  fee: metric('attention', '대조 필요', '최종 체결과 같은 통화의 예상 수수료가 필요합니다.'),
};
const sale = {
  ...purchase, seq: 101, order_ref: '2479fa691850', reference: 'O0001', side: 'sell', source: 'manual',
  created_at: '2026-12-14T05:00:35Z', ordered_at: '2026-12-14T04:59:32Z',
  balance: metric('attention', '잔고 차이', '체결 후 조회한 현금과 원장이 다릅니다. 다른 거래의 영향도 확인하세요.'),
  sale: metric('verified', '매도 체결', '이 매도 주문의 체결만 확인했습니다. 특정 매수분의 청산 여부는 미확인입니다.'),
};
const fullPage = Array.from({ length: 20 }, (_, i) => ({
  ...purchase, seq: 119 - i, kind: 'unclassified', side: 'unknown', ordered_at: null,
  order_ref: (0x100 + i).toString(16).padStart(12, '0'), reference: 'O' + String(i + 1).padStart(4, '0'),
  acceptance: metric('blocked', '거절 기록', '거절 기록이 있습니다. 주문·체결에서 최종 상태를 대조하세요.'),
  fill: metric('unknown', '체결 미확인', '실거래 구분과 주문·체결 식별 정보, 조회 범위 또는 시각을 확인하세요.'),
  balance: earlier.balance, fee: metric('unknown', '비용 미확인', '실제 수수료와 통화를 확인할 수 없습니다.'),
}));

export async function checkVerificationHistory({ page, panel, output, viewport, origin, apiRequests, accountRevision }) {
  const region = panel.getByRole('region', { name: '실거래 검증 이력', exact: true });
  const table = region.getByRole('table');
  const button = name => panel.getByRole('button', { name, exact: true });
  const row = seq => button('기록 ' + seq + ' 상세 보기');
  const refresh = button('이력 새로고침');
  const reads = [];
  let scenario = 'ok';
  assert.equal(apiRequests.filter(r => r.viewport === viewport.width && r.path === '/api/verification-history').length, 0);
  await page.route(origin + '/api/verification-history*', async route => {
    const request = route.request();
    const url = new URL(request.url());
    const broker = url.searchParams.get('broker_id');
    const before = url.searchParams.get('before');
    assert.equal(request.method(), 'GET');
    const ref = url.searchParams.get('order_ref');
    assert.ok(['?broker_id=upbit', '?broker_id=upbit&before=100', '?broker_id=toss',
      '?broker_id=upbit&order_ref=' + purchase.order_ref].includes(url.search));
    apiRequests.push({ path: url.pathname, method: request.method(), viewport: viewport.width });
    reads.push({ broker, before, ref, scenario });
    if (scenario === 'unavailable') return route.fulfill({ status: 503, json: { ok: false, reason: 'PRIVATE_ERROR' } });
    return route.fulfill({ json: {
      ok: true, version: 1, observation_only: true, authority_granted: false,
      account_revision: scenario === 'obsolete' ? accountRevision - 1 : accountRevision,
      broker_id: scenario === 'wrong-broker' ? 'kis' : broker,
      next_before: broker === 'upbit' && !before && !ref ? 100 : null,
      entries: scenario === 'full' ? fullPage : broker === 'toss' ? [] : before ? [earlier]
        : ref && scenario !== 'wrong-order' ? [purchase, earlier] : [sale, purchase],
    } });
  });

  await button('검증 이력 열기').click();
  await row(101).waitFor();
  assert.equal(reads.length, 1);
  const headers = (await table.getByRole('columnheader').allTextContents()).map(s => s.trim());
  assert.deepEqual(headers.slice(-6), ['주문 접수', '체결', '잔고 반영', '수수료', '매도', '최종 정산']);
  const keys = ['acceptance', 'fill', 'balance', 'fee', 'sale', 'settlement'];
  assert.equal(await table.locator('tbody tr').count(), 2);
  for (const [i, record] of [sale, purchase].entries()) {
    const values = await table.locator('tbody tr').nth(i).getByRole('cell').allTextContents();
    assert.deepEqual(values.slice(-6).map(v => v.trim()), keys.map(k => record[k].label));
    await row(record.seq).press('Enter');
    for (const key of keys) await region.getByText(record[key].detail, { exact: true }).waitFor();
  }
  assert.equal(reads.length, 1, 'selecting a checkpoint is local');
  await region.getByRole('heading', { name: '업비트 실거래 검증 이력', exact: true }).hover();
  const layout = await region.evaluate(el => ({
    pageOverflow: document.documentElement.scrollWidth - innerWidth,
    panelOverflow: el.scrollWidth - el.clientWidth,
    clipped: [...el.querySelectorAll('th, td, dd, button')].filter(cell => cell.scrollWidth > cell.clientWidth + 1)
      .map(cell => cell.textContent.trim()),
  }));
  assert.ok(layout.pageOverflow <= 1 && layout.panelOverflow <= 1);
  assert.deepEqual(layout.clipped, []);
  const name = 'verification-history-' + viewport.width;
  const screenshot = suffix => region.screenshot({ path: resolve(output, name + suffix + '.png'), animations: 'disabled' });
  await screenshot('');
  await button('이 주문만 보기').click();
  await row(99).waitFor();
  assert.equal(reads.at(-1).ref, purchase.order_ref);
  assert.equal(await row(101).count(), 0);
  await row(99).click();
  await region.getByText(earlier.fill.detail, { exact: true }).waitFor();
  if (viewport.width === 1600) await screenshot('-single');
  scenario = 'wrong-order';
  await refresh.click();
  await region.getByRole('alert').waitFor();
  assert.equal(await table.count(), 0);
  scenario = 'ok';
  await button('전체 주문 보기').click();
  await row(101).waitFor();

  await button('이전 기록').click();
  await row(99).waitFor();
  assert.equal(reads.at(-1).before, '100');
  assert.equal(await row(100).count(), 0);
  await region.getByText(earlier.fill.detail, { exact: true }).waitFor();
  if (viewport.width === 1600) await screenshot('-earlier');
  await button('최신 기록').click();
  await row(101).waitFor();
  assert.equal(reads.at(-1).before, null);
  scenario = 'full';
  await refresh.click();
  await row(119).waitFor();
  assert.equal(await table.locator('tbody tr').count(), 20);
  await row(100).click();
  await region.getByText('주문 시각 미확인', { exact: true }).waitFor();
  const scrolled = await table.evaluate(el => {
    const box = el.parentElement.getBoundingClientRect();
    const header = el.querySelector('thead th').getBoundingClientRect();
    const last = el.querySelector('tbody tr:last-child button').getBoundingClientRect();
    return {
      headerVisible: header.top >= box.top - 1 && header.bottom <= box.bottom + 1,
      lastVisible: last.top >= header.bottom - 1 && last.bottom <= box.bottom + 1,
      clipped: [...el.querySelectorAll('td, th, button')].some(cell => cell.scrollWidth > cell.clientWidth + 1),
    };
  });
  assert.deepEqual(scrolled, { headerVisible: true, lastVisible: true, clipped: false });
  for (const failure of ['wrong-broker', 'obsolete', 'unavailable']) {
    scenario = failure;
    await refresh.click();
    await region.getByRole('alert').waitFor();
    assert.equal(reads.at(-1).scenario, failure);
    assert.equal(await row(101).count(), 0);
    assert.doesNotMatch(await region.innerText(), /PRIVATE_ERROR|매도 체결|잔고 대조/);
    if (viewport.width === 1600 && failure === 'unavailable') await screenshot('-error');
    scenario = 'ok';
    await refresh.click();
    await row(101).waitFor();
    assert.equal(await region.getByRole('alert').count(), 0);
  }

  await button('토스증권 상세 보기').click();
  await region.getByRole('heading', { name: '토스증권 실거래 검증 이력', exact: true }).waitFor();
  await region.getByText(/저장된 .*없습니다/).waitFor();
  assert.equal(reads.at(-1).broker, 'toss');
  assert.equal(await row(101).count(), 0);
  if (viewport.width === 1600) await screenshot('-empty');
  await button('업비트 상세 보기').click();
  await row(101).waitFor();
  assert.equal(reads.at(-1).broker, 'upbit');
  await button('검증 이력 닫기').click();
  await region.waitFor({ state: 'hidden' });
  return { layout, reads, scrolled };
}
