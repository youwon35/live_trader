import assert from "node:assert/strict";
import { resolve } from "node:path";

const latest = "a".repeat(32);
const old = "b".repeat(32);
const made = "c".repeat(32);
const empty = { ok: true, report_id: null, history: [], report: null };

export function fixture(id = latest) {
  const history = [
    ...(id === made ? [{ report_id: made, source: "manual", status: "review", created_at: "2026-12-15T01:23:45.112233+00:00" }] : []),
    { report_id: latest, source: "automatic", status: "review", created_at: "2026-12-15T01:20:01+00:00" },
    { report_id: old, source: "manual", status: "mismatch", created_at: "2026-12-14T01:20:01+00:00" },
  ];
  const { source, status, created_at } = history.find(item => item.report_id === id);
  return {
    ok: true, history, report_id: id,
    report: {
      version: 1, broker_id: "kis", created_at, status, source,
      fee_percent: id === made ? "0.1" : null, account: "SECRET_ACCOUNT",
      warnings: ["저장된 기록만 비교했습니다. 증권사 전체 주문·체결이나 누락 여부를 확정할 수 없습니다."],
      order_rows: [{
        reference: "O0001", order_id: "SECRET_ORDER", side: "BUY", status, currency: "KRW",
        local_state: "partially_filled", broker_state: "cancel_pending", cancel_status: "pending",
        requested_quantity: "3", filled_quantity: "2", remaining_quantity: "1",
        requested_amount: "15000", filled_amount: "9999.99", expected_fee: id === made ? "9.99999" : null,
        actual_fee: "10", fee_basis: id === made ? "input" : null, expected_fee_currency: "KRW", fee_currency: "KRW",
        issues: ["취소 접수 후 최종 취소가 확인되지 않았습니다."],
      }],
      balance_rows: [
        { reference: "B001", kind: "cash", position_side: null, status: "match", currency: "KRW", broker_value: "0", program_value: "0", delta: "0", issue: null },
        { reference: "B002", kind: "position", status: "review", currency: "KRW", position_side: "LONG", broker_value: "2", program_value: null, delta: null, issue: "보유 수량을 확인하세요." },
      ],
      restart: { status, count: 1, issue: id === old ? "이전 실행과 현금이 다릅니다." : "재시작 전 자료가 없습니다." },
    },
  };
}

// Invoked by simplified_flow_fixture.mjs --order-diagnostics, with a synthetic page and local-only routing.
export async function checkOrderDiagnostics({ page, output, viewport }) {
  const writes = [];
  const reads = [];
  let completeOld;
  let startedOld;
  const slowPending = new Promise(done => { startedOld = done; });
  const slow = new Promise(done => { completeOld = done; });
  await page.route("**/api/order-diagnostics*", async route => {
    const req = route.request();
    const params = new URL(req.url()).searchParams;
    if (req.method() === "POST") {
      writes.push(req.postDataJSON());
      return route.fulfill({ json: writes.length === 1 ? fixture(made) : { ok: false, reason: "SECRET_ERROR" } });
    }
    reads.push(params.toString());
    const provider = params.get("broker_id");
    if (provider === "toss") {
      startedOld();
      await slow;
    }
    return route.fulfill({ json: provider === "kis" ? fixture(params.get("report_id") || latest) : empty });
  });
  const button = name => page.getByRole("button", { name, exact: true });
  await page.getByRole("button", { name: /주문 대조 보고서/ }).click();
  const panel = page.getByRole("region", { name: "주문 대조 보고서" });
  const brokers = panel.getByRole("combobox", { name: "증권사·거래소" });
  const history = panel.getByRole("combobox", { name: /저장 기록/ });
  await panel.getByText("취소 대조 대기", { exact: true }).waitFor();
  assert.deepEqual(reads, ["broker_id=kis"]);
  assert.equal(await brokers.locator("option").count(), 5);
  await history.selectOption(old);
  await panel.getByText("이전 실행과 현금이 다릅니다.").waitFor();
  assert.equal(reads[1], "broker_id=kis&report_id=" + old);
  await brokers.selectOption("toss");
  await slowPending;
  await brokers.selectOption("upbit");
  await panel.getByText("저장된 보고서가 없습니다.").waitFor();
  const delayed = page.waitForResponse(response => response.url().endsWith("broker_id=toss"));
  completeOld();
  await delayed;
  await page.waitForTimeout(60);
  assert.equal(await brokers.inputValue(), "upbit");
  assert.equal(await button("비식별 JSON 내보내기").count(), 0);
  assert.deepEqual(writes, []);
  await brokers.selectOption("kis");
  await panel.getByText("취소 대조 대기", { exact: true }).waitFor();
  const percent = panel.getByRole("textbox", { name: /비교용 수수료율/ });
  const create = button("새로 대조하고 저장");
  await percent.fill("0.123456789");
  assert.equal(await create.isDisabled(), true);
  await percent.fill("0.1");
  await create.click();
  await panel.getByText("새 보고서를 저장했습니다.").waitFor();
  assert.equal(await history.inputValue(), made);
  assert.ok((await panel.innerText()).includes("9.99999 KRW"));
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
  await panel.screenshot({ path: resolve(output, "report-" + viewport.width + ".png") });
  const save = button("비식별 JSON 내보내기");
  await page.evaluate(() => { window.showSaveFilePicker = undefined; });
  await save.click();
  const copy = panel.getByRole("textbox", { name: "복사용 JSON" });
  const content = await copy.inputValue();
  await copy.scrollIntoViewIfNeeded();
  await page.screenshot({ path: resolve(output, "export-" + viewport.width + ".png") });
  assert.equal(content.includes("SECRET"), false);
  assert.equal(content.includes(made), false);
  assert.equal(JSON.parse(content).fee_percent, "0.1");
  await page.evaluate(() => {
    window.showSaveFilePicker = async () => ({
      createWritable: async () => ({
        write: async blob => { window.savedFile = await blob.text(); },
        close: async () => { window.savedClosed = true; },
      }),
    });
  });
  await save.click();
  await panel.getByText("JSON 파일을 저장했습니다.").waitFor();
  assert.equal(await page.evaluate(() => window.savedClosed && window.savedFile), content);
  await page.evaluate(() => { window.pywebviewOriginal = window.pywebview; window.pywebview = undefined; });
  const downloading = page.waitForEvent("download");
  await save.click();
  const downloaded = await downloading;
  assert.match(downloaded.suggestedFilename(), /^live-trader-kis-\d{8}T\d{9}Z\.json$/);
  const stream = await downloaded.createReadStream();
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  assert.equal(Buffer.concat(chunks).toString("utf8"), content);
  await page.evaluate(() => { window.pywebview = window.pywebviewOriginal; });
  await percent.fill("");
  await create.click();
  await panel.getByRole("alert").waitFor();
  assert.equal((await panel.innerText()).includes("SECRET"), false);
  assert.equal(await save.count(), 0);
  assert.equal(await create.isDisabled(), true);
  await button("기록 새로고침").click();
  await panel.getByText("취소 대조 대기", { exact: true }).waitFor();
  assert.deepEqual(writes, [{ broker_id: "kis", fee_percent: "0.1" }, { broker_id: "kis" }]);
  return { viewport: viewport.width, label: "주문 대조 보고서", reads, writes, file: "browser download, desktop mock and copy fallback" };
}
