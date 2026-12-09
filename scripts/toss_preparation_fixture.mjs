// Production component with allowlisted mock replies. Never starts a broker or order service.
import assert from "node:assert/strict";
import { build } from "esbuild";
import { chromium } from "playwright-core";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const { outputFiles } = await build({
  stdin: { resolveDir: root, loader: "jsx", contents: `
    import React from "react";
    import { createRoot } from "react-dom/client";
    import TossCashOperationPanel from "./src/TossCashOperationPanel.jsx";
    import CryptoFirstLivePanel from "./src/CryptoFirstLivePanel.jsx";
    const crypto = new URLSearchParams(location.search).has("crypto");
    createRoot(document.getElementById("root")).render(crypto ? <CryptoFirstLivePanel /> : <TossCashOperationPanel />);
  ` },
  bundle: true, format: "esm", outfile: "fixture.js", write: false, logLevel: "silent",
});
const origin = "http://toss-preparation.fixture";
const target = { kind: "strategy", strategyId: "fixture-strategy" };
const item = { key: "fixture-target", label: "시험용 국내 주식 전략", target };
const assets = new Map(outputFiles.map(file => [file.path.endsWith(".css") ? "/fixture.css" : "/fixture.js", file.text]));
const reads = [];
const prepareCalls = [];
const cleanupCalls = [];
const unexpected = [];
let catalog = { ok: false, reason: "모의 전략 목록 오류" };
let status = { ok: true, state: "IDLE" };
let heldStatus = null;
let cryptoStatusError = false;
let cryptoActionError = true;
let cryptoActions = 0;
const ownerA = "live-runtime:toss-owner-0000000a";
const ownerB = "live-runtime:toss-owner-0000000b";
const recoveryStatus = (revision = "fixture-position-a-1", quantity = "2") => ({
  ok: true, state: "RECOVERY_REQUIRED", unfinishedOwners: [ownerA, ownerB],
  unfinishedOwnerDetails: [
    { ownerId: ownerA, startedAt: 1796778000, accountLabel: "••••1234", holdingsRevision: revision,
      closeReady: true, unresolvedOrders: 0, positions: [{ strategyInstanceId: "fixture-a", symbol: "005930", quantity }] },
    { ownerId: ownerB, startedAt: 1796779000, accountLabel: "••••9876", holdingsRevision: "fixture-position-b-1",
      closeReady: true, unresolvedOrders: 0, positions: [{ strategyInstanceId: "fixture-b", symbol: "AAPL", quantity: "4" }] },
  ],
});

const browser = await chromium.launch({ channel: "msedge", headless: true, args: ["--disable-background-networking"] });
try {
  const context = await browser.newContext({ serviceWorkers: "block" });
  await context.addInitScript(() => {
    window.pywebview = { api: { functional_http_session: async () => ({
      ok: true, available: true, csrfHeader: "X-LiveTrader-CSRF", csrfToken: "offline-fixture-csrf-".repeat(3),
    }) } };
  });
  await context.route("**/*", async (route) => {
    const { pathname, origin: requestOrigin } = new URL(route.request().url());
    const method = route.request().method();
    if (requestOrigin === origin) {
      if (method === "GET" && pathname === "/") return route.fulfill({ contentType: "text/html",
        body: '<!doctype html><meta charset="utf-8"><link rel="stylesheet" href="/fixture.css"><div id="root"></div><script type="module" src="/fixture.js"></script>' });
      if (method === "GET" && assets.has(pathname)) return route.fulfill({
        contentType: pathname.endsWith(".css") ? "text/css" : "application/javascript", body: assets.get(pathname),
      });
      if (method === "GET" && pathname === "/api/toss/operation/catalog") {
        reads.push(pathname);
        return route.fulfill({ json: catalog });
      }
      if (method === "GET" && pathname === "/api/toss/operation/preferences") {
        return route.fulfill({ json: { ok: true, budgetKrwByMarket: { KR: 410000, US: 520000 }, durationHours: 4 } });
      }
      if (method === "GET" && pathname === "/api/toss/operation/status") {
        if (heldStatus) {
          const held = heldStatus;
          heldStatus = null;
          held.arrived.resolve();
          await route.fulfill({ json: await held.reply.promise });
          held.fulfilled.resolve();
          return;
        }
        return route.fulfill({ json: status });
      }
      if (method === "POST" && pathname === "/api/toss/operation/prepare") {
        prepareCalls.push(route.request().postDataJSON());
        status = { ok: true, state: "PREPARED", preparation: {
          preparationId: "fixture-only", sourceHash: "fixture-only", budgets: { KRW: 410000 },
          durationHours: 4, expiresAt: Date.now() / 1000 + 120,
        } };
        return route.fulfill({ json: status });
      }
      if (method === "POST" && ["/api/toss/operation/start", "/api/toss/operation/stop",
        "/api/toss/operation/recover", "/api/toss/operation/close_owned"].includes(pathname)) {
        const action = pathname.split("/").at(-1);
        cleanupCalls.push({ action, body: route.request().postDataJSON() });
        if (action === "start") status = { ok: true, state: "RUNNING", running: true, ownerId: ownerA };
        if (action === "stop") status = recoveryStatus();
        if (action === "recover") status = { ...recoveryStatus("fixture-position-a-3", "3"), reason: "최신 모의 대조 결과" };
        if (action === "close_owned") status = { ok: false, reason: "모의 매도 응답" };
        return route.fulfill({ json: status });
      }
      if (method === "GET" && ["/api/upbit-functional/status", "/api/binance-spot-functional/status"].includes(pathname)) {
        return cryptoStatusError
          ? route.fulfill({ status: 503, json: { reason: "모의 계좌 상태 미수신" } })
          : route.fulfill({ json: { prepared: true, terminalState: "IDLE" } });
      }
      if (method === "POST" && pathname === "/api/crypto-first-live/reprepare") {
        cryptoActions += 1;
        return route.fulfill({ json: cryptoActionError
          ? { ok: false, reason: "모의 승인 거절" }
          : { ok: true, reason: "모의 준비 성공" } });
      }
    }
    unexpected.push(`${method} ${pathname}`);
    return route.abort();
  });
  const page = await context.newPage();
  await page.clock.install();
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(origin);
  const panel = page.getByRole("region", { name: "토스 현금 운용" });
  const prepare = panel.getByRole("button", { name: "자료·계좌 준비 검사 (주문 없음)", exact: true });
  await panel.getByRole("alert").filter({ hasText: "모의 전략 목록 오류" }).waitFor();
  assert.equal(await panel.getByText(/연결 가능한 주식 전략 인스턴스가 없습니다/).count(), 0,
    "A catalog lookup failure must not be displayed as an empty catalog");
  assert.equal(await prepare.isDisabled(), true);
  assert.deepEqual(prepareCalls, []);

  const retry = panel.getByRole("button", { name: "전략 목록 새로 확인", exact: true });
  catalog = { ok: true, items: [item] };
  await retry.click();
  const strategy = panel.getByRole("checkbox", { name: item.label, exact: true });
  const binding = panel.getByRole("checkbox", { name: /선택한 주식 전략을 이번 운용에서는 토스 계좌에 연결/ });
  await strategy.check();
  await binding.check();
  assert.equal(await prepare.isEnabled(), true);

  catalog = { ok: true, items: [] };
  await retry.click();
  await panel.getByText(/목록에서 확인할 수 없는 선택 1개/).waitFor();
  assert.equal(await prepare.isDisabled(), true);
  await panel.getByRole("button", { name: "확인할 수 없는 선택 해제", exact: true }).click();
  await panel.getByText(/연결 가능한 주식 전략 인스턴스가 없습니다/).waitFor();
  assert.deepEqual(prepareCalls, []);

  catalog = { ok: true, items: [item] };
  await retry.click();
  await strategy.check();
  await prepare.click();
  await panel.getByText(/준비 유효 시간/).waitFor();
  assert.equal(await panel.getByRole("button", { name: "토스 실거래 시작", exact: true }).isDisabled(), true);
  assert.deepEqual(prepareCalls, [{
    targets: [target], tossBindingConfirmed: true, budgetKrwByMarket: { KR: 410000, US: 520000 }, durationHours: 4,
  }]);
  const deferred = () => {
    let resolve;
    const promise = new Promise(done => { resolve = done; });
    return { promise, resolve };
  };
  async function holdNextPoll() {
    const pending = { arrived: deferred(), reply: deferred(), fulfilled: deferred() };
    heldStatus = pending;
    await page.clock.runFor(5000);
    await pending.arrived.promise;
    return async oldStatus => {
      pending.reply.resolve({ ...oldStatus, reason: "적용하면 안 되는 늦은 조회" });
      await pending.fulfilled.promise;
      await page.clock.runFor(200);
      assert.equal(await panel.getByText("적용하면 안 되는 늦은 조회", { exact: true }).count(), 0);
    };
  }
  const prepared = status;
  const stop = panel.getByRole("button", { name: "운용 중단·소유 미체결 정리", exact: true });
  const releaseStartPoll = await holdNextPoll();
  await panel.getByRole("checkbox", { name: /실제 자금으로 주문/ }).check();
  await panel.getByRole("button", { name: "토스 실거래 시작", exact: true }).click();
  await stop.waitFor();
  await releaseStartPoll(prepared);
  assert.equal(await stop.isEnabled(), true);

  const running = status;
  const releaseStopPoll = await holdNextPoll();
  await stop.click();
  const recoveryDisclosure = panel.getByText("이전 운용 정리 필요 · 2건", { exact: true });
  await recoveryDisclosure.waitFor();
  await releaseStopPoll(running);
  await recoveryDisclosure.click();
  const first = panel.getByRole("article", { name: "운용 0000000a" });
  const second = panel.getByRole("article", { name: "운용 0000000b" });
  await first.getByText("••••1234", { exact: true }).waitFor();
  await first.getByText("005930 · 2주", { exact: true }).waitFor();
  await second.getByText("AAPL · 4주", { exact: true }).waitFor();
  const closeButton = card => card.getByRole("button", { name: "이 운용의 보유분 매도·정리", exact: true });
  await first.getByRole("checkbox").check();
  assert.equal(await closeButton(first).isEnabled(), true);
  assert.equal(await closeButton(second).isDisabled(), true);
  status = recoveryStatus("fixture-position-a-2", "3");
  await page.clock.runFor(5000);
  await first.getByText("005930 · 3주", { exact: true }).waitFor();
  assert.equal(await first.getByRole("checkbox").isChecked(), false);
  assert.equal(await closeButton(first).isDisabled(), true);

  const releaseRecoverPoll = await holdNextPoll();
  await first.getByRole("button", { name: "소유 주문 대조·미체결 취소", exact: true }).click();
  await panel.getByText(/최신 모의 대조 결과/).waitFor();
  await releaseRecoverPoll(running);
  assert.equal(await recoveryDisclosure.isVisible(), true);
  await first.getByRole("checkbox").check();
  await closeButton(first).click();
  await panel.getByRole("alert").filter({ hasText: "모의 매도 응답" }).waitFor();
  assert.deepEqual(cleanupCalls.slice(-2), [
    { action: "recover", body: { ownerId: ownerA, cancelOwnedOrders: true } },
    { action: "close_owned", body: { ownerId: ownerA, holdingsRevision: "fixture-position-a-3", liveConsent: true } },
  ]);
  assert.deepEqual(cleanupCalls.map(call => call.action), ["start", "stop", "recover", "close_owned"]);
  await page.goto(origin + "/?crypto");
  const refresh = page.getByRole("button", { name: "새로고침", exact: true });
  const reprepare = page.getByRole("button", { name: "설정·핀 다시 준비", exact: true });
  const rejected = page.getByRole("alert").filter({ hasText: "모의 승인 거절" });
  await reprepare.click();
  await rejected.waitFor();
  assert.equal(await refresh.isEnabled(), true);
  cryptoStatusError = true;
  await refresh.click();
  const statusError = page.getByRole("alert").filter({ hasText: "모의 계좌 상태 미수신" });
  await statusError.waitFor();
  assert.equal(await rejected.isVisible(), true);
  cryptoStatusError = false;
  await refresh.click();
  await statusError.waitFor({ state: "hidden" });
  assert.equal(await rejected.isVisible(), true);
  cryptoActionError = false;
  await reprepare.click();
  await page.getByText("모의 준비 성공", { exact: true }).waitFor();
  assert.equal(await rejected.count(), 0);
  assert.equal(cryptoActions, 2);
  assert.equal(reads.length, 4);
  assert.deepEqual(unexpected, []);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ ok: true, checks: [
    "failed catalog is not an empty catalog", "read-only retry restores strategy selection",
    "a missing source remains explicit and blocks preparation", "only one exact mock preparation",
    "late poll cannot replace a completed start, stop, or recovery",
    "only the selected owner and confirmed holdings revision enable a mock close",
    "crypto command error survives a successful refresh and clears after a successful command",
  ], realAccountQueries: 0, realOrders: 0 }));
} finally {
  await browser.close();
}
