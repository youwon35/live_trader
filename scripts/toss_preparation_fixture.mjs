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
    createRoot(document.getElementById("root")).render(<TossCashOperationPanel />);
  ` },
  bundle: true, format: "esm", outfile: "fixture.js", write: false, logLevel: "silent",
});
const origin = "http://toss-preparation.fixture";
const target = { kind: "strategy", strategyId: "fixture-strategy" };
const item = { key: "fixture-target", label: "시험용 국내 주식 전략", target };
const assets = new Map(outputFiles.map(file => [file.path.endsWith(".css") ? "/fixture.css" : "/fixture.js", file.text]));
const reads = [];
const prepareCalls = [];
const unexpected = [];
let catalog = { ok: false, reason: "모의 전략 목록 오류" };
let status = { ok: true, state: "IDLE" };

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
      if (method === "GET" && pathname === "/api/toss/operation/status") return route.fulfill({ json: status });
      if (method === "POST" && pathname === "/api/toss/operation/prepare") {
        prepareCalls.push(route.request().postDataJSON());
        status = { ok: true, state: "PREPARED", preparation: {
          preparationId: "fixture-only", sourceHash: "fixture-only", budgets: { KRW: 410000 },
          durationHours: 4, expiresAt: Date.now() / 1000 + 120,
        } };
        return route.fulfill({ json: status });
      }
    }
    unexpected.push(`${method} ${pathname}`);
    return route.abort();
  });
  const page = await context.newPage();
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
  assert.equal(reads.length, 4);
  assert.deepEqual(unexpected, []);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ ok: true, checks: [
    "failed catalog is not an empty catalog", "read-only retry restores strategy selection",
    "a missing source remains explicit and blocks preparation", "only one exact mock preparation",
  ], realAccountQueries: 0, realOrders: 0 }));
} finally {
  await browser.close();
}
