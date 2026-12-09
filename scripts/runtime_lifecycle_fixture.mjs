// Click the packaged renderer against in-browser fixtures. The loopback server
// serves static assets only and refuses every API or non-read request.
import assert from "node:assert/strict";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { extname, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { runInNewContext } from "node:vm";
import { chromium } from "playwright-core";

const root = fileURLToPath(new URL("../", import.meta.url));
const dist = resolve(process.env.LIVE_OFFLINE_DIST || resolve(root, "dist"));
const output = resolve(process.env.LIVE_OFFLINE_OUTPUT || resolve(root, "output/playwright/runtime-lifecycle"));
const baseline = process.argv.includes("--baseline");
const source = await readFile(resolve(root, "src/App.jsx"), "utf8");
const literal = source.match(/const fallbackSnapshot = (\{[\s\S]*?\n\});\s*const PANEL_SIZE_STORAGE_KEY/);
assert.ok(literal);
const base = structuredClone(runInNewContext(`(${literal[1]})`, {}, { timeout: 500 }));
const deploymentId = "fixture-observe-deployment";
const runtimeId = "fixture-observe-runtime";
const strategyId = "fixture-observe-strategy";
Object.assign(base, {
  api_connected: true,
  generated_at: new Date().toISOString(),
  execution_availability: {
    schemaVersion: "live-execution-availability-v1", authorizationGranted: false,
    ordinaryContinuous: { monitorSupported: true, liveDispatchAvailable: false, detail: "시험용 관찰 · 주문 없음" },
  },
  strategies: [{
    strategy_id: strategyId, deployment_id: deploymentId, name: "합성 관찰 전략", asset: "KR_STOCK",
    broker_id: "kis", symbol: "005930", timeframe: "1d", plugin: "moving_average_cross", parameters: {},
    lifecycle: { status: "before-live-small" }, lifecycle_status: "before-live-small", promotion: { stage: "LIVE_SMALL" },
    artifact_reference: { artifactId: "fixture-observe-artifact", artifactHash: "a".repeat(64) },
    deploymentLifecycle: { status: "before-live-small", source: "deployment-registry", history: [] },
  }],
  automation_profiles: [{
    id: "stock", title: "합성 관찰 프로필", provider: "kis", provider_label: "가상 한국투자증권",
    asset_scope: ["KR_STOCK"], broker_ids: ["kis"], strategy_count: 1, live_strategy_count: 0,
    ready: true, mode: "MONITOR", enabled: false, detail: "오프라인 화면 검증", last_action: "대기",
  }],
  continuous_runtime: { running: false, phase: "STOPPED", profiles: {} },
});
const connected = {
  ...base,
  continuous_runtime: { running: true, phase: "RUNNING", runtimes: {
    [runtimeId]: { running: true, phase: "RUNNING", mode: "MONITOR", profileId: "stock", brokerId: "kis", deploymentId },
  } },
};
let snapshot = base;
let startResponse = Promise.withResolvers();
let stopResponse = Promise.withResolvers();
const proof = { baseline, checks: [], starts: [], stops: [], forbidden: [], pageErrors: [] };

const server = createServer(async (request, response) => {
  const url = new URL(request.url, "http://127.0.0.1");
  if (request.method !== "GET" || url.pathname.startsWith("/api/")) return response.writeHead(403).end();
  const file = resolve(dist, `.${url.pathname === "/" ? "/index.html" : url.pathname}`);
  if (!file.startsWith(dist + sep)) return response.writeHead(403).end();
  try {
    const payload = await readFile(file);
    const contentType = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css",
      ".svg": "image/svg+xml", ".woff2": "font/woff2" }[extname(file)];
    response.writeHead(200, contentType ? { "Content-Type": contentType } : {}).end(payload);
  } catch {
    response.writeHead(404).end();
  }
});
await new Promise((listening) => server.listen(0, "127.0.0.1", listening));
await mkdir(output, { recursive: true });
const origin = `http://127.0.0.1:${server.address().port}`;
let browser;
try {
  browser = await chromium.launch({ channel: "msedge", headless: true,
    args: ["--proxy-server=http://127.0.0.1:1", "--disable-background-networking"] });
  const page = await browser.newPage({ viewport: { width: 1520, height: 900 }, serviceWorkers: "block" });
  page.setDefaultTimeout(10_000);
  page.on("pageerror", (error) => proof.pageErrors.push(error.message));
  await page.addInitScript(() => {
    window.pywebview = { api: { functional_http_session: async () => ({
      ok: true, available: true, csrfHeader: "X-LiveTrader-CSRF", csrfToken: "offline-fixture-csrf-".repeat(3),
    }) } };
  });
  await page.route("**/*", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const method = request.method();
    if (url.origin !== origin) {
      proof.forbidden.push(`${method} ${url.origin}`);
      return route.abort();
    }
    if (!url.pathname.startsWith("/api/")) return route.continue();
    let json = { ok: true };
    if (method === "GET") {
      if (url.pathname === "/api/snapshot") json = snapshot;
      if (url.pathname === "/api/ui-settings") json = { ok: true, settings: {} };
    } else if (method === "POST" && url.pathname === "/api/runtime/start") {
      const body = request.postDataJSON();
      assert.deepEqual(body, { profile_id: "stock", mode: "MONITOR", portfolio_id: "",
        deployment_id: deploymentId, strategy_id: strategyId });
      proof.starts.push(body);
      json = await startResponse.promise;
    } else if (method === "POST" && url.pathname === "/api/runtime/kis-stop-and-reconcile") {
      const body = request.postDataJSON();
      assert.deepEqual(body, { profile_id: "stock", runtime_id: runtimeId, deployment_id: deploymentId });
      proof.stops.push(body);
      json = await stopResponse.promise;
    } else if (method === "POST" && ["/api/execution-events", "/api/reconcile"].includes(url.pathname)
        && request.postDataJSON()?.display_only === true) {
      json = { ok: true, snapshot };
    } else if (method === "POST" && ["/api/notification-center/state", "/api/ui-settings"].includes(url.pathname)) {
      // Renderer-local preferences and notices live only in this browser session.
      json = { ok: true };
    } else {
      proof.forbidden.push(`${method} ${url.pathname}`);
      return route.abort();
    }
    return route.fulfill({ json });
  });

  await page.goto(origin);
  await page.locator(".nav-list").getByRole("button", { name: "실거래 운용", exact: true }).click();
  const panel = page.locator(".automation-panel");
  const primaryStart = panel.locator(".automation-actions button").first();
  const primaryStop = panel.locator(".automation-actions button").last();
  const listStop = panel.locator(".runtime-account-list button").first();
  await primaryStart.getByText("관찰 (주문 없음) 시작", { exact: true }).waitFor();
  proof.initialControls = await panel.locator(".automation-actions").innerText();
  proof.initialBinding = await panel.locator(".runtime-deployment-binding").allTextContents();
  await Promise.all([
    page.waitForRequest((request) => request.url().endsWith("/api/runtime/start")),
    primaryStart.click({ timeout: 5_000 }),
  ]);
  proof.startDisabledDuringReply = await primaryStart.isDisabled();
  if (!baseline) {
    assert.equal(proof.startDisabledDuringReply, true);
    await primaryStart.getByText("시작 확인 중", { exact: true }).waitFor();
    await page.screenshot({ path: resolve(output, "start-pending.png") });
  }
  await primaryStart.evaluate((button) => button.click());
  const startFailure = "합성 시작 거절";
  const rejected = page.waitForResponse((response) => response.url().endsWith("/api/runtime/start"));
  startResponse.resolve({ ok: false, reason: startFailure, runtimeStarted: false });
  await rejected;
  const binding = panel.getByText(`합성 관찰 전략 · 005930 · ${deploymentId}`, { exact: true });
  const startAlert = panel.getByRole("alert").getByText(startFailure, { exact: true });
  if (baseline) {
    await binding.waitFor({ state: "hidden" });
    assert.equal(proof.startDisabledDuringReply, false);
    assert.equal(proof.starts.length, 2);
    assert.equal(await startAlert.count(), 0);
    proof.checks.push("duplicate start, lost selection and hidden error reproduced");
    await page.screenshot({ path: resolve(output, "before-start-rejected.png") });
  } else {
    await startAlert.waitFor();
    await binding.waitFor();
    assert.equal(proof.starts.length, 1);
    proof.checks.push("duplicate start blocked, rejection visible and selection preserved");
    await page.screenshot({ path: resolve(output, "after-start-rejected.png") });
    startResponse = Promise.withResolvers();
    const retryStart = page.waitForRequest((request) => request.url().endsWith("/api/runtime/start"));
    await primaryStart.click();
    await retryStart;
    snapshot = connected;
    startResponse.resolve({ ok: true, runtimeStarted: true, snapshot });
    await listStop.getByText("이 실행 중지", { exact: true }).waitFor();
    proof.checks.push("monitor starts for exact selected deployment");

    const requestStop = page.waitForRequest((request) => request.url().endsWith("/api/runtime/kis-stop-and-reconcile"));
    await listStop.click();
    await requestStop;
    for (const control of [primaryStop, listStop]) {
      await control.getByText("중지 확인 중", { exact: true }).waitFor();
      assert.equal(await control.isDisabled(), true);
      await control.evaluate((button) => button.click());
    }
    await page.screenshot({ path: resolve(output, "stop-pending.png") });
    const stopFailure = "합성 중지 거절";
    stopResponse.resolve({ ok: false, reason: stopFailure, runtimeStopped: false });
    const stopAlert = panel.getByRole("alert").getByText(stopFailure, { exact: true });
    await stopAlert.waitFor();
    await listStop.getByText("이 실행 중지", { exact: true }).waitFor();
    assert.equal(proof.stops.length, 1);
    assert.equal(await primaryStop.isEnabled(), true);
    assert.equal(await primaryStart.isDisabled(), true);
    proof.checks.push("both stop buttons share one request and refusal retains running status");

    stopResponse = Promise.withResolvers();
    const retryStop = page.waitForRequest((request) => request.url().endsWith("/api/runtime/kis-stop-and-reconcile"));
    await primaryStop.click();
    await retryStop;
    snapshot = base;
    stopResponse.resolve({ ok: true, runtimeStopped: true, snapshot });
    await listStop.waitFor({ state: "hidden" });
    assert.equal(await stopAlert.count(), 0);
    assert.equal(proof.starts.length, 2);
    assert.equal(proof.stops.length, 2);
    assert.equal(await primaryStart.isEnabled(), true);
    assert.equal(await primaryStop.isDisabled(), true);
    proof.checks.push("second stop confirms exact runtime retired");
    await page.screenshot({ path: resolve(output, "stop-confirmed.png") });
  }
  assert.deepEqual(proof.forbidden, []);
  assert.deepEqual(proof.pageErrors, []);
} finally {
  startResponse.resolve({ ok: false });
  stopResponse.resolve({ ok: false });
  await browser?.close();
  await new Promise((closed) => server.close(closed));
  await writeFile(resolve(output, "runtime-lifecycle-proof.json"), JSON.stringify(proof, null, 2));
}
