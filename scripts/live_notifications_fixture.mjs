import assert from "node:assert/strict";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { extname, resolve, sep } from "node:path";
import { runInNewContext } from "node:vm";
import { chromium } from "playwright-core";

const source = await readFile(new URL("../src/App.jsx", import.meta.url), "utf8");
const snapshot = JSON.parse(JSON.stringify(runInNewContext(
  `(${source.match(/const fallbackSnapshot = (\{[\s\S]*?\n\});\s*const PANEL_SIZE_STORAGE_KEY/)[1]})`,
)));
Object.assign(snapshot, {
  api_connected: true, kill_switch: false, new_entries_blocked: false, central_control: { halted: false },
  summary: { blocker_count: 5, warning_count: 2 },
  readiness: [{ label: "토스증권 설정 안내", status: "fail" }],
  orders: Array.from({ length: 21 }, (_, i) => ({ order_id: `fixture-order-${i}`, broker_id: "binance", state: "unknown",
    queue_state: "reconcile_required", updated_at: "2026-12-09T10:30:00Z", dry_run: false })),
  order_queue: { total: 21, active: 21, retryable: 0 },
  watchdog: { check_count: 1, checks: [{ label: "포지션·계좌 대조", status: "fail" }] },
  reconciliation: { accounts: [], positions: [], errors: [], summary: { account_count: 0, error_count: 0 } },
  live_governance: { integrity: { valid: true }, incidents: [] }, incidents: [],
});
const before = process.argv.includes("--before");
const origin = "http://live-notifications.fixture";
const dist = resolve(process.env.LIVE_OFFLINE_DIST || "dist");
const output = resolve(process.env.LIVE_OFFLINE_OUTPUT || "output/playwright/notification-center");
const mime = { ".css": "text/css", ".js": "application/javascript", ".html": "text/html", ".woff2": "font/woff2", ".svg": "image/svg+xml" };
await mkdir(output, { recursive: true });
const browser = await chromium.launch({ channel: "msedge", headless: true });
const report = [];
try {
  for (const [width, height, scale, mode] of [[1440, 900, 1, "light"], [1160, 760, 1.25, "light"], [920, 760, 1.5, "dark"]]) {
    const context = await browser.newContext({ viewport: { width, height }, deviceScaleFactor: scale, serviceWorkers: "block", colorScheme: mode });
    let data = structuredClone(snapshot);
    const errors = [];
    const forbidden = [];
    const calls = [];
    let diskState = null;
    await context.addInitScript(() => {
      window.pywebview = { api: { functional_http_session: async () => ({
        ok: true, available: true, csrfHeader: "X-LiveTrader-CSRF", csrfToken: "fixture-csrf-".repeat(4),
      }) } };
    });
    await context.route("**/*", async route => {
      const request = route.request();
      const url = new URL(request.url());
      const path = url.pathname;
      if (url.origin !== origin) { forbidden.push(url.origin); return route.abort(); }
      if (!path.startsWith("/api/")) {
        const asset = resolve(dist, "." + (path === "/" ? "/index.html" : path));
        assert.ok(asset.startsWith(dist + sep));
        try { return await route.fulfill({ status: 200, body: await readFile(asset), contentType: mime[extname(asset)] }); }
        catch { return route.fulfill({ status: 404, body: "" }); }
      }
      const method = request.method();
      calls.push(`${method} ${path}`);
      if (method !== "GET" && !["/api/execution-events", "/api/reconcile", "/api/notification-center/state"].includes(path)) {
        forbidden.push(`${method} ${path}`);
        return route.abort();
      }
      let body = { ok: true };
      if (path === "/api/snapshot") body = { ...data, generated_at: new Date().toISOString(),
        notification_observation: { observed_at: new Date().toISOString() } };
      if (path === "/api/execution-events" || path === "/api/reconcile") {
        assert.equal(request.postDataJSON().display_only, true);
        body = { ...body, snapshot: { ...data, generated_at: new Date().toISOString(),
          notification_observation: { observed_at: new Date().toISOString() } } };
      }
      if (path === "/api/ui-settings") body = { ...body, settings: { appearance: { mode } } };
      if (path === "/api/notification-center/state") {
        if (method === "POST") diskState = request.postDataJSON().state;
        body = { ...body, state: diskState };
      }
      return route.fulfill({ status: 200, json: body });
    });
    const page = await context.newPage();
    page.on("pageerror", error => errors.push(String(error)));
    await page.goto(origin, { waitUntil: "domcontentloaded" });
    const bell = before ? page.locator(".notification-button") : page.getByRole("button", { name: "알림 · 현재 확인할 사항 21건", exact: true });
    try {
      await bell.click({ timeout: 7000 });
    } catch (error) {
      console.error({ errors, calls, forbidden, buttons: await page.getByRole("button").allTextContents() });
      throw error;
    }
    const panel = page.getByTestId("notification-panel");
    await panel.waitFor();
    if (!before) {
      const current = panel.getByRole("tab", { name: "현재 확인할 사항 21건", exact: true });
      await current.waitFor();
      const history = panel.getByRole("tab", { name: "알림 기록 · 안 읽음 21", exact: true });
      assert.equal(await history.count(), 1);
      await panel.getByRole("button", { name: "다음", exact: true }).click();
      assert.equal(await panel.locator("article").count(), 1);
      await history.click();
      const persistedRead = page.waitForResponse(response => response.url().endsWith("/api/notification-center/state")
        && response.request().method() === "POST" && response.request().postDataJSON().state.readIds.length === 1);
      await panel.getByRole("button", { name: "읽음", exact: true }).first().click();
      assert.equal(await panel.getByRole("tab", { name: "알림 기록 · 안 읽음 20", exact: true }).count(), 1);
      assert.equal(await bell.count(), 1);
      await persistedRead;
      await page.evaluate(() => window.localStorage.clear());
      await page.reload({ waitUntil: "domcontentloaded" });
      await bell.click();
      await panel.getByRole("tab", { name: "알림 기록 · 안 읽음 20", exact: true }).waitFor();
      const bounds = await panel.boundingBox();
      assert.ok(bounds && bounds.x >= 0 && bounds.x + bounds.width <= width);
      await page.screenshot({ path: resolve(output, `live-notifications-after-${width}.png`) });
      await panel.getByRole("button", { name: "닫기", exact: true }).click();
      assert.equal(await bell.evaluate(button => button === document.activeElement), true);
    } else {
      await page.screenshot({ path: resolve(output, `live-notifications-before-${width}.png`) });
    }
    assert.deepEqual(errors, []);
    assert.deepEqual(forbidden, []);
    report.push({ width, height, scale, before, calls, errors, forbidden });
    await context.close();
  }
} finally {
  await browser.close();
}
await writeFile(resolve(output, before ? "live-before.json" : "live-after.json"), JSON.stringify(report, null, 2));
