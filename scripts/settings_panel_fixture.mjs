// Render the production bundle against fixture-only responses. No backend is started.
import assert from "node:assert/strict";
import { readFile, mkdir, writeFile } from "node:fs/promises";
import { resolve, extname, sep } from "node:path";
import { runInNewContext } from "node:vm";
import { chromium } from "playwright-core";

const source = await readFile(new URL("../src/App.jsx", import.meta.url), "utf8");
const snapshot = JSON.parse(JSON.stringify(runInNewContext(
  `(${source.match(/const fallbackSnapshot = (\{[\s\S]*?\n\});\s*const PANEL_SIZE_STORAGE_KEY/)[1]})`,
)));
snapshot.api_connected = true;
const origin = "http://live-settings.fixture";
const dist = resolve(process.env.LIVE_OFFLINE_DIST || "dist");
const output = resolve(process.env.LIVE_OFFLINE_OUTPUT || "output/playwright/settings");
const baseline = process.argv.includes("--before");
const mime = { ".css": "text/css", ".js": "application/javascript", ".html": "text/html", ".woff2": "font/woff2", ".svg": "image/svg+xml" };
const group = (id, label) => ({ id, label, detail: "" });
const groups = [group("kis", "주식/ETF"), group("toss", "토스증권"), group("binance", "Binance"), group("upbit", "Upbit")];
const field = (key, label, group, configured) => ({ key, label, group, configured, detail: "", kind: "secret", required: key !== "TOSS_ACCOUNT_SEQ" });
const profiles = [{ accountSeq: "928005", label: "토스증권 · ••••1111" }, { accountSeq: "928006", label: "토스증권 · ••••2222" }];
const target = { portfolioId: "fixture-final", deploymentId: "fixture-deployment" };
const checkedAt = "2026-12-09T01:00:00Z";
await mkdir(output, { recursive: true });
const browser = await chromium.launch({ channel: "msedge", headless: true });
const report = [];
try {
  for (const [width, height, scale] of [[1440, 900, 1], [1280, 800, 1.25], [1180, 760, 1.5]]) {
    const context = await browser.newContext({ viewport: { width, height }, deviceScaleFactor: scale, serviceWorkers: "block" });
    let credentials = false;
    let saved = "";
    let accounts = profiles;
    let lookupError = false;
    let saveError = false;
    let telegram = { status: "not_configured", connected: false };
    let preparation = { state: "IDLE" };
    let prepareCalls = 0;
    const requests = [];
    const forbidden = [];
    const errors = [];
    const timeout = 10_000;
    const ok = { ok: true };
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
      requests.push(`${method} ${path}`);
      let body = ok;
      if (path === "/api/snapshot") body = snapshot;
      else if (path === "/api/execution-events" || path === "/api/reconcile") {
        assert.equal(request.postDataJSON().display_only, true);
        body = { ...ok, snapshot };
      } else if (path === "/api/ui-settings") body = { ...ok, settings: {} };
      else if (path === "/api/telegram/connection" && method === "GET") {
        await new Promise(done => setTimeout(done, 75));
        body = { ...ok, connection: telegram };
      } else if (path === "/api/env-settings") {
        if (method === "POST") {
          const { values, confirmed } = request.postDataJSON();
          assert.equal(confirmed, false);
          if (values.TOSS_ACCOUNT_SEQ) {
            assert.deepEqual(Object.keys(values), ["TOSS_ACCOUNT_SEQ"]);
            assert.ok(accounts.some(account => account.accountSeq === values.TOSS_ACCOUNT_SEQ));
            if (saveError) return route.fulfill({ status: 200, json: { ok: false, reason: "모의 저장 실패" } });
            saved = values.TOSS_ACCOUNT_SEQ;
            preparation = { state: "IDLE" };
          } else {
            assert.deepEqual(values, { TOSS_CLIENT_ID: "fixture-id", TOSS_CLIENT_SECRET: "fixture-secret" });
            credentials = true;
          }
        }
        const mask = profiles.find(profile => profile.accountSeq === saved)?.label.split(" · ")[1];
        body = { ...ok, settings: { groups, tossAccountDisplay: mask, fields: [
          field("KIS_APP_KEY", "KIS app key", "kis", true), field("BINANCE_API_KEY", "Binance API Key", "binance", true),
          field("UPBIT_ACCESS_KEY", "Upbit Access key", "upbit", true), field("TOSS_CLIENT_ID", "토스증권 Client ID", "toss", credentials),
          field("TOSS_CLIENT_SECRET", "토스증권 Client Secret", "toss", credentials),
          field("TOSS_ACCOUNT_SEQ", "토스 공식 API 계좌 식별값", "toss", Boolean(saved)),
        ] } };
      } else if (path === "/api/toss/accounts" && method === "POST") {
        assert.equal(credentials, true);
        assert.deepEqual(request.postDataJSON(), {});
        body = lookupError ? { ok: false, reason: "모의 토스 인증 실패" } : {
          ...ok, accounts: accounts.map(profile => ({ ...profile, selected: profile.accountSeq === saved })),
        };
      } else if (path === "/api/toss/operation/status") body = { ...ok, ...preparation };
      else if (path === "/api/toss/operation/catalog") body = { ...ok, items: [{ key: "evidence", label: "검증용 주식 전략", target }] };
      else if (path === "/api/toss/operation/preferences" && method === "GET") {
        body = { ...ok, budgetKrwByMarket: { KR: 500000, US: 500000 }, durationHours: 2 };
      } else if (path === "/api/toss/operation/prepare" && method === "POST") {
        assert.ok(saved);
        assert.deepEqual(request.postDataJSON().targets, [target]);
        assert.equal(request.postDataJSON().tossBindingConfirmed, true);
        prepareCalls++;
        preparation = { state: "PREPARED", preparation: {
          preparationId: `fixture-prepared-${prepareCalls}`, sourceHash: "fixture", budgets: { KRW: 500000 },
          durationHours: 2, expiresAt: Date.now() / 1000 + 120,
        } };
        body = { ...ok, ...preparation };
      } else if (method !== "GET") { forbidden.push(`${method} ${path}`); return route.abort(); }
      return route.fulfill({ status: 200, json: body });
    });
    const page = await context.newPage();
    page.on("pageerror", error => errors.push(error.message));
    page.setDefaultTimeout(timeout);
    const showSettings = async () => {
      await page.locator(".nav-list").getByRole("button", { name: "설정·진단", exact: true }).click();
      await page.getByRole("tab", { name: "연결·설정", exact: true }).click();
    };
    const selectBroker = (name) => page.getByRole("tab", { name, exact: true }).click();
    const credentialsPanel = page.locator(".live-connection-fields-disclosure");
    const telegramPanel = page.locator("#live-telegram-settings");
    const appearance = page.getByRole("button", { name: /^화면·레이아웃/ });
    const account = page.getByRole("region", { name: "사용할 계좌", exact: true });
    const pickAccount = account.getByLabel("토스에서 사용할 계좌");
    const saveAccount = account.getByRole("button", { name: "선택한 계좌 저장", exact: true });
    const showCredentials = async () => {
      if (!(await credentialsPanel.evaluate(node => node.open))) await credentialsPanel.locator("summary").first().click();
    };
    const saveCredentials = async () => {
      await showCredentials();
      await page.getByLabel(/토스증권 Client ID/).fill("fixture-id");
      await page.getByLabel(/토스증권 Client Secret/).fill("fixture-secret");
      await page.getByRole("button", { name: "연결 설정 저장", exact: true }).click();
      await page.getByText(/2개 설정을 저장했습니다/).waitFor();
    };
    await page.goto(origin);
    await showSettings();
    await selectBroker("토스증권 연결");
    if (baseline) {
      await appearance.click();
      await page.getByRole("button", { name: /^텔레그램\s/ }).click();
      await telegramPanel.getByText("연결 설정 필요", { exact: true }).waitFor();
      await page.getByRole("region", { name: "토스증권 계좌·종목 확인" }).waitFor();
    } else {
      await account.getByText("Client ID와 Secret을 먼저 저장하세요.").waitFor();
      assert.equal(await account.getByRole("button", { name: "계좌 선택", exact: true }).isDisabled(), true);
      assert.equal(await page.getByLabel("종목", { exact: true }).count(), 0);
      assert.equal(await page.getByRole("region", { name: "토스증권 계좌·종목 확인" }).count(), 0);
      assert.deepEqual(await page.locator(".ts-settings-stack > *").evaluateAll(nodes => nodes.map(node =>
        node.id || node.querySelector("h2")?.textContent?.trim())), ["appearance-settings", "live-telegram-settings", "브로커 실계좌 연결"]);
      assert.equal(await credentialsPanel.evaluate(node => node.open), false);
      await showCredentials();
      const section = page.locator("#appearance-settings");
      await appearance.focus();
      await page.keyboard.press("Enter");
      assert.equal(await appearance.getAttribute("aria-expanded"), "false");
      await page.keyboard.press("Enter");
      const edit = section.locator('[data-layout-control="editor"]');
      if (await edit.getAttribute("aria-pressed") === "true") await edit.click();
      await edit.click();
      await page.waitForFunction(() => document.documentElement.dataset.layoutMode === "edit");
      await section.getByRole("button", { name: "배치 초기화", exact: true }).click();
      await page.waitForFunction(() => !localStorage.getItem("live-trader.panelPositions.v1"));
      await edit.click();
      await page.waitForFunction(() => document.documentElement.dataset.layoutMode === "locked");
      await page.locator(".ts-layout-edit-hud").waitFor({ state: "hidden" });
      await telegramPanel.getByRole("status").getByText("연결 설정 필요", { exact: true }).waitFor();
    }
    await page.screenshot({ path: resolve(output, `settings-${width}.png`), fullPage: true });
    await credentialsPanel.scrollIntoViewIfNeeded();
    await page.screenshot({ path: resolve(output, `toss-${width}.png`) });
    if (!baseline) {
      assert.equal(requests.filter(request => request.endsWith("/api/toss/accounts")).length, 0);
      for (const broker of ["주식/ETF", "Binance", "Upbit"]) {
        await selectBroker(broker);
        assert.equal(await page.getByRole("region", { name: "사용할 계좌", exact: true }).count(), 0);
        assert.equal(await credentialsPanel.evaluate(node => node.open), false);
      }
      await selectBroker("토스증권 연결");
      await saveCredentials();
      lookupError = true;
      await account.getByRole("button", { name: "계좌 선택", exact: true }).click();
      await account.getByText("모의 토스 인증 실패").waitFor();
      lookupError = false;
      accounts = [];
      await account.getByRole("button", { name: "계좌 선택", exact: true }).click();
      await account.getByText("선택 가능한 일반 증권 계좌가 없습니다.").waitFor();
      accounts = [profiles[0]];
      await account.getByRole("button", { name: "계좌 선택", exact: true }).click();
      await pickAccount.waitFor();
      assert.equal(await pickAccount.inputValue(), "");
      assert.equal(await saveAccount.isDisabled(), true);
      await account.getByRole("button", { name: "취소", exact: true }).click();
      accounts = profiles;
      await account.getByRole("button", { name: "계좌 선택", exact: true }).click();
      await pickAccount.selectOption({ label: profiles[1].label });
      saveError = true;
      await saveAccount.click();
      await account.getByText("모의 저장 실패").waitFor();
      assert.equal(await pickAccount.inputValue(), "1");
      assert.equal(saved, "");
      saveError = false;
      await saveAccount.click();
      await account.getByText("••••2222", { exact: true }).waitFor();
      assert.equal(await page.locator("body").innerText().then(text => text.includes(profiles[1].accountSeq)), false);
      await page.reload();
      await showSettings();
      await selectBroker("토스증권 연결");
      await account.getByText("••••2222", { exact: true }).waitFor();
      await account.scrollIntoViewIfNeeded();
      await page.screenshot({ path: resolve(output, `saved-${width}.png`) });
      const prepare = async () => {
        await page.locator(".nav-list").getByRole("button", { name: "실거래 운용", exact: true }).click();
        await page.getByRole("tab", { name: "토스 현금 운용", exact: true }).click();
        const operation = page.getByRole("region", { name: "토스 현금 운용", exact: true });
        const consent = operation.getByText(/선택한 주식 전략을 이번 운용에서는 토스 계좌에 연결/);
        await operation.getByText("검증용 주식 전략").click();
        await consent.click();
        await operation.getByRole("button", { name: /자료·계좌 준비 검사/ }).click();
        await operation.getByText(/준비 유효 시간/).waitFor();
        assert.equal(await operation.getByRole("button", { name: "토스 실거래 시작", exact: true }).isDisabled(), true);
      };
      await prepare();
      await showSettings();
      await selectBroker("토스증권 연결");
      await account.getByRole("button", { name: "변경", exact: true }).click();
      await pickAccount.selectOption({ label: profiles[0].label });
      await saveAccount.click();
      await account.getByText("••••1111", { exact: true }).waitFor();
      await account.getByText(/자료·계좌 준비 검사를 다시 실행/).waitFor();
      await prepare();
      assert.equal(prepareCalls, 2);
      await showSettings();
      const check = telegramPanel.getByRole("button", { name: "연결 확인", exact: true });
      telegram = { status: "error", connected: false, detail: "모의 텔레그램 연결 오류", checkedAt };
      await check.click();
      await telegramPanel.getByRole("alert").waitFor();
      telegram = { status: "connected", connected: true, notificationsEnabled: false, checkedAt };
      await check.click();
      await telegramPanel.getByText("알림 꺼짐", { exact: true }).waitFor();
      assert.equal(await telegramPanel.locator("time").getAttribute("datetime"), checkedAt);
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1), false);
      const telegramToggle = telegramPanel.getByRole("button", { name: "텔레그램 알림", exact: true });
      await telegramToggle.click();
      await telegramPanel.getByText("연결 정상 · 알림 꺼짐", { exact: true }).waitFor();
      assert.equal(await telegramToggle.getAttribute("aria-expanded"), "false");
    }
    assert.deepEqual(forbidden, []);
    assert.deepEqual(errors, []);
    report.push({ width, height, scale, baseline, forbidden, errors, prepareCalls, requests });
    await context.close();
  }
  await writeFile(resolve(output, "settings-panel-report.json"), JSON.stringify(report, null, 2));
} finally {
  await browser.close();
}
