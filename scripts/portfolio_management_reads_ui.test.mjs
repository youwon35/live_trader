import assert from "node:assert/strict";
import { createRequire } from "node:module";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { buildSync } from "esbuild";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";

const { outputFiles } = buildSync({
  entryPoints: [fileURLToPath(new URL("../src/PortfolioManagementReads.jsx", import.meta.url))],
  bundle: true, write: false, platform: "node", format: "cjs", external: ["react"],
});
const component = { exports: {} };
new Function("require", "module", "exports", outputFiles[0].text)(createRequire(import.meta.url), component, component.exports);

test("account panel distinguishes exact amounts, unknown identity and signed instrument exposure", () => {
  const view = {
    accounts: [
      { broker: "binance", status: "VERIFIED", bindingRevision: 2,
        wallets: [{ status: "VERIFIED", wallet: "SPOT", currency: "USDT", unitScale: 2,
          assignedUnits: "123405", remainingUnits: "4000" }] },
      { broker: "binance-futures", status: "UNKNOWN", wallets: [] },
    ],
    instruments: [
      { broker: "kis", symbol: "SOXS", instrumentExposure: { status: "VERIFIED", route: { marketType: "etf", provider: "kis-ams" },
        positionDirection: "LONG", exposureMultiplier: "-3", resetPeriod: "TRADING_DAY" } },
      { broker: "binance-futures", symbol: "BTCUSDT", instrumentExposure: { status: "VERIFIED",
        route: { marketType: "usdm-perpetual", provider: "binance" }, positionDirection: "SHORT", exposureMultiplier: "-1" } },
    ],
  };
  const html = renderToStaticMarkup(React.createElement(component.exports.default, { view }));
  assert.match(html, /배정 1,234\.05 · 한도 잔여 40/);
  assert.match(html, /공용 계좌 미확인/);
  assert.match(html, /롱 · 기초자산 노출 -3배 · 일일 재설정/);
  assert.match(html, /USD-M 무기한 선물/);
  assert.match(html, /숏 · 기초자산 노출 -1배/);
  assert.doesNotMatch(html, /<button|<input/);
});
