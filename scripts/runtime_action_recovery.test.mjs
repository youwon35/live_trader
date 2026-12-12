import assert from "node:assert/strict";
import { test } from "node:test";
import { observeRuntimeAction, readRuntimeActionRecovery, readRuntimeActionResult, writeRuntimeActionRecovery } from "../src/runtimeActionRecovery.js";
import { settingActionResult } from "../src/settingActionResult.js";

const start = {
  requestId: "a2ca9fb6-277d-4f6e-b5cc-d1528ef42a2b",
  kind: "start", profileId: "stock", deploymentId: "one", strategyId: "strategy-one",
  portfolioId: "portfolio-one", mode: "MONITOR", brokerId: "kis",
  sentAt: Date.parse("2026-12-11T16:31:25.487Z"),
};

test("reload preserves the original request and exact scope without saving reply text or credentials", () => {
  let value;
  const storage = { getItem: () => value, setItem: (_key, payload) => { value = payload; } };
  assert.equal(writeRuntimeActionRecovery(storage, [{ ...start, accountNumber: "private", reason: "private" }]), true);
  assert.doesNotMatch(value, /private/);
  const recovered = readRuntimeActionRecovery(storage)[0];
  assert.equal(recovered.requestId, start.requestId);
  assert.equal(recovered.deploymentId, start.deploymentId);
  assert.equal(recovered.portfolioId, start.portfolioId);
  assert.equal(recovered.unknown, true);
  assert.equal(writeRuntimeActionRecovery(null, [start]), false);
});

test("only the original terminal receipt resolves a lost start response", () => {
  const scope = { action: "start", profileId: start.profileId, deploymentId: start.deploymentId,
    strategyId: start.strategyId, portfolioId: start.portfolioId, mode: start.mode };
  const receipt = { requestId: start.requestId, status: "SUCCEEDED", scope };
  assert.equal(readRuntimeActionResult({ ok: true, receipt }, start).ok, true);
  assert.equal(readRuntimeActionResult({ ok: true, receipt: { ...receipt, status: "IN_PROGRESS" } }, start), null);
  assert.equal(readRuntimeActionResult({ ok: true, receipt: { ...receipt, requestId: "another-request" } }, start), null);
  assert.equal(readRuntimeActionResult({ ok: true, receipt: { ...receipt, scope: { ...scope, portfolioId: "another" } } }, start), null);
});

test("an exact stop receipt can prove a stop while account cleanup remains pending", () => {
  const stop = { ...start, kind: "stop", runtimeId: "runtime-one" };
  const scope = { action: "kis-stop-and-reconcile", profileId: stop.profileId, deploymentId: stop.deploymentId, runtimeId: stop.runtimeId };
  const receipt = { requestId: stop.requestId, status: "PARTIAL", scope, result: { runtimeStopped: true } };
  assert.match(readRuntimeActionResult({ ok: true, receipt }, stop).reason, /대조/);
  assert.equal(readRuntimeActionResult({ ok: true, receipt }, stop).partial, true);
  assert.equal(readRuntimeActionResult({ ok: true, receipt }, stop).runtimeStopped, true);
  assert.equal(readRuntimeActionResult({ ok: true, receipt: { ...receipt, scope: { ...scope, runtimeId: "other" } } }, stop), null);
});

test("setting receipts distinguish saved, rejected, uncertain and cancelled requests", () => {
  assert.equal(settingActionResult({ ok: true }).status, "saved");
  assert.deepEqual(settingActionResult({ ok: false, reason: "설정 범위를 초과했습니다." }), {
    status: "rejected", label: "저장 거절", tone: "danger", detail: "설정 범위를 초과했습니다.",
  });
  assert.equal(settingActionResult({ ok: false, outcomeUnknown: true }).status, "unknown");
  assert.equal(settingActionResult({}).status, "unknown");
  assert.equal(settingActionResult({ ok: false, cancelled: true }), null);
});

test("snapshot evidence distinguishes a current matching scope from an unrelated or old runtime", () => {
  const running = { profileId: "stock", deploymentId: "one", brokerId: "kis", running: true, phase: "RUNNING", mode: "MONITOR" };
  const snapshot = (fields) => ({ continuous_runtime: { runtimes: { "runtime-one": { ...running, ...fields } } } });
  assert.equal(observeRuntimeAction(snapshot({ startedAt: "2026-12-11T16:31:24Z" }), start), null);
  assert.equal(observeRuntimeAction(snapshot({ startedAt: "2026-12-11T16:31:25Z", deploymentId: "another" }), start), null);
  assert.match(observeRuntimeAction(snapshot({ startedAt: "2026-12-11T16:31:25Z" }), start), /실행 중/);
});
