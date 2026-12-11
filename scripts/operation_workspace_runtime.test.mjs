import assert from "node:assert/strict";
import test from "node:test";
import { operationAccountConflict, operationRuntimeActivity, operationRuntimeForContext, operationRuntimeProfile, operationRuntimeStopScope } from "../src/operationWorkspaceRuntime.js";

const accountId = "live-account:binance:synthetic";
const deploymentA = { id: "deployment-a", brokerId: "binance", accountId };
const deploymentB = { ...deploymentA, id: "deployment-b" };
const activeA = { profileId: "crypto", runtimeId: "runtime-a", deploymentId: deploymentA.id,
  brokerId: "binance", accountBindingId: accountId, running: true };

test("selecting a different deployment leaves the exact running stop target available", () => {
  assert.equal(operationRuntimeProfile("binance"), "crypto");
  assert.equal(operationRuntimeProfile("kis"), "stock");
  assert.equal(operationRuntimeProfile("unknown"), "");
  assert.equal(operationRuntimeForContext([activeA], deploymentA), activeA);
  assert.equal(operationRuntimeForContext([activeA], deploymentB), null);
  assert.equal(operationRuntimeForContext([activeA], { ...deploymentA, accountId: "changed" }), null);
  assert.equal(operationRuntimeForContext([activeA, { ...activeA, runtimeId: "separate-currency" }], deploymentA), null);
  assert.equal(operationRuntimeStopScope(activeA), activeA);
  assert.equal(operationRuntimeStopScope({ ...activeA, runtimeId: "" }), null);
  assert.equal(operationRuntimeStopScope({ ...activeA, running: false }), null);
});

test("same Binance account blocks another selected deployment only when both identities are known", () => {
  assert.equal(operationAccountConflict([activeA], deploymentB), activeA);
  assert.equal(operationAccountConflict([activeA], deploymentA), null);
  assert.equal(operationAccountConflict([activeA], { ...deploymentB, accountId: "another" }), null);
  assert.equal(operationAccountConflict([{ ...activeA, running: false }], deploymentB), null);
  assert.equal(operationAccountConflict([{ ...activeA, accountBindingId: "" }], deploymentB), null);
  assert.equal(operationAccountConflict([{ ...activeA, brokerId: "kis" }], { ...deploymentB, brokerId: "kis" }), null);
});

test("symbols or broker order IDs alone do not attribute orders and fills to the selection", () => {
  const runtime = { ...activeA, engine: { recentCycles: [{ cycleId: "cycle-a", decisions: [{ signal: "HOLD" }] }] },
    dispatch: { recent: [{ command_id: "owned-command" }] } };
  const partialFill = { broker_id: "binance", broker_order_id: "reused-at-broker", quantity: 1, state: "partially_filled" };
  const snapshot = {
    orders: [
      { broker_id: "binance", symbol: "BTCUSDT", order_id: "local-a", continuous_dispatch: { commandId: "owned-command" } },
      { broker_id: "binance", symbol: "BTCUSDT", order_id: "local-b", continuous_dispatch: { commandId: "other-command" } },
      { broker_id: "binance", symbol: "BTCUSDT", order_id: "local-c", runtime_scope_id: "runtime-b", continuous_dispatch: { commandId: "owned-command" } },
    ],
    execution_events: { recent: [
      { ...partialFill, order_id: "local-b" },
      { ...partialFill, order_id: "local-a", quantity: 0 },
      { ...partialFill, order_id: "local-a" },
      { ...partialFill, order_id: "local-a", broker_id: "upbit" },
      { ...partialFill },
    ] },
  };
  const activity = operationRuntimeActivity(runtime, snapshot);
  assert.deepEqual(activity.signals.map((row) => row.signal), ["HOLD"]);
  assert.deepEqual(activity.orders.map((row) => row.order_id), ["local-a"]);
  assert.deepEqual(activity.fills.map((row) => row.order_id), ["local-a"]);
  assert.deepEqual(operationRuntimeActivity(null, snapshot), { signals: [], orders: [], fills: [] });
});
