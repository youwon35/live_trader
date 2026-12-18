import assert from "node:assert/strict";
import test from "node:test";
import { createNotificationState, markNotificationEventsRead, notificationView } from "../../../packages/design/notification-state.js";
import { applyLiveNotificationSnapshot, recordLiveStartResult } from "../src/liveNotificationState.js";

const baseTime = Date.parse("2026-12-09T11:00:00Z");
const at = sec => new Date(baseTime + sec * 1000).toISOString();
const order = (orderId, state = "unknown", sec = 0) => ({
  order_id: orderId, broker_id: "binance", state,
  queue_state: state === "unknown" ? "reconcile_required" : "completed", updated_at: at(sec), dry_run: false,
});
const frame = (sec, extra = {}) => ({
  api_connected: true, kill_switch: false, new_entries_blocked: false, central_control: { halted: false },
  order_queue: { total: 0 }, orders: [],
  watchdog: { last_run: at(sec), checks: [], check_count: 0 },
  reconciliation: { summary: { account_count: 0, error_count: 0 }, accounts: [], positions: [], errors: [] },
  live_governance: { integrity: { valid: true } }, incidents: [],
  notification_observation: { observed_at: at(sec), account_scopes: { binance: "opaque-binance-account" } },
  ...extra,
});
const feed = (state, sec, snapshot, context = {}) => applyLiveNotificationSnapshot(state, frame(sec, snapshot), {
  now: baseTime + sec * 1000, ...context,
});

test("runtime integrity uses ok, and stale or conflicting results cannot clear pending cancellation", () => {
  const incident = { code: "KILL_CANCEL_INCOMPLETE", scopeId: "global", openedAt: at(1), state: "OPEN" };
  const report = (integrity, resolved = false) => ({
    live_governance: { integrity },
    incidents: [resolved ? { ...incident, state: "RESOLVED",
      latestEvent: { actor: "live_trader.runtime", occurredAt: at(2) } } : incident],
  });
  for (const valid of [{ ok: true }, { valid: true }]) {
    let state = feed(createNotificationState(), 1, report(valid));
    assert.equal(notificationView(state).currentCount, 1);
    for (const [n, invalid] of [{ ok: false }, {}, { valid: true, ok: false }, { ok: true, valid: false }].entries()) {
      state = feed(state, 2 + n, report(invalid, true));
      assert.equal(notificationView(state).currentCount, 1);
    }
    state = feed(state, 6, report(valid, true));
    assert.equal(notificationView(state).currentCount, 0);
  }
});

test("readiness and Watchdog roll-ups do not create extra problems or flag idle broker settings", () => {
  const snapshot = {
    summary: { blocker_count: 4, warning_count: 8 },
    readiness: [{ label: "브로커 API 키", status: "fail" }],
    final_preflight: [{ label: "필수 운영 체크리스트", status: "fail" }],
    watchdog: { critical_count: 3, check_count: 1, checks: [{ label: "포지션·계좌 대조", status: "fail" }] },
    brokers: [{ broker_id: "kis", order_ready: false, missing_env: ["KIS_APP_KEY"] }],
  };
  assert.equal(notificationView(feed(createNotificationState(), 1, snapshot)).currentCount, 0);
});

test("separate unknown orders are uncapped; reads, stale transport and missing rows do not resolve", () => {
  const orders = Array.from({ length: 21 }, (_, i) => order(`synthetic-${i}`));
  let state = feed(createNotificationState(), 1, { orders, order_queue: { total: 21 } });
  assert.equal(notificationView(state).currentCount, 21);
  state = markNotificationEventsRead(state, [notificationView(state).events[0].id]);
  assert.equal(notificationView(state).currentCount, 21);
  for (let seq = 2; seq < 102; seq++) state = feed(state, seq, { orders, order_queue: { total: 21 } });
  assert.equal(notificationView(state).unreadCount, 20);
  state = feed(state, 102, { api_connected: false }, { connectionFailed: true });
  assert.equal(notificationView(state).currentCount, 22);
  assert.equal(notificationView(state).issues.some(item => item.freshness === "unavailable"), true);
  state = feed(state, 103, { orders: [order("synthetic-0", "filled", 103)], order_queue: { total: 21 } });
  assert.equal(notificationView(state).currentCount, 21);
  state = feed(state, 104, { orders: [order("synthetic-0", "filled", 104), ...orders.slice(1)], order_queue: { total: 21 } });
  assert.equal(notificationView(state).currentCount, 20);
  assert.equal(notificationView(state).events.filter(item => item.kind === "resolved").length, 2);
});

test("active account mismatch uses the source clock and scope; another credential cannot resolve it", () => {
  const reconcile = (status, observed, extra = {}) => ({
    summary: { account_count: 1, error_count: 0, last_run: at(120) },
    errors: [], positions: [],
    accounts: [{ account: "never-store-raw-account-341234567", broker_id: "binance", currency: "USDT", status,
      observed_at: at(observed), account_observation_fresh: true, observation_max_age_seconds: 60, lookup_status: "success", ...extra }],
  });
  const active = { active_brokers: ["binance"], checks: [{ label: "포지션·계좌 대조", status: "fail" }], check_count: 1 };
  let state = feed(createNotificationState(), 1, { watchdog: active, reconciliation: reconcile("mismatch", 0) });
  const issue = notificationView(state).issues[0];
  assert.equal(notificationView(state).currentCount, 1);
  assert.equal(issue.observedAt, at(0));
  assert.doesNotMatch(JSON.stringify(state), /341234567|never-store-raw-account/);
  state = feed(state, 2, { watchdog: active, reconciliation: reconcile("pass", 2),
    notification_observation: { observed_at: at(2), account_scopes: { binance: "another-account" } } });
  assert.equal(notificationView(state).currentCount, 1);
  state = feed(state, 3, { watchdog: active, reconciliation: reconcile("pass", 1, { lookup_status: "stale" }) });
  assert.equal(notificationView(state).currentCount, 1);
  state = feed(state, 4, { watchdog: active, reconciliation: reconcile("pass", 4) });
  assert.equal(notificationView(state).currentCount, 0);
});

test("account read failures stay independent of order state and fill history remains deduplicated", () => {
  const recent = [{ event_id: "known-fill", broker_id: "binance", occurred_at: at(0), state: "filled", quantity: 2 },
    { event_id: "not-a-fill", broker_id: "binance", occurred_at: at(0), state: "submitted", quantity: 2 }];
  let state = feed(createNotificationState(), 1, { orders: [order("ord-real")], order_queue: { total: 1 }, execution_events: { recent } },
    { accountRefreshFailed: true });
  assert.equal(notificationView(state).currentCount, 2);
  state = feed(state, 2, { orders: [order("ord-real")], order_queue: { total: 1 }, execution_events: { recent } },
    { accountRefreshConfirmedAt: at(2) });
  assert.equal(notificationView(state).currentCount, 1);
  assert.equal(notificationView(state).events.filter(item => item.kind === "fill").length, 1);
  assert.equal(notificationView(state).events.some(item => item.id.includes("not-a-fill")), false);
});

test("explicit failed start becomes current; only a matching running deployment establishes recovery", () => {
  const deployment = { id: "strategy-a", mode: "SMALL_LIVE", brokerId: "binance" };
  const initial = createNotificationState();
  assert.equal(recordLiveStartResult(initial, { ok: false, cancelled: true }, deployment, baseTime), initial);
  let state = recordLiveStartResult(initial, { ok: false }, deployment, baseTime);
  assert.equal(notificationView(state).currentCount, 1);
  state = feed(state, 1, { continuous_runtime: { runtimes: {
    r: { running: true, deploymentId: "strategy-b", mode: "SMALL_LIVE", brokerId: "binance" },
  } } });
  assert.equal(notificationView(state).currentCount, 1);
  state = feed(state, 2, { continuous_runtime: { runtimes: {
    r: { running: true, deploymentId: "strategy-a", mode: "SMALL_LIVE", brokerId: "binance" },
  } } });
  assert.equal(notificationView(state).currentCount, 0);
});
