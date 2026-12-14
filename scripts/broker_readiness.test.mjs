import test from "node:test";
import assert from "node:assert/strict";
import { orderDisplay, readBrokerReport } from "../src/brokerReadiness.js";

const now = Date.parse("2026-12-15T09:30:00+09:00");
const at = ms => new Date(now + ms).toISOString();
const revision = now - 120000;
const ids = ["kis", "toss", "upbit", "binance", "binance-futures"];
const check = (status, label, observed_at = null) => ({ status, label, detail: label, observed_at });

function report() {
  return {
    ok: true, version: 1, observation_only: true, authority_granted: false,
    account_revision: revision, as_of: at(0),
    brokers: ids.map(broker_id => ({
      broker_id,
      api: check("verified", "응답 확인", at(-30000)),
      balance: check("verified", "조회 성공", at(-30000)),
      orders: check("attention", "주문별 확인"),
      unresolved: check("unknown", "미확인"),
      fills: check("unknown", "체결 기록 없음"),
      fees: check("unknown", "미확인"),
    })),
  };
}

function snapshot() {
  return {
    api_connected: true, account_configuration_revision: revision, new_entries_blocked: false,
    execution_availability: {
      schemaVersion: "live-execution-availability-v1", authorizationGranted: false,
      ordinaryContinuous: { monitorSupported: true, liveDispatchAvailable: true },
    },
    kill_switch: false, kill_switch_rearm_required: false, emergency_stop: { active: false },
    central_control: {
      halted: false, globalKill: false, scopedKills: {},
      sharedOrderHalt: { available: true, halted: false, revision: 0 },
    },
  };
}

test("five brokers retain their own evidence in display order even if the server reorders them", () => {
  const data = report();
  data.brokers[1].balance = check("unknown", "주문가능금액만 조회");
  data.brokers.reverse();
  const rows = readBrokerReport(data, revision, now);
  assert.deepEqual(rows.map(row => row.broker_id), ids);
  assert.equal(rows[1].balance.label, "주문가능금액만 조회");
  assert.equal(orderDisplay(rows[1], snapshot()).label, "조회 필요");
  assert.equal(orderDisplay(rows[0], snapshot()).label, "주문별 확인");
});

test("a report belongs to one account configuration and can never grant order authority", () => {
  assert.throws(() => readBrokerReport(report(), revision + 1, now));
  for (const expected of [undefined, null, String(revision), -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => readBrokerReport({ ...report(), account_revision: expected }, expected, now));
  }
  for (const fields of [
    { ok: 1 }, { version: "1" }, { observation_only: false }, { authority_granted: true },
    { authority_granted: undefined }, { account_revision: String(revision) },
  ]) assert.throws(() => readBrokerReport({ ...report(), ...fields }, revision, now));
  const data = report();
  data.brokers[4].orders = check("verified", "주문 가능", at(-1000));
  assert.throws(() => readBrokerReport(data, revision, now));
});

test("malformed, duplicate or missing evidence cannot produce a partial green table", () => {
  for (const change of [
    rows => rows.pop(),
    rows => { rows[4] = rows[0]; },
    rows => { rows[4].broker_id = "other"; },
    rows => { rows[1].fees = null; },
    rows => { rows[1].unresolved.status = "success"; },
    rows => { rows[0].fills.detail = {}; },
    rows => { rows[0].orders.label = " "; },
    rows => { rows[0].api.observed_at = null; },
    rows => { rows[0].balance.observed_at = ""; },
    rows => { rows[0].api.status = "unknown"; },
  ]) {
    const data = report();
    change(data.brokers);
    assert.throws(() => readBrokerReport(data, revision, now), String(change));
  }
});

test("report expires after 40 seconds, rejects clock skew, and requires timezone-aware observations", () => {
  const data = report();
  data.as_of = "2026-12-15T09:30:00+09:00";
  assert.equal(readBrokerReport(data, revision, now + 40000).length, 5);
  assert.throws(() => readBrokerReport(data, revision, now + 40001));
  assert.throws(() => readBrokerReport(data, revision, now - 1));
  for (const value of ["2026-12-15T00:29:59", "invalid", now, at(1)]) {
    assert.throws(() => readBrokerReport({ ...data, as_of: value }, revision, now));
    data.brokers[2].fills.observed_at = value;
    assert.throws(() => readBrokerReport(data, revision, now + 10));
  }
});

test("verified evidence ages out at render time without mutating the cached response", () => {
  const data = report();
  data.brokers[0].fills = check("verified", "체결 확인", at(-30000));
  data.brokers[0].fees = check("verified", "수수료 확인", at(-30000));
  data.brokers[0].unresolved = check("blocked", "미해결", at(-90000));
  const fresh = readBrokerReport(data, revision, now + 30000)[0];
  const expired = readBrokerReport(data, revision, now + 30001)[0];
  const afterExpiry = { api: "unknown", balance: "unknown", fills: "attention", fees: "attention" };
  for (const [key, status] of Object.entries(afterExpiry)) {
    assert.equal(fresh[key].status, "verified", key);
    assert.equal(expired[key].status, status, key);
    assert.equal(data.brokers[0][key].status, "verified", key);
  }
  assert.equal(expired.unresolved.status, "blocked");
  assert.equal(orderDisplay(expired, snapshot()).label, "조회 필요");
});

test("a local, global or shared emergency stop overrides the cached broker result and rearm prompt", () => {
  const row = report().brokers[0];
  row.orders = check("blocked", "기존 차단");
  for (const stop of [
    s => { s.kill_switch = true; },
    s => { s.emergency_stop.active = true; },
    s => { s.central_control.globalKill = true; },
    s => { s.central_control.halted = true; },
    s => { s.central_control.sharedOrderHalt.halted = true; },
  ]) {
    const s = snapshot();
    s.kill_switch_rearm_required = true;
    stop(s);
    const result = orderDisplay(row, s);
    assert.equal(result.status, "blocked");
    assert.equal(result.label, "긴급 정지");
  }
});

test("scope vetoes keep spot and futures separate and app-level stops affect both", () => {
  const s = snapshot();
  const [, , , spot, futures] = report().brokers;
  s.central_control.scopedKills["route:binance-futures"] = true;
  assert.equal(orderDisplay(futures, s).status, "blocked");
  assert.deepEqual(orderDisplay(spot, s), spot.orders);
  s.central_control.scopedKills = { "app:live_trader": true };
  for (const row of [spot, futures]) assert.equal(orderDisplay(row, s).status, "blocked");
});

test("entry restrictions and manual rearm veto a previous report immediately", () => {
  const row = report().brokers[0];
  const held = snapshot();
  held.execution_availability.ordinaryContinuous.liveDispatchAvailable = false;
  assert.equal(orderDisplay(row, held).label, "전송 보류");
  assert.equal(orderDisplay(row, { ...snapshot(), dry_run: true }).label, "운용 제한");
  assert.equal(orderDisplay(row, { ...snapshot(), mode: "MONITOR" }).status, "blocked");
  assert.equal(orderDisplay(row, { ...snapshot(), operator_confirmed: false }).status, "blocked");
  assert.equal(orderDisplay(row, { ...snapshot(), new_entries_blocked: true }).status, "blocked");
  assert.equal(orderDisplay(row, { ...snapshot(), kill_switch_rearm_required: true }).label, "재승인 필요");
  row.orders = check("blocked", "기존 차단");
  row.balance.status = "unknown";
  assert.deepEqual(orderDisplay(row, snapshot()), row.orders);
});

test("disconnected or unverifiable controls never reuse a favorable cached observation", () => {
  const row = report().brokers[0];
  assert.equal(orderDisplay(row, null).status, "unknown");
  for (const invalidate of [
    s => { s.api_connected = false; },
    s => { delete s.execution_availability; },
    s => { delete s.kill_switch; },
    s => { delete s.emergency_stop; },
    s => { s.kill_switch_rearm_required = null; },
    s => { s.central_control.scopedKills = []; },
    s => { s.central_control.sharedOrderHalt.revision = -1; },
    s => { s.central_control.sharedOrderHalt.revision = "1"; },
    s => { delete s.central_control; },
    s => {
      s.central_control.globalKill = s.central_control.halted = true;
      s.central_control.sharedOrderHalt = { available: false, halted: true, revision: null };
    },
  ]) {
    const s = snapshot();
    invalidate(s);
    assert.equal(orderDisplay(row, s).status, "unknown", String(invalidate));
  }
});

test("an explicit local emergency stop remains visible if the common controller is unreadable", () => {
  const s = snapshot();
  s.emergency_stop.active = true;
  s.central_control.sharedOrderHalt = { available: false, halted: true, revision: null };
  assert.equal(orderDisplay(report().brokers[0], s).label, "긴급 정지");
});
