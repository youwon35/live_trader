import test from "node:test";
import assert from "node:assert/strict";
import { verificationPath, readHistoryPage, stages } from "../src/verificationHistory.js";

const at = "2026-12-15T00:00:00+00:00";
const alias = "c271cf9ed901";
function sample() {
  const row = {
    seq: 10, order_ref: alias, reference: "O0002", kind: "ordinary", side: "buy",
    created_at: at, ordered_at: null, source: "automatic",
    ...Object.fromEntries(Object.keys(stages).map(key => [key, { status: "unknown", label: "미확인", detail: "자료 없음" }])),
  };
  return { version: 1, ok: true, broker_id: "kis", observation_only: true, authority_granted: false,
    account_revision: 7, next_before: 10, entries: [row] };
}
const parse = (data, before = null, ref = null) => readHistoryPage(data, "kis", 7, before, ref);

test("query includes only broker, validated cursor and anonymous order ref", () => {
  assert.equal(verificationPath("binance-futures", null, null), "/api/verification-history?broker_id=binance-futures");
  assert.equal(verificationPath("kis", 11, alias), "/api/verification-history?broker_id=kis&before=11&order_ref=" + alias);
  for (const args of [["other", null, null], ["kis", "12", null], ["kis", 0, null], ["kis", null, "raw&token=x"]]) {
    assert.throws(() => verificationPath(...args));
  }
});

test("legacy unknown order time and a known save time can coexist", () => {
  const data = sample();
  assert.equal(parse(data, 11, alias).entries[0].ordered_at, null);
  assert.deepEqual(parse({ ...data, entries: [], next_before: null }).entries, []);
});

test("cross-account, cross-order, unexpected authority and broken pages fail closed", () => {
  const data = sample();
  for (const change of [
    { version: 2 }, { ok: false }, { authority_granted: true }, { observation_only: false },
    { account_revision: "7" }, { account_revision: 6 }, { broker_id: "toss" }, { entries: [] },
    { next_before: 9 }, { entries: [data.entries[0], data.entries[0]] },
  ]) assert.throws(() => parse({ ...data, ...change }));
  assert.throws(() => parse(data, 10));
  assert.throws(() => parse(data, null, "0123456789ab"));
});

test("never infer final posting, broker balance application or a linked sale from a buy", () => {
  for (const key of ["settlement", "balance", "sale"]) {
    const data = sample();
    data.entries[0][key].status = "verified";
    assert.throws(() => parse(data));
  }
  const sell = sample();
  sell.entries[0].side = "sell";
  sell.entries[0].sale.status = "verified";
  sell.entries[0].fill.status = "verified";
  sell.entries[0].acceptance.status = "verified";
  assert.equal(parse(sell).entries[0].sale.status, "verified");
});

test("corrupt aliases, timestamps, stages and row identities cannot be displayed as history", () => {
  for (const change of [
    { seq: 1.1 }, { reference: "external-order" }, { order_ref: 123456789012 }, { side: "BUY" },
    { kind: "fake" }, { source: "live" }, { created_at: "12:30" }, { ordered_at: "unknown" },
    { acceptance: null }, { fee: { status: "success", label: "확인", detail: "확인" } },
  ]) {
    const data = sample();
    Object.assign(data.entries[0], change);
    assert.throws(() => parse(data));
  }
});
