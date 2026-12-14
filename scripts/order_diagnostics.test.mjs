import test from "node:test";
import assert from "node:assert/strict";
import { diagnosticQuantity, diagnosticFeeValid, readDiagnosticResponse, saveDiagnosticFile } from "../src/orderDiagnostics.js";
import { fixture } from "./order_diagnostics_fixture.mjs";

test("diagnostics keep decimal strings exact and distinguish zero from missing values", () => {
  assert.equal(diagnosticQuantity("9007199254740993.00000001"), "9,007,199,254,740,993.00000001");
  assert.equal(diagnosticQuantity("-1000.00"), "-1,000.00");
  assert.equal(diagnosticQuantity("0"), "0");
  for (const value of [null, "", "NaN", "1e9", undefined]) assert.equal(diagnosticQuantity(value), "미확인");
});

test("the optional diagnostic fee is a percentage, bounded to eight fractional digits", () => {
  for (const value of ["", "0", "0.1", "1", "100", "100.00000000", "0.00000001"]) assert.equal(diagnosticFeeValid(value), true);
  for (const value of [" ", "-1", "1e-2", "0.000000001", "100.00000001", "101", "1%"]) assert.equal(diagnosticFeeValid(value), false);
});

test("historical responses must match the selected report, provider and metadata", () => {
  assert.throws(() => readDiagnosticResponse(fixture(), "toss"));
  assert.throws(() => readDiagnosticResponse(fixture(), "kis", "b".repeat(32)));
  assert.throws(() => readDiagnosticResponse(fixture(), "kis", "", true));
  for (const change of [
    value => { value.report.version = 2; },
    value => { value.history[0].source = "manual"; },
    value => { value.history[0].status = "match"; },
    value => { value.report.order_rows[0].reference = "real-identifier"; },
    value => { value.report.order_rows[0].actual_fee = { account: "SECRET" }; },
    value => { value.report.balance_rows[0].issue = "1234567890"; },
    value => { value.report.restart.issue = { account: "SECRET" }; },
    value => { value.report.fee_percent = 0.1; },
    value => { value.report.restart.status = "invalid"; },
  ]) {
    const value = fixture();
    change(value);
    assert.throws(() => readDiagnosticResponse(value, "kis"));
  }
  const empty = { ok: true, report_id: null, history: [], report: null };
  assert.equal(readDiagnosticResponse(empty, "kis").report, null);
  assert.throws(() => readDiagnosticResponse(empty, "kis", "", true));
});

test("the JSON projection excludes lookup IDs, unknown fields and account data at every level", async () => {
  const response = fixture("c".repeat(32));
  response.report.balance_rows[0].owner = "SECRET_OWNER";
  response.report.restart.baseline = "SECRET_BASELINE";
  const { json } = await saveDiagnosticFile(response.report, { pywebview: {} });
  assert.doesNotMatch(json, /SECRET|report_id|history/);
  const data = JSON.parse(json);
  assert.deepEqual(data, readDiagnosticResponse(response, "kis", "", true).report);
  assert.equal(data.order_rows[0].filled_amount, "9999.99");
  assert.equal(data.order_rows[0].fee_basis, "input");
});

test("canceling the desktop save picker never retries or exposes a copy field", async () => {
  const host = { pywebview: {}, showSaveFilePicker: async () => { throw new DOMException("Canceled", "AbortError"); } };
  const result = await saveDiagnosticFile(fixture().report, host);
  assert.match(result.message, /취소/);
  assert.equal(result.json, undefined);
});
