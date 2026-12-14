export const diagnosticBrokers = {
  kis: "한국투자증권", toss: "토스증권", upbit: "업비트",
  binance: "바이낸스 현물", "binance-futures": "바이낸스 선물",
};
export const diagnosticStatuses = { match: "일치", mismatch: "차이 발견", review: "확인 필요" };
export const diagnosticSources = { manual: "직접", automatic: "자동" };

export function diagnosticFeeValid(percent) {
  return typeof percent === "string" && (percent === "" || /^(?:0?\d{1,2}(?:\.\d{1,8})?|100(?:\.0{1,8})?)$/.test(percent));
}

const validId = id => typeof id === "string" && /^[a-f0-9]{32}$/.test(id);
const validMetadata = row => row && Object.hasOwn(diagnosticStatuses, row.status)
  && Object.hasOwn(diagnosticSources, row.source) && typeof row.created_at === "string"
  && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(row.created_at)
  && Number.isFinite(Date.parse(row.created_at));

export function diagnosticQuantity(value) {
  if (typeof value !== "string" || !/^-?\d+(?:\.\d+)?$/.test(value)) return "미확인";
  const [whole, fraction] = value.split(".");
  return whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",") + (fraction ? "." + fraction : "");
}

export function diagnosticTime(iso) {
  return new Date(iso).toLocaleString("ko-KR", { hour12: false, timeZone: "Asia/Seoul" });
}

// Keep server metadata, history IDs and unrecognized fields out of the shared file.
// The server generates only fixed Korean messages and report-local row aliases.
function shareableReport(report) {
  const { version, broker_id, created_at, source, status, warnings, restart } = report;
  const { status: restartStatus, count, issue } = restart;
  return {
    version, broker_id, created_at, source, status, warnings, fee_percent: report.fee_percent ?? null,
    order_rows: report.order_rows.map(row => ({
      reference: row.reference, side: row.side, currency: row.currency, status: row.status,
      local_state: row.local_state, broker_state: row.broker_state, cancel_status: row.cancel_status,
      requested_quantity: row.requested_quantity, filled_quantity: row.filled_quantity,
      remaining_quantity: row.remaining_quantity, requested_amount: row.requested_amount,
      filled_amount: row.filled_amount, expected_fee: row.expected_fee, actual_fee: row.actual_fee,
      fee_currency: row.fee_currency, expected_fee_currency: row.expected_fee_currency,
      fee_basis: row.fee_basis, issues: row.issues,
    })),
    balance_rows: report.balance_rows.map(row => ({
      reference: row.reference, kind: row.kind, position_side: row.position_side,
      currency: row.currency, broker_value: row.broker_value, program_value: row.program_value,
      delta: row.delta, status: row.status, issue: row.issue,
    })),
    restart: { status: restartStatus, count, issue },
  };
}

function requireValid(test) {
  if (!test) throw new Error("INVALID_ORDER_DIAGNOSTICS");
}

const message = value => typeof value === "string" && !/[\r\n@\\/]|\d{6,}/.test(value);
const messages = list => Array.isArray(list) && list.every(message);
const validResult = row => row && typeof row.status === "string" && Object.hasOwn(diagnosticStatuses, row.status)
  && (row.issue == null || message(row.issue));
const validRow = row => validResult(row) && typeof row.reference === "string" && /^[OEB]\d{3,4}$/.test(row.reference)
  && Object.entries(row).every(([key, value]) => {
    if (key === "issues") return messages(value);
    if (value == null || key === "issue") return true;
    if (key.endsWith("_currency") || key === "currency") return typeof value === "string" && /^[A-Z]{2,10}$/.test(value);
    if (/_(?:quantity|amount|fee|value)$/.test(key) || key === "delta") return diagnosticQuantity(value) !== "미확인";
    if (["side", "position_side", "broker_state", "local_state", "cancel_status", "fee_basis"].includes(key))
      return typeof value === "string" && /^[a-zA-Z_]{1,32}$/.test(value);
    return true;
  });

export function readDiagnosticResponse(data, broker, requestedId = "", creating = false) {
  requireValid(Object.hasOwn(diagnosticBrokers, broker) && data?.ok === true && Array.isArray(data.history));
  const { history, report, report_id: id } = data;
  requireValid(history.every(item => validMetadata(item) && validId(item.report_id)));
  if (report === null) {
    requireValid(!creating && !requestedId && id === null && history.length === 0);
    return { history: [], report: null, id: "" };
  }
  const entry = history.find(item => item.report_id === id);
  requireValid(entry && (!requestedId || requestedId === id) && validMetadata(report)
    && report.version === 1 && report.broker_id === broker && (!creating || report.source === "manual")
    && report.created_at === entry.created_at && report.source === entry.source && report.status === entry.status
    && (report.fee_percent == null || diagnosticFeeValid(report.fee_percent))
    && messages(report.warnings) && Array.isArray(report.order_rows) && Array.isArray(report.balance_rows)
    && report.order_rows.every(row => validRow(row) && messages(row.issues))
    && report.balance_rows.every(row => validRow(row) && ["cash", "position"].includes(row.kind))
    && validResult(report.restart)
    && Number.isSafeInteger(report.restart.count) && report.restart.count >= 0);
  return { history, report: shareableReport(report), id };
}

export async function saveDiagnosticFile(report, host = window) {
  const json = JSON.stringify(shareableReport(report), null, 2);
  const file = new Blob([json], { type: "application/json" });
  const name = "live-trader-" + report.broker_id + "-" + new Date(report.created_at).toISOString().replace(/[-:.]/g, "") + ".json";
  // The desktop WebView disables ordinary downloads. Don't enable them globally.
  if (host.pywebview) {
    if (typeof host.showSaveFilePicker === "function") {
      try {
        const handle = await host.showSaveFilePicker({
          suggestedName: name, types: [{ description: "JSON", accept: { "application/json": [".json"] } }],
        });
        const stream = await handle.createWritable();
        await stream.write(file);
        await stream.close();
        return { message: "JSON 파일을 저장했습니다." };
      } catch (error) {
        if (error?.name === "AbortError") return { message: "파일 저장을 취소했습니다." };
      }
    }
    return { message: "파일을 저장할 수 없습니다. 아래 내용을 복사해 JSON 파일로 저장하세요.", json };
  }
  const url = host.URL.createObjectURL(file);
  const link = host.document.createElement("a");
  try {
    link.href = url;
    link.download = name;
    host.document.body.appendChild(link);
    link.click();
    return { message: "브라우저에 JSON 다운로드를 요청했습니다." };
  } finally {
    link.remove();
    host.setTimeout(() => host.URL.revokeObjectURL(url), 1000);
  }
}
