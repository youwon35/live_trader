import React, { useEffect, useRef, useState } from "react";
import { Download, RefreshCw } from "lucide-react";
import { request } from "./api.js";
import {
  diagnosticBrokers, diagnosticFeeValid, diagnosticQuantity, diagnosticSources, diagnosticStatuses,
  diagnosticTime, readDiagnosticResponse, saveDiagnosticFile,
} from "./orderDiagnostics.js";
import "./OrderDiagnostics.css";

const states = {
  filled: "완전 체결", partially_filled: "부분 체결", acknowledged: "접수", dispatch_pending: "전송 확인 중",
  cancel_pending: "취소 확인 중", unknown_cancel_result: "취소 결과 불명", canceled: "취소",
  rejected: "거절", expired: "만료", missing: "기록 없음", unknown: "미확인",
};
const cancellation = { pending: "취소 대조 대기", confirmed: "취소 확인", filled: "체결 확인", unknown: "취소 결과 불명" };
const money = (amount, unit) => amount == null ? "미확인" : diagnosticQuantity(amount) + " " + (unit || "(통화 미확인)");

function Result({ status }) {
  const tone = { match: "success", mismatch: "danger", review: "warning" }[status];
  return <span className={"status-pill " + tone}>{diagnosticStatuses[status]}</span>;
}

function OrderRows({ rows }) {
  if (!rows.length) return <p>대조할 주문 기록이 없습니다.</p>;
  return <div className="od-table" role="region" aria-label="주문과 체결 대조" tabIndex={0}>
    <table aria-label="주문과 체결">
      <thead><tr>
        <th scope="col">주문 별칭</th><th scope="col">원장 / 거래처 상태</th>
        <th scope="col">요청 / 체결 / 미체결 수량</th><th scope="col">요청 / 체결 금액</th>
        <th scope="col">예상 / 실제 수수료</th><th scope="col">대조 결과</th>
      </tr></thead>
      <tbody>{rows.map(row => <tr key={row.reference}>
        <th scope="row">{row.reference}<small>{{ BUY: "매수", SELL: "매도" }[row.side] || "미확인"}</small></th>
        <td>{states[row.local_state] || "미확인"}<small>{states[row.broker_state] || "미확인"}</small>
          {cancellation[row.cancel_status] && <small>{cancellation[row.cancel_status]}</small>}</td>
        <td>{[row.requested_quantity, row.filled_quantity, row.remaining_quantity].map(diagnosticQuantity).join(" / ")}</td>
        <td>{money(row.requested_amount, row.currency)}<small>{money(row.filled_amount, row.currency)}</small></td>
        <td>{money(row.expected_fee, row.expected_fee_currency)}{row.fee_basis === "input" && " (입력률)"}
          <small>{money(row.actual_fee, row.fee_currency)}</small></td>
        <td><Result status={row.status} />{row.issues.map((message, i) => <small key={i}>{message}</small>)}</td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function BalanceRows({ rows }) {
  if (!rows.length) return <p>대조할 잔고 기록이 없습니다.</p>;
  return <div className="od-table" role="region" aria-label="잔고 대조" tabIndex={0}>
    <table aria-label="잔고와 보유 수량">
      <thead><tr>
        <th scope="col">잔고 별칭</th><th scope="col">항목</th><th scope="col">프로그램 원장</th>
        <th scope="col">거래처</th><th scope="col">차이 (원장 − 거래처)</th><th scope="col">대조 결과</th>
      </tr></thead>
      <tbody>{rows.map(row => <tr key={row.reference}>
        <th scope="row">{row.reference}</th>
        <td>{row.kind === "cash" ? "현금 · " + (row.currency || "통화 미확인")
          : "보유 수량" + ({ LONG: " · 롱", SHORT: " · 숏" }[row.position_side] || "")}</td>
        <td>{diagnosticQuantity(row.program_value)}</td><td>{diagnosticQuantity(row.broker_value)}</td>
        <td>{diagnosticQuantity(row.delta)}</td>
        <td><Result status={row.status} />{row.issue && <small>{row.issue}</small>}</td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function Report({ report }) {
  const [exporting, setExporting] = useState(false);
  const [notice, setNotice] = useState(null);
  const restart = report.restart;
  async function download() {
    setNotice(null);
    setExporting(true);
    try {
      setNotice(await saveDiagnosticFile(report));
    } catch {
      setNotice({ message: "보고서를 내보낼 수 없습니다. 파일 저장 권한을 확인하세요." });
    } finally {
      setExporting(false);
    }
  }
  return <section className="od-results" aria-label="선택한 대조 결과">
    <div className="od-summary">
      <Result status={report.status} />
      <strong>{diagnosticBrokers[report.broker_id]} · {diagnosticTime(report.created_at)} (한국 시간)</strong>
      <span>{diagnosticSources[report.source]} 저장</span>
    </div>
    {report.warnings.length > 0 && <ul>{report.warnings.map((message, i) => <li key={i}>{message}</li>)}</ul>}
    <div className="od-summary"><strong>재시작 전후 대조</strong><Result status={restart.status} />
      <span>{restart.count}건</span>{restart.issue && <span>{restart.issue}</span>}</div>
    <h4>주문과 체결 · {report.order_rows.length}건</h4>
    <p>미체결 수량에는 취소된 잔량도 포함됩니다. 별칭은 이 보고서 안에서만 유효합니다.</p>
    {report.fee_percent != null && <p>비교용 {report.fee_percent}% · 입력률 표시가 있는 예상 수수료는 체결 금액에 이 비율을 곱한 값입니다.</p>}
    <OrderRows rows={report.order_rows} />
    <h4>잔고와 보유 수량 · {report.balance_rows.length}건</h4>
    <p>잔고 수치가 같아도 계좌 명의까지 확인된 것은 아닙니다.</p>
    <BalanceRows rows={report.balance_rows} />
    <div className="od-summary">
      <button type="button" className="secondary-button" disabled={exporting} onClick={download}>
        <Download size={15} aria-hidden="true" /> 비식별 JSON 내보내기
      </button>
      <p>계좌번호와 주문번호는 제외됩니다. 공유 전 보고서 시각, 수량과 금액을 확인하세요.</p>
    </div>
    <div role="status">{notice?.message}</div>
    {notice?.json && <textarea aria-label="복사용 JSON" readOnly rows={6} onFocus={event => event.target.select()} value={notice.json} />}
  </section>;
}

export default function OrderDiagnostics() {
  const [broker, setBroker] = useState("kis");
  const [fee, setFee] = useState("");
  const [view, setView] = useState({ history: [], id: "", loading: true });
  const sequence = useRef(0);
  const saving = view.loading === "save";
  const validFee = diagnosticFeeValid(fee);
  async function load(provider, id = "", create = false) {
    const current = ++sequence.current;
    setView(prev => ({ loading: create ? "save" : "read", id, history: id ? prev.history : [] }));
    const path = "/api/order-diagnostics";
    try {
      const data = create
        ? await request(path, { method: "POST", body: { broker_id: provider, ...(fee && { fee_percent: fee }) } })
        : await request(path + "?broker_id=" + provider + (id ? "&report_id=" + id : ""));
      if (current !== sequence.current) return;
      const result = readDiagnosticResponse(data, provider, id, create);
      setView({ ...result, saved: create });
    } catch {
      if (current !== sequence.current) return;
      setView({ history: [], id: "", error: create
        ? "저장 여부를 확인할 수 없습니다. 먼저 기록을 새로고침하세요."
        : "저장 기록을 확인할 수 없습니다. 연결 상태를 확인한 뒤 새로고침하세요." });
    }
  }
  useEffect(() => {
    // Defer the first read until the disclosure mounts. Ignore older replies on navigation.
    const initial = sequence.current;
    const timer = setTimeout(() => { if (initial === sequence.current) load("kis"); }, 0);
    return () => { clearTimeout(timer); sequence.current++; };
  }, []);

  return <section className="order-diagnostics" aria-label="주문 대조 보고서">
    <p>저장된 자료만 대조합니다. 계좌 조회나 주문 전송 없이 실행되며 전체 거래 내역이나 실거래 권한은 확인하지 않습니다.</p>
    <div className="od-controls">
      <label>증권사·거래소
        <select disabled={saving} value={broker} onChange={event => {
          const next = event.target.value;
          setFee("");
          setBroker(next);
          load(next);
        }}>{Object.entries(diagnosticBrokers).map(([code, label]) => <option key={code} value={code}>{label}</option>)}</select>
      </label>
      <label className="od-history">저장 기록 (최근 20건 · 한국 시간)
        <select disabled={saving || !view.history.length} value={view.id} onChange={event => load(broker, event.target.value)}>
          {!view.history.length && <option value="">{view.loading ? "불러오는 중" : view.error ? "조회 실패" : "기록 없음"}</option>}
          {view.history.map((entry, i) => <option key={entry.report_id} value={entry.report_id}>
            {i + 1}. {diagnosticTime(entry.created_at)} · {diagnosticSources[entry.source]} · {diagnosticStatuses[entry.status]}
          </option>)}
        </select>
      </label>
      <button type="button" className="secondary-button" disabled={Boolean(view.loading)} onClick={() => load(broker)}>
        <RefreshCw size={15} aria-hidden="true" /> 기록 새로고침
      </button>
    </div>
    <div className="od-controls">
      <label>비교용 수수료율 (%)
        <input type="text" inputMode="decimal" value={fee} placeholder="선택 · 예시 0.1" disabled={saving}
          aria-invalid={!validFee} aria-describedby="diagnostic-fee-note" onChange={event => setFee(event.target.value)} />
      </label>
      <button type="button" className="secondary-button" disabled={Boolean(view.loading || view.error) || !validFee}
        onClick={() => load(broker, "", true)}>{saving ? "저장 중…" : "새로 대조하고 저장"}</button>
      <p id="diagnostic-fee-note">{validFee ? "예상 수수료가 없을 때만 사용하며 거래 설정은 바뀌지 않습니다."
        : "0~100 사이의 숫자를 소수점 아래 8자리까지 입력하세요."}</p>
    </div>
    {view.error ? <p role="alert">{view.error}</p> : <div role="status">
      {view.loading ? (saving ? "대조 결과를 저장하고 있습니다." : "저장 기록을 불러오고 있습니다.")
        : view.saved ? "새 보고서를 저장했습니다." : !view.report ? "저장된 보고서가 없습니다." : ""}
    </div>}
    {view.report && <Report key={view.id} report={view.report} />}
  </section>;
}
