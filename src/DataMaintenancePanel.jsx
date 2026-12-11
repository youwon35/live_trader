
import React, { useEffect, useRef, useState } from "react";
import { planDataMaintenance, readDataMaintenance, runDataMaintenance } from "./api";

const scopeOptions = [
  ["monitor-trial-reports", "로컬 연결 시험 결과"],
  ["diagnostics-display-history", "화면 표시용 진단 이력"],
  ["operational-observations", "시세·계좌 조회와 주문 대조"],
  ["shared-strategies", "공유 전략·포트폴리오"],
];

const scopeLabel = Object.fromEntries(scopeOptions);
const preExecutionRejections = ["PLAN_CHANGED", "PLAN_BLOCKED", "WORKSPACE_BUSY"];

function isMaintenanceConflict(error, codes) {
  return error?.code === "HTTP" && error.status === 409 && codes.includes(error.reasonCode);
}

function verifyMaintenanceStatus(value, id, allowReady = false) {
  const validPhase = ["running", "partial", "complete"].includes(value?.phase);
  if (value?.ok === true && ((validPhase && value.operationId && (!id || id === value.operationId))
    || (allowReady && !id && value.phase === "ready"))) return value;
  throw new Error("초기화 결과 응답을 확인할 수 없습니다. 같은 요청의 결과를 다시 확인하세요.");
}

export function useDataMaintenance() {
  const [scope, setScope] = useState("");
  const [plan, setPlan] = useState(null);
  const [receipt, setReceipt] = useState(null);
  const [confirmation, setConfirmation] = useState(false);
  const [operationId, setOperationId] = useState(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [completionCount, setCompletionCount] = useState(0);
  const inFlight = useRef(false);

  async function checkOperation(id) {
    if (inFlight.current) return;
    inFlight.current = true;
    setBusy(true);
    setError("");
    try {
      const status = verifyMaintenanceStatus(await readDataMaintenance(id), id, true);
      if (status.phase !== "ready") setReceipt(status);
      if (scopeLabel[status.scope] && (status.phase === "running" || status.phase === "partial" || !scope)) setScope(status.scope);
      if (status.phase === "running" && status.operationId) setOperationId(status.operationId);
      if (status.phase === "partial" || status.phase === "complete") setOperationId(null);
      if (status.phase === "complete" && id && id === operationId) setCompletionCount(count => count + 1);
    } catch (error) {
      if (id && id === (operationId ?? receipt?.operationId) && isMaintenanceConflict(error, ["UNKNOWN_OPERATION"])) {
        setError(`이 요청의 작업 기록이 없습니다. ${error.message} 삭제 범위를 다시 미리보세요.`);
        setOperationId(null);
        setReceipt(null);
        setConfirmation(false);
        setPlan(null);
      } else {
        setError(error.message);
      }
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  async function preview(selectedScope = scope) {
    if (!selectedScope || inFlight.current || operationId) return;
    inFlight.current = true;
    setBusy(true);
    setScope(selectedScope);
    setPlan(null);
    setReceipt(null);
    setConfirmation(false);
    setError("");
    try {
      setPlan(await planDataMaintenance(selectedScope));
    } catch (error) {
      setError(error.message);
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  async function execute() {
    if (inFlight.current || operationId || !plan || !confirmation || !plan.inventory.canExecute || plan.inventory.blockers.length) return;
    const id = crypto.randomUUID();
    inFlight.current = true;
    setBusy(true);
    setOperationId(id);
    setPlan(null);
    setConfirmation(false);
    setError("");
    try {
      const result = verifyMaintenanceStatus(
        await runDataMaintenance({ scope, planId: plan.planId, operationId: id, confirmation: "영구 삭제" }), id,
      );
      setReceipt(result);
      if (result.phase === "partial" || result.phase === "complete") setOperationId(null);
      if (result.phase === "complete") setCompletionCount(count => count + 1);
    } catch (error) {
      if (isMaintenanceConflict(error, preExecutionRejections)) {
        setOperationId(null);
        setError(`${error.message} 삭제 범위를 다시 미리보세요.`);
      } else {
        setError(error.message);
      }
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  function chooseScope(value) {
    setScope(value);
    setPlan(null);
    setReceipt(null);
    setConfirmation(false);
    setError("");
  }
  return { scope, plan, receipt, confirmation, operationId, error, busy, completionCount, checkOperation, preview, execute, chooseScope, setConfirmation };
}

export default function DataMaintenancePanel({ maintenance }) {
  const { scope, plan, receipt, confirmation, operationId, error, busy, completionCount, checkOperation, preview, execute, chooseScope, setConfirmation } = maintenance;
  const disclosure = useRef(null);
  const counts = receipt?.result ?? receipt?.counts;
  const pending = operationId || receipt?.phase === "running";
  const partial = receipt?.phase === "partial";
  const status = pending ? receipt?.phase === "running" ? "초기화 진행 중" : "같은 요청의 결과 확인 필요"
    : partial ? "초기화 일부 완료" : receipt?.phase === "complete" ? "초기화 완료" : error ? "초기화 상태 확인 필요" : "";
  const summary = [scopeLabel[receipt?.scope || scope], status,
    partial && counts?.remaining != null ? `남은 파일 ${counts.remaining}개` : "",
    partial && counts?.failed != null ? `실패 ${counts.failed}건` : "",
  ].filter(Boolean).join(" · ");
  useEffect(() => {
    if (completionCount && disclosure.current) disclosure.current.open = false;
  }, [completionCount]);
  return <section className="data-maintenance-panel" aria-label="데이터 정리 작업 상태">
    <details ref={disclosure} className="ts-disclosure" onToggle={(event) => {
      if (event.currentTarget.open && !plan) checkOperation(operationId ?? receipt?.operationId);
    }}>
      <summary className="ts-disclosure-summary"><strong>데이터 정리·초기화</strong>{summary && <span> · {summary}</span>}</summary>
      <div className="ts-disclosure-body">
        <label>
          정리할 자료
          <select value={scope} disabled={busy || Boolean(pending)} onChange={(event) => chooseScope(event.target.value)}>
            <option value="">범위 선택</option>
            {scopeOptions.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
          </select>
        </label>
        <button type="button" className="ghost-button" disabled={!scope || busy || Boolean(pending)} onClick={() => preview()}>삭제 범위 미리보기</button>
        {plan && <section aria-label="삭제 범위">
          <p>파일 {plan.inventory.fileCount.toLocaleString("ko-KR")}개 · {plan.inventory.bytes.toLocaleString("ko-KR")}바이트 · 자료 세대 {plan.generation}</p>
          <ul>{plan.inventory.locations.map(({ path, category }) => <li key={path}>{category} · <code>{path}</code></li>)}</ul>
          <p>유지할 자료 · {plan.inventory.preserved.map(({ category }) => category).join(" · ")}</p>
          {plan.inventory.blockers.length > 0 && <ul role="alert">{plan.inventory.blockers.map(message => <li key={message}>{message}</li>)}</ul>}
          {plan.inventory.canExecute && !plan.inventory.blockers.length && <>
            <label><input type="checkbox" checked={confirmation} disabled={busy || Boolean(operationId)}
              onChange={(event) => setConfirmation(event.target.checked)} /> {plan.scope === "diagnostics-display-history" ? "백업 없이 화면 표시용 진단 이력을 영구 삭제합니다."
              : "백업 없이 종료된 로컬 연결 시험 결과를 영구 삭제합니다."}</label>
            <button type="button" className="danger-button" disabled={!confirmation || busy || Boolean(operationId)} onClick={execute}>선택 자료 영구 삭제</button>
          </>}
        </section>}
        {receipt && <section role="status" aria-label="초기화 결과">
          <p>{receipt.phase === "complete" ? (receipt.scope === "diagnostics-display-history" ? "진단 표시 기록 초기화 완료" : "시험 결과 초기화 완료") : receipt.phase === "partial" ? "남은 자료를 다시 미리보세요." : "초기화 진행 중"} · 자료 세대 {receipt.generation}</p>
          {counts && <p>삭제 {counts.deleted ?? "확인 필요"}개 · 남은 파일 {counts.remaining ?? "확인 필요"}개 · 실패 {counts.failed ?? "확인 필요"}건</p>}
          {receipt.error && <p>{receipt.error}</p>}
          {counts?.failureReasons?.length > 0 && <ul>{counts.failureReasons.map(({ file, reason }) => <li key={file}>{file} · {reason}</li>)}</ul>}
        </section>}
      </div>
    </details>
    {(pending || partial || error) && <div className="ts-text-region">
      {error && <p role="alert">{error}</p>}
      {pending && <button type="button" className="ghost-button" disabled={busy}
        onClick={() => checkOperation(operationId ?? receipt?.operationId)}>같은 초기화 요청의 상태 확인</button>}
      {!pending && partial && <button type="button" className="ghost-button" disabled={busy || !scopeLabel[receipt.scope]}
        onClick={() => { if (disclosure.current) disclosure.current.open = true; preview(receipt.scope); }}>남은 자료 미리보기</button>}
      {!pending && !partial && error && <button type="button" className="ghost-button" disabled={busy}
        onClick={() => checkOperation()}>초기화 상태 다시 확인</button>}
    </div>}
  </section>;
}

