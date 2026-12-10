
import React, { useRef, useState } from "react";
import { planDataMaintenance, readDataMaintenance, runDataMaintenance } from "./api";

const scopeOptions = [
  ["monitor-trial-reports", "로컬 연결 시험 결과"],
  ["diagnostics-display-history", "화면 표시용 진단 이력"],
  ["operational-observations", "시세·계좌 조회와 주문 대조"],
  ["shared-strategies", "공유 전략·포트폴리오"],
];

export default function DataMaintenancePanel() {
  const [scope, setScope] = useState("");
  const [plan, setPlan] = useState(null);
  const [receipt, setReceipt] = useState(null);
  const [confirmation, setConfirmation] = useState(false);
  const [operationId, setOperationId] = useState(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);

  async function checkOperation(id) {
    if (inFlight.current) return;
    inFlight.current = true;
    setBusy(true);
    setError("");
    try {
      const status = await readDataMaintenance(id);
      if (status.phase !== "ready") setReceipt(status);
      if (status.phase === "partial" || status.phase === "complete") setOperationId(null);
    } catch (error) {
      setError(error.message);
      if (error.code === "UNKNOWN_OPERATION") {
        setOperationId(null);
        setConfirmation(false);
        setPlan(null);
      }
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  async function preview() {
    if (!scope || inFlight.current || operationId) return;
    inFlight.current = true;
    setBusy(true);
    setPlan(null);
    setReceipt(null);
    setConfirmation(false);
    setError("");
    try {
      setPlan(await planDataMaintenance(scope));
    } catch (error) {
      setError(error.message);
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  async function execute() {
    if (inFlight.current || operationId || !plan || !confirmation || plan.inventory.blockers.length) return;
    const id = crypto.randomUUID();
    inFlight.current = true;
    setBusy(true);
    setOperationId(id);
    setError("");
    try {
      const result = await runDataMaintenance({ scope, planId: plan.planId, operationId: id, confirmation: "영구 삭제" });
      setReceipt(result);
      setPlan(null);
      setConfirmation(false);
      if (result.phase !== "running") setOperationId(null);
    } catch (error) {
      setError(error.message);
      if (["PLAN_CHANGED", "PLAN_BLOCKED", "WORKSPACE_BUSY"].includes(error.code)) {
        setOperationId(null);
        setPlan(null);
        setConfirmation(false);
      }
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  const counts = receipt?.result ?? receipt?.counts;
  return (
    <details className="ts-disclosure" onToggle={(event) => {
      if (event.currentTarget.open) checkOperation(operationId);
    }}>
      <summary className="ts-disclosure-summary"><strong>데이터 정리·초기화</strong></summary>
      <div className="ts-disclosure-body">
        <label>
          정리할 자료
          <select value={scope} disabled={busy || Boolean(operationId)} onChange={(event) => {
            setScope(event.target.value);
            setPlan(null);
            setReceipt(null);
            setConfirmation(false);
            setError("");
          }}>
            <option value="">범위 선택</option>
            {scopeOptions.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
          </select>
        </label>
        <button type="button" className="ghost-button" disabled={!scope || busy || Boolean(operationId)} onClick={preview}>삭제 범위 미리보기</button>
        {error && <p role="alert">{error}</p>}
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
        {(operationId || receipt?.phase === "running") && <button type="button" className="ghost-button"
          disabled={busy} onClick={() => checkOperation(operationId ?? receipt.operationId)}>같은 초기화 요청의 상태 확인</button>}
        {receipt && <section role="status" aria-label="초기화 결과">
          <p>{receipt.phase === "complete" ? (receipt.scope === "diagnostics-display-history" ? "진단 표시 기록 초기화 완료" : "시험 결과 초기화 완료") : receipt.phase === "partial" ? "남은 자료를 다시 미리보세요." : "초기화 진행 중"} · 자료 세대 {receipt.generation}</p>
          {counts && <p>삭제 {counts.deleted ?? "확인 필요"}개 · 남은 파일 {counts.remaining ?? "확인 필요"}개 · 실패 {counts.failed ?? "확인 필요"}건</p>}
          {counts?.failureReasons?.length > 0 && <ul>{counts.failureReasons.map(({ file, reason }) => <li key={file}>{file} · {reason}</li>)}</ul>}
        </section>}
      </div>
    </details>
  );
}

