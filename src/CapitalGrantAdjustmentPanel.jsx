import * as React from "react";
import { createOperationPreviewTable } from "../../../packages/design/operation-preview.js";
import "../../../packages/design/operation-preview.css";
import {
  applyPortfolioCapitalChange, isApiConnectionFailure, isApiRequestTimeout,
  listPortfolioCapitalGrants, previewPortfolioCapitalChange,
} from "./api.js";

const PreviewTable = createOperationPreviewTable(React);
const labels = { INCREASE: "증액", RECALL: "일부 회수", CLOSE: "종료", TRANSFER: "배정 간 이전" };
const emptyDraft = { event: "INCREASE", sourceId: "", sourceQuote: "", destinationId: "", destinationQuote: "" };

function validQuote(value) {
  return /^\d{1,11}(\.\d{1,8})?$/.test(value);
}

function grantLabel(grant) {
  return grant.mandateId?.startsWith("live-deployment:") ? grant.mandateId.slice("live-deployment:".length) : grant.mandateId;
}

function failureMessage(reason) {
  const messages = {
    CAPITAL_BINANCE_SPOT_CREDENTIALS_REQUIRED: "설정에서 Binance 현물 연결을 확인하세요.",
    CAPITAL_BINANCE_SPOT_UID_UNAVAILABLE: "공용 원장에 연결할 Binance 현물 계좌를 확인하지 못했습니다.",
    CAPITAL_BINANCE_SPOT_READ_UNVERIFIED: "공식 Binance 현물 조회 경로를 확인하지 못했습니다.",
    CAPITAL_LIMIT_EXCEEDED: "현재 확인한 가용 USDT 또는 공용 자본 한도를 초과합니다.",
    CAPITAL_STILL_COMMITTED: "대조되지 않은 주문 또는 보유 책임이 남아 있습니다.",
    CAPITAL_REVIEW_UNRECONCILED_ORDERS: "이 계좌에 대조되지 않은 주문 책임이 남아 있습니다.",
    CAPITAL_REVIEW_FLAT_WALLET_REQUIRED: "회수·종료·이전 전에 현물 지갑의 보유와 잠금 상태가 확인되어야 합니다.",
    CAPITAL_REVIEW_OPEN_ORDERS_UNVERIFIED: "계좌 전체의 미결 주문이 비어 있음을 확인하지 못했습니다.",
    CAPITAL_REVIEW_GRANT_HAD_ORDER_EXPOSURE: "실제 주문에 사용된 배정은 이 화면에서 회수·종료·이전할 수 없습니다.",
    CAPITAL_REVIEW_EXPIRED: "검토가 만료됐습니다. 배정 변경을 다시 검증하세요.",
    CAPITAL_REVIEW_LOCAL_CONFIG_CHANGED: "저장된 설정 또는 검토가 바뀌었습니다. 배정 변경을 다시 검증하세요.",
    CAPITAL_BINDING_CREDENTIAL_CHANGED: "계좌 연결이 변경됐습니다. 현재 배정을 다시 불러오세요.",
    CAPITAL_GRANT_REVISION_CHANGED: "현재 배정이 변경됐습니다. 배정을 다시 불러오세요.",
    CAPITAL_BINANCE_FUNCTIONAL_AUTHORITY_OPEN: "Binance 기능시험 권한이 열려 있어 배정을 변경할 수 없습니다.",
    TRUSTED_APP_SESSION_UNAVAILABLE: "Live Trader 네이티브 창에서 변경을 확인하세요.",
    "trusted-app-session-required": "Live Trader 네이티브 창에서 변경을 확인하세요.",
  };
  if (Object.hasOwn(messages, reason)) return messages[reason];
  if (typeof reason === "string" && /^CAPITAL_[A-Z0-9_]{1,70}$/.test(reason)) {
    return `검증 조건을 충족하지 못했습니다. (${reason})`;
  }
  return "지금은 자본 배정 상태를 확인할 수 없습니다. 현재 배정을 다시 불러오세요.";
}

export default function CapitalGrantAdjustmentPanel() {
  const [overview, setOverview] = React.useState(null);
  const [draft, setDraft] = React.useState(emptyDraft);
  const [review, setReview] = React.useState(null);
  const [result, setResult] = React.useState(null);
  const [error, setError] = React.useState("");
  const [busy, setBusy] = React.useState("");
  const [needsConfirmation, setNeedsConfirmation] = React.useState(false);
  const operation = React.useRef(false);
  const availableGrants = (overview?.grants ?? []).filter((grant) => !/^0(?:\.0+)?$/.test(grant.activeQuote));
  const isTransfer = draft.event === "TRANSFER";
  const source = availableGrants.find((grant) => grant.grantId === draft.sourceId);
  const destination = availableGrants.find((grant) => grant.grantId === draft.destinationId);
  const canPreview = source && (draft.event === "CLOSE" || validQuote(draft.sourceQuote))
    && (!isTransfer || (destination && destination !== source && validQuote(draft.destinationQuote)));

  function updateDraft(changes) {
    setDraft((previous) => ({ ...previous, ...changes }));
    setReview(null);
    setResult(null);
    setError("");
  }

  async function reviewAction(action, send, accept) {
    if (operation.current) return;
    operation.current = true;
    setBusy(action);
    setError("");
    try {
      const response = await send();
      if (response?.ok !== true) {
        setError(failureMessage(response?.reasonCode));
        if (action === "apply") {
          setReview(null);
          setNeedsConfirmation(false);
        }
        return;
      }
      accept(response);
    } catch (problem) {
      if (action === "apply" && (isApiRequestTimeout(problem) || isApiConnectionFailure(problem)
        || problem?.code === "INVALID_RESPONSE" || (problem?.code === "HTTP" && problem.message !== "trusted-app-session-required"))) {
        setNeedsConfirmation(true);
        setError("반영 결과를 받지 못했습니다. 같은 검토의 결과를 다시 확인하세요.");
      } else {
        setError(failureMessage(problem?.code === "HTTP" ? problem.message : problem?.code));
        if (action === "apply") {
          setReview(null);
          setNeedsConfirmation(false);
        }
      }
    } finally {
      operation.current = false;
      setBusy("");
    }
  }

  function load() {
    if (operation.current) return;
    setReview(null);
    setNeedsConfirmation(false);
    setOverview(null);
    setResult(null);
    setDraft(emptyDraft);
    void reviewAction("list", listPortfolioCapitalGrants, (response) => {
      if (response.status !== "VERIFIED" || response.currency !== "USDT" || !Array.isArray(response.grants)) {
        setError(failureMessage());
        return;
      }
      setOverview(response);
    });
  }

  function preview(event) {
    event.preventDefault();
    if (!canPreview || operation.current) return;
    setReview(null);
    setResult(null);
    setNeedsConfirmation(false);
    const targets = [{ grantId: draft.sourceId, activeQuote: draft.event === "CLOSE" ? "0" : draft.sourceQuote }];
    if (isTransfer) targets.push({ grantId: draft.destinationId, activeQuote: draft.destinationQuote });
    void reviewAction("preview", () => previewPortfolioCapitalChange({ event: draft.event, targets }), (response) => {
      if (!/^[0-9a-f]{32}$/.test(response.reviewId) || !Array.isArray(response.changes) || response.currency !== "USDT"
        || !Object.hasOwn(labels, response.event) || !Number.isFinite(Date.parse(response.expiresAt))) {
        setError(failureMessage());
        return;
      }
      setReview(response);
    });
  }

  function apply() {
    if (!review || operation.current) return;
    void reviewAction("apply", () => applyPortfolioCapitalChange(review.reviewId), (response) => {
      if (response.applied !== true || response.reviewId !== review.reviewId) {
        setError("반영 결과를 확인할 수 없습니다. 같은 검토의 결과를 다시 확인하세요.");
        setNeedsConfirmation(true);
        return;
      }
      setReview(null);
      setNeedsConfirmation(false);
      setOverview(null);
      setDraft(emptyDraft);
      setResult(response);
    });
  }

  return <div className="capital-adjustment-panel">
    <p>배정 변경은 공용 원장에 기록됩니다. 실행 한도 변경은 별도 운용 승인이 필요하며, 기존 승인 원금보다 배정이 줄어들면 재시작이 차단될 수 있습니다.</p>
    <div className="panel-action-line">
      <button type="button" className="secondary-button" disabled={Boolean(busy) || needsConfirmation} onClick={load}>
        {busy === "list" ? "확인 중…" : "현재 배정 불러오기"}
      </button>
    </div>
    {overview && <>
      <p>가용 현금 <strong>{overview.availableQuote} USDT</strong></p>
      {overview.grants.length === 0 && <p>이 계좌에 확인된 Live Trader 배정이 없습니다.</p>}
      {overview.grants.length > 0 && <ul className="capital-adjustment-grants" aria-label="현재 배정">
        {overview.grants.map((grant) => <li key={grant.grantId}>
          <strong>{grantLabel(grant)}</strong>
          <span>현재 {grant.activeQuote} USDT · 최초 {grant.initialQuote} USDT</span>
          {grant.operatingMaxQuote != null && <span>기존 실행 한도 {grant.operatingMaxQuote} USDT</span>}
        </li>)}
      </ul>}
    </>}
    {availableGrants.length > 0 && <form onSubmit={preview}>
      <fieldset disabled={Boolean(busy) || needsConfirmation} className="capital-adjustment-fields">
        <legend>배정 변경 검토</legend>
        <label>변경 유형
          <select value={draft.event} onChange={(event) => updateDraft({ event: event.target.value })}>
            {Object.entries(labels).map(([action, label]) => <option key={action} value={action}
              disabled={action === "TRANSFER" && availableGrants.length < 2}>{label}</option>)}
          </select>
        </label>
        <label>{isTransfer ? "보내는 배정" : "변경할 배정"}
          <select value={draft.sourceId} onChange={(event) => updateDraft({
            sourceId: event.target.value, sourceQuote: "", destinationId: "", destinationQuote: "",
          })}>
            <option value="">배정 선택</option>
            {availableGrants.map((grant) => <option key={grant.grantId} value={grant.grantId}>{grantLabel(grant)}</option>)}
          </select>
        </label>
        {draft.event !== "CLOSE" && <label>{isTransfer ? "보낸 후 배정액 (USDT)" : "변경 후 배정액 (USDT)"}
          <input inputMode="decimal" autoComplete="off" maxLength={20} value={draft.sourceQuote}
            onChange={(event) => updateDraft({ sourceQuote: event.target.value })} />
        </label>}
        {isTransfer && <>
          <label>받는 배정
            <select value={draft.destinationId} onChange={(event) => updateDraft({ destinationId: event.target.value, destinationQuote: "" })}>
              <option value="">배정 선택</option>
              {availableGrants.filter((grant) => grant !== source).map((grant) => <option key={grant.grantId}
                value={grant.grantId}>{grantLabel(grant)}</option>)}
            </select>
          </label>
          <label>받은 후 배정액 (USDT)
            <input inputMode="decimal" autoComplete="off" maxLength={20} value={draft.destinationQuote}
              onChange={(event) => updateDraft({ destinationQuote: event.target.value })} />
          </label>
        </>}
        <button className="secondary-button" type="submit" disabled={!canPreview}>{busy === "preview" ? "검증 중…" : "변경 검증"}</button>
      </fieldset>
    </form>}
    {review && <section className="capital-adjustment-review" aria-label="검증된 변경 내역">
      <strong>{labels[review.event]} 검토 결과</strong>
      <small>검토 만료 <time dateTime={review.expiresAt}>{new Date(review.expiresAt).toLocaleTimeString("ko-KR", { timeZone: "Asia/Seoul" })}</time></small>
      <PreviewTable title="배정 전후 금액" columns={["배정", "현재 (USDT)", "변경 후 (USDT)"]}
        rows={review.changes.map(line => ({ key: line.grantId, cells: [grantLabel(line), line.beforeQuote, line.afterQuote] }))} />
      <button className="primary-button" type="button" disabled={Boolean(busy)} onClick={apply}>
        {busy === "apply" ? "반영 확인 중…" : needsConfirmation ? "같은 검토 결과 확인" : "확인한 배정 변경 반영"}
      </button>
      {needsConfirmation && <button className="secondary-button" type="button" disabled={Boolean(busy)} onClick={() => {
        setNeedsConfirmation(false);
        load();
      }}>현재 배정 다시 확인</button>}
    </section>}
    {result && <p role="status">{labels[result.event]}이 공용 원장에 반영됐습니다.</p>}
    {error && <p role="alert">{error}</p>}
  </div>;
}
