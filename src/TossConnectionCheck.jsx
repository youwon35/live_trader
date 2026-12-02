import { useRef, useState } from "react";
import { request } from "./api.js";
import "./TossConnectionCheck.css";

export default function TossConnectionCheck({ onSave, onBusyChange, settingsSaving, blocker, requireListedAccount }) {
  const [symbol, setSymbol] = useState("005930");
  const [marketCountry, setMarket] = useState("KR");
  const [pending, setPending] = useState("");
  const [result, setResult] = useState(null);
  const [accounts, setAccounts] = useState([]);
  const [accountListRead, setAccountListRead] = useState(false);
  const [accountSeq, setAccountSeq] = useState("");
  const [savedAccountSeq, setSavedAccountSeq] = useState("");
  const [accountNotice, setAccountNotice] = useState("");
  const inFlight = useRef(false);
  const disabled = Boolean(pending || settingsSaving || blocker);
  const unsavedAccount = accountSeq !== savedAccountSeq;
  const missingListedAccount = !savedAccountSeq && (requireListedAccount || accountListRead);

  async function run(operation, task) {
    if (disabled || inFlight.current) return;
    inFlight.current = true;
    setPending(operation);
    onBusyChange(true);
    setResult(null);
    try { await task(); }
    finally {
      inFlight.current = false;
      setPending("");
      onBusyChange(false);
    }
  }

  function discoverAccounts() {
    return run("accounts", async () => {
      setAccounts([]);
      setAccountListRead(false);
      setAccountSeq("");
      setSavedAccountSeq("");
      setAccountNotice("");
      try {
        const payload = await request("/api/toss/accounts", { method: "POST", body: {}, timeoutMs: 60000 });
        if (!payload.ok) throw new Error(payload.reason || "계좌 목록 조회를 확인하지 못했습니다.");
        const rows = payload.accounts || [];
        const saved = rows.find(row => row.selected)?.accountSeq || "";
        setAccounts(rows);
        setAccountListRead(true);
        setAccountSeq(saved);
        setSavedAccountSeq(saved);
        setAccountNotice(rows.length ? payload.detail : "선택 가능한 일반 증권 계좌가 없습니다.");
      } catch (error) {
        setAccountNotice(error.message);
      }
    });
  }

  function selectAccount() {
    if (!accountSeq || !unsavedAccount || typeof onSave !== "function") return;
    return run("save-account", async () => {
      setAccountNotice("");
      try {
        const saved = await onSave({ TOSS_ACCOUNT_SEQ: accountSeq }, false);
        if (saved?.ok !== true) throw new Error(saved?.reason || "계좌 선택 저장을 확인하지 못했습니다.");
        setSavedAccountSeq(accountSeq);
        setAccountNotice("선택한 계좌를 저장했습니다. 기존 운용 준비 결과는 다시 검사해야 합니다.");
      } catch (error) {
        setAccountNotice(error.message);
      }
    });
  }

  function inspect() {
    if (unsavedAccount || missingListedAccount || !symbol.trim()) return;
    return run("inspect", async () => {
      try {
        setResult(await request("/api/toss/prepare", {
          method: "POST", body: { symbol: symbol.trim().toUpperCase(), marketCountry }, timeoutMs: 60000,
        }));
      } catch (error) {
        setResult({ ok: false, reason: error.message });
      }
    });
  }

  return (
    <section className="live-toss-connection-check" aria-label="토스증권 계좌·종목 확인" aria-busy={Boolean(pending)}>
      <h3>계좌·종목 확인</h3>
      {blocker && <p role="status">{blocker}</p>}
      <div className="button-row">
        <button className="secondary-button" disabled={disabled} onClick={discoverAccounts} type="button">
          {pending === "accounts" ? "계좌 목록 조회 중…" : "계좌 목록 조회 (주문 없음)"}
        </button>
        {accounts.length > 0 && <>
          <select aria-label="토스에서 사용할 계좌" disabled={disabled} value={accountSeq} onChange={event => {
            setAccountSeq(event.target.value);
            setResult(null);
            setAccountNotice("");
          }}>
            <option value="">사용할 계좌 선택</option>
            {accounts.map(row => <option key={row.accountSeq} value={row.accountSeq}>{row.label}</option>)}
          </select>
          <button className="secondary-button" disabled={disabled || !accountSeq || !unsavedAccount}
            onClick={selectAccount} type="button">
            {pending === "save-account" ? "계좌 저장 중…" : "선택한 계좌 저장"}
          </button>
        </>}
      </div>
      {accountNotice && <p role="status">{accountNotice}</p>}
      {!blocker && unsavedAccount && <p role="status">선택한 계좌를 저장한 뒤 계좌·종목을 확인하세요.</p>}
      {!blocker && missingListedAccount && !unsavedAccount && accounts.length > 0
        && <p role="status">목록에서 사용할 계좌를 선택해 저장하세요.</p>}
      <div className="toss-connection-fields">
        <label>
          <span>시장</span>
          <select aria-label="시장" disabled={disabled} value={marketCountry} onChange={event => {
            setMarket(event.target.value);
            setSymbol(event.target.value === "KR" ? "005930" : "AAPL");
            setResult(null);
          }}>
            <option value="KR">한국주식 · KRW</option>
            <option value="US">미국주식 · USD</option>
          </select>
        </label>
        <label>
          <span>종목</span>
          <input disabled={disabled} value={symbol} onChange={event => {
            setSymbol(event.target.value);
            setResult(null);
          }} />
        </label>
      </div>
      <button className="secondary-button" onClick={inspect} disabled={disabled || unsavedAccount || missingListedAccount || !symbol.trim()} type="button">
        {pending === "inspect" ? "계좌·종목 조회 중…" : "계좌·종목 확인 (주문 없음)"}
      </button>
      {result && <div aria-live="polite">
        <p className={result.ok ? "toss-connection-success" : "toss-connection-error"}>
          {result.ok ? `${result.name} · ${result.market} · 미체결 ${result.openOrderCount}건` : result.reason}
        </p>
        {result.ok && <>
          <p>{result.detail}</p>
          {result.accounts?.map(row => <p key={row.currency}>
            주문 가능 금액 {Number(row.available_cash).toLocaleString()} {row.currency} · 총자산과 다릅니다.
          </p>)}
        </>}
      </div>}
    </section>
  );
}
