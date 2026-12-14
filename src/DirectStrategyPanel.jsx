import { useEffect, useRef, useState } from "react";
import { RefreshCw } from "lucide-react";
import { getDirectStrategies, registerDirectStrategy } from "./api";

const candidateKey = (row) => row.rootKey + ":" + row.candidateId;
const kisStandalone = (row) => row?.brokerId === "kis" && String(row.candidateId ?? "").startsWith("strategy:");

export default function DirectStrategyPanel({ onConnected }) {
  const [data, setData] = useState(null);
  const [key, setKey] = useState("");
  const [profile, setProfile] = useState("");
  const [percent, setPercent] = useState(10);
  const [busy, setBusy] = useState("");
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const pending = useRef(null);
  const candidates = data?.candidates ?? [];
  const unavailable = data?.unavailable ?? [];
  const selected = candidates.find((row) => candidateKey(row) === key);
  const accounts = (data?.accounts ?? []).filter((row) => row.brokerId === selected?.brokerId);
  const cashPercent = Number(percent);
  const validPercent = /^(?:[0-9]+(?:\.[0-9]{1,2})?|\.[0-9]{1,2})$/.test(String(percent))
    && cashPercent >= 0.01 && cashPercent <= 100;
  const canConnect = selected && accounts.some((row) => row.profileId === profile) && validPercent;

  function run(kind, work) {
    if (pending.current) return pending.current;
    setBusy(kind);
    setError("");
    const flight = Promise.resolve().then(work)
      .catch((failure) => setError(failure.message || "요청을 완료하지 못했습니다."))
      .finally(() => {
        pending.current = null;
        setBusy("");
      });
    pending.current = flight;
    return flight;
  }

  async function readCatalog() {
    // Clear the last hash before reading so an unavailable store cannot submit stale choices.
    setData(null);
    try {
      const next = await getDirectStrategies();
      if (next?.ok !== true || !Array.isArray(next.candidates) || !Array.isArray(next.accounts)) {
        throw new Error(next?.reason || "Backtester 전략 목록을 읽지 못했습니다.");
      }
      // A name and ID can survive a replacement. A changed canonical source
      // must not inherit the operator's earlier account choice.
      const matching = next.candidates.filter(row => candidateKey(row) === key);
      if (key && (!selected || matching.length !== 1 || !selected.identityHash
        || matching[0].identityHash !== selected.identityHash || matching[0].brokerId !== selected.brokerId)) {
        setKey("");
        setProfile("");
        setError("전략 원본이 변경되었거나 목록에서 사라졌습니다. 전략과 계좌를 다시 선택하세요.");
      } else if (profile && !next.accounts.some(row => row.profileId === profile && row.brokerId === selected?.brokerId)) {
        setProfile("");
        setError("저장된 계좌 설정이 변경되었습니다. 계좌를 다시 선택하세요.");
      }
      setData(next);
    } catch (failure) {
      setKey("");
      setProfile("");
      throw failure;
    }
  }

  const refresh = () => run("read", () => { setMessage(""); return readCatalog(); });
  useEffect(() => { void refresh(); }, []);

  function connect() {
    if (!canConnect) return;
    return run("connect", async () => {
      setMessage("");
      const result = await registerDirectStrategy({ rootKey: selected.rootKey, candidateId: selected.candidateId,
        identityHash: selected.identityHash, registryHash: selected.registryHash,
        accountProfileId: profile, capitalPercent: cashPercent });
      if (result?.ok !== true) throw new Error(result?.reason || result?.detail || "전략과 계좌를 연결하지 못했습니다.");
      setMessage(result.detail || "전략과 계좌를 연결했습니다.");
      const deploymentId = typeof result.deploymentId === "string" ? result.deploymentId.trim() : "";
      try {
        if (!deploymentId || !(await onConnected?.(deploymentId))) {
          setMessage("전략과 계좌를 연결했습니다. 내 운용 목록을 다시 읽어 선택하세요.");
        }
      } catch {
        setMessage("전략과 계좌를 연결했습니다. 내 운용 목록을 다시 읽어 선택하세요.");
      }
      // Registration changes the registry hash. Read the source catalog once for any next connection.
      await readCatalog();
    });
  }

  return <div className="ts-layout-stack" aria-busy={Boolean(busy)}>
    <p>Backtester Final PASS 저장본을 계좌에 연결하세요.</p>
    <div className="live-strategy-selector-grid">
      <label><span>전략 또는 포트폴리오</span><select disabled={Boolean(busy)} value={key} onChange={(event) => { setKey(event.target.value); setProfile(""); setMessage(""); setError(""); }}>
        <option value="">선택하세요</option>{candidates.map((row) => <option key={candidateKey(row)} value={candidateKey(row)}>{row.name} · {row.brokerId} · {row.members.length}개 실행 단위{kisStandalone(row) ? " · 관찰용" : ""}</option>)}
      </select></label>
      <label><span>사용할 계좌</span><select value={profile} disabled={Boolean(busy) || !selected} onChange={(event) => { setProfile(event.target.value); setError(""); setMessage(""); }}><option value="">선택하세요</option>{accounts.map((row) => <option key={row.profileId} value={row.profileId}>{row.alias} {row.maskedAccount}</option>)}</select></label>
      <label><span>가용 현금 중 사용할 비율 (%)</span><input type="number" min="0.01" max="100" step="0.01" value={percent} disabled={Boolean(busy)} aria-invalid={!validPercent} onChange={(event) => { setPercent(event.target.value); setMessage(""); }} /></label>
    </div>
    {!validPercent && <p role="alert">가용 현금 비율은 0.01~100% 사이에서 소수점 둘째 자리까지 입력하세요.</p>}
    {["kis", "toss"].includes(selected?.brokerId) && <p role="note">현재 버전은 일반 현금 매수에 필요한 증빙이 부족해 전송이 차단됩니다. 계좌를 연결하면 관찰 모드로 등록됩니다.</p>}
    <div className="live-strategy-control-line">
      <button aria-label="전략 목록 새로고침" className="ts-ui-icon-button icon-button" disabled={Boolean(busy)} onClick={refresh} title="전략 목록 새로고침" type="button">
        <RefreshCw size={16} aria-hidden="true" />
      </button>
      <button type="button" className="primary-button" disabled={Boolean(busy) || !canConnect} onClick={connect}>{busy === "connect" ? "연결 중…" : "전략과 계좌 연결"}</button>
    </div>
    {busy === "read" && <p role="status">Backtester 전략 목록을 읽는 중입니다.</p>}
    {message && <p role="status">{message}</p>}{error && <p role="alert" style={{ color: "var(--danger)" }}>{error}</p>}
    {data && !busy && !candidates.length && !unavailable.length && <p>연결할 저장본 없음 · Backtester에서 Final PASS 저장본을 만든 뒤 새로고침하세요.</p>}
    {unavailable.length > 0 && <section className="live-direct-unavailable" aria-label="연결할 수 없는 저장본">
      <h3>연결할 수 없는 저장본 {unavailable.length}개</h3>
      <div className="live-diagnostic-table-wrap">
        <table className="live-diagnostic-table" aria-label="저장본별 연결 차단 사유">
          <thead><tr><th scope="col">저장본</th><th scope="col">연결 차단 사유</th></tr></thead>
          <tbody>{unavailable.map((row) => <tr key={candidateKey(row)}><th scope="row">{row.name}</th><td>{row.reason}</td></tr>)}</tbody>
        </table>
      </div>
    </section>}
    {selected && !accounts.length && <p>이 전략에 맞는 거래소 계좌를 ‘설정·진단 → 연결·설정’에서 저장하세요.</p>}
    {kisStandalone(selected) && <p role="note">KIS 실거래는 이 전략을 포함한 Backtester 포트폴리오를 연결하세요. 단일 전략은 관찰용으로 연결할 수 있습니다.</p>}
    <details><summary>계좌 연결 기준</summary><p>포트폴리오 하나에는 같은 거래소의 계좌 하나를 연결합니다. 서로 다른 거래소의 전략은 개별 저장본으로 연결할 수 있습니다. 전략 원본이나 계좌 설정이 바뀌면 다시 연결해야 합니다.</p><p>연결 후 이 운용의 시작 점검을 실행하세요. Paper Trader 모의운용은 선택 사항입니다.</p></details>
  </div>;
}
