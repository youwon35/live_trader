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
  const canConnect = selected && accounts.some((row) => row.profileId === profile) && cashPercent > 0 && cashPercent <= 100;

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
    const next = await getDirectStrategies();
    if (next?.ok !== true || !Array.isArray(next.candidates) || !Array.isArray(next.accounts)) {
      throw new Error(next?.reason || "Backtester 전략 목록을 읽지 못했습니다.");
    }
    setData(next);
  }

  const refresh = () => run("read", readCatalog);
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
          setMessage("전략과 계좌를 연결했습니다. 운용 전략 목록을 다시 읽어 선택하세요.");
        }
      } catch {
        setMessage("전략과 계좌를 연결했습니다. 운용 전략 목록을 다시 읽어 선택하세요.");
      }
      // Registration changes the registry hash. Read the source catalog once for any next connection.
      await readCatalog();
    });
  }

  return <div className="ts-layout-stack" aria-busy={Boolean(busy)}>
    <p>Backtester Final PASS 저장본과 계좌를 연결한 뒤 실거래 시작 점검을 실행하세요. Paper Trader 모의운용은 선택 사항입니다.</p>
    <div className="live-strategy-selector-grid">
      <label><span>전략 또는 포트폴리오</span><select disabled={Boolean(busy)} value={key} onChange={(event) => { setKey(event.target.value); setProfile(""); setMessage(""); }}>
        <option value="">선택하세요</option>{candidates.map((row) => <option key={candidateKey(row)} value={candidateKey(row)}>{row.name} · {row.brokerId} · {row.members.length}개 실행 단위{kisStandalone(row) ? " · 관찰용" : ""}</option>)}
      </select></label>
      <label><span>사용할 계좌</span><select value={profile} disabled={Boolean(busy) || !selected} onChange={(event) => setProfile(event.target.value)}><option value="">선택하세요</option>{accounts.map((row) => <option key={row.profileId} value={row.profileId}>{row.alias} {row.maskedAccount}</option>)}</select></label>
      <label><span>가용 현금 중 사용할 비율 (%)</span><input type="number" min="0.01" max="100" step="0.01" value={percent} disabled={Boolean(busy)} onChange={(event) => setPercent(event.target.value)} /></label>
    </div>
    <div className="live-strategy-control-line">
      <button aria-label="전략 목록 새로고침" className="ts-ui-icon-button icon-button" disabled={Boolean(busy)} onClick={refresh} title="전략 목록 새로고침" type="button">
        <RefreshCw size={16} aria-hidden="true" />
      </button>
      <button type="button" className="primary-button" disabled={Boolean(busy) || !canConnect} onClick={connect}>{busy === "connect" ? "연결 중…" : "전략과 계좌 연결"}</button>
    </div>
    {busy === "read" && <p role="status">Backtester 전략 목록을 읽는 중입니다.</p>}
    {message && <p role="status">{message}</p>}{error && <p role="alert" style={{ color: "var(--danger)" }}>{error}</p>}
    {data && !busy && !candidates.length && <p>연결할 저장본이 없습니다. Backtester에서 실제 데이터로 Final Test를 통과한 새 저장본을 만든 뒤 목록을 새로고침하세요.</p>}
    {unavailable.length > 0 && <details>
      <summary>연결할 수 없는 저장본 {unavailable.length}개</summary>
      <ul>{unavailable.map((row) => <li key={candidateKey(row)}><strong>{row.name}</strong> · {row.reason}</li>)}</ul>
    </details>}
    {selected && !accounts.length && <p>이 전략에 맞는 거래소 계좌를 ‘설정·진단 → 연결·설정’에서 저장하세요.</p>}
    {kisStandalone(selected) && <p role="note">KIS 실거래는 이 전략을 포함한 Backtester 포트폴리오를 연결하세요. 단일 전략은 관찰용으로 연결할 수 있습니다.</p>}
    <details><summary>계좌 연결 기준</summary><p>포트폴리오 하나에는 같은 거래소의 계좌 하나를 연결합니다. 거래소가 여러 곳이면 각각 연결하세요. 전략 원본이나 계좌 설정이 바뀌면 다시 연결해야 합니다.</p></details>
  </div>;
}
