import React, { useEffect, useState } from "react";
import { Ban, CheckCircle2, CircleHelp, RefreshCw, TriangleAlert } from "lucide-react";
import { request } from "./api.js";
import { diagnosticBrokers } from "./orderDiagnostics.js";
import { checks, orderDisplay, readBrokerReport } from "./brokerReadiness.js";
import VerificationHistory from "./VerificationHistory.jsx";
import "./BrokerReadiness.css";

const icons = { verified: CheckCircle2, blocked: Ban, attention: TriangleAlert, unknown: CircleHelp };
const clock = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit",
  second: "2-digit", hourCycle: "h23",
});
const keys = Object.keys(checks);

// Version-specific limits, separate from the account's current control flags.
const cashHold = "현재 버전의 일반 현금 매수는 증권사 증빙이 충분하지 않아 전송 전에 차단됩니다. 입금이나 잔고 조회만으로 해제되지 않습니다.";
const trialHold = "현재 버전의 현물 전용 첫 실거래 시험은 보류 중입니다. 일반 운용과는 별도 경로입니다.";
const limits = { kis: cashHold, toss: cashHold, upbit: trialHold, binance: trialHold };

function Indicator({ item }) {
  const Icon = icons[item.status];
  return <span className={"br-state br-" + item.status}>
    <Icon size={15} aria-hidden="true" />{item.label}
  </span>;
}

export default function BrokerReadiness({ snapshot, onNavigate }) {
  const connected = snapshot.api_connected === true;
  const revision = snapshot.account_configuration_revision;
  const [refresh, setRefresh] = useState(0);
  const [result, setResult] = useState(null);
  const [busy, setBusy] = useState(false);
  const [selected, select] = useState("kis");
  const [showHistory, setShowHistory] = useState(false);
  const [, tick] = useState(0);

  useEffect(() => {
    if (!connected) {
      setResult(null);
      setBusy(false);
      return;
    }
    let latest = 0;
    async function load() {
      if (document.hidden) return;
      const id = ++latest;
      setBusy(true);
      try {
        const data = await request("/api/broker-readiness", { timeoutMs: 8000 });
        if (id === latest) setResult({ data, revision });
      } catch {
        if (id === latest) setResult({ data: null, revision });
      } finally {
        if (id === latest) setBusy(false);
      }
    }
    function visibility() {
      if (!document.hidden) return void load();
      latest++;
      setResult(null);
      setBusy(false);
    }
    void load();
    const timer = setInterval(load, 20000);
    const expiry = setInterval(() => { if (!document.hidden) tick(n => n + 1); }, 1000);
    document.addEventListener("visibilitychange", visibility);
    return () => {
      latest++;
      clearInterval(timer);
      clearInterval(expiry);
      document.removeEventListener("visibilitychange", visibility);
    };
  }, [connected, revision, refresh]);

  let rows = [];
  let error = connected ? "" : "프로그램 연결이 끊겨 진단 결과를 숨겼습니다.";
  if (connected && result?.revision === revision && result) {
    try {
      rows = readBrokerReport(result.data, revision).map(row => ({ ...row, orders: orderDisplay(row, snapshot) }));
    } catch {
      error = "현재 계좌 설정과 일치하는 최신 진단을 가져오지 못했습니다. 진단을 다시 갱신하세요.";
    }
  }
  const current = rows.find(row => row.broker_id === selected);
  return <section className="panel broker-readiness" aria-label="증권사별 실거래 준비 상태">
    <header className="br-bar">
      <h2>증권사별 실거래 준비 상태</h2>
      <span className="br-readonly">읽기 전용</span>
      <span className="br-clock">{current && ("진단 " + clock.format(Date.parse(result.data.as_of)) + " KST")}</span>
      <button type="button" className="secondary-button" aria-label="진단 갱신" disabled={!connected || busy}
        onClick={() => setRefresh(n => n + 1)}><RefreshCw size={15} aria-hidden="true" />{busy ? "갱신 중" : "진단 갱신"}</button>
    </header>
    <p>최근 60초 내 계좌 응답과 저장된 주문 기록을 표시합니다. 20초마다 로컬 기록만 다시 읽습니다.</p>
    {error ? <p role="alert">{error}</p> : !current ? <p role="status">진단 기록을 읽고 있습니다.</p> : <>
      <div className="br-scroll">
        <table aria-label="거래처별 점검 결과">
          <thead><tr><th scope="col">증권사 · 거래소</th>{keys.map(key => <th key={key} scope="col">{checks[key]}</th>)}</tr></thead>
          <tbody>{rows.map(row => <tr key={row.broker_id} data-active={selected === row.broker_id}
            onClick={() => select(row.broker_id)}>
            <th scope="row"><button type="button" aria-pressed={selected === row.broker_id}
              aria-label={diagnosticBrokers[row.broker_id] + " 상세 보기"} onClick={() => select(row.broker_id)}>
              {diagnosticBrokers[row.broker_id]}</button></th>
            {keys.map(key => <td key={key}><Indicator item={row[key]} /></td>)}
          </tr>)}</tbody>
        </table>
      </div>
      <div className="br-bar">
        <h3>{diagnosticBrokers[selected]} 상세</h3>
        <button className="secondary-button" type="button" aria-expanded={showHistory}
          onClick={() => setShowHistory(open => !open)}>{showHistory ? "검증 이력 닫기" : "검증 이력 열기"}</button>
        <button className="secondary-button" type="button" onClick={() => onNavigate("accounts")}>계좌·잔고 열기</button>
        <button className="secondary-button" type="button" onClick={() => onNavigate("orders")}>주문·체결 열기</button>
      </div>
      {limits[selected] && <p className="br-limit"><strong>{diagnosticBrokers[selected]}</strong> · {limits[selected]}</p>}
      {showHistory && <VerificationHistory key={selected + "-" + revision} broker={selected}
        revision={revision} Indicator={Indicator} />}
      <dl>{keys.map(key => <div key={key}>
        <dt>{checks[key]}{current[key].observed_at &&
          <time dateTime={current[key].observed_at}>{clock.format(Date.parse(current[key].observed_at))}</time>}</dt>
        <dd>{current[key].detail}</dd>
      </div>)}</dl>
    </>}
    <p>신규 주문은 일반 운용 기준입니다. 토스 현금 운용과 주문 연결 시험은 별도이며, 이 화면에서 실거래가 승인되지는 않습니다.</p>
  </section>;
}
