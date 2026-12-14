import React, { useEffect, useState } from "react";
import { request } from "./api.js";
import { diagnosticBrokers, diagnosticTime } from "./orderDiagnostics.js";
import { kinds, readHistoryPage, sides, stages, verificationPath } from "./verificationHistory.js";

const keys = Object.keys(stages);
const first = () => ({ before: null, ref: null });

export default function VerificationHistory({ broker, revision, Indicator }) {
  const [query, setQuery] = useState(first);
  const [result, setResult] = useState(null);
  const [selected, select] = useState(null);
  useEffect(() => {
    let active = true;
    async function load() {
      try {
        const data = await request(verificationPath(broker, query.before, query.ref), { timeoutMs: 8000 });
        const page = readHistoryPage(data, broker, revision, query.before, query.ref);
        if (active) setResult({ query, page });
      } catch {
        if (active) setResult({ query, error: true });
      }
    }
    void load();
    return () => { active = false; };
  }, [broker, revision, query]);

  const busy = result?.query !== query;
  const page = busy ? null : result.page;
  const rows = page?.entries ?? [];
  const current = rows.find(item => item.seq === selected) ?? rows[0];
  const go = next => { select(null); setQuery(next); };
  return <section className="verification-history" aria-label="실거래 검증 이력">
    <div className="br-bar">
      <h3>{diagnosticBrokers[broker]} 실거래 검증 이력</h3>
      {query.ref && <button className="secondary-button" type="button" onClick={() => go(first())}>전체 주문 보기</button>}
      <button className="secondary-button" type="button" disabled={busy}
        onClick={() => go({ ...query })}>이력 새로고침</button>
    </div>
    <p>주문 대조 보고서를 저장할 때 달라진 항목을 기록합니다. 이전 계좌의 이력도 포함되며, 같은 주문은 같은 기록 번호로 표시합니다.</p>
    {busy ? <p role="status">저장된 기록을 읽고 있습니다.</p>
      : result.error ? <p role="alert">이력을 확인하지 못했습니다. 이력 새로고침을 눌러 다시 확인하세요.</p>
      : !current ? <p role="status">저장된 검증 이력이 없습니다. 기존 주문은 주문·체결의 주문 대조 보고서에서 새로 대조하고 저장하세요.</p>
      : <>
        <div className="br-scroll vh-scroll">
          <table aria-label="주문별 검증 단계">
            <thead><tr><th scope="col">기록 시각 · 한국 시간</th>
              {keys.map(k => <th key={k} scope="col">{stages[k]}</th>)}</tr></thead>
            <tbody>{rows.map(row => <tr key={row.seq} data-active={row.seq === current.seq} onClick={() => select(row.seq)}>
              <th scope="row"><button type="button" aria-label={"기록 " + row.seq + " 상세 보기"}
                aria-pressed={row.seq === current.seq} onClick={() => select(row.seq)}>
                {diagnosticTime(row.created_at)}
                <small>{sides[row.side]} · {kinds[row.kind]} · {row.order_ref}</small>
              </button></th>
              {keys.map(k => <td key={k}><Indicator item={row[k]} /></td>)}
            </tr>)}</tbody>
          </table>
        </div>
        <div className="br-bar vh-record">
          <strong>{sides[current.side]} · {current.order_ref}</strong>
          <span>{current.source === "manual" ? "직접 저장" : "자동 저장"} · 보고서 {current.reference}</span>
          <span>{current.ordered_at ? "주문 " + diagnosticTime(current.ordered_at) : "주문 시각 미확인"}</span>
          {!query.ref && <button type="button" className="secondary-button"
            onClick={() => go({ before: null, ref: current.order_ref })}>이 주문만 보기</button>}
        </div>
        <dl>{keys.map(k => <div key={k}><dt>{stages[k]}</dt><dd>{current[k].detail}</dd></div>)}</dl>
      </>}
    <div className="br-bar vh-footer">
      <p>최근 변경 1,000건까지 보관합니다. 체결과 최종 정산은 별도로 확인합니다.</p>
      {query.before !== null && <button type="button" className="secondary-button" disabled={busy}
        onClick={() => go({ ...query, before: null })}>최신 기록</button>}
      {page?.next_before && <button type="button" className="secondary-button"
        onClick={() => go({ ...query, before: page.next_before })}>이전 기록</button>}
    </div>
  </section>;
}
