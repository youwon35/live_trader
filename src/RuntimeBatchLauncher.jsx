import React, {useEffect,useRef,useState} from 'react';
import {ArrowUpRight,Layers,Play,RefreshCw} from 'lucide-react';
import {prepareRuntimeBatch,getRuntimeBatchStatus} from './api.js';
import {routeName} from './liveDashboardModel.js';
import {
  clearRuntimeBatchRecovery, loadRuntimeBatchRecovery, pendingRuntimeBatchMember,
  runtimeBatchFromResponse, runtimeBatchReview, runtimeBatchReason, saveRuntimeBatchRecovery,
} from './runtimeBatchModel.js';
import './MonitorWorkspace.css';
import { createOperationPreview, createOperationPreviewTable } from "../../../packages/design/operation-preview.js";
import "../../../packages/design/operation-preview.css";

const PreviewTable = createOperationPreviewTable(React);
const OperationPreview = createOperationPreview(React);
const label = state => ({PREPARED:'구성 확인됨 · 시작 전',STARTED:'시작 요청 완료',RUNNING:'실행 중',BLOCKED:'차단',UNKNOWN:'결과 미확인',STARTING:'시작 확인 중',NOT_STARTED:'미시작',STOPPED:'종료됨',FAILED:'실행 확인 필요',EXPIRED:'유효시간 만료'})[state] || state || '미확인';
function batchAccountLabel(value) {
  const account = String(value || "").trim();
  return account && account !== "미확인" ? `계좌 ••••${account.slice(-4)}` : "계좌 미확인";
}

export default function RuntimeBatchLauncher({options=[],onStartMember,onOpenMonitor,onOpenMember,visible=true,renderSelection=null}) {
  const [recovery]=useState(loadRuntimeBatchRecovery);
  const [ids,setIds]=useState(() => recovery?.batch.members.map(member => member.selection.deployment_id) || []);
  const [mode,setMode]=useState(recovery?.mode || 'MONITOR');
  const [batch,setBatch]=useState(recovery?.batch || null), [busy,setBusy]=useState(false), [consent,setConsent]=useState(false);
  const [attempted,setAttempted]=useState(Boolean(recovery)),[error,setError]=useState(''),[now,setNow]=useState(Date.now);
  const flight=useRef(false);
  const [uncertainMember,setUncertainMember]=useState(recovery?.pendingMemberId || null);
  const [statusError,setStatusError]=useState(recovery ? '이전 시작 요청이 저장되어 있습니다. 같은 요청의 실행 결과를 조회하세요.' : '');
  const [memberContexts,setMemberContexts]=useState({});
  useEffect(()=>{const timer=setInterval(()=>setNow(Date.now()),1000);return()=>clearInterval(timer);},[]);
  const chosen=options.filter(option=>ids.includes(option.id));
  const expired=!batch || !Number.isFinite(Date.parse(batch.expiresAt)) || Date.parse(batch.expiresAt)<=now;
  const uncertain=Boolean(uncertainMember) || batch?.members?.some(member=>['UNKNOWN','STARTING'].includes(member.status));
  const selectionLocked=Boolean(busy || uncertain || (attempted && statusError));
  const review=runtimeBatchReview(batch);
  const invalidate=()=>{
    if (attempted) clearRuntimeBatchRecovery();
    setStatusError('');setUncertainMember(null);setBatch(null);setMemberContexts({});setConsent(false);setAttempted(false);setError('');
  };
  function canSelect(id) {
    const option = options.find(entry => entry.id === id);
    return !selectionLocked && Boolean(option?.profileId) && (!option.running || ids.includes(id));
  }
  function toggle(id, checked) {
    if (flight.current || !canSelect(id)) return;
    invalidate();
    setIds(current => checked ? [...new Set([...current, id])] : current.filter(entry => entry !== id));
  }
  function observeBatch(next, pendingId, persist) {
    const pending = pendingRuntimeBatchMember(next, pendingId);
    if (persist) saveRuntimeBatchRecovery(next, mode, pending);
    setBatch(next);
    setUncertainMember(pending);
  }
  async function prepare() {
    if(flight.current || !chosen.length || selectionLocked) return;
    flight.current=true;setBusy(true);invalidate();
    try {
      const result=await prepareRuntimeBatch(chosen.map(({context,profileId})=>({profile_id:profileId,mode,
        portfolio_id:context.portfolioId,deployment_id:context.id,strategy_id:context.strategyId})));
      const prepared = runtimeBatchFromResponse(result);
      setMemberContexts(Object.fromEntries(prepared.members.flatMap((member) => {
        const context = chosen.find((option) => option.context.id === member.selection?.deployment_id)?.context;
        return context ? [[member.memberId, context]] : [];
      })));
      setBatch(prepared);
      if(result.ok!==true)setError(result.reason || '선택한 구성의 연결을 확인하지 못했습니다.');
    } catch(cause){setError(cause.message || '구성 확인 실패');}
    finally{flight.current=false;setBusy(false);}
  }
  async function start() {
    if(flight.current || expired || attempted || uncertain || !review.canStart || statusError || (mode!=='MONITOR'&&!consent))return;
    flight.current=true;setBusy(true);setError('');
    let current=batch, awaitingMember=null, beganDispatch=false;
    try {
      for(const member of batch.members) {
        const option=chosen.find(item=>item.context.id===member.selection?.deployment_id);
        if(!option) {setError('선택한 배포 구성이 변경되었습니다. 시작하지 않았습니다.');break;}
        // Save the exact request before handing it to the existing admission path.
        saveRuntimeBatchRecovery(current, mode, member.memberId);
        awaitingMember=member.memberId;
        beganDispatch=true;
        setAttempted(true);
        const result=await onStartMember(option.profileId,mode,option.context,
          {batchId:batch.batchId,scopeHash:batch.scopeHash,memberId:member.memberId});
        if(result?.batch) current=runtimeBatchFromResponse(result,batch);
        const memberStatus=current.members.find(row=>row.memberId===awaitingMember)?.status;
        if(result?.outcomeUnknown===true || typeof result?.ok!=='boolean'
          || (result.ok && memberStatus !== 'RUNNING') || ['UNKNOWN','STARTING'].includes(memberStatus)) {
          setUncertainMember(member.memberId);
          setBatch(current);
          setError('시작 응답이 확인되지 않았습니다. 동일 실행 결과를 조회하기 전에는 새 구성을 시작하지 않습니다.');
          break;
        }
        saveRuntimeBatchRecovery(current, mode);
        awaitingMember=null;
        setBatch(current);
        if(result.ok!==true){setError(runtimeBatchReason(result.reason) || '시작 조건을 확인하지 못해 나머지 경로는 시작하지 않았습니다.');break;}
      }
      if (!beganDispatch) return;
      const status=await getRuntimeBatchStatus(batch.batchId);
      if(status.ok!==true)throw Error(status.reason || '현재 실행 상태를 확인하지 못했습니다.');
      observeBatch(runtimeBatchFromResponse(status,batch),awaitingMember,true);setStatusError('');
    } catch(cause){
      if(beganDispatch) {
        // A lost response never authorizes a second start or a different member.
        setUncertainMember(awaitingMember);
        setBatch({...current,members:current.members.map(member=>member.memberId===awaitingMember?{...member,status:'UNKNOWN'}:member)});
        setStatusError('실행 상태를 다시 조회해야 합니다.');
        setError(`결과를 확인할 수 없습니다. 자동 재시도하지 않습니다. ${cause.message || ''}`);
      } else {
        setError(`${cause.message || '실행 정보를 저장하지 못했습니다.'} 시작 요청을 보내지 않았습니다.`);
      }
    } finally{flight.current=false;setBusy(false);}
  }
  async function refresh() {
    if(!batch || flight.current)return;
    flight.current=true;setBusy(true);
    try{const result=await getRuntimeBatchStatus(batch.batchId);
      if(result.ok!==true)throw Error(result.reason || '현재 실행 상태를 확인하지 못했습니다.');
      observeBatch(runtimeBatchFromResponse(result,batch),uncertainMember,attempted);setStatusError('');}
    catch(cause){setStatusError(cause.message || '현재 상태 조회 실패');}
    finally{flight.current=false;setBusy(false);}
  }
  return <>
    {renderSelection?.({ids,canSelect,toggle})}
    <section id="live-operation-batch" className="panel runtime-batch-launcher" aria-label="여러 거래소 함께 실행" hidden={!visible}>
    <header className="monitor-workspace-header"><h2><Layers size={21}/> 여러 거래소 함께 실행</h2>
      <button type="button" className="secondary-button" onClick={onOpenMonitor}>실시간 감시 <ArrowUpRight size={15}/></button></header>
    <p className="monitor-chart-note">전략에 연결된 거래소와 계좌를 사용합니다. 경로별 자금·손익·운용은 분리하고 감시 화면에 함께 표시합니다. 이 기능은 일반 운용이며 6시간 주문 연결 시험의 시간·금액 조건을 대신하지 않습니다.</p>
    {!renderSelection&&<div className="runtime-batch-options">{options.map(option=><label key={option.id} className="runtime-batch-option">
      <input type="checkbox" checked={ids.includes(option.id)} disabled={!canSelect(option.id)} onChange={event=>toggle(option.id,event.target.checked)}/>
      <span><strong>{option.context.name}</strong><small>{routeName(option.context.brokerId)} · {batchAccountLabel(option.context.accountId)} · {option.context.symbol} · {option.context.timeframe}{option.running?' · 이미 실행 중':''}</small></span>
    </label>)}{!options.length&&<p className="live-monitor-empty">운용 가능한 전략을 먼저 연결해 주세요.</p>}</div>}
    <label className="runtime-batch-mode">실행 방식 <select value={mode} disabled={selectionLocked} onChange={event=>{invalidate();setMode(event.target.value);}}>
      <option value="MONITOR">관찰 · 주문 없음</option><option value="SMALL_LIVE">제한 실거래</option><option value="FULL_LIVE">실전 운용</option></select></label>
    <div className="monitor-workspace-actions"><button type="button" disabled={!chosen.length||selectionLocked} onClick={prepare}>선택 {chosen.length}개 구성 확인 · 주문 없음</button></div>
    {batch&&<OperationPreview title="여러 거래소 실행 검토"
      status={statusError || uncertain ? "결과 확인 필요" : expired && !attempted ? "유효시간 만료"
        : review.running ? "실행 중" : review.blocked ? "차단 포함" : batch.status ? label(batch.status) : "경로별 상태 확인"}
      subtitle={statusError ? '최근 실행 상태를 확인하지 못했습니다. 실행 결과를 다시 조회하세요.'
        : uncertain ? '같은 요청의 실행 결과를 조회하세요. 확인될 때까지 새 실행을 시작하지 않습니다.' : review.message}
      facts={[["전체 실행 구성", `${batch.members.length}개`], ["시작 전", `${review.ready}개`], ["차단", `${review.blocked}개`],
        ["실행 중", `${review.running}개`], ["유효 기한", Number.isFinite(Date.parse(batch.expiresAt)) ? new Date(batch.expiresAt).toLocaleString("ko-KR") : "미확인"]]}>
      <PreviewTable title="거래 경로별 구성" columns={["전략·종목", "거래 경로·계좌", "통화", "상태", "실행 참조"]}
        rows={batch.members.map(member => {
          const deploymentId = member.selection?.deployment_id;
          const context = memberContexts[member.memberId];
          const displayStatus = member.memberId === uncertainMember && member.status === "PREPARED" ? "UNKNOWN" : member.status;
          return { key: member.memberId, cells: [
            [context?.name || deploymentId || "전략 미확인", context?.symbol, context?.timeframe].filter(Boolean).join(" · "),
            `${routeName(member.brokerId || context?.brokerId)} · ${batchAccountLabel(context?.accountId)}`,
            member.capitalCurrency || "미확인",
            <span className={`monitor-tone-${['BLOCKED','UNKNOWN'].includes(displayStatus)?'danger':displayStatus==='RUNNING'?'success':'neutral'}`}>
              {label(displayStatus)}{member.reasonCode ? ` · ${runtimeBatchReason(member.reasonCode)}` : ""}
            </span>,
            <div>{onOpenMember && options.some(option => option.context.id === deploymentId) && <button type="button" className="secondary-button"
              onClick={() => onOpenMember(deploymentId)} aria-label={`${context?.name || "선택한 전략"} 운용 보기`}>이 운용 보기</button>}
              <details className="ts-disclosure"><summary>실행 식별 정보</summary><p>구성 {member.memberId} · 배포 {deploymentId || "미확인"} · 요청 {batch.batchId}</p></details>
            </div>,
          ] };
        })} />
      {mode!=='MONITOR'&&<label className="runtime-batch-consent"><input type="checkbox" checked={consent} disabled={busy||attempted} onChange={event=>setConsent(event.target.checked)}/>선택한 각 계좌에서 실제 주문과 손실이 발생할 수 있음을 확인했습니다.</label>}
      <p className="monitor-chart-note">선택한 순서대로 시작합니다. 차단이나 결과 미확인이 발생하면 이후 경로의 시작을 보류합니다. 앞서 시작한 운용은 ‘내 운용’의 실행 목록에서 각각 중지할 수 있습니다. 한국투자증권은 계좌 확인창이 표시될 수 있습니다.</p>
      <div className="monitor-workspace-actions"><button type="button" disabled={busy||expired||attempted||uncertain||!review.canStart||Boolean(statusError)||(mode!=='MONITOR'&&!consent)} onClick={start}><Play size={15}/>{busy?'확인 중…':mode==='MONITOR'?'선택한 전략 함께 관찰':'선택한 전략 실거래 시작'}</button>
        <button type="button" className="secondary-button" disabled={busy} onClick={refresh}><RefreshCw size={15}/> 실행 결과 조회</button></div>
      {!attempted&&expired&&<p className="monitor-tone-warning">구성 확인 시간이 만료되었습니다. 다시 구성 확인을 해 주세요.</p>}
    </OperationPreview>}
    {uncertainMember&&<p className="monitor-tone-warning">시작 결과 미확인 · 새 구성 준비와 재시작이 잠겨 있습니다. 실행 결과 조회로 동일 요청을 확인하세요.</p>}
    {(statusError||error)&&<p role="alert" className="monitor-tone-danger">{[error,statusError].filter(Boolean).join(" ")}</p>}
    </section>
  </>;
}
