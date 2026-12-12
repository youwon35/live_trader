import * as React from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Clock3, Play, RefreshCw, ShieldAlert, Square } from "lucide-react";
import { getShortLiveTestSnapshot, getShortLiveTestCatalog, prepareShortLiveTest, startShortLiveTest, stopShortLiveTest } from "./shortLiveTestApi.js";
import {
  SHORT_LIVE_CONFIRMATION, SHORT_LIVE_DEFAULTS, SHORT_LIVE_ROUTES, SHORT_LIVE_TIMEFRAMES,
  buildShortLivePrepare, normalizeShortLiveSnapshot, mergeShortLiveSnapshot, sanitizeShortLiveText, shortLiveBlockerLabel,
  shortLiveReadyForConsent, shortLiveCoverage, shortLiveRunning, shortLiveRuntimeMeaning, shortLiveRetirementMeaning, shortLiveSelectionSignature, shortLivePreparationMatches,
  shortLiveFilterCandidates, shortLiveIsBoundedCandidate, shortLivePreparationWindow, shortLivePreviousSelection,
  normalizeShortLiveFuturesPolicy, shortLiveProtectionLabel, shortLiveFuturesIncidentLabel,
} from "./shortLiveTestModel.js";
import "./ShortLiveTestPanel.css";
import RealtimeMonitor from "./RealtimeMonitor.jsx";
import ContinuousMonitor from "./ContinuousMonitor.jsx";
import TossCashOperationPanel from "./TossCashOperationPanel.jsx";
import OperatingSummary from "./OperatingSummary.jsx";
import {restoreOperatingProfile} from "./operatingProfile.js";
import {projectRealtimeMonitor} from "./realtimeMonitorModel.js";
import "./MonitorWorkspace.css";
import { createNestedTabs } from "../../../packages/design/nested-tabs.js";
import { createVisibleStatusPoll } from "./visibleStatusPoll.js";
import { ordinaryRuntimeActive } from "./statusTruth.js";
import { createOperationPreviewTable } from "../../../packages/design/operation-preview.js";
import "../../../packages/design/operation-preview.css";

const PreviewTable = createOperationPreviewTable(React);
const MonitorTabs = createNestedTabs(React);
const MONITOR_TABS = Object.freeze([
  { id: "ordinary", label: "실행 중인 전략과 거래소" },
  { id: "trial", label: "주문 연결 시험" },
  { id: "toss", label: "토스 현금 운용" },
]);

const defaultApi = { snapshot: getShortLiveTestSnapshot, catalog: getShortLiveTestCatalog, prepare: prepareShortLiveTest, start: startShortLiveTest, stop: stopShortLiveTest };
const money = (value) => value === null || value === undefined ? "미확인" : `${new Intl.NumberFormat("ko-KR").format(value)}원`;
const date = (value) => { const parsed = new Date(value); return value && !Number.isNaN(parsed.getTime()) ? parsed.toLocaleString("ko-KR", { timeZone: "Asia/Seoul" }) : "미기록"; };
const kindLabel = (kind) => kind === "portfolio" ? "포트폴리오" : "인스턴스";
const compactHash = (value) => value ? `${value.slice(0, 10)}…${value.slice(-6)}` : "원본 해시 없음";
const remainingTime = (seconds) => `${Math.floor(seconds / 60)}분 ${seconds % 60}초`;
const futuresPrice = (value) => value === null || value === undefined || value <= 0 ? "미확인" : `${new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 8 }).format(value)} USDT`;
const preparedTargetCells = (target) => [
  sanitizeShortLiveText(target.label || target.selectionKey || target.id || "선택 대상"),
  (Array.isArray(target.routes) && target.routes.length ? target.routes : [target.route]).filter(Boolean)
    .map((id) => SHORT_LIVE_ROUTES.find((route) => route.id === id)?.label || sanitizeShortLiveText(id)).join(" / "),
  (Array.isArray(target.timeframes) && target.timeframes.length ? target.timeframes : [target.timeframe]).filter(Boolean)
    .map(sanitizeShortLiveText).join(" / "),
].map(item => item || "미확인");

function Blockers({ values = [], label = "진행을 막는 사유" }) {
  const rows = [...new Set(values)];
  return rows.length ? <div className="short-live-blockers" role="status" aria-label={label}><strong>{label}</strong><ul>{rows.map((row) => <li key={row}>{shortLiveBlockerLabel(row)}</li>)}</ul></div> : null;
}

function MarketDataArchiveStatus({ value }) {
  const routes = SHORT_LIVE_ROUTES.map(route => {
    const samples = Array.isArray(value?.[route.id]) ? value[route.id] : [];
    if (!samples.length) return null;
    const count = key => samples.every(row => Number.isSafeInteger(row?.[key]) && row[key] >= 0)
      ? samples.reduce((total, row) => total + row[key], 0) : null;
    const saved = count("saved"), failed = count("failed"), dropped = count("dropped"), pending = count("pending");
    const needsReview = samples.some(row => row?.failed > 0 || row?.dropped > 0 || Boolean(row?.lastError));
    return { ...route, routeLabel: route.label, saved, failed, dropped, pending, needsReview,
      label: needsReview ? "봉 보관 확인 필요" : pending > 0 ? "저장 대기" : saved > 0 ? `${saved.toLocaleString("ko-KR")}개 보관` : saved === 0 ? "아직 보관 없음" : "보관 상태 미확인" };
  }).filter(Boolean);
  if (!routes.length) return null;
  const needsReview = routes.some(route => route.needsReview);
  return <details className="ts-disclosure market-data-archive-status">
    <summary className="ts-disclosure-summary"><span>수집 봉 보관</span><span className={needsReview ? "monitor-tone-warning" : "monitor-tone-neutral"}>{needsReview ? "봉 보관 확인 필요" : "보관 내역 보기"}</span></summary>
    <div className="ts-disclosure-body">
      <p className="workflow-copy">수신한 공개 완성봉의 보관 상태입니다. 거래 성공이나 검증 데이터 발행을 뜻하지 않습니다.</p>
      <ul>{routes.map(route => <li key={route.id}><strong>{route.routeLabel}</strong><span className={route.needsReview ? "monitor-tone-warning" : "monitor-tone-neutral"}>{route.label}</span><small>보관 {route.saved ?? "미확인"} · 대기 {route.pending ?? "미확인"} · 실패 {route.failed ?? "미확인"} · 누락 {route.dropped ?? "미확인"}</small></li>)}</ul>
    </div>
  </details>;
}

export default function ShortLiveTestPanel({ api = defaultApi, initialSnapshot, pollMs = 5000, activeView = true, legacyWorkspace = null, viewMode = "setup", operationalSnapshot = {}, onOpenMonitor, onOpenSetup, onOpenExecution }) {
  const [snapshot, setSnapshot] = useState(() => normalizeShortLiveSnapshot(initialSnapshot));
  const [fresh, setFresh] = useState(false);
  const [receivedAt, setReceivedAt] = useState(null);
  const [selection, setSelection] = useState([]);
  const [durationHours, setDurationHours] = useState(6);
  const [futuresLeverage, setFuturesLeverage] = useState("1");
  const [futuresStopLossPercent, setFuturesStopLossPercent] = useState("");
  const [routeFilter, setRouteFilter] = useState("ALL");
  const [timeframeFilter, setTimeframeFilter] = useState("ALL");
  const [kindFilter, setKindFilter] = useState("ALL");
  const [profileFilter, setProfileFilter] = useState("ALL");
  const [now, setNow] = useState(Date.now);
  const [busy, setBusy] = useState("");
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [pollError, setPollError] = useState("");
  const [catalogError, setCatalogError] = useState("");
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [catalogReady, setCatalogReady] = useState(false);
  const [preparedSelection, setPreparedSelection] = useState("");
  const [preparedAuthority, setPreparedAuthority] = useState("");
  const [unknownMutation, setUnknownMutation] = useState("");
  const [showLegacy, setShowLegacy] = useState(false);
  const [legacyVisited, setLegacyVisited] = useState(false);
  const [selectedMonitorTab, setMonitorTab] = useState(null);
  const monitorPanelId = React.useId();
  const mounted = useRef(false);
  const pollFlight = useRef(null);
  const visiblePoll = useRef(null);
  const catalogFlight = useRef(null);
  const displayCatalog = useRef(snapshot.catalog);
  const snapshotVersion = useRef(0);
  const mutationPending = useRef(false);
  const profileRestored = useRef(false);
  const futuresPolicy = { leverage: futuresLeverage, marginMode: "ISOLATED", stopLossPercent: futuresStopLossPercent };
  const selectionSignature = shortLiveSelectionSignature(snapshot.catalog, selection, durationHours, futuresPolicy);
  const active = shortLiveRunning(snapshot);
  // The status reader observes a drained worker's natural exit. Keep it even
  // off-screen until a verified terminal result, including uncertain replies.
  const observationRequired = active || Boolean(busy || unknownMutation || pollError);
  const locked = Boolean(busy) || catalogLoading || active || unknownMutation;
  const coverage = useMemo(() => shortLiveCoverage(snapshot.catalog), [snapshot.catalog]);
  const visibleCandidates = useMemo(() => shortLiveFilterCandidates(snapshot.catalog, {
    route: routeFilter, timeframe: timeframeFilter, kind: kindFilter, profile: profileFilter,
  }), [snapshot.catalog, routeFilter, timeframeFilter, kindFilter, profileFilter]);
  const selectedCandidates = snapshot.catalog.filter((row) => selection.includes(row.selectionKey));
  const hasFutures = selectedCandidates.some((row) => row.routes.includes("BINANCE_USDM_FUTURES"));
  const futuresPolicyValid = !hasFutures || normalizeShortLiveFuturesPolicy(futuresPolicy) !== null;
  const unresolvedSelections = new Set(selection.filter((key) => selectedCandidates.filter((row) => row.selectionKey === key).length !== 1));
  const hiddenSelectionCount = selection.filter((key) => !unresolvedSelections.has(key)
    && !visibleCandidates.some((row) => row.selectionKey === key)).length;
  const canPrepare = !locked && fresh && catalogReady && selection.length > 0 && !unresolvedSelections.size && futuresPolicyValid;
  const visiblePreparation = busy === "prepare" ? null : snapshot.prepared;
  const blockedRoutes = (visiblePreparation?.brokerReadiness ?? []).filter((row) => row.blockers.length > 0);
  const blockedRouteReasons = new Set(blockedRoutes.flatMap((row) => row.blockers));
  const generalPreparationBlockers = (visiblePreparation?.blockers ?? []).filter((code) => !blockedRouteReasons.has(code));
  const preparationWindow = shortLivePreparationWindow(snapshot.prepared, now);
  const preparationValid = preparationWindow.status === "VALID";
  const preparedScopeMatches = shortLivePreparationMatches(snapshot.prepared, snapshot.catalog, selection, durationHours, futuresPolicy);
  const previousSelection = catalogReady ? shortLivePreviousSelection(snapshot.prepared, snapshot.catalog) : null;
  const canStart = !busy && !catalogLoading && catalogReady && !unknownMutation && shortLiveReadyForConsent(snapshot, {
    fresh, selectionUnchanged: preparedSelection === selectionSignature, preparedAuthority,
    preparedScopeMatches,
    now,
  });

  const acceptStatus = useCallback((value) => {
    const next = mergeShortLiveSnapshot(value, displayCatalog.current);
    displayCatalog.current = next.catalog;
    setSnapshot(next);
    return next;
  }, []);

  const refreshCatalog = useCallback(async () => {
    if (catalogFlight.current) return catalogFlight.current;
    setCatalogLoading(true); setCatalogReady(false); setCatalogError("");
    const flight = (async () => {
      try {
        const value = await api.catalog();
        if (!mounted.current) return;
        const catalog = normalizeShortLiveSnapshot(value).catalog;
        displayCatalog.current = catalog;
        setSnapshot((current) => ({ ...current, catalog }));
        setCatalogReady(true);
      } catch (failure) {
        if (mounted.current) setCatalogError(shortLiveBlockerLabel(failure?.message));
      }
    })();
    catalogFlight.current = flight;
    try { await flight; }
    finally {
      if (catalogFlight.current === flight) catalogFlight.current = null;
      if (mounted.current) setCatalogLoading(false);
    }
  }, [api]);

  const refresh = useCallback(async ({ forceFresh = false } = {}) => {
    if (pollFlight.current) {
      if (!forceFresh) return pollFlight.current;
      await pollFlight.current;
    }
    if (!forceFresh && mutationPending.current) return;
    const version = snapshotVersion.current;
    const flight = (async () => {
      try {
        const value = await api.snapshot();
        if (!mounted.current || version !== snapshotVersion.current) return;
        const next = acceptStatus(value);
        setFresh(true); setPollError(""); setReceivedAt(Date.now());
        return next;
      } catch (failure) {
        if (mounted.current && version === snapshotVersion.current) { setFresh(false); setPollError(shortLiveBlockerLabel(failure?.message)); }
      }
    })();
    pollFlight.current = flight;
    try { return await flight; }
    finally { if (pollFlight.current === flight) pollFlight.current = null; }
  }, [api, acceptStatus]);

  useEffect(() => {
    mounted.current = true;
    refreshCatalog();
    return () => { mounted.current = false; };
  }, [refreshCatalog]);

  useEffect(() => {
    const observer = createVisibleStatusPoll({ refresh, intervalMs: pollMs,
      activeView, observationRequired, invalidate: () => setFresh(false) });
    visiblePoll.current = observer;
    return () => { observer.dispose(); visiblePoll.current = null; };
  }, [refresh, pollMs]);

  useEffect(() => {
    visiblePoll.current?.update({ activeView, observationRequired });
  }, [activeView, observationRequired]);

  useEffect(() => {
    if (!snapshot.prepared || active) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [snapshot.prepared?.expiresAt, active]);

  useEffect(() => {
    if (profileRestored.current || !fresh || !catalogReady) return;
    profileRestored.current = true;
    const profile = snapshot.savedProfile;
    if (active || selection.length || !profile || !Array.isArray(profile.selections)) return;
    const restored = restoreOperatingProfile(profile, snapshot.catalog);
    if (!restored) {
      setMessage('저장된 설정의 전략 원본이 바뀌었습니다. 현재 목록에서 다시 선택해 주세요.');
      return;
    }
    setSelection(restored.selection); setDurationHours(restored.durationHours);
    setFuturesLeverage(String(profile.futuresPolicy?.leverage ?? 1));
    setFuturesStopLossPercent(profile.futuresPolicy ? String(profile.futuresPolicy.stopLossPercent) : '');
    setMessage('저장된 시험 설정을 불러왔습니다. 준비 검사는 현재 자료로 다시 진행합니다.');
  }, [fresh, catalogReady, snapshot.savedProfile, snapshot.catalog, active, selection.length]);

  function changeSelection(key) {
    if (locked) return;
    setSelection((rows) => rows.includes(key) ? rows.filter((item) => item !== key) : [...rows, key]);
    setPreparedSelection(""); setMessage("");
  }

  function restorePreviousSelection() {
    if (locked || !previousSelection) return;
    setSelection(previousSelection.selection);
    setDurationHours(previousSelection.durationHours);
    setFuturesLeverage(String(previousSelection.futuresPolicy?.leverage ?? 1));
    setFuturesStopLossPercent(previousSelection.futuresPolicy ? String(previousSelection.futuresPolicy.stopLossPercent) : "");
    setPreparedSelection(""); setPreparedAuthority(""); setError("");
    setMessage("이전 설정을 다시 선택했습니다. 자료·계좌 준비 검사로 현재 조건을 확인해 주세요.");
  }

  async function prepare() {
    if (!canPrepare || mutationPending.current) return;
    let body;
    try { body = buildShortLivePrepare(snapshot.catalog, selection, { ...SHORT_LIVE_DEFAULTS, durationHours, futuresPolicy }); }
    catch (failure) { setError(failure.message); return; }
    mutationPending.current = true; snapshotVersion.current += 1;
    setBusy("prepare"); setError(""); setMessage(""); setFresh(false);
    setPreparedSelection(""); setPreparedAuthority("");
    try {
      const result = await api.prepare(body);
      const returned = acceptStatus(result);
      const observed = await refresh({ forceFresh: true });
      if (returned.prepared && observed?.prepared
        && returned.prepared.preparationId === observed.prepared.preparationId
        && returned.prepared.scopeHash === observed.prepared.scopeHash
        && shortLivePreparationMatches(observed.prepared, observed.catalog, selection, durationHours, futuresPolicy)) {
        setPreparedSelection(selectionSignature);
        setPreparedAuthority(`${observed.prepared.preparationId}:${observed.prepared.scopeHash}`);
        setMessage("무주문 준비 결과를 확인했습니다. 차단 사유와 실제 시험 범위를 확인한 뒤 직접 시작해 주세요.");
      } else {
        setError("준비 응답과 현재 선택 범위를 정확히 연결하지 못했습니다. 상태를 확인하고 무주문 준비 검사를 다시 실행해 주세요.");
      }
    } catch (failure) {
      setPreparedSelection(""); setPreparedAuthority(""); setFresh(false);
      setError(shortLiveBlockerLabel(failure?.message));
      await refresh({ forceFresh: true });
    } finally { mutationPending.current = false; setBusy(""); }
  }

  async function start() {
    if (!canStart || mutationPending.current || shortLivePreparationWindow(snapshot.prepared).status !== "VALID") return;
    const prepared = snapshot.prepared;
    mutationPending.current = true; snapshotVersion.current += 1;
    setBusy("start"); setError(""); setMessage(""); setFresh(false);
    try {
      const result = await api.start({ preparationId: prepared.preparationId, scopeHash: prepared.scopeHash,
        confirmed: true, confirmationText: SHORT_LIVE_CONFIRMATION,
        ...(prepared.executionModelBinding?.overrideRequired ? { executionModelOverrideHash: prepared.executionModelBinding.bindingHash } : {}) });
      acceptStatus(result);
      setMessage("시작 요청을 보냈습니다. 실제 실행·주문·체결 상태는 실시간 감시에서 확인합니다.");
      await refresh({ forceFresh: true });
      onOpenMonitor?.();
    } catch (failure) {
      setFresh(false); setPreparedSelection(""); setPreparedAuthority("");
      if (failure?.knownPreMutationRejection === true) {
        setError(`시작 요청이 실행 전에 거절됐습니다. ${shortLiveBlockerLabel(failure?.message)}`);
      } else {
        setUnknownMutation("start");
        setError(`시작 결과 미확정 · 자동 재시도하지 않습니다. ${shortLiveBlockerLabel(failure?.message)}`);
      }
      await refresh({ forceFresh: true });
    } finally { mutationPending.current = false; setBusy(""); }
  }

  async function stop() {
    if (busy || mutationPending.current || unknownMutation === "stop" || !snapshot.runtime?.sessionId) return;
    mutationPending.current = true; snapshotVersion.current += 1;
    setBusy("stop"); setError(""); setMessage(""); setFresh(false);
    try {
      const result = await api.stop({ sessionId: snapshot.runtime.sessionId, reason: "사용자가 짧은 실거래 시험의 정상 중지를 요청함" });
      acceptStatus(result);
      setMessage("정상 중지를 요청했습니다. 신규 진입 차단·미체결 대조·실제 프로세스 종료가 확인될 때까지 상태를 확인합니다.");
      await refresh({ forceFresh: true });
    } catch (failure) {
      setFresh(false);
      if (failure?.knownPreMutationRejection === true) {
        setError(`중지 요청의 대상이 일치하지 않아 실행 전에 거절됐습니다. ${shortLiveBlockerLabel(failure?.message)}`);
      } else {
        setUnknownMutation("stop");
        setError(`중지 결과 미확정 · 반복 호출하지 않습니다. ${shortLiveBlockerLabel(failure?.message)}`);
      }
      await refresh({ forceFresh: true });
    } finally { mutationPending.current = false; setBusy(""); }
  }

  const monitorView = projectRealtimeMonitor(snapshot, {fresh, pollError, receivedAt, now:Date.now(), staleMs:Math.max(20000,pollMs*3)});
  const monitorTab = selectedMonitorTab || (shortLiveRunning(snapshot) && !ordinaryRuntimeActive(operationalSnapshot) ? "trial" : "ordinary");
  const monitorContent = viewMode === "monitor" ? <>
    <MonitorTabs ariaLabel="실시간 감시 종류" className="monitor-view-tabs ts-nested-tabs--single-row" value={monitorTab} options={MONITOR_TABS} onChange={setMonitorTab} panelIdPrefix={monitorPanelId} variant="compact" />
    <section role="tabpanel" id={monitorPanelId + "-ordinary"} aria-labelledby={monitorPanelId + "-tab-ordinary"} hidden={monitorTab !== "ordinary"} tabIndex={0}>
      <ContinuousMonitor snapshot={operationalSnapshot} onOpenExecution={onOpenExecution} visible={activeView && monitorTab === "ordinary"}/>
    </section>
    <section role="tabpanel" id={monitorPanelId + "-trial"} aria-labelledby={monitorPanelId + "-tab-trial"} hidden={monitorTab !== "trial"} tabIndex={0}>
      <div className="monitor-workspace-actions"><button className="secondary-button" type="button" onClick={onOpenSetup}>시험 설정·시작·중지</button><button className="secondary-button" type="button" onClick={refresh} disabled={Boolean(busy)}><RefreshCw size={15}/> 상태 새로 확인</button></div>
      {unknownMutation && <p role="alert" className="short-live-error">요청 결과 미확정 · 자동 재시도하지 않습니다. 시험 설정에서 동일 실행의 상태를 확인하세요.</p>}
      {error && <p role="alert" className="short-live-error">{error}</p>}
      <RealtimeMonitor snapshot={snapshot} fresh={fresh} pollError={pollError} receivedAt={receivedAt} staleMs={Math.max(20000,pollMs*3)}
        visible={activeView && monitorTab === "trial"}/>
      <MarketDataArchiveStatus value={snapshot.runtime?.marketDataArchive}/>
      <OperatingSummary report={snapshot.runtime?.completionReport}/>
    </section>
    <section role="tabpanel" id={monitorPanelId + "-toss"} aria-labelledby={monitorPanelId + "-tab-toss"} hidden={monitorTab !== "toss"} tabIndex={0}>
      {activeView && monitorTab === "toss" && <TossCashOperationPanel monitorOnly />}
    </section>
  </> : null;
  const currentRun = active || Boolean(unknownMutation) || (snapshot.runtime?.sessionId && snapshot.runtime.terminalVerified !== true);
  const runtimeObservation = <section className="panel" aria-label="짧은 실거래 시험 실행 관측"><div className="short-live-heading"><h3>실제 실행·손실·신호·주문 관측</h3><button type="button" className="secondary-button" onClick={stop} disabled={Boolean(busy) || unknownMutation === "stop" || !snapshot.runtime?.sessionId || snapshot.runtime?.terminalVerified === true}><Square size={16} /> 정상 중지 요청</button></div>
      {!snapshot.runtime ? <p>아직 실제 실행 기록이 없습니다.</p> : <><div className="short-live-run-status"><Clock3 size={18} /><strong>{snapshot.runtime.status}</strong><span>시작 {date(snapshot.runtime.startedAt)} · 예정 종료 {date(snapshot.runtime.endsAt)}</span></div>
        <p>소유 프로세스 {snapshot.runtime.ownerAlive === true ? "생존 확인" : snapshot.runtime.ownerAlive === false ? "현재 생존 아님" : "미확인"} · 신규 진입 {snapshot.runtime.newEntriesBlocked === true ? "차단" : snapshot.runtime.newEntriesBlocked === false ? "서버 범위 내 허용" : "미확인"} · 미확정 주문 {snapshot.runtime.unknownOrderCount ?? "미확인"}개 · 자연 종료 {snapshot.runtime.naturalExitObserved ? "관측됨" : "아직 미확인"}</p>
        <p>{shortLiveRetirementMeaning(snapshot.runtime)}</p>
        <Blockers values={snapshot.runtime.blockers} label="실행 중 확인할 사유" />
        <div className="short-live-table-wrap"><table><thead><tr><th>주문 경로</th><th>배정 자금 (증거금＋비용)</th><th>포지션 금액 (명목)</th><th>기준 손실 / 평가손실 / 중단선</th><th>상태</th></tr></thead><tbody>{snapshot.runtime.brokers.map((row, index) => <tr key={`${row.broker}:${index}`}><td>{SHORT_LIVE_ROUTES.find((route) => route.id === row.broker)?.label || row.broker}</td><td>{money(row.budgetKrw)}<small className="short-live-meta">거래소 합산 상한 {money(row.brokerBudgetKrw)}</small></td><td>{row.broker === "BINANCE_USDM_FUTURES" ? <>{money(row.committedCapitalKrw)} / {money(row.notionalExposureKrw)}<small className="short-live-meta">초기증거금 / 포지션 금액 (명목)</small><small className="short-live-meta">적용 {row.executionAccounting?.executionLeverage ?? "—"}배 · 비용 여유 {money(row.executionAccounting?.costReserveKrw)} · 배정 총예산 안에서 확보</small></> : <>{money(row.exposureKrw)}<small className="short-live-meta">현물 보유 금액</small></>}</td><td>{money(row.dailyRealizedLossKrw)} / {money(row.unrealizedLossKrw)} / {money(row.lossLimitKrw)}<small className="short-live-meta">{row.lossBasis === "ACCOUNT_NATIVE_EQUITY_DECLINE_AT_FRESH_FX" ? "시험 시작 대비 계좌 평가 감소 기준" : row.lossBasis === "EXACT_SCOPE_PNL" ? "시험 범위의 실제 손익 기준" : row.lossBasis === "SESSION_NATIVE_EQUITY_EXCLUDING_PRESERVED_SPOT_WITH_VERIFIED_FEES" ? "기존 보유 자산을 제외한 시험 평가 감소 기준" : "손실 산정 근거 미확인"}</small></td><td>{row.status || "미확인"}<small className="short-live-meta">수수료 {row.actualFeeKnown === true ? "확인됨" : "미확정"}</small></td></tr>)}</tbody></table></div>
        {snapshot.runtime.brokers.filter((row) => row.broker === "BINANCE_USDM_FUTURES").map((row) => <div key={`${row.broker}:protection`} className="short-live-futures-observation">
          <h4>선물 보호 주문·청산 관측</h4>
          {row.protections.length === 0 ? <p className="short-live-meta">아직 거래소 보호 주문 관측 기록이 없습니다. 보호가 확인됐다는 뜻이 아닙니다.</p> : <div className="short-live-table-wrap"><table><thead><tr><th>종목·방향</th><th>보호 상태</th><th>손절 발동 가격</th><th>관측 시각</th></tr></thead><tbody>{row.protections.map((protection, index) => <tr key={`${protection.symbol}:${protection.positionSide}:${index}`}><td>{protection.symbol} · {protection.positionSide}</td><td>{shortLiveProtectionLabel(protection.status)}<small className="short-live-meta">{protection.verified ? "거래소 대조 확인" : "현재 보호 확인 필요"}</small></td><td>{futuresPrice(protection.triggerPrice)}</td><td>{date(protection.observedAt)}</td></tr>)}</tbody></table></div>}
          {row.futuresPositions.map((position, index) => <p key={`${position.symbol}:${position.positionSide}:${index}`}>{position.symbol} · {position.positionSide} · Mark Price {futuresPrice(position.markPrice)} · 거래소 청산가 {futuresPrice(position.actualLiquidationPrice)} · {position.leverage ?? "미확인"}배</p>)}
          {row.futuresIncidents.map((incident, index) => <div key={`${incident.symbol}:${incident.type}:${index}`} className="short-live-blockers" role="status"><strong>{shortLiveFuturesIncidentLabel(incident.type)} · {incident.symbol}</strong><p>{incident.positionSide} · 수량 {incident.quantity ?? "미확인"} · {date(incident.observedAt)}</p><p>{incident.verified ? "거래소 사건 확인 · 신규 진입 중단 및 잔여 주문·포지션 대조" : "사건 근거 미확정 · 자동 재시작하지 않음"}</p></div>)}
        </div>)}
        <div className="short-live-table-wrap"><table><thead><tr><th>전략</th><th>시간봉</th><th>최근 신호</th><th>봉 평가 / 주문 시도 / 체결 관측</th><th>관측 의미</th></tr></thead><tbody>{snapshot.runtime.strategies.map((row, index) => <tr key={`${row.selectionKey}:${index}`}><td>{row.pluginId && row.symbol ? `${row.pluginId} · ${row.symbol}` : row.label || row.selectionKey}<small className="short-live-meta">{SHORT_LIVE_ROUTES.find((route) => route.id === row.route)?.label || row.route}</small></td><td>{row.timeframe}</td><td>{row.signal === "NOT_OBSERVED" ? "미관측" : row.signal || "미관측"}</td><td>{row.decisionCount ?? "미확인"} / {row.orderAttemptCount ?? "미확인"} / {row.fillObservationCount ?? "미확인"}</td><td>{shortLiveRuntimeMeaning(row, snapshot.runtime)}{row.internalAllocationTransferCount > 0 && <small className="short-live-meta">전략 간 내부 배분 {row.internalAllocationTransferCount}회 · 거래소 체결과 구분</small>}</td></tr>)}</tbody></table></div>
      </>}
    </section>;
  return <div className="short-live-workspace" aria-label={monitorContent ? "실시간 감시 작업공간" : "짧은 실거래 기능시험"}>
    {monitorContent ?? <>
    {currentRun && runtimeObservation}
    {!currentRun && <section className="panel monitor-compact-summary" aria-label="실행 관측">
      <div role="status"><strong>{monitorView.state.title}</strong>{monitorView.state.detail && <p>{monitorView.state.detail}</p>}</div>
      <button className="secondary-button" type="button" onClick={onOpenMonitor}>실시간 감시 열기</button>
    </section>}
    <section className="panel short-live-intro">
      <div className="short-live-heading"><div><p className="short-live-eyebrow">5~7시간 · 실제 주문 경로 확인</p><h2>짧은 실거래 기능시험</h2></div>
        <button type="button" className="secondary-button" onClick={refresh} disabled={Boolean(busy)}><RefreshCw size={16} /> 실행 상태 새로 확인</button></div>
      <div className="short-live-notice"><ShieldAlert size={19} /><span>준비 버튼은 주문을 보내지 않습니다. 실제 API 주문은 준비 결과를 확인하고 아래 시작 버튼을 직접 누른 뒤에만 요청합니다.</span></div>
      {snapshot.fixture && <p className="short-live-fixture" role="note">오프라인 화면 검사 · 표시 자료는 fixture이며 실계좌 조회·실주문 결과가 아닙니다.</p>}
      <p className="short-live-meta">상태 {snapshot.status} · 관측 {date(snapshot.observedAt)} · {fresh ? "최근 조회 성공" : "현재 상태 미확인 · 시작 차단"}</p>
      {error && <p className="short-live-error" role="alert">{error}</p>}
      {pollError && <p className="short-live-error" role="alert">상태 조회: {pollError}</p>}
      {message && <p className="short-live-message" role="status">{message}</p>}
      {unknownMutation && <p role="alert">요청 결과가 미확정입니다. 새 시작을 막고 기존 실행 상태를 읽기로 확인합니다. 필요하면 실행 중 시험의 정상 중지를 요청하세요.</p>}
      <Blockers values={snapshot.blockers} />
    </section>

    <details className="short-live-details ts-disclosure" open={!currentRun}>
      <summary>{currentRun ? "이번 실행 설정 확인" : "시험 설정"}</summary>
    <section className="panel"><h3>1. 거래소·시간봉·시험 대상 선택</h3>
      <p className="short-live-meta">준비 검사한 설정은 다음 실행에도 기억합니다. 동의와 실거래 시작은 저장하지 않습니다.</p>
      <button type="button" className="secondary-button" onClick={refreshCatalog} disabled={locked}><RefreshCw size={16} /> {catalogLoading ? "전략 원본 목록 확인 중…" : "전략 목록 새로 확인"}</button>
      {snapshot.prepared && <div className="short-live-restore">
        <button type="button" className="secondary-button" onClick={restorePreviousSelection} disabled={locked || !previousSelection}>이전 시험 설정 다시 선택</button>
        <span className="short-live-meta">{previousSelection ? "전략·시간·선물 설정만 불러옵니다. 현재 계좌 검사는 다시 진행합니다." : "전략 원본이 변경되었거나 목록을 확인하지 못했습니다. 현재 후보에서 다시 선택해 주세요."}</span>
      </div>}
      <p className="short-live-meta">전략 목록은 선택용입니다. 무주문 준비와 실제 시작에서는 원본과 현재 계좌 조건을 다시 확인합니다.</p>
      {catalogError && <p className="short-live-error" role="alert">전략 목록 조회: {catalogError}</p>}
      <div className="short-live-quick-filter">
        <button type="button" className="secondary-button" aria-pressed={timeframeFilter === "1h" && profileFilter === "BOUNDED" && routeFilter === "ALL" && kindFilter === "ALL"} onClick={() => { setTimeframeFilter("1h"); setProfileFilter("BOUNDED"); setRouteFilter("ALL"); setKindFilter("ALL"); }}><Clock3 size={16} /> 1시간봉 소액 후보 보기</button>
      </div>
      <div className="short-live-filters">
        <label>주문 경로<select aria-label="짧은 시험 주문 경로" value={routeFilter} onChange={(event) => setRouteFilter(event.target.value)}><option value="ALL">모든 경로</option>{SHORT_LIVE_ROUTES.map((row) => <option key={row.id} value={row.id}>{row.label}</option>)}</select></label>
        <label>시간봉<select aria-label="짧은 시험 시간봉" value={timeframeFilter} onChange={(event) => setTimeframeFilter(event.target.value)}><option value="ALL">모든 시간봉</option>{SHORT_LIVE_TIMEFRAMES.map((row) => <option key={row} value={row}>{row}</option>)}</select></label>
        <label>유형<select aria-label="짧은 시험 전략 유형" value={kindFilter} onChange={(event) => setKindFilter(event.target.value)}><option value="ALL">모든 유형</option><option value="instance">인스턴스</option><option value="portfolio">포트폴리오</option></select></label>
        <label>후보 구분<select aria-label="짧은 시험 후보 구분" value={profileFilter} onChange={(event) => setProfileFilter(event.target.value)}><option value="ALL">모든 후보</option><option value="BOUNDED">소액 배정금 100% 기능시험</option><option value="ORIGINAL">기존 원본·그 외 비중</option></select></label>
      </div>
      {(timeframeFilter === "1h" || selectedCandidates.some((row) => row.timeframes.includes("1h"))) && <div className="short-live-hourly-guide"><strong>1시간봉은 첫 완성봉을 받은 뒤 평가합니다</strong></div>}
      <p>신규 기능시험 후보는 배정된 소액 시험 자금의 100%를 사용합니다. 원래 5% 후보는 5% 그대로 적용합니다. 복수 전략은 배정 자금을 나누며 거래소별 총 10만원 한도는 유지합니다.</p>
      <p className="short-live-catalog-count">{catalogReady ? `현재 목록 ${visibleCandidates.length}개 / 전체 ${snapshot.catalog.length}개` : "전략 목록 미확인"} · 선택 {selection.length}개{hiddenSelectionCount > 0 ? ` · 필터 밖 선택 ${hiddenSelectionCount}개` : ""}</p>
      <div className="short-live-catalog" role="region" aria-label="짧은 시험 후보 목록" tabIndex={0}>
        {!catalogReady && <p>{catalogLoading ? "전략 원본 목록을 읽고 있습니다. 실행 상태는 별도로 계속 확인합니다." : "전략 목록을 확인하지 못했습니다. 목록을 다시 확인해야 준비할 수 있습니다."}</p>}
        {catalogReady && visibleCandidates.length === 0 && <p>이 조건에 정확히 연결된 후보가 없습니다. 다른 시간봉을 통과한 결과로 대체하지 않습니다.</p>}
        {visibleCandidates.length > 0 &&
          <table className="short-live-candidate-table" aria-label="짧은 시험 후보">
            <thead><tr><th scope="col">선택</th><th scope="col">후보 · 종목</th><th scope="col">거래 경로 · 구성</th><th scope="col">준비 상태</th></tr></thead>
            <tbody>{visibleCandidates.map((row, index) => {
              const checked = selection.includes(row.selectionKey);
              const inputId = `short-live-candidate-${index}`;
              return <tr key={row.selectionKey} className={checked ? "is-selected" : undefined}>
                <td><input id={inputId} type="checkbox" checked={checked} disabled={locked} onChange={() => changeSelection(row.selectionKey)} aria-label={`시험 대상 ${row.label}`} /></td>
                <th scope="row">
                  <label htmlFor={inputId}>{row.label}</label>
                  <small className="short-live-meta">{row.symbols.join(" · ") || "종목 미확인"} · {compactHash(row.kind === "portfolio" ? row.portfolioFileSha256 : row.artifactFileSha256)}</small>
                </th>
                <td>
                  {SHORT_LIVE_ROUTES.find((route) => route.id === row.route)?.label || row.route} · {row.timeframe} · {kindLabel(row.kind)}
                  <small className="short-live-meta">전략 {row.strategyCount}개{row.distinctPluginCount !== null ? ` · 플러그인 ${row.distinctPluginCount}종` : ""}</small>
                  {shortLiveIsBoundedCandidate(row) && <span className="short-live-profile-badge">소액 배정금 100% 후보</span>}
                  <small className="short-live-meta">진입 비중: {row.positionSizePercents.length ? `배정 자금 ${row.positionSizePercents.map((percent) => `${percent}%`).join(" / ")}` : "원본 비중 미확인"}{row.sourcePositionSizeWasDefaulted ? " · 원래 모델의 기본 비중" : ""}</small>
                </td>
                <td>
                  <strong className="short-live-candidate-state">{row.supported && row.available ? "준비 검사 대상" : "현재 시작 차단 · 준비 검사에서 사유 확인"}</strong>
                  <small className="short-live-meta">{row.evidenceMeaning}</small>
                  {row.blockers.length > 0 && <small className="short-live-meta">{row.blockers.map(shortLiveBlockerLabel).join(" · ")}</small>}
                </td>
              </tr>;
            })}</tbody>
          </table>
        }
      </div>
      <div className="short-live-selection" aria-label="선택한 시험 범위">
        <div className="short-live-heading"><strong>선택한 시험 범위 · {selection.length}개</strong>{selection.length > 0 && <button type="button" className="secondary-button" disabled={locked} onClick={() => { setSelection([]); setPreparedSelection(""); setMessage(""); }}>선택 모두 해제</button>}</div>
        {selection.length === 0 ? <p className="short-live-meta">위 목록에서 시험할 대상을 선택해 주세요.</p> : <ul>{selection.map((key) => {
          const matches = snapshot.catalog.filter((row) => row.selectionKey === key);
          const row = matches.length === 1 ? matches[0] : null;
          return <li key={key}><span><strong>{row?.label || "선택 원본 미확인"}</strong><span className="short-live-meta">{row ? `${row.timeframes.join(" · ")} · ${kindLabel(row.kind)} · ${row.symbols.join(" · ")}` : "원본을 정확히 하나로 확인하지 못했습니다. 해제 후 다시 선택해 주세요."}</span></span><button type="button" className="secondary-button" disabled={locked} onClick={() => changeSelection(key)} aria-label={`선택 해제 ${row?.label || "미확인 원본"}`}>해제</button></li>;
        })}</ul>}
        {catalogReady && unresolvedSelections.size > 0 && <p className="short-live-error" role="status">준비 검사 전에 확인할 수 없는 선택 {unresolvedSelections.size}개를 해제하세요.</p>}
        {hiddenSelectionCount > 0 && <p className="short-live-meta">필터 밖에 있는 선택도 준비 검사에 포함됩니다. 목록을 바꿔도 선택은 유지됩니다.</p>}
      </div>
      {catalogReady && <details className="short-live-details"><summary>전체 24조합의 후보·연결 현황</summary><div className="short-live-table-wrap"><table><thead><tr><th>경로</th><th>시간봉</th><th>유형</th><th>후보 / 준비 가능</th><th>현재 차단 사유</th></tr></thead><tbody>{coverage.map((row) => <tr key={`${row.route}:${row.timeframe}:${row.kind}`}><td>{row.routeLabel}</td><td>{row.timeframe}</td><td>{kindLabel(row.kind)}</td><td>{row.count} / {row.availableCount}</td><td>{row.blockers.length ? [...new Set(row.blockers.map(shortLiveBlockerLabel))].join(" · ") : "선택 후 현재 잔고·주문 조건 재검사"}</td></tr>)}</tbody></table></div></details>}
    </section>

    <section className="panel"><h3>2. 금액·시간 확인 후 무주문 준비</h3>
      <div className="short-live-limits"><label>시험 시간<select value={durationHours} disabled={locked} aria-label="실거래 시험 시간" onChange={(event) => { setDurationHours(Number(event.target.value)); setPreparedSelection(""); }}>{[5, 6, 7].map((hours) => <option key={hours} value={hours}>{hours}시간</option>)}</select></label><div className="short-live-limit-summary"><div><span>거래소별 자본 상한</span><strong>100,000원</strong></div><div><span>이번 시험 손실 중단 기준</span><strong>50,000원</strong></div><p>Binance 현물·선물은 같은 거래소 한도 안에서 합산합니다. 실제 잔고·최소 주문 조건이 우선하며, 여러 대상을 선택하면 배정 자금이 나뉩니다.</p></div></div>
      <p className="short-live-meta">손실은 시험 범위 손익 또는 계좌 평가 감소를 주기적으로 확인합니다. 수수료·펀딩비와 가격 급변·응답 지연 때문에 실제 손실이 중단 기준을 넘을 수 있습니다.</p>
      {hasFutures && <fieldset className="short-live-futures-policy" disabled={locked}>
        <legend>선물 레버리지·거래소 보호 손절</legend>
        <div className="short-live-futures-fields">
          <label>실제 적용 배수 (Binance 설정과 동일)<input type="number" min="1" max={Number.MAX_SAFE_INTEGER} step="1" value={futuresLeverage} aria-label="선물 기대 레버리지" onChange={(event) => { setFuturesLeverage(event.target.value); setPreparedSelection(""); }} /><small>정수로 입력하세요. 선택한 모든 종목의 실제 계좌 설정과 같아야 하며, 종목·명목 구간별 거래소 허용 배율과 담보·비용·보호 조건을 다시 검사합니다.</small></label>
          <label>보호 손절 가격 거리 (%)<input type="number" min="0" step="any" value={futuresStopLossPercent} placeholder="직접 입력" aria-label="선물 보호 손절 가격 거리 퍼센트" onChange={(event) => { setFuturesStopLossPercent(event.target.value); setPreparedSelection(""); }} /><small>진입 주문 기준 가격의 변동폭이며 증거금 손실률이 아닙니다.</small></label>
        </div>
        <p>격리 증거금만 지원합니다. 입력 배수는 Binance의 실제 설정과 같아야 하며, 준비 이후 설정이 바뀌면 신규 진입을 막습니다.</p>
        <details className="short-live-details"><summary>배정금과 포지션 계산 기준</summary>
          <p>배정 자금은 증거금, 진입·청산 수수료와 펀딩 예비금의 합계입니다.</p>
          <p>명목금액 = 배정액 ÷ (1/적용 배수 + 비용률). 증거금이 1만원이면 비용을 빼기 전 명목 금액은 2배에서 약 2만원, 10배에서 약 10만원입니다.</p>
          <p>전략의 최대 배수와 실제 적용 배수는 각각 확인합니다. 이 화면에서 거래소 배수나 증거금 설정을 변경하지 않습니다.</p>
        </details>
        <p className="short-live-meta">보호 손절은 Mark Price 기준의 거래소 STOP_MARKET 주문입니다. 보호 주문을 확인한 뒤 진입하며, 정상 종료 중에도 포지션이 남아 있으면 보호를 유지합니다. 손절 가격과 실제 체결 가격은 다를 수 있습니다. 급변·시장 갭·거래소 지연이나 장애 때는 손절이 청산보다 먼저 체결된다고 보장할 수 없습니다.</p>
        {!futuresPolicyValid && <p className="short-live-error" role="status">레버리지와 보호 손절 가격 거리를 입력해 주세요. 손절 거리는 0%보다 크고 100÷레버리지%보다 작아야 하며, 실제 청산가·증거금 조건은 서버가 추가 검사합니다. 기존 50% 손절은 2배·10배에서 사용할 수 없으며 자동으로 다른 값으로 바꾸지 않습니다.</p>}
      </fieldset>}
      <p>선택 {selection.length}개 · {durationHours}시간 · 자동 재시도 없음</p>
      <button type="button" className="primary-button" onClick={prepare} disabled={!canPrepare}>{busy === "prepare" ? "과거 자료·계좌·시세 준비 중…" : "자료·계좌 준비 검사 (주문 없음)"}</button>
      {visiblePreparation?.historyPreparation && <details className="ts-disclosure"><summary className="ts-disclosure-summary">과거 자료 준비 · {visiblePreparation.historyPreparation.ready ? '완료' : '확인 필요'}</summary><div className="ts-disclosure-body"><ul>{visiblePreparation.historyPreparation.streams?.map(row => <li key={`${row.provider}:${row.symbol}:${row.timeframe}`}>{row.symbol} · {row.timeframe} · {row.observedBars}/{row.requiredBars}봉 · {row.status === 'COMPLETE' ? '준비됨' : '자료 부족'}</li>)}</ul><p className="short-live-meta">공유 자료를 먼저 사용하고 부족한 구간만 수집합니다. 과거 자료를 실시간 평가 횟수로 계산하지 않습니다.</p></div></details>}
      <p className="short-live-meta">선택한 거래소 API에서 현재 잔고·보유 자산·미체결·시세를 다시 읽습니다. 주문이나 자금 이동은 하지 않습니다.</p>
      {visiblePreparation && !preparedScopeMatches && <p className="short-live-meta" role="status">아래는 마지막 준비 범위의 결과입니다. 현재 선택과 다르므로, 이전 설정을 다시 선택하거나 현재 범위로 새로 검사해 주세요.</p>}
      {blockedRoutes.length > 0 && <p role="status">{blockedRoutes.length}개 거래 경로에서 계좌 확인이 필요합니다.</p>}
      <Blockers values={generalPreparationBlockers} label={preparedScopeMatches ? "선택한 시험의 준비 차단 사유" : "마지막 준비 범위의 차단 사유"} />
      {visiblePreparation?.brokerReadiness?.length > 0 && <div className="short-live-readiness"><h4>거래소별 무주문 계좌 검사</h4>
        <p className="short-live-meta">마지막 계좌 검사 결과입니다. 시작 직전 재검사에서 실패하면 해당 결과와 확인 시각으로 갱신됩니다.</p>
        {visiblePreparation.brokerReadiness.map((row) => <div key={row.route} className="short-live-notice"><div>
          <strong>{SHORT_LIVE_ROUTES.find((route) => route.id === row.route)?.label || row.route} · {row.ready ? "계좌 검사 통과" : "계좌 검사 확인 필요"}</strong>
          {row.checkedAt && <p className="short-live-meta">마지막 계좌 확인 {date(row.checkedAt)}</p>}
          {row.fundingBasis === "AVAILABLE_QUOTE_ONLY" && <p>주문 가능 잔고 {row.availableQuoteNative === null ? "미확인" : new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 8 }).format(row.availableQuoteNative)} {row.quoteCurrency} · 이번 경로 배정 가능 {money(row.effectiveRouteBudgetKrw)}</p>}
          {row.preservedAssetSymbols.length > 0 && <p>기존 보유 보호: {row.preservedAssetSymbols.join(", ")} · 시험 주문 자금으로 포함하지 않습니다.</p>}
          {row.observedFuturesSettings && <p>현재 선물 설정: {row.observedFuturesSettings.marginMode || "미확인"} · {row.observedFuturesSettings.leverage ?? "미확인"}배 · {row.observedFuturesSettings.positionMode || "포지션 모드 미확인"}</p>}
          {Object.entries(row.observedFuturesSettingsBySymbol).map(([symbol, setting]) => <p key={symbol}>{symbol}: {setting.marginMode || "미확인"} · {setting.leverage ?? "미확인"}배 · {setting.positionMode || "포지션 모드 미확인"}</p>)}
          <Blockers values={row.blockers} label="계좌 검사 차단 사유" />
        </div></div>)}
      </div>}
    </section>

    <section className="panel short-live-start"><h3>3. 준비된 범위로 실제 시험 시작</h3>
      {busy === "prepare" ? <p role="status">현재 선택한 범위의 검사 결과를 기다리고 있습니다.</p> : visiblePreparation ? <><p>{visiblePreparation.readyToStart && preparationValid ? "서버의 현재 준비 조건 충족" : "준비 조건 미충족"} · 확인한 범위가 바뀌면 다시 준비해야 합니다.</p>
        <details className="short-live-details"><summary>준비 식별 정보</summary>
          <dl><dt>준비 ID</dt><dd>{visiblePreparation.preparationId}</dd><dt>범위 해시</dt><dd><code>{visiblePreparation.scopeHash}</code></dd>
            {visiblePreparation.executionModelBinding?.bindingHash && <><dt>모형 결합 해시</dt><dd><code>{visiblePreparation.executionModelBinding.bindingHash}</code></dd></>}
          </dl>
        </details>
        {visiblePreparation.futuresPolicy && <p>확정 선물 범위: {visiblePreparation.futuresPolicy.leverage}배 · 격리 · 보호 손절 가격 거리 {visiblePreparation.futuresPolicy.stopLossPercent}%</p>}
        {visiblePreparation.executionModelBinding && <div className="short-live-meta"><strong>증거금 예산 기준 · 적용 {visiblePreparation.executionModelBinding.executionLeverage}배 · 원본 허용 상한 {visiblePreparation.executionModelBinding.maxLeverageMultiplier == null ? "미지정 (거래소 한도 별도 확인)" : `${visiblePreparation.executionModelBinding.maxLeverageMultiplier}배`}</strong>
          <PreviewTable title="선물 증거금·비용 추정" columns={["종목", "적용 / 최대 배수", "배정 자금", "초기증거금", "명목", "진입 수수료", "청산·펀딩 예비금"]}
            rows={visiblePreparation.brokerReadiness.flatMap(row => row.executionAccounting?.previews || []).map(row => [
              row.symbol, `${row.exchangeLeverage}배 / ${row.exchangeSymbolMaximumLeverage}배`, money(row.capitalBudgetKrw),
              money(row.initialMarginKrw), money(row.positionNotionalKrw), money(row.entryFeeEstimateKrw), money(row.costReserveKrw),
            ])} />
          <small>현재 가격의 수량 반올림 전 추정치입니다.</small>
        </div>}
        {visiblePreparation.executionModelBinding?.overrideRequired && <p className="short-live-error" role="status">선택 원본은 이 실제 거래 모형·배수로 검증된 증거가 없습니다. 아래 한 번의 시작 동의는 원본·적용 배수를 묶은 별도 기능시험에만 적용되며, 이전 Backtest/Paper 통과 결과를 재승인하지 않습니다.</p>}
        {!active && <div className={`short-live-expiry ${preparationValid ? "" : "is-expired"}`}><Clock3 size={17} /><span>{preparationValid ? `준비 유효시간 ${remainingTime(preparationWindow.remainingSeconds)} 남음` : preparationWindow.status === "EXPIRED" ? "준비 유효시간 만료 · 무주문 준비 검사를 다시 실행해 주세요." : "준비 유효시간 미확인 · 무주문 준비 검사가 필요합니다."}<small>유효 기한 {date(visiblePreparation.expiresAt)} · 시작 시 서버에서 다시 확인합니다.</small></span></div>}
        {preparedSelection !== selectionSignature && <p className="short-live-meta">현재 선택·시간·선물 보호 정책으로 무주문 준비 검사를 다시 실행해야 시작할 수 있습니다.</p>}
      </> : <p>아직 준비 결과가 없습니다. 먼저 시험 대상과 시간·금액을 확인해 주세요.</p>}
      <div className="short-live-consent" id="short-live-consent-summary">
        <strong>실제 자금으로 주문하며 손실이 발생할 수 있습니다.</strong>
        <p>아래 버튼을 누르면 지금 확인한 거래소·전략·시간·한도로 실거래 시작에 동의합니다. 주문은 전략 신호와 거래소 조건이 충족될 때 전송됩니다.</p>
        {visiblePreparation && <>
          <p>준비된 시험: {visiblePreparation.durationHours}시간 · 거래소별 자본 상한 {money(visiblePreparation.budgetKrwPerBroker)} · 손실 중단 기준 {money(visiblePreparation.lossKrwPerBroker)}</p>
          <PreviewTable title="동의할 시험 대상" columns={["전략", "거래 경로", "봉 주기"]}
            rows={visiblePreparation.targets.map(preparedTargetCells)} />
          {visiblePreparation.executionModelBinding?.overrideRequired && <p>동의 범위에 원본 검증 모형과 다른 기능시험 조건 적용이 포함됩니다.</p>}
          <small>Binance 현물·선물은 같은 한도를 공유합니다. 급변·체결 지연으로 손실 중단 기준을 넘을 수 있습니다.</small>
        </>}
      </div>
      <button type="button" className="primary-button short-live-real-start" onClick={start} disabled={!canStart} aria-describedby="short-live-consent-summary"><Play size={16} /> {busy === "start" ? "실제 시작 결과 확인 중…" : "동의하고 실거래 시작"}</button>
      <p className="short-live-meta">준비 결과·범위·원본·실제 계좌 조건은 서버가 다시 대조합니다. 이 확인은 성능 승급이나 전 계좌 실거래 승인이 아닙니다.</p>
    </section>

    </details>
    {!currentRun && runtimeObservation}
    </>}
    {legacyWorkspace && <section className="panel" hidden={Boolean(monitorContent)}>
      <button type="button" className="secondary-button" onClick={() => {
        setLegacyVisited(true);
        setShowLegacy(value => !value);
      }} aria-expanded={showLegacy}>{showLegacy ? "기존 개별 연결 시험 닫기" : "기존 개별 연결 시험 열기"}</button>
      {legacyVisited && <div hidden={!showLegacy || Boolean(monitorContent)}>
        {React.cloneElement(legacyWorkspace, { activeView: activeView && viewMode === "setup" && showLegacy })}
      </div>}
    </section>}
  </div>;
}
