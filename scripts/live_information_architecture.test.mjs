import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const appSource = await readFile(new URL("../src/App.jsx", import.meta.url), "utf8");
const functionalSource = await readFile(new URL("../src/FunctionalTestWorkspace.jsx", import.meta.url), "utf8");
const cryptoSource = await readFile(new URL("../src/CryptoFirstLivePanel.jsx", import.meta.url), "utf8");
const stylesSource = await readFile(new URL("../src/styles.css", import.meta.url), "utf8");

function between(source, start, end) {
  const startIndex = source.indexOf(start);
  const endIndex = source.indexOf(end, startIndex + start.length);
  assert.notEqual(startIndex, -1, `start marker not found: ${start}`);
  assert.notEqual(endIndex, -1, `end marker not found: ${end}`);
  return source.slice(startIndex, endIndex);
}

test("operator navigation follows the live decision sequence", () => {
  const navigation = between(appSource, "const navItems = [", "const pageProfiles =");
  const labels = [...navigation.matchAll(/\{ id: "[^"]+", label: "([^"]+)"/g)].map((match) => match[1]);
  assert.deepEqual(labels, [
    "실거래 점검",
    "운용 전략",
    "실거래 운용",
    "실시간 감시",
    "계좌·잔고",
    "주문·체결",
    "작업 상태",
    "작업 기록",
    "설정·진단",
  ]);

  const groups = between(appSource, "const navGroups = [", "function formatKeyValueMap");
  assert.match(groups, /label: "실거래", itemIds: \["overview", "gate", "automation", "monitor"\]/);
  assert.match(groups, /label: "조회", itemIds: \["accounts", "orders", "progress", "incidents"\]/);
  assert.match(groups, /label: "관리", itemIds: \["settings"\]/);
  assert.match(appSource, /aria-current=\{selectedNavRoot === item\.id \? "page" : undefined\}/);
  assert.match(appSource, /<h1 id="live-page-title">\{title\}<\/h1>/);
  assert.match(appSource, /aria-labelledby="live-page-title"/);
});

test("merged sections preserve old routes and keep broker testing separate from promotion", () => {
  assert.match(appSource, /const \[selectedNav, setSelectedNav\] = useState\(LIVE_STARTUP_ROUTE\)/);
  assert.doesNotMatch(appSource, /readGuidedFlowStep/);
  assert.match(appSource, /const route = liveNavigationRoute\(navId\)/);
  assert.match(appSource, /liveSectionTabs\(selectedNav\)/);
  assert.match(appSource, /<NestedTabs ariaLabel=.*? options=\{sectionTabs\} value=\{selectedNav\} onChange=\{onNavigate\}/);
  assert.match(appSource, /최초 연결이나 주문 경로 변경 때 사용하며, 실제 자금과 별도 시작 승인이 필요합니다/);
  assert.match(appSource, /증권사·거래소의 실제 주문 연결을 별도로 시험합니다/);
  assert.match(appSource, /aria-label="저장본 검증 단계"/);
  assert.match(appSource, /lifecycleTimeline\.map/);
});

test("operating events and technical records use one list, detail and filter workspace", () => {
  const records = between(appSource, "function IncidentAuditWorkspace", "function DoctorHistoryPanel");
  assert.match(records, /snapshot\.technical_logs \?\? snapshot\.audit/);
  assert.match(records, /snapshot\.durable_audit \?\? snapshot\.audit_events/);
  assert.equal((records.match(/<AuditPanel/g) || []).length, 1);
  assert.match(records, /!technical && snapshot\.doctor_diagnostics\?\.latest/);
  assert.match(records, /<DoctorHistoryPanel/);
  const audit = between(appSource, "function AuditPanel", "const AUDIT_PAYLOAD_SECRET_KEY");
  assert.match(audit, /aria-label="기록 종류"/);
  assert.match(audit, /onRecordTypeChange\(event\.currentTarget\.value\)/);
  assert.match(audit, /handleExportLogs/);
});

test("advanced one-shot diagnostics load only on explicit opening", () => {
  const automation = between(appSource, "function AutomationLauncherPanel", "function isCryptoStrategy");
  assert.match(automation, /title="전략 연결 진단 \(주문 없음\)"/);
  assert.match(automation, /onFirstOpen=\{\(\) => void refreshValidationPlan\(\)\}/);
  assert.doesNotMatch(automation, /useEffect\(\(\) => \{\s*void refreshValidationPlan/);
  assert.match(appSource, /if \(nextOpen && !hasOpened\) \{[\s\S]*?onFirstOpen\?\.\(\)/);
});

test("persistent hierarchy reads scoped status presentation, not an inferred global lock", () => {
  const environment = between(appSource, "function LiveEnvironmentBar", "function CompactDisclosure");
  assert.match(environment, /environmentStatus\(snapshot, context.id\)/);
  assert.match(environment, /safety.map/);
  assert.doesNotMatch(environment, /launchLocked|orderRouteEnabled/);
});

test("default pages prioritize decisions and move technical evidence into disclosures", () => {
  const workspace = between(appSource, "function WorkspaceContent", "function compactHash");
  const automation = between(workspace, 'if (selectedNav === "automation")', 'if (monitoringPage)');
  const gate = between(workspace, 'if (selectedNav === "gate")', 'if (selectedNav === "accounts")');
  const risk = between(workspace, 'if (selectedNav === "risk")', 'if (selectedNav === "incidents" || selectedNav === "audit")');
  const settings = between(workspace, 'if (selectedNav === "settings")', "<OperationsOverviewPage");

  assert.doesNotMatch(automation, /DeploymentContextPanel/);
  assert.match(automation, /title="실행 구성 요소·자동 상태 점검"[\s\S]*?<RuntimeComponentStatusPanel[\s\S]*?<WatchdogPanel[\s\S]*?<\/CompactDisclosure>/);
  assert.match(automation, /title="Binance 선물·자본 확대 도구"/);
  assert.match(workspace, /hidden=\{selectedNav !== "automation-batch"\}[\s\S]*?<RuntimeBatchLauncher/);
  assert.match(workspace, /selectedNav === "automation-toss" && <TossCashOperationPanel/);

  assert.doesNotMatch(gate, /DeploymentContextPanel|LivePromotionReadinessQueue|DataLineagePanel|PortfolioArtifactPanel/);
  assert.match(gate, /LivePreparationPanel/);
  assert.match(gate, /<CompactDisclosure[^>]*title="Backtester 전략 직접 연결">\s*<DirectStrategyPanel/);
  assert.match(gate, /\{!hasDeployment && directConnection\}[\s\S]*?<LivePreparationPanel[\s\S]*?선택할 전략이 없습니다\.[\s\S]*?\{hasDeployment && directConnection\}/);
  assert.match(gate, /title="운용 배포 상세 근거"/);

  assert.doesNotMatch(risk, /DeploymentContextPanel|WatchdogPanel/);
  assert.match(risk, /RiskUsagePanel/);
  assert.match(risk, /OperationalSafeguardsPanel/);
  assert.match(risk, /title="리스크 정책·재시도·선물 계산"/);

  assert.ok(settings.indexOf("BrokerConnectionAssistant") < settings.indexOf("CompactDisclosure"));
  assert.doesNotMatch(settings, /DoctorHistoryPanel|TossConnectionCheck|StockSessionGuide|ExternalResearchPanel/);
  assert.doesNotMatch(appSource, /TradingView|ExternalResearchPanel/);
  const accountWorkspace = between(workspace, 'if (selectedNav === "accounts")', 'if (selectedNav === "orders")');
  assert.doesNotMatch(accountWorkspace, /TossConnectionCheck|프로그램 기준 원장/);
  const brokerAssistant = between(appSource, "function BrokerConnectionAssistant", "function TelegramConnectionPanel");
  assert.match(brokerAssistant, /activeGroup === "toss" && \(\s*<TossConnectionCheck/);
  assert.match(appSource, /<FeatureHelp[^>]*>[\s\S]*?<StockSessionGuide \/>[\s\S]*?<\/FeatureHelp>/);
  assert.match(settings, /title="화면·레이아웃"[\s\S]*?AppearanceControlPanel[\s\S]*?<\/CompactDisclosure>/);
  assert.match(settings, /<CompactDisclosure title="텔레그램">\s*<TelegramConnectionPanel \/>\s*<\/CompactDisclosure>/);

  const overview = between(appSource, "function OperationsOverviewPage", "function RuntimeComponentStatusPanel");
  assert.doesNotMatch(overview, /DeploymentContextPanel/);
  assert.match(overview, /PreTradeDoctorPanel/);
  assert.match(overview, /LaunchReportPanel/);
  assert.match(overview, /title="시작 점검·실행 엔진 기술 근거"/);

  const accounts = between(appSource, "function UnifiedBrokerAccountPanel", "function OperationsReportPanel");
  assert.doesNotMatch(accounts, /onBaseline|현재 계좌를 기준 원장으로 승인/);
  assert.match(accounts, /onRefresh=\{onRefresh\}/);
  assert.match(accounts, /title="내 실계좌 구성"/);
});

test("functional tests expose explicit KIS and crypto routes without passive crypto mounting", () => {
  assert.match(appSource, /React\.lazy\(\(\) => import\("\.\/FunctionalTestWorkspace"\)\)/);
  assert.match(functionalSource, /React\.lazy\(\(\) => import\("\.\/CryptoFirstLivePanel"\)\)/);
  assert.match(functionalSource, /useState\("kis"\)/);
  assert.match(functionalSource, /if \(testRoute !== "kis"\) return undefined/);
  assert.match(functionalSource, /role="tablist" aria-label="기능시험 경로"/);
  assert.match(functionalSource, />\s*KIS 기간형\s*<\/button>/);
  assert.match(functionalSource, />\s*코인 2시간\s*<\/button>/);
  assert.match(functionalSource, /className="functional-test-safety-strip"/);
  assert.match(functionalSource, /<strong>승급 대상 아님<\/strong>/);
  assert.doesNotMatch(functionalSource, /LIVE · 실계좌|promotionEligible=false/);
  assert.match(functionalSource, /<span>계정 범위<\/span>/);
  assert.match(functionalSource, /<span>세션<\/span>/);
  assert.match(functionalSource, /<span>승인 계약<\/span>/);
  assert.match(functionalSource, /<span>API·전송<\/span>/);
  assert.match(functionalSource, /apiFailClosed[\s\S]*?"API 연결 미확인 · 전송 차단"/);
  assert.match(functionalSource, /시작마다 네이티브 45초 1회/);
  assert.match(functionalSource, /허가서 준비 즉시 전체 시험 기간이 시작됩니다/);
  assert.match(functionalSource, /활성 코인 lane은 탭 전환만으로 중지되지 않습니다/);
  assert.match(functionalSource, /workspace\.runtime\.functionalTestRunning[\s\S]*?먼저 ‘오늘 실행 정지’/);
  assert.match(functionalSource, /testRoute === "crypto" && !cryptoSafety\.safeToLeave/);
  assert.match(functionalSource, /exact terminal 상태가 모두 IDLE 또는 FINALIZED/);
  assert.match(functionalSource, /aria-controls="functional-test-kis-panel"/);
  assert.match(functionalSource, /aria-controls="functional-test-crypto-panel"/);
  assert.match(functionalSource, /role="tabpanel"/);
  assert.match(functionalSource, /handleRouteTabKeyDown/);
  assert.match(functionalSource, /<CryptoFirstLivePanel onSafetyStateChange=\{setCryptoSafety\} \/>/);
  assert.equal((functionalSource.match(/<CryptoFirstLivePanel/g) || []).length, 1);
  assert.match(cryptoSource, /<dt>계정 Fingerprint<\/dt>/);
  assert.match(cryptoSource, /safeTerminalStates = new Set\(\["IDLE", "FINALIZED"\]\)/);
  assert.match(cryptoSource, /onSafetyStateChange\?\.\(safetyState\)/);
  assert.doesNotMatch(functionalSource, /className="functional-test-boundary"/);
  assert.match(functionalSource, /aria-expanded=\{showBinding\}/);
});

test("workspace owns scrolling and disclosures remain keyboard-accessible", () => {
  assert.match(appSource, /aria-expanded=\{open\}/);
  assert.match(appSource, /aria-controls=\{contentId\}/);
  assert.match(appSource, /className="live-compact-disclosure__content"[\s\S]*?\{hasOpened \? children : null\}/);
  assert.match(stylesSource, /Cascade closure for the compact Live workspace/);
  assert.match(stylesSource, /\.page-view,[\s\S]*?overflow: auto !important/);
  assert.match(stylesSource, /\.live-compact-disclosure__trigger:focus-visible/);
});

test("passive panels avoid repeated layout work", () => {
  const editablePanels = between(appSource, "function ensurePanelHandles", "applyAppearance(readAppearance())");
  assert.match(editablePanels, /panel\.dataset\.layoutEnhanced = "true"/);
  assert.match(editablePanels, /panel\.dataset\.layoutEnhanced !== "true"/);
  assert.match(editablePanels, /new MutationObserver\(\(\) => enhancePanels\(\)\)/);
  assert.match(editablePanels, /if \(Math\.abs\(restoredOffset\.x\) > 0 \|\| Math\.abs\(restoredOffset\.y\) > 0\)/);
  assert.match(stylesSource, /:root\[data-program="live-trader"\] \.topbar \{[\s\S]*?backdrop-filter: none;/);
});

test("single-axis resizing freezes its orthogonal axis without persisting peer geometry", () => {
  const editor = between(appSource, "function useEditablePanels", "function App()");
  assert.match(editor, /panel\.style\.width = `\$\{bounds\.width\}px`/);
  assert.match(editor, /panel\.style\.height = `\$\{bounds\.height\}px`/);
  assert.match(editor, /peerInlineDimensions = new Map/);
  assert.match(editor, /slot\.element\.style\.width = original\.width/);
  assert.match(editor, /slot\.element\.style\.height = original\.height/);
  assert.doesNotMatch(editor, /stored\[panelLayoutKey\(slot\.element\)\]/);
});
