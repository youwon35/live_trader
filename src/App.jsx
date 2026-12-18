import { markTaskNotificationEventsRead, readTaskNotificationEvents } from "../../../packages/design/task-notifications.js";
import { createNotificationCenter } from "../../../packages/design/notification-center.js";
import { loadNotificationState, markNotificationEventsRead, notificationView, saveNotificationState } from "../../../packages/design/notification-state.js";
import "../../../packages/design/notification-center.css";
import "./AuditPanel.css";
import { applyLiveNotificationSnapshot, governanceIntegrityOk, recordLiveSettingResult, recordLiveStartResult } from "./liveNotificationState.js";
import { settingActionResult } from "./settingActionResult.js";
import appIcon from "../assets/app-icon.svg";
import { runDoctorChecks, DOCTOR_CHECK_LABELS, doctorCategorySummary, doctorHistoryPresentation, launchConditionPresentation, deploymentMetadataLabel, diagnosticSafetyContext, preflightCheckPresentation, ordinarySafetyPresentation } from "./diagnosticPresentation.js";
import RuntimeBatchLauncher from "./RuntimeBatchLauncher.jsx";
import { FeatureHelp } from "./FeatureHelp.jsx";
import TossAccountSelection from "./TossAccountSelection.jsx";
import { StockSessionGuide } from "./components/StockSessionGuide.jsx";
import TossCashOperationPanel from "./TossCashOperationPanel.jsx";
import ReconciliationChanges from "./ReconciliationChanges.jsx";
import HoldingOrigins from "./HoldingOrigins.jsx";
import { submitReconciliationReview } from "./reconciliationReviewApi.js";
import RuntimeSharedCashExecution from "./RuntimeSharedCashExecution.jsx";
import PortfolioManagementReads from "./PortfolioManagementReads.jsx";
import CapitalGrantAdjustmentPanel from "./CapitalGrantAdjustmentPanel.jsx";
import DataMaintenancePanel, { useDataMaintenance } from "./DataMaintenancePanel.jsx";
import CoordinationRetirementNote from "./CoordinationRetirementNote.jsx";
import SharedOrderHaltControls from "./SharedOrderHaltControls.jsx";
import StartupProgress, { useStartupProgress } from "./StartupProgress.jsx";
import { startupAccountObservation, startupStrategyObservation } from "./startupProgressModel.js";
import { createSnapshotResponseGate, createSnapshotReadCoordinator, initialAccountRefreshState, accountRefreshResultState, accountObservationView } from "./snapshotRefreshState.js";
import { environmentStatus, ordinaryEntryStatus, ordinaryRuntimeActive, ordinaryRuntimeKnown, activeOrderCountLabel, brokerAccountObservation } from "./statusTruth.js";
import { RunningSelection, PreflightChanges, NoOrderExplanation, StopEffects, ReconciliationEvidence, CapitalAllowance, DeploymentChanges, OrderInvestigation, OperatorNoteEditor } from "./OperatorInsights.jsx";
import DirectStrategyPanel from "./DirectStrategyPanel";
import { runtimeRows, runtimeForDeployment, runningDeploymentIds, artifactIsRunning, runtimeActionInProgress, runningRuntimeIdentity } from "./runtimeSelection.js";
import { operationAccountConflict, operationRuntimeActivity, operationRuntimeForContext, operationRuntimeProfile, operationRuntimeStopScope } from "./operationWorkspaceRuntime.js";
import { runtimeOperationReason } from "./runtimeOperationReasons.js";
import { observeRuntimeAction, readRuntimeActionRecovery, readRuntimeActionResult, writeRuntimeActionRecovery } from "./runtimeActionRecovery.js";
import { kisStopCleanupView, kisCleanupBlocksStart, kisManualStartPathSupported } from "./kisStopCleanup.js";
import { KIS_PREPARATION_LABELS, kisSessionStatusMessage } from "./kisNativePreparation.js";
import KisNativePreparationPanel from "./KisNativePreparationPanel.jsx";
import MarketGapPreparationPanel from "./MarketGapPreparationPanel.jsx";
import OperationalChecklistPanel from "./OperationalChecklistPanel";
import { ordinaryExecutionView, recordedReconciliation, verifiedCanaryExecution } from "./executionAvailability.js";
import * as React from "react";
import { createPortal } from "react-dom";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  BadgeCheck,
  Bell,
  CircleStop,
  Clock3,
  Download,
  FileClock,
  LayoutDashboard,
  ListChecks,
  Lock,
  LockKeyhole,
  Moon,
  Network,
  Palette,
  PanelLeft,
  Pause,
  Play,
  Power,
  Radio,
  RefreshCw,
  RefreshCcw,
  Save,
  Search,
  Settings,
  ShieldAlert,
  ShieldCheck,
  SlidersHorizontal,
  Star,
  Sun,
  TerminalSquare,
  Trash2,
  Unlock,
  WalletCards,
} from "lucide-react";
import {
  cancelOrder,
  evaluateValidationSmallLive,
  engageNativeEmergencyStop,
  getEnvSettings,
  getNativeEmergencyStopStatus,
  getSnapshot,
  getTelegramConnection,
  getTelegramDeliveryStatus,
  getNotificationCenterState,
  writeNotificationCenterState,
  getUiSettings,
  getValidationSmallLive,
  getRuntimeActionReceipt,
  isApiConnectionFailure,
  isApiRequestTimeout,
  isSafetyConfirmationCancelled,
  loadArtifactMetadata,
  loadSharedSearchPresets,
  applyBinanceFuturesSettings,
  previewBinanceFuturesOrderRisk,
  previewBinanceFuturesSettings,
  previewBinanceFuturesFillSoak,
  registerSafetyConfirmationPresenter,
  registerMarketGapPresenter, prepareMarketGapsForStart, continueMarketGapPreparation,
  cancelMarketGapPreparation, cancelAllMarketGapPreparations,
  registerKisPreparationPresenter,
  cancelKisStartPreparation,
  cancelAllKisStartPreparations,
  runFinalPreflight,
  runReconciliation,
  startContinuousRuntime,
  startBinanceFuturesFillSoak,
  stopContinuousRuntime,
  stopBinanceFuturesFillSoak,
  runWatchdog,
  retryOrder,
  setFlag,
  setChecklistItem,
  setStrategyLifecycle,
  setAutomationProfile,
  syncExecutionEvents,
  setRetryPolicy,
  setRiskSetting,
  saveUiSettings,
  migrateSharedSearchPresets,
  saveSharedSearchPreset,
  removeSharedSearchPresets,
  updateArtifactMetadata,
  saveEnvSettings,
  submitTestIntent,
} from "./api";
import {
  futuresRiskLeverageMaximum,
  futuresRiskStrategyDefaults,
  isFuturesRiskStrategy,
  shouldHydrateRiskStrategy,
} from "./futuresRiskSimulator";
import { livePollingIntervals } from "./polling";
import { createVisibleStatusPoll } from "./visibleStatusPoll.js";
import { executionApprovalLabel, strategyLifecycleRank } from "../../../packages/design/strategy-progress.js";
import { readArtifactLifecycle } from "../../../packages/design/artifact-lifecycle.js";
import { buildLiveStrategyProgress, liveDeploymentLifecycleLabel, liveStrategyLifecycleStage, liveStrategyValidationStage, liveStrategyPhaseFilter, liveStrategyPhaseId, liveStrategyPhaseLabel, liveStrategyPhaseOptions, liveStrategyProgressLabel, liveRuntimeModeLabel } from "./strategyProgressDisplay.js";
import { LIVE_STARTUP_ROUTE, isLiveOperationRoute, liveNavigationRoot, liveNavigationRoute, liveSectionTabs } from "./liveNavigation.js";
import { liveReconciliationDisplay, liveExecutionDisplay, liveLedgerDisplay, liveReconciliationIssues, liveBrokerBalanceDisplay } from "./liveReconciliationDisplay.js";
import {
  buildRetryMatrix,
  projectAccountReconciliation,
  projectExecutionQuality,
  isOrderFillEvent,
  orderDetailPresentation,
  projectOrderTimeline,
} from "./liveWorkspaceModel";
import {
  createStartupAccountRead,
  createAccountRefreshCoordinator,
} from "./accountRefresh";
import {
  buildCurrentDeploymentOptions,
  deploymentContextMatchesPreflight,
  deploymentRuntimeProfile,
  governedDeploymentIdentity,
  strategyDeploymentIdentity,
} from "./deploymentSelection";
import { buildOrderCsvRows, ORDER_CSV_COLUMNS } from "./orderCsv";
import { createActionButton } from "../../../packages/design/action-button.js";
import { createAllocationWorkspace } from "../../../packages/design/allocation-workspace.js";
import { createSharedFxReferencePanel } from "../../../packages/design/shared-fx-reference.js";
import { liveAllocationAccounts } from "./accountAllocation.js";
import { createAppearanceSettingsSection } from "../../../packages/design/settings-section.js";
import { BROKER_CONNECTION_PROVIDERS, createProviderConnectionUI } from "../../../packages/design/provider-connection-settings.js";
import "../../../packages/design/provider-connection-settings.css";
import {
  formatBarCountdown,
  nextClosedBarSummary,
} from "../../../packages/design/bar-schedule.js";
import {
  LAYOUT_RESIZE_DIRECTIONS,
  applyLayoutTransformOffset,
  captureLayoutPeerDimensions,
  clearLayoutTransformOffset,
  freezeLayoutPeerDimensions,
  layoutAlignedOffset,
  layoutDropTarget,
  layoutElementOverlapsPeers,
  layoutVisiblePeers,
  LAYOUT_EDIT_EXIT_EVENT,
  repairLayoutPanelOverlaps,
  layoutSwapDimensions,
  layoutSwapOffsets,
  readLayoutTransformOffset,
} from "../../../packages/design/layout-editing.js";
import { createNestedTabs } from "../../../packages/design/nested-tabs.js";
import { createMasterDetailLog } from "../../../packages/design/master-detail-log.js";
import { createStatusPill } from "../../../packages/design/status-pill.js";
import { createTelegramReconnectController } from "../../../packages/design/telegram-connection-status.js";
import { createTelegramSettingsUI } from "../../../packages/design/telegram-settings-panel.js";
import {
  createEmptyState,
  createIconButton,
  createMetricCard,
  createMetricGrid,
  createPanelHeader,
  createStatusRow,
  createToggleSwitch,
  semanticSurfaceProps,
} from "../../../packages/design/ui-primitives.js";
import {
  createStrategySearchPreset,
  mergeStrategySearchPresets,
  normalizeStrategySearchPresetDocument,
} from "../../../packages/trading-contracts/src/index.js";

const ActionButton = createActionButton(React);
const AppearanceSettingsSection = createAppearanceSettingsSection(React);
const AllocationWorkspace = createAllocationWorkspace(React);
const SharedFxReferencePanel = createSharedFxReferencePanel(React);
const MasterDetailLog = createMasterDetailLog(React);
const StatusPill = createStatusPill(React);
const { TelegramSettingsPanel, TelegramConnectionSummary, TelegramSettingsGroup } = createTelegramSettingsUI(React);
const EmptyState = createEmptyState(React);
const IconButton = createIconButton(React);
const MetricCard = createMetricCard(React);
const MetricGrid = createMetricGrid(React);
const NestedTabs = createNestedTabs(React);
const PanelHeader = createPanelHeader(React);
const SharedStatusRow = createStatusRow(React);
const ToggleSwitch = createToggleSwitch(React);
const FunctionalTestWorkspace = React.lazy(() => import("./FunctionalTestWorkspace"));
const ShortLiveTestPanel = React.lazy(() => import("./ShortLiveTestPanel.jsx"));
const OrderDiagnostics = React.lazy(() => import("./OrderDiagnostics.jsx"));
const BrokerReadiness = React.lazy(() => import("./BrokerReadiness.jsx"));
const navItems = [
  { id: "overview", label: "실거래 점검", icon: LayoutDashboard },
  { id: "automation", label: "자동매매", icon: Power },
  { id: "monitor", label: "실시간 감시", icon: Radio },
  { id: "accounts", label: "계좌·잔고", icon: WalletCards },
  { id: "orders", label: "주문·체결", icon: FileClock },
  { id: "progress", label: "작업 상태", icon: Clock3 },
  { id: "incidents", label: "작업 기록", icon: FileClock },
  { id: "settings", label: "설정·진단", icon: Settings, defaultRoute: LIVE_STARTUP_ROUTE },
];

const pageProfiles = {
  progress: { title: "작업 상태" },
  overview: { title: "실거래 점검" },
  gate: {
    title: "자동매매",
  },
  monitor: {
    title: "실시간 감시",
    summary: "최근 신호·주문과 계좌 관측을 확인합니다.",
    details: [
      "계좌 평가는 거래 경로의 통화로 표시합니다. 입출금이 반영될 수 있으며 전략 확정 수익과 구분합니다. 관측 공백은 그래프에서 선을 끊어 표시합니다.",
      "판단 · 주문 상세 로그에서 평가에 사용한 봉, 판단 근거와 차단 사유를 확인할 수 있습니다.",
    ],
  },
  "functional-test": {
    title: "주문 연결 시험",
    summary: "증권사·거래소의 실제 주문 연결을 별도로 시험합니다. 최초 연결이나 주문 경로 변경 때 사용하며, 실제 자금과 별도 시작 승인이 필요합니다.",
    details: [
      "Live Trader와 GPT Trader는 같은 거래소·시장·종목의 주문 권한과 사용 예정 자금을 함께 확인합니다.",
      "선택한 인스턴스와 포트폴리오의 실제 신호, 주문, 체결과 종료를 관찰합니다. 여러 대상을 선택하면 복수 전략 시험이며 포트폴리오의 종목 수와 서로 다른 전략 수는 별개입니다.",
      "1시간봉은 완성된 봉만 평가합니다. Upbit에서는 시작 시 이미 진행 중인 일부 봉을 이력 보강에 사용하므로, 온전히 관측한 첫 봉의 평가까지 시작 시점에 따라 약 1~2시간 걸릴 수 있습니다.",
      "5~7시간 시험에서는 여러 번의 봉 평가를 관찰합니다. 전략 조건이 충족되어야 주문이 나오며, 수익성이나 장기 운용 검증은 별도로 확인합니다.",
    ],
  },
  accounts: {
    title: "계좌·잔고",
    summary: "계좌별 잔고와 대사 결과를 확인합니다.",
    details: ["REST 조회 성공과 체결·원장 대사는 별도입니다. 확인하지 못한 잔고나 보유 종목은 0으로 집계하지 않습니다."],
  },
  orders: { title: "주문·체결" },
  risk: {
    title: "한도·안전장치",
    summary: "신규 주문 차단과 일반 운용의 위험 한도를 확인합니다.",
    details: ["주문 연결 시험은 해당 시험의 시작 승인을 사용합니다. 일반 운용의 단계 승인과 호환 제어는 고급 영역에서 확인하세요."],
  },
  automation: {
    title: "자동매매",
    summary: "저장 전략·포트폴리오를 추가하고, 같은 화면에서 선택한 운용의 계좌·자금·시작 점검과 실행 상태를 확인합니다.",
  },
  "automation-batch": { title: "여러 거래소 함께 실행" },
  "automation-toss": { title: "토스 현금 운용" },
  incidents: { title: "작업 기록" },
  audit: { title: "기술 로그" },
  settings: { title: "설정·진단" },
  [LIVE_STARTUP_ROUTE]: { title: "프로그램 진단" },
};

const fallbackSnapshot = {
  api_connected: false,
  generated_at: "-",
  mode: "MONITOR",
  dry_run: true,
  kill_switch: false,
  emergency_stop: { active: false, durable: false, status: "unknown", available: false },
  new_entries_blocked: true,
  operator_confirmed: false,
  summary: { status: "blocked", blocker_count: 1, warning_count: 0, live_strategy_count: 0, broker_ready_count: 0 },
  sessions: [],
  readiness: [{ label: "Python API", status: "fail", detail: "Python server connection is required." }],
  risk_checks: [],
  risk_settings: [],
  checklist: [],
  retry_policy: [],
  order_queue: { total: 0, active: 0, blocked: 0, dry_run: 0, retryable: 0, canceled: 0 },
  retry_policy_matrix: [],
  incidents: [],
  live_governance: {
    deploymentId: "",
    manifest: null,
    latestPreflight: null,
    preflightValidity: { valid: false, reasons: ["api-disconnected"] },
    activeSession: null,
    incidents: [],
  },
  watchdog: {
    last_run: "미실행",
    status: "unknown",
    status_label: "확인 불가",
    last_action: "대기",
    last_trip: "-",
    trip_count: 0,
    active_brokers: [],
    active_live: false,
    critical_count: 0,
    warning_count: 0,
    checks: [],
    next_actions: [],
  },
  dry_run_ledger: [],
  brokers: [],
  broker_diagnostics: [],
  broker_adapter_contract: [],
  automation_profiles: [],
  strategies: [],
  orders: [],
  positions: [],
  accounts: [],
  reconciliation: {
    summary: {
      status: "unknown",
      status_label: "확인 불가",
      last_run: "미실행",
      position_count: 0,
      account_count: 0,
      api_required_count: 0,
      mismatch_count: 0,
      pass_count: 0,
      error_count: 0,
    },
    positions: [],
    accounts: [],
    next_actions: [],
  },
  program_ledger: {
    cash_count: 0,
    position_count: 0,
    execution_event_count: 0,
  },
  execution_events: { last_poll: null, errors: [], event_count: 0, recorded_count: 0, recent: [] },
  broker_position_truth: { sourceOfTruth: "broker", matched: false, newEntriesBlocked: true, mismatchCount: 0, lines: [] },
  restart_recovery_plan: { canResume: false, requiredMode: "MONITOR", newEntriesBlocked: true, riskReductionAllowed: true, blockers: ["checkpoint-invalid"], actions: ["load-last-valid-checkpoint"] },
  automatic_promotion: { lastRun: null, results: [] },
  upbit_smoke_order: {
    status: "idle",
    status_label: "미리보기 필요",
    market: "KRW-BTC",
    notional_krw: 5000,
    detail: "실제 주문 전 주문 가능 정보와 원화 잔고를 먼저 조회합니다.",
  },
  execution_calibration: { status: "review", sampleCount: 0, meanAbsoluteModelErrorBps: null, p95AbsoluteSlippageBps: null },
  operation_report: { generated_at: "-", sections: [] },
  final_preflight: [],
  launch_report: {
    last_run: "미실행",
    hard_stop_count: 0,
    warning_count: 0,
    real_order_lock: "locked",
    small_live_status: "blocked",
    full_live_status: "blocked",
    lock_reason: "Python server connection is required.",
    next_actions: [],
  },
  audit: [],
};

const PANEL_SIZE_STORAGE_KEY = "live-trader.panelSizes.v1";
const PANEL_POSITION_STORAGE_KEY = "live-trader.panelPositions.v1";
const LAYOUT_MODE_STORAGE_KEY = "live-trader.layoutMode.v1";
const SIDEBAR_COLLAPSED_STORAGE_KEY = "live-trader.sidebarCollapsed.v1";
// The previous key also cached startup's dark default. Saved desktop settings still restore separately.
const APPEARANCE_STORAGE_KEY = "live-trader.appearance.v2";
const NOTIFICATION_STORAGE_KEY = "live-trader.notification-center.v1";
const NotificationCenter = createNotificationCenter(React);
function notificationStorage() {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}
const STRATEGY_SAVED_SEARCHES_KEY = "live-trader.strategySavedSearches.v1";
const LAYOUT_RESET_EVENT = "live-trader-layout-reset";
const LAYOUT_RESTORE_EVENT = "live-trader-layout-restore";
const LAYOUT_BASELINE_EVENT = "live-trader-layout-baseline";
const LAYOUT_SNAP_SIZE = 8;
const LAYOUT_COLLISION_GAP = 8;
const LAYOUT_MAX_DIMENSION = 100000;
const LAYOUT_MAX_OFFSET = 100000;
const MIN_PANEL_WIDTH = 180;
const MIN_PANEL_HEIGHT = 80;
const DEFAULT_STRATEGY_DISCOVERY_FILTERS = {
  query: "",
  stage: "all",
  timeframe: "all",
  plugin: "all",
  failure: "all",
  quick: "all",
  sort: "updated-desc",
};

function disconnectedSnapshot(nativeEmergency = {}, previousSnapshot = {}) {
  const reportedEmergency = {
    available: nativeEmergency.available === true,
    status_available: nativeEmergency.status_available === true,
    active: nativeEmergency.active === true,
    durable: nativeEmergency.durable === true,
    status: String(nativeEmergency.status || "unavailable"),
    ...(nativeEmergency.reason ? { reason: String(nativeEmergency.reason) } : {}),
  };
  const preserveActiveKill = previousSnapshot.kill_switch === true && reportedEmergency.active !== true;
  const emergency = preserveActiveKill
    ? {
        ...(previousSnapshot.emergency_stop || {}),
        available: reportedEmergency.available,
        status_available: reportedEmergency.status_available,
        active: true,
        durable: previousSnapshot.emergency_stop?.durable === true,
        status: "previously-engaged-fail-closed",
        reason: "API 복구 전에는 이전 Kill 활성 상태를 해제로 간주하지 않습니다.",
      }
    : reportedEmergency;
  return {
    ...fallbackSnapshot,
    kill_switch: emergency.active,
    emergency_stop: emergency,
    risk_settings: previousSnapshot.risk_settings ?? fallbackSnapshot.risk_settings,
    retry_policy: previousSnapshot.retry_policy ?? fallbackSnapshot.retry_policy,
  };
}

const SAFETY_CONFIRMATION_ACTION_LABELS = {
  PAPER_CANDIDATE_REVIEW: "기존 Paper 배포 계좌 연결 심사",
  KILL_SWITCH_OFF: "전체 긴급 정지 해제",
  DRY_RUN_OFF: "Dry Run 보호 해제",
  NEW_ENTRIES_BLOCKED_OFF: "신규 진입 차단 해제",
  REAL_ORDERS_ENABLE: "실전 주문 라우트 활성화",
  RUNTIME_START: "실거래 실행 시작",
  FUNCTIONAL_TEST_START: "KIS 실전 기능시험 시작",
  UPBIT_SUPERVISED_PREPARE: "Upbit 감독형 사전 준비",
  UPBIT_FUNCTIONAL_START: "Upbit 2시간 기능시험 시작",
  UPBIT_FUNCTIONAL_STOP: "Upbit 기능시험 중지·정리",
  UPBIT_FUNCTIONAL_RECOVER: "Upbit 기능시험 복구",
  BINANCE_SPOT_SUPERVISED_PREPARE: "Binance Spot 감독형 사전 준비",
  BINANCE_SPOT_FUNCTIONAL_START: "Binance Spot 2시간 기능시험 시작",
  BINANCE_SPOT_FUNCTIONAL_STOP: "Binance Spot 기능시험 중지·정리",
  BINANCE_SPOT_FUNCTIONAL_RECOVER: "Binance Spot 기능시험 복구",
  BINANCE_FUTURES_FILL_SOAK_START: "Binance Futures 실체결 Soak 시작",
};

const SAFETY_CONFIRMATION_CONTEXT_LABELS = {
  validationProfile: "검증 기준",
  actualObservationSeconds: "실제 관찰 초",
  totalCapital: "총사용한도",
  orderSizing: "주문 수량·위험 설정",
  execution: "이번 승인 범위",
  action: "작업",
  account: "계좌",
  accountHint: "계좌 식별",
  accountFingerprint: "계좌 Fingerprint",
  accountLast4: "계좌 끝 4자리",
  provider: "브로커",
  target: "대상",
  targetKey: "대상 Key",
  deploymentId: "배포",
  strategyId: "전략",
  symbol: "종목",
  symbols: "종목",
  maxAmount: "최대 금액",
  maxNotional: "최대 주문 금액",
  maxOrderNotional: "최대 주문 금액",
  settingKeys: "변경 설정",
  environment: "환경",
  sessionId: "기능시험 세션",
};

function safetyConfirmationContextRows(displayContext) {
  if (Array.isArray(displayContext)) {
    return displayContext.map((item, index) => ({
      label: String(item?.label || item?.key || `항목 ${index + 1}`),
      value: String(item?.value ?? item?.detail ?? "-"),
    }));
  }
  return Object.entries(displayContext || {}).map(([key, value]) => ({
    label: SAFETY_CONFIRMATION_CONTEXT_LABELS[key] || key,
    value: Array.isArray(value)
      ? value.join(", ")
      : value && typeof value === "object"
        ? JSON.stringify(value)
        : String(value ?? "-"),
  }));
}

function SafetyConfirmationModal({ challenge, onResolve, onEmergencyKill }) {
  const [typedPhrase, setTypedPhrase] = useState("");
  const [now, setNow] = useState(() => Date.now());
  const dialogRef = useRef(null);
  const resolvedRef = useRef(false);
  const expiresAtMs = Date.parse(challenge.expiresAt || "");
  const expired = !Number.isFinite(expiresAtMs) || now >= expiresAtMs;
  const remainingSeconds = Number.isFinite(expiresAtMs)
    ? Math.max(0, Math.ceil((expiresAtMs - now) / 1000))
    : 0;
  const contextRows = safetyConfirmationContextRows(challenge.displayContext);
  const phraseMatches = typedPhrase === challenge.expectedPhrase;

  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 250);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    const dialog = dialogRef.current;
    const keepFocusInside = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        resolveOnce({ confirmed: false });
        return;
      }
      if (event.key !== "Tab" || !dialog) return;
      const focusable = [...dialog.querySelectorAll(
        "button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex='-1'])",
      )].filter((element) => !element.hidden);
      if (!focusable.length) {
        event.preventDefault();
        dialog.focus();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    dialog?.addEventListener("keydown", keepFocusInside);
    return () => dialog?.removeEventListener("keydown", keepFocusInside);
  }, []);

  useEffect(() => {
    if (!expired || resolvedRef.current) return;
    resolvedRef.current = true;
    onResolve({ confirmed: false, expired: true });
  }, [expired, onResolve]);

  function resolveOnce(decision) {
    if (resolvedRef.current) return;
    resolvedRef.current = true;
    onResolve(decision);
  }

  function submit(event) {
    event.preventDefault();
    if (expired || !phraseMatches) return;
    resolveOnce({ confirmed: true, typedPhrase });
  }

  function engageEmergencyKill() {
    if (resolvedRef.current) return;
    resolvedRef.current = true;
    onResolve({ confirmed: false, emergencyKill: true });
    onEmergencyKill();
  }

  return (
    <div className="safety-confirmation-backdrop" role="presentation">
      <section
        aria-describedby="safety-confirmation-description"
        aria-labelledby="safety-confirmation-title"
        aria-modal="true"
        className="safety-confirmation-modal"
        ref={dialogRef}
        role="dialog"
        tabIndex={-1}
      >
        <header>
          <div className="safety-confirmation-icon"><ShieldAlert size={21} /></div>
          <div>
            <span>지정된 대상에 한 번만 적용</span>
            <h2 id="safety-confirmation-title">
              {SAFETY_CONFIRMATION_ACTION_LABELS[challenge.action] || "위험 설정 변경"}
            </h2>
          </div>
          <StatusPill tone={expired || remainingSeconds <= 15 ? "danger" : "warning"}>
            {expired ? "만료" : `${remainingSeconds}초`}
          </StatusPill>
        </header>

        <p id="safety-confirmation-description">
          서버가 현재 계좌·대상·한도를 묶어 만든 일회용 확인입니다. 아래 범위가 맞을 때만 정확한 문구를 입력하세요.
        </p>

        <dl className="safety-confirmation-context">
          {contextRows.length ? contextRows.map((row) => (
            <div key={`${row.label}-${row.value}`}>
              <dt>{row.label}</dt>
              <dd>{row.value}</dd>
            </div>
          )) : (
            <div><dt>서버 범위</dt><dd>서버가 현재 authoritative context를 실행 시점에 다시 확인합니다.</dd></div>
          )}
          <div><dt>만료 시각</dt><dd>{Number.isFinite(expiresAtMs) ? new Date(expiresAtMs).toLocaleString("ko-KR") : "확인 불가"}</dd></div>
        </dl>

        <form onSubmit={submit}>
          <label>
            <span>아래 문구를 그대로 입력</span>
            <code>{challenge.expectedPhrase}</code>
            <input
              autoComplete="off"
              autoFocus
              disabled={expired}
              onChange={(event) => setTypedPhrase(event.target.value)}
              placeholder={challenge.expectedPhrase}
              spellCheck="false"
              value={typedPhrase}
            />
          </label>
          <div className="safety-confirmation-actions">
            <button className="danger-button" onClick={engageEmergencyKill} type="button">
              <CircleStop size={16} /> 전체 긴급 정지 즉시 실행
            </button>
            <button
              className="secondary-button"
              onClick={() => resolveOnce({ confirmed: false })}
              type="button"
            >
              취소
            </button>
            <button className="primary-button" disabled={expired || !phraseMatches} type="submit">
              범위 확인 후 1회 실행
            </button>
          </div>
        </form>
      </section>
    </div>
  );
}
const EMPTY_FUTURES_PANEL_SNAPSHOT = Object.freeze({});

function liveStrategyBarSchedule(strategy, fallbackProvider = "") {
  if (!strategy) return null;
  const symbol = String(strategy.symbol || strategy.instrument_id || "").trim();
  const timeframe = String(strategy.timeframe || strategy.interval || "").trim();
  if (!symbol || !timeframe) return null;
  return {
    asset: strategy.asset || strategy.asset_class || "",
    market: strategy.market || strategy.market_id || "",
    provider: strategy.market_data_provider
      || strategy.provider
      || strategy.broker_id
      || fallbackProvider,
    symbol,
    timeframe,
    timeZone: strategy.timezone || strategy.time_zone || "",
  };
}

function useLiveClosedBarCountdown(schedules, enabled = true) {
  const scheduleKey = useMemo(
    () => schedules
      .map((schedule) => [
        schedule.market || "",
        schedule.provider || "",
        schedule.symbol || "",
        schedule.timeframe || "",
        schedule.timeZone || "",
      ].join(":"))
      .sort()
      .join("|"),
    [schedules],
  );
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    if (!enabled || !scheduleKey) return undefined;
    let timer = 0;
    const tick = () => setNow(Date.now());
    const scheduleTimer = () => {
      window.clearInterval(timer);
      tick();
      timer = window.setInterval(tick, document.hidden ? 15_000 : 1_000);
    };
    scheduleTimer();
    document.addEventListener("visibilitychange", scheduleTimer);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", scheduleTimer);
    };
  }, [enabled, scheduleKey]);

  return useMemo(
    () => nextClosedBarSummary(schedules, new Date(now)),
    [now, scheduleKey, schedules],
  );
}

function LiveClosedBarCountdown({ schedules = [] }) {
  const countdown = useLiveClosedBarCountdown(schedules, schedules.length > 0);
  if (!countdown) {
    return (
      <div className="closed-bar-countdown unavailable">
        <Clock3 size={17} aria-hidden="true" />
        <div>
          <span>다음 확정 봉</span>
          <strong>주기 정보 대기</strong>
          <em>실행 전략의 provider·symbol·timeframe을 확인하세요.</em>
        </div>
      </div>
    );
  }
  return (
    <div className="closed-bar-countdown" aria-live="off">
      <Clock3 size={17} aria-hidden="true" />
      <div>
        <span>다음 확정 봉까지</span>
        <strong>{formatBarCountdown(countdown.secondsRemaining)}</strong>
        <em>
          {countdown.schedule.symbol || "Portfolio"} · {countdown.schedule.timeframe}
          {" · "}{countdown.timeZone}
          {countdown.scheduleCount > 1 ? ` · ${countdown.scheduleCount}개 일정 중 가장 빠른 봉` : ""}
          {countdown.isSessionEstimate ? " · 주말 반영, 공휴일·조기폐장 전 예상" : ""}
        </em>
      </div>
    </div>
  );
}

function readStoredValue(key, fallback = null) {
  try {
    const raw = window.localStorage.getItem(key);
    return raw ? JSON.parse(raw) : fallback;
  } catch {
    return fallback;
  }
}

function collectUiSettings() {
  return {
    appearance: readAppearance(),
    layoutMode: readLayoutMode(),
    sidebarCollapsed: readSidebarCollapsed(),
    panelSizes: readStoredValue(PANEL_SIZE_STORAGE_KEY, {}),
    panelPositions: readStoredValue(PANEL_POSITION_STORAGE_KEY, {}),
  };
}

function persistUiSettings(partial = {}) {
  const payload = { ...collectUiSettings(), ...partial };
  return saveUiSettings(payload).catch(() => null);
}

const appearanceThemeOptions = [
  { id: "dark", label: "다크", icon: Moon },
  { id: "light", label: "라이트", icon: Sun },
];

function readStoredMap(key) {
  try {
    const raw = window.localStorage.getItem(key);
    return raw ? JSON.parse(raw) : {};
  } catch {
    return {};
  }
}

function writeStoredMap(key, map) {
  try {
    window.localStorage.setItem(key, JSON.stringify(map));
  } catch {
    // Embedded WebView storage can be unavailable; the visible edit still works for the session.
  }
  persistUiSettings({
    [key === PANEL_SIZE_STORAGE_KEY ? "panelSizes" : "panelPositions"]: map,
  });
}

function normalizeLayoutMode(mode) {
  return mode === "edit" ? "edit" : "locked";
}

function readLayoutMode() {
  try {
    return normalizeLayoutMode(window.localStorage.getItem(LAYOUT_MODE_STORAGE_KEY));
  } catch {
    return "locked";
  }
}

function readSidebarCollapsed() {
  try {
    return window.localStorage.getItem(SIDEBAR_COLLAPSED_STORAGE_KEY) === "true";
  } catch {
    return false;
  }
}

function saveSidebarCollapsed(value) {
  try {
    window.localStorage.setItem(SIDEBAR_COLLAPSED_STORAGE_KEY, value ? "true" : "false");
  } catch {
    // The current session can still toggle the sidebar if WebView storage is unavailable.
  }
}

function applyLayoutMode(mode) {
  const nextMode = normalizeLayoutMode(mode);
  try {
    document.documentElement.dataset.layoutMode = nextMode;
  } catch {
    // React state still carries the mode when document access is unavailable.
  }
  try {
    window.localStorage.setItem(LAYOUT_MODE_STORAGE_KEY, nextMode);
  } catch {
    // Non-fatal in locked-down WebView environments.
  }
  return nextMode;
}

function normalizeAppearance(appearance) {
  return { theme: appearance?.theme === "dark" ? "dark" : "light" };
}

function settingsBooleanValue(value, fallback = false) {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value !== 0;
  if (value === null || value === undefined || value === "") return fallback;
  const normalized = String(value).trim().toLowerCase();
  if (["1", "true", "yes", "on", "y"].includes(normalized)) return true;
  if (["0", "false", "no", "off", "n"].includes(normalized)) return false;
  return fallback;
}

function readAppearance() {
  try {
    return normalizeAppearance(JSON.parse(window.localStorage.getItem(APPEARANCE_STORAGE_KEY) || "{}"));
  } catch {
    return normalizeAppearance();
  }
}

function applyAppearance(appearance) {
  const nextAppearance = normalizeAppearance(appearance);
  try {
    const root = document.documentElement;
    root.dataset.uiTheme = nextAppearance.theme;
  } catch {
    // Appearance remains in React state if document access is unavailable.
  }
  try {
    window.localStorage.setItem(APPEARANCE_STORAGE_KEY, JSON.stringify(nextAppearance));
  } catch {
    // Ignore storage failures in embedded runtimes.
  }
  return nextAppearance;
}

function restoreUiSettings(settings = {}) {
  if (settings.panelSizes) {
    try {
      window.localStorage.setItem(PANEL_SIZE_STORAGE_KEY, JSON.stringify(settings.panelSizes));
    } catch {
      // Keep startup usable even if the embedded runtime blocks storage.
    }
  }
  if (settings.panelPositions) {
    try {
      window.localStorage.setItem(PANEL_POSITION_STORAGE_KEY, JSON.stringify(settings.panelPositions));
    } catch {
      // Keep startup usable even if the embedded runtime blocks storage.
    }
  }
  if (settings.layoutMode) applyLayoutMode(settings.layoutMode);
  if (typeof settings.sidebarCollapsed === "boolean") saveSidebarCollapsed(settings.sidebarCollapsed);
}

function normalizeSearchText(value) {
  return String(value ?? "").toLowerCase().trim();
}

function searchMatches(query, ...values) {
  if (!query) return false;
  return values.some((value) => normalizeSearchText(value).includes(query));
}

function addSearchResult(results, query, item) {
  if (results.length >= 12) return;
  if (searchMatches(query, item.label, item.detail, item.meta)) results.push(item);
}

function buildSearchResults(snapshot, queryValue) {
  const query = normalizeSearchText(queryValue);
  if (!query) return [];

  const results = [];
  (snapshot.strategies ?? []).forEach((strategy) => {
    addSearchResult(results, query, {
      id: `strategy-${strategy.strategy_id}`,
      type: "전략",
      label: `${strategy.name} · ${strategy.symbol}`,
      detail: strategy.block_reason || strategy.lifecycle_status,
      meta: [strategy.strategy_id, strategy.permission_label, strategy.lifecycle_status].join(" "),
      targetNav: "gate",
      tone: strategy.live_allowed ? "success" : "danger",
    });
  });

  (snapshot.orders ?? []).forEach((order) => {
    addSearchResult(results, query, {
      id: `order-${order.order_id}`,
      type: "주문",
      label: `${order.order_id} · ${order.symbol}`,
      detail: `${order.state} · ${order.reason}`,
      meta: [order.strategy_id, order.queue_state, order.side].join(" "),
      targetNav: "orders",
      tone: statusTone(order.state),
    });
  });

  (snapshot.brokers ?? []).forEach((broker) => {
    addSearchResult(results, query, {
      id: `broker-${broker.broker_id}`,
      type: "브로커",
      label: broker.name,
      detail: broker.detail,
      meta: [broker.status, broker.role, ...(broker.missing_env ?? [])].join(" "),
      targetNav: "settings",
      tone: statusTone(broker.status),
    });
  });

  (snapshot.readiness ?? []).forEach((check) => {
    addSearchResult(results, query, {
      id: `readiness-${check.label}`,
      type: "게이트",
      label: check.label,
      detail: check.detail,
      meta: check.status,
      targetNav: "gate",
      tone: statusTone(check.status),
    });
  });

  (snapshot.watchdog?.checks ?? []).forEach((check) => {
    addSearchResult(results, query, {
      id: `watchdog-${check.label}`,
      type: "Watchdog",
      label: check.label,
      detail: check.detail,
      meta: [check.status, check.value].join(" "),
      targetNav: "automation",
      tone: statusTone(check.status),
    });
  });

  (snapshot.positions ?? []).forEach((position) => {
    const positionSide = String(position.position_side || position.positionSide || "").toUpperCase();
    addSearchResult(results, query, {
      id: `position-${position.broker_id}-${position.symbol}-${positionSide || "NET"}`,
      type: "포지션",
      label: `${position.symbol}${positionSide ? ` · ${positionSide}` : ""}`,
      detail: `${position.status_label} · ${position.broker_name}`,
      meta: [position.asset, position.currency, position.detail].join(" "),
      targetNav: "accounts",
      tone: statusTone(position.status),
    });
  });

  (snapshot.accounts ?? []).forEach((account) => {
    addSearchResult(results, query, {
      id: `account-${account.broker_id}`,
      type: "계좌",
      label: account.account,
      detail: `${account.status_label} · ${account.broker_name}`,
      meta: [account.currency, account.detail].join(" "),
      targetNav: "accounts",
      tone: statusTone(account.status),
    });
  });

  (snapshot.final_preflight ?? []).forEach((check) => {
    addSearchResult(results, query, {
      id: `preflight-${check.label}`,
      type: "최종점검",
      label: check.label,
      detail: check.detail,
      meta: check.status,
      targetNav: "overview",
      tone: statusTone(check.status),
    });
  });

  (snapshot.audit ?? []).slice(0, 10).forEach((item, index) => {
    addSearchResult(results, query, {
      id: `audit-${item.time}-${index}`,
      type: "감사",
      label: item.event,
      detail: `${item.time} · ${item.detail}`,
      meta: item.level,
      targetNav: "audit",
      tone: statusTone(item.level),
    });
  });

  (snapshot.incidents ?? snapshot.live_governance?.incidents ?? []).slice(0, 10).forEach((incident, index) => {
    addSearchResult(results, query, {
      id: `incident-${incident.incident_id || incident.incidentId || index}`,
      type: "사고",
      label: incident.title || incident.code || "운영 사고",
      detail: incident.detail || incident.impact || incident.status,
      meta: [incident.severity, incident.status, incident.source || incident.scope].join(" "),
      targetNav: "incidents",
      tone: String(incident.severity || "").toUpperCase() === "CRITICAL" ? "danger" : "warning",
    });
  });

  return results;
}

function normalizePanelKey(value) {
  return String(value || "panel")
    .replace(/\s+/g, "-")
    .replace(/[^a-zA-Z0-9가-힣_.-]/g, "")
    .slice(0, 96);
}

function panelLayoutKey(panel) {
  if (panel.dataset.layoutKey) return panel.dataset.layoutKey;
  if (panel.matches(".ts-settings-section__body > .ts-appearance-settings")) {
    // The shared section owns the visible heading. Keep the saved layout key.
    panel.dataset.layoutKey = "settings-panel.appearance-settings-panel.ts-appearance-settings.appearance-panel-화면-테마";
    return panel.dataset.layoutKey;
  }
  const title = panel.querySelector(".panel-header h2")?.textContent ?? "panel";
  const stableClasses = Array.from(panel.classList)
    .filter((name) => !["panel", "resizable-panel", "dragging-panel"].includes(name))
    .join(".");
  const key = normalizePanelKey(`${stableClasses || "panel"}-${title}`);
  panel.dataset.layoutKey = key;
  return key;
}

function clampNumber(value, min, max, fallback) {
  const numberValue = Number(value);
  if (!Number.isFinite(numberValue)) return fallback;
  return Math.min(max, Math.max(min, Math.round(numberValue)));
}

function snapLayoutDimension(value, axis) {
  const snapped = Math.round(Number(value) / LAYOUT_SNAP_SIZE) * LAYOUT_SNAP_SIZE;
  const min = axis === "width" ? MIN_PANEL_WIDTH : MIN_PANEL_HEIGHT;
  return clampNumber(snapped, min, LAYOUT_MAX_DIMENSION, min);
}

function snapStoredSlotDimension(value, axis) {
  const snapped = Math.round(Number(value) / LAYOUT_SNAP_SIZE) * LAYOUT_SNAP_SIZE;
  const min = axis === "width" ? 160 : 64;
  return clampNumber(snapped, min, LAYOUT_MAX_DIMENSION, min);
}

function snapLayoutOffset(value, axis) {
  const snapped = Math.round(Number(value) / LAYOUT_SNAP_SIZE) * LAYOUT_SNAP_SIZE;
  return clampNumber(snapped, -LAYOUT_MAX_OFFSET, LAYOUT_MAX_OFFSET, 0);
}

function panelOverlapsPeers(activePanel) {
  return layoutElementOverlapsPeers(activePanel, ".panel", LAYOUT_COLLISION_GAP);
}

function panelPeerCollisionMetrics(activePanel) {
  const activeRect = activePanel.getBoundingClientRect();
  const metrics = new Map();
  layoutVisiblePeers(activePanel, ".panel").forEach((peer) => {
    const peerRect = peer.getBoundingClientRect();
    const horizontalDepth = Math.min(
      activeRect.right + LAYOUT_COLLISION_GAP,
      peerRect.right + LAYOUT_COLLISION_GAP,
    ) - Math.max(activeRect.left, peerRect.left);
    const verticalDepth = Math.min(
      activeRect.bottom + LAYOUT_COLLISION_GAP,
      peerRect.bottom + LAYOUT_COLLISION_GAP,
    ) - Math.max(activeRect.top, peerRect.top);
    if (horizontalDepth > 0 && verticalDepth > 0) {
      metrics.set(peer, { horizontalDepth, verticalDepth });
    }
  });
  return metrics;
}

function panelCollisionWorsened(activePanel, baselineMetrics) {
  const currentMetrics = panelPeerCollisionMetrics(activePanel);
  for (const [peer, current] of currentMetrics) {
    const baseline = baselineMetrics.get(peer);
    if (!baseline) return true;
    if (
      current.horizontalDepth > baseline.horizontalDepth + 1
      || current.verticalDepth > baseline.verticalDepth + 1
    ) return true;
  }
  return false;
}

function applyPanelOffset(panel, position = {}) {
  return applyLayoutTransformOffset(panel, position.x, position.y, {
    max: LAYOUT_MAX_OFFSET,
    // Pointer movement is snapped before this call.  Slot exchanges can need
    // a one-pixel alignment correction after a CSS grid reflow, so do not
    // quantize persisted transforms a second time here.
    snap: 1,
  });
}

function clearPanelOffset(panel) {
  clearLayoutTransformOffset(panel);
}

function currentPanelOffset(panel, storedPosition = {}) {
  return readLayoutTransformOffset(panel, storedPosition, {
    max: LAYOUT_MAX_OFFSET,
    snap: 1,
  });
}

function repairLivePanelOverlaps(root) {
  if (!(root instanceof Element)) return [];
  // Pointer resizing already rejects new or worsened collisions. On edit exit
  // only transforms need emergency repair: some Live views intentionally use
  // nested/overlapping flow surfaces, so treating every inline baseline size
  // as corruption makes otherwise valid horizontal and vertical edits vanish.
  const repairs = repairLayoutPanelOverlaps(".panel", {
    root,
    gap: LAYOUT_COLLISION_GAP,
    resetDimensions: false,
  });
  if (!repairs.length) return repairs;

  const sizeStore = readStoredMap(PANEL_SIZE_STORAGE_KEY);
  const positionStore = readStoredMap(PANEL_POSITION_STORAGE_KEY);
  repairs.forEach(({ element, offsetReset, sizeReset }) => {
    const key = panelLayoutKey(element);
    if (offsetReset) delete positionStore[key];
    if (sizeReset) delete sizeStore[key];
  });
  writeStoredMap(PANEL_SIZE_STORAGE_KEY, sizeStore);
  writeStoredMap(PANEL_POSITION_STORAGE_KEY, positionStore);
  window.dispatchEvent(new Event(LAYOUT_RESTORE_EVENT));
  return repairs;
}

function resolvePanelCollision(panel) {
  const workspace = panel.closest(".page-view") ?? panel.parentElement;
  if (!workspace) return null;
  const panelRect = panel.getBoundingClientRect();
  const currentOffset = currentPanelOffset(panel);
  const overlappingPeers = Array.from(workspace.querySelectorAll(".panel"))
    .filter((peer) => (
      peer !== panel
      && !panel.contains(peer)
      && !peer.contains(panel)
      && peer.getBoundingClientRect().width > 0
      && peer.getBoundingClientRect().height > 0
    ))
    .filter((peer) => {
      const peerRect = peer.getBoundingClientRect();
      return panelRect.left < peerRect.right
        && panelRect.right > peerRect.left
        && panelRect.top < peerRect.bottom
        && panelRect.bottom > peerRect.top;
    });
  if (!overlappingPeers.length) return currentOffset;

  const candidates = overlappingPeers.flatMap((peer) => {
    const peerRect = peer.getBoundingClientRect();
    return [
      { x: currentOffset.x + Math.floor(peerRect.left - panelRect.right), y: currentOffset.y },
      { x: currentOffset.x + Math.ceil(peerRect.right - panelRect.left), y: currentOffset.y },
      { x: currentOffset.x, y: currentOffset.y + Math.floor(peerRect.top - panelRect.bottom) },
      { x: currentOffset.x, y: currentOffset.y + Math.ceil(peerRect.bottom - panelRect.top) },
    ];
  }).sort((left, right) => (
    Math.abs(left.x - currentOffset.x) + Math.abs(left.y - currentOffset.y)
    - Math.abs(right.x - currentOffset.x) - Math.abs(right.y - currentOffset.y)
  ));

  for (const candidate of candidates) {
    const applied = applyPanelOffset(panel, candidate);
    if (!panelOverlapsPeers(panel)) return applied;
  }
  applyPanelOffset(panel, currentOffset);
  return null;
}

function isInteractiveLayoutTarget(target) {
  if (!(target instanceof Element)) return false;
  return Boolean(
    target.closest(
      [
        "button",
        "input",
        "select",
        "textarea",
        "a",
        "summary",
        "[role='button']",
        ".panel-resize-edge",
        ".panel-resize-corner",
      ].join(", "),
    ),
  );
}

function ensurePanelHandles(panel, sizes, positions) {
  panel.classList.add("resizable-panel");
  panelLayoutKey(panel);
  // Live snapshots can replace rows several times while the pointer is down.
  // Do not let the mutation observer restore the previous persisted geometry
  // over an in-progress resize or move before pointerup commits the new value.
  if (panel.classList.contains("resizing-panel") || panel.classList.contains("dragging-panel")) return;

  const key = panelLayoutKey(panel);
  const size = sizes[key];
  const position = positions[key];

  const isLayoutEditing = document.documentElement.dataset.layoutMode === "edit";
  panel.style.transform = "";
  panel.style.removeProperty("min-height");
  if (size && Number.isFinite(size.width)) {
    panel.style.width = `${snapStoredSlotDimension(size.width, "width")}px`;
  }
  if (size && Number.isFinite(size.height)) {
    const storedHeight = snapStoredSlotDimension(size.height, "height");
    if (isLayoutEditing) {
      panel.style.height = `${storedHeight}px`;
    } else {
      // A saved edit height is an operator preference, not a clipping mask.
      // Locked views must always grow when live data adds rows or controls.
      panel.style.removeProperty("height");
      panel.style.minHeight = `${storedHeight}px`;
    }
  } else {
    panel.style.removeProperty("height");
  }
  applyPanelOffset(panel, position);
  const restoredOffset = currentPanelOffset(panel, position);
  if (Math.abs(restoredOffset.x) > 0 || Math.abs(restoredOffset.y) > 0) {
    window.requestAnimationFrame(() => {
      if (!panel.isConnected || !panelOverlapsPeers(panel)) return;
      clearPanelOffset(panel);
    });
  }

  const existingDirections = new Set(
    Array.from(panel.querySelectorAll(":scope > .panel-resize-edge, :scope > .panel-resize-corner"))
      .map((handle) => handle.dataset.resizeDirection)
      .filter(Boolean),
  );
  if (LAYOUT_RESIZE_DIRECTIONS.every((direction) => existingDirections.has(direction))) {
    panel.dataset.layoutEnhanced = "true";
    return;
  }
  panel.querySelectorAll(":scope > .panel-resize-edge, :scope > .panel-resize-corner").forEach((handle) => handle.remove());

  const directionWords = { n: "north", e: "east", s: "south", w: "west" };
  LAYOUT_RESIZE_DIRECTIONS.forEach((direction) => {
    const directionClass = [...direction].map((part) => directionWords[part]).join("-");
    const className = direction.length === 1
      ? `panel-resize-edge panel-resize-${directionClass}`
      : `panel-resize-corner panel-resize-${directionClass}`;
    const handle = document.createElement("span");
    handle.className = className;
    handle.dataset.resizeDirection = direction;
    handle.setAttribute("role", "separator");
    handle.setAttribute("aria-orientation", direction === "e" || direction === "w" ? "vertical" : "horizontal");
    handle.setAttribute("aria-label", `패널 ${direction} 방향 크기 조절`);
    panel.appendChild(handle);
  });
  panel.dataset.layoutEnhanced = "true";
}

function useEditablePanels(rootRef) {
  useEffect(() => {
    const root = rootRef.current;
    if (!root) return undefined;
    let captureNewBaselines = false;

    const enhancePanels = (forceRestore = false) => {
      const panels = Array.from(root.querySelectorAll(".panel"));
      const pendingPanels = forceRestore
        ? panels
        : panels.filter((panel) => panel.dataset.layoutEnhanced !== "true");
      if (pendingPanels.length) {
        const storedSizes = readStoredMap(PANEL_SIZE_STORAGE_KEY);
        const storedPositions = readStoredMap(PANEL_POSITION_STORAGE_KEY);
        pendingPanels.forEach((panel) => ensurePanelHandles(panel, storedSizes, storedPositions));
      }

      const storedSizes = captureNewBaselines
        ? readStoredMap(PANEL_SIZE_STORAGE_KEY)
        : null;
      let capturedBaseline = false;
      panels.forEach((panel) => {
        if (!captureNewBaselines || document.documentElement.dataset.layoutMode !== "edit") return;
        const key = panelLayoutKey(panel);
        if (storedSizes[key]) return;
        const rect = panel.getBoundingClientRect();
        if (rect.width <= 0 || rect.height <= 0) return;
        storedSizes[key] = {
          width: snapStoredSlotDimension(rect.width, "width"),
          height: snapStoredSlotDimension(rect.height, "height"),
        };
        capturedBaseline = true;
      });
      if (capturedBaseline) writeStoredMap(PANEL_SIZE_STORAGE_KEY, storedSizes);
    };

    const capturePanelBaselines = () => {
      captureNewBaselines = true;
      enhancePanels();
    };

    const resetLayout = () => {
      captureNewBaselines = false;
      root.querySelectorAll(".panel").forEach((panel) => {
        panel.style.width = "";
        panel.style.height = "";
        panel.style.removeProperty("min-height");
        clearPanelOffset(panel);
      });
      root.querySelectorAll(".command-grid, .content-grid").forEach((grid) => {
        grid.style.gridTemplateColumns = "";
      });
    };

    const startResize = (event, panel, direction) => {
      if (document.documentElement.dataset.layoutMode !== "edit" || event.button !== 0) return;
      event.preventDefault();
      event.stopPropagation();
      event.target.setPointerCapture?.(event.pointerId);

      const key = panelLayoutKey(panel);
      const startX = event.clientX;
      const startY = event.clientY;
      const peerSlots = captureLayoutPeerDimensions(panel, ".panel", {
        max: LAYOUT_MAX_DIMENSION,
        minHeight: MIN_PANEL_HEIGHT,
        minWidth: MIN_PANEL_WIDTH,
        snap: LAYOUT_SNAP_SIZE,
      });
      const peerInlineDimensions = new Map(peerSlots.map((slot) => [
        slot.element,
        { height: slot.element.style.height, width: slot.element.style.width },
      ]));
      const frozenPeerSlots = freezeLayoutPeerDimensions(peerSlots);
      const bounds = panel.getBoundingClientRect();
      // Keep the orthogonal axis fixed while dragging one handle. Otherwise
      // text reflow can silently change height during a width-only resize (or
      // width during a height-only resize) before the operator releases it.
      panel.style.width = `${bounds.width}px`;
      panel.style.height = `${bounds.height}px`;
      const baselineCollisions = panelPeerCollisionMetrics(panel);
      const positions = readStoredMap(PANEL_POSITION_STORAGE_KEY);
      const startOffset = currentPanelOffset(panel, positions[key]);
      const affectsWidth = direction.includes("e") || direction.includes("w");
      const affectsHeight = direction.includes("n") || direction.includes("s");
      let lastValidLayout = {
        width: bounds.width,
        height: bounds.height,
        x: startOffset.x,
        y: startOffset.y,
      };
      panel.classList.add("resizing-panel");
      document.body.classList.add("is-resizing-layout");

      const onMove = (moveEvent) => {
        let nextWidth = bounds.width;
        let nextHeight = bounds.height;
        const nextOffset = { ...startOffset };
        if (affectsWidth) {
          const horizontalSign = direction.includes("w") ? -1 : 1;
          nextWidth = snapLayoutDimension(bounds.width + (moveEvent.clientX - startX) * horizontalSign, "width");
          panel.style.width = `${nextWidth}px`;
          if (direction.includes("w")) {
            nextOffset.x = snapLayoutOffset(startOffset.x + bounds.width - nextWidth, "x");
          }
        }
        if (affectsHeight) {
          const verticalSign = direction.includes("n") ? -1 : 1;
          nextHeight = snapLayoutDimension(bounds.height + (moveEvent.clientY - startY) * verticalSign, "height");
          panel.style.height = `${nextHeight}px`;
          if (direction.includes("n")) {
            nextOffset.y = snapLayoutOffset(startOffset.y + bounds.height - nextHeight, "y");
          }
        }
        applyPanelOffset(panel, nextOffset);
        const staysInsideOriginalFootprint = nextWidth <= bounds.width && nextHeight <= bounds.height;
        if (!staysInsideOriginalFootprint && panelCollisionWorsened(panel, baselineCollisions)) {
          panel.style.width = `${lastValidLayout.width}px`;
          panel.style.height = `${lastValidLayout.height}px`;
          applyPanelOffset(panel, { x: lastValidLayout.x, y: lastValidLayout.y });
          return;
        }
        const rect = panel.getBoundingClientRect();
        lastValidLayout = {
          width: rect.width,
          height: rect.height,
          ...currentPanelOffset(panel, positions[key]),
        };
      };

      const onUp = () => {
        const stored = readStoredMap(PANEL_SIZE_STORAGE_KEY);
        stored[key] = {
          width: Math.round(panel.getBoundingClientRect().width * 100) / 100,
          height: Math.round(panel.getBoundingClientRect().height * 100) / 100,
        };
        frozenPeerSlots.forEach((slot) => {
          const original = peerInlineDimensions.get(slot.element);
          if (!original) return;
          slot.element.style.width = original.width;
          slot.element.style.height = original.height;
        });
        writeStoredMap(PANEL_SIZE_STORAGE_KEY, stored);
        const nextOffset = currentPanelOffset(panel, positions[key]);
        const positionStore = readStoredMap(PANEL_POSITION_STORAGE_KEY);
        if (Math.abs(nextOffset.x) > 0 || Math.abs(nextOffset.y) > 0) {
          positionStore[key] = nextOffset;
        } else {
          delete positionStore[key];
        }
        writeStoredMap(PANEL_POSITION_STORAGE_KEY, positionStore);
        panel.classList.remove("resizing-panel");
        document.body.classList.remove("is-resizing-layout");
        document.removeEventListener("pointermove", onMove);
        document.removeEventListener("pointerup", onUp);
        document.removeEventListener("pointercancel", onUp);
      };

      document.addEventListener("pointermove", onMove);
      document.addEventListener("pointerup", onUp, { once: true });
      document.addEventListener("pointercancel", onUp, { once: true });
    };

    const startMove = (event, panel) => {
      if (document.documentElement.dataset.layoutMode !== "edit" || event.button !== 0) return;
      if (isInteractiveLayoutTarget(event.target)) return;
      const header = event.target.closest(".panel-header");
      if (!header || !panel.contains(header)) return;
      event.preventDefault();
      event.stopPropagation();

      const key = panelLayoutKey(panel);
      const positions = readStoredMap(PANEL_POSITION_STORAGE_KEY);
      const startOffset = currentPanelOffset(panel, positions[key]);
      const startRect = panel.getBoundingClientRect();
      const startX = event.clientX;
      const startY = event.clientY;
      let lastValidOffset = startOffset;
      let swapTarget = null;
      panel.classList.add("dragging-panel");
      document.body.classList.add("is-moving-layout");

      const onMove = (moveEvent) => {
        const nextX = snapLayoutOffset(startOffset.x + moveEvent.clientX - startX, "x");
        const nextY = snapLayoutOffset(startOffset.y + moveEvent.clientY - startY, "y");
        applyPanelOffset(panel, { x: nextX, y: nextY });
        const nextSwapTarget = layoutDropTarget(panel, ".panel", { x: moveEvent.clientX, y: moveEvent.clientY });
        if (swapTarget !== nextSwapTarget) {
          swapTarget?.classList.remove("layout-swap-target");
          swapTarget = nextSwapTarget;
          swapTarget?.classList.add("layout-swap-target");
        }
        if (swapTarget) return;
        if (panelOverlapsPeers(panel)) {
          applyPanelOffset(panel, lastValidOffset);
          return;
        }
        lastValidOffset = currentPanelOffset(panel, positions[key]);
      };

      const onUp = () => {
        const stored = readStoredMap(PANEL_POSITION_STORAGE_KEY);
        const saveOffset = (storageKey, offset) => {
          if (Math.abs(offset.x) > 0 || Math.abs(offset.y) > 0) stored[storageKey] = offset;
          else delete stored[storageKey];
        };
        let nextOffset = lastValidOffset;
        if (swapTarget?.isConnected) {
          const targetKey = panelLayoutKey(swapTarget);
          const targetOffset = currentPanelOffset(swapTarget, stored[targetKey]);
          const targetRect = swapTarget.getBoundingClientRect();
          const swap = layoutSwapOffsets({
            activeOffset: startOffset,
            activeRect: startRect,
            max: LAYOUT_MAX_OFFSET,
            snap: LAYOUT_SNAP_SIZE,
            targetOffset,
            targetRect,
          });
          const swappedDimensions = layoutSwapDimensions({
            activeRect: startRect,
            max: LAYOUT_MAX_DIMENSION,
            minHeight: MIN_PANEL_HEIGHT,
            minWidth: MIN_PANEL_WIDTH,
            snap: LAYOUT_SNAP_SIZE,
            targetRect,
          });
          if (swap && swappedDimensions) {
            panel.style.width = `${swappedDimensions.active.width}px`;
            panel.style.height = `${swappedDimensions.active.height}px`;
            swapTarget.style.width = `${swappedDimensions.target.width}px`;
            swapTarget.style.height = `${swappedDimensions.target.height}px`;
            applyPanelOffset(panel, swap.active);
            applyPanelOffset(swapTarget, swap.target);
            const alignedActiveOffset = layoutAlignedOffset(panel, swap.active, targetRect, {
              max: LAYOUT_MAX_OFFSET,
              snap: 1,
            });
            const alignedTargetOffset = layoutAlignedOffset(swapTarget, swap.target, startRect, {
              max: LAYOUT_MAX_OFFSET,
              snap: 1,
            });
            applyPanelOffset(panel, alignedActiveOffset);
            applyPanelOffset(swapTarget, alignedTargetOffset);
            const collisionFreeActiveOffset = resolvePanelCollision(panel);
            const collisionFreeTargetOffset = resolvePanelCollision(swapTarget);
            if (
              collisionFreeActiveOffset
              && collisionFreeTargetOffset
              && !panelOverlapsPeers(panel)
              && !panelOverlapsPeers(swapTarget)
            ) {
              nextOffset = collisionFreeActiveOffset;
              saveOffset(targetKey, collisionFreeTargetOffset);
              const sizeStore = readStoredMap(PANEL_SIZE_STORAGE_KEY);
              sizeStore[key] = swappedDimensions.active;
              sizeStore[targetKey] = swappedDimensions.target;
              writeStoredMap(PANEL_SIZE_STORAGE_KEY, sizeStore);
            } else {
              panel.style.width = `${Math.round(startRect.width)}px`;
              panel.style.height = `${Math.round(startRect.height)}px`;
              swapTarget.style.width = `${Math.round(targetRect.width)}px`;
              swapTarget.style.height = `${Math.round(targetRect.height)}px`;
              applyPanelOffset(swapTarget, targetOffset);
              applyPanelOffset(panel, lastValidOffset);
            }
          }
        } else {
          applyPanelOffset(panel, lastValidOffset);
        }
        saveOffset(key, nextOffset);
        writeStoredMap(PANEL_POSITION_STORAGE_KEY, stored);
        swapTarget?.classList.remove("layout-swap-target");
        panel.classList.remove("dragging-panel");
        document.body.classList.remove("is-moving-layout");
        document.removeEventListener("pointermove", onMove, true);
        document.removeEventListener("pointerup", onUp, true);
        document.removeEventListener("pointercancel", onUp, true);
      };

      document.addEventListener("pointermove", onMove, true);
      document.addEventListener("pointerup", onUp, { once: true, capture: true });
      document.addEventListener("pointercancel", onUp, { once: true, capture: true });
    };

    const onPointerDown = (event) => {
      const resizeHandle = event.target.closest(".panel-resize-edge, .panel-resize-corner");
      const panel = event.target.closest(".panel");
      if (!panel || !root.contains(panel)) return;

      if (resizeHandle) {
        startResize(event, panel, resizeHandle.dataset.resizeDirection || "se");
        return;
      }
      startMove(event, panel);
    };

    const restorePanels = () => enhancePanels(true);
    const observer = new MutationObserver(() => enhancePanels());
    enhancePanels(true);
    observer.observe(root, { childList: true, subtree: true });
    root.addEventListener("pointerdown", onPointerDown);
    window.addEventListener(LAYOUT_RESET_EVENT, resetLayout);
    window.addEventListener(LAYOUT_RESTORE_EVENT, restorePanels);
    window.addEventListener(LAYOUT_BASELINE_EVENT, capturePanelBaselines);

    return () => {
      observer.disconnect();
      root.removeEventListener("pointerdown", onPointerDown);
      window.removeEventListener(LAYOUT_RESET_EVENT, resetLayout);
      window.removeEventListener(LAYOUT_RESTORE_EVENT, restorePanels);
      window.removeEventListener(LAYOUT_BASELINE_EVENT, capturePanelBaselines);
    };
  }, [rootRef]);
}

applyAppearance(readAppearance());
applyLayoutMode(readLayoutMode());

const DEPLOYMENT_CONTEXT_STORAGE_KEY = "live_trader.deploymentContext.v1";
function strategyDeploymentContext(strategy = null) {
  if (!strategy) {
    return {
      id: "",
      strategyId: "",
      name: "Deployment 미선택",
      portfolioId: "",
      portfolioName: "Portfolio 미확인",
      brokerId: "-",
      accountId: "미확인",
      symbol: "-",
      timeframe: "-",
    };
  }
  const gate = strategy.portfolio_gate && typeof strategy.portfolio_gate === "object" ? strategy.portfolio_gate : {};
  const binding = strategy.direct_execution?.binding ?? {};
  const brokerId = String(binding.brokerId || strategy.broker_id || strategy.provider || strategy.route || strategy.asset || "미확인").toLowerCase();
  return {
    id: strategyDeploymentIdentity(strategy),
    strategyId: String(strategy.strategy_id || ""),
    name: String(strategy.name || strategy.strategy_id || "Deployment"),
    portfolioId: String(gate.portfolioId || gate.portfolio_id || ""),
    portfolioName: String(gate.portfolioName || gate.portfolio_name || gate.portfolioId || "단일 전략 (검토 필요)"),
    brokerId,
    accountId: String(binding.accountBindingId || strategy.account_id || strategy.accountId || "미확인"),
    symbol: String(strategy.symbol || "-"),
    timeframe: String(strategy.timeframe || "-"),
  };
}

export function shortLiveHeaderState(snapshot = {}) {
  const status = snapshot.short_live_test_status;
  if (status?.known !== true || status.active !== true) return null;
  const uncertain = snapshot.api_connected === false || status.ownerAlive !== true;
  const stopping = status.globalStopRequested === true || status.newEntriesBlocked !== false
    || !["STARTING", "RUNNING", "PENDING_FILL"].includes(status.status);
  const unknownOrders = Number.isFinite(status.unknownOrderCount) && status.unknownOrderCount > 0;
  const pending = Number.isInteger(status.pendingOrderCount) && status.pendingOrderCount >= 0 ? status.pendingOrderCount : null;
  return {
    label: uncertain ? "짧은 실거래 상태 미확인" : unknownOrders ? "짧은 실거래 주문 상태 미확정"
      : status.globalStopRequested === true ? "짧은 실거래 중지 요청됨"
        : stopping ? "짧은 실거래 종료 확인 중" : "짧은 실거래 기능시험 실행 중",
    tone: "warning", entriesBlocked: uncertain || stopping || unknownOrders || pending > 0,
    entriesLabel: uncertain ? "시험 진입 상태 미확인 · 실제 주문 대조 필요"
      : stopping || unknownOrders ? "시험 신규 진입 차단 · 종료 대조 중"
        : pending > 0 ? "시험 새 주문 대기 · 체결 대조 중" : "시험 신규 진입 허용",
    queueLabel: `미결 주문 일반 ${snapshot.order_queue?.active || 0} / 시험 ${pending ?? "미확인"}`,
    observedAt: typeof status.observedAt === "string" ? status.observedAt : "",
  };
}

function App() {
  const dataMaintenance = useDataMaintenance();
  const startup = useStartupProgress();
  const [currentSnapshot, setSnapshot] = useState(fallbackSnapshot);
  const [accountSwitchPending, setAccountSwitchPending] = useState(false);
  const snapshot = accountSwitchPending ? {
    ...disconnectedSnapshot(currentSnapshot.emergency_stop, currentSnapshot), api_connected: currentSnapshot.api_connected,
  } : currentSnapshot;
  const [selectedNav, setSelectedNav] = useState(LIVE_STARTUP_ROUTE);
  const [loading, setLoading] = useState(false);
  const [snapshotRefreshing, setSnapshotRefreshing] = useState(false);
  const [connectionError, setConnectionError] = useState("");
  const [accountRefreshState, setAccountRefreshState] = useState(initialAccountRefreshState);
  const [error, setError] = useState("");
  const [settingResults, setSettingResults] = useState({});
  const settingsInFlight = useRef(new Set());
  const [emergencyFeedback, setEmergencyFeedback] = useState("");
  const [emergencyAction, setEmergencyAction] = useState("");
  const [safetyConfirmation, setSafetyConfirmation] = useState(null);
  const [kisPreparationViews, setKisPreparationViews] = useState({});
  const [marketGapViews, setMarketGapViews] = useState({});
  const inspectionDeploymentRef = useRef("");
  const [runtimeActions, setRuntimeActions] = useState([]);
  const [runtimeActionFailures, setRuntimeActionFailures] = useState(() => readRuntimeActionRecovery(notificationStorage()));
  const runtimeRecoveryRef = useRef(runtimeActionFailures);
  const [selectedPreflight, setSelectedPreflight] = useState(null);
  const preflightTokenRef = useRef(0);
  const [kisInitializationMethod, setKisInitializationMethod] = useState("REVIEWED_REST");
  const [kisInitializationCutoff, setKisInitializationCutoff] = useState("");
  const [appearance, setAppearance] = useState(readAppearance);
  const [layoutMode, setLayoutMode] = useState(readLayoutMode);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(readSidebarCollapsed);
  const [searchQuery, setSearchQuery] = useState("");
  const [notificationsOpen, setNotificationsOpen] = useState(false);
  const [notificationState, setNotificationState] = useState(() => loadNotificationState(notificationStorage(), NOTIFICATION_STORAGE_KEY));
  const [notificationPersistenceAvailable, setNotificationPersistenceAvailable] = useState(true);
  const [notificationDiskStatus, setNotificationDiskStatus] = useState("loading");
  const [taskNotificationEvents, setTaskNotificationEvents] = useState(() => readTaskNotificationEvents(notificationStorage(), "live_trader"));
  const [selectedDeploymentId, setSelectedDeploymentId] = useState(() => readStoredValue(DEPLOYMENT_CONTEXT_STORAGE_KEY, ""));
  const workspaceRef = useRef(null);
  const notificationRef = useRef(null);
  const notificationPanelRef = useRef(null);
  const notificationWriteRef = useRef({ writing: false, pending: null, savedKey: null });
  const snapshotReadCoordinatorRef = useRef(null);
  if (!snapshotReadCoordinatorRef.current) snapshotReadCoordinatorRef.current = createSnapshotReadCoordinator();
  const snapshotResponseGateRef = useRef(null);
  if (!snapshotResponseGateRef.current) snapshotResponseGateRef.current = createSnapshotResponseGate();
  const accountRefreshRequestRef = useRef(null);
  const startupConnectionFlight = useRef(null);
  const startupPreferencesFlight = useRef(null);
  const startupAccountsFlight = useRef(null);
  const restoredPreferences = useRef(false);
  const startupAccountReadRef = useRef(null);
  if (!startupAccountReadRef.current) startupAccountReadRef.current = createStartupAccountRead();
  const snapshotSafetyEpochRef = useRef(0);
  const runtimeActionsRef = useRef([]);
  const accountSwitchInFlightRef = useRef(false);
  const emergencyActionInFlightRef = useRef("");
  const emergencyStopButtonRef = useRef(null);
  const safetyConfirmationReturnFocusRef = useRef(null);
  const safetyConfirmationResolverRef = useRef(null);
  const accountRefreshCoordinatorRef = useRef(null);
  if (!accountRefreshCoordinatorRef.current) {
    accountRefreshCoordinatorRef.current = createAccountRefreshCoordinator({
      syncExecutionEvents,
      runReconciliation,
    });
  }

  useEditablePanels(workspaceRef);

  useEffect(() => {
    const unregister = registerMarketGapPresenter((value) => setMarketGapViews((current) =>
      current[value.scopeKey]?.flowId > value.flowId ? current : { ...current, [value.scopeKey]: value }));
    return () => { unregister(); void cancelAllMarketGapPreparations(); };
  }, []);
  useEffect(() => {
    if (inspectionDeploymentRef.current && inspectionDeploymentRef.current === selectedDeploymentId) {
      inspectionDeploymentRef.current = "";
      return;
    }
    void cancelAllMarketGapPreparations();
  }, [selectedDeploymentId]);

  useEffect(() => {
    const unregister = registerKisPreparationPresenter((value) => {
      setKisPreparationViews((current) => current[value.scopeKey]?.flowId > value.flowId ? current
        : { ...current, [value.scopeKey]: value });
    });
    return () => { unregister(); void cancelAllKisStartPreparations("화면을 닫아 준비를 취소했습니다."); };
  }, []);

  useEffect(() => {
    const unregister = registerSafetyConfirmationPresenter((challenge) => new Promise((resolve) => {
      const focusTarget = emergencyActionInFlightRef.current === "release"
        ? emergencyStopButtonRef.current
        : document.activeElement;
      safetyConfirmationReturnFocusRef.current = focusTarget instanceof HTMLElement ? focusTarget : null;
      safetyConfirmationResolverRef.current = {
        challengeId: challenge.challengeId,
        resolve,
      };
      setSafetyConfirmation(challenge);
    }));
    return () => {
      unregister();
      const pending = safetyConfirmationResolverRef.current;
      safetyConfirmationResolverRef.current = null;
      if (pending) pending.resolve({ confirmed: false });
    };
  }, []);

  useEffect(() => {
    if (safetyConfirmation || emergencyAction) return;
    const target = safetyConfirmationReturnFocusRef.current;
    safetyConfirmationReturnFocusRef.current = null;
    if (target?.isConnected && document.activeElement === document.body) {
      target.focus({ preventScroll: true });
    }
  }, [safetyConfirmation, emergencyAction]);

  function resolveSafetyConfirmation(challengeId, decision) {
    const pending = safetyConfirmationResolverRef.current;
    if (!pending || pending.challengeId !== challengeId) return;
    safetyConfirmationResolverRef.current = null;
    setSafetyConfirmation(null);
    pending.resolve(decision);
  }

  function refresh() {
    if (emergencyActionInFlightRef.current || accountSwitchInFlightRef.current) return Promise.resolve();
    return snapshotReadCoordinatorRef.current.runSnapshot(async () => {
      if (emergencyActionInFlightRef.current || accountSwitchInFlightRef.current) return;
      const safetyEpoch = snapshotSafetyEpochRef.current;
      const responseToken = snapshotResponseGateRef.current.begin();
      setSnapshotRefreshing(true);
      try {
        const next = await getSnapshot();
        if (safetyEpoch !== snapshotSafetyEpochRef.current || !snapshotResponseGateRef.current.accept(responseToken, next)) return;
        setSnapshot({ ...next, api_connected: true });
        setConnectionError("");
        return next;
      } catch (err) {
        if (safetyEpoch !== snapshotSafetyEpochRef.current) return;
        const nativeEmergency = await getNativeEmergencyStopStatus();
        if (safetyEpoch !== snapshotSafetyEpochRef.current || !snapshotResponseGateRef.current.acceptFailure(responseToken)) return;
        setSnapshot((current) => disconnectedSnapshot(nativeEmergency, current));
        setConnectionError(err instanceof Error ? err.message : "API 연결 실패");
      } finally {
        setSnapshotRefreshing(false);
      }
    });
  }

  function refreshBrokerAccounts() {
    if (accountSwitchInFlightRef.current) return Promise.resolve({ ok: false, busy: true });
    if (accountRefreshRequestRef.current) return accountRefreshRequestRef.current;
    if (emergencyActionInFlightRef.current) return Promise.resolve({ ok: false, busy: true });
    const safetyEpoch = snapshotSafetyEpochRef.current;
    setAccountRefreshState((current) => ({ ...current, pending: true,
      waitingForSnapshot: snapshotReadCoordinatorRef.current.isSnapshotRunning(), error: "", warning: "" }));
    accountRefreshRequestRef.current = snapshotReadCoordinatorRef.current.runAccount(async () => {
      const responseToken = snapshotResponseGateRef.current.begin();
      try {
        if (safetyEpoch !== snapshotSafetyEpochRef.current || emergencyActionInFlightRef.current) return { ok: false, busy: true };
        setAccountRefreshState((current) => ({ ...current, waitingForSnapshot: false }));
        const result = await accountRefreshCoordinatorRef.current.run();
        if (safetyEpoch !== snapshotSafetyEpochRef.current
          || (result?.snapshot && !snapshotResponseGateRef.current.accept(responseToken, result.snapshot))) return result;
        setAccountRefreshState((current) => accountRefreshResultState(current, result));
        if (result?.snapshot) {
          setSnapshot({ ...result.snapshot, api_connected: true });
          setConnectionError("");
        }
        return result;
      } catch (err) {
        const reason = err instanceof Error ? err.message : "최신 계좌 상태를 확인하지 못했습니다.";
        if (safetyEpoch === snapshotSafetyEpochRef.current) {
          setAccountRefreshState((current) => ({ ...current, error: reason, warning: "" }));
        }
        return { ok: false, reason };
      } finally {
        accountRefreshRequestRef.current = null;
        setAccountRefreshState((current) => ({ ...current, pending: false, waitingForSnapshot: false }));
      }
    });
    return accountRefreshRequestRef.current;
  }

  function checkStartupAccounts(runId, first = false) {
    if (startupAccountsFlight.current) return startupAccountsFlight.current;
    const ticket = startup.begin('accounts', runId);
    const safetyEpoch = snapshotSafetyEpochRef.current;
    const read = first
      ? startupAccountReadRef.current(true, refreshBrokerAccounts) ?? accountRefreshRequestRef.current
      : refreshBrokerAccounts();
    startupAccountsFlight.current = Promise.resolve(read).then(result => {
      const observation = startupAccountObservation(safetyEpoch === snapshotSafetyEpochRef.current ? result : null);
      startup.finish(ticket, observation);
    }).finally(() => { startupAccountsFlight.current = null; });
    return startupAccountsFlight.current;
  }

  function checkStartupConnection(runId, first = false) {
    if (startupConnectionFlight.current) return startupConnectionFlight.current;
    const connection = startup.begin('connection', runId);
    const strategies = startup.begin('strategies', connection.runId);
    startupConnectionFlight.current = refresh().catch(() => undefined).then(next => {
      if (!next) {
        startup.finish(connection, { unavailable: true, detail: '프로그램 서버 응답을 확인하지 못했습니다.' });
        startup.finish(strategies, { unavailable: true, detail: '서버와 연결되면 전략 목록을 확인할 수 있습니다.' });
        startup.block('accounts', connection.runId, '서버와 연결되면 계좌·잔고를 확인할 수 있습니다.', 'settings');
        return undefined;
      }
      startup.finish(connection, { ok: true, detail: '프로그램 서버 응답을 확인했습니다.' });
      startup.finish(strategies, { ...startupStrategyObservation(next), observedAt: next.generated_at });
      return checkStartupAccounts(connection.runId, first);
    }).finally(() => { startupConnectionFlight.current = null; });
    return startupConnectionFlight.current;
  }

  function checkStartupPreferences(runId) {
    if (startupPreferencesFlight.current) return startupPreferencesFlight.current;
    const ticket = startup.begin('preferences', runId);
    startupPreferencesFlight.current = getUiSettings().then(result => {
      if (!result?.settings || typeof result.settings !== 'object' || Array.isArray(result.settings)) {
        throw new Error('화면 설정 응답이 올바르지 않습니다.');
      }
      if (!restoredPreferences.current) {
        restoreUiSettings(result.settings);
        const savedAppearance = result.settings.appearance ?? readAppearance();
        setAppearance(applyAppearance(savedAppearance));
        setLayoutMode(readLayoutMode());
        setSidebarCollapsed(readSidebarCollapsed());
        window.dispatchEvent(new Event(LAYOUT_RESTORE_EVENT));
        restoredPreferences.current = true;
      }
      startup.finish(ticket, { ok: true, detail: '저장된 화면 설정을 읽었습니다.' });
    }).catch(() => {
      startup.finish(ticket, { unavailable: true, detail: '저장된 화면 설정을 읽지 못했습니다. 현재 표시를 유지합니다.' });
    }).finally(() => { startupPreferencesFlight.current = null; });
    return startupPreferencesFlight.current;
  }

  function recheckStartup(first = false) {
    if (emergencyActionInFlightRef.current || accountSwitchInFlightRef.current
      || startupConnectionFlight.current || startupPreferencesFlight.current || startupAccountsFlight.current) return;
    const runId = startup.restart();
    void checkStartupPreferences(runId);
    void checkStartupConnection(runId, first);
  }

  const liveRuntimeActive = Boolean(
    snapshot.continuous_runtime?.running || snapshot.execution_streams?.running || snapshot.short_live_test_status?.active === true,
  );
  const pollingIntervals = livePollingIntervals(liveRuntimeActive);

  useEffect(() => { recheckStartup(true); }, []);

  useEffect(() => {
    const poll = createVisibleStatusPoll({ refresh, intervalMs: pollingIntervals.snapshotMs, readOnStart: false });
    return () => poll.dispose();
  }, [pollingIntervals.snapshotMs]);

  useEffect(() => {
    void startupAccountReadRef.current(snapshot.api_connected === true, refreshBrokerAccounts);
  }, [snapshot.api_connected]);

  useEffect(() => {
    applyAppearance(appearance);
  }, [appearance]);

  useEffect(() => {
    const exitLayoutEditing = (event) => {
      if (layoutMode !== "edit") return;
      if (event.detail) event.detail.handled = true;
      repairLivePanelOverlaps(workspaceRef.current);
      changeLayoutMode("locked");
    };
    window.addEventListener(LAYOUT_EDIT_EXIT_EVENT, exitLayoutEditing);
    return () => window.removeEventListener(LAYOUT_EDIT_EXIT_EVENT, exitLayoutEditing);
  }, [layoutMode]);

  useEffect(() => {
    if (layoutMode === "edit") return undefined;
    const frame = window.requestAnimationFrame(() => repairLivePanelOverlaps(workspaceRef.current));
    return () => window.cancelAnimationFrame(frame);
  }, [layoutMode, selectedNav]);

  useEffect(() => {
    applyLayoutMode(layoutMode);
    window.dispatchEvent(new Event(LAYOUT_RESTORE_EVENT));
  }, [layoutMode]);

  useEffect(() => {
    document.title = "[LIVE] Live Trader";
  }, []);

  const activeDeploymentIds = useMemo(() => runningDeploymentIds(snapshot.continuous_runtime), [snapshot.continuous_runtime]);
  const runningDeploymentId = snapshot.live_governance?.activeSession?.deploymentId || activeDeploymentIds[0] || "";
  const deploymentOptions = useMemo(
    () => buildCurrentDeploymentOptions(snapshot.strategies ?? [], {
      pinnedDeploymentIds: [...activeDeploymentIds, runningDeploymentId],
    }),
    [activeDeploymentIds, runningDeploymentId, snapshot.strategies],
  );

  const operationOptions = useMemo(
    () => buildCurrentDeploymentOptions(snapshot.strategies ?? [], {
      pinnedDeploymentIds: [...activeDeploymentIds, runningDeploymentId], includeReviewOnly: true,
    }),
    [activeDeploymentIds, runningDeploymentId, snapshot.strategies],
  );

  useEffect(() => {
    if (!notificationsOpen) return undefined;
    const closeOnKey = (event) => {
      if (event.key === "Escape" && (notificationRef.current?.contains(document.activeElement)
        || notificationPanelRef.current?.contains(document.activeElement))) closeNotifications();
    };
    const closeOnPointer = (event) => {
      if (!notificationRef.current?.contains(event.target) && !notificationPanelRef.current?.contains(event.target)) {
        setNotificationsOpen(false);
      }
    };
    window.addEventListener("keydown", closeOnKey);
    window.addEventListener("pointerdown", closeOnPointer);
    return () => {
      window.removeEventListener("keydown", closeOnKey);
      window.removeEventListener("pointerdown", closeOnPointer);
    };
  }, [notificationsOpen]);

  useLayoutEffect(() => {
    if (!notificationsOpen || !notificationPanelRef.current) return undefined;
    const panel = notificationPanelRef.current;
    const anchor = notificationRef.current?.querySelector(".notification-button");
    if (!anchor) return undefined;
    function position() {
      const rect = anchor.getBoundingClientRect();
      const top = Math.max(12, rect.bottom + 8);
      const left = Math.max(12, Math.min(rect.right - panel.offsetWidth, window.innerWidth - panel.offsetWidth - 12));
      panel.style.top = `${top}px`;
      panel.style.left = `${left}px`;
      panel.style.maxHeight = `${Math.max(80, window.innerHeight - top - 12)}px`;
    }
    position();
    panel.focus();
    window.addEventListener("resize", position);
    return () => window.removeEventListener("resize", position);
  }, [notificationsOpen]);

  async function runAction(action, { allowDuringEmergency = false, preserveSnapshotWithoutPayload = false, settingChange = false } = {}) {
    if (emergencyActionInFlightRef.current && !allowDuringEmergency) {
      return { ok: false, busy: true, reason: "emergency-action-in-progress" };
    }
    const safetyEpoch = snapshotSafetyEpochRef.current;
    const responseToken = snapshotResponseGateRef.current.begin();
    setLoading(true);
    try {
      const result = await action();
      if (safetyEpoch === snapshotSafetyEpochRef.current) {
        if ((result.snapshot || !preserveSnapshotWithoutPayload)
          && snapshotResponseGateRef.current.accept(responseToken, result.snapshot ?? result)) {
          setSnapshot({ ...(result.snapshot ?? result), api_connected: true });
          setConnectionError("");
        }
        setError(result.ok === false ? result.reason : result.syncWarning || "");
      }
      return result;
    } catch (err) {
      const reason = err instanceof Error ? err.message : "요청 실패";
      if (
        safetyEpoch === snapshotSafetyEpochRef.current
        && (isApiConnectionFailure(err) || isApiRequestTimeout(err))
      ) {
        const nativeEmergency = await getNativeEmergencyStopStatus();
        if (safetyEpoch === snapshotSafetyEpochRef.current && snapshotResponseGateRef.current.acceptFailure(responseToken)) {
          setSnapshot((current) => disconnectedSnapshot(nativeEmergency, current));
          setConnectionError(reason);
        }
      }
      if (safetyEpoch === snapshotSafetyEpochRef.current) setError(reason);
      return { ok: false, reason, cancelled: isSafetyConfirmationCancelled(err),
        outcomeUnknown: err?.runtimeBatchSubmissionAttempted === true || err?.runtimeSubmissionOutcomeUnknown === true
          || (settingChange && (isApiConnectionFailure(err) || isApiRequestTimeout(err)
            || err?.code === "INVALID_RESPONSE" || err?.status >= 500)) };
    } finally {
      setLoading(false);
    }
  }

  async function saveSetting(kind, setting, value) {
    const field = `${kind}:${setting.key}`;
    if (settingsInFlight.current.has(field)) return null;
    settingsInFlight.current.add(field);
    setSettingResults((current) => ({ ...current, [field]: { status: "pending", label: "저장 결과 확인 중", tone: "info" } }));
    try {
      const write = kind === "risk" ? setRiskSetting : setRetryPolicy;
      const result = await runAction(() => write(setting.key, value), { preserveSnapshotWithoutPayload: true, settingChange: true });
      const outcome = settingActionResult(result);
      setSettingResults((current) => ({ ...current, [field]: outcome }));
      if (outcome) {
        const id = `setting-result:${globalThis.crypto.randomUUID()}`;
        setNotificationState((current) => recordLiveSettingResult(current, outcome, { id, title: setting.label }));
      }
      return result;
    } finally {
      settingsInFlight.current.delete(field);
    }
  }

  async function saveBrokerEnvironment(values, confirmed) {
    const action = () => saveEnvSettings(values, confirmed);
    if (accountSwitchInFlightRef.current) return { ok: false, reason: "계좌 연결 변경을 확인 중입니다." };
    accountSwitchInFlightRef.current = true;
    snapshotSafetyEpochRef.current += 1;
    setAccountSwitchPending(true);
    setAccountRefreshState(initialAccountRefreshState);
    try {
      const result = await runAction(action, { preserveSnapshotWithoutPayload: true });
      if (result.account_configuration_changed) {
        preflightTokenRef.current += 1;
        setSelectedPreflight(null);
        setKisPreparationViews({});
        setMarketGapViews({});
      }
      return result;
    } finally {
      accountSwitchInFlightRef.current = false;
      setAccountSwitchPending(false);
    }
  }

  function updateRecovery(row, keep) {
    const next = runtimeRecoveryRef.current.filter((item) => item.requestId !== row.requestId);
    if (keep) next.push(row);
    if (writeRuntimeActionRecovery(notificationStorage(), next) || !keep) {
      runtimeRecoveryRef.current = next;
      return true;
    }
    return false;
  }

  async function checkRuntimeAction(failure) {
    setRuntimeActionFailures((current) => current.map((row) => row.requestId === failure.requestId ? { ...row, checking: true } : row));
    const receipt = await getRuntimeActionReceipt(failure.requestId).catch(() => null);
    const resolved = readRuntimeActionResult(receipt, failure);
    const observed = observeRuntimeAction(await refresh(), failure);
    if (resolved) updateRecovery(failure, false);
    setRuntimeActionFailures((current) => current.map((row) => row.requestId === failure.requestId
      ? { ...row, checking: false, unknown: !resolved, observed: resolved?.ok === true,
        partial: resolved?.partial === true, runtimeStopped: resolved?.runtimeStopped === true,
        reason: resolved?.reason || observed || "원래 요청의 서버 결과를 아직 확인하지 못했습니다." } : row));
  }

  async function runRuntimeAction(kind, scope, action, { trackRecovery = true } = {}) {
    if (runtimeActionInProgress(runtimeActionsRef.current, scope, kind === "stop" ? "stop" : undefined)) {
      return { ok: false, busy: true, reason: "같은 운용의 요청을 확인 중입니다." };
    }
    if (runtimeActionInProgress(runtimeRecoveryRef.current, scope, kind === "stop" ? "stop" : undefined)) {
      return { ok: false, busy: true, reason: "같은 운용의 이전 요청 결과를 먼저 확인하세요." };
    }
    setRuntimeActionFailures((current) => current.filter((failure) => !runtimeActionInProgress([failure], scope)));
    const pending = { ...scope, kind };
    runtimeActionsRef.current = [...runtimeActionsRef.current, pending];
    setRuntimeActions(runtimeActionsRef.current);
    let submitted = null;
    const beforeDispatch = trackRecovery && scope.deploymentId ? () => {
      const sentAt = Date.now();
      const requestId = globalThis.crypto.randomUUID();
      const receiptScope = { ...pending, requestId, sentAt };
      if (!updateRecovery(receiptScope, true)) throw new Error("원래 요청을 복구할 정보를 저장하지 못했습니다. 시작·중지 요청을 보내지 않았습니다.");
      submitted = receiptScope;
      return requestId;
    } : undefined;
    try {
      const result = await action(beforeDispatch);
      const unknown = Boolean(submitted && (result?.outcomeUnknown || typeof result?.ok !== "boolean"));
      if (submitted && !unknown) updateRecovery(submitted, false);
      if (result?.ok === false && !result.cancelled) {
        const reason = result.reason || (kind === "start" ? "시작 결과를 확인하지 못했습니다." : "중지 결과를 확인하지 못했습니다.");
        if (!trackRecovery && result.outcomeUnknown) return result;
        setRuntimeActionFailures((current) => [...current, { ...(submitted || pending), reason, unknown,
          partial: !unknown && kind === "stop" && result.runtimeStopped === true, runtimeStopped: result.runtimeStopped === true }]);
      } else if (unknown) {
        setRuntimeActionFailures((current) => [...current, { ...submitted, unknown, reason: "서버 응답에서 실행 상태를 확인하지 못했습니다." }]);
      } else if (submitted && result?.ok === true) {
        const evidence = observeRuntimeAction(result.snapshot, submitted);
        setRuntimeActionFailures((current) => [...current, { ...submitted, observed: Boolean(evidence), accepted: true,
          reason: evidence || "서버가 요청을 접수했습니다. 아래 운용 상태에서 실제 진행 결과를 확인하세요." }]);
      }
      return result;
    } finally {
      runtimeActionsRef.current = runtimeActionsRef.current.filter((row) => row !== pending);
      setRuntimeActions(runtimeActionsRef.current);
    }
  }

  function runRuntimeStart(profileId, mode, selectionContext = deploymentContext, batchContext = null) {
    return runRuntimeAction("start", { profileId, deploymentId: selectionContext.id, brokerId: selectionContext.brokerId,
      strategyId: selectionContext.strategyId, portfolioId: selectionContext.portfolioId, mode }, async (beforeDispatch) => {
      const result = await performRuntimeStart(profileId, mode, selectionContext, batchContext, beforeDispatch);
      setNotificationState(current => recordLiveStartResult(current, result, { ...selectionContext, mode }));
      return result;
    }, { trackRecovery: !batchContext });
  }

  function runRuntimeStop(profileId, runtimeId = "", deploymentId = "", brokerId = "") {
    return runRuntimeAction("stop", { profileId, runtimeId, deploymentId, brokerId }, (beforeDispatch) =>
      runAction(() => stopContinuousRuntime(profileId, { runtimeId, deploymentId, brokerId, beforeDispatch }),
        { preserveSnapshotWithoutPayload: true }),
    );
  }

  async function performRuntimeStart(profileId, mode, selectionContext, batchContext, beforeDispatch) {
    if (accountSwitchInFlightRef.current) return { ok: false, reason: "계좌 연결 변경을 확인 중입니다." };
    const args = [profileId, mode, selectionContext.portfolioId, selectionContext.id, selectionContext.strategyId];
    const brokerId = String(selectionContext.brokerId || "").toLowerCase();
    if (profileId === "crypto" && mode === "MONITOR" && args.slice(2).every((value) => value === "") && !batchContext) {
      return runAction(() => startContinuousRuntime(...args), { preserveSnapshotWithoutPayload: true });
    }
    if (profileId === "crypto") {
      try {
        return await prepareMarketGapsForStart({ profile_id: profileId, mode,
          portfolio_id: args[2], deployment_id: args[3], strategy_id: args[4] }, {
          accountKey: selectionContext.accountId || selectionContext.id,
          label: selectionContext.portfolioName || selectionContext.name || "선택한 코인 구성",
          continueStart: (marketGapPreparationId) => runAction(() => startContinuousRuntime(...args, { marketGapPreparationId, batchContext, beforeDispatch }), { preserveSnapshotWithoutPayload: true }),
        });
      } catch (err) {
        const cancelled = err?.code === "MARKET_GAP_CANCELLED";
        if (!cancelled) setError(err?.message || "최근 체결 공백을 확인하지 못했습니다.");
        return { ok: false, cancelled, reason: err?.message, outcomeUnknown: err?.runtimeSubmissionOutcomeUnknown === true };

      }
    }
    if (profileId !== "stock" || brokerId === "toss" || !["SMALL_LIVE", "FULL_LIVE"].includes(mode)) return runAction(() => startContinuousRuntime(...args, { batchContext, brokerId, beforeDispatch }), { preserveSnapshotWithoutPayload: true });
    if (emergencyActionInFlightRef.current) return { ok: false, reason: "emergency-action-in-progress" };
    const safetyEpoch = snapshotSafetyEpochRef.current;
    const responseToken = snapshotResponseGateRef.current.begin();
    try {
      // This account's preparation never owns the application-wide loading state.
      const result = await startContinuousRuntime(...args, {
        batchContext,
        beforeDispatch,
        initializationOptions: kisInitializationMethod === "PUBLIC_H0STCNT0"
          ? { method: "PUBLIC_H0STCNT0", cutoff: kisInitializationCutoff ? new Date(kisInitializationCutoff).toISOString() : "" }
          : { method: "REVIEWED_REST", cutoff: null },
        accountKey: selectionContext.accountId || "stock",
        label: selectionContext.portfolioName || selectionContext.name || "한국투자증권",
      });
      if (safetyEpoch === snapshotSafetyEpochRef.current) {
        if (result.snapshot && snapshotResponseGateRef.current.accept(responseToken, result.snapshot)) {
          setSnapshot({ ...result.snapshot, api_connected: true });
          setConnectionError("");
        }
        setError(result.ok === false ? result.reason : result.syncWarning || "");
      }
      return result;
    } catch (err) {
      const cancelled = ["KIS_PREPARATION_CANCELLED", "SAFETY_CONFIRMATION_CANCELLED"].includes(err?.code);
      const reason = err instanceof Error ? err.message : "KIS 시세 준비 실패";
      if (!cancelled && safetyEpoch === snapshotSafetyEpochRef.current) setError(reason);
      return { ok: false, cancelled, reason,
        outcomeUnknown: err?.runtimeBatchSubmissionAttempted === true || err?.runtimeSubmissionOutcomeUnknown === true };
    }
  }

  async function runSelectedPreflight() {
    const { id, strategyId } = deploymentContext;
    if (!id) return { ok: false, reason: "내 운용에서 대상을 선택하세요." };
    const token = ++preflightTokenRef.current;
    const result = await runAction(() => runFinalPreflight(id, strategyId));
    if (preflightTokenRef.current === token && result?.ok === true
      && result.preflight_scope?.deployment_id === id && Array.isArray(result.preflight_checks)) {
      setSelectedPreflight({ id, checks: result.preflight_checks });
    }
    return result;
  }

  function updateAppearance(partial) {
    setAppearance((current) => {
      const next = applyAppearance({ ...current, ...partial });
      persistUiSettings({ appearance: next });
      return next;
    });
  }

  function changeLayoutMode(mode) {
    const next = applyLayoutMode(mode);
    setLayoutMode(next);
    persistUiSettings({ layoutMode: next });
    if (next === "edit") window.dispatchEvent(new Event(LAYOUT_BASELINE_EVENT));
  }

  function toggleSidebarCollapsed() {
    setSidebarCollapsed((current) => {
      const next = !current;
      saveSidebarCollapsed(next);
      persistUiSettings({ sidebarCollapsed: next });
      return next;
    });
  }

  function resetWorkspaceLayout() {
    try {
      window.localStorage.removeItem(PANEL_SIZE_STORAGE_KEY);
      window.localStorage.removeItem(PANEL_POSITION_STORAGE_KEY);
      persistUiSettings({ panelSizes: {}, panelPositions: {} });
    } catch {
      // The event below still resets the visible layout.
    }
    window.dispatchEvent(new Event(LAYOUT_RESET_EVENT));
  }

  function navigateWorkspace(navId) {
    const route = liveNavigationRoute(navId);
    setSelectedNav(route);
    setNotificationsOpen(false);
  }

  function closeNotifications() {
    setNotificationsOpen(false);
    notificationRef.current?.querySelector(".notification-button")?.focus();
  }

  function confirmSafetyChange(message, action) {
    if (!window.confirm(message)) return Promise.resolve({ ok: false, cancelled: true });
    return runAction(action);
  }

  function beginEmergencyAction(action) {
    if (emergencyActionInFlightRef.current) return false;
    emergencyActionInFlightRef.current = action;
    snapshotSafetyEpochRef.current += 1;
    setEmergencyAction(action);
    return true;
  }

  function finishEmergencyAction(action) {
    if (emergencyActionInFlightRef.current === action) {
      emergencyActionInFlightRef.current = "";
    }
    setEmergencyAction((current) => (current === action ? "" : current));
  }

  async function engageGlobalKill() {
    if (emergencyActionInFlightRef.current) {
      return { ok: false, busy: true, reason: "emergency-action-in-progress" };
    }
    if (!beginEmergencyAction("engage")) {
      return { ok: false, busy: true, reason: "emergency-action-in-progress" };
    }
    const apiWasConnected = snapshot.api_connected === true;
    setLoading(true);
    setEmergencyFeedback("독립 긴급정지 래치를 기록하는 중입니다.");
    let nativeResult = null;
    let nativeFailClosed = null;
    try {
      try {
        nativeResult = await engageNativeEmergencyStop("operator global Kill Switch");
        setSnapshot((current) => ({
          ...current,
          kill_switch: true,
          new_entries_blocked: true,
          emergency_stop: { ...nativeResult, available: true, status_available: true },
        }));
        setEmergencyFeedback("독립 Kill 래치가 저장되었습니다. 이후 Broker POST는 차단됩니다.");
      } catch (nativeError) {
        const details = nativeError?.details;
        if (details?.active === true) {
          nativeFailClosed = details;
          setSnapshot((current) => ({
            ...current,
            kill_switch: true,
            new_entries_blocked: true,
            emergency_stop: { ...details, available: true, status_available: true },
          }));
        }
        if (!apiWasConnected) {
          const reason = nativeError instanceof Error ? nativeError.message : "독립 긴급정지 실패";
          setEmergencyFeedback(
            nativeFailClosed
              ? `Kill 내구 저장 실패 · 현재 프로세스는 Fail-Closed입니다: ${reason}`
              : `Kill 래치 저장 실패: ${reason}`,
          );
          setError(reason);
          return { ok: false, reason, active: nativeFailClosed?.active === true };
        }
      }

      if (apiWasConnected) {
        const result = await setFlag("kill_switch", true, true);
        const nextSnapshot = result.snapshot ?? result;
        const effectiveEmergency = nativeResult || nativeFailClosed;
        setSnapshot((current) => ({
          ...current,
          ...nextSnapshot,
          api_connected: true,
          ...(effectiveEmergency?.active === true
            ? {
                kill_switch: true,
                new_entries_blocked: true,
                emergency_stop: {
                  ...effectiveEmergency,
                  available: true,
                  status_available: true,
                },
              }
            : {}),
        }));
        if (result.ok === false) {
          setError(result.reason || "Kill 후속 정리 실패");
          setEmergencyFeedback(
            nativeResult?.ok === true
              ? "독립 Kill은 유지되지만 Runtime 정리 결과를 확인해야 합니다."
              : `Kill 실패: ${result.reason || "원인 미확인"}`,
          );
        } else {
          setError("");
          setEmergencyFeedback("Kill 고정 완료 · 신규 주문 차단 및 Runtime 정리를 요청했습니다.");
        }
        return result;
      }
      return nativeResult || { ok: false, reason: "독립 긴급정지 실패" };
    } catch (apiError) {
      const reason = apiError instanceof Error ? apiError.message : "Kill 후속 정리 실패";
      const effectiveEmergency = nativeResult || nativeFailClosed;
      setSnapshot((current) => ({
        ...current,
        api_connected: false,
        kill_switch: effectiveEmergency?.active === true || current.kill_switch === true,
        new_entries_blocked: effectiveEmergency?.active === true ? true : current.new_entries_blocked,
        emergency_stop: effectiveEmergency
          ? { ...effectiveEmergency, available: true, status_available: true }
          : current.emergency_stop,
      }));
      setError(reason);
      setEmergencyFeedback(
        nativeResult?.ok === true
          ? "API 정리는 실패했지만 독립 Kill 래치는 유지됩니다. API 복구 전에는 해제할 수 없습니다."
          : nativeFailClosed
            ? "API 정리는 실패했고 내구 저장도 확인되지 않았습니다. 현재 프로세스는 Fail-Closed입니다."
            : `Kill 실패: ${reason}`,
      );
      return { ok: nativeResult?.ok === true, reason };
    } finally {
      setLoading(false);
      finishEmergencyAction("engage");
    }
  }

  async function releaseGlobalKill() {
    if (emergencyActionInFlightRef.current) {
      return { ok: false, busy: true, reason: "emergency-action-in-progress" };
    }
    if (snapshot.api_connected !== true) {
      setEmergencyFeedback("Kill 해제는 복구된 HTTP API의 안전 확인을 거쳐야 합니다.");
      return { ok: false, reason: "api-confirmed-release-required" };
    }
    if (!beginEmergencyAction("release")) {
      return { ok: false, busy: true, reason: "emergency-action-in-progress" };
    }
    setEmergencyFeedback("Kill 해제 안전 경계를 확인하는 중입니다.");
    try {
      const result = await runAction(
        () => setFlag("kill_switch", false, true),
        { allowDuringEmergency: true },
      );
      if (result?.ok === true) {
        setEmergencyFeedback("Kill 해제 완료 · 재무장 전까지 다른 LIVE 게이트는 계속 차단합니다.");
      } else {
        setEmergencyFeedback(`Kill 해제 실패: ${result?.reason || "원인 미확인"}`);
      }
      return result;
    } finally {
      finishEmergencyAction("release");
    }
  }

  function emergencyKillFromSafetyConfirmation() {
    if (emergencyActionInFlightRef.current === "release") {
      setEmergencyFeedback("Kill 해제 확인을 취소했습니다. 현재 Kill은 계속 유지됩니다.");
      return;
    }
    void engageGlobalKill();
  }

  async function selectConnectedStrategy(deploymentId) {
    await snapshotReadCoordinatorRef.current.waitForPendingReads();
    if (emergencyActionInFlightRef.current) return false;
    const updated = await refresh();
    const found = updated && buildCurrentDeploymentOptions(updated.strategies).some((item) => item.id === deploymentId);
    if (found) selectDeploymentContext(deploymentId);
    return Boolean(found);
  }

  function selectDeploymentContext(deploymentId) {
    if (deploymentId !== selectedDeploymentId) {
      preflightTokenRef.current += 1;
      setSelectedPreflight(null);
    }
    setSelectedDeploymentId(deploymentId);
    try {
      window.localStorage.setItem(DEPLOYMENT_CONTEXT_STORAGE_KEY, JSON.stringify(deploymentId));
    } catch {
      // Storage-restricted runtimes keep the context for this session only.
    }
  }

  const selectedNavRoot = liveNavigationRoot(selectedNav);
  const showingProgramDiagnostics = selectedNav === LIVE_STARTUP_ROUTE;
  const pageHelp = pageProfiles[selectedNav === "audit" ? "incidents" : selectedNav] ?? pageProfiles.overview;
  const title = selectedNav === "functional-test" ? pageHelp.title : navItems.find((item) => item.id === selectedNavRoot)?.label ?? pageProfiles.overview.title;
  const selectedOperation = operationOptions.find((option) => option.id === selectedDeploymentId);
  const selectedStrategy = selectedOperation?.strategy ?? null;
  const deploymentContext = strategyDeploymentContext(selectedStrategy);
  const activeRuntimeCount = runtimeRows(snapshot.continuous_runtime).filter(row => row.running === true).length;
  const shortLiveHeader = shortLiveHeaderState(snapshot);
  useEffect(() => {
    let mounted = true;
    getNotificationCenterState().then(payload => {
      if (!mounted) return;
      if (payload.ok !== true) throw new Error("알림 기록 확인 실패");
      if (payload.state) {
        const storage = { getItem: () => JSON.stringify(payload.state) };
        setNotificationState(loadNotificationState(storage, NOTIFICATION_STORAGE_KEY));
        notificationWriteRef.current.savedKey = JSON.stringify([payload.state.events.map(event => event?.id), payload.state.readIds]);
      }
      setNotificationDiskStatus("ready");
    }).catch(() => {
      if (!mounted) return;
      setNotificationDiskStatus("unavailable");
      setNotificationPersistenceAvailable(false);
    });
    return () => { mounted = false; };
  }, []);

  useEffect(() => {
    if (accountSwitchPending || notificationDiskStatus === "loading") return;
    setNotificationState(current => applyLiveNotificationSnapshot(current, currentSnapshot, {
      connectionFailed: Boolean(connectionError && currentSnapshot.api_connected !== true),
      accountRefreshFailed: Boolean(accountRefreshState.error),
      accountRefreshConfirmedAt: accountRefreshState.lastSuccessAt,
    }));
  }, [currentSnapshot, connectionError, accountRefreshState.error, accountRefreshState.lastSuccessAt, accountSwitchPending, notificationDiskStatus]);

  useEffect(() => {
    if (notificationDiskStatus === "loading") return;
    const queue = notificationWriteRef.current;
    // Reinstate the durable incident history, not every healthy polling tick.
    const key = JSON.stringify([notificationState.events.map(event => event.id), notificationState.readIds]);
    if (key === queue.savedKey || key === queue.pending?.key) return;
    saveNotificationState(notificationStorage(), NOTIFICATION_STORAGE_KEY, notificationState);
    if (notificationDiskStatus !== "ready" || !notificationState.events.length && queue.savedKey === null) return;
    queue.pending = { key, state: notificationState };
    if (queue.writing) return;
    queue.writing = true;
    void (async () => {
      try {
        while (queue.pending) {
          const pending = queue.pending;
          queue.pending = null;
          try {
            if (pending.key === queue.savedKey) continue;
            const reply = await writeNotificationCenterState(pending.state);
            setNotificationPersistenceAvailable(reply?.ok === true);
            if (reply?.ok) queue.savedKey = pending.key;
          } catch {
            setNotificationPersistenceAvailable(false);
          }
        }
      } finally {
        queue.writing = false;
      }
    })();
  }, [notificationState, notificationDiskStatus]);
  function refreshTaskNotificationEvents() {
    setTaskNotificationEvents(readTaskNotificationEvents(notificationStorage(), "live_trader"));
  }

  function markNotificationRead(ids) {
    const taskIds = new Set(taskNotificationEvents.map(event => event.id));
    if (ids.some(id => taskIds.has(id))) {
      markTaskNotificationEventsRead(notificationStorage(), "live_trader", ids);
      refreshTaskNotificationEvents();
    }
    setNotificationState(current => markNotificationEventsRead(current, ids));
  }

  useEffect(() => {
    window.addEventListener("ts:task-notification", refreshTaskNotificationEvents);
    return () => window.removeEventListener("ts:task-notification", refreshTaskNotificationEvents);
  }, []);

  const notifications = useMemo(() => {
    const view = notificationView(notificationState);
    const eventIds = new Set(view.events.map(event => event.id));
    const tasks = taskNotificationEvents.filter(event => !eventIds.has(event.id));
    const events = [...view.events, ...tasks].sort((first, second) =>
      (second.occurredAt || second.recordedAt).localeCompare(first.occurredAt || first.recordedAt));
    return { ...view, events, unreadCount: events.filter(event => !event.read).length };
  }, [notificationState, taskNotificationEvents]);

  return (
    <div className={`app-shell ${sidebarCollapsed ? "sidebar-collapsed" : ""}`}>
      <aside className="sidebar">
        <div className="brand-block" aria-label="Live Trader">
          <div className="brand-mark">
            <img src={appIcon} alt="" width="32" height="32" />
          </div>
          <div>
            <strong>Live Trader</strong>
            <span className="brand-environment">실거래</span>
          </div>
        </div>
        <nav className="nav-list" aria-label="주요 메뉴">
          {navGroups.map((group) => (
            <div className="nav-group" key={group.id} role="group" aria-label={group.label}>
              <span className="nav-group-label">{group.label}</span>
              {group.itemIds.map((itemId) => {
                const item = navItems.find((candidate) => candidate.id === itemId);
                const Icon = item.icon;
                return (
                  <button
                    aria-label={item.label}
                    className={`nav-item ${selectedNavRoot === item.id ? "active" : ""}`}
                    type="button"
                    key={item.id}
                    aria-current={selectedNavRoot === item.id ? "page" : undefined}
                    data-ts-selected={selectedNavRoot === item.id ? "true" : undefined}
                    onClick={() => navigateWorkspace(item.defaultRoute ?? item.id)}
                    title={item.label}
                  >
                    <Icon size={17} aria-hidden="true" />
                    <span>{item.label}</span>
                  </button>
                );
              })}
            </div>
          ))}
        </nav>
        <div className="sidebar-footer">
          <span>긴급 정지 상태</span>
          <StatusPill tone={snapshot.kill_switch === true ? "danger" : snapshot.api_connected === true && snapshot.kill_switch === false ? "success" : "warning"}>
            {snapshot.kill_switch === true ? "KILLED" : snapshot.api_connected === true ? snapshot.kill_switch === false ? "NORMAL" : "미확인" : snapshot.emergency_stop?.available ? "긴급 정지 가능" : "API 끊김"}
          </StatusPill>
        </div>
      </aside>

      <main className={`workspace layout-${layoutMode}`} ref={workspaceRef} data-layout-mode={layoutMode}>
        <header className="topbar">
          <div className="topbar-left">
            <IconButton
              className="sidebar-toggle"
              active={sidebarCollapsed}
              aria-label={sidebarCollapsed ? "탭 화면 펼치기" : "탭 화면 접기"}
              pressed={sidebarCollapsed}
              title={sidebarCollapsed ? "탭 화면 펼치기" : "탭 화면 접기"}
              onClick={toggleSidebarCollapsed}
            >
              <PanelLeft size={18} />
            </IconButton>
            <div className="topbar-title-block">
              <h1 id="live-page-title">{title}</h1>
            </div>
            {pageHelp.summary && <FeatureHelp key={selectedNav} title={pageHelp.title} description={pageHelp.summary} details={pageHelp.details}>
              {isLiveOperationRoute(selectedNav) && <StockSessionGuide />}
            </FeatureHelp>}
          </div>
          <div className="topbar-actions">
            <StatusPill tone="info">실계좌</StatusPill>
            {(selectedNav !== "functional-test" || shortLiveHeader) && <>
              <StatusPill tone={ordinaryRuntimeKnown(snapshot) ? (activeRuntimeCount ? "success" : "neutral") : "warning"}>
                {!ordinaryRuntimeKnown(snapshot) ? "실행 상태 미확인" : activeRuntimeCount ? `실행 중 ${activeRuntimeCount}개`
                  : ordinaryRuntimeActive(snapshot) ? "실행 중 · 개수 미확인" : "실행 대기"}
              </StatusPill>
              {shortLiveHeader && <StatusPill tone={shortLiveHeader.tone}>{shortLiveHeader.label}</StatusPill>}
              {(shortLiveHeader || ordinaryRuntimeActive(snapshot)) && <StatusPill tone={shortLiveHeader ? (shortLiveHeader.entriesBlocked ? "warning" : "success") : ordinaryEntryStatus(snapshot).tone}>
                {shortLiveHeader?.entriesLabel || ordinaryEntryStatus(snapshot).label}
              </StatusPill>}
            </>}
            <StatusPill tone={(snapshot.order_queue?.active || 0) ? "warning" : "neutral"}>
              {snapshot.api_connected && shortLiveHeader?.queueLabel ? shortLiveHeader.queueLabel : activeOrderCountLabel(snapshot)}
            </StatusPill>
            <div className="notification-wrap" ref={notificationRef}>
              <IconButton
                className="notification-button"
                active={notificationsOpen}
                aria-label={notifications.unreadCount > 0 ? `알림 · 읽지 않은 알림 ${notifications.unreadCount}건` : "알림"}
                aria-expanded={notificationsOpen}
                onClick={() => setNotificationsOpen(open => !open)}
              >
                <Bell size={17} />
                {notifications.unreadCount > 0 && <span className="notification-count" aria-hidden="true">{notifications.unreadCount}</span>}
              </IconButton>
              {notificationsOpen && createPortal(
                <div className="notification-panel" data-testid="notification-panel" ref={notificationPanelRef} tabIndex={-1}>
                  <NotificationCenter view={notifications} scopeLabel="Live Trader 전체"
                    onRead={markNotificationRead}
                    onNavigate={navigateWorkspace} onClose={closeNotifications} persistenceAvailable={notificationPersistenceAvailable}
                    readyHint="실거래 시작 조건은 실거래 점검에서 확인할 수 있습니다." />
                </div>, document.body
              )}
            </div>
            <button
              className={`danger-button emergency-stop-button ${snapshot.kill_switch ? "active" : ""}`}
              aria-busy={emergencyAction ? "true" : "false"}
              disabled={Boolean(emergencyAction)}
              ref={emergencyStopButtonRef}
              type="button"
              onClick={() =>
                snapshot.kill_switch && snapshot.api_connected
                  ? releaseGlobalKill()
                  : engageGlobalKill()
              }
            >
              <CircleStop size={17} />
              {emergencyAction === "engage"
                ? "Kill 고정 중"
                : emergencyAction === "release"
                  ? "Kill 해제 확인 중"
                  : snapshot.kill_switch && snapshot.api_connected
                    ? "Kill 해제"
                    : snapshot.kill_switch
                      ? "Kill 재고정"
                      : "전체 긴급 정지"}
            </button>
            {emergencyFeedback && (
              <span
                className={`emergency-stop-feedback ts-text-region ${snapshot.kill_switch ? "active" : ""}`}
                role="status"
                title={emergencyFeedback}
              >
                {emergencyFeedback}
              </span>
            )}
          </div>
        </header>

        <WorkspaceContent
          dataMaintenance={dataMaintenance}
          selectedNav={selectedNav}
          onNavigate={navigateWorkspace}
          snapshot={snapshot}
          deploymentContext={deploymentContext}
          selectedStrategy={selectedStrategy}
          operationOptions={operationOptions}
          missingSelectedOperation={Boolean(selectedDeploymentId && !selectedOperation)}
          selectedOperationReviewOnly={selectedOperation?.reviewOnly === true}
          batchOptions={deploymentOptions.map(option => ({...option, context: strategyDeploymentContext(option.strategy), profileId: deploymentRuntimeProfile(strategyDeploymentContext(option.strategy)), running: activeDeploymentIds.includes(option.id)}))}
          onDeploymentSelect={(id) => {
            if (id !== selectedDeploymentId) inspectionDeploymentRef.current = id;
            selectDeploymentContext(id);
          }}
          onInspectDeployment={(id) => {
            if (id !== selectedDeploymentId) inspectionDeploymentRef.current = id;
            selectDeploymentContext(id);
            navigateWorkspace("automation");
          }}
          onDirectStrategyConnected={selectConnectedStrategy}
          searchQuery={searchQuery}
          pageContext={(
            <section className={`live-page-status${snapshot.api_connected === false && connectionError ? " api-connection-banner" : ""}`}
              aria-label="연결 및 자료 준비 상태">
              <div className="live-page-connection">
                <div className="live-page-status-label" role="status">
                  <Network size={18} />
                  <strong>{snapshotRefreshing ? "연결 확인 중" : snapshot.api_connected === true ? "로컬 서버 연결됨" : "현재 운용 상태 미확인"}</strong>
                </div>
                {(snapshot.api_connected === false || error) && <details className="live-page-status-detail ts-disclosure">
                  <summary>{snapshot.api_connected === false ? "연결 상세" : "작업 메시지"}</summary>
                  <div>
                    {snapshot.api_connected === false && <>
                      <strong>연결이 끊겨도 진행 중인 거래가 계속될 수 있습니다.</strong>
                      <p>{connectionError || "현재 로컬 서버 응답을 확인하지 못했습니다."} · {snapshot.emergency_stop?.active
                        ? snapshot.emergency_stop?.durable
                          ? "독립 Kill 래치는 내구 저장된 상태입니다."
                          : "독립 Kill은 Fail-Closed지만 내구 저장을 확인해야 합니다."
                        : snapshot.emergency_stop?.available
                          ? snapshot.emergency_stop?.status_available
                            ? "독립 Kill 래치는 현재 해제 상태이며 Kill 실행 경로는 사용 가능합니다."
                            : "독립 Kill 상태는 확인하지 못했지만 Kill 실행 경로는 사용 가능합니다."
                          : "독립 Kill은 데스크톱 앱에서만 실행할 수 있습니다."}
                      </p>
                    </>}
                    {error && error !== connectionError && <p>작업 메시지 · {error}</p>}
                  </div>
                </details>}
              </div>
              <div className="live-page-status-actions">
                {!showingProgramDiagnostics && selectedNav !== "progress" &&
                  Object.values(marketGapViews).some((view) => !["COMPLETE", "CANCELLED"].includes(view.phase)) &&
                  <details className="live-page-status-detail ts-disclosure">
                    <summary>시세 준비 상세</summary>
                    <div><MarketGapPreparationPanel views={marketGapViews}
                      compact={!["automation", "automation-batch"].includes(selectedNav)} onOpen={() => navigateWorkspace("progress")}
                      onCancel={(key) => { void cancelMarketGapPreparation(key); }} onContinue={continueMarketGapPreparation} /></div>
                  </details>}
                {snapshot.api_connected === false &&
                  <button className="mini-button" type="button" disabled={loading || snapshotRefreshing || accountRefreshState.pending} aria-busy={snapshotRefreshing || accountRefreshState.pending} onClick={refresh}>
                    <RefreshCcw size={14} />
                    {snapshotRefreshing ? "연결 확인 중…" : accountRefreshState.pending ? "계좌 조회 완료 대기…" : "다시 연결"}
                  </button>}
              </div>
            </section>
          )}
          preparationContent={(
            <>
              {deploymentContext?.brokerId === "kis" && <section className="panel" aria-label="국내 시세 준비 방법">
                <label>시세 준비 방법 <select value={kisInitializationMethod} onChange={(event) => { void cancelAllKisStartPreparations(); setKisInitializationMethod(event.target.value); }}>
                  <option value="REVIEWED_REST">기존 분봉 자료로 준비</option><option value="PUBLIC_H0STCNT0">장중 체결 자료를 직접 모으기</option>
                </select></label>
                {kisInitializationMethod === "PUBLIC_H0STCNT0" && <>
                  <label>수집 종료 시각 <input type="datetime-local" step="300" value={kisInitializationCutoff} onChange={(event) => { void cancelAllKisStartPreparations(); setKisInitializationCutoff(event.target.value); }} /></label>
                  <p>같은 정규장에서 최소 250분을 모읍니다. 오후 3시 20분 이전의 미래 5분 경계를 선택해 주세요. 준비 중 취소할 수 있으며 완료 후 별도로 계좌와 시작 여부를 확인합니다.</p>
                </>}
              </section>}
              <KisNativePreparationPanel views={kisPreparationViews} onCancel={(key) => { void cancelKisStartPreparation(key); }} />
            </>
          )}
          startupContent={showingProgramDiagnostics && <StartupProgress
            view={startup}
            onRecheck={() => recheckStartup()}
            recheckDisabled={snapshotRefreshing || accountRefreshState.pending}
            onRetryConnection={() => checkStartupConnection()}
            onRetryPreferences={() => checkStartupPreferences()}
            onRetryAccounts={snapshot.api_connected ? () => checkStartupAccounts() : undefined}
            onNavigate={navigateWorkspace}
          />}
          kisPreparationViews={kisPreparationViews}
          marketGapContent={selectedNav === "progress" && <MarketGapPreparationPanel views={marketGapViews} onCancel={(key) => { void cancelMarketGapPreparation(key); }} onContinue={continueMarketGapPreparation} />}
          onConfirm={() => runAction(() => setFlag("operator_confirmed", !snapshot.operator_confirmed))}
          onDryRun={() => runAction(() => setFlag("dry_run", !snapshot.dry_run, snapshot.dry_run))}
          onEntryBlock={() =>
            snapshot.new_entries_blocked
              ? runAction(() => setFlag("new_entries_blocked", false, true))
              : runAction(() => setFlag("new_entries_blocked", true))
          }
          onAutomation={(profileId, enabled, provider, mode) => runAction(() => setAutomationProfile(profileId, enabled, provider, mode))}
          onChecklistChange={(key, value) => runAction(() => setChecklistItem(key, value))}
          onValidationEvaluate={(candidateId) => runAction(() => evaluateValidationSmallLive(candidateId))}
          onRuntimeStart={runRuntimeStart}
          onRuntimeStop={runRuntimeStop}
          runtimeActions={runtimeActions}
          runtimeActionFailures={runtimeActionFailures}
          onCheckRuntimeResult={checkRuntimeAction}
          onStrategyLifecycle={(strategy, action) => runAction(() => setStrategyLifecycle(strategy, action))}
          onWatchdog={() => runAction(runWatchdog)}
          onTestIntent={() => runAction(submitTestIntent)}
          settingResults={settingResults}
          onRiskSetting={(setting, value) => saveSetting("risk", setting, value)}
          onRetryPolicy={(setting, value) => saveSetting("retry", setting, value)}
          onRetryOrder={(orderId) => runAction(() => retryOrder(orderId))}
          onCancelOrder={(orderId) => runAction(() => cancelOrder(orderId))}
          onReconcile={() => runAction(runReconciliation)}
          onPreflight={runSelectedPreflight}
          selectedPreflight={selectedPreflight}
          onAccountRefresh={refreshBrokerAccounts}
          accountRefreshState={accountRefreshState}
          onReconciliationReview={(payload) => runAction(() => submitReconciliationReview(payload), { preserveSnapshotWithoutPayload: true })}
          onEnvSettings={saveBrokerEnvironment}
          appearance={appearance}
          updateAppearance={updateAppearance}
          layoutMode={layoutMode}
          changeLayoutMode={changeLayoutMode}
          resetWorkspaceLayout={resetWorkspaceLayout}
        />
      </main>
      {safetyConfirmation && (
        <SafetyConfirmationModal
          challenge={safetyConfirmation}
          key={safetyConfirmation.challengeId}
          onEmergencyKill={emergencyKillFromSafetyConfirmation}
          onResolve={(decision) => resolveSafetyConfirmation(safetyConfirmation.challengeId, decision)}
        />
      )}
    </div>
  );
}

function CompactDisclosure({ title, description, badge, children, defaultOpen = false, className = "", onFirstOpen }) {
  const [open, setOpen] = useState(defaultOpen);
  const [hasOpened, setHasOpened] = useState(defaultOpen);
  const contentId = React.useId();
  const toggleDisclosure = () => {
    const nextOpen = !open;
    setOpen(nextOpen);
    if (nextOpen && !hasOpened) {
      setHasOpened(true);
      onFirstOpen?.();
    }
  };
  return (
    <section className={`live-compact-disclosure ${open ? "is-open" : ""} ${className}`.trim()}>
      <button
        className="live-compact-disclosure__trigger"
        type="button"
        aria-expanded={open}
        title={description || undefined}
        aria-controls={contentId}
        onClick={toggleDisclosure}
      >
        <span>
          <strong>{title}</strong>
        </span>
        <span className="live-compact-disclosure__state">{badge || (open ? "접기" : "열기")}</span>
      </button>
      <div className="live-compact-disclosure__content" id={contentId} hidden={!open}>
        {hasOpened ? children : null}
      </div>
    </section>
  );
}

function dateStamp(date = new Date()) {
  return date.toISOString().replace(/[-:]/g, "").slice(0, 15);
}

function ExecutionEventTable({ events, label, showBroker = false }) {
  return <div className="live-activity-table tower-activity-table" role="region" aria-label={label + " 스크롤"} tabIndex={0}>
    <table aria-label={label}>
      <thead><tr><th scope="col">시각</th>{showBroker && <th scope="col">거래소</th>}<th scope="col">종목 · 방향</th><th scope="col">수량 · 가격</th><th scope="col">상태</th></tr></thead>
      <tbody>{events.slice(0, 30).map((event, index) => <tr key={event.event_id || index}>
        <td>{formatAuditTime({ timestamp: event.occurred_at })}</td>
        {showBroker && <td>{event.broker_id || "—"}</td>}
        <td>{event.symbol || "—"} · {event.side || "—"}</td>
        <td>{event.quantity ?? "—"} @ {event.price ?? "—"}</td>
        <td><StatusPill tone={orderStateTone(event.state)}>{orderStateLabel(event.state)}</StatusPill></td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function formatAuditTime(item = {}) {
  const value = item.timestamp || item.datetime || item.occurred_at || item.occurredAt || item.created_at || item.createdAt || item.time || "";
  const text = String(value || "").trim();
  const fullMatch = text.match(/(\d{4})[-.](\d{2})[-.](\d{2})[T\s]+(\d{2}:\d{2}:\d{2})/);
  if (fullMatch) return `${fullMatch[1]}-${fullMatch[2]}-${fullMatch[3]} ${fullMatch[4]}`;
  const parsed = new Date(text);
  if (!Number.isNaN(parsed.getTime())) {
    const pad = (number) => String(number).padStart(2, "0");
    return `${parsed.getFullYear()}-${pad(parsed.getMonth() + 1)}-${pad(parsed.getDate())} ${pad(parsed.getHours())}:${pad(parsed.getMinutes())}:${pad(parsed.getSeconds())}`;
  }
  const timeMatch = text.match(/(\d{2}:\d{2}:\d{2})/);
  if (timeMatch) {
    const now = new Date();
    const pad = (number) => String(number).padStart(2, "0");
    return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())} ${timeMatch[1]}`;
  }
  return text || "-";
}

function csvCell(value) {
  if (value === null || value === undefined) return "";
  const raw = String(value);
  const formulaSafe = typeof value === "string" && /^[=+\-@]/.test(raw) ? `'${raw}` : raw;
  const text = formulaSafe.replaceAll('"', '""');
  return /[",\n]/.test(text) ? `"${text}"` : text;
}

function downloadCsv(columns, rows, filename) {
  const csv = [columns.join(","), ...rows.map((row) => columns.map((column) => csvCell(row[column])).join(","))].join("\n");
  const blob = new Blob([`\uFEFF${csv}`], { type: "text/csv;charset=utf-8" });
  const url = window.URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  window.URL.revokeObjectURL(url);
}

function WorkspaceContent({
  dataMaintenance,
  selectedNav,
  onNavigate,
  snapshot,
  deploymentContext,
  selectedStrategy,
  operationOptions,
  missingSelectedOperation,
  selectedOperationReviewOnly,
  batchOptions,
  onDeploymentSelect,
  onInspectDeployment,
  onDirectStrategyConnected,
  searchQuery,
  kisPreparationViews,
  startupContent,
  pageContext,
  preparationContent,
  marketGapContent,
  onConfirm,
  onDryRun,
  onEntryBlock,
  onAutomation,
  onChecklistChange,
  onValidationEvaluate,
  onRuntimeStart,
  onRuntimeStop,
  runtimeActions,
  runtimeActionFailures,
  onCheckRuntimeResult,
  onStrategyLifecycle,
  onWatchdog,
  onTestIntent,
  settingResults,
  onRiskSetting,
  onRetryPolicy,
  onRetryOrder,
  onCancelOrder,
  onReconcile,
  onPreflight,
  selectedPreflight,
  onAccountRefresh,
  accountRefreshState,
  onReconciliationReview,
  onEnvSettings,
  appearance,
  updateAppearance,
  layoutMode,
  changeLayoutMode,
  resetWorkspaceLayout,
}) {
  const [doctorProgress, setDoctorProgress] = useState(null);
  const [accountNowMs, setAccountNowMs] = useState(() => Date.now());
  const [openAccountReconciliation, setOpenAccountReconciliation] = useState(false);
  useEffect(() => {
    if (selectedNav !== "accounts") return undefined;
    setOpenAccountReconciliation(false);
    setAccountNowMs(Date.now());
    const timer = window.setInterval(() => setAccountNowMs(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, [selectedNav]);
  const monitoringPage = ["functional-test", "monitor"].includes(selectedNav);
  const [monitorVisited, setMonitorVisited] = useState(monitoringPage);
  useEffect(() => { if (monitoringPage) setMonitorVisited(true); }, [monitoringPage]);
  const [tossVisited, setTossVisited] = useState(selectedNav === "automation-toss");
  useEffect(() => { if (selectedNav === "automation-toss") setTossVisited(true); }, [selectedNav]);
  // Keep one reader and the user's prepared selection alive across tab changes.
  // Hiding the screen never starts, stops, or duplicates a trading runtime.
  const renderPage = (content) => (
    <PageView selectedNav={selectedNav} onNavigate={onNavigate} snapshot={snapshot} searchQuery={searchQuery}>
      {pageContext}
      {(monitorVisited || monitoringPage) && <div hidden={!monitoringPage}>
        <React.Suspense fallback={<section className="panel" role="status">실시간 감시 화면을 불러오는 중입니다.</section>}>
          <ShortLiveTestPanel activeView={monitoringPage} viewMode={selectedNav === "monitor" ? "monitor" : "setup"} operationalSnapshot={snapshot}
            onOpenMonitor={() => onNavigate("monitor")} onOpenSetup={() => onNavigate("functional-test")}
            onOpenExecution={() => onNavigate("automation")} legacyWorkspace={<FunctionalTestWorkspace snapshot={snapshot} />} />
        </React.Suspense>
      </div>}
      {!monitoringPage && typeof content !== "function" && content}
      <RuntimeBatchLauncher options={batchOptions} onStartMember={onRuntimeStart} onOpenMonitor={() => onNavigate("monitor")}
        onOpenMember={onInspectDeployment} visible={selectedNav === "automation-batch"}
        renderSelection={typeof content === "function" ? content : null} />
      {(tossVisited || selectedNav === "automation-toss") && <div id="live-operation-toss" hidden={selectedNav !== "automation-toss"}><TossCashOperationPanel activeView={selectedNav === "automation-toss"} /></div>}
    </PageView>
  );

  if (selectedNav === "progress") {
    return renderPage(<><LiveWorkProgress snapshot={snapshot} preparationViews={kisPreparationViews} doctorProgress={doctorProgress} />{marketGapContent}</>);
  }

  if (isLiveOperationRoute(selectedNav)) {
    const watchdog = snapshot.watchdog ?? fallbackSnapshot.watchdog;
    return renderPage((batchSelection) => (
      <section key="single-automation" className="ts-layout-stack automation-page-layout">
        <div className="panel live-operation-workspace-tools" aria-label="운용 도구">
          <button type="button" className="secondary-button" disabled={selectedNav === "automation"}
            onClick={() => onNavigate("automation")}>내 운용</button>
          <button type="button" className="secondary-button" disabled={selectedNav === "automation-batch"}
            onClick={() => onNavigate("automation-batch")}>여러 운용 함께 검토</button>
          <button type="button" className="secondary-button" disabled={selectedNav === "automation-toss"}
            onClick={() => onNavigate("automation-toss")}>토스 현금 운용 도구</button>
          <button type="button" className="secondary-button" disabled={selectedNav === "risk"}
            onClick={() => onNavigate("risk")}>한도·안전장치</button>
        </div>
        <LivePreparationPanel
          snapshot={snapshot}
          options={operationOptions}
          selectedStrategy={selectedStrategy}
          selectedContext={deploymentContext}
          missingSelectedOperation={missingSelectedOperation}
          batchSelection={batchSelection}
          onSelectedStrategyIdChange={onDeploymentSelect}
          onStrategyLifecycle={onStrategyLifecycle}
          onDirectStrategyConnected={onDirectStrategyConnected}
        />
        <RunningSelection snapshot={snapshot} context={deploymentContext} />
        <div hidden={selectedNav !== "risk"} id="live-operation-risk">
          <section className="ts-panel-grid ts-panel-grid--two risk-page-layout">
            <RiskUsagePanel snapshot={snapshot} context={deploymentContext} />
            <OperationalSafeguardsPanel snapshot={snapshot} showSharedOrderHalt
              apiConnected={snapshot.api_connected === true}
              dryRun={snapshot.dry_run}
              newEntriesBlocked={snapshot.new_entries_blocked}
              killSwitch={snapshot.kill_switch}
              operatorConfirmed={snapshot.operator_confirmed}
              onConfirm={onConfirm}
              onDryRun={onDryRun}
              onEntryBlock={onEntryBlock}
              onTestIntent={onTestIntent}
            />
            <OperationalChecklistPanel items={snapshot.checklist} apiConnected={snapshot.api_connected === true}
              onChange={onChecklistChange} onOpenAccounts={() => onNavigate("accounts")} />
            <CompactDisclosure className="live-grid-full" title="리스크 정책·재시도·선물 계산">
              <section className="ts-panel-grid ts-panel-grid--two live-secondary-panel-grid">
                <RiskSettingsPanel settings={snapshot.risk_settings} snapshot={snapshot} context={deploymentContext}
                  results={settingResults} onRiskSetting={onRiskSetting} />
                <RetryPolicyPanel policy={snapshot.retry_policy} connected={snapshot.api_connected === true}
                  results={settingResults} onRetryPolicy={onRetryPolicy}>
                  <RetryDecisionMatrixPanel matrix={snapshot.retry_policy_matrix} />
                </RetryPolicyPanel>
                <FuturesRiskSimulatorPanel strategies={selectedStrategy ? [selectedStrategy] : []} />
              </section>
            </CompactDisclosure>
          </section>
        </div>
        <div hidden={selectedNav !== "automation"}>
        <AutomationLauncherPanel
          className="live-grid-full"
          reviewSnapshot={snapshot}
          deploymentContext={deploymentContext}
          selectionReviewOnly={selectedOperationReviewOnly}
          profiles={snapshot.automation_profiles}
          strategies={snapshot.strategies}
          runnerState={snapshot.strategy_runner}
          onAutomation={onAutomation}
          executionAvailability={ordinaryExecutionView(snapshot)}
          onValidationEvaluate={onValidationEvaluate}
          onRuntimeStart={onRuntimeStart}
          onChooseDeployment={() => document.getElementById("live-operation-list")?.focus()}
          startReview={deploymentContext.id ? <div id="live-operation-start-review" className="ts-layout-stack">
            {preparationContent}
            <PreflightScopePanel snapshot={snapshot} selectedDeploymentId={deploymentContext.id}
              recordedChecks={selectedPreflight?.id === deploymentContext.id ? selectedPreflight.checks : null} onPreflight={onPreflight} />
            <PreflightChanges snapshot={snapshot} scope={deploymentContext.id} />
          </div> : null}
          kisPreparationViews={kisPreparationViews}
          onRuntimeStop={onRuntimeStop}
          runtimeActions={runtimeActions}
          runtimeActionFailures={runtimeActionFailures}
          onCheckRuntimeResult={onCheckRuntimeResult}
          onOpenReconciliation={() => {
            setOpenAccountReconciliation(true);
            onNavigate("accounts");
          }}
          runtime={snapshot.continuous_runtime}
          soakReport={snapshot.soakReport || snapshot.soak_report}
        />
        </div>
        {deploymentContext.id && <CompactDisclosure title="운용 변경 기록과 고정 구성">
          <DeploymentChanges snapshot={snapshot} scope={deploymentContext.id} />
          {deploymentContextMatchesPreflight(deploymentContext.id, snapshot.live_governance)
            && <DeploymentManifestPanel governance={snapshot.live_governance} />}
        </CompactDisclosure>}
        <CompactDisclosure
          title="실행 구성 요소·자동 상태 점검"
          badge={<StatusPill tone={statusTone(watchdog.status)}>{watchdog.status_label ?? watchdog.status ?? "미확인"}</StatusPill>}
        >
          <section className="ts-panel-grid ts-panel-grid--two live-secondary-panel-grid">
            <RuntimeComponentStatusPanel snapshot={snapshot} />
            <WatchdogPanel watchdog={watchdog} onWatchdog={onWatchdog} />
          </section>
        </CompactDisclosure>
        <CompactDisclosure
          className="live-grid-full"
          title="Binance 선물·자본 확대 도구"
        >
          <section className="ts-panel-grid ts-panel-grid--two live-secondary-panel-grid">
            <FuturesSettingsPanel snapshot={snapshot.binance_futures_settings} selectedSymbol={deploymentContext?.symbol} />
            <FuturesFillSoakPanel snapshot={snapshot.binance_futures_fill_soak} selectedSymbol={deploymentContext?.symbol} />
            <CapitalRolloutPanel
              className="live-grid-full"
              snapshot={snapshot.capital_rollout}
              selectedStrategyId={selectedStrategy?.strategy_id}
            />
          </section>
        </CompactDisclosure>
      </section>
    ));
  }

  if (monitoringPage) return renderPage(null);

  if (selectedNav === "accounts") {
    const observation = accountObservationView(snapshot, accountRefreshState, accountNowMs);
    return renderPage(
      <section className="accounts-page-layout ts-layout-stack">
        <CompactDisclosure
          title="계좌 조회·대조 상세"
          className="account-observation-disclosure"
          defaultOpen={openAccountReconciliation}
          badge={<StatusPill tone={statusTone(observation.tone)}>{observation.label}</StatusPill>}
        >
          <AccountRefreshStatus observation={observation} state={accountRefreshState} />
          <CoordinationRetirementNote snapshot={snapshot} />
          <ThreeWayReconciliationPanel snapshot={snapshot} accountRefreshState={accountRefreshState} nowMs={accountNowMs} onReview={onReconciliationReview} />
        </CompactDisclosure>
        <UnifiedBrokerAccountPanel
          accounts={snapshot.accounts ?? []}
          executionEvents={snapshot.execution_events}
          onRefresh={onAccountRefresh}
          positions={snapshot.positions ?? []}
          reconciledAt={snapshot.reconciliation?.summary?.last_run}
          refreshDisabled={snapshot.api_connected !== true || accountRefreshState.pending}
          observation={observation}
          nowMs={accountNowMs}
          sharedFxReference={snapshot.shared_fx_reference}
        />
        {(snapshot.portfolioManagement?.accounts?.length > 0 || snapshot.portfolioManagement?.instruments?.length > 0) && (
          <CompactDisclosure title="공용 자본·종목 노출">
            <PortfolioManagementReads view={snapshot.portfolioManagement} />
          </CompactDisclosure>
        )}
        <CompactDisclosure title="Binance 현물 자본 배정 변경">
          <CapitalGrantAdjustmentPanel key={snapshot.config_revision} />
        </CompactDisclosure>
      </section>,
    );
  }

  if (selectedNav === "orders") {
    return renderPage(
      <OrderExecutionWorkspace
        context={deploymentContext}
        snapshot={snapshot}
        onRetryOrder={onRetryOrder}
        onCancelOrder={onCancelOrder}
      />,
    );
  }

  if (selectedNav === "incidents" || selectedNav === "audit") {
    return renderPage(
      <IncidentAuditWorkspace snapshot={snapshot} recordType={selectedNav} onRecordTypeChange={onNavigate} />,
    );
  }

  if (selectedNav === LIVE_STARTUP_ROUTE) {
    return renderPage(startupContent);
  }

  if (selectedNav === "settings") {
    return renderPage(
      <section className="settings-page-layout ts-settings-stack">
        <BrokerConnectionAssistant diagnostics={snapshot.broker_diagnostics} runtimeSnapshot={snapshot}
          onSave={onEnvSettings} onShowAccounts={() => onNavigate("accounts")} />
        <CompactDisclosure title="고급 검증 도구"><button type="button" className="secondary-button"
          onClick={() => onNavigate("functional-test")}>주문 연결 시험 열기</button></CompactDisclosure>
        <TelegramConnectionPanel />
        <AppearanceControlPanel
          appearance={appearance}
          updateAppearance={updateAppearance}
          layoutMode={layoutMode}
          changeLayoutMode={changeLayoutMode}
          resetWorkspaceLayout={resetWorkspaceLayout}
        />
        <DataMaintenancePanel maintenance={dataMaintenance} />
      </section>,
    );
  }

  return renderPage(
    <OperationsOverviewPage
      snapshot={snapshot}
      selectedDeploymentId={deploymentContext?.id || ""}
      onNavigate={onNavigate}
      onReconcile={onReconcile}
      onPreflight={onPreflight}
      onWatchdog={onWatchdog}
      doctorProgress={doctorProgress}
      onDoctorProgress={setDoctorProgress}
    />,
  );
}

function LiveWorkProgress({ snapshot, preparationViews, doctorProgress }) {
  const connected = snapshot.api_connected === true;
  const test = shortLiveHeaderState(snapshot);
  const soak = connected ? (snapshot.soakReport || snapshot.soak_report) : null;
  const soakActive = ["STARTING", "RUNNING"].includes(String(soak?.status || "").toUpperCase());
  const fillSoak = connected && snapshot.binance_futures_fill_soak?.active === true ? snapshot.binance_futures_fill_soak : null;
  const preparations = Object.values(preparationViews).filter(view => view.status !== "COMPLETE" && view.status !== "CANCELLED");
  const pct = Number.isFinite(soak?.progressPct) && soak.progressPct >= 0 && soak.progressPct <= 100
    ? soak.progressPct : null;


  return <section className="panel live-work-progress" aria-label="시간이 걸리는 작업">
    <PanelHeader title="현재 작업" />
    {!connected && <p role="status">서버 연결 미확인 · 현재 거래와 작업 상태를 확인할 수 없습니다.</p>}
    {(connected || doctorProgress || preparations.length > 0) && <div className="live-progress-table-wrap">
      <table className="live-progress-table" aria-label="시간이 걸리는 작업">
        <thead><tr><th scope="col">작업</th><th scope="col">상태</th><th scope="col">진행 상황</th></tr></thead>
        <tbody>
          {doctorProgress && <tr>
            <th scope="row">실거래 시작 점검</th>
            <td><span role="status">{doctorProgress.running ? (doctorProgress.step + 1) + " / " + DOCTOR_CHECK_LABELS.length + "단계 · " + DOCTOR_CHECK_LABELS[doctorProgress.step] : "점검 종료"}</span></td>
            <td>
              <span>응답 확인 {doctorProgress.confirmed}건 · 실패 {doctorProgress.failed.length}건</span>
              {doctorProgress.running && <progress aria-label="시작 점검에서 응답을 확인한 단계" value={doctorProgress.confirmed} max={DOCTOR_CHECK_LABELS.length} />}
              {doctorProgress.failed.length > 0 && <small role="alert">확인하지 못한 단계 · {doctorProgress.failed.join(", ")}</small>}
            </td>
          </tr>}
          {connected && <TossCashOperationPanel monitorOnly progressOnly />}
          {test && <tr>
            <th scope="row">짧은 실거래 기능시험</th>
            <td><span role="status">{test.label}</span></td>
            <td>{test.observedAt ? "최근 확인 " + formatAuditTime({ timestamp: test.observedAt }) : "–"}</td>
          </tr>}
          {soakActive && <tr>
            <th scope="row">무인 모니터 장시간 점검</th>
            <td><span role="status">진행 중</span></td>
            <td>{pct == null ? <progress aria-label="무인 모니터 점검 진행 중" /> : <>
              <span>{pct.toFixed(0)}%</span><progress aria-label="무인 모니터 점검 진행률" value={pct} max={100} />
            </>}</td>
          </tr>}
          {fillSoak && <tr>
            <th scope="row">Binance 선물 실체결 장시간 점검</th>
            <td><span role="status">실행 중</span></td>
            <td>{fillSoak.symbol || "–"}</td>
          </tr>}
          {preparations.map(view => <tr key={view.scopeKey}>
            <th scope="row">{view.label || "한국투자증권 시작 준비"}</th>
            <td><span role="status">{KIS_PREPARATION_LABELS[view.status] || "준비 상태 확인 중"}</span></td>
            <td>{view.publicProgress
              ? "수신 " + view.publicProgress.frameCount + "건 · " + Math.floor(view.publicProgress.elapsedSeconds / 60) + "분 경과"
              : "–"}</td>
          </tr>)}
        </tbody>
      </table>
    </div>}
  </section>;
}

function compactHash(value = "") {
  const text = String(value || "").trim();
  if (!text) return "미생성";
  return text.length > 18 ? `${text.slice(0, 10)}…${text.slice(-6)}` : text;
}

function DeploymentManifestPanel({ governance = {} }) {
  const manifest = governance?.manifest || null;
  const preflight = governance?.latestPreflight || governance?.latest_preflight || null;
  const session = governance?.activeSession || governance?.active_session || null;
  const integrity = governance?.integrity || {};
  const integrityOk = governanceIntegrityOk(integrity);
  return (
    <section className="panel deployment-manifest-panel">
      <PanelHeader
        title="운용 배포 고정 구성 · 실행 엔진 고정값"
        suffix={<StatusPill tone={manifest ? (integrityOk ? "success" : "danger") : "neutral"}>{manifest ? (integrityOk ? "무결성 확인" : "무결성 점검") : "점검 전"}</StatusPill>}
      />
      {manifest ? (
        <div className="deployment-manifest-grid">
          <div><span>고정 구성</span><strong>rev {manifest.revision} · {compactHash(manifest.manifestHash)}</strong><small>{manifest.deploymentId}</small></div>
          <div><span>저장본 검증값</span><strong>{compactHash(manifest.portfolioArtifactHash || manifest.strategyArtifactHash)}</strong></div>
          <div><span>거래소 · 계좌</span><strong>{manifest.brokerRoute || "미확인"}</strong><small>fingerprint {compactHash(manifest.accountFingerprint)}</small></div>
          <div><span>위험 · 설정</span><strong>R{manifest.riskPolicyRevision} · C{manifest.configRevision}</strong><small>{compactHash(manifest.riskPolicyHash)} · {compactHash(manifest.configHash)}</small></div>
          <div><span>시작 점검 조회 상태</span><strong>{preflight?.status || "미생성"}</strong><small>{preflight?.snapshotId || "현재 배포 점검 필요"}</small></div>
          <div><span>실행 엔진 실행 회차</span><strong>{session?.lifecycle || "중지"} · {liveRuntimeModeLabel(session?.mode)}</strong><small>{session?.sessionId || "세션 없음"}</small></div>
        </div>
      ) : <EmptyRow text="현재 배포의 시작 점검을 실행하면 고정된 구성 기록이 생성됩니다." />}
    </section>
  );
}

function PreflightScopePanel({ snapshot = {}, selectedDeploymentId = "", recordedChecks, onPreflight }) {
  const presentation = (check) => preflightCheckPresentation(check, diagnosticSafetyContext(snapshot));
  const currentChecks = snapshot.final_preflight ?? [];
  const scope = snapshot.preflight_scope;
  const selectedChecks = scope?.kind === "SELECTED_DEPLOYMENT" && scope.deployment_id === selectedDeploymentId
    ? currentChecks : [];
  const deploymentChecks = (recordedChecks ?? selectedChecks).map(presentation);
  const globalChecks = scope?.kind === "GLOBAL" ? currentChecks.map(presentation) : [];
  const governance = snapshot.live_governance ?? {};
  const lastPreflight = governance.latestPreflight || governance.latest_preflight || {};
  const latest = String(lastPreflight.deploymentId || lastPreflight.deployment_id || "") === selectedDeploymentId
    ? lastPreflight : {};
  const validity = governance.preflightValidity || governance.preflight_validity || {};
  const expiresAt = latest.expiresAt || latest.expires_at || "";
  const remainingSeconds = expiresAt ? Math.max(0, Math.floor((new Date(expiresAt).getTime() - Date.now()) / 1000)) : null;
  const snapshotValid = deploymentContextMatchesPreflight(selectedDeploymentId, governance)
    && String(latest.deploymentId || latest.deployment_id || "") === String(selectedDeploymentId || "")
    && validity.valid === true
    && String(latest.status || latest.result || "").toUpperCase() === "PASS"
    && remainingSeconds > 0;
  const snapshotTone = snapshotValid ? "success" : latest.snapshotId ? "warning" : "neutral";
  return (
    <section className="panel preflight-scope-panel">
      <PanelHeader
        title="시작 점검 상세"
        suffix={<StatusPill tone={snapshotTone}>{latest.snapshotId ? (snapshotValid ? `${remainingSeconds}초 남음` : "무효·만료") : "스냅샷 없음"}</StatusPill>}
      />
      <div className="preflight-scope-grid">
        <article>
          <header><strong>전역 시스템 검사</strong><StatusPill tone={!globalChecks.length ? "neutral" : globalChecks.some((item) => item.status === "fail") ? "danger" : globalChecks.some((item) => item.status === "warn") ? "warning" : "success"}>{globalChecks.length ? `${globalChecks.filter((item) => item.status === "fail").length}건 미충족` : "미확인"}</StatusPill></header>
          {globalChecks.map((item) => <StatusRow key={item.label} label={item.label} status={item.status} detail={item.detail} />)}
          {!globalChecks.length && <EmptyRow text="전역 검사 결과가 없습니다." />}
        </article>
        <article>
          <header><strong>현재 운용 배포 검사</strong><StatusPill tone={!deploymentChecks.length ? "neutral" : deploymentChecks.some((item) => item.status === "fail") ? "danger" : deploymentChecks.some((item) => item.status === "warn") ? "warning" : "success"}>{deploymentChecks.length ? `${deploymentChecks.filter((item) => item.status === "fail").length}건 미충족` : "미확인"}</StatusPill></header>
          {deploymentChecks.map((item) => <StatusRow key={item.label} label={item.label} status={item.status} detail={item.detail} />)}
          {!deploymentChecks.length && <EmptyRow text="이 운용의 검사 결과가 없습니다." />}
        </article>
      </div>
      <div className="panel-action-line">
        <span>{latest.snapshotId ? `Snapshot ${latest.snapshotId}` : "일반 운용은 선택 배포의 새 시작 점검이 필요합니다. 주문 연결 시험은 해당 탭에서 준비 결과를 사용합니다."}</span>
        <button className="primary-button" type="button" onClick={onPreflight} disabled={!selectedDeploymentId}><BadgeCheck size={15} />새 시작 점검 실행</button>
      </div>
    </section>
  );
}

function OperationsOverviewPage({ snapshot, selectedDeploymentId, onNavigate, onReconcile, onPreflight, onWatchdog, doctorProgress, onDoctorProgress }) {
  const execution = ordinaryExecutionView(snapshot);
  return (
    <section className="operations-overview-layout ts-layout-stack">
      <React.Suspense fallback={<p role="status">증권사별 진단을 불러오는 중입니다.</p>}>
        <BrokerReadiness snapshot={snapshot} onNavigate={onNavigate} />
      </React.Suspense>
      <section className="panel" aria-label="현재 버전의 실행 범위">
        <PanelHeader title="현재 버전의 실행 범위" />
        <p>{execution.detail}</p>
        {execution.nextAction && <p>{execution.nextAction}</p>}
        <button className="secondary-button" type="button" onClick={() => onNavigate("automation")}>실행 범위 확인</button>
      </section>
      <PreflightChanges snapshot={snapshot} scope={selectedDeploymentId} />
      <section className="operations-overview-primary ts-panel-grid ts-panel-grid--two">
        <PreTradeDoctorPanel
          snapshot={snapshot}
          selectedDeploymentId={selectedDeploymentId}
          onNavigate={onNavigate}
          onReconcile={onReconcile}
          onPreflight={onPreflight}
          onWatchdog={onWatchdog}
          progress={doctorProgress}
          onProgress={onDoctorProgress}
        />
        <LaunchReportPanel snapshot={snapshot} report={snapshot.launch_report ?? {}} observed={snapshot.api_connected === true && snapshot.final_preflight?.length > 0} onNavigate={onNavigate} />
      </section>
      <CompactDisclosure
        title="시작 점검·실행 엔진 기술 근거"
      >
        <section className="ts-panel-grid ts-panel-grid--two live-secondary-panel-grid">
          <PreflightScopePanel snapshot={snapshot} selectedDeploymentId={selectedDeploymentId} onPreflight={onPreflight} />
          {snapshot.operation_report?.sections?.length > 0 && <OperationsReportPanel report={snapshot.operation_report} />}
          <RuntimeComponentStatusPanel snapshot={snapshot} />
          <OrderQueueSummaryPanel summary={snapshot.order_queue ?? {}} />
        </section>
      </CompactDisclosure>
    </section>
  );
}

function RuntimeComponentStatusPanel({ snapshot = {} }) {
  const runtime = snapshot.continuous_runtime ?? {};
  const profiles = runtimeRows(runtime);
  const runtimeRunning = profiles.some((profile) => profile?.running === true) || runtime.running === true;
  const activeLive = ["SMALL_LIVE", "FULL_LIVE"].includes(String(snapshot.mode || "").toUpperCase());
  const streams = snapshot.execution_streams?.brokers ?? {};
  const streamRows = Object.values(streams);
  const connectedStreams = streamRows.filter((item) => item?.running && item?.connected).length;
  const execution = ordinaryExecutionView(snapshot);
  const orderRoute = execution.liveDispatchAvailable && activeLive
    && snapshot.api_connected === true && snapshot.operator_confirmed === true
    && snapshot.launch_report?.real_order_lock === "ready"
    && snapshot.live_governance?.preflightValidity?.valid === true
    && !snapshot.kill_switch && !snapshot.dry_run;
  const rows = [
    { label: "시장 데이터", status: runtimeRunning ? "pass" : activeLive ? "fail" : "na", value: runtimeRunning ? "실행 중" : activeLive ? "중지됨" : "해당 없음", detail: runtimeRunning ? "선택 배포의 feed heartbeat를 감시합니다." : "MONITOR 대기 중에는 활성 feed 경로가 없습니다." },
    { label: "시세 봉 생성", status: runtimeRunning ? "pass" : activeLive ? "fail" : "na", value: runtimeRunning ? "실행 중" : activeLive ? "중지됨" : "해당 없음", detail: "완료 봉 경계와 중복 bar 처리를 런타임별로 추적합니다." },
    { label: "전략 평가", status: runtimeRunning ? "pass" : "na", value: runtimeRunning ? "실행 중" : "대기", detail: `마지막 평가 ${snapshot.strategy_runner?.last_run || "미실행"}` },
    { label: "Portfolio Engine", status: runtimeRunning ? "pass" : "na", value: runtimeRunning ? "실행 중" : "대기", detail: "전략 Sleeve를 계좌 Net Target으로 합산합니다." },
    { label: "Risk Gateway", status: snapshot.api_connected ? "pass" : "fail", value: snapshot.api_connected ? "적용 중" : "확인 불가", detail: "주문 전 최종 위험 증가·Reduce-only 정책을 적용합니다." },
    { label: "주문 전송", status: orderRoute ? "pass" : "na", value: orderRoute ? "활성" : "차단", detail: orderRoute ? "주문마다 계좌·배포·승인과 위험 한도를 다시 검사합니다." : execution.detail },
    { label: "Broker Event", status: connectedStreams ? "pass" : activeLive ? "fail" : "na", value: connectedStreams ? `${connectedStreams}개 연결` : activeLive ? "연결 끊김" : "해당 없음", detail: "사설 주문·체결 이벤트와 REST Snapshot을 함께 대조합니다." },
  ];
  return (
    <section className="panel runtime-component-panel">
      <PanelHeader title="실행 구성 요소" />
      <div className="live-diagnostic-table-wrap">
        <table className="live-diagnostic-table" aria-label="실행 구성 요소">
          <thead><tr><th scope="col">구성 요소</th><th scope="col" className="live-diagnostic-status">상태</th><th scope="col">확인 결과</th></tr></thead>
          <tbody>{rows.map((row) => (
            <tr key={row.label}>
              <th scope="row">{row.label}</th>
              <td className="live-diagnostic-status"><StatusPill tone={statusTone(row.status)}>{row.value}</StatusPill></td>
              <td>{row.detail}</td>
            </tr>
          ))}</tbody>
        </table>
      </div>
    </section>
  );
}

function AccountObservationLine({ label, value, detail, tone = "warning" }) {
  const color = `var(--moa-status-${tone}, var(--text-primary))`;
  return <div className="account-observation-line" style={{ padding: "8px 0", minWidth: 0 }}>
    <div style={{ display: "flex", flexWrap: "wrap", gap: "8px", alignItems: "baseline" }}>
      <strong>{label}</strong><span style={{ color, fontWeight: 700 }}>{value}</span>
    </div>
    <p style={{ margin: "4px 0 0", color: "var(--text-secondary)", overflowWrap: "anywhere" }}>{detail}</p>
  </div>;
}

function accountObservationTime(value) {
  const stamp = Date.parse(value || "");
  return Number.isFinite(stamp) ? new Date(stamp).toLocaleString("ko-KR", { timeZone: "Asia/Seoul" }) : "미확인";
}

function AccountRefreshStatus({ observation: view, state }) {
  return <section className="account-refresh-status" aria-label="계좌 갱신 상태" aria-busy={state.pending}>
    <div className="account-refresh-status__line" role="status">
      <StatusPill tone={statusTone(view.tone)}>{view.label}</StatusPill>
      {view.observedAt && view.observedAt !== state.lastSuccessAt && <span>계좌 관측 {accountObservationTime(view.observedAt)}</span>}
      {state.lastSuccessAt && <span>최근 전체 조회 성공 {accountObservationTime(state.lastSuccessAt)}</span>}
    </div>
    {state.error && <p role="alert">계좌 갱신 실패: {state.error}</p>}
    {state.warning && <p role="status">{state.warning}</p>}
    {view.detail && <p>{view.detail}</p>}
  </section>;
}

function ThreeWayReconciliationPanel({ snapshot = {}, accountRefreshState = initialAccountRefreshState, nowMs, onReview }) {
  const observation = accountObservationView(snapshot, accountRefreshState, nowMs);
  if (!observation.connected) return <section className="panel three-way-reconciliation-panel">
    <PanelHeader title="계좌·포지션 3자 대조" subtitle="연결 응답 미확인 · 계좌·원장·체결 건수를 확인할 수 없습니다." />
    <div className="ts-panel-grid ts-panel-grid--two">{["거래소 잔고 조회", "실시간 주문·체결 기록", "앱 체결 원장", "3자 최종 대조"].map(label =>
      <AccountObservationLine key={label} label={label} value="미확인" detail="서버 응답을 복구한 뒤 다시 확인합니다." tone="warning" />)}</div>
  </section>;
  const summary = snapshot.reconciliation?.summary ?? {};
  const execution = snapshot.execution_events ?? {};
  const ledger = snapshot.program_ledger ?? {};
  const reconciliationDisplay = liveReconciliationDisplay(snapshot);
  const brokerDisplay = liveBrokerBalanceDisplay(snapshot, { fresh: observation.fresh });
  const executionDisplay = liveExecutionDisplay(snapshot, { nowMs });
  const ledgerDisplay = liveLedgerDisplay(snapshot);
  const issues = liveReconciliationIssues(snapshot);
  const projected = projectAccountReconciliation(snapshot);
  const rows = [
    { label: "거래소 잔고 조회", ...brokerDisplay },
    { label: "주문·체결 확인 방식", ...executionDisplay },
    { label: "프로그램 원장", ...ledgerDisplay },
    { label: "3자 최종 대조", status: reconciliationDisplay.referenceOnly || observation.fresh || reconciliationDisplay.status === "fail" ? reconciliationDisplay.status : "warn", value: reconciliationDisplay.referenceOnly || observation.fresh || reconciliationDisplay.status === "fail" ? reconciliationDisplay.label : "현재 대조 미확인", detail: reconciliationDisplay.referenceOnly ? `과거 참고 ${reconciliationDisplay.referenceCount}건 · 사용자 확인 ${reconciliationDisplay.reviewedCount ?? 0}건 · 운용 대조 통과 아님` : `확인할 운용 차이 ${reconciliationDisplay.unreviewedCount ?? reconciliationDisplay.actionableCount ?? summary.mismatch_count ?? "미확인"} · 사용자 확인 ${reconciliationDisplay.reviewedCount ?? 0}건 · API/원장 필요 ${summary.api_required_count ?? "미확인"}` },
  ];
  return (
    <section className="panel three-way-reconciliation-panel">
      <PanelHeader title="계좌·포지션 3자 대조" subtitle={`${observation.fresh ? "최근 관측 자료" : "마지막 관측 자료 · 현재 계좌 대조 미확인"} · 확인된 계좌 ${projected.knownAccountCount}개 · 미확인 ${projected.unknownAccountCount}개`} />
      <div className="ts-panel-grid ts-panel-grid--two">
        {rows.map(row => <AccountObservationLine key={row.label} label={row.label} value={row.value} detail={row.detail} tone={row.status === "info" ? "info" : statusTone(row.status)} />)}
      </div>
      <HoldingOrigins snapshot={snapshot} issues={issues} fresh={observation.fresh} />
      <ReconciliationChanges issues={issues} onReview={onReview} />
      <ReconciliationEvidence snapshot={snapshot} />
    </section>
  );
}

function orderStateLabel(value) {
  const key = String(value || "").toUpperCase();
  const labels = {
    CREATED: "생성됨", RISK_CHECKING: "위험 점검", RISK_REJECTED: "위험 차단", SUBMITTING: "전송 중",
    UNKNOWN: "접수 결과 불확실", UNKNOWN_SUBMIT_RESULT: "접수 결과 불확실", ACKNOWLEDGED: "접수됨",
    PARTIALLY_FILLED: "부분 체결", FILLED: "완전 체결", CANCEL_PENDING: "취소 확인 중", CANCELED: "취소됨", CANCELLED: "취소됨",
    UNKNOWN_CANCEL_RESULT: "취소 결과 불확실",
    REJECTED: "거부됨", EXPIRED: "만료", FAILED: "실패", RISK_BLOCKED: "위험 차단", DRY_RUN: "Dry Run", SENT: "전송됨",
  };
  return labels[key] || key || "미확인";
}

function orderStateTone(value) {
  const key = String(value || "").toUpperCase();
  if (["FILLED", "ACKNOWLEDGED", "SENT", "DRY_RUN"].includes(key)) return "success";
  if (["UNKNOWN", "UNKNOWN_SUBMIT_RESULT", "UNKNOWN_CANCEL_RESULT", "PARTIALLY_FILLED", "SUBMITTING", "CANCEL_PENDING"].includes(key)) return "warning";
  if (["RISK_BLOCKED", "RISK_REJECTED", "REJECTED", "FAILED"].includes(key)) return "danger";
  return "neutral";
}

function ExecutionQualitySummary({ quality }) {
  return (
    <section className="execution-quality-panel" aria-labelledby="order-execution-quality-title">
      <header>
        <h3 id="order-execution-quality-title">실행 품질</h3>
        <span>전체 주문 기준{quality.submitted > 0 && <> · 브로커 제출 {quality.submitted.toLocaleString()}건</>}</span>
      </header>
      <dl>
        <div><dt>표본</dt><dd>{quality.sampleCount.toLocaleString()}건</dd></div>
        <div>
          <dt title="예상 가격 대비 실제 체결가 차이">평균 체결가 차이</dt>
          <dd>{quality.averageSlippageBps == null ? "미집계" : quality.averageSlippageBps.toFixed(1) + " bps"}</dd>
        </div>
        <div>
          <dt>평균 거래소 응답 지연</dt>
          <dd>{quality.averageLatencyMs == null ? "미집계" : quality.averageLatencyMs.toFixed(0) + " ms"}</dd>
        </div>
        <div>
          <dt>접수 결과 불확실</dt>
          <dd className={quality.unknownSubmitResult > 0 ? "is-warning" : undefined}>{quality.unknownSubmitResult.toLocaleString()}건</dd>
        </div>
      </dl>
    </section>
  );
}

function maskOperatingAccount(value) {
  const account = String(value || "").trim();
  return account && account !== "미확인" ? `••••${account.slice(-4)}` : "계좌 미확인";
}

function orderDisplay(order, strategies) {
  const strategy = strategies.find((item) => (order.deployment_id && order.deployment_id === strategyDeploymentIdentity(item))
    || (order.strategy_id && order.strategy_id === item.strategy_id));
  const direction = { BUY: "매수", SELL: "매도" }[String(order.side || "").toUpperCase()];
  return {
    strategy: order.strategy_name || strategy?.name || "전략 미확인",
    account: [order.broker_id, maskOperatingAccount(order.account_id || order.accountId)].filter(Boolean).join(" · "),
    instrument: `${order.symbol || "종목 미확인"} · ${direction || "매매 방향 미확인"}`,
    requested: order.quantity ?? order.qty ?? "미확인",
    filled: order.executed_quantity ?? order.executed_volume ?? "미확인",
  };
}

function OrderIdentifiers({ order, deploymentId }) {
  const [copyFeedback, setCopyFeedback] = useState("");
  const identifiers = [
    ["주문 번호", order.order_id], ["앱 주문 번호", order.client_order_id],
    ["거래소 주문 번호", order.broker_order_id || order.broker_order_key],
    ["중복 요청 방지 키", order.idempotency_key], ["운용 배포", deploymentId],
  ];
  async function copy(label, value) {
    try {
      await navigator.clipboard.writeText(String(value));
      setCopyFeedback(`${label}을 복사했습니다.`);
    } catch {
      setCopyFeedback("복사하지 못했습니다. 화면에서 번호를 선택해 복사하세요.");
    }
  }
  return <details className="order-detail-section ts-disclosure">
    <summary>주문 식별·추적 정보</summary>
    <dl>{identifiers.map(([label, value]) => <div key={label}>
      <dt>{label}</dt><dd><code>{value || "미확인"}</code>{value && <button type="button" className="mini-button" onClick={() => void copy(label, value)}>{label} 복사</button>}</dd>
    </div>)}</dl>
    {copyFeedback && <p role="status">{copyFeedback}</p>}
  </details>;
}

function OrderExecutionWorkspace({ context = {}, snapshot = {}, onRetryOrder, onCancelOrder }) {
  const orders = snapshot.orders ?? [];
  const strategies = snapshot.strategies ?? [];
  const events = snapshot.execution_events?.recent ?? snapshot.program_ledger?.execution_events ?? [];
  const [query, setQuery] = useState("");
  const [stateFilter, setStateFilter] = useState("all");
  const [brokerFilter, setBrokerFilter] = useState("all");
  const [selectedOrderKey, setSelectedOrderKey] = useState("");
  const calibration = snapshot.execution_calibration ?? {};
  const quality = projectExecutionQuality(orders, events, calibration);
  const orderRows = useMemo(
    () => orders.map((order, index) => ({
      key: [order.broker_id, order.symbol, order.order_id || order.client_order_id
        || order.idempotency_key || order.broker_order_key || order.broker_order_id || "order-" + index].join("|"),
      order,
    })),
    [orders],
  );
  const stateOptions = useMemo(
    () => [...new Set(orders.map((order) => String(order.state || "").toUpperCase()).filter(Boolean))].sort(),
    [orders],
  );
  const brokerOptions = useMemo(
    () => [...new Set(orders.map((order) => String(order.broker_id || "")).filter(Boolean))].sort(),
    [orders],
  );
  const visibleOrderRows = useMemo(() => {
    const needle = query.trim().toLocaleLowerCase();
    return orderRows.filter(({ order }) => {
      const state = String(order.state || "").toUpperCase();
      const broker = String(order.broker_id || "");
      if (stateFilter !== "all" && state !== stateFilter) return false;
      if (brokerFilter !== "all" && broker !== brokerFilter) return false;
      if (!needle) return true;
      return [
        order.order_id,
        order.client_order_id,
        order.idempotency_key,
        order.broker_order_id,
        order.deployment_id || context.id,
        order.symbol,
        order.state,
        orderStateLabel(order.state),
      ].some((value) => String(value || "").toLocaleLowerCase().includes(needle));
    });
  }, [brokerFilter, context.id, orderRows, query, stateFilter]);
  const selectedRow = visibleOrderRows.find((row) => row.key === selectedOrderKey) || visibleOrderRows[0] || null;
  const selected = selectedRow?.order || null;
  const recentFills = events.filter(isOrderFillEvent);
  const handleExportOrders = () => {
    const exportRows = buildOrderCsvRows(visibleOrderRows, context.id, formatAuditTime);
    downloadCsv(ORDER_CSV_COLUMNS, exportRows, `live-trader-orders-${dateStamp()}.csv`);
  };
  const orderTableHeading = (
    <thead>
      <tr>
        <th scope="col">시각</th>
        <th scope="col">전략 · 계좌</th>
        <th scope="col">종목 · 방향</th>
        <th scope="col">요청 수량</th>
        <th scope="col">체결 수량</th>
        <th scope="col">상태</th>
      </tr>
    </thead>
  );
  const recentEventsTitle = "전체 최근 체결 이벤트";
  return (
    <section className="order-execution-layout ts-layout-stack">
      <section className="panel order-ledger-panel">
        <PanelHeader title="주문 상태 원장" />
        <ExecutionQualitySummary quality={quality} />
        <MasterDetailLog
          className={selected ? "order-ledger-workspace" : "order-ledger-workspace is-empty"}
          classes={{
            detail: "order-workspace-detail",
            detailPane: "order-ledger-detail-pane",
            list: "table-scroll order-ledger-table-wrap",
          }}
          detailAriaLabel="선택한 주문 상세"
          detailHeader={selected ? (
            <span>{orderDisplay(selected, strategies).instrument}</span>
          ) : undefined}
          emptyList={(
            <table aria-label="주문 상태 원장 목록" className="order-ledger-table" role="grid">
              {orderTableHeading}
              <tbody>
                <tr><td className="order-ledger-empty-message" colSpan={6}>
                  {orders.length ? "검색 조건에 맞는 주문이 없습니다." : "기록된 주문이 없습니다."}
                </td></tr>
              </tbody>
            </table>
          )}
          getItemKey={(row) => row.key}
          itemRole="row"
          items={visibleOrderRows}
          listAriaLabel="주문 상태 원장 목록"
          onSelectedKeyChange={(key) => setSelectedOrderKey(String(key))}
          renderDetail={({ order, key }) => {
            const timelineProjection = projectOrderTimeline(order, events);
            const orderEvents = timelineProjection.fillEvents;
            const display = orderDisplay(order, strategies);
            const { cancellationPending, retryReason, cancelReason, latestEvent } = orderDetailPresentation(order, timelineProjection);
            const uncertainReason = timelineProjection.unknownSubmitResult ? order.reconciliation_warning || order.reason
              : cancellationPending ? order.cancel_reconciliation : "";
            return (
              <>
                <section className="order-detail-summary" aria-label="주문 내용">
                  <dl>
                    <div><dt>전략 · 계좌</dt><dd>{display.strategy} · {display.account}</dd></div>
                    <div><dt>요청 수량</dt><dd>{display.requested}</dd></div>
                    <div><dt>체결 수량</dt><dd>{display.filled}</dd></div>
                    <div><dt>상태</dt><dd><StatusPill tone={orderStateTone(order.state)}>{orderStateLabel(order.state)}</StatusPill></dd></div>
                    <div><dt>최근 확인된 이벤트</dt><dd>{latestEvent ? `${latestEvent.label} · ${formatAuditTime({ timestamp: latestEvent.time })}` : "이 주문에 연결된 시각 기록 없음"}</dd></div>
                    <div><dt>위험</dt><dd>{order.risk_report?.can_submit === true ? "승인" : order.risk_report?.can_submit === false ? "차단" : "미확인"}</dd></div>
                  </dl>
                </section>
                {uncertainReason && <p className="ts-text-region" role="status">{uncertainReason}</p>}
                <div className="operator-actions" aria-label="선택 주문 조치">
                  <div><button className="secondary-button" type="button" disabled={Boolean(retryReason)} onClick={() => onRetryOrder(order.order_id)}>상태 대조 후 재시도</button>
                    {retryReason && <p className="ts-text-region">{retryReason}</p>}</div>
                  <div><button className="secondary-button" type="button" disabled={Boolean(cancelReason)} onClick={() => onCancelOrder(order.order_id)}>{cancellationPending ? "취소 대조 중" : "취소 요청"}</button>
                    {cancelReason && cancelReason !== retryReason && <p className="ts-text-region">{cancelReason}</p>}</div>
                </div>
                <OrderInvestigation key={key} snapshot={snapshot} order={order}>
                <details className="ts-disclosure"><summary>주문 타임라인 · {timelineProjection.timeline.length}건</summary>
                <section className="order-detail-section order-timeline-section">
                  <header><h4>주문 타임라인</h4><span>{timelineProjection.timeline.length}건</span></header>
                  {timelineProjection.timeline.length ? (
                    <div className="live-activity-table order-timeline" tabIndex={0} aria-label="주문 타임라인 스크롤">
                      <table aria-label="주문 타임라인"><thead><tr><th scope="col">시각</th><th scope="col">상태</th><th scope="col">내용</th></tr></thead>
                        <tbody>{timelineProjection.timeline.map((event) => <tr key={event.id}>
                          <td>{formatAuditTime({ timestamp: event.time })}</td><td><strong>{event.label}</strong></td><td>{event.detail || event.source || "상태 기록"}</td>
                        </tr>)}</tbody>
                      </table>
                    </div>
                  ) : <p className="muted">체결 스트림 또는 REST 대조 결과를 기다리는 중입니다.</p>}
                </section>
                </details>
                <OrderIdentifiers key={key} order={order} deploymentId={order.deployment_id} />
                <details className="ts-disclosure"><summary>체결 원장 · {orderEvents.length}건</summary>
                <section className="order-detail-section fill-ledger-panel">
                  <header><h4>체결 원장</h4><span>{orderEvents.length}건</span></header>
                  {orderEvents.length
                    ? <ExecutionEventTable events={orderEvents} label="선택한 주문의 체결 원장" />
                    : <EmptyRow text="최근 기록에서 이 주문에 연결된 체결이 없습니다." />}
                </section>
                </details>
                </OrderInvestigation>
              </>
            );
          }}
          renderList={({ items, selectedKey, getItemProps }) => (
            <table aria-label="주문 상태 원장 목록" className="order-ledger-table" role="grid">
              {orderTableHeading}
              <tbody>
                {items.map((row, index) => {
                  const display = orderDisplay(row.order, strategies);
                  return (
                  <tr {...getItemProps(row, index, { className: selectedKey === row.key ? "is-selected" : "" })} key={row.key}>
                    <td>{formatAuditTime(row.order)}</td>
                    <td><strong>{display.strategy}</strong><small>{display.account}</small></td>
                    <td>{display.instrument}</td>
                    <td>{display.requested}</td>
                    <td>{display.filled}</td>
                    <td><StatusPill tone={orderStateTone(row.order.state)}>{orderStateLabel(row.order.state)}</StatusPill></td>
                  </tr>
                  );
                })}
              </tbody>
            </table>
          )}
          selectedKey={selectedOrderKey}
          toolbar={(
            <div className="order-ledger-toolbar">
              <label className="search-box order-ledger-search ts-input-frame">
                <input
                  aria-label="주문 검색"
                  value={query}
                  onChange={(event) => setQuery(event.currentTarget.value)}
                  placeholder="주문 번호·운용 배포·종목·상태 검색"
                />
                <Search size={18} />
              </label>
              <select aria-label="주문 상태 필터" value={stateFilter} onChange={(event) => setStateFilter(event.currentTarget.value)}>
                <option value="all">전체 상태</option>
                {stateOptions.map((state) => <option value={state} key={state}>{orderStateLabel(state)}</option>)}
              </select>
              <select aria-label="브로커 필터" value={brokerFilter} onChange={(event) => setBrokerFilter(event.currentTarget.value)}>
                <option value="all">전체 브로커</option>
                {brokerOptions.map((broker) => <option value={broker} key={broker}>{broker}</option>)}
              </select>
              <button className="logs-export-button" type="button" onClick={handleExportOrders} disabled={!visibleOrderRows.length}>
                <Download size={16} />
                CSV
              </button>
              <span>{visibleOrderRows.length.toLocaleString()} / {orders.length.toLocaleString()}건</span>
            </div>
          )}
          toolbarAriaLabel="주문 검색 및 필터"
        />
        <CompactDisclosure title="주문 대조 보고서">
          <React.Suspense fallback={<p role="status">대조 화면을 여는 중…</p>}>
            <OrderDiagnostics />
          </React.Suspense>
        </CompactDisclosure>
        {recentFills.length > 0 && (
          <CompactDisclosure title={recentEventsTitle} badge={`${recentFills.length}건`}>
            <ExecutionEventTable events={recentFills} label={recentEventsTitle} showBroker />
          </CompactDisclosure>
        )}
      </section>
    </section>
  );
}

function RiskUsagePanel({ snapshot = {}, context = {} }) {
  const settings = Object.fromEntries((snapshot.risk_settings ?? []).map((item) => [item.key || item.name, item]));
  const openLimit = Number(settings.max_open_orders?.value ?? settings.max_open_orders?.current ?? 0);
  const openOrders = Number(snapshot.order_queue?.active || 0);
  const exposureLimit = Number(settings.max_symbol_exposure_pct?.value ?? settings.max_symbol_exposure_pct?.current ?? 0);
  const symbolPosition = (snapshot.positions ?? []).find((item) => item.symbol === context.symbol && item.broker_value != null);
  const account = (snapshot.accounts ?? []).find((item) => item.broker_id === symbolPosition?.broker_id && item.broker_equity_value != null);
  const exposure = symbolPosition && account && Number(account.broker_equity_value) > 0
    ? Math.abs(Number(symbolPosition.broker_value || 0)) / Number(account.broker_equity_value) * 100
    : null;
  const rows = [
    { label: "일일 손실", current: snapshot.account_risk?.daily_loss_pct, warning: snapshot.account_risk?.warning_loss_pct, hard: settings.daily_loss_limit_pct?.value, unit: "%" },
    { label: `${context.symbol || "선택 심볼"} 노출`, current: exposure, warning: exposureLimit ? exposureLimit * 0.8 : null, hard: exposureLimit || null, unit: "%" },
    { label: "미체결·대기 주문", current: openOrders, warning: openLimit ? Math.max(1, Math.floor(openLimit * 0.8)) : null, hard: openLimit || null, unit: "건" },
  ];
  return (
    <section className="panel risk-usage-panel">
      <PanelHeader title="현재 리스크 사용량" />
      <div className="risk-usage-list">
        {rows.map((row) => {
          const known = row.current !== null && row.current !== undefined && Number.isFinite(Number(row.current));
          const hard = row.hard !== null && row.hard !== undefined ? Number(row.hard) : null;
          const used = known && hard ? Math.min(100, Math.abs(Number(row.current) / hard) * 100) : 0;
          return <article key={row.label}><header><strong>{row.label}</strong><span>{known ? `${Number(row.current).toFixed(2)}${row.unit}` : "미확인"} / {hard !== null ? `${hard}${row.unit}` : "정책 없음"}</span></header><div className="risk-usage-track"><span style={{ width: `${used}%` }} /></div><small>주의 {row.warning != null ? `${row.warning}${row.unit}` : "미설정"} · Hard 차단 {hard != null ? `${hard}${row.unit}` : "미설정"}</small></article>;
        })}
      </div>
    </section>
  );
}

function RetryDecisionMatrixPanel({ matrix }) {
  const rows = Array.isArray(matrix) && matrix.length ? matrix : buildRetryMatrix();
  const legacyRows = rows[0]?.request_kind
    ? rows.map((row) => ({ request: row.request_kind === "read" ? "조회 API" : "주문 POST", result: row.outcome, action: row.next_action, automatic: row.automatic_retry === true }))
    : rows[0]?.request || rows[0]?.request_type
      ? rows
      : rows.map((row) => ({ request: row.label, result: row.directRetryAllowed ? "접수 전 확정" : "접수 여부 불확실/거부", action: row.nextAction, automatic: row.autoRetry }));
  /* Backend policy rows remain authoritative when provided; the shared model
     is the safe fallback used while the API is disconnected. */
  const displayRows = legacyRows.length ? legacyRows : [
    { request: "시세·잔고·공개 메타데이터 조회", result: "일시 오류·429", action: "지연 후 자동 재조회", automatic: true },
    { request: "주문 접수 전 로컬 검증", result: "명확한 로컬 실패", action: "원인 수정 후 새 Intent", automatic: false },
    { request: "주문 제출", result: "접수 결과 불확실", action: "재전송 금지 · 앱 주문 번호로 먼저 대조", automatic: false },
    { request: "주문 취소", result: "취소 결과 불확실", action: "주문 상태 조회 후 결정", automatic: false },
    { request: "Broker 주문", result: "명시적 거부", action: "원인 수정 전 재전송 금지", automatic: false },
  ];
  return (
    <section className="retry-matrix-panel">
      <PanelHeader title="요청별 재시도 원칙" />
      <div className="table-scroll ts-scroll-panel"><table className="data-table"><thead><tr><th>요청</th><th>결과</th><th>동작</th><th>자동</th></tr></thead><tbody>{displayRows.map((row, index) => <tr key={`${row.request || row.request_type}-${index}`}><td>{row.request || row.request_type}</td><td>{row.result || row.outcome}</td><td>{row.action || row.policy}</td><td><StatusPill tone={row.automatic ? "warning" : "neutral"}>{row.automatic ? "허용" : "금지"}</StatusPill></td></tr>)}</tbody></table></div>
    </section>
  );
}

function IncidentAuditWorkspace({ snapshot, recordType, onRecordTypeChange }) {
  const technical = recordType === "audit";
  const records = technical
    ? snapshot.technical_logs ?? snapshot.audit ?? []
    : snapshot.durable_audit ?? snapshot.audit_events ?? snapshot.audit ?? [];
  return (
    <section className="incident-audit-layout ts-layout-stack">
      <AuditPanel
        audit={records}
        detailLabel={technical ? "기술 로그 상세" : "감사 기록 상세"}
        emptyText={technical ? "검색 조건에 맞는 로그가 없습니다." : "표시할 감사 기록이 없습니다."}
        onRecordTypeChange={onRecordTypeChange}
        recordType={recordType}
        title={technical ? "기술 로그" : "감사 기록"}
      />
      {!technical && snapshot.doctor_diagnostics?.latest && (
        <DoctorHistoryPanel diagnostics={snapshot.doctor_diagnostics} onNavigate={onRecordTypeChange} />
      )}
    </section>
  );
}

function DoctorHistoryPanel({ diagnostics = {}, onNavigate }) {
  const record = doctorHistoryPresentation(diagnostics);
  const date = Date.parse(record.timestamp);
  const recordedAt = Number.isFinite(date) ? new Date(date).toLocaleString("ko-KR") : "미실행";
  return (
    <section className="panel doctor-history-panel">
      <PanelHeader title="저장된 일반 운용 진단" subtitle={`기록 시각 ${recordedAt}`} suffix={<StatusPill tone="neutral">검사 이력</StatusPill>} />
      <p>{record.detail}</p>
      {record.exists ? <details className="doctor-history-record">
        <summary>{record.label} · 세부 기록 보기</summary>
        {record.issues.length ? <div className="live-diagnostic-table-wrap">
          <table className="live-diagnostic-table live-diagnostic-history-table" aria-label="기록된 일반 운용 진단">
            <thead><tr><th scope="col">기록 항목</th><th scope="col">확인 근거</th><th scope="col">당시 조치</th></tr></thead>
            <tbody>{record.issues.map((issue, index) => (
              <tr key={`${issue.issue_code}-${index}`}>
                <th scope="row">{issue.problem}</th>
                <td>{typeof issue.evidence === "string" ? issue.evidence || "—" : issue.evidence ? "상세 진단 근거가 기록되어 있습니다." : "—"}</td>
                <td>
                  <div>{issue.remediation}</div>
                  {onNavigate && <button className="text-button" type="button" onClick={() => onNavigate(issue.related_tab || "overview")}>관련 항목 보기</button>}
                </td>
              </tr>
            ))}</tbody>
          </table>
        </div> : <EmptyRow text="기록 당시 미충족 항목이 없었습니다. 현재 실행 준비는 별도 점검합니다." />}
      </details> : <EmptyRow text="저장된 일반 운용 진단이 없습니다." />}
    </section>
  );
}

function LivePreparationPanel({
  snapshot,
  options,
  selectedStrategy,
  selectedContext,
  missingSelectedOperation,
  batchSelection,
  onSelectedStrategyIdChange,
  onStrategyLifecycle,
  onDirectStrategyConnected,
}) {
  const [assetTab, setAssetTab] = useState("all");
  const [discoveryFilters, setDiscoveryFilters] = useState(DEFAULT_STRATEGY_DISCOVERY_FILTERS);
  const [savedSearches, setSavedSearches] = useState(() => {
    const stored = readStoredValue(STRATEGY_SAVED_SEARCHES_KEY, []);
    return normalizeStrategySearchPresetDocument(stored, "live_trader").presets;
  });
  const [savedSearchId, setSavedSearchId] = useState("");
  const [savedSearchName, setSavedSearchName] = useState("");
  const [searchPresetBusy, setSearchPresetBusy] = useState(true);
  const [searchPresetResult, setSearchPresetResult] = useState(null);
  const [artifactMetadata, setArtifactMetadata] = useState({});
  const initialSavedSearches = useRef(savedSearches);
  const assetStrategies = useMemo(
    () => options.map(({ strategy }) => strategy)
      .filter((strategy) => assetTab === "all" || (assetTab === "crypto") === isCryptoStrategy(strategy)),
    [assetTab, options],
  );
  const stageOptions = useMemo(
    () => liveStrategyPhaseOptions(assetStrategies),
    [assetStrategies],
  );
  const timeframeOptions = useMemo(
    () => uniqueStrategyDiscoveryValues(assetStrategies.map((strategy) => strategy.timeframe)),
    [assetStrategies],
  );
  const pluginOptions = useMemo(
    () => uniqueStrategyDiscoveryValues(assetStrategies.map((strategy) => strategy.plugin_label || strategy.plugin)),
    [assetStrategies],
  );
  const failureOptions = useMemo(
    () => uniqueStrategyDiscoveryValues(assetStrategies.flatMap((strategy) => liveArtifactFailureReasons(strategy))),
    [assetStrategies],
  );
  const filteredStrategies = useMemo(
    () => sortLiveStrategies(
      assetStrategies.filter((strategy) => liveStrategyMatchesDiscovery(
        strategy,
        discoveryFilters,
        artifactMetadata[artifactMetadataKey(strategy.strategy_id, "strategy")],
        liveArtifactRunning(snapshot.continuous_runtime, strategy.strategy_id),
      )),
      discoveryFilters.sort,
    ),
    [artifactMetadata, assetStrategies, discoveryFilters, snapshot.continuous_runtime],
  );
  const optionsById = new Map(options.map((option) => [option.id, option]));
  const visibleOptions = filteredStrategies.map((strategy) => optionsById.get(strategyDeploymentIdentity(strategy)));
  const strategySearchPresets = savedSearches.filter((item) => item.entity === "strategy");

  useEffect(() => {
    let active = true;
    loadSharedSearchPresets()
      .then(async (document) => {
        let current = document;
        if (active && !document.updatedAt && initialSavedSearches.current.length) {
          current = await migrateSharedSearchPresets(mergeStrategySearchPresets(document.presets, initialSavedSearches.current));
        }
        if (!active || current.ok === false || !Array.isArray(current.presets)) return;
        const shared = normalizeStrategySearchPresetDocument(current, "shared").presets;
        setSavedSearches(shared);
        window.localStorage.setItem(STRATEGY_SAVED_SEARCHES_KEY, JSON.stringify(shared));
      })
      .catch(() => undefined)
      .finally(() => { if (active) setSearchPresetBusy(false); });
    return () => {
      active = false;
    };
  }, []);
  useEffect(() => {
    let active = true;
    loadArtifactMetadata()
      .then((document) => {
        if (active && document?.items) setArtifactMetadata(document.items);
      })
      .catch(() => undefined);
    return () => {
      active = false;
    };
  }, []);

  async function saveArtifactMetadata(artifactId, artifactType, changes) {
    const response = await updateArtifactMetadata(artifactId, artifactType, changes);
    if (response?.document?.items) setArtifactMetadata(response.document.items);
  }

  function updateDiscoveryFilter(key, value) {
    setDiscoveryFilters((current) => ({ ...current, [key]: value }));
    setSavedSearchId("");
  }

  async function saveCurrentSearch() {
    const name = savedSearchName.trim();
    if (!name || searchPresetBusy) return;
    const existing = savedSearches.find((item) => item.entity === "strategy" && String(item.name).toLocaleLowerCase() === name.toLocaleLowerCase());
    const saved = createStrategySearchPreset({
      id: existing?.id,
      name,
      entity: "strategy",
      sourceApp: "live_trader",
      assetTab,
      filters: {
        query: discoveryFilters.query,
        lifecycle: discoveryFilters.stage,
        asset: discoveryFilters.asset || "all",
        timeframe: discoveryFilters.timeframe,
        strategyType: discoveryFilters.plugin,
        sort: discoveryFilters.sort,
      },
    });
    saved.filters.failure = discoveryFilters.failure;
    saved.filters.quick = discoveryFilters.quick;
    setSearchPresetResult(null);
    setSearchPresetBusy(true);
    try {
      const response = await saveSharedSearchPreset(saved);
      if (response.ok === false || !Array.isArray(response.presets)) {
        throw new Error(response.error || "검색 조건 저장 결과를 확인할 수 없습니다.");
      }
      const next = normalizeStrategySearchPresetDocument(response, "shared").presets;
      setSavedSearches(next);
      setSavedSearchId(saved.id);
      window.localStorage.setItem(STRATEGY_SAVED_SEARCHES_KEY, JSON.stringify(next));
    } catch (error) {
      setSearchPresetResult({ message: error.message, error: true });
    } finally {
      setSearchPresetBusy(false);
    }
  }

  function applySavedSearch(id) {
    setSavedSearchId(id);
    const saved = savedSearches.find((item) => item.id === id);
    if (!saved) return;
    const assetValue = String(saved.filters?.asset || "").toLocaleLowerCase();
    setAssetTab(saved.context?.assetTab === "all" ? "all" : saved.context?.assetTab
      || (/(crypto|coin|코인)/.test(assetValue) ? "crypto" : assetValue === "all" ? "all" : "stock"));
    setDiscoveryFilters({
      ...DEFAULT_STRATEGY_DISCOVERY_FILTERS,
      query: saved.filters?.query ?? "",
      stage: liveStrategyPhaseFilter(saved.filters?.lifecycle ?? "all"),
      timeframe: saved.filters?.timeframe ?? "all",
      plugin: saved.filters?.strategyType ?? "all",
      failure: saved.filters?.failure ?? "all",
      quick: saved.filters?.quick ?? "all",
      sort: saved.filters?.sort ?? "updated-desc",
    });
    setSavedSearchName(saved.name);
  }

  async function deleteSavedSearches(ids) {
    const selected = strategySearchPresets.filter(item => ids.includes(item.id));
    if (searchPresetBusy || !selected.length || !window.confirm(`저장한 전략 검색 조건 ${selected.length}개를 삭제할까요?`)) return;
    const removeIds = selected.map(item => item.id);
    setSearchPresetBusy(true);
    setSearchPresetResult(null);
    try {
      const response = await removeSharedSearchPresets(removeIds);
      if (response.ok === false || !Array.isArray(response.presets) || !Number.isInteger(response.removedCount)) {
        throw new Error(response.error || "저장 검색 삭제 결과를 확인할 수 없습니다.");
      }
      const next = normalizeStrategySearchPresetDocument(response, "shared").presets;
      setSavedSearches(next);
      setSavedSearchId(current => removeIds.includes(current) ? "" : current);
      const missing = response.missingCount ? ` · 공유 목록에 없던 ${response.missingCount}개 정리` : "";
      const message = `${response.removedCount}개 삭제${missing} · ${next.filter(item => item.entity === "strategy").length}개 남음`;
      setSearchPresetResult({ message });
      try {
        window.localStorage.setItem(STRATEGY_SAVED_SEARCHES_KEY, JSON.stringify(next));
      } catch {
        setSearchPresetResult({ message: `${message} · 이 창의 검색 캐시 저장에 실패했습니다.`, error: true });
      }
    } catch (error) {
      setSearchPresetResult({ message: error.message, error: true });
    } finally {
      setSearchPresetBusy(false);
    }
  }

  return (
    <section className="live-operation-selection ts-layout-stack">
      <CompactDisclosure title="전략·포트폴리오 추가" defaultOpen={!options.length}>
        <DirectStrategyPanel onConnected={onDirectStrategyConnected} />
      </CompactDisclosure>
      <section className="panel" id="live-operation-list" tabIndex={-1} aria-label="내 운용 목록">
        <PanelHeader title="내 운용" suffix={<StatusPill tone="neutral">{options.length}개</StatusPill>} />
          <CompactDisclosure
            title="운용 검색·저장한 검색"
          >
            <label className="live-operation-filter">자산군 필터
              <select value={assetTab} onChange={(event) => { setAssetTab(event.target.value); setSavedSearchId(""); }}>
                <option value="all">전체</option><option value="stock">주식·ETF</option><option value="crypto">코인</option>
              </select>
            </label>
            <StrategyDiscoveryToolbar
              filters={discoveryFilters}
              onFilterChange={updateDiscoveryFilter}
              stageOptions={stageOptions}
              timeframeOptions={timeframeOptions}
              pluginOptions={pluginOptions}
              failureOptions={failureOptions}
              visibleCount={filteredStrategies.length}
              totalCount={assetStrategies.length}
              savedSearches={strategySearchPresets}
              savedSearchId={savedSearchId}
              savedSearchName={savedSearchName}
              onSavedSearchNameChange={setSavedSearchName}
              onSavedSearchApply={applySavedSearch}
              onSavedSearchSave={saveCurrentSearch}
              onSavedSearchDelete={deleteSavedSearches}
              searchPresetBusy={searchPresetBusy}
              searchPresetResult={searchPresetResult}
              onReset={() => {
                setAssetTab("all");
                setDiscoveryFilters(DEFAULT_STRATEGY_DISCOVERY_FILTERS);
                setSavedSearchId("");
              }}
            />
          </CompactDisclosure>
        {missingSelectedOperation && <p role="status" className="live-operation-notice">이전에 보던 운용의 원본이나 등록을 확인할 수 없습니다. <strong>내 운용</strong>에서 확인할 대상을 선택하세요.</p>}
        <LiveOperationTable options={visibleOptions} snapshot={snapshot} selectedId={selectedContext.id} batchSelection={batchSelection}
          onSelect={(option) => {
            onSelectedStrategyIdChange(option.id);
            saveArtifactMetadata(option.strategy.strategy_id, "strategy", { markUsed: true }).catch(() => undefined);
          }} />
      </section>
      {selectedStrategy && <LiveStrategySelectorPanel automaticPromotion={snapshot.automatic_promotion} selectedStrategy={selectedStrategy}
        metadata={artifactMetadata[artifactMetadataKey(selectedStrategy.strategy_id, "strategy")]}
        onMetadataSave={saveArtifactMetadata} onStrategyLifecycle={onStrategyLifecycle} />}
    </section>
  );
}

const FUTURES_FILL_SOAK_BLOCKER_LABELS = {
  "account-cannot-trade": "선물 계정 거래 권한이 없습니다.",
  "position-mode-not-hedge": "포지션 모드를 Hedge Mode로 설정해야 합니다.",
  "margin-type-not-isolated": "검증 종목을 격리 증거금으로 설정해야 합니다.",
  "leverage-not-1x": "검증 종목 레버리지를 1배로 설정해야 합니다.",
  "preflight-position-not-flat": "기존 선물 포지션을 먼저 평탄화해야 합니다.",
  "preflight-open-orders-present": "기존 미체결 선물 주문을 먼저 정리해야 합니다.",
  "available-usdt-invalid": "USD-M Futures 지갑에 주문 가능한 USDT가 없습니다.",
  "initial-equity-invalid": "USD-M Futures 계좌 equity를 확인할 수 없습니다.",
  "minimum-order-exceeds-available-usdt": "거래소 최소 주문 금액보다 Futures 가용 USDT가 적습니다.",
  "minimum-order-derivation-failed": "현재 종목은 5~10 USDT 안전 주문 범위로 수량을 만들 수 없습니다.",
  "real-orders-disabled": "이 실행에 대한 실주문 시작 확인이 필요합니다.",
  "immutable-report-path-unavailable": "덮어쓰기 방지 리포트 경로를 준비할 수 없습니다.",
  "preview-observation-failed": "실계좌 읽기 전용 조회에 실패했습니다.",
};

const FUTURES_RISK_BLOCKER_LABELS = {
  "account-equity-invalid": "계좌 equity를 확인할 수 없습니다.",
  "available-usdt-invalid": "주문 가능한 USDT가 없습니다.",
  "broker-risk-inputs-unavailable": "Binance 위험 입력 조회에 실패했습니다.",
  "entry-price-invalid": "현재 mark price를 확인할 수 없습니다.",
  "futures-margin-mode-drift": "현재 마진 방식이 Artifact 정책과 다릅니다.",
  "futures-margin-mode-crossed-not-allowed": "공유 증거금은 신규 자동 진입에 사용할 수 없습니다.",
  "futures-leverage-limit-drift": "현재 레버리지가 Artifact 상한을 초과합니다.",
  "leverage-policy-drift": "입력 레버리지가 Artifact 상한을 초과합니다.",
  "margin-type-policy-drift": "현재 마진 방식이 전략 정책과 다릅니다.",
  "max-notional-policy-exceeded": "주문 명목금액이 계좌 대비 Artifact 상한을 초과합니다.",
  "notional-invalid": "주문 명목금액을 0보다 크게 입력하세요.",
  "per-trade-risk-policy-exceeded": "손절 시 예상 손실이 거래당 위험 한도를 초과합니다.",
  "protective-stop-direction-invalid": "LONG 손절은 진입가 아래, SHORT 손절은 진입가 위여야 합니다.",
  "protective-stop-missing": "보호 손절가가 필요합니다.",
  "requested-leverage-broker-mismatch": "계산 레버리지와 현재 Binance 설정이 다릅니다.",
  "required-margin-exceeds-available": "초기 증거금과 진입 수수료가 가용 USDT를 초과합니다.",
  "strategy-artifact-missing": "선택한 전략 Artifact를 찾을 수 없습니다.",
  "strategy-route-not-binance-futures": "선택 전략은 Binance USD-M 실행 경로가 아닙니다.",
  "strategy-symbol-mismatch": "전략 종목과 계산 종목이 다릅니다.",
};

const CAPITAL_ROLLOUT_BLOCKER_LABELS = {
  "account-equity-invalid": "계좌 equity 확인 필요",
  "available-cash-invalid": "가용 현금 확인 필요",
  "blocked-orders-present": "차단·실패 주문 해소 필요",
  "canary-cap-unavailable": "Canary 주문 한도 없음",
  "full-live-requires-clean-soak-pass": "경고 없는 clean PASS Soak 필요",
  "futures-policy-invalid": "Futures 정책 무결성 실패",
  "lineage-invalid": "데이터·검증 계보 불완전",
  "minimum-canary-fills-not-met": "동일 scope 실제 체결 3건 필요",
  "minimum-full-live-fills-not-met": "Full Live 실제 체결 20건 필요",
  "minimum-full-live-observation-not-met": "무인 관찰 7일 필요",
  "reconciliation-not-fresh": "최신 계좌·포지션 대조 필요",
  "small-live-cap-unavailable": "Small Live 주문 한도 없음",
  "soak-not-accepted": "PASS 또는 PASS_WITH_WARNING Soak 필요",
};

function displayNumber(value, digits = 2) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toLocaleString("ko-KR", { maximumFractionDigits: digits }) : "-";
}

function CapitalRolloutPanel({ snapshot = {}, selectedStrategyId = "", className = "" }) {
  const rows = Array.isArray(snapshot?.strategies) ? snapshot.strategies : [];
  const rollout = rows.find((item) => item.strategyId === selectedStrategyId) || rows[0];
  return (
    <section className={`panel capital-rollout-panel ${className}`.trim()}>
      <PanelHeader
        title="단계별 자본 확대"
        suffix={(
          <StatusPill tone={snapshot?.accountFresh && snapshot?.reconciliationFresh ? "success" : "warning"}>
            {snapshot?.accountFresh && snapshot?.reconciliationFresh ? "ACCOUNT FRESH" : "REFRESH NEEDED"}
          </StatusPill>
        )}
      />
      {rollout ? (
        <>
          <div className="capital-rollout-summary">
            <div><span>전략</span><strong>{rollout.strategyName}</strong></div>
            <div><span>계좌 equity</span><strong>{displayNumber(rollout.accountEquity)} USDT</strong></div>
            <div><span>정책 상한</span><strong>{displayNumber(rollout.policyMaxNotionalPercent)}%</strong></div>
            <div><span>Canary 체결</span><strong>{rollout.canaryFills || 0}건</strong></div>
          </div>
          <div className="capital-rollout-stages">
            {(rollout.stages || []).map((stage, index) => (
              <React.Fragment key={stage.id}>
                <article {...semanticSurfaceProps(stage.ready ? "success" : "warning", "capital-rollout-stage")}>
                  <span>{stage.label}</span>
                  <strong>≤ {displayNumber(stage.maxNotional)} USDT</strong>
                  <small>{stage.ready ? "현재 증거 충족" : CAPITAL_ROLLOUT_BLOCKER_LABELS[stage.blockers?.[0]] || stage.blockers?.[0] || "확인 필요"}</small>
                </article>
                {index < (rollout.stages || []).length - 1 && <span className="capital-rollout-arrow">→</span>}
              </React.Fragment>
            ))}
          </div>
        </>
      ) : <EmptyRow text="Binance USD-M 전략이 없어 자본 확대 단계를 계산하지 않았습니다." />}
    </section>
  );
}

function FuturesRiskSimulatorPanel({ strategies = [] }) {
  const futuresStrategies = useMemo(
    () => strategies.filter(isFuturesRiskStrategy),
    [strategies],
  );
  const [strategyId, setStrategyId] = useState("");
  const [symbol, setSymbol] = useState("ETHUSDT");
  const [direction, setDirection] = useState("SHORT");
  const [notional, setNotional] = useState("5");
  const [leverage, setLeverage] = useState("1");
  const [stopPrice, setStopPrice] = useState("");
  const [fundingIntervals, setFundingIntervals] = useState("3");
  const [result, setResult] = useState(null);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const hydratedStrategyIdRef = useRef(null);
  const initialStrategySelectedRef = useRef(false);

  useEffect(() => {
    const selectedStillExists = futuresStrategies.some(
      (strategy) => strategy.strategy_id === strategyId,
    );
    if (strategyId && !selectedStillExists) {
      const replacementId = futuresStrategies[0]?.strategy_id || "";
      initialStrategySelectedRef.current = Boolean(replacementId);
      setStrategyId(replacementId);
      return;
    }
    if (
      !strategyId
      && !initialStrategySelectedRef.current
      && futuresStrategies[0]?.strategy_id
    ) {
      initialStrategySelectedRef.current = true;
      setStrategyId(futuresStrategies[0].strategy_id);
    }
  }, [futuresStrategies, strategyId]);

  useEffect(() => {
    if (!shouldHydrateRiskStrategy(hydratedStrategyIdRef.current, strategyId)) {
      return;
    }
    hydratedStrategyIdRef.current = strategyId;
    if (!strategyId) {
      setResult(null);
      return;
    }
    const selected = futuresStrategies.find((item) => item.strategy_id === strategyId);
    if (!selected) return;
    const defaults = futuresRiskStrategyDefaults(selected);
    setSymbol(defaults.symbol);
    setDirection(defaults.direction);
    setLeverage(defaults.leverage);
    setResult(null);
  }, [futuresStrategies, strategyId]);

  const selectedStrategy = futuresStrategies.find(
    (item) => item.strategy_id === strategyId,
  );
  const leverageMaximum = futuresRiskLeverageMaximum(
    selectedStrategy?.futures_execution_policy?.maxLeverageMultiplier,
  );

  async function calculateRisk() {
    setBusy(true);
    setMessage("");
    try {
      const response = await previewBinanceFuturesOrderRisk({
        strategy_id: strategyId,
        symbol,
        direction,
        notional_usdt: Number(notional),
        leverage: Number(leverage),
        stop_price: Number(stopPrice),
        funding_intervals: Number(fundingIntervals),
      });
      setResult(response.risk || null);
      setMessage(response.reason || "");
    } catch (error) {
      setResult(null);
      setMessage(error?.message || "위험 계산에 실패했습니다.");
    } finally {
      setBusy(false);
    }
  }

  const estimate = result?.estimate || {};
  const blockers = Array.isArray(result?.blockers) ? result.blockers : [];
  const tone = result?.status === "READY" ? "success" : result?.status === "WARNING" ? "warning" : result ? "danger" : "neutral";
  return (
    <section className="panel futures-risk-panel">
      <PanelHeader
        title="주문 직전 위험 시뮬레이터"
        suffix={<StatusPill tone={tone}>{result?.status || "READ ONLY"}</StatusPill>}
      />
      <div className="futures-risk-controls">
        <label><span>전략 저장본</span><select value={strategyId} onChange={(event) => setStrategyId(event.target.value)}><option value="">안전 기본 정책</option>{futuresStrategies.map((item) => <option key={item.strategy_id} value={item.strategy_id}>{item.name} · {item.symbol}</option>)}</select></label>
        <label><span>종목</span><input value={symbol} onChange={(event) => setSymbol(event.target.value.toUpperCase().replace(/[^A-Z0-9]/g, ""))} /></label>
        <label><span>방향</span><select value={direction} onChange={(event) => setDirection(event.target.value)}><option value="LONG">매수 포지션</option><option value="SHORT">매도 포지션</option></select></label>
        <label><span>명목금액 (USDT)</span><input type="number" min="0" step="0.1" value={notional} onChange={(event) => setNotional(event.target.value)} /></label>
        <label><span>계산 레버리지 (x)</span><input type="number" min="1" max={leverageMaximum} step="1" value={leverage} onChange={(event) => setLeverage(event.target.value)} /><small>전략 허용 상한 {leverageMaximum}배 · 실제 계좌·명목 구간 별도 확인</small></label>
        <label><span>보호 손절가</span><input type="number" min="0" step="any" value={stopPrice} onChange={(event) => setStopPrice(event.target.value)} placeholder="필수" /></label>
        <label><span>예상 펀딩 횟수</span><input type="number" min="0" max="90" value={fundingIntervals} onChange={(event) => setFundingIntervals(event.target.value)} /></label>
      </div>
      <div className="operator-actions">
        <ActionButton className="secondary-button" disabled={busy} label={busy ? "조회·계산 중" : "현재값으로 계산"} onClick={calculateRisk} status={busy ? "pending" : undefined} />
        {message && <span className="inline-state">{message}</span>}
      </div>
      {result && (
        <>
          <div className="futures-risk-metrics">
            <div><span>기준 가격</span><strong>{displayNumber(result.market?.mark_price, 6)}</strong></div>
            <div><span>초기 증거금</span><strong>{displayNumber(estimate.initial_margin_usdt, 4)} USDT</strong></div>
            <div><span>추정 청산가</span><strong>{estimate.liquidation_price == null ? "CROSS 산출 불가" : displayNumber(estimate.liquidation_price, 6)}</strong></div>
            <div><span>청산 여유</span><strong>{estimate.liquidation_buffer_pct == null ? "-" : `${displayNumber(estimate.liquidation_buffer_pct)}%`}</strong></div>
            <div><span>왕복 수수료</span><strong>{displayNumber(estimate.round_trip_fee_usdt, 6)} USDT</strong></div>
            <div><span>예상 펀딩 비용</span><strong>{displayNumber(estimate.estimated_funding_cost_usdt, 6)} USDT</strong></div>
            <div><span>손절 예상 손실</span><strong>{displayNumber(estimate.estimated_loss_at_stop_usdt, 6)} USDT</strong></div>
            <div><span>계좌 위험률</span><strong>{displayNumber(estimate.risk_pct_of_equity, 3)}%</strong></div>
          </div>
          {blockers.length > 0 && (
            <div className="futures-risk-blockers">
              {blockers.map((blocker) => (
                <div {...semanticSurfaceProps("danger", "futures-risk-blocker")} key={blocker}>
                  <ShieldAlert size={14} />
                  <span>{FUTURES_RISK_BLOCKER_LABELS[blocker] || blocker}</span>
                </div>
              ))}
            </div>
          )}
          <p className="futures-risk-disclaimer">{result.disclaimer}</p>
        </>
      )}
    </section>
  );
}

const FUTURES_SETTINGS_BLOCKER_LABELS = {
  "account-cannot-trade": "선물 계정 거래 권한을 확인할 수 없습니다.",
  "positions-present": "열린 선물 포지션이 있어 계정 설정 변경을 차단했습니다.",
  "open-orders-present": "미체결 선물 주문이 있어 계정 설정 변경을 차단했습니다.",
  "margin-type-unknown": "현재 마진 방식을 확인할 수 없습니다.",
  "leverage-unknown": "현재 레버리지를 확인할 수 없습니다.",
  "symbol-invalid": "유효한 USD-M 선물 종목을 입력하세요.",
  "only-isolated-supported": "안전 설정에서는 격리 증거금만 지원합니다.",
  "leverage-integer-required": "레버리지는 양의 정수로 입력하세요.",
  "leverage-exceeds-symbol-bracket": "선택한 배율이 현재 종목·계좌의 거래소 한도를 초과합니다.",
  "observation-failed": "Binance 실계좌 설정 조회에 실패했습니다.",
};

function futuresDeploymentSymbol(value) {
  const normalized = String(value || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
  return /^[A-Z0-9]{3,18}USDT$/.test(normalized) ? normalized : "";
}

function FuturesSettingsPanel({ snapshot = EMPTY_FUTURES_PANEL_SNAPSHOT, selectedSymbol = "" }) {
  const [view, setView] = useState(snapshot || {});
  const [symbol, setSymbol] = useState(() => futuresDeploymentSymbol(selectedSymbol) || "ETHUSDT");
  const [leverage, setLeverage] = useState(1);
  const [authorizationToken, setAuthorizationToken] = useState("");
  const [busy, setBusy] = useState("");
  const [message, setMessage] = useState("");
  const current = view?.status ? view : snapshot || {};
  const preview = current.preview || {};
  const blockers = Array.isArray(preview.blockers) ? preview.blockers : [];
  const canApply = current.status === "READY" && Boolean(authorizationToken);

  useEffect(() => {
    if (!snapshot || typeof snapshot !== "object") return;
    if (!view?.status || snapshot.status === "APPLIED" || snapshot.status === "FAILED") {
      setView(snapshot);
    }
  }, [snapshot, view?.status]);

  useEffect(() => {
    const next = futuresDeploymentSymbol(selectedSymbol);
    if (!next || next === symbol) return;
    setSymbol(next);
    setAuthorizationToken("");
  }, [selectedSymbol, symbol]);

  async function previewSettings() {
    setBusy("preview");
    setMessage("");
    setAuthorizationToken("");
    try {
      const response = await previewBinanceFuturesSettings(
        symbol,
        "ISOLATED",
        Number(leverage),
      );
      setView(response.settings || {});
      setAuthorizationToken(response.authorization?.confirmation_token || "");
      setMessage(response.reason || "");
    } catch (error) {
      setMessage(error?.message || "선물 설정 사전점검에 실패했습니다.");
    } finally {
      setBusy("");
    }
  }

  async function applySettings() {
    if (!authorizationToken) return;
    const confirmed = window.confirm(
      `${symbol}의 마진 방식을 ISOLATED, 레버리지를 ${leverage}x로 변경합니다.\n\n`
      + "레버리지 배수는 손실 위험률(%)이 아닙니다. 이 작업은 주문을 만들지 않지만 "
      + "향후 주문의 증거금·청산 위험을 바꿉니다.\n\n계속하시겠습니까?",
    );
    if (!confirmed) return;
    setBusy("apply");
    setMessage("");
    try {
      const response = await applyBinanceFuturesSettings(
        authorizationToken,
        true,
      );
      setAuthorizationToken("");
      setView(response.settings || {});
      setMessage(response.reason || "");
    } catch (error) {
      setAuthorizationToken("");
      setMessage(error?.message || "선물 설정 적용에 실패했습니다.");
    } finally {
      setBusy("");
    }
  }

  const statusTone = (
    current.status === "APPLIED" || current.status === "CONFIGURED"
      ? "success"
      : current.status === "FAILED" || current.status === "BLOCKED"
        ? "danger"
        : current.status === "READY" || current.status === "APPLYING"
          ? "warning"
          : "info"
  );

  return (
    <section className="panel futures-settings-panel">
      <PanelHeader
        title="Binance USD-M 종목별 증거금 설정"
        suffix={<StatusPill tone={statusTone}>{current.status || "IDLE"}</StatusPill>}
      />
      <div className="futures-settings-controls">
        <label>
          <span>종목</span>
          <input
            value={symbol}
            onChange={(event) => {
              setSymbol(event.target.value.toUpperCase().replace(/[^A-Z0-9]/g, ""));
              setAuthorizationToken("");
            }}
            maxLength={20}
          />
        </label>
        <label>
          <span>마진 방식</span>
          <select value="ISOLATED" disabled>
            <option value="ISOLATED">격리</option>
          </select>
        </label>
        <label>
          <span>변경할 레버리지</span>
          <input type="number" min="1" max={Number.MAX_SAFE_INTEGER} step="1" value={leverage}
            onChange={(event) => { setLeverage(event.target.value); setAuthorizationToken(""); }} />
          <small>정수 입력 · 현재 종목·계좌의 실제 허용 상한을 사전점검과 적용 직전에 다시 확인합니다.</small>
        </label>
      </div>
      <div className="futures-settings-explainer">
        <strong>레버리지 {leverage}x</strong>
        <span>
          10 USDT 증거금 기준 최대 명목 노출은 약 {10 * Number(leverage)} USDT입니다.
          거래당 위험률은 손절 거리와 주문 크기로 별도 제한해야 합니다. 특정 배율 프리셋 없이 정수를 입력하며, 실제 종목·계좌가 허용하는 배율만 적용합니다. 계좌 설정과 실주문 승인은 별개이며, 주문은 실제 종목·명목 구간의 허용 배율과 보호 조건을 다시 검사합니다. 설정 변경은 포지션과 미체결 주문이 없을 때 별도 동의 후 한 번만 실행합니다.
        </span>
      </div>
      {preview.symbol && (
        <div className="futures-fill-soak-observation">
          <span>현재 <strong>{preview.margin_type || "-"} · {preview.leverage ?? "-"}x</strong></span>
          {preview.symbol_leverage_limit && <span>거래소 허용 <strong>1~{preview.symbol_leverage_limit}x</strong></span>}
          <span>목표 <strong>{preview.target_margin_type || "ISOLATED"} · {preview.target_leverage ?? leverage}x</strong></span>
          <span>가용 <strong>{preview.available_usdt ?? "-"} USDT</strong></span>
          <span>포지션/미체결 <strong>{preview.position_count ?? 0}/{preview.open_order_count ?? 0}</strong></span>
        </div>
      )}
      {blockers.length > 0 && (
        <div className="futures-fill-soak-blockers" role="status">
          {blockers.map((blocker) => (
            <div {...semanticSurfaceProps("danger", "futures-fill-soak-blocker")} key={blocker}>
              <ShieldAlert size={15} />
              <span>{FUTURES_SETTINGS_BLOCKER_LABELS[blocker] || blocker}</span>
            </div>
          ))}
        </div>
      )}
      <div className="operator-actions">
        <ActionButton
          className="secondary-button"
          disabled={Boolean(busy)}
          label={busy === "preview" ? "점검 중" : "현재값·안전조건 점검"}
          onClick={previewSettings}
          status={busy === "preview" ? "pending" : undefined}
        />
        <ActionButton
          className="danger-button"
          disabled={!canApply || Boolean(busy)}
          label={busy === "apply" ? "적용 중" : "확인 후 설정 적용"}
          onClick={applySettings}
          status={busy === "apply" ? "pending" : undefined}
        />
        {message && <span className="inline-state">{message}</span>}
      </div>
    </section>
  );
}

function FuturesFillSoakPanel({ snapshot = EMPTY_FUTURES_PANEL_SNAPSHOT, selectedSymbol = "" }) {
  const [view, setView] = useState(snapshot || {});
  const [authorizationToken, setAuthorizationToken] = useState("");
  const [busy, setBusy] = useState("");
  const [message, setMessage] = useState("");
  const current = view?.session_id ? view : snapshot || {};
  const preview = current.preview || {};
  const blockers = Array.isArray(preview.blockers) ? preview.blockers : [];
  const active = current.active === true;
  const ready = current.status === "READY" && Boolean(authorizationToken);
  const finalReport = current.final_report || current.latest_durable_report || {};
  const soakSymbol = futuresDeploymentSymbol(selectedSymbol) || futuresDeploymentSymbol(current.symbol) || "ETHUSDT";

  useEffect(() => {
    if (!snapshot || typeof snapshot !== "object") return;
    if (
      snapshot.active
      || snapshot.status === "PASS"
      || snapshot.status === "FAIL"
      || !view?.session_id
      || snapshot.session_id === view.session_id
    ) {
      setView(snapshot);
    }
  }, [snapshot, view?.session_id]);

  async function previewSession() {
    setBusy("preview");
    setMessage("");
    try {
      const response = await previewBinanceFuturesFillSoak(soakSymbol);
      setView(response.fill_soak || {});
      setAuthorizationToken(response.authorization?.confirmation_token || "");
      setMessage(response.reason || "");
    } catch (error) {
      setMessage(error?.message || "사전점검 요청에 실패했습니다.");
    } finally {
      setBusy("");
    }
  }

  async function startSession() {
    if (!authorizationToken) return;
    setBusy("start");
    setMessage("");
    try {
      const response = await startBinanceFuturesFillSoak(
        authorizationToken,
        true,
        { symbol: soakSymbol },
      );
      setAuthorizationToken("");
      setView(response.fill_soak || {});
      setMessage(response.reason || "");
    } catch (error) {
      setAuthorizationToken("");
      setMessage(error?.message || "실체결 soak 시작에 실패했습니다.");
    } finally {
      setBusy("");
    }
  }

  async function stopSession() {
    if (!window.confirm("신규 주문을 중단하고 세션 소유 포지션의 안전 평탄화를 요청하시겠습니까?")) return;
    setBusy("stop");
    setMessage("");
    try {
      const response = await stopBinanceFuturesFillSoak();
      setView(response.fill_soak || {});
      setMessage(response.reason || "");
    } catch (error) {
      setMessage(error?.message || "안전 중단 요청에 실패했습니다.");
    } finally {
      setBusy("");
    }
  }

  const statusTone = (
    current.status === "PASS"
      ? "success"
      : current.status === "FAIL" || current.status === "BLOCKED"
        ? "danger"
        : active || current.status === "READY"
          ? "warning"
          : "info"
  );

  return (
    <section className="panel futures-fill-soak-panel">
      <PanelHeader
        title="Binance USD-M 실체결 장시간 점검"
        suffix={<StatusPill tone={statusTone}>{current.status || "IDLE"}</StatusPill>}
      />
      <MetricGrid columns={4}>
        <MetricCard label="검증 종목" value={current.symbol || soakSymbol} detail="양방향 포지션 · 격리 증거금 · 1배" />
        <MetricCard label="실체결 목표" value="왕복 3회" detail="진입·청산 총 6 FILLED" />
        <MetricCard label="주문·자본 상한" value="5~10 USDT" detail="최초 가용 USDT 100% 이내" />
        <MetricCard label="손실·시간" value="10% · 5시간" detail="손실 즉시 중단 · 최종 flat" />
      </MetricGrid>
      {preview.minimum_order && (
        <div className="futures-fill-soak-observation">
          <span>가용 <strong>{preview.available_usdt ?? "-"} USDT</strong></span>
          <span>예상 주문 <strong>{preview.minimum_order.estimated_notional_usdt ?? "-"} USDT</strong></span>
          <span>마진 <strong>{preview.margin_type || "-"} · {preview.leverage ?? "-"}x</strong></span>
          <span>포지션/미체결 <strong>{preview.positions?.length ?? 0}/{preview.open_orders?.length ?? 0}</strong></span>
        </div>
      )}
      {blockers.length > 0 && (
        <div className="futures-fill-soak-blockers" role="status">
          {blockers.map((blocker) => (
            <div {...semanticSurfaceProps("danger", "futures-fill-soak-blocker")} key={blocker}>
              <ShieldAlert size={15} />
              <span>{FUTURES_FILL_SOAK_BLOCKER_LABELS[blocker] || blocker}</span>
            </div>
          ))}
        </div>
      )}
      {finalReport?.session_id && (
        <div {...semanticSurfaceProps(finalReport.status === "PASS" ? "success" : "danger", "futures-fill-soak-final")}>
          <strong>{finalReport.status}</strong>
          <span>체결 {finalReport.fill_count ?? 0} · 왕복 {finalReport.round_trips_completed ?? 0} · 포지션 잔량 0 {finalReport.flat === true ? "확인" : "미확인"}</span>
          {finalReport.report_path && <small>{finalReport.report_path}</small>}
        </div>
      )}
      <div className="operator-actions">
        <ActionButton
          className="secondary-button"
          disabled={Boolean(busy) || active}
          label={busy === "preview" ? "점검 중" : "읽기 전용 사전점검"}
          onClick={previewSession}
          status={busy === "preview" ? "pending" : undefined}
        />
        <ActionButton
          className="danger-button"
          disabled={!ready || Boolean(busy) || active}
          label={busy === "start" ? "시작 중" : "확인 후 실체결 시작"}
          onClick={startSession}
          status={busy === "start" ? "pending" : undefined}
        />
        <ActionButton
          className="secondary-button"
          disabled={!active || Boolean(busy)}
          label={busy === "stop" ? "중단 중" : "안전 중단"}
          onClick={stopSession}
          status={busy === "stop" ? "pending" : undefined}
        />
        {message && <span className="inline-state">{message}</span>}
      </div>
    </section>
  );
}

function OperationalSafeguardsPanel({ snapshot = {}, showSharedOrderHalt = false, ...legacyControls }) {
  const view = ordinarySafetyPresentation(snapshot);
  return <section className="panel operational-safeguards-panel">
    <PanelHeader title="실행 확인 · 일반 운용 안전 상태" />
    <div className="status-list">{view.rows.map(row => <StatusRow key={row.label} label={row.label} status={row.status} detail={row.detail} />)}</div>
    {showSharedOrderHalt && <SharedOrderHaltControls />}
    <CompactDisclosure title="일반 운용 호환 제어 · 고급" description="주문 연결 시험과 별개입니다. 일반 운용의 단계 승인·기존 운영 경로가 실제로 사용하는 제어를 보존합니다. 시세 오류를 이곳의 토글로 해결하지 마세요.">
      <LegacyOperationalSafeguardsControls {...legacyControls} apiConnected={snapshot.api_connected === true}
        dryRun={snapshot.dry_run} newEntriesBlocked={snapshot.new_entries_blocked} killSwitch={snapshot.kill_switch} operatorConfirmed={snapshot.operator_confirmed} />
    </CompactDisclosure>
  </section>;
}

function LegacyOperationalSafeguardsControls({ apiConnected, dryRun, newEntriesBlocked, killSwitch, operatorConfirmed, onConfirm, onDryRun, onEntryBlock, onTestIntent }) {
  return (
    <section className="panel operational-safeguards-panel">
      <PanelHeader title="일반 운용 호환 제어" />
      <p className="diagnostic-explanation">시험 주문 요청은 Dry Run 해제 상태에서는 실제 주문을 전송할 수 있습니다. 시세 확인용 버튼이 아닙니다.</p>
      <div className="operator-actions">
        <ActionButton
          active={operatorConfirmed}
          className="secondary-button"
          disabled={!apiConnected}
          icon={<BadgeCheck size={16} />}
          label="일반 운용 승인 확인"
          onClick={onConfirm}
          status={operatorConfirmed ? "success" : undefined}
        />
        <ActionButton
          className={`secondary-button ${dryRun ? "safe-active" : "danger-active"}`}
          disabled={!apiConnected}
          icon={<ShieldCheck size={16} />}
          label="주문 전송 없이 점검"
          onClick={onDryRun}
          status={apiConnected ? (dryRun ? "success" : "error") : undefined}
        />
        <ActionButton
          active={newEntriesBlocked}
          className="secondary-button"
          disabled={!apiConnected}
          icon={<ShieldCheck size={16} />}
          label="일반 운용 신규 주문 보류"
          onClick={onEntryBlock}
          status={apiConnected && newEntriesBlocked ? "success" : undefined}
        />
        <ActionButton
          className="primary-button"
          disabled={!apiConnected}
          icon={<TerminalSquare size={16} />}
          label="일반 운용 시험 주문 요청"
          onClick={onTestIntent}
          pendingLabel="확인 중"
          variant="primary"
        />
        <span className={`inline-state ${apiConnected ? (killSwitch ? "danger" : "success") : "warning"}`}>
          {apiConnected ? (killSwitch ? "긴급 차단 켜짐" : "긴급 차단 꺼짐") : "긴급 차단 확인 불가"}
        </span>
      </div>
    </section>
  );
}

function PreTradeDoctorPanel({ snapshot, selectedDeploymentId, onNavigate, onReconcile, onPreflight, onWatchdog, progress, onProgress }) {
  const running = progress?.running === true;
  const hasRun = progress?.running === false && progress.scopeId === selectedDeploymentId;
  const failed = hasRun ? progress.failed : [];
  const [selectedDoctorId, setSelectedDoctorId] = useState(null);
  const doctorInFlight = useRef(false);
  const items = running ? [] : buildDoctorItems(snapshot, selectedDeploymentId);
  const categorySummary = doctorCategorySummary(items);
  const problemCount = items.filter((item) => item.tone !== "success").length;
  const failCount = items.filter((item) => item.tone === "danger").length;
  const visibleItems = items.filter((item) => item.tone !== "success");
  const selectedItem = visibleItems.find((item) => item.id === selectedDoctorId) ?? visibleItems[0] ?? null;

  async function runDoctor() {
    if (running || doctorInFlight.current) return;
    doctorInFlight.current = true;
    try {
      await runDoctorChecks([onReconcile, onWatchdog, onPreflight], state => onProgress({ ...state, scopeId: selectedDeploymentId }));
    } finally {
      doctorInFlight.current = false;
    }
  }

  return (
    <section className="panel doctor-panel">
      <PanelHeader title="실거래 시작 점검" />
      <div className="doctor-hero">
        <div className="doctor-hero-copy">
          <strong role="status">{running ? "새 점검 진행 중" : failed.length ? "일부 점검 응답 확인 필요" : hasRun ? categorySummary.label : "일반 운용 점검 대기"}</strong>
          <p>{running ? DOCTOR_CHECK_LABELS[progress.step] : failed.length ? failed.join(", ") : hasRun ? categorySummary.detail : "주문 연결 시험은 별도 탭에서 준비"}</p>
        </div>
        <ActionButton
          className="primary-button doctor-run-button"
          disabled={running || snapshot.api_connected === false}
          icon={<Play size={16} />}
          label="점검 실행"
          onClick={runDoctor}
          pending={running}
          pendingLabel="점검 중"
          status={running ? "pending" : hasRun ? (failed.length || failCount ? "error" : problemCount ? undefined : "success") : undefined}
          variant="primary"
        />
      </div>
      {!running && (visibleItems.length ? (
        <div className="live-diagnostic-table-wrap doctor-check-table-wrap" role="region" aria-label="시작 점검 항목 목록" tabIndex={0}>
          <table className="live-diagnostic-table" aria-label="실거래 시작 점검 항목">
            <thead><tr><th scope="col">점검 항목</th><th scope="col" className="live-diagnostic-status">상태</th><th scope="col">확인 결과</th></tr></thead>
            <tbody>{visibleItems.map((item) => {
              const selected = selectedItem?.id === item.id;
              return (
                <tr className={selected ? "is-selected" : undefined} key={item.id}>
                  <th scope="row"><button
                    className="doctor-category-button"
                    type="button"
                    aria-controls="pretrade-doctor-detail"
                    aria-pressed={selected}
                    onClick={() => setSelectedDoctorId(item.id)}
                  >{item.title}</button></th>
                  <td className="live-diagnostic-status"><StatusPill tone={item.tone}>{item.status}</StatusPill></td>
                  <td><span className="doctor-check-summary" title={item.detail}>{item.detail}</span></td>
                </tr>
              );
            })}</tbody>
          </table>
        </div>
      ) : <EmptyRow text="현재 표시할 차단·주의 항목이 없습니다." />)}
      {!running && selectedItem && (
        <section className="doctor-detail-panel" id="pretrade-doctor-detail" aria-labelledby="pretrade-doctor-detail-title">
          <div className="doctor-detail-head">
            <h3 id="pretrade-doctor-detail-title">{selectedItem.title} 상세</h3>
            <button className="mini-button" type="button" onClick={() => onNavigate(selectedItem.targetNav)}>
              관련 탭 열기
            </button>
          </div>
          <details className="doctor-history-record"><summary>선택한 점검 근거</summary>
          <p>{selectedItem.detail}</p>
          <div className="live-diagnostic-table-wrap">
            <table className="live-diagnostic-table" aria-label="선택한 점검 상세">
              <thead><tr><th scope="col">항목</th><th scope="col" className="live-diagnostic-status">상태</th><th scope="col">확인 결과</th></tr></thead>
              <tbody>{selectedItem.details.map((detail, index) => (
                <tr key={`${selectedItem.id}-${detail.label}-${index}`}>
                  <th scope="row">{detail.label}</th>
                  <td className="live-diagnostic-status"><StatusPill tone={detail.tone}>{detail.status}</StatusPill></td>
                  <td>{detail.value}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          </details>
        </section>
      )}
    </section>
  );
}

function detailTone(status) {
  return statusTone(status === true ? "pass" : status === false ? "fail" : status);
}

function makeDetail(label, value, status = "neutral") {
  return {
    label,
    value: String(value ?? "-"),
    tone: detailTone(status),
    status: status === "pass" || status === true ? "통과" : status === "warn" ? "주의" : status === "fail" || status === false ? "조치" : "확인",
  };
}

function buildDoctorItems(snapshot = {}, selectedDeploymentId = "", now = Date.now()) {
  if (snapshot.api_connected !== true) {
    const disconnectedItems = [
      ["API / 브로커 연결", "Python API 연결이 필요합니다.", "settings"],
      ["운영 체크리스트", "API 연결 후 현재 체크 상태를 확인합니다.", "risk"],
      ["리스크 한도", "API 연결 후 현재 리스크 한도를 확인합니다.", "risk"],
      ["전략 실행 계약", "API 연결 후 원본·플러그인·계좌 연결을 확인합니다.", "gate"],
      ["포지션·계좌 대조", "API 연결 후 브로커 대조 상태를 확인합니다.", "accounts"],
      ["Live Watchdog", "API 연결 후 Watchdog 상태를 확인합니다.", "automation"],
      ["최종 시작 점검", "API 연결 후 실행하세요.", "overview"],
    ];
    return disconnectedItems.map(([title, detail, targetNav], index) => ({
      id: `doctor-disconnected-${index + 1}`,
      index: index + 1,
      title,
      detail,
      tone: index === 0 ? "danger" : "warning",
      status: index === 0 ? "연결 필요" : "확인 불가",
      targetNav,
      details: [makeDetail("API 연결", detail, index === 0 ? "fail" : "warn")],
    }));
  }
  const brokerDiagnostics = snapshot.broker_diagnostics ?? [];
  const missingBrokerEnvCount =
    brokerDiagnostics.reduce((count, broker) => count + (broker.env ?? []).filter((item) => !item.present).length, 0) ||
    (snapshot.brokers ?? []).reduce((count, broker) => count + (broker.missing_env?.length ?? 0), 0);
  const brokerConnectionErrors = (snapshot.reconciliation?.errors ?? []).filter(error => !["positions", "position", "execution-events", "executions"].includes(error.scope));
  const configuredBrokerCount = (snapshot.brokers ?? []).filter((broker) => !(broker.missing_env?.length)).length;
  const observedBrokerCount = (snapshot.brokers ?? []).filter(broker => brokerAccountObservation(snapshot, broker.broker_id, now).status === "pass").length;
  const allBrokersObserved = configuredBrokerCount > 0 && observedBrokerCount === configuredBrokerCount;
  const missingChecklist = (snapshot.checklist ?? []).filter((item) => item.required && !item.checked);
  const riskKnown = (snapshot.risk_checks ?? []).length > 0
    && snapshot.risk_checks.every((check) => ["pass", "warn", "fail", "na"].includes(check.status));
  const selectedStrategies = (snapshot.strategies ?? []).filter(strategy => String(strategy.deployment_id || strategy.deploymentId || strategy.strategy_id || "") === String(selectedDeploymentId || ""));
  const strategiesKnown = Boolean(selectedDeploymentId) && selectedStrategies.length === 1
    && selectedStrategies.every((strategy) => typeof strategy.live_allowed === "boolean");
  const riskFailures = (snapshot.risk_checks ?? []).filter((check) => check.status === "fail");
  const riskWarnings = (snapshot.risk_checks ?? []).filter((check) => check.status === "warn");
  const reconciliation = snapshot.reconciliation?.summary ?? {};
  const reconciliationEvidence = recordedReconciliation(snapshot);
  const checklistKnown = (snapshot.checklist ?? []).length > 0;
  const governance = snapshot.live_governance ?? {};
  const latestPreflight = governance.latestPreflight || governance.latest_preflight || {};
  const validity = governance.preflightValidity || governance.preflight_validity || {};
  const selectedId = String(selectedDeploymentId || "").trim();
  const preflightId = String(latestPreflight.deploymentId || latestPreflight.deployment_id || "").trim();
  const expiresAt = Date.parse(latestPreflight.expiresAt || latestPreflight.expires_at || "");
  const preflightVerified = (snapshot.final_preflight ?? []).length > 0
    && snapshot.final_preflight.every((check) => ["pass", "warn", "fail", "na"].includes(check.status))
    && validity.valid === true
    && String(latestPreflight.status || latestPreflight.result || "").toUpperCase() === "PASS"
    && deploymentContextMatchesPreflight(selectedId, governance)
    && preflightId === selectedId
    && Number.isFinite(expiresAt) && expiresAt > now;
  const finalFailures = (snapshot.final_preflight ?? []).filter((check) => check.status === "fail");
  const finalWarnings = (snapshot.final_preflight ?? []).filter((check) => check.status === "warn");
  const strategyBlocked = selectedStrategies.filter((strategy) => !strategy.live_allowed);
  const apiDetails = [
    ...(snapshot.brokers ?? []).map((broker) =>
      makeDetail(
        broker.name,
        broker.missing_env?.length
          ? `환경 변수 ${broker.missing_env.length}개 누락 · ${broker.missing_env.join(", ")}`
          : brokerAccountObservation(snapshot, broker.broker_id, now).detail,
        broker.missing_env?.length ? "fail" : brokerAccountObservation(snapshot, broker.broker_id, now).status,
      ),
    ),
    ...brokerConnectionErrors.map((error) => makeDetail(`${error.broker_id ?? "브로커"} 계좌 조회`, error.detail ?? "계좌 조회 오류가 발생했습니다.", "fail")),
  ];
  const checklistDetails = (snapshot.checklist ?? []).map((item) => makeDetail(item.label, item.detail, item.checked ? "pass" : item.required ? "fail" : "warn"));
  const riskDetails = (snapshot.risk_checks ?? []).map((check) => makeDetail(check.label, `${check.detail} · ${check.value}`, riskKnown || check.status === "fail" ? check.status : "warn"));
  const strategyDetails = selectedStrategies.map((strategy) =>
    makeDetail(strategy.name, `${strategy.symbol} · ${strategy.block_reason || strategy.lifecycle_status}`, strategy.live_allowed ? "pass" : "warn"),
  );
  const reconciliationDetails = [
    makeDetail("대조 상태", `${reconciliation.status_label ?? reconciliation.status ?? "-"} · 마지막 대조 ${reconciliation.last_run ?? "-"}`, reconciliationEvidence.blocked ? "fail" : reconciliationEvidence.verified ? "pass" : "warn"),
    makeDetail("포지션", `${reconciliation.position_count ?? "미확인"}개 · 불일치 ${reconciliation.mismatch_count ?? "미확인"}개`, reconciliation.mismatch_count > 0 ? "fail" : reconciliationEvidence.verified ? "pass" : "warn"),
    makeDetail("계좌", `${reconciliation.account_count ?? "미확인"}개 · API 필요 ${reconciliation.api_required_count ?? "미확인"}건`, reconciliationEvidence.verified ? "pass" : "warn"),
    ...(snapshot.positions ?? []).map((position) => makeDetail(position.symbol, `${position.broker_name} · ${position.status_label} · ${position.detail}`, position.status)),
    ...(snapshot.accounts ?? []).map((account) => makeDetail(account.account, `${account.broker_name} · ${account.currency} · ${account.detail}`, account.status)),
  ];
  const watchdog = snapshot.watchdog ?? {};
  const watchdogKnown = Number.isFinite(Date.parse(watchdog.last_run || ""))
    && (watchdog.checks ?? []).length > 0
    && ["pass", "warn", "fail", "na"].includes(watchdog.status)
    && ["critical_count", "warning_count", "trip_count"].every((key) => (
      Number.isSafeInteger(watchdog[key]) && watchdog[key] >= 0
    ))
    && watchdog.checks.every((check) => ["pass", "warn", "fail", "na"].includes(check.status));
  const watchdogFailed = watchdog.critical_count > 0 || watchdog.status === "fail"
    || (watchdog.checks ?? []).some((check) => check.status === "fail");
  const watchdogWarning = watchdog.warning_count > 0 || watchdog.status === "warn"
    || (watchdog.checks ?? []).some((check) => check.status === "warn");
  const watchdogDetails = [
    makeDetail("Watchdog 상태", `${watchdog.status_label ?? watchdog.status ?? "미확인"} · 마지막 점검 ${watchdog.last_run ?? "-"}`, watchdogFailed ? "fail" : watchdogKnown ? watchdog.status : "warn"),
    makeDetail("Fail-closed", `${watchdog.trip_count ?? "미확인"}회 · 마지막 ${watchdog.last_trip ?? "-"}`, watchdogKnown && watchdog.trip_count === 0 ? "pass" : "warn"),
    ...(watchdog.checks ?? []).map((check) => makeDetail(check.label, `${check.detail} · ${check.value}`, watchdogKnown || check.status === "fail" ? check.status : "warn")),
  ];
  const finalDetails = [
    ...(snapshot.final_preflight ?? []).map((check) => makeDetail(check.label, check.detail, preflightVerified || check.status === "fail" ? check.status : "warn")),
    ...((snapshot.launch_report?.hard_stops ?? []).map((item) => makeDetail(`Hard stop · ${item.label}`, item.detail, "fail"))),
    ...((snapshot.launch_report?.warnings ?? []).map((item) => makeDetail(`Warning · ${item.label}`, item.detail, "warn"))),
    ...((snapshot.operation_report?.next_actions ?? []).map((action) => makeDetail("다음 조치", action, "warn"))),
  ];

  return [
    {
      id: "doctor-api",
      index: 1,
      title: "API / 브로커 연결",
      detail: missingBrokerEnvCount
        ? `API 환경 변수 ${missingBrokerEnvCount}개가 비어 있습니다.`
        : brokerConnectionErrors.length
          ? `브로커 계좌 조회 오류 ${brokerConnectionErrors.length}개를 확인하세요.`
          : `전체 연결 계좌: 인증정보 ${configuredBrokerCount}곳 · 최근 조회 성공 ${observedBrokerCount}곳. 계좌·잔고에서 개별 결과를 확인하세요.`,
      tone: missingBrokerEnvCount || brokerConnectionErrors.length ? "danger" : allBrokersObserved ? "success" : "warning",
      status: missingBrokerEnvCount || brokerConnectionErrors.length ? "조치" : allBrokersObserved ? "조회 성공" : "미확인",
      targetNav: "settings",
      details: apiDetails.length ? apiDetails : [makeDetail("API / 브로커", "API 연결 검사 결과를 확인하지 못했습니다.", "warn")],
    },
    {
      id: "doctor-checklist",
      index: 2,
      title: "운영 체크리스트",
      detail: !checklistKnown ? "운영 체크리스트를 확인하지 못했습니다." : missingChecklist.length ? `필수 확인 ${missingChecklist.length}개가 남아 있습니다. 한도·안전장치에서 확인하세요.` : "필수 운영 확인이 완료되었습니다.",
      tone: !checklistKnown ? "warning" : missingChecklist.length ? "danger" : "success",
      status: !checklistKnown ? "미확인" : missingChecklist.length ? "조치" : "통과",
      targetNav: "risk",
      details: checklistDetails.length ? checklistDetails : [makeDetail("운영 체크리스트", "운영 체크리스트를 확인하지 못했습니다.", "warn")],
    },
    {
      id: "doctor-risk",
      index: 3,
      title: "리스크 한도",
      detail: riskFailures.length ? `리스크 차단 ${riskFailures.length}개가 있습니다.` : !riskKnown ? "리스크 점검 결과를 확인하지 못했습니다." : riskWarnings.length ? `warning ${riskWarnings.length}개를 검토하세요.` : "손실/노출/슬리피지 규칙이 정상입니다.",
      tone: riskFailures.length ? "danger" : !riskKnown || riskWarnings.length ? "warning" : "success",
      status: riskFailures.length ? "차단" : !riskKnown ? "미확인" : riskWarnings.length ? "주의" : "통과",
      targetNav: "risk",
      details: riskDetails.length ? riskDetails : [makeDetail("리스크 한도", "리스크 점검 결과를 확인하지 못했습니다.", "warn")],
    },
    {
      id: "doctor-strategy",
      index: 4,
      title: "전략 실행 계약",
      detail: !strategiesKnown ? "검증할 전략과 실행 권한을 확인하지 못했습니다." : strategyBlocked.length ? "선택한 배포의 실거래 자격을 확인해야 합니다. 다른 저장 전략은 이 점검에 포함하지 않습니다." : "선택한 배포의 실거래 자격을 확인했습니다.",
      tone: !strategiesKnown || strategyBlocked.length ? "warning" : "success",
      status: !strategiesKnown ? "미확인" : strategyBlocked.length ? "검토" : "통과",
      targetNav: "gate",
      details: strategyDetails.length ? strategyDetails : [makeDetail("전략", "점검할 전략이 없습니다.", "warn")],
    },
    {
      id: "doctor-reconciliation",
      index: 5,
      title: "포지션·계좌 대조",
      detail: reconciliationEvidence.blocked ? "계좌 조회 오류 또는 원장 불일치를 확인하세요." : reconciliationEvidence.verified ? "기록된 계좌/포지션 대조 결과가 일치합니다. 실행 전 신선도를 다시 검사합니다." : "계좌 대조 미실행 또는 미확인입니다. 계좌·잔고에서 새로 조회하세요.",
      tone: reconciliationEvidence.blocked ? "danger" : reconciliationEvidence.verified ? "success" : "warning",
      status: reconciliationEvidence.blocked ? "조치" : reconciliationEvidence.verified ? "통과" : "미확인",
      targetNav: "accounts",
      details: reconciliationDetails,
    },
    {
      id: "doctor-watchdog",
      index: 6,
      title: "Live Watchdog",
      detail: watchdogFailed ? "Watchdog 차단 항목을 확인하세요." : !watchdogKnown ? "Watchdog 점검 이력과 결과를 확인하지 못했습니다." : watchdogWarning ? "Watchdog 주의 항목을 확인하세요." : watchdog.status === "na" ? "활성 운용이 없어 Watchdog 감시 항목이 적용되지 않습니다." : "Watchdog 감시 상태가 정상입니다.",
      tone: watchdogFailed ? "danger" : !watchdogKnown || watchdogWarning || watchdog.status === "na" ? "warning" : "success",
      status: watchdogFailed ? "차단" : !watchdogKnown ? "미확인" : watchdogWarning ? "주의" : watchdog.status === "na" ? "비활성" : "통과",
      targetNav: "automation",
      details: watchdogDetails,
    },
    {
      id: "doctor-final",
      index: 7,
      title: "최종 시작 점검",
      detail: finalFailures.length ? `hard stop ${finalFailures.length}개가 남아 있습니다.` : !preflightVerified ? "유효한 Preflight가 없습니다. 현재 배포를 선택한 뒤 새로 점검하세요." : finalWarnings.length ? `warning ${finalWarnings.length}개를 확인하세요.` : "현재 배포의 유효한 최종 점검 결과가 있습니다.",
      tone: finalFailures.length ? "danger" : !preflightVerified || finalWarnings.length ? "warning" : "success",
      status: finalFailures.length ? "차단" : !preflightVerified ? "미확인" : finalWarnings.length ? "주의" : "통과",
      targetNav: "overview",
      details: finalDetails.length ? finalDetails : [makeDetail("점검 기록", "현재 배포의 유효한 시작 점검 기록이 없습니다.", "warn")],
    },
  ];
}

function PageView({ selectedNav, onNavigate, snapshot, searchQuery, children }) {
  const pageRef = useRef(null);
  useLayoutEffect(() => {
    if (pageRef.current) pageRef.current.scrollTop = 0;
    const toolId = { "automation-batch": "live-operation-batch", "automation-toss": "live-operation-toss", risk: "live-operation-risk" }[selectedNav];
    if (!toolId) return undefined;
    const frame = window.requestAnimationFrame(() => document.getElementById(toolId)?.scrollIntoView({ block: "start" }));
    return () => window.cancelAnimationFrame(frame);
  }, [selectedNav]);

  const searchResults = useMemo(() => buildSearchResults(snapshot, searchQuery), [snapshot, searchQuery]);
  const navigationRoot = liveNavigationRoot(selectedNav);
  const isSettings = navigationRoot === "settings";
  const sectionTabs = liveSectionTabs(selectedNav);

  return (
    <section ref={pageRef} tabIndex={0} className={`page-view ${selectedNav}-view`} aria-labelledby="live-page-title">
      {sectionTabs.length > 0 ? <NestedTabs ariaLabel={`${pageProfiles[navigationRoot].title} 보기`} className="live-section-tabs ts-nested-tabs--single-row" variant={isSettings ? "cards" : "compact"} options={sectionTabs} value={selectedNav} onChange={onNavigate} /> : null}
      <SearchResultsPanel query={searchQuery} results={searchResults} onNavigate={onNavigate} />

      {children}
    </section>
  );
}

function SearchResultsPanel({ query, results, onNavigate }) {
  if (!normalizeSearchText(query)) return null;
  return (
    <section className="search-results-panel" data-testid="search-results" aria-label="검색 결과">
      <div className="search-results-head">
        <strong>검색 결과</strong>
        <span>{results.length}건</span>
      </div>
      <div className="search-result-list">
        {results.length === 0 ? (
          <div className="search-empty-row">
            <TerminalSquare size={15} />
            <span>검색 결과 없음</span>
          </div>
        ) : (
          results.map((item) => (
            <button className="search-result-row" type="button" key={item.id} onClick={() => onNavigate(item.targetNav)}>
              <StatusPill tone={item.tone}>{item.type}</StatusPill>
              <div>
                <strong>{item.label}</strong>
                <span>{item.detail}</span>
              </div>
              <em>{pageProfiles[item.targetNav]?.title ?? item.targetNav}</em>
            </button>
          ))
        )}
      </div>
    </section>
  );
}

const navGroups = [
  { id: "prepare", label: "실거래", itemIds: ["overview", "automation", "monitor"] },
  { id: "operate", label: "조회", itemIds: ["accounts", "orders", "progress", "incidents"] },
  { id: "manage", label: "관리", itemIds: ["settings"] },
];

function formatKeyValueMap(values = {}) {
  if (!values || !Object.keys(values).length) return "";
  return Object.entries(values)
    .map(([key, value]) => `${key}: ${typeof value === "object" ? JSON.stringify(value) : value}`)
    .join("\n");
}

function liveOperationFacts(strategy) {
  strategy ||= {};
  const context = strategyDeploymentContext(strategy);
  const binding = strategy.direct_execution?.binding ?? {};
  const permissions = strategy.permissions ?? {};
  const policy = binding.capitalPolicy ?? permissions.liveCapitalPolicy ?? {};
  const route = { kis: "한국투자증권", toss: "토스증권", binance: "Binance 현물", "binance-futures": "Binance 선물", upbit: "Upbit" }[context.brokerId.toLowerCase()]
    ?? context.brokerId;
  const masked = String(permissions.liveAccountAlias || "").match(/••••[0-9]{4}$/)?.[0];
  const account = masked || (context.accountId !== "미확인" ? "저장 계좌" : "계좌 미확인");
  const members = Array.isArray(binding.members) ? binding.members : Array.isArray(strategy.portfolio_gate?.members) ? strategy.portfolio_gate.members : [];
  const kind = context.portfolioId ? "포트폴리오" : "전략";
  const capital = policy.basis === "ACCOUNT_AVAILABLE_CASH" && typeof policy.percent === "number" && Number.isFinite(policy.percent)
    ? `가용 현금 ${policy.percent}%` : "자금 설정 미확인";
  return { context, route, account, kind, capital, members: Array.isArray(members) ? members : [] };
}

function LiveOperationTable({ options, snapshot, selectedId, batchSelection, onSelect }) {
  if (!options.length) return <EmptyRow text="표시할 운용이 없습니다. 저장 전략·포트폴리오를 추가하거나 검색 조건을 확인하세요." />;
  const known = ordinaryRuntimeKnown(snapshot);
  return <div className="live-operation-table-scroll" role="region" aria-label="운용 목록 표 스크롤" tabIndex={0}>
    <table className="live-operation-table" aria-label="내 운용">
      <thead><tr><th scope="col">묶음</th><th scope="col">운용</th><th scope="col">구성</th><th scope="col">거래 경로·계좌</th>
        <th scope="col">자금</th><th scope="col">준비</th><th scope="col">실행</th></tr></thead>
      <tbody>{options.map((option) => {
        const { id, strategy, reviewOnly } = option;
        const { context, route, account, kind, capital, members } = liveOperationFacts(strategy);
        const runtime = operationRuntimeForContext(runtimeRows(snapshot.continuous_runtime), context);
        const selected = id === selectedId;
        const valid = environmentStatus(snapshot, id).valid;
        const ready = reviewOnly ? `확인 필요 · ${liveDeploymentLifecycleLabel(strategy)}` : valid ? "시작 점검 유효" : "시작 점검 필요";
        const state = !known ? "미확인" : runtime?.running ? liveRuntimeModeLabel(runtime.mode) : "실행 없음";
        const batchEnabled = batchSelection?.canSelect(id) === true;
        return <tr key={id} className={selected ? "is-selected" : ""}>
          <td><input type="checkbox" aria-label={`${context.name} 묶음 선택`} checked={batchSelection?.ids.includes(id) === true}
            disabled={!batchEnabled} onChange={(event) => batchSelection.toggle(id, event.target.checked)} /></td>
          <th scope="row"><button type="button" className="text-button" aria-pressed={selected}
            onClick={() => onSelect(option)}>{context.name}</button><small>{kind}</small></th>
          <td>{context.symbol} · {context.timeframe}{members.length > 1 && <small>구성 전략 {members.length}개</small>}</td>
          <td>{route}<small>{account}</small></td>
          <td>{capital}</td>
          <td><StatusPill tone={valid && !reviewOnly ? "success" : "warning"}>{ready}</StatusPill></td>
          <td><StatusPill tone={known && runtime?.running ? "success" : "neutral"}>{state}</StatusPill></td>
        </tr>;
      })}</tbody>
    </table>
  </div>;
}

function formatPercentValue(value) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return "0.00";
  return (numeric * 100).toFixed(2);
}

function statusTone(status) {
  if (
    status === "pass" ||
    status === "connected" ||
    status === "open" ||
    status === "dry_run" ||
    status === "interface_ready" ||
    status === "ready"
  ) {
    return "success";
  }
  if (
    status === "warn" ||
    status === "watch" ||
    status === "adapter_required" ||
    status === "adapter_blocked" ||
    status === "blocked_stub" ||
    status === "api_required" ||
    status === "review_required"
  ) {
    return "warning";
  }
  if (
    status === "fail" ||
    status === "blocked" ||
    status === "missing_credentials" ||
    status === "risk_blocked" ||
    status === "retry_exhausted" ||
    status === "mismatch" ||
    status === "locked"
  ) {
    return "danger";
  }
  if (status === "canceled") return "neutral";
  return "neutral";
}

function AppearanceControlPanel({ appearance, updateAppearance, layoutMode, changeLayoutMode, resetWorkspaceLayout }) {
  const isLayoutEditing = layoutMode === "edit";

  return (
    <AppearanceSettingsSection
      className="appearance-panel"
      headerIcon={Palette}
      layoutEditIcon={Unlock}
      layoutEditing={isLayoutEditing}
      layoutEditingIcon={Lock}
      mode={appearance.theme}
      modeOptions={appearanceThemeOptions.map((option) => ({
        icon: option.icon,
        label: option.label,
        value: option.id,
      }))}
      onLayoutEditingChange={(editing) => changeLayoutMode(editing ? "edit" : "locked")}
      onModeChange={(theme) => updateAppearance({ theme })}
      onResetLayout={resetWorkspaceLayout}
      resetIcon={RefreshCw}
    />
  );
}

const { ProviderConnectionSettings, ProviderConnectionTabs, ConnectionField, ConnectionActions } = createProviderConnectionUI(React);
const liveProviderAccountFields = new Set(["KIS_ACCOUNT_NO", "KIS_ACCOUNT_PRODUCT_CODE"]);

function liveConnectionAccountSummary(snapshot, provider, changedAfter = 0, now = Date.now()) {
  const scopes = provider === "binance" ? ["binance", "binance-futures"] : [provider];
  const rows = (snapshot.accounts ?? []).filter(row => scopes.includes(row.broker_id));
  const verified = row => row.broker_id === "toss" ? row.account_identity_verified === true
    : Number.isFinite(row.broker_cash_value) || Number.isFinite(row.broker_equity_value);
  const receipt = row => row.lookup_status === "error" ? row.last_attempt_at || row.observed_at : row.observed_at;
  const currentRows = rows.filter(row => Date.parse(receipt(row) || "") > changedAfter);
  const currentVerified = currentRows.filter(verified);
  const fresh = currentVerified.filter(row => {
    const stamp = Date.parse(row.observed_at);
    return snapshot.api_connected === true && row.lookup_status === "success" && row.account_observation_fresh === true
      && now >= stamp && now - stamp <= Number(row.observation_max_age_seconds) * 1000;
  });
  const failed = currentRows.some(row => row.lookup_status === "error") || (!changedAfter && scopes.some(scope =>
    brokerAccountObservation(snapshot, scope, now).status === "fail"));
  const latest = candidates => candidates.map(receipt).sort((a, b) => Date.parse(b) - Date.parse(a))[0];
  const complete = fresh.length > 0 && fresh.length === rows.length
    && scopes.every(scope => fresh.some(row => row.broker_id === scope));
  if (complete && !failed) return { label: "계좌 조회됨", detail: "조회 범위는 계좌·잔고에서 확인할 수 있습니다.", tone: "success", checkedAt: latest(fresh) };
  if (fresh.length > 0) return { label: "일부 조회", detail: "확인되지 않은 계좌 조회 범위는 계좌·잔고에서 볼 수 있습니다.", tone: "warning", checkedAt: latest(fresh) };
  if (failed) return { label: "확인 실패", detail: "계좌·잔고에서 조회 오류를 확인하세요.", tone: "danger", checkedAt: latest(currentRows.filter(row => row.lookup_status === "error")) };
  const previous = currentVerified.filter(row => ["success", "stale"].includes(row.lookup_status));
  if (previous.length > 0) return { label: "마지막 조회값", detail: "최신 계좌 상태는 다시 조회하세요.", tone: "warning", checkedAt: latest(previous) };
  return { label: "저장됨", detail: "계좌 조회는 아직 확인되지 않았습니다.", tone: "neutral" };
}

function BrokerConnectionAssistant({ diagnostics = [], runtimeSnapshot = {}, onSave, onShowAccounts }) {
  const [settings, setSettings] = useState(null);
  const [settingsStatus, setSettingsStatus] = useState("loading");
  const [loadAttempt, setLoadAttempt] = useState(0);
  const [activeGroup, setActiveGroup] = useState("kis");
  const [draft, setDraft] = useState({});
  const [saving, setSaving] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [feedback, setFeedback] = useState(null);
  const [tossCheckBusy, setTossCheckBusy] = useState(false);
  const [tossCredentialRevision, setTossCredentialRevision] = useState(0);
  const [observationAfter, setObservationAfter] = useState({});
  const saveInFlight = useRef(false);

  function responseSettings(result) {
    const value = result?.settings;
    if (result?.ok !== true || !value || typeof value !== "object" || Array.isArray(value)
      || (value.envPath !== undefined && typeof value.envPath !== "string")
      || !Array.isArray(value.fields) || !value.fields.length
      || value.fields.some((field) => !field || typeof field !== "object"
        || typeof field.key !== "string" || !field.key.trim()
        || typeof field.group !== "string" || !field.group.trim()
        || typeof field.label !== "string" || !field.label.trim()
        || typeof field.detail !== "string"
        || !["secret", "text", "bool", "select"].includes(field.kind)
        || (isProvisionalKisFeeField(field) && (field.group !== "kis" || field.kind !== "text"
          || field.confirmationRequired !== true || field.estimateOnly !== true
          || field.status !== "PROVISIONAL_CONFIRMATION_REQUIRED" || field.rateUnit !== "PERCENT"
          || field.sourceClassification !== "PUBLIC_BASELINE_NOT_PERSONAL_AGREEMENT"
          || field.default !== ({ KIS_ESTIMATED_KRX_STOCK_FEE_PERCENT: "0.0140527", KIS_ESTIMATED_KRX_ETF_FEE_PERCENT: "0.0146527",
            KIS_ESTIMATED_NXT_STOCK_FEE_PERCENT: "0.0130527", KIS_ESTIMATED_US_FEE_PERCENT: "0.25" })[field.key]
          || ["accountFeeRateApproved", "actualPersonalFeeObserved", "actualFeeObserved", "quantityAuthorityGranted",
            "orderAuthorityGranted", "productionReady", "financialReady"].some((key) => field[key] !== false)
          || field.sourceUrl !== (field.key === "KIS_ESTIMATED_US_FEE_PERCENT"
            ? "https://www.truefriend.com/main/bond/research/_static/TF03ca050000.jsp"
            : "https://www.truefriend.com/main/customer/guide/_static/TF04ae010000.jsp?templet-bypass=true")
          || ["value", "default"].some((key) => typeof field[key] !== "string"
            || !/^(?:0|[1-9]\d{0,2})(?:\.\d{1,12})?$/.test(field[key]) || Number(field[key]) > 100)))
        || (field.confirmationRequired !== undefined && typeof field.confirmationRequired !== "boolean")
        || (field.estimateOnly !== undefined && typeof field.estimateOnly !== "boolean")
        || (field.kind === "select" && (!Array.isArray(field.options) || !field.options.length
          || field.options.some((option) => !option || typeof option !== "object" || Array.isArray(option)
            || typeof option.value !== "string" || !option.value.trim() || option.value !== option.value.trim()
            || typeof option.label !== "string" || !option.label.trim())
          || new Set(field.options.map((option) => option.value)).size !== field.options.length
          || new Set(field.options.map((option) => option.label.trim())).size !== field.options.length
          || ["value", "default"].some((key) => typeof field[key] !== "string"
            || !field.options.some((option) => option.value === field[key]))))
        || ["configured", "required"].some((key) => field[key] !== undefined && typeof field[key] !== "boolean")
        || ["value", "default"].some((key) => field[key] !== undefined && field[key] !== null
          && !["string", "number", "boolean"].includes(typeof field[key])))
      || new Set(value.fields.map((field) => field.key)).size !== value.fields.length
      || (value.groups !== undefined && (!Array.isArray(value.groups)
        || value.groups.some((group) => !group || typeof group.id !== "string"
          || !group.id.trim() || typeof group.label !== "string" || !group.label.trim())
        || new Set(value.groups.map((group) => group.id)).size !== value.groups.length))) {
      return null;
    }
    return value;
  }

  useEffect(() => {
    let cancelled = false;
    setSettings(null);
    setSettingsStatus("loading");
    setDraft({});
    setLoadError("");
    setFeedback(null);
    getEnvSettings()
      .then((result) => {
        if (cancelled) return;
        const loaded = responseSettings(result);
        if (!loaded) {
          setSettingsStatus("error");
          setLoadError("설정 응답을 확인하지 못했습니다. 설정을 다시 확인하세요.");
          return;
        }
        setSettings(loaded);
        setSettingsStatus("ready");
      })
      .catch((error) => {
        if (!cancelled) {
          setSettingsStatus("error");
          setLoadError(error instanceof Error ? error.message : "연결 설정을 읽지 못했습니다.");
        }
      });
    return () => {
      cancelled = true;
    };
  }, [loadAttempt]);

  useEffect(() => {
    if (!settings?.fields) return;
    setDraft((current) => {
      const next = { ...current };
      settings.fields.forEach((field) => {
        if (next[field.key] !== undefined) return;
        next[field.key] = field.kind === "secret" ? "" : field.value ?? field.default ?? "";
      });
      return next;
    });
  }, [settings]);

  const configuredGroups = settings?.groups ?? BROKER_CONNECTION_PROVIDERS;
  const groups = BROKER_CONNECTION_PROVIDERS.filter(group =>
    group.id === "toss" || configuredGroups.some(configured => configured.id === group.id));
  const fields = (settings?.fields ?? []).filter(field => field.group !== "live-lock");
  const defaultStockBroker = fields.find(field => field.key === "DEFAULT_STOCK_BROKER");
  const visibleFields = fields.filter(field => field.group === activeGroup
    && !["TOSS_ACCOUNT_SEQ", "DEFAULT_STOCK_BROKER"].includes(field.key));
  const authenticationFields = visibleFields.filter(field => field.kind === "secret" && field.key !== "KIS_HTS_ID"
    && !liveProviderAccountFields.has(field.key));
  const accountFields = visibleFields.filter(field => liveProviderAccountFields.has(field.key));
  const feeFields = visibleFields.filter(field => field.key.startsWith("SHORT_LIVE_KIS_"));
  const advancedFields = visibleFields.filter(field =>
    ![...authenticationFields, ...accountFields, ...feeFields].includes(field));
  const confirmationRequired = visibleFields.some(isProvisionalKisFeeField);
  const diagnostic = diagnostics.find(item => item.broker_id === activeGroup);
  const settingsReady = settingsStatus === "ready" && visibleFields.length > 0;
  const editsDisabled = !settingsReady || saving || tossCheckBusy;
  const allActionsBusy = saving || tossCheckBusy;
  const tossCredentials = authenticationFields.filter(field => ["TOSS_CLIENT_ID", "TOSS_CLIENT_SECRET"].includes(field.key));
  const tossCredentialsChanged = tossCredentials.some(field => fieldChanged(field));
  const tossAccountSaved = fields.some(field => field.key === "TOSS_ACCOUNT_SEQ" && field.configured === true);
  const tossCheckBlocker = !settingsReady ? "연결 설정을 확인한 뒤 계좌를 조회하세요."
    : tossCredentialsChanged ? "변경한 Client ID·Client Secret을 저장한 뒤 계좌를 조회하세요."
    : tossCredentials.length !== 2 || tossCredentials.some(field => field.configured !== true)
      ? "Client ID와 Client Secret을 먼저 저장하세요." : "";
  const dirtyCount = visibleFields.filter(fieldChanged).length;
  const requiredFields = [...authenticationFields, ...accountFields].filter(field => field.required);
  const scopeChanged = requiredFields.some(fieldChanged);
  const missingCredentials = requiredFields.some(field => field.kind === "secret" ? !field.configured : !String(field.value ?? field.default ?? "").trim());
  const accountSummary = settingsStatus === "loading" ? { label: "불러오는 중", tone: "neutral" }
    : settingsStatus === "error" ? { label: "확인 실패", tone: "danger" }
      : !visibleFields.length ? { label: "항목 없음", tone: "neutral" }
        : scopeChanged ? { label: "저장 전 변경", detail: "저장하면 계좌를 다시 확인할 수 있습니다.", tone: "warning" }
          : missingCredentials ? { label: "미설정", detail: "필수 인증정보를 입력하고 저장하세요.", tone: "warning" }
            : activeGroup === "toss" && !tossAccountSaved ? { label: "계좌 선택 필요", detail: "사용할 계좌를 선택하세요.", tone: "warning" }
              : liveConnectionAccountSummary(runtimeSnapshot, activeGroup, observationAfter[activeGroup]);

  function fieldChanged(field) {
    const value = draft[field.key];
    return field.kind === "secret" ? Boolean(String(value ?? "").trim())
      : String(value ?? field.value ?? field.default ?? "") !== String(field.value ?? field.default ?? "");
  }

  function updateDraft(key, value) {
    setDraft(current => ({ ...current, [key]: value }));
    setFeedback(null);
  }

  function resetDraft(scope, scopeFields) {
    setDraft(current => {
      const next = { ...current };
      scopeFields.forEach(field => {
        next[field.key] = field.kind === "secret" ? "" : field.value ?? field.default ?? "";
      });
      return next;
    });
    setFeedback({ scope, text: "저장 전 변경을 취소했습니다.", tone: "neutral" });
  }

  function recordKisCostConfirmationTime() {
    if (editsDisabled || saveInFlight.current) return;
    const now = new Date();
    const offsetMinutes = -now.getTimezoneOffset();
    const localTime = new Date(now.getTime() + offsetMinutes * 60_000).toISOString().slice(0, -1);
    const offsetHours = String(Math.floor(Math.abs(offsetMinutes) / 60)).padStart(2, "0");
    const offsetRemainder = String(Math.abs(offsetMinutes) % 60).padStart(2, "0");
    updateDraft("SHORT_LIVE_KIS_COST_OBSERVED_AT", localTime + (offsetMinutes >= 0 ? "+" : "-") + offsetHours + ":" + offsetRemainder);
  }

  async function handleSave(scope, scopeFields) {
    if (settingsStatus !== "ready" || allActionsBusy || saveInFlight.current || typeof onSave !== "function") return;
    const values = Object.fromEntries(scopeFields.filter(fieldChanged).map(field => [field.key, draft[field.key] ?? ""]));
    if (!Object.keys(values).length) return;
    saveInFlight.current = true;
    setSaving(true);
    setFeedback(null);
    const accountScopeChanged = scopeFields.some(field => Object.hasOwn(values, field.key)
      && (field.kind === "secret" || liveProviderAccountFields.has(field.key)));
    try {
      const result = await onSave(values, false);
      const saved = responseSettings(result);
      if (!saved || scopeFields.some(field => !saved.fields.some(next => next.key === field.key
        && next.group === field.group && next.kind === field.kind
        && (field.kind !== "secret" || !Object.hasOwn(values, field.key) || next.configured === true)))) {
        setSettingsStatus("error");
        setFeedback({ scope, text: result?.reason || "저장 결과를 확인하지 못했습니다. 설정을 다시 확인하세요.", tone: "danger" });
        return;
      }
      setSettings(saved);
      setDraft(current => {
        const next = { ...current };
        saved.fields.filter(field => Object.hasOwn(values, field.key)).forEach(field => {
          next[field.key] = field.kind === "secret" ? "" : field.value ?? field.default ?? "";
        });
        return next;
      });
      const nextStep = scope === "toss" && accountScopeChanged ? " ‘사용할 계좌’에서 계좌를 확인하세요."
        : scope === "kis" && confirmationRequired ? " 임시 수수료는 계속 확인이 필요합니다." : "";
      setFeedback({ scope, text: Object.keys(values).length + "개 설정을 저장했습니다." + nextStep, tone: "success" });
    } catch (error) {
      setSettingsStatus("error");
      setFeedback({ scope, text: error instanceof Error ? error.message : "설정을 저장하지 못했습니다.", tone: "danger" });
    } finally {
      if (accountScopeChanged) {
        setObservationAfter(current => ({ ...current, [scope]: Date.now() }));
        if (scope === "toss") setTossCredentialRevision(revision => revision + 1);
      }
      setDraft(current => clearSecretDrafts(scopeFields, current));
      saveInFlight.current = false;
      setSaving(false);
    }
  }

  async function handleTossAccountSave(accountSeq) {
    setObservationAfter(current => ({ ...current, toss: Date.now() }));
    const result = await onSave({ TOSS_ACCOUNT_SEQ: accountSeq }, false);
    const saved = responseSettings(result);
    if (!saved?.fields.some(field => field.key === "TOSS_ACCOUNT_SEQ" && field.configured === true)) {
      return { ok: false, reason: result?.reason };
    }
    setSettings(saved);
    return { ok: true };
  }

  function renderField(field, disabled = editsDisabled) {
    const value = draft[field.key] ?? field.value ?? field.default ?? "";
    const status = assistantFieldStatus(field, value);
    const fieldState = isProvisionalKisFeeField(field) ? "임시값 · 단위 % · 확인 필요"
      : fieldChanged(field) ? "저장 전"
      : status === "block" ? "입력 필요"
        : status === "confirm" ? "확인 필요"
          : field.kind === "secret" && field.configured ? "저장됨" : undefined;
    const label = ({ TOSS_CLIENT_ID: "Client ID", TOSS_CLIENT_SECRET: "Client Secret",
      KIS_APP_KEY: "App Key", KIS_APP_SECRET: "App Secret",
      BINANCE_API_KEY: "API Key", BINANCE_API_SECRET: "API Secret",
      UPBIT_ACCESS_KEY: "Access Key", UPBIT_SECRET_KEY: "Secret Key" })[field.key] ?? field.label;
    const id = "live-connection-" + field.key;
    const input = <input autoComplete={field.kind === "secret" ? "new-password" : undefined}
      disabled={disabled} id={id} onChange={event => updateDraft(field.key, event.target.value)}
      placeholder={field.kind === "secret" && field.configured ? "새 값으로 바꿀 때만 입력" : undefined}
      type={field.kind === "secret" ? "password" : "text"} value={String(value)} />;
    return (
      <ConnectionField key={field.key} label={label} description={field.detail} status={fieldState}>
        {field.kind === "bool" ? (
          <input aria-label={label} checked={settingsBooleanValue(value)} disabled={disabled} id={id}
            onChange={event => updateDraft(field.key, String(event.target.checked))} type="checkbox" />
        ) : field.kind === "select" ? (
          <select disabled={disabled} id={id} onChange={event => updateDraft(field.key, event.target.value)} value={String(value)}>
            {field.options.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
          </select>
        ) : input}
      </ConnectionField>
    );
  }

  const panelPrefix = "live-broker-connection";
  return (
    <section className="panel live-connection-assistant-panel">
      <PanelHeader title="연결 설정" />
      <ProviderConnectionTabs ariaLabel="실거래 연결 설정" disabled={allActionsBusy} items={groups}
        onChange={setActiveGroup} panelIdPrefix={panelPrefix} value={activeGroup} />
      {loadError && <p className="workflow-copy" role="status">{loadError}</p>}
      {settingsStatus === "error" && (
        <button className="secondary-button compact-button" disabled={saving} onClick={() => setLoadAttempt(attempt => attempt + 1)} type="button">
          설정 다시 확인
        </button>
      )}
      <div id={panelPrefix + "-" + activeGroup} aria-labelledby={panelPrefix + "-tab-" + activeGroup} role="tabpanel">
        <ProviderConnectionSettings id={panelPrefix + "-settings-" + activeGroup}
          title={groups.find(group => group.id === activeGroup)?.label}
          summary={{ ...accountSummary, detail: ["실계좌 조회·주문", accountSummary.detail,
            confirmationRequired && "시험 주문 수수료 확인 필요"].filter(Boolean).join(" · "),
            checkedAtLabel: accountSummary.checkedAt ? "최근 조회 " + new Date(accountSummary.checkedAt).toLocaleString("ko-KR") : undefined }}
          authentication={authenticationFields.length ? authenticationFields.map(field => renderField(field)) : undefined}
          account={activeGroup === "toss" ? (
            <TossAccountSelection key={loadAttempt + ":" + tossCredentialRevision}
              onSave={handleTossAccountSave} onBusyChange={setTossCheckBusy} settingsSaving={saving} blocker={tossCheckBlocker}
              saved={tossAccountSaved} display={settings?.tossAccountDisplay} />
          ) : accountFields.length ? accountFields.map(field => renderField(field)) : undefined}
          advanced={advancedFields.length || feeFields.length || diagnostic ? (
            <>
              {advancedFields.map(field => renderField(field))}
              {feeFields.length > 0 && (
                <section aria-label="KIS 시험 비용 상세">
                  <h4>KIS 시험 비용 상세</h4>
                  <p className="workflow-copy">KIS 국내 주문 연결 시험의 필수 확인 정보입니다. 실제 요율과 확인 근거를 입력하세요. 확인 시각부터 24시간 이내 정보만 사용합니다. 임시값을 저장해도 요율 확인은 완료되지 않습니다.</p>
                  {feeFields.map(field => renderField(field))}
                  {feeFields.some(field => field.key === "SHORT_LIVE_KIS_COST_OBSERVED_AT") && (
                    <div>
                      <button className="secondary-button compact-button" disabled={editsDisabled} onClick={recordKisCostConfirmationTime} type="button">
                        지금 확인한 시각 입력
                      </button>
                      <p className="workflow-copy">실제 요율을 확인한 경우에만 누르세요. 시각은 연결 설정을 저장할 때 적용됩니다.</p>
                    </div>
                  )}
                </section>
              )}
              {diagnostic && (
                <section aria-label="연결 진단">
                  <h4>연결 진단</h4>
                  <ul>
                    {(diagnostic.steps ?? []).map(step => <li key={step.key}><strong>{step.label}</strong> · {step.detail}</li>)}
                  </ul>
                </section>
              )}
            </>
          ) : undefined}
          actions={<ConnectionActions busy={saving} changed={dirtyCount} disabled={editsDisabled}
            feedback={feedback?.scope === activeGroup ? feedback.text : undefined}
            onCancel={() => resetDraft(activeGroup, visibleFields)} onSave={() => handleSave(activeGroup, visibleFields)}
            onCheck={onShowAccounts} checkDisabled={allActionsBusy} checkLabel="계좌·잔고 보기" />} />
      </div>
      {defaultStockBroker && (
        <ProviderConnectionSettings id="live-connection-defaults" title="연결 기본값"
          authenticationLabel="새 주식 연결"
          authentication={renderField(defaultStockBroker, settingsStatus !== "ready" || allActionsBusy)}
          actions={<ConnectionActions busy={saving} changed={Number(fieldChanged(defaultStockBroker))}
            disabled={settingsStatus !== "ready" || tossCheckBusy}
            feedback={feedback?.scope === "defaults" ? feedback.text : undefined}
            onCancel={() => resetDraft("defaults", [defaultStockBroker])}
            onSave={() => handleSave("defaults", [defaultStockBroker])} saveLabel="기본값 저장" />} />
      )}
    </section>
  );
}


function TelegramConnectionPanel() {
  const [connection, setConnection] = useState({ status: "checking" });
  const [deliveryStatus, setDeliveryStatus] = useState(null);
  const [expanded, setExpanded] = useState(true);
  const requestPending = useRef(false);
  const checking = connection.status === "checking";

  const refreshConnection = React.useCallback(async () => {
    if (requestPending.current) return;
    requestPending.current = true;
    setConnection({ status: "checking" });
    const statusRequest = getTelegramDeliveryStatus()
      .then(payload => setDeliveryStatus(payload.telegram || null))
      .catch(() => setDeliveryStatus(null));
    try {
      const payload = await getTelegramConnection();
      setConnection(payload.connection ?? {
        status: "error",
        detail: "텔레그램 연결 응답이 비어 있습니다.",
      });
    } catch (error) {
      setConnection({
        status: "error",
        checkedAt: new Date().toISOString(),
        detail: error instanceof Error ? error.message : String(error),
      });
    } finally {
      await statusRequest;
      requestPending.current = false;
    }
  }, []);
  const reconnect = useMemo(() => createTelegramReconnectController({
    isChecking: () => requestPending.current,
    onRefresh: refreshConnection,
  }), [refreshConnection]);

  useEffect(() => {
    void refreshConnection();
    if (!navigator.onLine) reconnect.markOffline();
    window.addEventListener("offline", reconnect.markOffline);
    window.addEventListener("online", reconnect.markOnline);
    return () => {
      window.removeEventListener("offline", reconnect.markOffline);
      window.removeEventListener("online", reconnect.markOnline);
    };
  }, [reconnect, refreshConnection]);
  useEffect(() => {
    if (!checking) reconnect.flush();
  }, [reconnect, checking]);

  const connected = connection.connected === true;
  const statusLabel = checking ? "확인 중" : connected ? "연결 정상"
    : connection.status === "not_configured" ? "연결 설정 필요" : "연결 확인 실패";
  const tone = checking ? "info" : connected ? "success" : connection.status === "error" ? "danger" : "warning";
  const checkedAt = Date.parse(connection.checkedAt);
  const notificationLabel = typeof connection.notificationsEnabled === "boolean"
    ? `알림 ${connection.notificationsEnabled ? "켜짐" : "꺼짐"}` : "";
  return (
    <TelegramSettingsPanel
      id="live-telegram-settings"
      collapsible
      open={expanded}
      onOpenChange={setExpanded}
      summary={expanded ? undefined : [statusLabel, notificationLabel].filter(Boolean).join(" · ")}
      icon={<Bell size={18} aria-hidden="true" />}
      status={(
        <>
          <TelegramConnectionSummary
            label={statusLabel}
            tone={tone}
            checkedAt={Number.isFinite(checkedAt) ? connection.checkedAt : undefined}
            checkedAtLabel={Number.isFinite(checkedAt) ? `최근 확인 ${accountObservationTime(connection.checkedAt)}` : undefined}
          >
            {notificationLabel && <span>{notificationLabel}</span>}
          </TelegramConnectionSummary>
          {connection.status === "error" && connection.detail && (
            <p className="live-telegram-error" role="alert">{connection.detail}</p>
          )}
        </>
      )}
      actions={(
        <button className="secondary-button compact-button" type="button" disabled={checking} onClick={refreshConnection}>
          <RefreshCw size={15} aria-hidden="true" />연결 확인
        </button>
      )}
    >
      <TelegramSettingsGroup id="live-telegram-connection" title="연결 정보">
        <dl className="ts-telegram-values">
          <div><dt>공용 연결</dt><dd>Hub Center에서 관리</dd></div>
          {connected && connection.detail && <div><dt>연결 대상</dt><dd>{connection.detail}</dd></div>}
        </dl>
      </TelegramSettingsGroup>
      <TelegramSettingsGroup id="live-telegram-scope" title="알림 범위">
        <dl className="ts-telegram-values">
          <div><dt>알림 대상</dt><dd>실주문 체결 · 주문 대조 문제 · 긴급 정지</dd></div>
          {deliveryStatus?.delivery?.storageAvailable === false && <div><dt>전송 기록</dt><dd>일부 확인 불가</dd></div>}
          {deliveryStatus?.enabled === false && <div><dt>전송 상태</dt><dd>설정에 따라 미전송</dd></div>}
          {deliveryStatus?.delivery?.storageAvailable === true && (
            <div><dt>대기 · 재시도 · 결과 미확정</dt><dd>
              {deliveryStatus.delivery.counts?.pending || 0}건 · {deliveryStatus.delivery.counts?.retrying || 0}건 · {deliveryStatus.delivery.counts?.uncertain || 0}건
            </dd></div>
          )}
          {Number.isFinite(deliveryStatus?.delivery?.nextRetryAt) && (
            <div><dt>다음 전송 재시도</dt><dd>{accountObservationTime(new Date(deliveryStatus.delivery.nextRetryAt * 1000).toISOString())}</dd></div>
          )}
          {deliveryStatus?.delivery?.counts?.failed > 0 && (
            <div><dt>전송 실패</dt><dd>{deliveryStatus.delivery.counts.failed}건 · 연결 설정 확인</dd></div>
          )}
          {Number.isFinite(deliveryStatus?.criticalRepeatSeconds) && Number.isFinite(deliveryStatus?.warningRepeatSeconds) && (
            <div><dt>재알림 간격</dt><dd>긴급 {deliveryStatus.criticalRepeatSeconds / 60}분 · 주의 {deliveryStatus.warningRepeatSeconds / 60}분</dd></div>
          )}
        </dl>
      </TelegramSettingsGroup>
    </TelegramSettingsPanel>
  );
}

function assistantFieldStatus(field, value) {
  const hasDraftValue = String(value ?? "").trim().length > 0;
  const configured = field.kind === "secret" ? Boolean(field.configured || hasDraftValue) : hasDraftValue;
  if (field.required && !configured) return "block";
  if (isProvisionalKisFeeField(field) || field.confirmationRequired === true || field.estimateOnly === true) return "confirm";
  if (!configured) return "wait";
  return "done";
}

function isProvisionalKisFeeField(field) {
  return ["KIS_ESTIMATED_KRX_STOCK_FEE_PERCENT", "KIS_ESTIMATED_KRX_ETF_FEE_PERCENT",
    "KIS_ESTIMATED_NXT_STOCK_FEE_PERCENT", "KIS_ESTIMATED_US_FEE_PERCENT"].includes(field?.key);
}

function clearSecretDrafts(fields, draft) {
  const next = { ...draft };
  fields.forEach((field) => {
    if (field.kind === "secret") next[field.key] = "";
  });
  return next;
}

function formatProcessMemory(bytes) {
  const value = Number(bytes || 0);
  if (!Number.isFinite(value) || value <= 0) return "-";
  if (value >= 1024 ** 3) return `${(value / 1024 ** 3).toFixed(2)} GB`;
  return `${(value / 1024 ** 2).toFixed(1)} MB`;
}

function UnattendedSoakReportCard({ report }) {
  const status = String(report?.status || "IDLE").toUpperCase();
  const verdict = String(report?.verdict || "IDLE").toUpperCase();
  const running = ["RUNNING", "STARTING"].includes(status);
  const failed = ["FAIL", "FAILED", "ERROR", "ABORTED"].includes(verdict)
    || ["FAILED", "ERROR", "CRASHED"].includes(status);
  const tone = failed ? "danger" : running ? "info" : verdict === "PASS" ? "success" : "neutral";
  const progress = Math.max(0, Math.min(100, Number(report?.progressPct || 0)));
  const heartbeat = report?.heartbeat || {};
  const counts = report?.counts || {};
  const resources = report?.resources || {};
  const criteria = Array.isArray(report?.criteria) ? report.criteria : [];
  const failedCriteria = criteria.filter((item) => item?.passed === false);
  const durationSeconds = Math.max(0, Number(report?.durationSeconds || 0));
  const targetDurationSeconds = Math.max(0, Number(report?.targetDurationSeconds || 0));
  return (
    <section {...semanticSurfaceProps(tone, "unattended-soak-card")}>
      <div className="unattended-soak-heading">
        <div>
          <strong>무인 모니터 장시간 점검</strong>
        </div>
        <StatusPill tone={tone}>{running ? status : verdict}</StatusPill>
      </div>
      <div className="unattended-soak-progress" aria-label={`Soak 진행률 ${progress.toFixed(0)}%`}>
        <i style={{ width: `${progress}%` }} />
      </div>
      <dl className="live-diagnostic-readings" aria-label="장시간 점검 측정값">
        <div><dt>진행</dt><dd><strong>{progress.toFixed(0)}%</strong><small>{Math.round(durationSeconds / 60)} / {Math.round(targetDurationSeconds / 60) || "-"}분</small></dd></div>
        <div><dt>상태 신호 간격</dt><dd><strong>{Number(heartbeat.maxGapSeconds || 0).toFixed(1)}초</strong><small>{Number(heartbeat.gapCount || 0)}건 · 기준 {Number(heartbeat.limitSeconds || 0)}초</small></dd></div>
        <div><dt>재연결 / 오류</dt><dd><strong>{Number(counts.reconnectCount || 0)} / {Number(counts.errorCount || 0)}</strong><small>차단 {Number(counts.blockCount || 0)}건</small></dd></div>
        <div><dt>봉 / 판단 / 체결</dt><dd><strong>{Number(counts.barCount || 0)} / {Number(counts.decisionCount || 0)} / {Number(counts.fillCount || 0)}</strong><small>실주문 {Number(counts.realOrderCount || 0)}건</small></dd></div>
        <div><dt>최대 CPU</dt><dd><strong>{Number(resources.peakProcessCpuPercent || 0).toFixed(1)}%</strong><small>프로세스 기준</small></dd></div>
        <div><dt>최대 메모리</dt><dd><strong>{formatProcessMemory(resources.peakProcessMemoryBytes)}</strong><small>프로세스 RSS</small></dd></div>
      </dl>
      <div className="unattended-soak-footer">
        <span>
          {status === "IDLE"
            ? "아직 생성된 soak run이 없습니다."
            : failedCriteria.length
              ? `${failedCriteria[0].label || failedCriteria[0].id || "기준"} 실패 · ${failedCriteria.length}개 기준 확인 필요`
              : `${criteria.filter((item) => item?.passed === true).length}/${criteria.length || 0} 기준 통과`}
        </span>
        <code title={report?.viewPath || report?.exportPath || ""}>
          {report?.viewPath || report?.exportPath || "리포트 경로 대기"}
        </code>
      </div>
    </section>
  );
}

function RuntimeSharedCashStatus({ observation }) {
  if (observation?.orderAuthorityGranted !== false) return null;
  const labels = {
    WAITING_SYNCHRONIZED_OPEN: "구성 종목의 같은 시가를 기다리는 중",
    WAITING_VERIFIED_PREDECESSOR: "직전 확정봉 평가 대기",
    SYNCHRONIZED_OBSERVATION: "동기화 시가 확인",
    SYNCHRONIZED_NO_REBALANCE: "동기화 시가 확인 · 목표 상태 유지",
    UNVERIFIED_OPEN: "시가 확인 보류",
    ALREADY_OBSERVED: "이미 확인한 시가",
    BLOCKED: "감시 준비 확인 필요",
  };
  const targets = Object.entries(observation.targetWeights || {})
    .filter(([id, weight]) => observation.targetSymbols?.[id] && Number.isFinite(weight));
  return (
    <div className="runtime-shared-cash" aria-label="공유 현금 재조정 감시">
      <span>{labels[observation.status] || "재조정 상태 확인 중"} · 읽기 전용</span>
      {observation.opening && <small><time dateTime={observation.opening}>{observation.opening}</time></small>}
      {observation.status === "BLOCKED" && observation.reason && <small>{observation.reason}</small>}
      {targets.length > 0 && (
        <details>
          <summary>관측 시점의 목표 비중</summary>
          <ul>{targets.map(([id, weight]) => (
            <li key={id}>{observation.targetSymbols[id]} · {weight.toLocaleString("ko-KR", { style: "percent", maximumFractionDigits: 2 })}</li>
          ))}</ul>
        </details>
      )}
    </div>
  );
}

function AutomationLauncherPanel({
  reviewSnapshot = {},
  onOpenReconciliation,
  className = "",
  deploymentContext,
  profiles,
  strategies,
  executionAvailability,
  onValidationEvaluate,
  onRuntimeStart,
  onChooseDeployment,
  startReview,
  selectionReviewOnly = false,
  kisPreparationViews = {},
  onRuntimeStop,
  runtimeActions = [],
  runtimeActionFailures = [],
  onCheckRuntimeResult,
  runtime,
  soakReport,
}) {
  const rows = profiles?.length ? profiles : fallbackSnapshot.automation_profiles;
  const expectedRuntimeProfile = operationRuntimeProfile(deploymentContext?.brokerId);
  const activeProfile = rows.find((profile) => profile.id === expectedRuntimeProfile);
  const selectedScopeKey = JSON.stringify([deploymentContext?.id, deploymentContext?.brokerId, deploymentContext?.accountId]);
  const [validation, setValidation] = useState(null);
  const [validationLoading, setValidationLoading] = useState(false);
  const [selectedValidationId, setSelectedValidationId] = useState("");
  const [lastValidationResult, setLastValidationResult] = useState(null);
  const [cleanupCheckingId, setCleanupCheckingId] = useState("");
  const cleanupFlights = useRef(new Set());
  const [modeChoice, setModeChoice] = useState(null);
  const modes = [
    { id: "MONITOR", label: "관찰 (주문 없음)", icon: Power },
    { id: "SMALL_LIVE", label: "제한 실거래", icon: Play },
    { id: "FULL_LIVE", label: "실전 운용", icon: LockKeyhole },
  ];
  const validationCandidates = (validation?.candidates ?? []).filter((candidate) => {
    if (!expectedRuntimeProfile) return true;
    const broker = String(candidate.brokerHint ?? "").toLowerCase();
    const symbol = String(candidate.symbol ?? "").toUpperCase();
    const crypto = ["binance", "binance-futures", "upbit"].includes(broker)
      || symbol.startsWith("KRW-")
      || symbol.endsWith("USDT")
      || symbol.endsWith("USDC");
    return expectedRuntimeProfile === "crypto" ? crypto : !crypto;
  });
  const selectedValidation = validationCandidates.find(
    (candidate) => candidate.validationStrategyInstanceId === selectedValidationId,
  ) ?? validationCandidates[0] ?? null;
  const researchShort = validation?.researchShortBundle ?? null;

  async function refreshValidationPlan() {
    setValidationLoading(true);
    try {
      const response = await getValidationSmallLive();
      setValidation(response?.validation ?? null);
    } catch (error) {
      setValidation({
        ok: false,
        reason: error instanceof Error ? error.message : "검증 plan 조회 실패",
        candidates: [],
      });
    } finally {
      setValidationLoading(false);
    }
  }

  useEffect(() => {
    const nextId = validationCandidates[0]?.validationStrategyInstanceId ?? "";
    if (!validationCandidates.some((item) => item.validationStrategyInstanceId === selectedValidationId)) {
      setSelectedValidationId(nextId);
      setLastValidationResult(null);
    }
  }, [expectedRuntimeProfile, validation, selectedValidationId]);

  async function evaluateSelectedValidation() {
    if (!selectedValidation?.runtimeEvaluationReady || validationLoading) return;
    setValidationLoading(true);
    try {
      const result = await onValidationEvaluate(selectedValidation.validationStrategyInstanceId);
      setLastValidationResult(result);
      if (result?.validation) setValidation(result.validation);
    } finally {
      setValidationLoading(false);
    }
  }

  async function recheckKisCleanup(scope) {
    const key = scope.sessionId;
    if (cleanupFlights.current.size > 0) return;
    cleanupFlights.current.add(key);
    setCleanupCheckingId(key);
    try {
      return await onRuntimeStop("stock", scope.runtimeScopeId, scope.deploymentId);
    } finally {
      cleanupFlights.current.delete(key);
      setCleanupCheckingId((current) => current === key ? "" : current);
    }
  }

  const selectedMembers = (strategies || []).filter((strategy) => {
    const context = strategyDeploymentContext(strategy);
    return deploymentContext?.id && context.brokerId === deploymentContext.brokerId && context.accountId === deploymentContext.accountId
      && (context.id === deploymentContext.id || (deploymentContext.portfolioId && context.portfolioId === deploymentContext.portfolioId));
  });
  const brokerId = deploymentContext?.brokerId;
  const accountId = deploymentContext?.accountId;
  const selectedSchedules = selectedMembers
    .map((strategy) => liveStrategyBarSchedule(strategy, brokerId))
    .filter(Boolean);
  const accountRuntimes = runtimeRows(runtime).filter((row) => row.running === true);
  const runtimeDeployments = (strategies ?? []).map(strategyDeploymentContext);
  const profileRuntime = operationRuntimeForContext(runtimeRows(runtime), deploymentContext);
  const runtimeRunning = profileRuntime?.running === true;
  const exactStop = operationRuntimeStopScope(profileRuntime);
  const conflictingRuntime = operationAccountConflict(accountRuntimes, deploymentContext);
  const selectedRuntimeScope = {
    profileId: expectedRuntimeProfile, runtimeId: profileRuntime?.runtimeId, deploymentId: deploymentContext?.id,
  };
  const starting = runtimeActionInProgress(runtimeActions, selectedRuntimeScope, "start");
  const stopping = runtimeActionInProgress(runtimeActions, selectedRuntimeScope, "stop");
  const unresolved = runtimeActionFailures.some((failure) => failure.unknown === true
    && runtimeActionInProgress([failure], selectedRuntimeScope));
  const runtimeTone = runtimeRunning
    ? profileRuntime.phase === "DEGRADED" ? "warning" : "success"
    : profileRuntime?.phase === "FAILED" ? "danger" : "neutral";
  const requestedMode = runtimeRunning
    ? String(profileRuntime.mode || "MONITOR").toUpperCase()
    : modeChoice?.key === selectedScopeKey ? modeChoice.mode : "MONITOR";
  const selectedMember = selectedMembers.find((strategy) => strategyDeploymentIdentity(strategy) === deploymentContext?.id);
  const sawSelectedDeployment = Boolean(selectedMember);
  const directBinding = selectedMember?.direct_execution?.binding;
  const monitorOnly = directBinding?.brokerId === "kis" && !directBinding.portfolioArtifact?.artifactId;
  const runtimeBindingBlocked = selectionReviewOnly || !deploymentContext?.id || !sawSelectedDeployment
    || !activeProfile || !accountId || ["-", "미확인"].includes(accountId);
  const kisManualStartPath = kisManualStartPathSupported(reviewSnapshot, expectedRuntimeProfile, brokerId, requestedMode);
  const kisLiveModeSupported = !monitorOnly && kisManualStartPathSupported(reviewSnapshot, expectedRuntimeProfile, brokerId, "SMALL_LIVE");
  const modeUnavailable = requestedMode === "MONITOR"
    ? executionAvailability?.monitorSupported !== true
    : monitorOnly || (executionAvailability?.liveDispatchAvailable !== true && !kisManualStartPath);
  const cleanupView = kisStopCleanupView(reviewSnapshot);
  const cleanupStartBlocked = brokerId === "kis" && kisCleanupBlocksStart(cleanupView, expectedRuntimeProfile, requestedMode);
  const preparation = kisPreparationViews[accountId];
  const preparingKis = brokerId === "kis" && preparation
    && !["COMPLETE", "CANCELLED", "FAILED", "EXPIRED"].includes(preparation.status);
  const runtimeBindingDetail = !deploymentContext?.id
    ? "실행할 전략을 선택하세요."
    : selectionReviewOnly || !sawSelectedDeployment
      ? "선택한 운용의 연결 또는 원본 자료를 다시 확인하세요."
      : runtimeBindingBlocked
        ? "선택한 운용의 거래 경로 또는 계좌 연결을 확인할 수 없습니다."
        : "";
  const startConditions = [
    runtimeBindingDetail && { text: runtimeBindingDetail, action: onChooseDeployment, label: "운용 선택" },
    conflictingRuntime && { text: `같은 계좌에서 실행 중인 운용 · ${runningRuntimeIdentity(conflictingRuntime, runtimeDeployments).target}`,
      action: () => document.getElementById("live-running-operations")?.focus(), label: "실행 중인 운용 확인" },
    cleanupStartBlocked && { text: "이전 운용의 미체결 주문 정리 확인이 필요합니다.", action: () => document.getElementById("kis-runtime-cleanup")?.focus(), label: "정리 상태 보기" },
    preparingKis && { text: KIS_PREPARATION_LABELS[preparation.status] || "선택 계좌의 시세 준비를 확인하는 중입니다." },
    monitorOnly && { text: "한국투자증권 단일 전략은 관찰을 지원합니다. 실거래에는 이 전략을 포함한 Backtester 포트폴리오를 연결하세요." },
    modeUnavailable && (!monitorOnly || requestedMode === "MONITOR") && { text: executionAvailability?.detail || "현재 실행 방식의 지원 여부를 확인할 수 없습니다." },
    starting && { text: "요청한 운용의 시작을 확인하는 중입니다." },
    stopping && { text: "요청한 운용의 중지를 확인하는 중입니다." },
    unresolved && { text: "이 운용의 앞선 요청 결과를 먼저 확인하세요." },
    runtimeRunning && !stopping && { text: "선택한 운용이 실행 중입니다." },
  ].filter(Boolean);

  return (
    <section className={`panel automation-panel ${className}`.trim()}>
      <PanelHeader title="운용 실행" />
      <RuntimeActionResults rows={runtimeActionFailures} deployments={runtimeDeployments} onCheck={onCheckRuntimeResult} />
      {accountRuntimes.length > 0 && (
        <div id="live-running-operations" className="runtime-account-list" tabIndex={-1} aria-label="실행 중인 계좌별 포트폴리오">
          {accountRuntimes.map((row) => {
            const stopPending = runtimeActionInProgress(runtimeActions, row, "stop");
            const stopScope = operationRuntimeStopScope(row);
            const stopUnknown = runtimeActionFailures.some((failure) => failure.unknown === true
              && runtimeActionInProgress([failure], row));
            const identity = runningRuntimeIdentity(row, runtimeDeployments);
            const stopLabel = stopPending ? "중지 확인 중" : "이 실행 중지";
            return <div className="runtime-deployment-binding" key={row.runtimeId || row.deploymentId || row.profileId}>
              <strong className="ts-text-region">{identity.target}</strong>
              <StatusPill tone={row.phase === "DEGRADED" ? "warning" : "success"}>{liveRuntimeModeLabel(row.mode)} · {row.phase}</StatusPill>
              <RuntimeSharedCashStatus observation={row.sharedCashRebalance} />
              <RuntimeSharedCashExecution execution={row.sharedCashExecution} onOpenReconciliation={onOpenReconciliation} />
              {stopScope && <button className="ts-action-button" type="button"
                disabled={stopPending || stopUnknown} aria-busy={stopPending} aria-label={`${stopLabel} · ${identity.target}`}
                onClick={() => onRuntimeStop(stopScope.profileId, stopScope.runtimeId, stopScope.deploymentId, stopScope.brokerId)}>
                <CircleStop size={16} /><span>{stopLabel}</span>
              </button>}
              {!stopScope && <small>개별 중지에 필요한 실행 식별 정보를 확인할 수 없습니다.</small>}
              {(row.runtimeId || row.deploymentId) && <details className="ts-disclosure">
                <summary>실행 식별 정보</summary>
                {row.runtimeId && <p>실행 ID <code>{row.runtimeId}</code></p>}
                {row.deploymentId && <p>배포 ID <code>{row.deploymentId}</code></p>}
              </details>}
            </div>;
          })}
        </div>
      )}
      {profileRuntime && !runtimeRunning && (
        <RuntimeSharedCashExecution execution={profileRuntime.sharedCashExecution} onOpenReconciliation={onOpenReconciliation} />
      )}
      {cleanupView.blocked && (
        <div {...semanticSurfaceProps("warning", "continuous-runtime-status")} id="kis-runtime-cleanup" tabIndex={-1} role="status" aria-label="KIS 미체결 정리">
          <StatusPill tone="warning">주문 확인 필요</StatusPill>
          <span>{cleanupView.detail}</span>
          {cleanupView.scopes.map((scope) => (
            <div className="runtime-deployment-binding" key={scope.sessionId}>
              <strong>{scope.deploymentId}</strong>
              <span>{scope.detail}</span>
              {scope.reason && <small>{scope.reason}</small>}
              <button className="ts-action-button" type="button"
                disabled={Boolean(cleanupCheckingId)}
                onClick={() => void recheckKisCleanup(scope)}>
                <RefreshCcw size={16} /><span>{cleanupCheckingId === scope.sessionId ? "주문 상태 확인 중" : "미체결 정리 재확인"}</span>
              </button>
            </div>
          ))}
        </div>
      )}
      {brokerId === "kis" && (
        <div {...semanticSurfaceProps("info", "runtime-deployment-binding")}>
          <span>계좌별 KIS 실행 중지는 이 실행이 접수한 미체결 잔량의 취소를 요청합니다. 최종 대조가 끝나기 전에는 재시작을 차단하며, 보유 포지션은 유지합니다.</span>
        </div>
      )}
      {startReview}
      <div
        {...semanticSurfaceProps(
          runtimeRunning ? "success" : runtimeBindingBlocked ? "warning" : "info",
          `automation-card ${runtimeRunning ? "running" : ""}`,
        )}
      >
        <div className="automation-card-head">
          <div>
            <strong>{deploymentContext?.id ? deploymentContext.name : "운용 선택"}</strong>
            {activeProfile && <span>{activeProfile.id === "stock" ? "주식·ETF" : "가상자산"}</span>}
          </div>
          <StatusPill tone={runtimeRunning ? "success" : runtimeBindingBlocked ? "warning" : "info"}>
            {runtimeRunning ? "실행 중" : runtimeBindingBlocked ? "연결 확인 필요" : "대기"}
          </StatusPill>
        </div>
        <details className="runtime-deployment-binding ts-disclosure">
          <summary>지원되는 실행 방식</summary>
          <StatusPill tone="warning">{runtimeBindingBlocked ? "연결 확인 필요" : monitorOnly ? "관찰 전용"
            : kisLiveModeSupported ? "실거래 시작 시 Windows 승인" : !executionAvailability?.known ? "실행 범위 미확인"
              : executionAvailability.liveDispatchAvailable ? "실거래 시작 승인 필요" : "관찰만 지원"}</StatusPill>
          {!monitorOnly && !kisLiveModeSupported && <>
            <span>{executionAvailability?.detail}</span>
            <small>{executionAvailability?.nextAction}</small>
          </>}
        </details>
        <div className="automation-mode-grid">
          {modes.map((mode) => {
            const Icon = mode.icon;
            const active = requestedMode === mode.id;
            return (
              <button
                className={`mode-button ts-action-button ${active ? "active" : ""}`}
                data-action-status={active ? "success" : undefined}
                aria-pressed={active}
                disabled={runtimeBindingBlocked || runtimeRunning || starting || stopping || unresolved || (monitorOnly && mode.id !== "MONITOR")}
                type="button"
                key={mode.id}
                onClick={() => setModeChoice({ key: selectedScopeKey, mode: mode.id })}
              >
                <Icon size={16} />
                <span>{mode.label}</span>
                {mode.id !== "MONITOR" && <LockKeyhole size={13} />}
              </button>
            );
          })}
        </div>
        <div {...semanticSurfaceProps(runtimeBindingBlocked ? "danger" : "info", "runtime-deployment-binding")}>
          {deploymentContext?.id && <div>
            <p>{deploymentContext.symbol} {deploymentContext.timeframe} · {runningRuntimeIdentity({ brokerId }, []).brokerLabel} · {maskOperatingAccount(accountId)} · {liveRuntimeModeLabel(requestedMode)}</p>
          </div>}
          {!runtimeBindingBlocked && <StatusPill tone="info">선택 대상 연결됨</StatusPill>}
          {startConditions.length > 0 && <ul aria-label="현재 시작 조건">{startConditions.map(({ text, action, label }) => (
            <li key={text}>{text}{action && <button type="button" className="mini-button" onClick={action}>{label}</button>}</li>
          ))}</ul>}
          {kisManualStartPath && !startConditions.length && <p>시작 조건을 모두 점검한 뒤 Windows 확인창에서 실행을 승인합니다.</p>}
          {deploymentContext?.id && <details className="ts-disclosure"><summary>운용 식별 정보</summary><code>{deploymentContext.id}</code></details>}
        </div>
        <div className="automation-actions">
          {runtimeRunning && <span>{liveRuntimeModeLabel(profileRuntime.mode)} · 확정 봉 {profileRuntime.engine?.barCount ?? 0} · 판단 {profileRuntime.engine?.decisionCount ?? 0} · {profileRuntime.engine?.lastCycleAt || "새 봉 대기"}</span>}
          <button
            className="ts-action-button"
            type="button"
            disabled={runtimeRunning || runtimeBindingBlocked || modeUnavailable || cleanupStartBlocked || preparingKis || starting || stopping || unresolved || Boolean(conflictingRuntime)}
            aria-busy={Boolean(preparingKis || starting)}
            onClick={() => onRuntimeStart(expectedRuntimeProfile, requestedMode, deploymentContext)}
          >
            <Play size={16} />
            <span>{preparingKis ? KIS_PREPARATION_LABELS[preparation.status] : starting ? "시작 확인 중" : `${liveRuntimeModeLabel(requestedMode)} 시작`}</span>
          </button>
          <button
            className="ts-action-button"
            type="button"
            disabled={!exactStop || stopping || unresolved}
            aria-busy={stopping}
            onClick={() => exactStop && onRuntimeStop(exactStop.profileId, exactStop.runtimeId, exactStop.deploymentId, exactStop.brokerId)}
          >
            <CircleStop size={16} />
            <span>{stopping ? "중지 확인 중" : "실행 중지"}</span>
          </button>
        </div>
        {selectedMembers.length > 0 && <section aria-label="이번 운용 구성">
          <h3>이번 운용 구성 · 전략 {selectedMembers.length}개</h3>
          <ul>{selectedMembers.map((strategy) => <li key={strategy.strategy_id || strategyDeploymentIdentity(strategy)}>{strategy.name || "전략 미확인"} · {strategy.symbol} {strategy.timeframe}</li>)}</ul>
          <LiveClosedBarCountdown schedules={selectedSchedules} />
        </section>}
        {profileRuntime && <div {...semanticSurfaceProps(runtimeTone, "continuous-runtime-status")}>
          <StatusPill tone={runtimeTone}>
            {runtimeRunning ? `${liveRuntimeModeLabel(profileRuntime.mode)} 실행 중` : profileRuntime?.phase || "STOPPED"}
          </StatusPill>

          {profileRuntime?.lastError && <small data-ts-semantic-preserve="true">{kisSessionStatusMessage(profileRuntime.lastError) || profileRuntime.lastError}</small>}
        </div>}
        {deploymentContext?.id && <OperationRuntimeActivity runtime={profileRuntime} snapshot={reviewSnapshot} />}
      </div>
      <NoOrderExplanation snapshot={reviewSnapshot} context={deploymentContext || {}} />
      <StopEffects />
      <CompactDisclosure title="무인 모니터 장시간 점검" badge={soakReport?.verdict || soakReport?.status || "미실행"}>
        <UnattendedSoakReportCard report={soakReport} />
      </CompactDisclosure>
      <CompactDisclosure
        title="전략 연결 진단 (주문 없음)"
        description="전략 연결 문제를 분석할 때만 사용합니다. 모의 검증이나 제한 실거래 완료를 대신하지 않습니다."
        onFirstOpen={() => void refreshValidationPlan()}
      >
      <section className="validation-monitor-card">
        <PanelHeader
          title="검증 전용 MONITOR"
          suffix={(
            <button className="mini-button" type="button" disabled={validationLoading} onClick={refreshValidationPlan}>
              <RefreshCcw size={14} />
              새로고침
            </button>
          )}
        />
        <div className="validation-monitor-metrics">
          <MetricCard label="일반·단일 전략 기본 검사" value={`${validation?.generalSmokeCandidateCount ?? 0}개`} tone="info" />
          <MetricCard label="Futures 매도 포지션 정식 후보" value={`${validation?.futuresShortCandidateCount ?? 0}개`} tone={(validation?.futuresShortCandidateCount ?? 0) > 0 ? "success" : "warning"} />
          <MetricCard label="일반 운용 제한 매도 포지션" value={`${validation?.blockedFuturesShortCount ?? 0}개`} tone={(validation?.blockedFuturesShortCount ?? 0) > 0 ? "warning" : "success"} />
          <MetricCard label="실제 평가 가능" value={`${validation?.runtimeEvaluationReadyCount ?? 0}개`} tone="success" />
          <MetricCard label="주문 가능" value="0개" tone="success" />
        </div>
        <div className="validation-candidate-selector">
          <label>
            <span>{expectedRuntimeProfile === "crypto" ? "가상자산 " : expectedRuntimeProfile === "stock" ? "주식·ETF " : ""}검증 후보</span>
            <select
              value={selectedValidation?.validationStrategyInstanceId ?? ""}
              onChange={(event) => {
                setSelectedValidationId(event.currentTarget.value);
                setLastValidationResult(null);
              }}
            >
              {validationCandidates.map((candidate) => (
                <option key={candidate.validationStrategyInstanceId} value={candidate.validationStrategyInstanceId}>
                  {candidate.symbol} · {candidate.timeframe} · {candidate.positionDirection === "short" ? "SHORT" : "LONG"} · {candidate.runtimeEvaluationReady ? "평가 가능" : "canonical 재발행 필요"}
                </option>
              ))}
            </select>
          </label>
          <button
            className="ts-action-button"
            type="button"
            disabled={!selectedValidation?.runtimeEvaluationReady || validationLoading}
            onClick={evaluateSelectedValidation}
          >
            <Play size={16} />
            <span>{validationLoading ? "확정 봉 로딩 중" : "1회 MONITOR 평가"}</span>
          </button>
        </div>
        {selectedValidation ? (
          <div
            {...semanticSurfaceProps(
              selectedValidation.runtimeEvaluationReady ? "success" : "warning",
              "validation-candidate-detail",
            )}
          >
            <div>
              <strong>{selectedValidation.strategyName || selectedValidation.strategyId}</strong>
              <span>
                {selectedValidation.brokerHint} · {selectedValidation.marketType} · {selectedValidation.plugin}
                {selectedValidation.standaloneStrategy ? " · 단일 전략" : ` · ${selectedValidation.portfolioName || selectedValidation.portfolioId}`}
              </span>
              <small>
                {selectedValidation.strategyId} · 저장본 {selectedValidation.strategyArtifactHash?.slice(0, 12) || "N/A"} · file {selectedValidation.strategyFileSha256?.slice(0, 12) || "N/A"}
              </small>
            </div>
            <StatusPill tone={selectedValidation.runtimeEvaluationReady ? "success" : "warning"}>
              {selectedValidation.runtimeEvaluationReady ? "현재 검증 구성 · 관찰 전용" : "이전 기록 · 목록 전용"}
            </StatusPill>
          </div>
        ) : (
          <EmptyRow text="표시할 검증 후보가 없습니다." />
        )}
        {lastValidationResult?.ok && (
          <div
            {...semanticSurfaceProps(
              lastValidationResult.decision?.signal === "HOLD" ? "neutral" : "info",
              "validation-evaluation-result",
            )}
          >
            <StatusPill tone={lastValidationResult.decision?.signal === "HOLD" ? "neutral" : "info"}>
              {lastValidationResult.decision?.signal ?? "HOLD"}
            </StatusPill>
            <div>
              <strong>{lastValidationResult.symbol} · {lastValidationResult.timeframe} 확정 봉 평가 완료</strong>
              <span>{lastValidationResult.decision?.reason}</span>
            </div>
            <small>관찰 전용 · 주문 경로 없음 · 최대 주문금액 0</small>
          </div>
        )}
        {lastValidationResult?.ok === false && (
          <div {...semanticSurfaceProps("danger", "validation-evaluation-error ts-text-region")}>{lastValidationResult.reason}</div>
        )}

        {researchShort && (
          <div
            {...semanticSurfaceProps(
              researchShort.functionalPass ? "success" : "warning",
              "research-short-summary",
            )}
          >
            <div>
              <strong>Binance Futures 매도 포지션 연구 bundle</strong>
              <span>
                {researchShort.strategyCount ?? 0}개 전략 · 포트폴리오 실행 계약 {researchShort.portfolioExecutionPassed ? "통과" : "확인 필요"} · 신호 검증/모의거래 {researchShort.paperPassedStrategyCount ?? 0}/{researchShort.strategyCount ?? 0}
              </span>
            </div>
            <StatusPill tone={researchShort.functionalPass ? "success" : "warning"}>
              {researchShort.functionalPass ? "기능 검증 통과 · 일반 운용 승인 별도" : "검증 확인 필요"}
            </StatusPill>
            <div className="research-short-strategies">
              {(researchShort.strategies ?? []).map((strategy) => (
                <span key={strategy.strategyId}>
                  {strategy.symbol} {strategy.timeframe} · 매도 진입 / 매수 청산(수량 감소만)
                </span>
              ))}
            </div>

          </div>
        )}
      </section>
      </CompactDisclosure>
    </section>
  );
}

function OperationRuntimeActivity({ runtime, snapshot }) {
  const { signals, orders, fills } = operationRuntimeActivity(runtime, snapshot);
  const activityTime = (value) => /^\d{2}:\d{2}:\d{2}$/.test(value || "") ? value : accountObservationTime(value);
  const groups = [
    { label: "신호", rows: signals.map((signal) => ({
      id: `${signal.cycleId}:${signal.strategyInstanceId || signal.strategyId}:${signal.evaluationKey}`,
      when: activityTime(signal.occurredAt), symbol: signal.bar?.symbol, result: signal.signal, detail: signal.reason,
    })) },
    { label: "주문", rows: orders.map((order) => ({
      id: order.order_id, when: activityTime(order.updated_at || order.created_at || order.time), symbol: order.symbol,
      result: orderStateLabel(order.state), tone: orderStateTone(order.state), detail: order.side,
    })) },
    { label: "체결", rows: fills.map((fill) => ({
      id: fill.event_id, when: activityTime(fill.occurred_at), symbol: fill.symbol,
      result: orderStateLabel(fill.state), tone: orderStateTone(fill.state), detail: `${fill.quantity} @ ${fill.price ?? "—"}`,
    })) },
  ];
  return <section aria-label="선택 운용의 최근 기록">
    <h3>최근 신호·주문·체결</h3>
    {!runtime ? <EmptyRow text="선택한 운용에 연결된 실행 기록을 확인할 수 없습니다." />
      : <div className="live-activity-table" role="region" aria-label="선택 운용 기록 표 스크롤" tabIndex={0}>
        <table aria-label="선택한 운용의 최근 신호·주문·체결">
          <thead><tr><th scope="col">유형</th><th scope="col">시각</th><th scope="col">종목</th><th scope="col">결과</th><th scope="col">상세</th></tr></thead>
          <tbody>{groups.map(({ label, rows }) => rows.length ? rows.map((row, index) => <tr key={`${label}:${row.id || index}`}>
            <th scope="row">{label}</th><td>{row.when}</td><td>{row.symbol || "—"}</td>
            <td><StatusPill tone={row.tone || "neutral"}>{row.result}</StatusPill></td><td>{row.detail || "—"}</td>
          </tr>) : <tr key={label}><th scope="row">{label}</th><td colSpan={4}>이 운용에 연결된 최근 기록 없음</td></tr>)}</tbody>
        </table>
      </div>}
  </section>;
}

function isCryptoStrategy(strategy) {
  const text = `${strategy.asset ?? ""} ${strategy.symbol ?? ""}`.toLowerCase();
  return ["crypto", "coin", "btc", "eth", "usdt", "코인"].some((token) => text.includes(token));
}


function runtimeResultLabel(row) {
  if (!row) return "시작·중지 요청 없음";
  if (row.runtimeStopped && row.partial) return "운용 중지 확인 · 주문 대조 필요";
  const action = row.kind === "start" ? "운용 시작" : "운용 중지";
  const state = row.partial ? "후속 확인 필요" : row.unknown ? "결과 미확인"
    : row.observed ? "상태 확인" : row.accepted ? "요청 접수" : "요청 실패";
  return `${action} · ${state}`;
}

function RuntimeActionResults({ rows, deployments, onCheck }) {
  const latest = rows.find((row) => row.unknown) || rows.at(-1);
  const checkable = latest?.unknown && latest.requestId && onCheck;
  return <div className="runtime-action-result-slot">
    <strong role="status">{runtimeResultLabel(latest)}</strong>
    <div className="live-page-status-actions">
      {checkable && <button type="button" className="mini-button"
        disabled={latest.checking === true} onClick={() => void onCheck(latest)}>
        {latest.checking ? "확인 중" : "같은 요청 결과 확인"}
      </button>}
      {latest && <details className="live-page-status-detail ts-disclosure">
        <summary>요청 상세</summary>
        <div>
          {rows.map((row) => <section key={row.requestId || `${row.kind}:${row.profileId}:${row.deploymentId}:${row.runtimeId}`}>
            <strong>{runtimeResultLabel(row)}</strong>
            {row.deploymentId && <p>{deployments.find((item) => item.id === row.deploymentId)?.name || row.deploymentId}</p>}
            <p>{runtimeOperationReason(row.reason)}</p>
            {row.unknown && row.requestId && <p>요청 ID <code>{row.requestId}</code></p>}
            {row !== latest && row.unknown && row.requestId && onCheck && <button type="button" className="mini-button"
              disabled={row.checking === true} onClick={() => void onCheck(row)}>
              {row.checking ? "확인 중" : "같은 요청 결과 확인"}
            </button>}
          </section>)}
        </div>
      </details>}
    </div>
  </div>;
}

function SettingNumberInput({ setting, onSave, onDraftChange, disabled = false }) {
  const [draft, setDraft] = useState(null);
  function changeDraft(value) {
    setDraft(value);
    onDraftChange?.(value);
  }
  async function commitChange(event) {
    const value = event.currentTarget.value;
    if (disabled || draft === null) return;
    if (Number(value) === Number(setting.value)) {
      changeDraft(null);
      return;
    }
    const result = await onSave(setting, value);
    if (result?.ok === true) changeDraft(null);
  }
  return <label>
    <input type="number" value={draft ?? setting.value} min={setting.min} max={setting.max} step={setting.step}
      aria-label={setting.label} aria-describedby={`setting-result-${setting.key}`} disabled={disabled}
      onChange={(event) => changeDraft(event.target.value)} onBlur={commitChange}
      onKeyDown={(event) => { if (event.key === "Enter") event.currentTarget.blur(); }} />
    <span>{setting.unit}</span>
  </label>;
}

function SettingResult({ setting, result }) {
  return <div className="setting-result-slot" id={`setting-result-${setting.key}`}>
    <div role="status"><StatusPill tone={result?.tone || "neutral"}>{result?.label || "저장 요청 없음"}</StatusPill></div>
    {result?.detail && <details className="setting-result-detail ts-disclosure">
      <summary>상세</summary>
      <p>{result.detail}</p>
    </details>}
  </div>;
}

function RiskSettingsPanel({ settings, snapshot = {}, context = {}, results, onRiskSetting }) {
  const [capitalDraft, setCapitalDraft] = useState(null);
  const capitalSetting = settings.find(setting => setting.key === "strategy_capital_limit_krw");

  return (
    <section className="panel risk-settings-panel">
      <PanelHeader title="리스크 한도 설정" />
      <div className="settings-list">
        {settings.map((setting) => (
          <div className="setting-row" key={setting.key}>
            <SlidersHorizontal size={16} />
            <div>
              <strong>{setting.label}</strong>
              <span>{setting.detail}</span>
            </div>
            <SettingNumberInput setting={setting} onSave={onRiskSetting}
              disabled={snapshot.api_connected !== true || results[`risk:${setting.key}`]?.status === "pending"}
              onDraftChange={setting === capitalSetting ? setCapitalDraft : undefined} />
            <SettingResult setting={setting} result={results[`risk:${setting.key}`]} />
          </div>
        ))}
      </div>
      {capitalSetting && <CapitalAllowance snapshot={snapshot} context={context} limit={capitalDraft ?? capitalSetting.value} />}
    </section>
  );
}

function WatchdogPanel({ watchdog, onWatchdog, className = "" }) {
  const data = watchdog ?? fallbackSnapshot.watchdog;
  const tone = statusTone(data.status);
  const statusText = data.status_label ?? data.status ?? "대기";
  const checks = data.checks ?? [];
  const metrics = [
    { label: "상태", value: statusText, tone },
    { label: "Critical", value: data.critical_count ?? 0, tone: data.critical_count ? "danger" : "success" },
    { label: "Warning", value: data.warning_count ?? 0, tone: data.warning_count ? "warning" : "success" },
    { label: "Fail-closed", value: data.trip_count ?? 0, tone: data.trip_count ? "warning" : "neutral" },
  ];

  return (
    <section className={`panel watchdog-panel ${className}`.trim()}>
      <PanelHeader title="자동 상태 점검" subtitle={`마지막 점검 ${data.last_run ?? "미실행"}`} />
      <div className="panel-action-line">
        <div>
          <strong>{data.last_action ?? "대기"}</strong>
          <span>{data.active_live ? `활성 브로커 ${data.active_brokers?.join(", ") || "-"}` : "자동화 라우트 비활성"}</span>
        </div>
        <ActionButton
          className="secondary-button"
          icon={<Radio size={16} />}
          label="자동 상태 점검"
          onClick={onWatchdog}
          status={tone === "danger" ? "error" : tone === "success" ? "success" : undefined}
        />
      </div>
      <div className="queue-grid watchdog-metrics">
        {metrics.map((item) => (
          <div {...semanticSurfaceProps(item.tone, "queue-card")} key={item.label}>
            <span>{item.label}</span>
            <strong>{item.value}</strong>
            <span className={`summary-state ${item.tone}`}>{item.tone === "success" ? "정상" : "확인"}</span>
          </div>
        ))}
      </div>
      <div className="risk-grid watchdog-grid">
        {checks.map((check) => (
          <SharedStatusRow
            className={`risk-rule ${check.status}`}
            tone={statusTone(check.status)}
            key={check.label}
            title={check.label}
            detail={check.detail}
            value={check.value}
          />
        ))}
        {!checks.length && <EmptyRow text="아직 Watchdog 점검 결과가 없습니다." />}
      </div>
    </section>
  );
}

function OrderQueueSummaryPanel({ summary }) {
  const items = [
    { label: "전체 주문", value: summary.total, tone: summary.total ? "info" : "neutral" },
    { label: "차단", value: summary.blocked, tone: summary.blocked ? "danger" : "success" },
    { label: "Dry Run", value: summary.dry_run, tone: summary.dry_run ? "success" : "neutral" },
    { label: "재시도 가능", value: summary.retryable, tone: summary.retryable ? "warning" : "neutral" },
    { label: "취소", value: summary.canceled, tone: summary.canceled ? "neutral" : "success" },
  ];
  return (
    <section className="panel order-queue-panel">
      <PanelHeader title="주문 큐 요약" />
      <div className="queue-grid">
        {items.map((item) => (
          <div {...semanticSurfaceProps(item.tone, "queue-card")} key={item.label}>
            <span>{item.label}</span>
            <strong>{item.value}</strong>
            <span className={`summary-state ${item.tone}`}>{item.tone === "success" ? "정상" : "확인"}</span>
          </div>
        ))}
      </div>
    </section>
  );
}

function RetryPolicyPanel({ policy, connected, results, onRetryPolicy, children }) {
  return (
    <section className="panel retry-policy-panel">
      <PanelHeader title="재시도 정책" />
      <p className="muted">이번 Live Trader 실행에 적용됩니다. 앱을 다시 시작하면 기본값을 사용합니다.</p>
      <div className="settings-list">
        {policy.map((setting) => (
          <div className={`setting-row ${setting.type === "boolean" && settingsBooleanValue(setting.value) ? "active" : ""}`} key={setting.key}>
            <Clock3 size={16} />
            <div>
              <strong>{setting.label}</strong>
              <span>{setting.detail}</span>
            </div>
            {setting.type === "boolean" ? (
              <ToggleSwitch
                checked={settingsBooleanValue(setting.value)}
                className="switch-label"
                label={setting.label}
                disabled={!connected || results[`retry:${setting.key}`]?.status === "pending"}
                onChange={(checked) => onRetryPolicy(setting, checked)}
              />
            ) : <SettingNumberInput setting={setting} onSave={onRetryPolicy}
              disabled={!connected || results[`retry:${setting.key}`]?.status === "pending"} />}
            <SettingResult setting={setting} result={results[`retry:${setting.key}`]} />
          </div>
        ))}
      </div>
      {children}
    </section>
  );
}

function numericDisplayValue(value) {
  const parsed = Number(String(value ?? "").replaceAll(",", "").replace(/[^0-9.+-]/g, ""));
  return Number.isFinite(parsed) ? parsed : 0;
}

function compactAllocationValue(value, currency) {
  const numeric = Number(value || 0);
  const unit = String(currency || "").toUpperCase();
  if (unit === "KRW") {
    if (numeric >= 100_000_000) return `${(numeric / 100_000_000).toFixed(1)}억`;
    if (numeric >= 10_000) return `${(numeric / 10_000).toFixed(numeric >= 1_000_000 ? 0 : 1)}만`;
    return Math.round(numeric).toLocaleString("ko-KR");
  }
  if (numeric >= 1_000_000) return `${(numeric / 1_000_000).toFixed(1)}M`;
  if (numeric >= 1_000) return `${(numeric / 1_000).toFixed(1)}K`;
  return numeric.toLocaleString("ko-KR", { maximumFractionDigits: 2 });
}

function UnifiedBrokerAccountPanel({
  accounts,
  executionEvents,
  onRefresh,
  positions,
  reconciledAt,
  refreshDisabled,
  observation,
  nowMs,
  sharedFxReference,
}) {
  const allocationAccounts = useMemo(() => liveAllocationAccounts(accounts, positions, { nowMs, preserveObserved: true }), [accounts, positions, nowMs]);
  const observedCash = observation.fresh && observation.tone !== "info" ? accounts.flatMap((account, index) => {
    const age = nowMs - Date.parse(account.observed_at);
    const maximumAge = account.observation_max_age_seconds;
    return account.lookup_status === "success" && account.account_observation_fresh === true
      && age >= 0 && Number.isFinite(maximumAge) && maximumAge > 0 && age <= maximumAge * 1000
      && account.valuation_basis !== "buying_power_only" && Number.isFinite(account.broker_cash_value)
      ? [{ id: index, label: account.broker_name, currency: account.currency, amount: account.broker_cash_value }] : [];
  }) : [];
  return (
    <>
      {observation.connected ? <AllocationWorkspace accounts={allocationAccounts} groupBy="account"
        title={observation.fresh ? "내 실계좌 구성" : "내 실계좌 구성 · 이전 관측값"}
        basis="마지막 계좌 조회 시점의 수량·시세 평가 · 실시간 평가가 아닙니다 · 현금 포함 · 선물은 증거금만 포함"
        onRefresh={onRefresh} refreshDisabled={refreshDisabled}
        updatedAt={reconciledAt ?? executionEvents?.last_poll ?? "미조회"} />
        : <section className="panel account-values-unavailable"><PanelHeader title="내 실계좌 구성" />
          <p>연결 응답 없음 · 현재 잔고와 보유 종목 미확인</p>
        </section>}
      <div className="live-shared-fx">
        <SharedFxReferencePanel snapshot={sharedFxReference} balances={observedCash} title="공유 환율·원화 참고 환산"
          note="계좌에서 확인한 외화 현금의 참고 환산입니다. 주문과 정산에는 각 거래처의 확인 절차를 적용합니다." />
      </div>
    </>
  );
}

function OperationsReportPanel({ report }) {
  return (
    <section className="panel operations-report-panel">
      <PanelHeader title="운용 리포트" subtitle={`생성 시각 ${report.generated_at}`} />
      <div className="compact-list">
        {report.sections.map((section) => (
          <div {...semanticSurfaceProps(statusTone(section.status), "compact-row report-row")} key={section.label}>
            <strong>{section.label}</strong>
            <span>{section.value} · {section.detail}</span>
            <StatusPill tone={statusTone(section.status)}>{section.status}</StatusPill>
          </div>
        ))}
      </div>
    </section>
  );
}

function LaunchReportPanel({ report, observed = false, onNavigate, snapshot = {} }) {
  const view = launchConditionPresentation(report, observed, diagnosticSafetyContext(snapshot));
  const issues = view.conditions.filter((condition) => ["danger", "warning"].includes(condition.tone));
  const otherConditions = view.conditions.filter((condition) => !issues.includes(condition));
  return (
    <section className="panel launch-report-panel">
      <PanelHeader title="일반 운용 · 조건별 진단" subtitle={`현재 저장 자료 기준 · 실제 시작 점검 이력 ${report.last_run || "미실행"}`} />
      <div {...semanticSurfaceProps(view.tone, "launch-lock")}>
        <ShieldAlert size={17} aria-hidden="true" />
        <div>
          <div className="launch-report-summary">
            <strong>{view.label}</strong>
            {view.blocked > 0 && <span>검토할 조건 {view.warnings}건</span>}
          </div>
          <span>{view.detail}</span>
        </div>
      </div>
      {issues.length > 0 && <ul className="launch-condition-issues" aria-label="저장된 시작 점검의 확인 사항">
        {issues.map((condition, index) => <li key={`${condition.label}-${index}`}>
          <strong>{condition.label} · {condition.statusLabel}</strong>
          <p>{condition.detail}</p>
          {condition.action && condition.action !== condition.detail && <p>{condition.action}</p>}
          {condition.destination && onNavigate && <button type="button" className="mini-button" onClick={() => onNavigate(condition.destination)}>관련 화면 열기</button>}
          {condition.meaning && condition.meaning !== condition.detail && <details><summary>판정 근거</summary><p>{condition.meaning}</p></details>}
        </li>)}
      </ul>}
      {otherConditions.length > 0 && <details className="doctor-history-record"><summary>저장된 조건별 검사 내역</summary><div className="live-diagnostic-table-wrap">
        <table className="live-diagnostic-table" aria-label="일반 운용 시작 조건">
          <thead><tr><th scope="col">시작 조건</th><th scope="col" className="live-diagnostic-status">상태</th><th scope="col">확인 결과</th></tr></thead>
          <tbody>{otherConditions.map((condition, index) => (
            <tr key={`${condition.label}-${index}`}>
              <th scope="row">{condition.label}</th>
              <td className="live-diagnostic-status"><StatusPill tone={condition.tone}>{condition.statusLabel}</StatusPill></td>
              <td>
                <div>{condition.detail}</div>
                {(condition.meaning || condition.action || (condition.destination && onNavigate)) && (
                  <details className="launch-condition-details">
                    <summary>확인할 일</summary>
                    {condition.meaning && <p>{condition.meaning}</p>}
                    {condition.action && <p>{condition.action}</p>}
                    {condition.destination && onNavigate && <button type="button" className="mini-button" onClick={() => onNavigate(condition.destination)}>관련 화면 열기</button>}
                  </details>
                )}
              </td>
            </tr>
          ))}</tbody>
        </table>
      </div></details>}
      {view.standbyInformation.length > 0 && (
        <details className="doctor-history-record">
          <summary>일반 운용 시작 전 기본 상태 {view.informationCount}건 · 주문 연결 시험과 별도</summary>
          <div className="live-diagnostic-table-wrap">
            <table className="live-diagnostic-table" aria-label="일반 운용 시작 전 기본 상태">
              <thead><tr><th scope="col">항목</th><th scope="col">현재 상태 안내</th></tr></thead>
              <tbody>{view.standbyInformation.map((row, index) => (
                <tr key={`${row.sourceLabel}-${index}`}><th scope="row">{row.label}</th><td>{row.detail}</td></tr>
              ))}</tbody>
            </table>
          </div>
        </details>
      )}
      {onNavigate ? <div className="panel-action-line"><button className="secondary-button" type="button" onClick={()=>onNavigate("functional-test")}>주문 연결 시험 준비로 이동</button></div> : null}
    </section>
  );
}

function LiveStrategySelectorPanel({
  automaticPromotion,
  selectedStrategy,
  onStrategyLifecycle,
  metadata,
  onMetadataSave,
}) {
  const parametersText = formatKeyValueMap(selectedStrategy?.parameters);
  const artifactLifecycle = readArtifactLifecycle(selectedStrategy, { allowRawFallback: false });
  const directConnection = selectedStrategy?.direct_execution;
  const isDirect = directConnection?.required === true;
  const isKisStandalone = directConnection?.binding?.brokerId === "kis"
    && !directConnection.binding.portfolioArtifact?.artifactId;
  const promotionStage = selectedStrategy?.promotion?.stage || selectedStrategy?.promotion_stage || "unknown";
  const normalizedStage = liveStrategyLifecycleStage(selectedStrategy);
  const execution = verifiedCanaryExecution(selectedStrategy);
  const automaticResult = (automaticPromotion?.results ?? []).find(
    (item) => item.strategyId === selectedStrategy?.strategy_id,
  );
  const lifecycleTimeline = buildLiveStrategyProgress(selectedStrategy);
  const isPaused = normalizedStage === "paused";
  const isRetired = normalizedStage === "retired";
  const canChangeLifecycle = Boolean(
    selectedStrategy?.deployment_id && selectedStrategy?.deployment_revision > 0
    && selectedStrategy?.deployment_account_binding && selectedStrategy?.deployment_strategy_reference?.contentHash,
  );
  const pausedFromLiveStage = strategyLifecycleRank(
    selectedStrategy?.lifecycle?.pausedFrom || selectedStrategy?.pausedFrom,
  ) >= strategyLifecycleRank("before-live-small");
  const resumeRevalidationRequired = liveArtifactFailureReasons(selectedStrategy).some(
    (reason) => reason.includes("resume-current-paper-live-forward-repromotion-required"),
  );
  const facts = liveOperationFacts(selectedStrategy);
  const portfolioSource = directConnection?.binding?.portfolioArtifact;
  const savedSource = portfolioSource?.contentHash ? portfolioSource
    : directConnection?.binding?.strategyArtifact ?? selectedStrategy?.deployment_strategy_reference;
  const targetWeights = directConnection?.memberTargetWeights ?? {};
  return (
    <section className="panel live-strategy-selector-panel">
      <PanelHeader title={`선택 운용 · ${facts.context.name}`} />
      {selectedStrategy ? (
        <>
          <div className="live-strategy-summary-grid">
            <MetricCard className="metric-card" label="전략" value={selectedStrategy.plugin_label || selectedStrategy.plugin} detail={selectedStrategy.strategy_id} />
            <MetricCard className="metric-card" label="대상" value={`${selectedStrategy.symbol} · ${selectedStrategy.timeframe}`} detail={selectedStrategy.asset} />
            <MetricCard className="metric-card" label="거래 경로·계좌" value={facts.route} detail={facts.account} />
            <MetricCard className="metric-card" label="사용할 자금" value={facts.capital} />
            {isDirect ? (
              <>
                <MetricCard className="metric-card" label="연결 방식" value="Backtester 직접 연결" />
                <MetricCard className="metric-card" label="배포 상태" value={liveDeploymentLifecycleLabel(selectedStrategy)}
                  detail={isKisStandalone ? "KIS 단일 전략 · 관찰용" : undefined} />
              </>
            ) : (
              <>
                <MetricCard className="metric-card" label="저장본 검증 단계" value={liveStrategyProgressLabel(selectedStrategy)} detail="원본 메타데이터에 기록된 과거 검증 단계" />
                <MetricCard className="metric-card" label="배포 운용 상태" value={liveDeploymentLifecycleLabel(selectedStrategy)} detail={`기존 배포 승인: ${executionApprovalLabel(promotionStage)} · ${execution.verified ? `현재 배포 체결 ${execution.successful}건 · 차단 ${execution.blocked}건` : "현재 배포의 체결·차단 집계 미확인"}`} />
              </>
            )}
          </div>
          {savedSource?.contentHash && <p className="live-operation-source" title={savedSource.contentHash}>
            고정 원본 {savedSource.artifactId || facts.context.strategyId} · {savedSource.contentHash.slice(0, 12)}
          </p>}
          {facts.members.length > 1 && <CompactDisclosure title={`포트폴리오 구성 ${facts.members.length}개`}>
            <div className="live-operation-table-scroll" tabIndex={0} aria-label="포트폴리오 구성">
              <table className="live-operation-table"><thead><tr><th scope="col">구성 전략</th><th scope="col">종목</th><th scope="col">주기</th><th scope="col">목표 비중</th></tr></thead>
                <tbody>{facts.members.map((member, index) => <tr key={member.strategyInstanceId || `${member.symbol}:${index}`}>
                  <th scope="row">{member.name || member.strategyId || "저장 전략"}</th>
                  <td>{member.symbol || "미확인"}</td><td>{member.timeframe || "미확인"}</td>
                  <td>{Number.isFinite(targetWeights[member.strategyInstanceId])
                    ? new Intl.NumberFormat("ko-KR", { style: "percent", maximumFractionDigits: 2 }).format(targetWeights[member.strategyInstanceId])
                    : "미확인"}</td>
                </tr>)}</tbody>
              </table>
            </div>
          </CompactDisclosure>}
          {!isDirect && <CompactDisclosure title="기존 배포 검증 기록">
            <p>기존 배포 승인 기능은 종료되었습니다. 이전 승인과 검증 기록을 확인할 수 있습니다.</p>
            <div className="strategy-lifecycle-timeline live-lifecycle-timeline" aria-label="저장본 검증 단계">
              {lifecycleTimeline.map((item) => (
                <article className={item.state} key={item.id}>
                  <span>{item.index}</span>
                  <div>
                    <strong>{item.label}</strong>
                    <em>{item.statusLabel}</em>
                  </div>
                </article>
              ))}
            </div>
            {automaticResult && (
              <div className="live-strategy-promotion-line">
                <StatusPill tone={automaticResult.action === "PROMOTE" ? "success" : automaticResult.action === "PAUSE" ? "danger" : "warning"}>
                  검증 결과 {automaticResult.action}
                </StatusPill>
              </div>
            )}
          </CompactDisclosure>}
          <div className="live-strategy-control-line">
            {isPaused ? (
              <ActionButton
                className="secondary-button"
                disabled={!canChangeLifecycle || isRetired}
                icon={<Play size={16} />}
                label="운용 설정 다시 활성화"
                onClick={() => onStrategyLifecycle?.(selectedStrategy, "resume")}
              />
            ) : (
              <ActionButton
                className="secondary-button"
                disabled={!canChangeLifecycle || isRetired}
                icon={<Pause size={16} />}
                label="운용 설정 비활성화"
                onClick={() => onStrategyLifecycle?.(selectedStrategy, "pause")}
              />
            )}
            <ActionButton
              className="danger-button"
              disabled={!canChangeLifecycle || isRetired}
              icon={<Trash2 size={16} />}
              label="운용 설정 보관"
              onClick={() => onStrategyLifecycle?.(selectedStrategy, "retire")}
            />
            {canChangeLifecycle && <small>등록 상태를 변경합니다. 실행을 중지할 때는 아래의 중지 버튼을 사용하세요.</small>}
            <span>
              {isDirect
                ? (isRetired ? "보관된 연결입니다. 실행할 수 없습니다." : isPaused ? "재개하면 원본과 계좌 연결을 다시 확인합니다."
                  : isKisStandalone ? "KIS 실거래는 이 전략을 포함한 Backtester 포트폴리오를 연결하세요."
                  : directConnection.ready !== true ? "전략 원본과 계좌 연결을 다시 확인하세요." : null)
                : isRetired
                ? "보관된 배포입니다. 신규 주문과 단계 변경이 차단됩니다."
                : isPaused && pausedFromLiveStage
                  ? "기존 배포를 재개하려면 현재 원본과 일치하는 Paper 증거 및 포트폴리오 기준을 다시 확인해야 합니다."
                  : isPaused
                    ? "비-Live 단계로 안전 재개하며 실거래 권한은 복구하지 않습니다."
                  : resumeRevalidationRequired
                    ? "이전 실거래 권한을 복구하려면 이 배포에 연결된 Paper 증거를 다시 확인하세요."
                    : "상태 변경은 현재 배포의 운용 상태에 기록됩니다."}
            </span>
          </div>
          <CompactDisclosure title="전략 기술 정보">
            <p>원본 ID: {selectedStrategy.artifact_reference?.artifactId || "미확인"} · 원본 hash: <code>{selectedStrategy.artifact_reference?.artifactHash || "미확인"}</code></p>
            {isDirect && <p>Backtester 저장본 기록: {liveStrategyProgressLabel(selectedStrategy)}</p>}
            <p>저장본 단계 표시 기준: {artifactLifecycle.source}</p>
            {artifactLifecycle.conflicts.length > 0 && <p role="status">원본 단계 표기가 서로 다릅니다: {artifactLifecycle.conflicts.join(" · ")}</p>}
            <div className="live-strategy-parameter-panel">
              <strong>배포 버전 · 전략 변수</strong>
              <span>{selectedStrategy.release?.release_id || selectedStrategy.release_id || "Release 없음"}</span>
              <pre>{parametersText || "-"}</pre>
            </div>
            {onMetadataSave && <ArtifactMetadataEditor artifactId={selectedStrategy.strategy_id} artifactType="strategy" metadata={metadata} onSave={onMetadataSave} />}
          </CompactDisclosure>
        </>
      ) : (
        <EmptyRow text="이 자산군에 표시할 전략 artifact가 없습니다." />
      )}
    </section>
  );
}

function StrategyDiscoveryToolbar({
  filters,
  onFilterChange,
  stageOptions,
  timeframeOptions,
  pluginOptions,
  failureOptions,
  visibleCount,
  totalCount,
  savedSearches,
  savedSearchId,
  savedSearchName,
  onSavedSearchNameChange,
  onSavedSearchApply,
  onSavedSearchSave,
  onSavedSearchDelete,
  searchPresetBusy,
  searchPresetResult,
  onReset,
}) {
  const activeLabels = [
    filters.query && `검색: ${filters.query}`,
    filters.stage !== "all" && `단계: ${liveStrategyPhaseLabel(filters.stage)}`,
    filters.timeframe !== "all" && `주기: ${filters.timeframe}`,
    filters.plugin !== "all" && `전략 유형: ${filters.plugin}`,
    filters.failure !== "all" && `실패 이유: ${filters.failure}`,
    filters.quick !== "all" && `빠른 필터: ${artifactQuickFilterLabel(filters.quick)}`,
  ].filter(Boolean);
  return (
    <section className="panel strategy-discovery-panel">
      <PanelHeader title="전략 찾기" />
      <div className="strategy-discovery-primary">
        <label className="strategy-discovery-search">
          <Search size={16} />
          <input
            type="search"
            value={filters.query}
            onChange={(event) => onFilterChange("query", event.target.value)}
            placeholder="이름, ID, 종목, 파라미터, 차단 사유 검색"
          />
        </label>
        <label><span>저장본 검증 단계</span><select value={filters.stage} onChange={(event) => onFilterChange("stage", event.target.value)}><option value="all">전체 단계</option>{stageOptions.map((value) => <option key={value} value={value}>{liveStrategyPhaseLabel(value)}</option>)}</select></label>
        <label><span>주기</span><select value={filters.timeframe} onChange={(event) => onFilterChange("timeframe", event.target.value)}><option value="all">전체 주기</option>{timeframeOptions.map((value) => <option key={value} value={value}>{value}</option>)}</select></label>
        <label><span>전략 유형</span><select value={filters.plugin} onChange={(event) => onFilterChange("plugin", event.target.value)}><option value="all">전체 유형</option>{pluginOptions.map((value) => <option key={value} value={value}>{value}</option>)}</select></label>
        <label><span>정렬</span><select value={filters.sort} onChange={(event) => onFilterChange("sort", event.target.value)}><option value="updated-desc">최근 갱신순</option><option value="name-asc">이름순</option><option value="stage-desc">단계 높은순</option><option value="stage-asc">단계 낮은순</option></select></label>
      </div>
      <div className="strategy-discovery-saved">
        <select aria-label="저장된 전략 검색" value={savedSearchId} onChange={(event) => onSavedSearchApply(event.target.value)}>
          <option value="">저장된 검색 불러오기</option>
          {savedSearches.map((item) => <option key={item.id} value={item.id}>{item.name} · {item.sourceApp}</option>)}
        </select>
        <input aria-label="검색 조건 이름" value={savedSearchName} onChange={(event) => onSavedSearchNameChange(event.target.value)} placeholder="검색 조건 이름" />
        <button className="secondary-button compact-button" type="button" disabled={searchPresetBusy || !savedSearchName.trim()} onClick={onSavedSearchSave}><Save size={15} />조건 저장</button>
        <button className="secondary-button compact-button icon-only trash-icon-button" type="button" disabled={searchPresetBusy || !savedSearchId}
          onClick={() => onSavedSearchDelete([savedSearchId])} aria-label="저장 검색 삭제"><Trash2 size={15} /></button>
      </div>
      {!!savedSearches.length && <SavedStrategySearchManager presets={savedSearches} busy={searchPresetBusy} onDelete={onSavedSearchDelete} />}
      {searchPresetResult && <p className="saved-strategy-search-result" role={searchPresetResult.error ? "alert" : "status"}>{searchPresetResult.message}</p>}
      <div className="artifact-quick-filters">
        {[
          ["all", "전체"],
          ["favorite", "즐겨찾기"],
          ["recent-used", "최근 사용"],
          ["recent-promoted", "기존 승인 이력"],
          ["running", "현재 실행 중"],
        ].map(([value, label]) => (
          <button className={filters.quick === value ? "active" : ""} aria-pressed={filters.quick === value} key={value} type="button" onClick={() => onFilterChange("quick", value)}>
            {value === "favorite" && <Star size={13} />}
            {label}
          </button>
        ))}
        <select value={filters.failure} onChange={(event) => onFilterChange("failure", event.target.value)} aria-label="실패 이유 필터">
          <option value="all">모든 실패 이유</option>
          {failureOptions.map((value) => <option key={value} value={value}>{value}</option>)}
        </select>
      </div>
      <div className="strategy-discovery-summary">
        <span><strong>{visibleCount}</strong> / {totalCount}개 표시</span>
        <div>{activeLabels.map((label) => <em key={label}>{label}</em>)}</div>
        <button className="secondary-button compact-button" type="button" onClick={onReset} disabled={!activeLabels.length && filters.sort === DEFAULT_STRATEGY_DISCOVERY_FILTERS.sort}>조건 초기화</button>
      </div>
    </section>
  );
}

function SavedStrategySearchManager({ presets, busy, onDelete }) {
  const [checkedIds, setCheckedIds] = useState([]);
  const header = useRef(null);
  const activeIds = presets.map(item => item.id).filter(id => checkedIds.includes(id));
  const allChecked = activeIds.length === presets.length;
  useEffect(() => {
    setCheckedIds(current => current.every(id => presets.some(item => item.id === id))
      ? current : current.filter(id => presets.some(item => item.id === id)));
  }, [presets]);
  useEffect(() => {
    header.current.indeterminate = activeIds.length > 0 && !allChecked;
  }, [activeIds.length, allChecked]);

  return <details className="ts-disclosure saved-strategy-search-manager">
    <summary>저장 검색 관리 · {presets.length}개</summary>
    <fieldset disabled={busy} aria-label="저장 검색 삭제 대상">
      <div className="saved-strategy-search-actions">
        <label><input ref={header} type="checkbox" checked={allChecked}
          onChange={event => setCheckedIds(event.target.checked ? presets.map(item => item.id) : [])} />전체 선택</label>
        <span role="status">{activeIds.length}개 선택됨</span>
        <button className="secondary-button compact-button" type="button" disabled={!activeIds.length}
          onClick={() => onDelete(activeIds)}>선택 {activeIds.length}개 삭제</button>
        <button className="secondary-button compact-button" type="button" disabled={!activeIds.length}
          onClick={() => setCheckedIds([])}>선택 해제</button>
      </div>
      <ul>{presets.map(item => <li key={item.id}><label>
        <input type="checkbox" checked={checkedIds.includes(item.id)} onChange={event => {
          const isChecked = event.target.checked;
          setCheckedIds(current => isChecked ? [...current, item.id] : current.filter(id => id !== item.id));
        }} />
        <span>{item.name} · {item.sourceApp}</span>
      </label></li>)}</ul>
    </fieldset>
  </details>;
}

function artifactMetadataKey(artifactId, artifactType = "strategy") {
  return `${artifactType === "portfolio" ? "portfolio" : "strategy"}:${String(artifactId || "").trim()}`;
}

function paginationNumbers(currentPage, totalPages) {
  if (totalPages <= 7) {
    return Array.from({ length: totalPages }, (_, index) => index + 1);
  }
  const pages = [1];
  const start = Math.max(2, currentPage - 1);
  const end = Math.min(totalPages - 1, currentPage + 1);
  if (start > 2) pages.push("gap");
  for (let page = start; page <= end; page += 1) {
    pages.push(page);
  }
  if (end < totalPages - 1) pages.push("gap");
  pages.push(totalPages);
  return pages;
}

function liveArtifactFailureReasons(artifact) {
  const permissions = artifact?.permissions && typeof artifact.permissions === "object" ? artifact.permissions : {};
  const policy = artifact?.strategy_policy && typeof artifact.strategy_policy === "object"
    ? artifact.strategy_policy
    : artifact?.strategyPolicy && typeof artifact.strategyPolicy === "object"
      ? artifact.strategyPolicy
      : {};
  return [...new Set([
    artifact?.failure_reasons,
    artifact?.failureReasons,
    artifact?.fail_reasons,
    artifact?.failure_modes,
    artifact?.failureModes,
    artifact?.blockers,
    artifact?.block_reason,
    permissions.fail_reasons,
    permissions.failReasons,
    policy.failureModes,
  ].flatMap((value) => Array.isArray(value) ? value : value ? [value] : [])
    .map((value) => String(value || "").trim())
    .filter(Boolean))];
}

function artifactMatchesQuickFilter(metadata, quick, running = false) {
  if (quick === "favorite") return metadata?.favorite === true;
  if (quick === "running") return running;
  const cutoff = Date.now() - 14 * 24 * 60 * 60 * 1000;
  if (quick === "recent-used") return Date.parse(metadata?.lastUsedAt || "") >= cutoff;
  if (quick === "recent-promoted") return Date.parse(metadata?.lastPromotedAt || "") >= cutoff;
  return true;
}

function artifactQuickFilterLabel(value) {
  return {
    favorite: "즐겨찾기",
    "recent-used": "최근 사용",
    "recent-promoted": "기존 승인 이력",
    running: "현재 실행 중",
  }[value] || "전체";
}

function liveArtifactRunning(runtime, artifactId) {
  return artifactIsRunning(runtime, artifactId);
}

function ArtifactMetadataEditor({ artifactId, artifactType, metadata, onSave, compact = false }) {
  const [tags, setTags] = useState((metadata?.tags || []).join(", "));
  const [note, setNote] = useState(metadata?.note || "");
  useEffect(() => {
    setTags((metadata?.tags || []).join(", "));
    setNote(metadata?.note || "");
  }, [artifactId, metadata?.note, metadata?.tags]);
  if (!artifactId || !onSave) return null;
  return (
    <details className={`artifact-metadata-editor ${compact ? "compact" : ""}`}>
      <summary>
        <Star size={14} fill={metadata?.favorite ? "currentColor" : "none"} />
        {metadata?.favorite ? "즐겨찾기 · 태그·메모" : "즐겨찾기·태그·메모"}
      </summary>
      <div>
        <button type="button" className="secondary-button compact-button" onClick={() => onSave(artifactId, artifactType, { favorite: !metadata?.favorite })}>
          <Star size={13} fill={metadata?.favorite ? "currentColor" : "none"} />{metadata?.favorite ? "즐겨찾기 해제" : "즐겨찾기"}
        </button>
        <label><span>태그</span><input value={tags} onChange={(event) => setTags(event.target.value)} placeholder="추세, Binance, 소액" /></label>
        <label><span>메모</span><textarea value={note} onChange={(event) => setNote(event.target.value)} maxLength={4000} /></label>
        <button type="button" className="secondary-button compact-button" onClick={() => onSave(artifactId, artifactType, {
          tags: tags.split(",").map((tag) => tag.trim()).filter(Boolean),
          note,
        })}><Save size={13} />저장</button>
      </div>
    </details>
  );
}

function uniqueStrategyDiscoveryValues(values) {
  return [...new Set(values.map((value) => String(value || "").trim()).filter(Boolean))]
    .sort((left, right) => left.localeCompare(right, "ko"));
}

function liveStrategyMatchesDiscovery(strategy, filters, metadata, running = false) {
  const query = String(filters.query || "").trim().toLocaleLowerCase();
  const stage = liveStrategyPhaseId(strategy);
  const plugin = strategy.plugin_label || strategy.plugin || "";
  const queryMatches = !query || [
    strategy.name,
    strategy.strategy_id,
    strategy.symbol,
    strategy.asset,
    strategy.timeframe,
    plugin,
    strategy.block_reason,
    strategy.permission_label,
    metadata?.note,
    ...(metadata?.tags || []),
    liveStrategyProgressLabel(strategy),
    liveStrategyPhaseLabel(stage),
    JSON.stringify(strategy.parameters || {}),
    JSON.stringify(strategy.release || {}),
  ].some((value) => String(value || "").toLocaleLowerCase().includes(query));
  return queryMatches
    && (filters.stage === "all" || stage === filters.stage)
    && (filters.timeframe === "all" || strategy.timeframe === filters.timeframe)
    && (filters.plugin === "all" || plugin === filters.plugin)
    && (filters.failure === "all" || liveArtifactFailureReasons(strategy).includes(filters.failure))
    && artifactMatchesQuickFilter(metadata, filters.quick, running);
}

function sortLiveStrategies(strategies, sort) {
  return [...strategies].sort((left, right) => {
    const leftName = left.name || left.strategy_id || "";
    const rightName = right.name || right.strategy_id || "";
    if (sort === "name-asc") return leftName.localeCompare(rightName, "ko");
    if (sort === "stage-desc") return strategyLifecycleRank(liveStrategyValidationStage(right)) - strategyLifecycleRank(liveStrategyValidationStage(left)) || leftName.localeCompare(rightName, "ko");
    if (sort === "stage-asc") return strategyLifecycleRank(liveStrategyValidationStage(left)) - strategyLifecycleRank(liveStrategyValidationStage(right)) || leftName.localeCompare(rightName, "ko");
    const leftDate = left.updated_at || left.updatedAt || left.release?.created_at || "";
    const rightDate = right.updated_at || right.updatedAt || right.release?.created_at || "";
    return String(rightDate).localeCompare(String(leftDate)) || leftName.localeCompare(rightName, "ko");
  });
}

const AUDIT_LEVEL_LABELS = { INFO: "안내", WARN: "주의", ERROR: "오류" };
const AUDIT_SCOPE_LABELS = { API: "API", ORDER: "주문", STRATEGY: "전략", RISK: "위험", SYSTEM: "시스템" };

function AuditPanel({
  audit,
  detailLabel,
  emptyText,
  onRecordTypeChange,
  recordType,
  title,
}) {
  const [query, setQuery] = useState("");
  const [channel, setChannel] = useState("all");
  const [level, setLevel] = useState("all");
  const [sort, setSort] = useState("latest");
  const [selectedLogId, setSelectedLogId] = useState("");
  const rows = audit.map((item, index) => {
    const logChannel = inferLogChannel(item);
    const rawLevel = String(item.level || "INFO").toUpperCase();
    const normalizedLevel = ["ERROR", "DANGER", "CRITICAL", "FATAL", "FAIL", "FAILED"].includes(rawLevel) ? "ERROR" : item.level === "warn" || ["WARN", "WARNING"].includes(rawLevel) ? "WARN" : "INFO";
    const displayTime = formatAuditTime(item);
    const source = item.source || item.event || item.category || "SYSTEM";
    const message = item.message || item.detail || item.reason || "-";
    return {
      id: item.event_id || `${item.timestamp || item.occurred_at || item.occurredAt || item.created_at || item.createdAt || item.time}-${index}`,
      time: displayTime,
      level: normalizedLevel,
      channel: logChannel,
      scope: logChannel,
      module: source,
      source,
      message,
      item,
      raw: `${displayTime} ${normalizedLevel} ${AUDIT_LEVEL_LABELS[normalizedLevel]} ${logChannel} ${AUDIT_SCOPE_LABELS[logChannel]} ${source} ${message} ${item.trace_id || ""}`.toLowerCase(),
    };
  });
  const channels = ["all", ...new Set(rows.map((row) => row.channel))];
  const visibleChannel = channels.includes(channel) ? channel : "all";
  const needle = query.trim().toLowerCase();
  const visibleRows = rows.filter((row) => (
    (visibleChannel === "all" || row.channel === visibleChannel)
    && (level === "all" || row.level === level)
    && (!needle || row.raw.includes(needle))
  ));
  if (sort === "oldest") visibleRows.reverse();
  const selectedLog = visibleRows.find((row) => row.id === selectedLogId) || visibleRows[0] || null;
  const handleExportLogs = () => {
    const exportRows = visibleRows.map((row) => ({
      time: row.time || "",
      scope: row.scope || "",
      level: row.level || "",
      source: row.source || "",
      message: row.message || "",
    }));
    downloadCsv(["time", "scope", "level", "source", "message"], exportRows, `live-trader-logs-${dateStamp()}.csv`);
  };

  return (
    <section className="panel audit-panel">
      <h2 className="ts-sr-only">{title}</h2>
      <MasterDetailLog
        className={`logs-workbench audit-log-workspace${visibleRows.length ? "" : " is-empty"}`}
        classes={{
          detailPane: "log-detail-panel audit-log-detail",
          list: "table-scroll compact-table logs-table",
        }}
        detailAriaLabel={`선택한 ${detailLabel}`}
        detailHeader={<h3>{detailLabel}</h3>}
        emptyList={(
          <table aria-label={`${title} 목록`} role="grid">
            <thead>
              <tr>
                <th>시간</th>
                <th>범위</th>
                <th>중요도</th>
                <th>출처</th>
                <th>메시지</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td colSpan={5}>
                  <EmptyRow text={emptyText} />
                </td>
              </tr>
            </tbody>
          </table>
        )}
        getItemKey={(row) => row.id}
        itemRole="row"
        items={visibleRows}
        listAriaLabel={`${title} 목록`}
        onSelectedKeyChange={(key) => setSelectedLogId(key)}
        renderDetail={(row) => {
          const detailFields = auditDetailFields(row.item);
          const payload = formatAuditPayload(row.item);
          return (
            <>
              <p>{row.message}</p>
              <OperatorNoteEditor key={row.item.operatorRecordKey || row.id} recordKey={row.item.operatorRecordKey} />
              <dl>
                <div><dt>시각</dt><dd>{row.time}</dd></div>
                <div><dt>범위 · 중요도</dt><dd><span className={`scope-pill scope-${logToken(row.scope)}`}>{AUDIT_SCOPE_LABELS[row.scope]}</span> · <span className={`level-pill level-${logToken(row.level)}`}>{AUDIT_LEVEL_LABELS[row.level]}</span></dd></div>
                <div><dt>출처</dt><dd>{row.source}</dd></div>
                <div><dt>실행 회차</dt><dd>{row.item.session_id || row.item.sessionId || "-"}</dd></div>
                <div><dt>운용 배포</dt><dd>{row.item.deployment_id || row.item.deploymentId || "-"}</dd></div>
                <div><dt>전략 · 종목</dt><dd>{row.item.strategy_id || "-"} · {row.item.symbol || "-"}</dd></div>
                <div><dt>주문</dt><dd>{row.item.order_id || row.item.orderId || "-"}</dd></div>
                <div><dt>연결 추적</dt><dd>{row.item.correlation_id || row.item.trace_id || "-"}</dd></div>
                {detailFields.map((field) => <div key={field.label}><dt>{field.label}</dt><dd>{field.value}</dd></div>)}
              </dl>
              {(row.item.stack_trace || row.item.stackTrace) && <pre>{row.item.stack_trace || row.item.stackTrace}</pre>}
              {payload ? <><h4>원본 자료</h4><pre>{payload}</pre></> : null}
            </>
          );
        }}
        renderList={({ items, selectedKey, getItemProps }) => (
          <table aria-label={`${title} 목록`} role="grid">
            <thead>
              <tr>
                <th>시간</th>
                <th>범위</th>
                <th>중요도</th>
                <th>출처</th>
                <th>메시지</th>
              </tr>
            </thead>
            <tbody>
              {items.map((row, index) => (
                  <tr
                    {...getItemProps(row, index, { className: selectedKey === row.id ? "is-selected" : "" })}
                    key={row.id}
                  >
                    <td>{row.time}</td>
                    <td><span className={`scope-pill scope-${logToken(row.scope)}`}>{AUDIT_SCOPE_LABELS[row.scope]}</span></td>
                    <td><span className={`level-pill level-${logToken(row.level)}`}>{AUDIT_LEVEL_LABELS[row.level]}</span></td>
                    <td>{row.source}</td>
                    <td className="log-message-cell" title={row.message}>{row.message}</td>
                  </tr>
              ))}
            </tbody>
          </table>
        )}
        selectedKey={selectedLog?.id || ""}
        toolbar={(
          <div className="logs-toolbar">
            <select
              aria-label="기록 종류"
              value={recordType}
              onChange={(event) => {
                setChannel("all");
                setSelectedLogId("");
                onRecordTypeChange(event.currentTarget.value);
              }}
            >
              <option value="incidents">감사 기록</option>
              <option value="audit">기술 로그</option>
            </select>
            <label className="search-box logs-search ts-input-frame">
              <input aria-label={`${title} 검색`} value={query} onChange={(event) => setQuery(event.currentTarget.value)} placeholder="메시지·범위·작업명 검색" />
              <Search size={18} />
            </label>
            <select aria-label={`${title} 채널 필터`} value={visibleChannel} onChange={(event) => setChannel(event.currentTarget.value)}>
              {channels.map((item) => (
                <option value={item} key={item}>
                  {item === "all" ? "전체 범위" : AUDIT_SCOPE_LABELS[item]}
                </option>
              ))}
            </select>
            <select aria-label={`${title} 레벨 필터`} value={level} onChange={(event) => setLevel(event.currentTarget.value)}>
              <option value="all">전체 중요도</option>
              {Object.entries(AUDIT_LEVEL_LABELS).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select>
            <select aria-label={`${title} 정렬`} value={sort} onChange={(event) => setSort(event.currentTarget.value)}>
              <option value="latest">최신순</option>
              <option value="oldest">오래된순</option>
            </select>
            <button className="logs-export-button" type="button" onClick={handleExportLogs} disabled={!visibleRows.length}>
              <Download size={16} />
              CSV
            </button>
            <span>{visibleRows.length.toLocaleString()} / {rows.length.toLocaleString()}개</span>
          </div>
        )}
      />
    </section>
  );
}

const AUDIT_PAYLOAD_SECRET_KEY = /(authorization|api[-_]?key|secret|password|passwd|token|credential|private[-_]?key|chat[-_]?id)/i;

function firstAuditValue(item, ...keys) {
  for (const key of keys) {
    const value = item?.[key];
    if (value !== undefined && value !== null && String(value).trim() !== "") return String(value);
  }
  return "";
}

function auditDetailFields(item = {}) {
  return [
    { label: "판단", value: firstAuditValue(item, "decision") },
    { label: "상태", value: firstAuditValue(item, "state") },
    { label: "사유", value: firstAuditValue(item, "reason") },
    { label: "위험 조건", value: firstAuditValue(item, "risk_gate", "riskGate") },
    { label: "Run ID", value: firstAuditValue(item, "run_id", "runId") },
    { label: "Passport ID", value: firstAuditValue(item, "passport_id", "passportId") },
  ].filter((field) => field.value);
}

function sanitizeAuditPayload(value, depth = 0) {
  if (depth >= 5) return "[depth limited]";
  if (Array.isArray(value)) return value.slice(0, 30).map((item) => sanitizeAuditPayload(item, depth + 1));
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).slice(0, 60).map(([key, item]) => [
        key,
        AUDIT_PAYLOAD_SECRET_KEY.test(key) ? "[redacted]" : sanitizeAuditPayload(item, depth + 1),
      ]),
    );
  }
  if (typeof value === "string") return value.length > 600 ? `${value.slice(0, 600)}…` : value;
  return value;
}

function formatAuditPayload(item = {}) {
  let payload = item.payload ?? item.payload_json ?? item.payloadJson;
  if (payload === undefined || payload === null || payload === "") return "";
  if (typeof payload === "string") {
    try {
      payload = JSON.parse(payload);
    } catch {
      payload = payload.length > 2000 ? `${payload.slice(0, 2000)}…` : payload;
    }
  }
  try {
    const text = JSON.stringify(sanitizeAuditPayload(payload), null, 2);
    return text.length > 5000 ? `${text.slice(0, 5000)}\n…` : text;
  } catch {
    return "[payload를 표시할 수 없습니다.]";
  }
}

function logToken(value = "") {
  return String(value || "unknown").trim().toLowerCase().replace(/[^a-z0-9가-힣]+/g, "-").replace(/^-+|-+$/g, "") || "unknown";
}

function inferLogChannel(item) {
  const text = `${item.source ?? item.event ?? ""} ${item.message ?? item.detail ?? ""} ${item.category ?? ""}`.toLowerCase();
  if (text.includes("주문") || text.includes("order")) return "ORDER";
  if (text.includes("api") || text.includes("broker") || text.includes("kis") || text.includes("binance")) return "API";
  if (text.includes("전략") || text.includes("contract") || text.includes("artifact")) return "STRATEGY";
  if (text.includes("risk") || text.includes("리스크") || item.level === "danger") return "RISK";
  return "SYSTEM";
}

function StatusRow({ label, status, detail, value }) {
  const tone = statusTone(status);
  const statusLabel = status === "pass" ? "통과" : status === "warn" ? "주의" : status === "fail" ? "조치" : status === "na" ? "해당 없음" : status;
  return (
    <SharedStatusRow
      className={`status-row ${status}`}
      tone={tone}
      title={label}
      detail={value ? `${value} · ${detail}` : detail}
      badge={<StatusPill aria-label={`상태: ${statusLabel}`} tone={tone}>{statusLabel}</StatusPill>}
    />
  );
}

function EmptyRow({ text }) {
  return (
    <EmptyState className="empty-row" icon={<TerminalSquare size={16} />} message={text} />
  );
}

export default App;
