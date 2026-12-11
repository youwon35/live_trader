import { observeTaskResponse, observeTaskError } from "../../../packages/design/task-notifications.js";
import { createMarketGapCoordinator } from "./marketGapPreparation.js";
import { createKisPreparationCoordinator } from "./kisNativePreparation.js";

export const API_DEFAULT_TIMEOUT_MS = 15_000;
export const BROKER_REFRESH_TIMEOUT_MS = 45_000;

export const SAFETY_CONFIRMATION_ACTIONS = Object.freeze({
  PAPER_CANDIDATE_REVIEW: "PAPER_CANDIDATE_REVIEW",
  KILL_SWITCH_OFF: "KILL_SWITCH_OFF",
  DRY_RUN_OFF: "DRY_RUN_OFF",
  NEW_ENTRIES_BLOCKED_OFF: "NEW_ENTRIES_BLOCKED_OFF",
  RUNTIME_START: "RUNTIME_START",
  FUNCTIONAL_TEST_START: "FUNCTIONAL_TEST_START",
  UPBIT_FUNCTIONAL_START: "UPBIT_FUNCTIONAL_START",
  UPBIT_FUNCTIONAL_STOP: "UPBIT_FUNCTIONAL_STOP",
  UPBIT_FUNCTIONAL_RECOVER: "UPBIT_FUNCTIONAL_RECOVER",
  BINANCE_SPOT_FUNCTIONAL_START: "BINANCE_SPOT_FUNCTIONAL_START",
  BINANCE_SPOT_FUNCTIONAL_STOP: "BINANCE_SPOT_FUNCTIONAL_STOP",
  BINANCE_SPOT_FUNCTIONAL_RECOVER: "BINANCE_SPOT_FUNCTIONAL_RECOVER",
  BINANCE_FUTURES_FILL_SOAK_START: "BINANCE_FUTURES_FILL_SOAK_START",
});

let safetyConfirmationPresenter = null;
let activeSafetyConfirmationFlow = null;
let kisPreparationPresenter = null;
const kisPreparations = createKisPreparationCoordinator({ request,
  onProgress: (value) => kisPreparationPresenter?.(value),
});
export function registerKisPreparationPresenter(presenter) {
  kisPreparationPresenter = presenter;
  return () => { if (kisPreparationPresenter === presenter) kisPreparationPresenter = null; };
}
export function cancelKisStartPreparation(scopeKey) { return kisPreparations.cancel(scopeKey); }
export function cancelAllKisStartPreparations(reason = "설정 또는 실행 상태가 변경되어 준비를 취소했습니다.") {
  return kisPreparations.cancelAll(reason);
}
let marketGapPresenter = null;
const marketGapScopes = new Map();
const marketGapPreparations = createMarketGapCoordinator({
  begin: (body) => request("/api/preparation/market-gaps/begin", { method: "POST", body, timeoutMs: 15000 }),
  status: (id) => request(`/api/preparation/market-gaps/status?preparationId=${encodeURIComponent(id)}`, { timeoutMs: 5000 }),
  cancelRemote: (id) => request("/api/preparation/market-gaps/cancel", { method: "POST", body: { preparationId: id }, timeoutMs: 5000 }),
  onView: (view) => marketGapPresenter?.(view),
});
export function registerMarketGapPresenter(presenter) { marketGapPresenter = presenter; return () => { if (marketGapPresenter === presenter) marketGapPresenter = null; }; }
export const continueMarketGapPreparation = (key) => marketGapPreparations.accept(key);
export function cancelMarketGapPreparation(key) {
  marketGapScopes.delete(key);
  return marketGapPreparations.cancel(key);
}
export function cancelAllMarketGapPreparations() {
  marketGapScopes.clear();
  return marketGapPreparations.cancelAll();
}
export async function prepareMarketGapsForStart(selection, { accountKey, label, continueStart }) {
  const scopeKey = String(accountKey);
  if (marketGapScopes.has(scopeKey)) {
    throw new ApiRequestError("이 계좌의 체결 공백 확인 또는 정리가 진행 중입니다.", "MARKET_GAP_IN_PROGRESS");
  }
  const scope = { deploymentId: selection.deployment_id };
  marketGapScopes.set(scopeKey, scope);
  try {
    return await marketGapPreparations.run({ scopeKey, label, body: selection, continueStart });
  } finally {
    if (marketGapScopes.get(scopeKey) === scope) marketGapScopes.delete(scopeKey);
  }
}
let functionalHttpSessionFlight = null;
let functionalHttpSessionGeneration = 0;
async function trustedFunctionalHttpHeaders(method, observeFlight = () => {}) {
  if (["GET", "HEAD", "OPTIONS"].includes(String(method || "GET").toUpperCase())) {
    return {};
  }
  if (!functionalHttpSessionFlight) {
    const flight = { generation: ++functionalHttpSessionGeneration, state: "PENDING", promise: null };
    functionalHttpSessionFlight = flight;
    flight.promise = (async () => {
      const bridge = globalThis.window?.pywebview?.api;
      if (typeof bridge?.functional_http_session !== "function") {
        throw new ApiRequestError(
          "네이티브 앱 안전 세션을 확인할 수 없습니다.",
          "TRUSTED_APP_SESSION_UNAVAILABLE",
        );
      }
      const value = await bridge.functional_http_session();
      if (
        value?.ok !== true
        || value?.available !== true
        || value?.csrfHeader !== "X-LiveTrader-CSRF"
        || typeof value?.csrfToken !== "string"
        || value.csrfToken.length < 40
        || Object.hasOwn(value, "appSessionToken")
      ) {
        throw new ApiRequestError(
          "네이티브 앱 안전 세션을 확인할 수 없습니다.",
          "TRUSTED_APP_SESSION_UNAVAILABLE",
        );
      }
      flight.state = "VALIDATED";
      return value.csrfToken;
    })();
  }
  const flight = functionalHttpSessionFlight;
  observeFlight(flight);
  try {
    const csrfToken = await flight.promise;
    if (functionalHttpSessionFlight !== flight) {
      throw new ApiRequestError("네이티브 앱 안전 세션을 다시 확인해 주세요.", "TRUSTED_APP_SESSION_REPLACED");
    }
    return { "X-LiveTrader-CSRF": csrfToken };
  } catch (error) {
    // WebView can expose the bridge shortly after the first render. Do not
    // permanently cache an unavailable/rejected bridge; every attempt remains
    // fail-closed until a valid native CSRF value is returned.
    flight.state = "FAILED";
    if (functionalHttpSessionFlight === flight) functionalHttpSessionFlight = null;
    throw error;
  }
}

export class ApiRequestError extends Error {
  constructor(message, code, options = {}) {
    super(message, options);
    this.name = "ApiRequestError";
    this.code = code;
    this.details = options.details;
    this.status = options.status;
    this.reasonCode = options.reasonCode;
  }
}

export function isApiRequestTimeout(error) {
  return error?.code === "TIMEOUT";
}

export function isApiConnectionFailure(error) {
  return error?.code === "NETWORK";
}

export function isSafetyConfirmationCancelled(error) {
  return [
    "SAFETY_CONFIRMATION_CANCELLED",
    "SAFETY_CONFIRMATION_EXPIRED",
  ].includes(error?.code);
}

export function registerSafetyConfirmationPresenter(presenter) {
  if (typeof presenter !== "function") {
    throw new TypeError("safety confirmation presenter must be a function");
  }
  safetyConfirmationPresenter = presenter;
  return () => {
    if (safetyConfirmationPresenter === presenter) safetyConfirmationPresenter = null;
  };
}

function normalizedSafetyChallenge(response, action) {
  const raw = response?.challenge && typeof response.challenge === "object"
    ? response.challenge
    : response;
  const challengeId = String(raw?.challengeId || "");
  const token = String(raw?.token || "");
  const expectedPhrase = String(raw?.expectedPhrase || "");
  const expiresAt = String(raw?.expiresAt || "");
  const expiresAtMs = Date.parse(expiresAt);
  if (!challengeId || !token || !expectedPhrase || !Number.isFinite(expiresAtMs)) {
    throw new ApiRequestError(
      "2단계 안전 확인 challenge 응답이 올바르지 않습니다.",
      "SAFETY_CONFIRMATION_INVALID",
    );
  }
  const metadataSource = response && typeof response === "object" ? response : {};
  const metadata = Object.fromEntries(
    [
      "approvalId",
      "candidateHash",
      "permitExpiresAt",
      "recoveryId",
      "sessionId",
      "recoveryExpiresAt",
      "bootstrapId",
      "bootstrapHash",
      "sessionNonceHash",
      "codeHash",
      "accountFingerprint",
      "bindingHash",
    ]
      .filter((key) => typeof metadataSource[key] === "string" && metadataSource[key])
      .map((key) => [key, metadataSource[key]]),
  );
  return {
    action,
    challengeId,
    token,
    expectedPhrase,
    expiresAt,
    expiresAtMs,
    displayContext: raw?.displayContext && typeof raw.displayContext === "object"
      ? raw.displayContext
      : {},
    metadata,
  };
}

async function runWithSafetyConfirmation(action, context, mutation) {
  if (typeof safetyConfirmationPresenter !== "function") {
    throw new ApiRequestError(
      "2단계 안전 확인 화면을 사용할 수 없습니다.",
      "SAFETY_CONFIRMATION_UI_UNAVAILABLE",
    );
  }
  if (activeSafetyConfirmationFlow) {
    throw new ApiRequestError(
      "다른 2단계 안전 확인이 진행 중입니다.",
      "SAFETY_CONFIRMATION_BUSY",
    );
  }

  const flow = (async () => {
    const response = await request("/api/safety-confirmation/challenge", {
      method: "POST",
      body: { action, context },
    });
    if (response?.ok === false) {
      throw new ApiRequestError(
        response.reason || "서버가 2단계 안전 확인 발급을 거부했습니다.",
        "SAFETY_CONFIRMATION_REJECTED",
        { details: response },
      );
    }
    const challenge = normalizedSafetyChallenge(response, action);
    if (Date.now() >= challenge.expiresAtMs) {
      throw new ApiRequestError(
        "2단계 안전 확인이 만료되었습니다. 다시 시작하세요.",
        "SAFETY_CONFIRMATION_EXPIRED",
      );
    }
    const decision = await safetyConfirmationPresenter({
      action: challenge.action,
      challengeId: challenge.challengeId,
      expectedPhrase: challenge.expectedPhrase,
      expiresAt: challenge.expiresAt,
      displayContext: challenge.displayContext,
    });
    if (decision?.confirmed !== true) {
      throw new ApiRequestError(
        decision?.expired
          ? "2단계 안전 확인이 만료되었습니다. 다시 시작하세요."
          : "2단계 안전 확인이 취소되었습니다.",
        decision?.expired
          ? "SAFETY_CONFIRMATION_EXPIRED"
          : "SAFETY_CONFIRMATION_CANCELLED",
      );
    }
    if (Date.now() >= challenge.expiresAtMs) {
      throw new ApiRequestError(
        "2단계 안전 확인이 만료되었습니다. 다시 시작하세요.",
        "SAFETY_CONFIRMATION_EXPIRED",
      );
    }
    const typedPhrase = String(decision.typedPhrase || "");
    if (typedPhrase !== challenge.expectedPhrase) {
      throw new ApiRequestError(
        "서버가 요구한 확인 문구와 일치하지 않습니다.",
        "SAFETY_CONFIRMATION_PHRASE_MISMATCH",
      );
    }
    return mutation({
      challengeId: challenge.challengeId,
      token: challenge.token,
      typedPhrase,
    }, challenge.metadata);
  })();

  activeSafetyConfirmationFlow = flow;
  try {
    return await flow;
  } finally {
    if (activeSafetyConfirmationFlow === flow) activeSafetyConfirmationFlow = null;
  }
}

function safetyConfirmationPayload(confirmation) {
  return confirmation
    ? {
        safety_confirmation: {
          challengeId: confirmation.challengeId,
          token: confirmation.token,
          typedPhrase: confirmation.typedPhrase,
        },
      }
    : {};
}

export async function safetyConfirmationValuesDigest(values) {
  const source = values && typeof values === "object" && !Array.isArray(values) ? values : {};
  const sortedValues = Object.fromEntries(
    Object.keys(source).sort().map((key) => [key, source[key]]),
  );
  const canonicalJson = JSON.stringify(sortedValues);
  const subtle = globalThis.crypto?.subtle;
  if (typeof globalThis.TextEncoder !== "function" || typeof subtle?.digest !== "function") {
    throw new ApiRequestError(
      "실전 주문 설정을 안전하게 봉인할 SHA-256 기능을 사용할 수 없습니다.",
      "SAFETY_CONFIRMATION_DIGEST_UNAVAILABLE",
    );
  }
  const digest = await subtle.digest("SHA-256", new TextEncoder().encode(canonicalJson));
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export async function getSnapshot() {
  const snapshot = await request("/api/snapshot");
  const record = value => value !== null && typeof value === "object" && !Array.isArray(value);
  const flags = ["dry_run", "kill_switch", "new_entries_blocked", "operator_confirmed"];
  const rows = ["readiness", "brokers", "strategies", "accounts", "orders", "positions"];
  // Missing safety flags must never become false through UI truthiness checks.
  // Optional capabilities remain optional for compatible server versions.
  if (!record(snapshot) || snapshot.ok === false
      || flags.some(key => typeof snapshot[key] !== "boolean")
      || rows.some(key => !Array.isArray(snapshot[key]) || snapshot[key].some(item => !record(item)))
      || !record(snapshot.summary)
      || typeof snapshot.mode !== "string" || !snapshot.mode.trim()
      || typeof snapshot.generated_at !== "string" || !snapshot.generated_at.trim()) {
    throw new ApiRequestError(
      "현재 상태 응답이 불완전합니다. 연결 상태와 주문 조건을 다시 확인하는 중입니다.",
      "INVALID_RESPONSE",
    );
  }
  return snapshot;
}

export async function getTelegramConnection() {
  return request("/api/telegram/connection");
}

export async function getTelegramDeliveryStatus() {
  return request("/api/telegram");
}

export async function getNotificationCenterState() {
  return request("/api/notification-center/state", { timeoutMs: 4000 });
}

export async function writeNotificationCenterState(state) {
  return request("/api/notification-center/state", { method: "POST", body: { state }, timeoutMs: 4000 });
}

export async function getUiSettings() {
  return request("/api/ui-settings");
}

export async function saveUiSettings(settings) {
  return request("/api/ui-settings", { method: "POST", body: settings });
}

export async function loadSharedSearchPresets() {
  return request("/api/search-presets");
}

export async function migrateSharedSearchPresets(presets) {
  return request("/api/search-presets", { method: "POST", body: { presets, migrationOnly: true } });
}

export async function saveSharedSearchPreset(upsertPreset) {
  return request("/api/search-presets", { method: "POST", body: { upsertPreset } });
}

export async function removeSharedSearchPresets(removeIds) {
  return request("/api/search-presets", { method: "POST", body: { removeIds } });
}

export async function loadArtifactMetadata() {
  return request("/api/artifact-metadata");
}

export async function updateArtifactMetadata(artifactId, artifactType, changes) {
  return request("/api/artifact-metadata", { method: "POST", body: { artifactId, artifactType, changes } });
}

export async function getEnvSettings() {
  return request("/api/env-settings");
}

export async function saveEnvSettings(values, confirmed = false) {
  void cancelAllMarketGapPreparations();
  void cancelAllKisStartPreparations();
  return request("/api/env-settings", {
    method: "POST", body: { values, confirmed },
  });
}

export async function setMode(mode) {
  return request("/api/mode", { method: "POST", body: { mode } });
}

export async function setFlag(name, value, confirmed = false) {
  void cancelAllMarketGapPreparations();
  void cancelAllKisStartPreparations();
  const mutation = (confirmation) => request("/api/flag", {
    method: "POST",
    body: { name, value, confirmed, ...safetyConfirmationPayload(confirmation) },
  });
  const safetyAction = value === false
    ? {
        kill_switch: SAFETY_CONFIRMATION_ACTIONS.KILL_SWITCH_OFF,
        dry_run: SAFETY_CONFIRMATION_ACTIONS.DRY_RUN_OFF,
        new_entries_blocked: SAFETY_CONFIRMATION_ACTIONS.NEW_ENTRIES_BLOCKED_OFF,
      }[name]
    : null;
  return safetyAction
    ? runWithSafetyConfirmation(safetyAction, { name, value: false }, mutation)
    : mutation(null);
}

export function nativeEmergencyStopAvailable() {
  return typeof globalThis.window?.pywebview?.api?.engage_emergency_stop === "function";
}

export async function engageNativeEmergencyStop(reason = "operator global Kill Switch") {
  void cancelAllMarketGapPreparations();
  void cancelAllKisStartPreparations("긴급정지가 요청되어 준비를 취소했습니다.");
  const bridge = globalThis.window?.pywebview?.api;
  if (typeof bridge?.engage_emergency_stop !== "function") {
    throw new ApiRequestError(
      "독립 긴급정지 브리지를 사용할 수 없습니다. Live Trader 데스크톱에서 다시 시도하세요.",
      "EMERGENCY_BRIDGE_UNAVAILABLE",
    );
  }
  let result;
  try {
    result = await bridge.engage_emergency_stop(reason);
  } catch (error) {
    throw new ApiRequestError(
      "독립 긴급정지 브리지 호출에 실패했습니다.",
      "EMERGENCY_BRIDGE_FAILED",
      { cause: error },
    );
  }
  if (result?.ok !== true || result?.active !== true || result?.durable !== true) {
    throw new ApiRequestError(
      result?.reason || "독립 긴급정지 래치를 기록하지 못했습니다.",
      "EMERGENCY_LATCH_FAILED",
      { details: result && typeof result === "object" ? result : undefined },
    );
  }
  return result;
}

export async function getNativeEmergencyStopStatus() {
  const bridge = globalThis.window?.pywebview?.api;
  const available = nativeEmergencyStopAvailable();
  if (typeof bridge?.emergency_stop_status !== "function") {
    return {
      available,
      status_available: false,
      active: false,
      durable: false,
      status: "unavailable",
    };
  }
  try {
    const result = await bridge.emergency_stop_status();
    if (!result || typeof result !== "object") {
      return {
        available,
        status_available: false,
        active: false,
        durable: false,
        status: "invalid-response",
      };
    }
    return {
      ...result,
      available,
      status_available: true,
      active: result.active === true,
      durable: result.durable === true,
      status: String(result.status || "unknown"),
    };
  } catch (error) {
    return {
      available,
      status_available: false,
      active: false,
      durable: false,
      status: "read-failed",
      reason: error instanceof Error ? error.message : "native emergency status read failed",
    };
  }
}

export async function setAutomationProfile(profileId, enabled, provider, mode) {
  return request("/api/automation", { method: "POST", body: { profile_id: profileId, enabled, provider, mode } });
}

export async function setRiskSetting(name, value) {
  void cancelAllMarketGapPreparations();
  void cancelAllKisStartPreparations();
  return request("/api/risk-setting", { method: "POST", body: { name, value } });
}

export async function setChecklistItem(name, value) {
  return request("/api/checklist", { method: "POST", body: { name, value } });
}

export async function setRetryPolicy(name, value) {
  return request("/api/retry-policy", { method: "POST", body: { name, value } });
}

export async function retryOrder(orderId) {
  return request("/api/order-retry", { method: "POST", body: { order_id: orderId } });
}

export async function cancelOrder(orderId) {
  return request("/api/order-cancel", { method: "POST", body: { order_id: orderId } });
}

export async function runBrokerCheck(brokerId) {
  return request("/api/broker-check", { method: "POST", body: { broker_id: brokerId } });
}

export async function runReconciliation(options = {}) {
  return request("/api/reconcile", {
    method: "POST",
    body: {
      refresh_brokers: options.refreshBrokers !== false,
      include_snapshot: options.includeSnapshot !== false,
      display_only: options.displayOnly === true,
    },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function seedProgramLedgerBaseline(confirmed = false) {
  return request("/api/program-ledger-baseline", { method: "POST", body: { confirmed } });
}

export async function syncExecutionEvents(brokerId = "all", options = {}) {
  return request("/api/execution-events", {
    method: "POST",
    body: {
      broker_id: brokerId,
      force_snapshot: options.forceSnapshot,
      include_snapshot: options.includeSnapshot !== false,
      display_only: options.displayOnly === true,
    },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function runFinalPreflight(deploymentId = "", strategyId = "") {
  return request("/api/preflight", {
    method: "POST",
    body: { deployment_id: deploymentId, strategy_id: strategyId },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function previewBinanceFuturesSettings(
  symbol = "ETHUSDT",
  marginType = "ISOLATED",
  leverage = 1,
) {
  return request("/api/binance-futures-settings/preview", {
    method: "POST",
    body: { symbol, margin_type: marginType, leverage },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function applyBinanceFuturesSettings(
  confirmationToken,
  confirmed = false,
) {
  return request("/api/binance-futures-settings/apply", {
    method: "POST",
    body: { confirmation_token: confirmationToken, confirmed },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function previewBinanceFuturesOrderRisk(payload = {}) {
  return request("/api/binance-futures-risk/preview", {
    method: "POST",
    body: payload,
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function previewBinanceFuturesFillSoak(symbol = "ETHUSDT") {
  return request("/api/binance-futures-fill-soak/preview", {
    method: "POST",
    body: { symbol },
    timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
  });
}

export async function startBinanceFuturesFillSoak(
  confirmationToken,
  confirmed = false,
  context = {},
) {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.BINANCE_FUTURES_FILL_SOAK_START,
    { symbol: String(context.symbol || "") },
    (confirmation) => request("/api/binance-futures-fill-soak/start", {
      method: "POST",
      body: {
        confirmation_token: confirmationToken,
        confirmed,
        ...safetyConfirmationPayload(confirmation),
      },
      timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
    }),
  );
}

export async function stopBinanceFuturesFillSoak() {
  return request("/api/binance-futures-fill-soak/stop", {
    method: "POST",
    body: {},
    timeoutMs: 15000,
  });
}

export async function previewUpbitSmokeOrder(strategyId, notionalKrw = 5000) {
  return request("/api/upbit-smoke-preview", {
    method: "POST",
    body: { strategy_id: strategyId, notional_krw: notionalKrw },
  });
}

export async function submitUpbitSmokeOrder(confirmationToken, confirmed = false) {
  return request("/api/upbit-smoke-submit", {
    method: "POST",
    body: { confirmation_token: confirmationToken, confirmed },
  });
}

export async function refreshUpbitSmokeOrder() {
  return request("/api/upbit-smoke-refresh", { method: "POST", body: {} });
}

export async function exportAudit(format) {
  return request("/api/audit-export", { method: "POST", body: { format } });
}

export async function submitTestIntent() {
  return request("/api/test-intent", { method: "POST", body: {} });
}

export async function runPolicyReplay(payload = {}) {
  return request("/api/policy-replay", { method: "POST", body: payload });
}

export async function runShadowLive(payload = {}) {
  return request("/api/shadow-live", { method: "POST", body: payload });
}

export async function runRecoveryDrill() {
  return request("/api/recovery-drill", { method: "POST", body: {} });
}

export async function getValidationSmallLive() {
  return request("/api/validation-small-live", { timeoutMs: 15000 });
}

export async function evaluateValidationSmallLive(validationStrategyInstanceId) {
  return request("/api/validation-small-live/evaluate", {
    method: "POST",
    body: {
      validation_strategy_instance_id: validationStrategyInstanceId,
    },
    timeoutMs: 30000,
  });
}

function requiredChallengeMetadata(metadata, field, action) {
  const value = String(metadata?.[field] || "").trim();
  if (!value) {
    throw new ApiRequestError(
      `${action} 사전 승인 응답에 ${field}가 없습니다.`,
      "FUNCTIONAL_PREISSUE_INVALID",
    );
  }
  return value;
}

export async function getUpbitFunctionalStatus() {
  return request("/api/upbit-functional/status");
}

export async function getBinanceSpotFunctionalStatus() {
  return request("/api/binance-spot-functional/status");
}

export async function reprepareCryptoFirstLive() {
  return request("/api/crypto-first-live/reprepare", {
    method: "POST",
    body: {},
    timeoutMs: 30_000,
  });
}

export async function startUpbitFunctional(approvalId = "") {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.UPBIT_FUNCTIONAL_START,
    { approvalId: String(approvalId || "") },
    (operatorConfirmation, metadata) => request("/api/upbit-functional/start", {
      method: "POST",
      body: {
        approvalId: requiredChallengeMetadata(
          metadata,
          "approvalId",
          "Upbit 기능시험 시작",
        ),
        operatorConfirmation,
      },
      timeoutMs: 30_000,
    }),
  );
}

export async function stopUpbitFunctional(sessionId) {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.UPBIT_FUNCTIONAL_STOP,
    { sessionId: String(sessionId || "") },
    (operatorConfirmation) => request("/api/upbit-functional/stop", {
      method: "POST",
      body: { operatorConfirmation },
      timeoutMs: 30_000,
    }),
  );
}

export async function recoverUpbitFunctional(recoveryId = "", sessionId = "") {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.UPBIT_FUNCTIONAL_RECOVER,
    {
      recoveryId: String(recoveryId || ""),
      sessionId: String(sessionId || ""),
    },
    (operatorConfirmation, metadata) => request("/api/upbit-functional/recover", {
      method: "POST",
      body: {
        recoveryId: requiredChallengeMetadata(
          metadata,
          "recoveryId",
          "Upbit 기능시험 복구",
        ),
        operatorConfirmation,
      },
      timeoutMs: 30_000,
    }),
  );
}

export async function startBinanceSpotFunctional(approvalId = "") {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.BINANCE_SPOT_FUNCTIONAL_START,
    { approvalId: String(approvalId || "") },
    (operatorConfirmation, metadata) => request(
      "/api/binance-spot-functional/start",
      {
        method: "POST",
        body: {
          approvalId: requiredChallengeMetadata(
            metadata,
            "approvalId",
            "Binance Spot 기능시험 시작",
          ),
          operatorConfirmation,
        },
        timeoutMs: 30_000,
      },
    ),
  );
}

export async function stopBinanceSpotFunctional(sessionId) {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.BINANCE_SPOT_FUNCTIONAL_STOP,
    { sessionId: String(sessionId || "") },
    (operatorConfirmation) => request("/api/binance-spot-functional/stop", {
      method: "POST",
      body: { operatorConfirmation },
      timeoutMs: 30_000,
    }),
  );
}

export async function recoverBinanceSpotFunctional(sessionId) {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.BINANCE_SPOT_FUNCTIONAL_RECOVER,
    { sessionId: String(sessionId || "") },
    (operatorConfirmation) => request("/api/binance-spot-functional/recover", {
      method: "POST",
      body: { operatorConfirmation },
      timeoutMs: 30_000,
    }),
  );
}

export async function getFunctionalTestWorkspace() {
  return request("/api/functional-test", { timeoutMs: 30_000 });
}

export async function createFunctionalTestPermit(targetKey, durationValue, durationUnit) {
  return request("/api/functional-test/permit", {
    method: "POST",
    body: {
      targetKey,
      durationValue,
      durationUnit,
    },
    timeoutMs: 30_000,
  });
}

export async function activateFunctionalTestToday(authorizedBy, confirmed = false) {
  return request("/api/functional-test/activate", {
    method: "POST",
    body: { authorizedBy, confirmed },
    timeoutMs: 30_000,
  });
}

export async function startFunctionalTest(targetKey, confirmed = false) {
  return runWithSafetyConfirmation(
    SAFETY_CONFIRMATION_ACTIONS.FUNCTIONAL_TEST_START,
    { targetKey },
    (confirmation) => request("/api/functional-test/start", {
      method: "POST",
      body: {
        targetKey,
        confirmed,
        ...safetyConfirmationPayload(confirmation),
      },
      timeoutMs: 180_000,
    }),
  );
}

export async function pauseFunctionalTestToday(confirmed = false) {
  return request("/api/functional-test/pause", {
    method: "POST",
    body: { confirmed },
    timeoutMs: 180_000,
  });
}

export async function stopFunctionalTest(confirmed = false) {
  return request("/api/functional-test/stop", {
    method: "POST",
    body: { confirmed },
    timeoutMs: 180_000,
  });
}

export async function runStrategyCycle(profileId) {
  return request("/api/strategy-cycle", { method: "POST", body: { profile_id: profileId } });
}

export async function startContinuousRuntime(
  profileId,
  mode,
  portfolioId = "",
  deploymentId = "",
  strategyId = "",
  { accountKey = profileId, label = "한국투자증권", brokerId = "", marketGapPreparationId = "", initializationOptions = null, batchContext = null, beforeDispatch } = {},
) {
  const nativeKisStart = profileId === "stock" && brokerId !== "toss" && ["SMALL_LIVE", "FULL_LIVE"].includes(mode);
  const body = {
    profile_id: profileId, mode, portfolio_id: portfolioId,
    deployment_id: deploymentId, strategy_id: strategyId,
  };
  if (marketGapPreparationId) body.marketGapPreparationId = marketGapPreparationId;
  if (nativeKisStart && initializationOptions !== null) body.initializationOptions = initializationOptions;
  const submitStart = async () => {
    if (!batchContext) return request("/api/runtime/start", { method: "POST", body, timeoutMs: 30000, beforeDispatch });
    try {
      return await request("/api/runtime/batches/start-member", { method: "POST", body: {...batchContext, confirmed: true, ...(body.safety_confirmation ? {safety_confirmation: body.safety_confirmation} : {}), ...(body.marketGapPreparationId ? {marketGapPreparationId: body.marketGapPreparationId} : {})}, timeoutMs: 30000 });
    } catch (error) {
      // The server may still own this submitted start after a lost HTTP reply.
      const failure = error instanceof Error ? error : new Error(String(error));
      failure.runtimeBatchSubmissionAttempted = true;
      throw failure;
    }
  };
  if (!nativeKisStart) {
    if (!["SMALL_LIVE", "FULL_LIVE"].includes(mode)) return submitStart();
    const selection = { profile_id: profileId, mode, portfolio_id: portfolioId,
      deployment_id: deploymentId, strategy_id: strategyId };
    return runWithSafetyConfirmation(SAFETY_CONFIRMATION_ACTIONS.RUNTIME_START, selection, async (confirmation) => {
      body.safety_confirmation = confirmation;
      return submitStart();
    });
  }
  const bridge = globalThis.window?.pywebview?.api;
  if (typeof bridge?.request_kis_operational_start_confirmation !== "function") {
    throw new ApiRequestError("KIS 실거래 시작은 네이티브 앱에서 직접 확인해야 합니다.", "KIS_NATIVE_UNAVAILABLE");
  }
  return kisPreparations.run({ body, scopeKey: String(accountKey), label,
    confirmAndStart: async (challenge, assertCurrent, starting) => {
      const context = challenge?.context;
      if (challenge?.ok !== true || typeof challenge.nativeNonce !== "string"
          || !Number.isFinite(Date.parse(challenge.expiresAt))
          || Date.parse(challenge.expiresAt) <= Date.now()
          || context?.schemaVersion !== "kis-scoped-manual-start-context/v1"
          || context.profileId !== profileId || context.mode !== mode
          || (portfolioId && context.portfolioId !== portfolioId)
          || (deploymentId && context.deploymentId !== deploymentId)
          || (strategyId && context.strategyId !== strategyId)) {
        throw new ApiRequestError("KIS 시작 확인의 대상 또는 유효기간이 변경되었습니다.", "KIS_NATIVE_CONTEXT_INVALID");
      }
      const native = await bridge.request_kis_operational_start_confirmation(challenge.nativeNonce);
      assertCurrent();
      if (native?.ok !== true || !native.attestation) {
        throw new ApiRequestError("KIS 시작 확인이 취소되었거나 만료되었습니다.", "SAFETY_CONFIRMATION_CANCELLED");
      }
      if (Date.parse(challenge.expiresAt) <= Date.now()) {
        throw new ApiRequestError("KIS 시작 확인 시간이 만료되었습니다.", "SAFETY_CONFIRMATION_CANCELLED");
      }
      body.safety_confirmation = { nativeAttestation: native.attestation };
      assertCurrent(); starting();
      return submitStart();
    },
  });
}

export function prepareRuntimeBatch(selections) {
  return request("/api/runtime/batches/prepare", {method: "POST", body: {selections}, timeoutMs: 15000});
}
export function getRuntimeBatchStatus(batchId) {
  return request(`/api/runtime/batches/status?batchId=${encodeURIComponent(batchId)}`, {timeoutMs: 10000});
}

export function getRuntimeActionReceipt(requestId) {
  return request(`/api/runtime/action-receipt?requestId=${encodeURIComponent(requestId)}`, { timeoutMs: 10000 });
}

export async function stopContinuousRuntime(profileId = "", { runtimeId = "", deploymentId = "", brokerId = "", beforeDispatch } = {}) {
  const reason = "실행 중지가 요청되어 준비를 취소했습니다.";
  if (!profileId && !runtimeId && !deploymentId) {
    void cancelAllMarketGapPreparations();
    void cancelAllKisStartPreparations(reason);
  } else if (deploymentId) {
    if (!profileId || profileId === "crypto") {
      for (const [key, scope] of marketGapScopes) {
        if (scope.deploymentId === deploymentId) void cancelMarketGapPreparation(key);
      }
    }
    if ((!profileId || profileId === "stock") && brokerId !== "toss") {
      void kisPreparations.cancelDeployment(deploymentId, reason);
    }
  }
  const exactStockScope = profileId === "stock" && brokerId !== "toss" && runtimeId !== "" && deploymentId !== "";
  const path = exactStockScope ? "/api/runtime/kis-stop-and-reconcile" : "/api/runtime/stop";
  return request(path, {
    method: "POST",
    body: { profile_id: profileId, runtime_id: runtimeId, deployment_id: deploymentId },
    timeoutMs: 30000,
    beforeDispatch,
  });
}

export async function setStrategyLifecycle(strategy, action) {
  return request("/api/strategy-lifecycle", {
    method: "POST",
    body: {
      deploymentId: strategy.deployment_id,
      expectedRevision: strategy.deployment_revision,
      accountBinding: strategy.deployment_account_binding,
      sourceHash: strategy.deployment_strategy_reference?.contentHash,
      strategyInstanceId: strategy.strategy_instance_id,
      action,
    },
  });
}

export async function runWatchdog() {
  return request("/api/watchdog", { method: "POST", body: {} });
}

export async function transitionIncident(incidentId, action, note = "") {
  return request("/api/incidents/transition", {
    method: "POST",
    body: { incident_id: incidentId, action, note },
  });
}

export async function request(path, options = {}) {
  const taskStarted = Date.now();
  const controller = new AbortController();
  const timeoutMs = options.timeoutMs ?? API_DEFAULT_TIMEOUT_MS;
  const timeout = window.setTimeout(() => controller.abort(), timeoutMs);
  let dispatchedMutation = false;
  try {
    const method = options.method ?? "GET";
    const functionalHeaders = await new Promise((resolve, reject) => {
        let waiterFlight = null;
        const aborted = () => {
          if (functionalHttpSessionFlight === waiterFlight && waiterFlight?.state === "PENDING") {
            functionalHttpSessionFlight = null;
          }
          reject(new DOMException("Request aborted", "AbortError"));
        };
        if (controller.signal.aborted) { aborted(); return; }
        controller.signal.addEventListener("abort", aborted, { once: true });
        trustedFunctionalHttpHeaders(method, (flight) => { waiterFlight = flight; }).then(resolve, reject).finally(() => {
          controller.signal.removeEventListener("abort", aborted);
        });
    });
    controller.signal.throwIfAborted();
    const runtimeRequestId = options.beforeDispatch?.();
    dispatchedMutation = Boolean(runtimeRequestId);
    const response = await fetch(path, {
      method,
      headers: { "Content-Type": "application/json", ...functionalHeaders,
        ...(runtimeRequestId ? { "X-Live-Runtime-Request-Id": runtimeRequestId } : {}) },
      credentials: "same-origin",
      body: ["GET", "HEAD"].includes(method.toUpperCase()) ? undefined : JSON.stringify(options.body ?? {}),
      signal: controller.signal,
    });
    const contentType = response.headers.get("content-type") ?? "";
    let result = null;
    if (contentType.includes("application/json")) {
      try {
        result = await response.json();
      } catch (error) {
        if (error?.name === "AbortError" || !(error instanceof SyntaxError)) throw error;
      }
    }
    if (!response.ok) {
      throw new ApiRequestError(
        result?.reason || result?.message || `요청 실패 (${response.status})`,
        "HTTP",
        { status: response.status, reasonCode: typeof result?.reasonCode === "string" ? result.reasonCode : undefined },
      );
    }
    if (!result) {
      throw new ApiRequestError("API가 올바른 JSON 응답을 반환하지 않았습니다.", "INVALID_RESPONSE");
    }
    observeTaskResponse(path, options, result, taskStarted);
    return result;
  } catch (error) {
    observeTaskError(path, options, taskStarted);
    let failure = error;
    if (error?.name === "AbortError") {
      const seconds = Math.max(1, Math.round(timeoutMs / 1000));
      failure = new ApiRequestError(`API 응답 시간이 ${seconds}초를 초과했습니다.`, "TIMEOUT", { cause: error });
    } else if (error instanceof TypeError) {
      failure = new ApiRequestError("API 서버에 연결할 수 없습니다.", "NETWORK", { cause: error });
    }
    if (dispatchedMutation && failure instanceof Error
      && (failure.code !== "HTTP" || failure.status >= 500)) {
      failure.runtimeSubmissionOutcomeUnknown = true;
    }
    throw failure;
  } finally {
    window.clearTimeout(timeout);
  }
}


export function importPaperCandidate(requestBody) {
  return request("/api/paper-candidates/import", { method: "POST", body: requestBody });
}

export function getPaperCandidateEvidence() {
  return request("/api/paper-candidates");
}

export function readDataMaintenance(operationId) {
  const query = operationId ? `?operationId=${encodeURIComponent(operationId)}` : "";
  return request(`/api/data-maintenance/status${query}`);
}

export function planDataMaintenance(scope) {
  return request("/api/data-maintenance/preview", { method: "POST", body: { scope } });
}

export function runDataMaintenance(body) {
  return request("/api/data-maintenance/execute", { method: "POST", body, timeoutMs: 60000 });
}

export function runLocalMonitorTrial(requestBody) {
  return request("/api/monitor-trial/run", { method: "POST", body: requestBody, timeoutMs: 60_000 });
}

export function previewReadOnlyPreparation(requestBody) {
  return request("/api/preparation/preview", { method: "POST", body: requestBody, timeoutMs: 120000 });
}

export function getReadOnlyPreparationSources() {
  return request("/api/preparation/sources");
}


export async function getPaperCandidateAccounts() {
  return request("/api/paper-candidates/accounts");
}

export async function reviewPaperCandidate(reviewRequest) {
  return runWithSafetyConfirmation(SAFETY_CONFIRMATION_ACTIONS.PAPER_CANDIDATE_REVIEW, reviewRequest,
    (confirmation) => request("/api/paper-candidates/review", {
      method: "POST", body: { ...reviewRequest, ...safetyConfirmationPayload(confirmation) },
    }));
}

export const getSharedOrderHalt = () => request("/api/shared-order-halt");
export const setSharedOrderHalt = (body) => request("/api/shared-order-halt", { method: "POST", body });
export const listPortfolioCapitalGrants = () => request("/api/portfolio-capital/list", {
  method: "POST", timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
});
export const previewPortfolioCapitalChange = (body) => request("/api/portfolio-capital/preview", {
  method: "POST", body, timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
});
export const applyPortfolioCapitalChange = (reviewId) => request("/api/portfolio-capital/apply", {
  method: "POST", body: { reviewId }, timeoutMs: BROKER_REFRESH_TIMEOUT_MS,
});
export const reconcileSharedLiveOrders = () => request("/api/shared-order-reconciliation", {
  method: "POST", body: { confirm: "reconcile" }, timeoutMs: 90_000,
});

export const getDirectStrategies = () => request("/api/direct-strategies");
export const registerDirectStrategy = (body) => request("/api/direct-strategies/register", { method: "POST", body });
