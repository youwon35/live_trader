// Real account/deployment runtimes take precedence over profile aggregates.
export function runtimeRows(runtime = {}) {
  if (runtime.runtimes && Object.keys(runtime.runtimes).length) {
    return Object.entries(runtime.runtimes).map(([id, value]) => ({ ...value, runtimeId: id }));
  }
  if (runtime.profiles) return Object.values(runtime.profiles).filter((row) => row && row.ambiguous !== true);
  return runtime.profileId ? [runtime] : [];
}

export function runningRuntimeIdentity(runtime, deployments) {
  const scope = (value) => value && value !== "-" && value !== "미확인" ? String(value) : "";
  const runtimeId = scope(runtime.runtimeId);
  const deploymentId = scope(runtime.deploymentId);
  const brokerId = scope(runtime.brokerId);
  const accountId = scope(runtime.accountId) || scope(runtime.accountBindingId);
  const matches = deploymentId ? deployments.filter(item => item.id === deploymentId
    && (!brokerId || item.brokerId?.toLowerCase() === brokerId.toLowerCase())
    && (!accountId || accountId === item.accountId)) : [];
  const match = matches.length === 1 ? matches[0] : null;
  const broker = brokerId || scope(match?.brokerId);
  const account = accountId || scope(match?.accountId);
  const suffix = (runtimeId || deploymentId || scope(runtime.requestedStrategyId) || scope(runtime.profileId)).slice(-12);
  const name = scope(runtime.portfolioName) || scope(runtime.strategyName)
    || (match?.portfolioId && match.portfolioId === runtime.portfolioId ? scope(match.portfolioName) : "")
    || scope(match?.name) || "전략 이름 미확인";
  const brokerLabel = { toss: "토스증권", kis: "한국투자증권", binance: "Binance", upbit: "Upbit" }[broker] || broker || "브로커 미확인";
  const accountMask = scope(runtime.accountAlias) || scope(runtime.maskedAccount)
    || (account ? `••••${account.slice(-4)}` : "계좌 미확인");
  const target = [name, brokerLabel, accountMask, suffix && `실행 ${suffix}`].filter(Boolean).join(" · ");
  return { name, brokerLabel, accountMask, suffix, target };
}

export function runtimeForDeployment(runtime = {}, context = {}) {
  const deploymentId = String(context.id || context.deploymentId || "");
  if (!deploymentId) return null;
  const broker = String(context.brokerId || context.broker_id || "").toLowerCase();
  const matches = runtimeRows(runtime).filter((row) => row.deploymentId === deploymentId
    && (!broker || !row.brokerId || row.brokerId === broker));
  return matches.length === 1 ? matches[0] : null;
}

export function runtimeActionInProgress(actions, scope, kind) {
  return actions.some((action) => {
    if ((kind && action.kind !== kind) || action.profileId !== scope.profileId) return false;
    if (action.runtimeId && scope.runtimeId) return action.runtimeId === scope.runtimeId;
    if (action.deploymentId && scope.deploymentId) return action.deploymentId === scope.deploymentId;
    // A profile-wide action may resolve to any deployment in that profile.
    return true;
  });
}

export function runningDeploymentIds(runtime = {}) {
  return [...new Set(runtimeRows(runtime).filter((row) => row.running === true)
    .map((row) => row.deploymentId).filter(Boolean))];
}

export function artifactIsRunning(runtime = {}, artifactId = "") {
  if (!artifactId) return false;
  return runtimeRows(runtime).some((row) => row.running === true
    && (row.requestedStrategyId === artifactId || row.portfolioId === artifactId
      || (Array.isArray(row.strategyIds) && row.strategyIds.includes(artifactId))));
}

// An aggregate maximum is never the selected account's mode.
export function runtimeModeForDeployment(snapshot = {}, context = {}) {
  if (String(snapshot.mode || "MONITOR").toUpperCase() === "MONITOR") return "MONITOR";
  const runtime = snapshot.continuous_runtime || {};
  const selected = runtimeForDeployment(runtime, context);
  if (runtime.runtimes && Object.keys(runtime.runtimes).length) {
    return selected?.running === true ? String(selected.mode || "MONITOR").toUpperCase() : "MONITOR";
  }
  return String(selected?.mode || snapshot.mode || "MONITOR").toUpperCase();
}
