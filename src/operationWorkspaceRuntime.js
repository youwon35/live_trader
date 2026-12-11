import { isOrderFillEvent } from "./liveWorkspaceModel.js";

const profilesByBroker = { kis: "stock", toss: "stock", binance: "crypto", "binance-futures": "crypto", upbit: "crypto" };

export function operationRuntimeProfile(broker) {
  return Object.hasOwn(profilesByBroker, broker) ? profilesByBroker[broker] : "";
}

export function operationAccountConflict(runtimes, context) {
  if (!context?.id || !context.accountId || !["binance", "binance-futures"].includes(context.brokerId)) return null;
  // Keep the backend authoritative for identity revalidation and the KIS shared-feed exception.
  return runtimes.find((row) => row.running === true && row.brokerId === context.brokerId
    && row.accountBindingId === context.accountId && row.deploymentId && row.deploymentId !== context.id) ?? null;
}

export function operationRuntimeForContext(runtimes, context) {
  if (!context?.id || !context.accountId || !operationRuntimeProfile(context.brokerId)) return null;
  const matches = runtimes.filter((row) => row.runtimeId && row.deploymentId === context.id
    && row.brokerId === context.brokerId && row.accountBindingId === context.accountId);
  return matches.length === 1 ? matches[0] : null;
}

export function operationRuntimeStopScope(row) {
  return row?.running === true && row.profileId && row.runtimeId && row.deploymentId && row.brokerId ? row : null;
}

function activityTime(row) {
  return Date.parse(row.occurred_at || row.occurredAt || row.updated_at || row.timestamp || row.created_at || "") || 0;
}

export function operationRuntimeActivity(runtime, snapshot = {}) {
  if (!runtime?.runtimeId) return { signals: [], orders: [], fills: [] };
  const signals = (runtime.engine?.recentCycles ?? []).flatMap((cycle) => (cycle.decisions ?? [])
    .filter((decision) => decision.signal)
    .map((decision) => ({ ...decision, cycleId: cycle.cycleId, occurredAt: cycle.occurredAt })))
    .sort((left, right) => activityTime(right) - activityTime(left));
  const commandIds = new Set((runtime.dispatch?.recent ?? []).map((command) => command.command_id).filter(Boolean));
  const orders = (snapshot.orders ?? []).filter((order) => {
    if (order.broker_id !== runtime.brokerId) return false;
    const recordedRuntime = order.runtimeScopeId || order.runtime_scope_id;
    return recordedRuntime ? recordedRuntime === runtime.runtimeId : commandIds.has(order.continuous_dispatch?.commandId);
  }).sort((left, right) => activityTime(right) - activityTime(left));
  const scopedOrderIds = new Set(orders.map((order) => order.order_id).filter((id) => id && id !== "-"));
  const fills = (snapshot.execution_events?.recent ?? []).filter((event) => event.broker_id === runtime.brokerId
    && scopedOrderIds.has(event.order_id) && isOrderFillEvent(event))
    .sort((left, right) => activityTime(right) - activityTime(left));
  return { signals: signals.slice(0, 5), orders: orders.slice(0, 5), fills: fills.slice(0, 5) };
}
