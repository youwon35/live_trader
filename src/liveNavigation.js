// Route IDs are durable UI preferences and diagnostic links, not lifecycle stages.
// Keep legacy routes addressable while presenting fewer top-level decisions.
export const LIVE_STARTUP_ROUTE = "settings-diagnostics";

export const LIVE_WORKSPACE_ROUTE_IDS = Object.freeze([
  "overview", "gate", "functional-test", "monitor", "risk", "automation", "accounts",
  "automation-batch", "automation-toss", "orders", "progress", "incidents", "audit", "settings", LIVE_STARTUP_ROUTE,
]);

export function liveNavigationRoot(route) {
  if (isLiveOperationRoute(route)) return "automation";
  if (route === "audit") return "incidents";
  if ([LIVE_STARTUP_ROUTE, "functional-test"].includes(route)) return "settings";
  return LIVE_WORKSPACE_ROUTE_IDS.includes(route) ? route : "overview";
}

export function liveNavigationRoute(route) {
  if (route === "gate") return "automation";
  return LIVE_WORKSPACE_ROUTE_IDS.includes(route) ? route : "overview";
}

export function isLiveOperationRoute(route) {
  return ["gate", "automation", "automation-batch", "automation-toss", "risk"].includes(route);
}
const SETTINGS_TABS = Object.freeze([
  Object.freeze({ id: "settings", label: "연결·설정" }),
  Object.freeze({ id: LIVE_STARTUP_ROUTE, label: "프로그램 진단" }),
]);

export function liveSectionTabs(route) {
  return route === "settings" || route === LIVE_STARTUP_ROUTE ? SETTINGS_TABS : [];
}
