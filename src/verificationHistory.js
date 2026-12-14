import { diagnosticBrokers } from "./orderDiagnostics.js";

export const stages = {
  acceptance: "주문 접수", fill: "체결", balance: "잔고 반영",
  fee: "수수료", sale: "매도", settlement: "최종 정산",
};
export const kinds = { ordinary: "일반", functional: "기능 시험", unclassified: "유형 미확인" };
export const sides = { buy: "매수", sell: "매도", unknown: "방향 미확인" };
const positive = n => Number.isSafeInteger(n) && n > 0;
const alias = value => typeof value === "string" && /^[a-f0-9]{12}$/.test(value);
const stamp = value => typeof value === "string" &&
  /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(value) && Number.isFinite(Date.parse(value));
const invalid = () => { throw new Error("이력 확인 실패"); };

export function verificationPath(broker, before, ref) {
  if (!Object.hasOwn(diagnosticBrokers, broker) || (before !== null && !positive(before))
    || (ref !== null && !alias(ref))) invalid();
  const query = new URLSearchParams({ broker_id: broker });
  if (before !== null) query.set("before", before);
  if (ref !== null) query.set("order_ref", ref);
  return "/api/verification-history?" + query;
}

export function readHistoryPage(data, broker, revision, before = null, ref = null) {
  if (data?.version !== 1 || data.ok !== true || data.authority_granted !== false || data.observation_only !== true
    || !Object.hasOwn(diagnosticBrokers, broker) || broker !== data.broker_id
    || !Number.isSafeInteger(revision) || revision < 0 || data.account_revision !== revision
    || !Array.isArray(data.entries) || data.entries.length > 20) invalid();
  let previous = before;
  for (const entry of data.entries) {
    if (!positive(entry?.seq) || (previous !== null && entry.seq >= previous)
      || !alias(entry.order_ref) || (ref !== null && entry.order_ref !== ref)
      || typeof entry.reference !== "string" || !/^O\d{4}$/.test(entry.reference)
      || !stamp(entry.created_at) || (entry.ordered_at !== null && !stamp(entry.ordered_at))
      || !["manual", "automatic"].includes(entry.source)
      || !Object.hasOwn(sides, entry.side) || !Object.hasOwn(kinds, entry.kind)) invalid();
    previous = entry.seq;
    for (const key of Object.keys(stages)) {
      const item = entry[key];
      if (!["verified", "attention", "blocked", "unknown"].includes(item?.status)
        || typeof item.label !== "string" || !item.label.trim() || item.label.length > 40
        || typeof item.detail !== "string" || !item.detail.trim() || item.detail.length > 500
        || (item.status === "verified" && (key === "settlement" || key === "balance"
          || (key === "sale" && entry.side !== "sell")))) invalid();
    }
  }
  if (data.next_before !== null && (!data.entries.length || data.next_before !== previous)) invalid();
  return data;
}
