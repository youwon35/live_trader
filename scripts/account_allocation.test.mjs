import test from "node:test";
import assert from "node:assert/strict";
import { liveAllocationAccounts } from "../src/accountAllocation.js";
import { allocationView } from "../../../packages/design/allocation-model.js";
test("live view uses numeric broker balances instead of formatted strings or internal ledger", () => {
 const result = liveAllocationAccounts([{ broker_id: "kis", currency: "KRW", broker_cash: "999원", broker_cash_value: 100, broker_equity_value: 200 }], [{ broker_id: "kis", symbol: "005930", broker_qty_value: 1, program_qty: 99, broker_value: 100, current_price: 100, valuation_basis: "market_value", currency: "KRW" }]);
 assert.equal(allocationView(result).groups[0].total, 200); assert.equal(result[0].positions[0].quantity, 1);
});
test("cash-only crypto with a cost-basis or unknown price cannot masquerade as current equity", () => {
 for (const basis of ["cost_basis", "unavailable"]) {
  const result = liveAllocationAccounts([{ broker_id: "upbit", currency: "KRW", broker_cash_value: 100, broker_equity_value: 100, valuation_basis: "cash_only" }], [{ broker_id: "upbit", symbol: "BTC", broker_qty_value: 1, broker_value: 20, currency: "KRW", valuation_basis: basis }]);
  assert.equal(allocationView(result).groups[0].total, null);
 }
});

test("KIS market_value flag cannot turn a purchase-cost fallback into a current quote", () => {
 const accounts = [{ broker_id: "kis", currency: "KRW", broker_cash_value: 0, broker_equity_value: 120 }];
 const positions = [{ broker_id: "kis", symbol: "A", broker_qty_value: 2, broker_value: 100, currency: "KRW", valuation_basis: "market_value", current_price: 0 }];
 assert.equal(liveAllocationAccounts(accounts, positions)[0].positions[0].priced, false);
 positions[0].current_price = 60;
 assert.equal(liveAllocationAccounts(accounts, positions)[0].positions[0].value, 120);
});

test("KIS combined holdings keep Korean allocation complete while US cash remains unconfirmed", () => {
 const accounts=[{broker_id:"kis",currency:"KRW",broker_cash_value:100,broker_equity_value:300}];
 const positions=[{broker_id:"kis",symbol:"005930",broker_qty_value:2,current_price:100,broker_value:200,valuation_basis:"market_value",currency:"KRW"}, {broker_id:"kis",symbol:"AAPL",broker_qty_value:2,current_price:50,broker_value:100,valuation_basis:"market_value",currency:"USD"}];
 const normalized=liveAllocationAccounts(accounts,positions);
 assert.equal(normalized.length,2);
 const domestic=allocationView(normalized,{accountId:"kis"});assert.equal(domestic.groups[0].total,300);assert.equal(domestic.rows.length,1);assert.equal(domestic.groups[0].items.length,2);
 const overseas=allocationView(normalized,{accountId:"kis-usd"});assert.equal(overseas.rows[0].value,100);assert.equal(overseas.rows[0].quantity,2);assert.equal(overseas.groups[0].total,null);assert.equal(overseas.rows[0].percent,null);
});

test("KIS zero balance fallback with unpriced holdings cannot appear as an empty account", () => {
 const accounts = [{ broker_id: "kis", currency: "KRW", broker_cash_value: 0, broker_equity_value: 0, valuation_basis: "broker_equity" },
  { broker_id: "upbit", currency: "KRW", broker_cash_value: 100, broker_equity_value: 100, valuation_basis: "cash_only" },
  { broker_id: "binance-futures", currency: "USDT", broker_cash_value: 80, broker_equity_value: 100 }];
 for (const current_price of [0, null, undefined]) {
  // parse_kis_accounts defaults omitted totals to zero; positions can still contain held shares.
  const positions = [{ broker_id: "kis", symbol: "005930", currency: "KRW", broker_qty_value: 2, current_price, broker_value: 0, valuation_basis: "market_value" },
   { broker_id: "upbit", symbol: "KRW-BTC", currency: "KRW", broker_qty_value: 1, current_price: 100, valuation_basis: "market_value" },
   { broker_id: "binance-futures", symbol: "BTCUSDT", currency: "USDT", broker_qty_value: 2, current_price: 200, position_side: "LONG", valuation_basis: "market_notional" }];
  const normalized = liveAllocationAccounts(accounts, positions);
  const kis = allocationView(normalized, { accountId: "kis" });
  assert.equal(kis.groups[0].exact, false); assert.equal(kis.groups[0].total, null);
  assert.equal(kis.rows[0].quantity, 2); assert.equal(kis.rows[0].value, null); assert.equal(kis.rows[0].percent, null);
  const upbit = allocationView(normalized, { accountId: "upbit" });
  assert.equal(upbit.groups[0].total, 200); assert.equal(upbit.rows[0].percent, 50);
  const futures = allocationView(normalized, { accountId: "binance-futures" });
  assert.equal(futures.groups[0].total, 100); assert.equal(futures.groups[0].items.length, 1);
  assert.equal(futures.rows[0].value, 400); assert.equal(futures.rows[0].percent, 400);
 }
});

const valuationNow = Date.parse("2026-10-28T03:00:00Z");
const freshValuation = (currency="USDT") => ({ status: "OBSERVED", currency, current_price: 120, value: 240,
 observed_at: new Date(valuationNow).toISOString(), expires_at: new Date(valuationNow + 60000).toISOString(), order_authority_granted: false });
test("fresh display quote values held spot assets without changing broker cash or native cost basis", () => {
 const accounts=[{broker_id:"binance",currency:"USDT",broker_cash_value:10,broker_equity_value:10,valuation_basis:"cash_only"}];
 const positions=[{broker_id:"binance",symbol:"SOL",currency:"SOL",broker_qty_value:2,current_price:0,broker_value:0,valuation_basis:"unavailable",display_valuation:freshValuation()}];
 const before=structuredClone({accounts,positions});
 const result=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}));
 assert.equal(result.groups[0].total,250); assert.equal(result.rows[0].value,240); assert.equal(result.rows[0].currency,"USDT");
 assert.deepEqual({accounts,positions},before);
});
test("upbit direct KRW display valuation leaves BTC purchase basis out of KRW totals", () => {
 const accounts=[{broker_id:"upbit",currency:"KRW",broker_cash_value:100,broker_equity_value:100,valuation_basis:"cash_only"}];
 const positions=[{broker_id:"upbit",symbol:"BTC-SOL",currency:"BTC",broker_qty_value:2,current_price:0,broker_value:0.02,valuation_basis:"cost_basis",display_valuation:freshValuation("KRW")}];
 const result=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}));
 assert.equal(result.groups[0].total,340); assert.equal(result.rows[0].currency,"KRW");
});
test("expired, unknown, wrong-currency or unbounded display observations cannot appear fresh", () => {
 for (const change of [{status:"UNKNOWN"},{currency:"USD"},{order_authority_granted:true},{expires_at:new Date(valuationNow).toISOString()},
  {observed_at:new Date(valuationNow+6000).toISOString()},{expires_at:new Date(valuationNow+62000).toISOString()},
  {current_price:"Infinity"},{current_price:null}]) {
  const accounts=[{broker_id:"binance",currency:"USDT",broker_cash_value:10,broker_equity_value:10,valuation_basis:"cash_only"}];
  const positions=[{broker_id:"binance",symbol:"SOL",currency:"SOL",broker_qty_value:2,current_price:999,valuation_basis:"market_value",display_valuation:{...freshValuation(),...change}}];
  const result=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}));
  assert.equal(result.groups[0].total,null); assert.equal(result.rows[0].value,null);
 }
});
test("spot display fields cannot change futures margin equity into leveraged notional", () => {
 const accounts=[{broker_id:"binance-futures",currency:"USDT",broker_cash_value:80,broker_equity_value:100}];
 const positions=[{broker_id:"binance-futures",symbol:"SOLUSDT",currency:"USDT",broker_qty_value:2,current_price:200,valuation_basis:"market_notional",position_side:"LONG",display_valuation:freshValuation()}];
 const result=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}));
 assert.equal(result.groups[0].total,100); assert.equal(result.rows[0].value,400); assert.equal(result.groups[0].items.length,1);
});

test("manual account view retains valid past observations without presenting them as fresh quotes", () => {
 const accounts=[{broker_id:"binance",currency:"USDT",broker_cash_value:10,broker_equity_value:10,valuation_basis:"cash_only"}];
 const positions=[{broker_id:"binance",symbol:"SOL",broker_qty_value:2,display_valuation:freshValuation()}];
 const nowMs=valuationNow+3600000;
 assert.equal(liveAllocationAccounts(accounts,positions,{nowMs})[0].positions[0].value,null);
 assert.equal(liveAllocationAccounts(accounts,positions,{nowMs,preserveObserved:true})[0].positions[0].value,240);
 positions[0].display_valuation.status="UNKNOWN";
 assert.equal(liveAllocationAccounts(accounts,positions,{nowMs,preserveObserved:true})[0].positions[0].value,null);
});


test("Live four routes keep KIS and Upbit KRW plus Binance spot and futures USDT separate",()=>{
 const accounts=[{broker_id:"kis",currency:"KRW",broker_cash_value:100,broker_equity_value:200},{broker_id:"upbit",currency:"KRW",broker_cash_value:50,valuation_basis:"cash_only"},{broker_id:"binance",currency:"USDT",broker_cash_value:10,valuation_basis:"cash_only"},{broker_id:"binance-futures",currency:"USDT",broker_cash_value:80,broker_equity_value:100}];
 const positions=[{broker_id:"kis",symbol:"005930",currency:"KRW",broker_qty_value:1,current_price:100,valuation_basis:"market_value"},{broker_id:"upbit",symbol:"KRW-BTC",currency:"KRW",broker_qty_value:1,display_valuation:{...freshValuation("KRW"),current_price:50}},{broker_id:"binance",symbol:"SOL",broker_qty_value:1,display_valuation:{...freshValuation(),current_price:20}},{broker_id:"binance-futures",symbol:"SOLUSDT",currency:"USDT",broker_qty_value:2,current_price:200,valuation_basis:"market_notional",position_side:"LONG"}];
 const source=structuredClone({accounts,positions});const view=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}),{groupBy:"account"});
 assert.deepEqual(view.groups.map(g=>g.total),[200,100,30,100]);assert.equal(view.groups.length,4);assert.equal(view.rows.find(r=>r.accountId==="upbit").percent,50);assert.equal(view.rows.find(r=>r.accountId==="binance-futures").percent,400);assert.deepEqual({accounts,positions},source);
 accounts[0].lookup_status="error";const partial=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}),{groupBy:"account"});assert.equal(partial.groups.find(g=>g.accountId==="kis").total,null);assert.equal(partial.groups.find(g=>g.accountId==="upbit").total,100);
});
test("cash asset is counted only in cash while quote currency and other stablecoins stay held assets",()=>{
 const accounts=[{broker_id:"binance",currency:"USDT",broker_cash_value:10,valuation_basis:"cash_only"},{broker_id:"upbit",currency:"KRW",broker_cash_value:100,valuation_basis:"cash_only"}];
 const positions=[{broker_id:"binance",symbol:"USDT",currency:"USDT",broker_qty_value:10,current_price:1,valuation_basis:"market_value"},{broker_id:"binance",symbol:"BTC",currency:"USDT",broker_qty_value:1,display_valuation:{...freshValuation(),current_price:20}},{broker_id:"binance",symbol:"USDC",currency:"USDT",broker_qty_value:5,display_valuation:{...freshValuation(),current_price:1}},{broker_id:"upbit",symbol:"KRW",currency:"KRW",broker_qty_value:100,current_price:1,valuation_basis:"market_value"},{broker_id:"upbit",symbol:"KRW-BTC",currency:"KRW",broker_qty_value:1,display_valuation:{...freshValuation("KRW"),current_price:50}}];
 const view=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}),{groupBy:"account"});assert.equal(view.groups.find(g=>g.accountId==="binance").total,35);assert.equal(view.groups.find(g=>g.accountId==="upbit").total,150);assert.deepEqual(view.rows.map(r=>r.symbol).sort(),["BTC","KRW-BTC","USDC"]);
});
test("same broker multiple accounts bind positions by exact scope and never duplicate unscoped holdings",()=>{
 const accounts=[{broker_id:"binance",account_id:"A",currency:"USDT",broker_cash_value:10,valuation_basis:"cash_only"},{broker_id:"binance",account_id:"B",currency:"USDT",broker_cash_value:100,valuation_basis:"cash_only"}];
 const positions=[{broker_id:"binance",account_id:"A",symbol:"BTC",broker_qty_value:1,display_valuation:{...freshValuation(),current_price:20}},{broker_id:"binance",account_id:"B",symbol:"SOL",broker_qty_value:1,display_valuation:{...freshValuation(),current_price:30}}];
 const normalized=liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}),view=allocationView(normalized,{groupBy:"account"});assert.equal(new Set(normalized.map(a=>a.id)).size,2);assert.deepEqual(view.groups.map(g=>g.total),[30,130]);assert.deepEqual(normalized.map(a=>a.positions.length),[1,1]);
 delete positions[0].account_id;const ambiguous=liveAllocationAccounts(accounts,positions,{nowMs:valuationNow});assert.equal(ambiguous.length,3);assert.ok(ambiguous.every(a=>a.ready===false));assert.equal(ambiguous.flatMap(a=>a.positions).filter(p=>p.symbol==="BTC").length,1);assert.ok(allocationView(ambiguous,{groupBy:"account"}).groups.every(g=>g.total===null));
});
test("negative spot quantity cannot become a positive asset while genuine signed futures remain notional",()=>{
 const accounts=[{broker_id:"binance",currency:"USDT",broker_cash_value:10,valuation_basis:"cash_only"}];const positions=[{broker_id:"binance",symbol:"BTC",broker_qty_value:-1,display_valuation:freshValuation()}];
 const view=allocationView(liveAllocationAccounts(accounts,positions,{nowMs:valuationNow}),{groupBy:"account"});assert.equal(view.groups[0].total,null);assert.equal(view.rows[0].value,null);assert.equal(view.rows[0].quantity,-1);
});


test("Live observed_at remains account source time; attempts and global refresh are never replacements",()=>{
 const accounts=[{broker_id:"kis",currency:"KRW",broker_cash_value:10,broker_equity_value:10,observed_at:"2026-10-28T03:00:00Z",lookup_status:"stale"},{broker_id:"upbit",currency:"KRW",broker_cash_value:20,broker_equity_value:20,last_attempt_at:"2026-10-29T03:00:00Z",last_success_at:"2026-10-29T03:00:00Z",lookup_status:"error"}];
 const normalized=liveAllocationAccounts(accounts,[],{nowMs:valuationNow});assert.equal(normalized[0].observedAt,accounts[0].observed_at);assert.equal(normalized[0].lookupStatus,"stale");assert.equal(normalized[1].observedAt,null);assert.equal(normalized[1].ready,false);assert.equal(normalized[1].lookupStatus,"error");const view=allocationView(normalized,{groupBy:"account"});assert.equal(view.groups.find(g=>g.accountId==="upbit").observedAt,null);
});

test("Toss verified accounts show scoped holding weights, separate buying power, and unknown account totals", () => {
  const shared = {
    broker_id: "toss", account: "토스증권 ••••1234", account_identity_verified: true,
    toss_holdings_observed: true, lookup_status: "success", observed_at: "2026-10-28T03:00:00Z",
    valuation_basis: "buying_power_only", broker_cash_value: 999, broker_equity_value: 999,
  };
  const accounts = [
    { ...shared, currency: "KRW", broker_available_cash_value: 1200, detail: "보유 주식을 조회했습니다. 예수금 미확인." },
    { ...shared, currency: "USD", broker_available_cash_value: 0, detail: "보유 주식을 조회했습니다. 예수금 미확인." },
  ];
  const positions = [
    { broker_id: "toss", account: shared.account, currency: "USD", symbol: "AAPL", broker_qty_value: 2, current_price: 200, valuation_basis: "market_value" },
    { broker_id: "toss", account: shared.account, currency: "KRW", symbol: "005930", name: "삼성전자", broker_qty_value: 1, current_price: 100, broker_value: 300, valuation_basis: "market_value" },
    { broker_id: "toss", account: shared.account, currency: "KRW", symbol: "000660", name: "SK하이닉스", broker_qty_value: 1, broker_value: 100, valuation_basis: "market_value" },
    { broker_id: "toss", account: shared.account, currency: "KRW", symbol: "MOCK", broker_qty_value: 1, broker_value: 50, valuation_basis: "cost_basis" },
  ];
  const normalized = liveAllocationAccounts(accounts, positions);
  const view = allocationView(normalized, { groupBy: "account" });
  assert.deepEqual(normalized.map(account => account.label), ["토스증권 국내 · ••••1234", "토스증권 미국 · ••••1234"]);
  assert.deepEqual(normalized.map(account => account.positions.map(position => position.symbol)), [["005930", "000660", "MOCK"], ["AAPL"]]);
  assert.match(normalized[0].reason, /주문 가능 금액 1,200원/);
  assert.match(normalized[1].reason, /주문 가능 금액 0 USD/);
  assert.equal(view.holdingsComplete, true);
  assert.ok(normalized.every(account => account.cash === null && account.equity === null));
  assert.ok(view.groups.every(group => group.total === null && group.observedAt === shared.observed_at));
  assert.ok(view.rows.every(row => row.percent === null));
  assert.deepEqual(view.groups.map(group => [group.holdings.total, group.holdings.buyingPower]), [[400, 1200], [400, 0]]);
  assert.deepEqual(view.groups[0].holdings.items.map(item => [item.name, item.ratio]), [["삼성전자", 75], ["SK하이닉스", 25]]);
  assert.equal(view.groups[0].holdings.unvaluedCount, 1);
  assert.deepEqual(view.groups[1].holdings.items.map(item => item.ratio), [100]);
  const unscoped = allocationView(liveAllocationAccounts(accounts, [...positions, { ...positions[1], symbol: "OTHER", account: undefined }]), { groupBy: "account" });
  assert.ok(unscoped.groups.filter(group => group.currency === "KRW").every(group => !group.holdings));
  assert.equal(unscoped.groups.find(group => group.currency === "USD").holdings.total, 400);
});

test("Toss unverified or expired accounts use safe lookup guidance and never expose an amount", () => {
  const accounts = [
    { broker_id: "toss", currency: "KRW", account_identity_verified: false, lookup_status: "error",
      valuation_basis: "buying_power_only", broker_available_cash_value: 1200, detail: "계좌 새로고침으로 다시 조회해 주세요." },
    { broker_id: "toss", currency: "USD", account_identity_verified: true, lookup_status: "stale",
      valuation_basis: "buying_power_only", broker_available_cash_value: 99, detail: "마지막 계좌 조회가 만료됐습니다." },
  ];
  const view = allocationView(liveAllocationAccounts(accounts), { groupBy: "account" });
  assert.deepEqual(view.groups.map(group => group.observationStatus), ["error", "stale"]);
  assert.deepEqual(view.groups.map(group => group.reason), accounts.map(account => account.detail));
  assert.ok(view.groups.every(group => group.total === null));
  assert.ok(view.groups.every(group => !group.holdings));
  assert.equal(view.holdingsComplete, false);
});

test("legacy Toss positions without account rows keep domestic and US markets distinct", () => {
  const positions = [
    { broker_id: "toss", currency: "KRW", symbol: "005930", broker_qty_value: 1 },
    { broker_id: "toss", currency: "USD", symbol: "AAPL", broker_qty_value: 1 },
  ];
  const accounts = liveAllocationAccounts([], positions);
  assert.deepEqual(accounts.map(account => account.label), ["토스증권 국내", "토스증권 미국"]);
  assert.ok(accounts.every(account => account.ready === false));
});
