import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import test from "node:test";
import { renderToStaticMarkup } from "react-dom/server";
import { transformSync } from "esbuild";
import { createSnapshotReadCoordinator } from "../src/snapshotRefreshState.js";

const require = createRequire(import.meta.url);
const source = readFileSync(new URL("../src/DirectStrategyPanel.jsx", import.meta.url), "utf8");
const compiled = transformSync(source, { loader: "jsx", jsx: "automatic", format: "cjs" }).code;

const candidate = { rootKey: "root-a", candidateId: "portfolio:alpha", name: "검사용 포트폴리오",
  brokerId: "kis", members: [{}], identityHash: "identity-a", registryHash: "before" };
const matchingAccount = { profileId: "account-kis", brokerId: "kis", alias: "시험 계좌", maskedAccount: "••21" };
const catalog = (row = candidate) => ({ ok: true, candidates: [row],
  accounts: [matchingAccount, { profileId: "account-toss", brokerId: "toss", alias: "다른 계좌" }] });

function elements(node, kind) {
  if (!node || typeof node !== "object") return [];
  if (Array.isArray(node)) return node.flatMap(child => elements(child, kind));
  return [...(node.type === kind ? [node] : []), ...elements(node.props?.children, kind)];
}

function harness({ api, onConnected }) {
  const state = [], effects = [];
  let offset = 0, tree;
  const hooks = {
    useState(initial) {
      const index = offset++;
      if (!(index in state)) state[index] = initial;
      return [state[index], (value) => { state[index] = value; }];
    },
    useRef(initial) {
      const index = offset++;
      return state[index] ??= { current: initial };
    },
    useEffect(effect) {
      const index = offset++;
      if (index in state) return;
      state[index] = true;
      effects.push(effect);
    },
  };
  const module = { exports: {} };
  Function("require", "module", "exports", compiled)(
    (name) => name === "react" ? hooks : name === "./api" ? api : require(name),
    module, module.exports,
  );
  function render() {
    offset = 0;
    tree = module.exports.default({ onConnected });
    return renderToStaticMarkup(tree);
  }
  function choose(index, value) {
    render();
    elements(tree, "select")[index].props.onChange({ target: { value } });
  }
  function button(index) {
    render();
    return elements(tree, "button")[index];
  }
  render();
  return { render, choose, button,
    mountTwice() { const effect = effects[0]; effect(); effect(); return button(0).props.onClick(); },
    setCash(value) { render(); elements(tree, "input")[0].props.onChange({ target: { value } }); },
  };
}

test("the direct lists load once and selecting source, account or budget submits nothing", async () => {
  const reads = [], writes = [];
  const view = harness({ api: {
    getDirectStrategies: async () => { reads.push("source"); return catalog(); },
    registerDirectStrategy: async (body) => { writes.push(body); throw Error("unexpected metadata write"); },
  }});
  await view.mountTwice();
  assert.deepEqual(reads, ["source"]);
  assert.match(view.render(), /검사용 포트폴리오/);
  view.choose(0, "root-a:portfolio:alpha");
  assert.match(view.render(), /시험 계좌/);
  assert.doesNotMatch(view.render(), /다른 계좌/);
  view.choose(1, "account-toss");
  assert.equal(view.button(1).props.disabled, true);
  view.choose(1, "account-kis");
  view.setCash("101");
  assert.equal(view.button(1).props.disabled, true);
  assert.deepEqual(writes, []);
});

test("one connection submits exact metadata, selects the exact returned ID and reads today's catalog hash", async () => {
  const calls = [];
  let current = catalog();
  const view = harness({
    onConnected: async (id) => { calls.push(["select", id]); return true; },
    api: {
      getDirectStrategies: async () => { calls.push(["read"]); return current; },
      registerDirectStrategy: async (body) => {
        calls.push(["connect", body]);
        current = catalog({ ...candidate, registryHash: "after" });
        return { ok: true, deploymentId: "direct:returned", ordersSubmitted: 0 };
      },
    },
  });
  await view.mountTwice();
  view.choose(0, "root-a:portfolio:alpha");
  view.choose(1, "account-kis");
  view.setCash("11.5");
  const connect = view.button(1).props.onClick;
  assert.equal(connect(), connect(), "rapid clicks share the single save");
  await connect();
  assert.deepEqual(calls, [["read"], ["connect", {
    rootKey: "root-a", candidateId: "portfolio:alpha", identityHash: "identity-a",
    registryHash: "before", accountProfileId: "account-kis", capitalPercent: 11.5,
  }], ["select", "direct:returned"], ["read"]]);
  assert.match(view.render(), /전략과 계좌를 연결했습니다/);
});

test("a successful save is preserved when list readback is unavailable", async () => {
  let reads = 0, writes = 0;
  const view = harness({
    onConnected: async () => false,
    api: {
      getDirectStrategies: async () => ++reads === 1 ? catalog() : { ok: false, reason: "저장소 연결 확인" },
      registerDirectStrategy: async () => { writes++; return { ok: true, deploymentId: "direct:saved" }; },
    },
  });
  await view.mountTwice();
  view.choose(0, "root-a:portfolio:alpha");
  view.choose(1, "account-kis");
  await view.button(1).props.onClick();
  assert.match(view.render(), /전략과 계좌를 연결했습니다\. 내 운용 목록을 다시 읽어 선택하세요/);
  assert.match(view.render(), /role="alert"[^>]*>저장소 연결 확인/);
  assert.equal(view.button(1).props.disabled, true);
  assert.equal(writes, 1);
});

test("KIS standalone remains bindable for observation and the portfolio requirement is visible", async () => {
  const standalone = { ...candidate, candidateId: "strategy:alpha", name: "검사용 단일 전략" };
  const view = harness({ api: {
    getDirectStrategies: async () => catalog(standalone),
    registerDirectStrategy: async () => { throw Error("unexpected metadata write"); },
  } });
  await view.mountTwice();
  assert.match(view.render(), /검사용 단일 전략 · kis · 1개 실행 단위 · 관찰용/);
  view.choose(0, "root-a:strategy:alpha");
  view.choose(1, "account-kis");
  assert.match(view.render(), /KIS 실거래는 이 전략을 포함한 Backtester 포트폴리오를 연결하세요/);
  assert.equal(view.button(1).props.disabled, false);
});

test("a replacement under the same name and candidate ID needs fresh source and account selection", async () => {
  let current = catalog(), writes = 0;
  const view = harness({ api: {
    getDirectStrategies: async () => current,
    registerDirectStrategy: async () => { writes++; },
  } });
  await view.mountTwice();
  view.choose(0, "root-a:portfolio:alpha");
  view.choose(1, "account-kis");
  assert.equal(view.button(1).props.disabled, false);
  current = catalog({ ...candidate, registryHash: "new-registry" });
  await view.button(0).props.onClick();
  assert.equal(view.button(1).props.disabled, false);
  current = catalog({ ...candidate, identityHash: "different-source" });
  await view.button(0).props.onClick();
  assert.equal(view.button(1).props.disabled, true);
  assert.match(view.render(), /원본이 변경/);
  view.choose(0, "root-a:portfolio:alpha");
  assert.equal(view.button(1).props.disabled, true);
  assert.equal(writes, 0);
});

test("a failed refresh or a removed account must not silently reselect the old binding", async () => {
  for (const failed of [true, false]) {
    let current = catalog();
    const view = harness({ api: { getDirectStrategies: async () => current } });
    await view.mountTwice();
    view.choose(0, "root-a:portfolio:alpha");
    view.choose(1, "account-kis");
    current = failed ? { ok: false } : { ...catalog(), accounts: [] };
    await view.button(0).props.onClick();
    assert.equal(view.button(1).props.disabled, true);
    current = catalog();
    await view.button(0).props.onClick();
    assert.equal(view.button(1).props.disabled, true);
  }
});

test("cash selection enforces the field's 0.01 percent step and warns about broker limits", async () => {
  for (const brokerId of ["kis", "toss"]) {
    const view = harness({ api: { getDirectStrategies: async () => catalog({ ...candidate, brokerId }) } });
    await view.mountTwice();
    view.choose(0, "root-a:portfolio:alpha");
    view.choose(1, "account-" + brokerId);
    assert.match(view.render(), /일반 현금 매수.*차단/);
    for (const bad of ["", "0", "0.001", "5.001", "100.001", "1e1", "12.5abc"]) {
      view.setCash(bad);
      assert.equal(view.button(1).props.disabled, true, bad);
    }
    for (const good of ["0.01", "0.5", "1", "1.15", "100"]) {
      view.setCash(good);
      assert.equal(view.button(1).props.disabled, false, good);
    }
  }
});

test("unavailable saved sources show their reasons and cannot be used for a metadata write", async () => {
  let writes = 0;
  const view = harness({ api: {
    getDirectStrategies: async () => ({ ok: true, candidates: [], accounts: [matchingAccount], unavailable: [
      { rootKey: "root-a", candidateId: "portfolio:mix", name: "BTC·삼성전자", reason: "여러 거래소 혼합 구성 미지원" },
      { rootKey: "root-a", candidateId: "strategy:plugin", name: "시험 전략", reason: "지원하지 않는 실시간 전략 플러그인입니다." },
    ] }),
    registerDirectStrategy: async () => { writes++; },
  } });
  await view.mountTwice();
  const html = view.render();
  assert.match(html, /저장본별 연결 차단 사유/);
  assert.match(html, /BTC·삼성전자<\/th><td>여러 거래소 혼합 구성 미지원/);
  assert.match(html, /지원하지 않는 실시간 전략 플러그인/);
  assert.doesNotMatch(html, /연결할 저장본 없음/);
  view.choose(0, "root-a:portfolio:mix");
  view.choose(1, "account-kis");
  assert.equal(view.button(1).props.disabled, true);
  await view.button(1).props.onClick();
  assert.equal(writes, 0);
});

test("post-registration readback waits for an in-progress account response before starting a fresh snapshot", async () => {
  const coordinator = createSnapshotReadCoordinator();
  let stopAccountRead;
  const account = coordinator.runAccount(() => new Promise(resolve => { stopAccountRead = resolve; }));
  const order = [];
  const check = coordinator.waitForPendingReads().then(() => coordinator.runSnapshot(() => order.push("new snapshot")));
  await Promise.resolve();
  assert.deepEqual(order, []);
  await Promise.resolve();
  stopAccountRead();
  await Promise.all([account, check]);
  assert.deepEqual(order, ["new snapshot"]);
});

