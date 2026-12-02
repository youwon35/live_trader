# Live Trader

Real-money trading console for the `trading-system` workspace.

`live_trader` executes eligible Backtester strategies using published market data. It works with:

- `stock_data_scraper`: market data collection and preparation
- `backtester`: strategy research, optimization, and artifact export
- `paper_trader`: optional simulation and historical deployment evidence

This app intentionally blocks live orders until an immutable Deployment, a fresh Preflight Snapshot, broker/account reconciliation, live strategy permissions, risk checks, and broker order adapters are ready. Enabling the real-order environment flag never submits an order by itself.

The desktop workspace has eight top-level tabs:

- 시작 점검
- 운용 전략
- 실거래 운용 (실행·중지 / 한도·안전장치)
- 계좌·잔고
- 주문·체결
- 실행 기록 (운영 이력 / 상세 로그)
- 연결·설정
- 주문 연결 시험

See [the architecture review](docs/architecture-review-20260906.md) for the current implementation limits and [the manual tab guide](docs/manual-tab-validation.md) for each tab's purpose, internal behavior, steps, and acceptance criteria.

Ordinary continuous dispatch is implemented. `execution_availability.py` reports availability from the durable stock and crypto queues. Unknown queue status or unresolved submissions block execution. A compatible Backtester Final PASS can be connected directly. Paper simulation is optional, and historical deployments with an explicit Paper evidence binding retain their evidence checks. Reviewed account and capital policy, current reconciliation, Preflight, native confirmation, and explicit runtime start still apply. [Shared strategy connection policy](https://github.com/youwon35/trading-system/blob/develop/docs/backtester-connection-policy.md)

The continuous manager binds each runtime to an exact broker, account, deployment, credentials and capital currency. Binance and Upbit portfolios can run independently at the same time, with separate modes, sessions, engines and stop controls. A process-wide account writer lease also protects source and packaged app instances. Cross-broker portfolios remain invalid. KIS uses separate KRW and USD capital books; simultaneous Korean and US runtimes on one KIS account remain blocked until a shared market-feed owner exists.

Shared-cash daily rebalancing monitors sealed Binance and Upbit spot portfolios on one venue, settlement currency, and timeframe with distinct instruments. The Live order path requires a reviewed Binance Spot USDT deployment with an exact native quantity contract for each constituent. Each round waits for synchronized confirmed bars and native opens. The durable journal records each order before submission. Follow-up buys require terminal sale states, exact fills and fees, and fresh account evidence that reconciles the proceeds to the deployment's available cash. An open partial fill waits for the sale to become terminal. A terminal sale can fund purchases with its executed portion. Uncertain submissions are held for reconciliation, and expired opening evidence closes the window for follow-up buys. Restarting with positions held by a stopped runtime preserves their existing ownership and can block dispatch from a new session. Upbit, other quote currencies and fractional-research portfolios support monitoring.

In the desktop automation panel, open the crypto tab and choose **최근 적격 코인 포트폴리오 관찰** to start the newest eligible portfolio without a deployment. The authenticated desktop endpoint `POST /api/runtime/start` accepts `profile_id: "crypto"` and `mode: "MONITOR"` with the portfolio, strategy, and deployment identifiers omitted. The runtime row shows the selected portfolio and, for supported contracts, the shared-cash observation time and target weights. Production monitoring reports market evidence and target weights. An owned-capital projection is required to calculate quantities.

The KIS native equity path connects authenticated read-only capability observations, whole-share protective limit orders, reviewed execution and cost reserve policies, owned capital, final tickets and exact terminal-order recovery. Production KIS authority remains closed, and a missing trusted currency conversion observation blocks a foreign-currency limit. The reviewed funding, broker observations and final manual-start checks still apply. [Account portfolio preparation](docs/account-portfolio-preparation-20261016.md)

## 토스증권 연결

**설정·진단 → 연결·설정 → 토스증권 연결**에서 Client ID와 Secret을 저장한 뒤 **계좌 목록 조회 (주문 없음)**를 누릅니다. 목록에서 사용할 계좌를 선택해 저장하고, 시장과 종목을 지정해 **계좌·종목 확인 (주문 없음)**을 실행할 수 있습니다. 인증정보를 교체하면 새 계좌 목록을 조회합니다.

## Run The Desktop App

```powershell
npm install
npm run build
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-desktop.txt
.\.venv\Scripts\python.exe -m live_trader
```

The Python process starts a local HTTP API and opens a WebView window when `pywebview` is installed. If WebView is unavailable, it opens the local URL in the default browser.

## Build EXE

```powershell
.\build_exe.ps1
```

Output:

```text
release\LiveTrader.exe
```

## Read-only Prelaunch Inventory

```powershell
.\.venv\Scripts\python.exe -B tools\prelaunch_readiness.py --artifact-root "$env:LOCALAPPDATA\trading-system\artifacts\strategy-core" --runtime-root "$env:LOCALAPPDATA\live_trader"
```

For source execution, pass the app directory as `--runtime-root`. The tool reads the exact stored artifacts, deployment definitions, saved account bindings and capital metadata without importing application state, contacting a broker, migrating credentials, or starting a runtime. Exit code 0 means the inventory was readable; the report remains `NOT_READY` because live broker evidence and final start are outside this read-only tool. It never grants trading permission.

## Required Broker/API Settings

Create `.env` next to this README for non-secret runtime flags. Do not commit real credentials.
The desktop app loads this file automatically on startup, without overriding OS-level environment variables.
Broker keys entered through the settings screen are stored in the app's protected secret store. On Windows this uses user-scoped DPAPI encryption; legacy plaintext secret values are migrated out of `.env` and the UI never returns them after saving.

```text
LIVE_TRADER_ENABLE_REAL_ORDERS=false
LIVE_TRADER_REQUIRE_OPERATOR_CONFIRMATION=true
KIS_APP_KEY=
KIS_APP_SECRET=
KIS_ACCOUNT_NO=
KIS_ACCOUNT_PRODUCT_CODE=
BINANCE_API_KEY=
BINANCE_API_SECRET=
```

The current implementation includes signed KIS/Binance/Upbit order adapters and private KIS/Upbit execution streams. Real orders require a compatible immutable source and deployment, account reconciliation, risk checks, explicit mode and route enablement, and a natural confirmed-bar signal. Binance USD-M Futures is unavailable through Direct Backtester account connections.

Route availability must be implemented and verified before a live test can proceed. For a supported route, the backend additionally requires exactly one Deployment, operator confirmation, appropriate mode and safety controls, and a fresh Preflight for that exact Deployment. Queue availability alone cannot satisfy these deployment-specific conditions. A Deployment, risk policy, account route, or risk-opening control change invalidates the Preflight and requires it to be run again. Tightening a safety control takes effect immediately; enabling new-entry protection still permits only independently verified position-reducing orders. The global Kill Switch blocks orders and requests cancellation of working orders; it never creates a position-flattening order.

Operational identity and recovery evidence are persisted as append-only records:

- immutable Deployment Manifest revisions and hashes
- expiring Preflight Snapshots
- Runtime Sessions and lifecycle events
- order/fill/audit events
- Incident state transitions

The selected Deployment broker's REST snapshot, private execution event state, and local event ledger must be freshly reconciled within 60 seconds before Preflight can pass. Cross-broker portfolios remain blocked until account-scoped Preflight supports every route. An unknown submit result is reconciled by Client Order ID and is never blindly retransmitted. A broker cancel acknowledgement remains `cancel_pending` until a later status/event reconciliation proves cancellation; a fill always takes precedence over a pending cancel.

## Binance Futures safety contract

- Each Futures strategy carries an immutable, sealed execution policy (margin mode, leverage, risk per trade, and maximum exposure). A malformed policy, seal mismatch, or broker-side drift fails closed.
- The read-only preflight simulator uses the current mark price, leverage bracket, maintenance margin, fees, funding, existing position, proposed notional, and protective-stop distance. Missing or non-finite inputs block the order.
- Capital is promoted in stages: `CANARY` (up to 10 USDT), `SMALL` (up to 25 USDT after at least 3 verified fills), then `FULL` (after at least 20 fills, 168 hours, and a clean `PASS` soak). `PASS_WITH_WARNING` never unlocks `FULL`.
- Live checks Scraper and Backtester dataset lineage against the immutable revision. Historical deployments with pinned Paper evidence also check the recorded Paper lineage.
- Risk-increasing Futures entries remain deliberately blocked until the entry and an exchange-native reduce-only `STOP_MARKET` order can be submitted and acknowledged as one fail-closed workflow. Position-reducing orders still require broker position truth.

## Headless continuous monitor

```powershell
release\LiveTrader.exe --daemon --profiles stock,crypto --mode MONITOR --poll-seconds 30
```

`scripts\install_monitor_task.ps1` installs the per-user Windows task `TradingSystem-LiveTrader-Monitor`; `scripts\uninstall_monitor_task.ps1` removes it. It deliberately starts in `MONITOR`, so a reboot never upgrades itself to live-order mode. Status is written to `%LOCALAPPDATA%\live_trader\logs\daemon_status.json`.

The unattended MONITOR soak report uses three terminal verdicts. `PASS` means
no incident was observed. `PASS_WITH_WARNING` is limited to a read-only broker
poll connectivity failure that automatically recovers within 120 seconds
(`LIVE_TRADER_SOAK_TRANSIENT_RECOVERY_SECONDS`, bounded to 15–300 seconds) while
the heartbeat, order/fill ledgers, program and broker position fingerprints,
real-order count, and daily-loss gate remain unchanged. The incident and its
recovery evidence stay in the JSON/SQLite report. Authentication or payload
errors, private-stream ambiguity, any order/position change, a real order in
MONITOR, heartbeat gap, loss-gate event, late/unrecovered disconnect, or
`FAILED`/`CRASHED`/`STALE` runtime remains `FAIL`.

- KIS domestic trades use `H0STCNT0` and are aggregated into the configured timeframe. Only a completed bucket reaches the strategy.
- Upbit `myOrder` and KIS domestic/overseas execution notifications use private WebSockets and reconnect independently from market data.
- REST account reconciliation remains a backstop. An ambiguous order outcome is never blindly resubmitted.

## Compatibility Notes

- Strategy artifacts are read from `LIVE_TRADER_STRATEGY_ARTIFACT_DIR` or `TRADER_STRATEGY_ARTIFACT_DIR` first, then `trading-system\packages\strategy-core`, then `%APPDATA%\trading_programs\strategies`.
- Strategy plugin folders are read from `LIVE_TRADER_STRATEGY_PLUGIN_DIR` or `TRADER_STRATEGY_PLUGIN_DIR`; when unset, each artifact folder's `plugins` subfolder is used.
- Shared live permission checks mirror `packages/trading-contracts`.
- The React UI imports `../../../packages/design/design-tokens.css`.
- Live execution checks the exact deployment, account and mode-specific permissions. Historical Paper-based deployments retain their pinned evidence checks. Limited-live eligibility applies to the limited-live mode.
