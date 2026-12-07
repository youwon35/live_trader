from __future__ import annotations

import json
import os
import socket
import tempfile
import time
import unittest
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from test_native_shared_cash_dispatch import FakeBroker, NOW as REBALANCE_OPEN, observed
from trading_runtime.capital_grants import CapitalGrantLedger, VerifiedCapitalLimit
from trading_runtime.order_coordination import OrderCoordinator
from trading_runtime.portfolio_observation import binance_credential_hash

from live_trader import brokers, env_settings, live_adapters, native_shared_cash_rebalance, native_shared_cash_runtime, state
from live_trader.account_profiles import saved_account_profiles
from live_trader.native_shared_cash_reporting import SharedCashDecisionReporter
from live_trader.owned_deployment_capital import reviewed_scope
from live_trader.portfolio_management import PortfolioManagementReads
from live_trader.portfolio_management import publish_portfolio_manager_report
from live_trader.read_only_account import ReadFailure


TEST_KEY = "pm-live-synthetic-key"
TEST_UID = 74720912
AS_OF = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def fake_spot_account(uid=TEST_UID):
    payload = {"accountType": "SPOT", "balances": [
        {"asset": "BTC", "free": "0.25", "locked": "0"},
        {"asset": "USDT", "free": "500", "locked": "0"},
    ]}
    if uid is not None:
        payload["uid"] = uid
    return payload


def shared_cash_scope(deployment_id, members):
    account = next(row for row in saved_account_profiles() if row["brokerId"] == "binance")
    deployment = {
        "deploymentId": deployment_id, "accountId": account["accountBindingId"], "route": "binance",
        "environment": "LIVE", "lifecycle": "live-small", "permissions": {
            "liveReviewBindingHash": "a" * 64, "liveAccountProfileId": account["profileId"],
            "liveAccountFingerprint": account["accountFingerprint"],
            "liveAccountCredentialConfigurationHash": account["credentialConfigurationHash"],
            "liveCapitalPolicy": {"basis": "ACCOUNT_AVAILABLE_CASH", "percent": "20"},
        },
    }
    return reviewed_scope(deployment, account, members)


def shared_cash_report(deployment_id, at, *, observed=None, weight="20"):
    scope = shared_cash_scope(deployment_id, [
        {"strategyInstanceId": "test-instance", "sourceArtifactHash": "b" * 64, "portfolioHash": "c" * 64,
         "symbol": "BTCUSDT", "quoteCurrency": "USDT"},
    ])
    identity = {"decisionId": "decision-" + deployment_id, "planId": "plan-" + deployment_id}
    sections = {
        "latestDecision": {**identity, "status": "PLAN_READY", "recordedAt": at.isoformat()},
        "allocation": {**identity, "status": "AVAILABLE", "asOf": (observed or at).isoformat(), "rows": [
            {"venue": "BINANCE_SPOT", "symbol": "BTCUSDT", "positionSide": "LONG",
             "desired": {"weight": weight, "basis": "NOTIONAL", "denominator": "DEPLOYMENT_NAV"}},
        ]},
    }
    return scope, sections


class FakeReadRouter(brokers.LiveBrokerRouter):
    def poll_execution_events(self, broker_id):
        if broker_id == "kis":
            return {"broker_id": "kis", "accounts": [], "positions": brokers.parse_kis_overseas_positions({
                "output1": [{"ovrs_pdno": "SOXS", "ovrs_cblc_qty": "3", "tr_crcy_cd": "USD", "ovrs_excg_cd": "AMS"}],
            })}
        if broker_id == "upbit":
            raise brokers.BrokerNotReadyError("offline synthetic adapter")
        return super().poll_execution_events(broker_id)


class FakePortfolioRead:
    def __init__(self, coordinator, uid, key):
        self.reader = PortfolioManagementReads(coordinator)
        self.key = key
        self.account = fake_spot_account(uid)
        self.requests = []

    def fake_private_read(self, request, **_kwargs):
        self.requests.append((request.provider, request.method, request.endpoint))
        assert request.method == "GET"
        assert request.headers["X-MBX-APIKEY"] == self.key
        if request.endpoint == "/api/v3/account":
            return {"ok": True, "json": self.account}
        if request.endpoint == "/fapi/v3/account":
            return {"ok": True, "json": {"totalWalletBalance": "200", "availableBalance": "100", "assets": []}}
        if request.endpoint == "/fapi/v3/positionRisk":
            return {"ok": True, "json": [{"symbol": "BTCUSDT", "positionSide": "SHORT", "positionAmt": "-0.2"}]}
        raise AssertionError(f"Unexpected fake broker read {request.endpoint}")

    def fake_public_read(self, method, url, **_kwargs):
        assert (method, url) == ("GET", "https://api.binance.com/api/v3/ticker/price")
        return {"ok": True, "json": [{"symbol": "BTCUSDT", "price": "10000"}]}

    def refresh(self):
        return state.refresh_broker_reconciliation()

    def view(self):
        return state.snapshot()["portfolioManagement"]


@contextmanager
def fake_live_portfolio_read(coordinator, *, uid=TEST_UID, key=TEST_KEY):
    fixture = FakePortfolioRead(coordinator, uid, key)
    with ExitStack() as stack:
        stack.enter_context(patch.object(state, "PORTFOLIO_MANAGEMENT_READS", fixture.reader))
        stack.enter_context(patch.object(state, "LiveBrokerRouter", FakeReadRouter))
        stack.enter_context(patch.object(state, "refresh_account_risk_budget"))
        stack.enter_context(patch.dict(state.STATE, {"broker_reconciliation": {}}))
        stack.enter_context(patch.dict(os.environ, {"BINANCE_API_KEY": key, "BINANCE_API_SECRET": "pm-fixture-secret",
            "BINANCE_BASE_URL": "", "BINANCE_FUTURES_BASE_URL": "", "TOSS_CLIENT_ID": "",
            "TRADING_SYSTEM_PORTFOLIO_MANAGER_DIR": str(coordinator.path.parent / "manager")}))
        stack.enter_context(patch.object(brokers, "send_prepared_request", side_effect=fixture.fake_private_read))
        stack.enter_context(patch.object(brokers, "http_json", side_effect=fixture.fake_public_read))
        # These tests fake only the previous account-poll boundary. Until the
        # background provider paths are invoked in their own integration suite,
        # report unavailable rather than letting a worker use any native socket.
        background = MagicMock()
        background.request.side_effect = ReadFailure("OFFLINE_FIXTURE")
        stack.enter_context(patch("live_trader.statement_reads.ReadOnlyTransport", return_value=background))
        original_snapshot = fixture.reader.snapshot
        stack.enter_context(patch.object(fixture.reader, "snapshot", side_effect=lambda **kwargs:
            original_snapshot(as_of=AS_OF, **kwargs)))
        try:
            yield fixture
        finally:
            fixture.reader._statements.wait(3)


class PortfolioManagementReadsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.coordinator = OrderCoordinator(Path(temp.name) / "coordinator.sqlite3")
        self.fixture = self.enterContext(fake_live_portfolio_read(self.coordinator))
        self.report = self.coordinator.path.parent / "manager/live_trader.json"

    def test_manager_feed_only_exports_verified_binance_cash_on_persisted_refresh(self):
        state.fetch_broker_snapshots(FakeReadRouter(), ("binance",))
        self.fixture.view()
        state.refresh_broker_reconciliation(publish_manager_report=False)
        self.assertFalse(self.report.exists())

        self.fixture.refresh()
        raw = self.report.read_text(encoding="utf-8")
        payload = json.loads(raw)
        self.assertEqual("trading-portfolio-manager-hub-v1", payload["schemaVersion"])
        self.assertEqual("live_trader", payload["appId"])
        account = payload["account"]
        self.assertEqual({"status", "asOf", "currency", "denominator", "availableCash"}, set(account))
        self.assertEqual(("OBSERVED", "USDT", "AVAILABLE_CASH", "500.00000000"),
                         tuple(account[key] for key in ("status", "currency", "denominator", "availableCash")))
        self.assertIsNotNone(datetime.fromisoformat(account["asOf"]).utcoffset())
        self.assertEqual({"status": "UNAVAILABLE"}, payload["reconciliation"])
        self.assertEqual({"status": "UNAVAILABLE"}, payload["protection"])
        for private_value in (str(TEST_UID), TEST_KEY, "pm-fixture-secret", "physicalAccountId", "BTCUSDT", "SOXS"):
            self.assertNotIn(private_value, raw)

        self.fixture.account = fake_spot_account(uid=None)
        self.fixture.view()
        self.assertEqual(raw, self.report.read_text(encoding="utf-8"))
        self.fixture.refresh()
        self.assertEqual({"status": "UNAVAILABLE"}, json.loads(self.report.read_text(encoding="utf-8"))["account"])

    def test_account_ledger_invalidates_signed_spot_and_discards_old_account_read(self):
        self.fixture.account = {"uid": TEST_UID, "accountType": "SPOT", "balances": [
            {"asset": "USDT", "free": "40", "locked": "2"},
        ]}
        state.refresh_broker_reconciliation(publish_manager_report=False)
        ledger = self.report.with_name("live_trader-account-ledger.json")
        first = json.loads(ledger.read_text(encoding="utf-8"))["wallets"][0]
        self.assertEqual(("40", "42"), (first["availableCash"], first["nav"]))
        self.assertNotIn(TEST_KEY, ledger.read_text(encoding="utf-8"))
        self.assertNotIn(str(TEST_UID), ledger.read_text(encoding="utf-8"))

        account = {"broker_id": "binance", "currency": "USDT", "broker_cash": 40}
        revision = state.STATE["account_configuration_revision"]
        state.STATE["broker_reconciliation"]["account_observations"]["binance"] = {"observedAt": "stale-original"}
        snapshot_at_save = []

        def save(values):
            os.environ.update(values)
            return settings_snapshot()

        def settings_snapshot():
            return {"fields": [{"key": "BINANCE_API_KEY", "configured": True}]}

        def finish_old_read(*args, **kwargs):
            snapshot_at_save.append(state.save_environment_settings({"BINANCE_API_KEY": "synthetic-new-key"}))
            return {"binance": {"accounts": [account], "positions": []}}

        keys = ("broker_reconciliation", "execution_events", "program_ledger", "broker_snapshot_poll", "broker_order_truth")
        with patch.dict(state.STATE, {key: deepcopy(state.STATE[key]) for key in keys}), \
             patch.object(env_settings, "save_env_settings", side_effect=save), \
             patch.object(env_settings, "env_settings_snapshot", side_effect=settings_snapshot), \
             patch.object(state, "_binance_functional_durable_authority_open", return_value=False), \
             patch.object(state, "_upbit_functional_durable_authority_open", return_value=False), \
             patch.object(state, "real_orders_enabled", return_value=False), \
             patch.object(state, "snapshot", side_effect=lambda: {"account_configuration_revision": state.STATE["account_configuration_revision"]}), \
             patch.object(state, "append_audit"), \
             patch.object(state, "fetch_broker_snapshots", side_effect=finish_old_read):
            result = state.refresh_broker_reconciliation()
            self.assertNotIn("binance", result["successful_account_brokers"])
            self.assertNotIn("binance", result["account_observations"])
            self.assertNotIn(account, result["accounts"])
        self.assertTrue(snapshot_at_save[0]["account_configuration_changed"])
        self.assertGreater(snapshot_at_save[0]["snapshot"]["account_configuration_revision"], revision)
        second = json.loads(ledger.read_text(encoding="utf-8"))["wallets"][0]
        self.assertEqual("NOT_OBSERVED", second["reason"])
        self.assertNotIn("accountKey", second)
        self.assertNotIn("nav", second)

    def test_manager_feed_cache_error_does_not_break_verified_read(self):
        blocked = self.coordinator.path.parent / "blocked"
        blocked.touch()
        with patch.dict(os.environ, {"TRADING_SYSTEM_PORTFOLIO_MANAGER_DIR": str(blocked)}):
            read = self.fixture.refresh()
        self.assertIn("binance", read["successful_account_brokers"])
        account = next(row for row in self.fixture.view()["accounts"] if row["broker"] == "binance")
        self.assertEqual("VERIFIED", account["status"])
        self.assertFalse(self.report.exists())

    def test_kis_owned_order_status_survives_binance_refresh_and_old_reads_do_not_win(self):
        settings = {"KIS_APP_KEY": "fake-kis-key", "KIS_APP_SECRET": "fake-kis-secret", "KIS_ACCOUNT_NO": "45678901",
                    "KIS_ACCOUNT_PRODUCT_CODE": "01", "KIS_BASE_URL": "", "KIS_ENV": "real"}
        with patch.dict(os.environ, settings):
            kis = next(row for row in saved_account_profiles() if row["brokerId"] == "kis")
            scope = {"accountProfileId": kis["profileId"]}
            now = datetime.now(timezone.utc)
            self.fixture.reader.publish_kis_reconciliation(scope, now, {"status": "VERIFIED", "filledCount": 1})
            self.fixture.reader.publish_kis_reconciliation(scope, now - timedelta(seconds=1), {"status": "UNKNOWN"})
            self.fixture.refresh()
            payload = json.loads(self.report.read_text(encoding="utf-8"))
            self.assertEqual(("USDT", "AVAILABLE_CASH"), (payload["account"]["currency"], payload["account"]["denominator"]))
            self.assertEqual({"status": "VERIFIED", "asOf": now.isoformat(),
                              "scope": "KIS_OWNED_ORDERS", "filledCount": 1}, payload["reconciliation"])
            with patch.dict(os.environ, {"KIS_ACCOUNT_NO": "23456789"}):
                self.fixture.reader.publish_kis_reconciliation(scope, now, {"status": "VERIFIED", "filledCount": 9})
                rotated = json.loads(self.report.read_text(encoding="utf-8"))
                self.assertEqual({"status": "UNAVAILABLE"}, rotated["reconciliation"])
                self.assertEqual({"status": "UNAVAILABLE"}, rotated["protection"])

    def test_newest_whole_shared_cash_decision_survives_broker_reports_without_duplicate_writes(self):
        reader = self.fixture.reader
        now = datetime.now(timezone.utc)
        settings = {"KIS_APP_KEY": "fake-kis-key", "KIS_APP_SECRET": "fake-kis-secret", "KIS_ACCOUNT_NO": "45678901",
                    "KIS_ACCOUNT_PRODUCT_CODE": "01", "KIS_BASE_URL": "", "KIS_ENV": "real"}
        with patch.dict(os.environ, settings), patch(
            "live_trader.portfolio_management.publish_portfolio_manager_report", wraps=publish_portfolio_manager_report,
        ) as publish:
            kis = next(row for row in saved_account_profiles() if row["brokerId"] == "kis")
            kis_scope = {"accountProfileId": kis["profileId"]}
            reader.publish_kis_reconciliation(kis_scope, now, {"status": "PENDING", "openOrderCount": 1})
            old_scope, old = shared_cash_report("deployment-a", now - timedelta(seconds=4), weight="20")
            new_scope, new = shared_cash_report("deployment-b", now - timedelta(seconds=3), weight="35")
            self.assertTrue(reader.publish_shared_cash_decision(old_scope, old))
            count = publish.call_count
            self.assertTrue(reader.publish_shared_cash_decision(old_scope, old))
            self.assertEqual(count, publish.call_count)
            self.assertTrue(reader.publish_shared_cash_decision(new_scope, new))

            # A delayed update to an older decision cannot replace a newer whole decision.
            late = deepcopy(old)
            late["allocation"]["asOf"] = (now - timedelta(seconds=1)).isoformat()
            self.assertFalse(reader.publish_shared_cash_decision(old_scope, late))
            newer = deepcopy(new)
            newer["allocation"]["asOf"] = (now - timedelta(seconds=1)).isoformat()
            self.assertTrue(reader.publish_shared_cash_decision(new_scope, newer))
            # Caller mutations cannot affect the next complete report.
            newer["allocation"]["rows"][0]["desired"]["weight"] = "99"
            reader.publish_kis_reconciliation(kis_scope, datetime.now(timezone.utc), {"status": "VERIFIED", "filledCount": 1})
            self.fixture.refresh()
            raw = self.report.read_text(encoding="utf-8")
            report = json.loads(raw)
            self.assertEqual(report["latestDecision"]["decisionId"], new["latestDecision"]["decisionId"])
            self.assertNotIn("allocation", report)
            self.assertEqual(["35"], [row["desired"]["weight"] for row in report["deploymentAllocation"]["rows"]])
            self.assertEqual((report["account"]["status"], report["reconciliation"]["filledCount"]), ("OBSERVED", 1))
            self.assertEqual(report["protection"], {"status": "UNAVAILABLE", "scope": "KIS_OWNED_ORDERS"})
            for private in (new_scope["scopeHash"], new_scope["accountFingerprint"], new_scope["credentialConfigurationHash"]):
                self.assertNotIn(private, raw)

    def _start_shared_cash_report_with_failed_writes(self):
        self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("real transport is forbidden")))
        observation = replace(observed(rebalance_module=native_shared_cash_rebalance), desired={"a": True, "b": False})
        deployment_id = observation.deployment_id
        members = [
            {"strategyInstanceId": member, "sourceArtifactHash": member * 64, "portfolioHash": observation.portfolio_hash,
             "symbol": contract["symbol"], "quoteCurrency": contract["quoteCurrency"]}
            for member, contract in observation.contracts.items()
        ]

        def current_scope():
            return shared_cash_scope(deployment_id, members)

        scope = current_scope()
        broker = FakeBroker()
        broker.positions = ("5", "0")
        calls = {"projection": 0, "lookup": 0, "marks": 0, "report_writes": []}

        def project(exact_observation, terminal_sales):
            calls["projection"] += 1
            return {**broker.project(exact_observation, terminal_sales), "accountUpdateMilliseconds": trade_at + 1000,
                    "accountFingerprint": scope["accountFingerprint"], "capitalScopeHash": scope["scopeHash"]}

        def lookup(exact_observation, leg):
            calls["lookup"] += 1
            return broker.lookup(exact_observation, leg)

        def marks(symbols, *, after):
            calls["marks"] += 1
            return {symbol: {"price": "200", "asOf": (after + timedelta(milliseconds=50)).isoformat()}
                    for symbol in symbols}

        replace_file = os.replace

        def transient_write_error(source, destination):
            if Path(destination) == self.report:
                report = json.loads(Path(source).read_bytes())
                btc = next((row for row in report.get("deploymentAllocation", {}).get("rows", [])
                            if row["symbol"] == "BTCUSDT"), {})
                actual = btc.get("postOrderActual", {}).get("weight")
                if actual is not None:
                    calls["report_writes"].append((report["latestDecision"]["decisionId"], actual))
                    if len(calls["report_writes"]) <= 2:
                        raise PermissionError("fixture report destination is temporarily busy")
            return replace_file(source, destination)

        self.enterContext(patch("trading_runtime.portfolio_manager_feed.os.replace", side_effect=transient_write_error))
        clock = SimpleNamespace(now=lambda _tz: broker.now, fromisoformat=datetime.fromisoformat)
        self.enterContext(patch.object(native_shared_cash_runtime, "datetime", clock))
        reporter = SharedCashDecisionReporter(
            current_scope, marks, self.fixture.reader.publish_shared_cash_decision,
            read_projection=lambda opening: project(opening, {}), clock=lambda: broker.now,
        )
        driver = native_shared_cash_runtime.SharedCashRuntimeDriver(
            self.coordinator.path.parent / "shared_cash.sqlite3", deployment_id, project=project, lookup=lookup,
            prepare=lambda _opening, leg, _projection: leg, submit=lambda leg, _epoch: broker.submit(leg),
            live=lambda: True, reporter=reporter,
        )

        def tick():
            result = driver.advance_once()
            with reporter._lock:
                writer = reporter._worker
            if writer:
                writer.join(timeout=3)
                self.assertFalse(writer.is_alive())
            return result

        def report():
            return json.loads(self.report.read_bytes())

        epoch = native_shared_cash_runtime.dispatch_authority_epoch()
        trade_at = int((REBALANCE_OPEN + timedelta(seconds=1)).timestamp() * 1000)
        driver.offer(observation, epoch)
        self.assertEqual(tick()["status"], "WAITING_SALE_TERMINAL")
        sale, = broker.sent
        broker.prove(sale, "CANCELED", "0.5", "100", seconds=2, clientOrderId=sale["intentKey"],
                     brokerOrderId="42", lastTradeMilliseconds=trade_at, settledThroughMilliseconds=trade_at + 1000)
        broker.positions, broker.cash = ("4.5", "0"), "100"
        broker.now, broker.as_of = REBALANCE_OPEN + timedelta(seconds=4), REBALANCE_OPEN + timedelta(seconds=3)
        self.assertEqual(tick()["status"], "COMPLETE")
        row = driver.journal.display_round(deployment_id)[0]
        self.assertEqual(driver.journal.read_display_observation(row)["weights"]["a"], "90")
        old_decision = report()
        self.assertEqual(old_decision["latestDecision"]["decisionId"], sale["roundId"])
        self.assertNotIn("postOrderActual", old_decision["deploymentAllocation"]["rows"][0])
        self.assertEqual(calls["report_writes"], [(sale["roundId"], "90")])
        return driver, observation, broker, calls, tick, report

    def test_shared_cash_publication_retries_after_two_failed_writes_without_requotes_or_resend(self):
        _, _, broker, calls, tick, report = self._start_shared_cash_report_with_failed_writes()
        sale, = broker.sent
        projections, lookups = calls["projection"], calls["lookup"]
        for seconds, attempts in ((5, 1), (8, 1), (9, 2), (10, 2), (13, 2)):
            broker.now = REBALANCE_OPEN + timedelta(seconds=seconds)
            self.assertEqual(tick()["status"], "COMPLETE")
            self.assertEqual(calls["report_writes"], [(sale["roundId"], "90")] * attempts)
            self.assertNotIn("postOrderActual", report()["deploymentAllocation"]["rows"][0])
        broker.now = REBALANCE_OPEN + timedelta(seconds=14)
        self.assertEqual(tick()["status"], "COMPLETE")
        self.recovered_report = self.report.read_bytes()
        recovered = report()
        self.assertEqual(recovered["latestDecision"]["decisionId"], sale["roundId"])
        self.assertEqual(recovered["latestDecision"]["reasonCode"], "SHARED_CASH_SETTLEMENT_OBSERVED")
        btc = recovered["deploymentAllocation"]["rows"][0]
        self.assertEqual((btc["decisionOrderStatus"], btc["decisionFilledQuantity"]), ("CANCELED", "0.5"))
        self.assertEqual((btc["postOrderActual"]["weight"], btc["postOrderActual"]["denominator"]), ("90", "DEPLOYMENT_NAV"))
        broker.now += timedelta(seconds=10)
        tick()
        self.assertEqual(calls["report_writes"], [(sale["roundId"], "90")] * 3)
        self.assertEqual((calls["projection"], calls["lookup"], calls["marks"], len(broker.sent)), (projections, lookups, 1, 1))

    def test_shared_cash_pending_publication_drops_after_account_change(self):
        driver, _, broker, calls, tick, report = self._start_shared_cash_report_with_failed_writes()
        with patch.dict(os.environ, {"BINANCE_API_KEY": "different-offline-fixture-account"}):
            self.fixture.reader.invalidate_accounts({"binance"})
            broker.now += timedelta(seconds=6)
            tick()
            broker.now += timedelta(seconds=6)
            tick()
            self.assertFalse(driver.reporter.retry_due())
            self.assertNotIn("deploymentAllocation", report())
            self.assertEqual((len(calls["report_writes"]), calls["marks"], len(broker.sent)), (1, 1, 1))

    def test_shared_cash_pending_publication_drops_after_new_round(self):
        driver, observation, broker, calls, tick, report = self._start_shared_cash_report_with_failed_writes()
        old_round = broker.sent[0]["roundId"]
        opening = observation.opening + timedelta(days=1)
        next_observation = replace(observation, opening=opening, prices={"a": Decimal(22), "b": Decimal(100)})
        broker.now, broker.as_of = opening + timedelta(seconds=1), opening + timedelta(milliseconds=500)
        driver.offer(next_observation, native_shared_cash_runtime.dispatch_authority_epoch())
        tick()
        new_report = report()
        self.assertNotEqual(new_report["latestDecision"]["decisionId"], old_round)
        self.assertTrue(all("postOrderActual" not in row for row in new_report["deploymentAllocation"]["rows"]))
        broker.now += timedelta(seconds=6)
        tick()
        self.assertFalse(driver.reporter.retry_due())
        self.assertEqual((len(calls["report_writes"]), calls["marks"], len(broker.sent)), (1, 1, 1))

    def test_shared_cash_unexpected_writer_exception_leaves_previous_report_retryable(self):
        reader = self.fixture.reader
        scope, sections = shared_cash_report("deployment", datetime.now(timezone.utc))
        with patch.object(reader, "_publish_manager_report", side_effect=OSError("fixture unexpected writer error")):
            with self.assertRaises(OSError):
                reader.publish_shared_cash_decision(scope, sections)
        self.assertFalse(self.report.exists())
        self.assertTrue(reader.publish_shared_cash_decision(scope, sections))
        self.assertEqual(json.loads(self.report.read_bytes())["latestDecision"]["decisionId"],
                         sections["latestDecision"]["decisionId"])

    def test_shared_cash_writer_rejects_wrong_scope_and_clears_only_on_binance_invalidation(self):
        reader = self.fixture.reader
        now = datetime.now(timezone.utc)
        scope, sections = shared_cash_report("deployment-a", now - timedelta(seconds=2))
        self.assertTrue(reader.publish_shared_cash_decision(scope, sections))
        reader.invalidate_accounts(("kis",))
        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8"))["deploymentAllocation"]["rows"][0]["symbol"], "BTCUSDT")

        mismatched = {**scope, "deploymentId": "different-deployment"}
        self.assertFalse(reader.publish_shared_cash_decision(mismatched, sections))
        modified = deepcopy(sections)
        modified["allocation"]["asOf"] = now.isoformat()
        modified["allocation"]["rows"][0]["symbol"] = "ETHUSDT"
        self.assertFalse(reader.publish_shared_cash_decision(scope, modified))
        modified["allocation"]["rows"][0]["symbol"] = "BTCUSDT"
        modified["allocation"]["rows"][0]["private"] = "must never leak"
        self.assertFalse(reader.publish_shared_cash_decision(scope, modified))
        self.assertTrue(reader.publish_shared_cash_decision(scope, sections))
        different_plan = deepcopy(sections)
        different_plan["allocation"].update(asOf=now.isoformat(), planId="replacement-plan")
        different_plan["latestDecision"]["planId"] = "replacement-plan"
        self.assertFalse(reader.publish_shared_cash_decision(scope, different_plan))

        reader.invalidate_accounts(("binance",))
        self.assertNotIn("deploymentAllocation", json.loads(self.report.read_text(encoding="utf-8")))
        self.assertFalse(reader.publish_shared_cash_decision(scope, sections))
        with patch.dict(os.environ, {"BINANCE_API_SECRET": "rotated-same-key-secret"}):
            rotated_scope, rotated = shared_cash_report("deployment-a", datetime.now(timezone.utc))
            self.assertEqual(scope["accountFingerprint"], rotated_scope["accountFingerprint"])
            self.assertFalse(reader.publish_shared_cash_decision(scope, rotated))
            self.assertTrue(reader.publish_shared_cash_decision(rotated_scope, rotated))
            self.assertIn("deploymentAllocation", json.loads(self.report.read_text(encoding="utf-8")))

    def test_journal_revision_supersedes_same_round_evidence_without_leaking_metadata(self):
        reader = self.fixture.reader
        now = datetime.now(timezone.utc)
        scope, report = shared_cash_report("deployment-a", now - timedelta(seconds=10), observed=now - timedelta(seconds=4))
        with patch("live_trader.portfolio_management.publish_portfolio_manager_report",
                   wraps=publish_portfolio_manager_report) as publish:
            self.assertFalse(reader.publish_shared_cash_decision(scope, report, round_revision=True))
            self.assertFalse(reader.publish_shared_cash_decision(scope, report, round_revision=-1))
            self.assertTrue(reader.publish_shared_cash_decision(scope, report, round_revision=2))
            self.assertTrue(reader.publish_shared_cash_decision(scope, report, round_revision=3))
            self.assertEqual(1, publish.call_count)
            changed = deepcopy(report)
            changed["latestDecision"]["status"] = "BLOCKED"
            changed["allocation"]["asOf"] = (now - timedelta(seconds=5)).isoformat()
            self.assertTrue(reader.publish_shared_cash_decision(scope, changed, round_revision=4))
            late = deepcopy(report)
            late["allocation"]["asOf"] = (now - timedelta(seconds=1)).isoformat()
            self.assertFalse(reader.publish_shared_cash_decision(scope, late, round_revision=3))
            self.assertFalse(reader.publish_shared_cash_decision(scope, late))
            changed["allocation"]["asOf"] = late["allocation"]["asOf"]
            self.assertTrue(reader.publish_shared_cash_decision(scope, changed, round_revision=4))
            self.assertEqual(3, publish.call_count)
        raw = self.report.read_text(encoding="utf-8")
        self.assertNotIn("roundRevision", raw)
        self.assertEqual(json.loads(raw)["latestDecision"]["status"], "BLOCKED")

    def test_normal_account_refresh_projects_exact_reads_and_shared_grants(self):
        source = self.fixture.refresh()
        view = self.fixture.view()
        self.assertFalse(view["orderAuthorityGranted"])
        self.assertNotIn(str(TEST_UID), json.dumps(view))
        self.assertNotIn(TEST_KEY, json.dumps(view))
        self.assertNotIn("_portfolio_management_binding", json.dumps(source))
        accounts = {entry["broker"]: entry for entry in view["accounts"]}
        spot = accounts["binance"]
        self.assertEqual("VERIFIED", spot["status"])
        self.assertEqual("UNKNOWN", accounts["binance-futures"]["status"])
        self.assertEqual("UNKNOWN", spot["wallets"][0]["status"])
        exposures = {entry["broker"]: entry["instrumentExposure"] for entry in view["instruments"]}
        self.assertEqual(("SOXS", "-3", "TRADING_DAY"),
            (exposures["kis"]["route"]["symbol"], exposures["kis"]["exposureMultiplier"], exposures["kis"]["resetPeriod"]))
        self.assertEqual(("spot", "1"), (exposures["binance"]["route"]["marketType"], exposures["binance"]["exposureMultiplier"]))
        self.assertEqual(("usdm-perpetual", "-1"),
            (exposures["binance-futures"]["route"]["marketType"], exposures["binance-futures"]["exposureMultiplier"]))
        account_id = spot["physicalAccountId"]
        ledger = CapitalGrantLedger(self.coordinator, verify_limit=lambda *_:
            VerifiedCapitalLimit(account_id, "SPOT", "USDT", 0, 100, "a" * 64, time.time()))
        limit = ledger.observe_limit(physical_account_id=account_id, wallet="SPOT", currency="USDT", expected_revision=0)
        ledger.grant_initial(request_id="fixture-live-grant", binding_id=spot["bindingId"], binding_revision=spot["bindingRevision"],
            credential_hash=binance_credential_hash(TEST_KEY), wallet="SPOT", currency="USDT", limit_revision=limit["revision"],
            owner_id="live", mandate_id="fixture", unit_scale=0, principal_units=60)
        verification = {entry["broker"]: entry for entry in self.fixture.view()["accounts"]}["binance"]
        self.assertEqual(("60", "40"), (verification["wallets"][0]["assignedUnits"], verification["wallets"][0]["remainingUnits"]))
        self.assertEqual(spot["bindingRevision"], verification["bindingRevision"])
        self.assertEqual(1, sum(endpoint == "/api/v3/account" for _, _, endpoint in self.fixture.requests))

    def test_missing_uid_changed_credentials_and_noncanonical_origin_fail_closed(self):
        self.fixture.refresh()
        read_spot = lambda: next(entry for entry in self.fixture.view()["accounts"] if entry["broker"] == "binance")
        self.assertEqual("VERIFIED", read_spot()["status"])
        with patch.dict(os.environ, {"BINANCE_API_KEY": "rotated-after-observation"}):
            self.assertEqual("UNKNOWN", read_spot()["status"])
        self.fixture.account = fake_spot_account(uid=None)
        self.fixture.refresh()
        self.assertEqual("BINANCE_SPOT_UID_UNAVAILABLE", read_spot()["reason"])
        self.fixture.account = fake_spot_account()
        with patch.dict(os.environ, {"BINANCE_BASE_URL": "https://example.invalid"}):
            self.fixture.refresh()
            self.assertEqual("UNKNOWN", read_spot()["status"])

    def test_product_metadata_does_not_treat_any_etf_or_balance_alias_as_exact_route(self):
        rows = [
            {"broker_id": "kis", "symbol": "SOXS", "currency": "USD", "exchange": "NASD", "broker_qty": 2},
            {"broker_id": "binance", "symbol": "BTC", "currency": "BTC", "broker_qty": 0.25},
        ]
        instruments = PortfolioManagementReads(self.coordinator).snapshot(accounts=[], positions=rows, as_of=AS_OF)["instruments"]
        self.assertEqual(2, len(instruments))
        self.assertTrue(all(row["instrumentExposure"]["status"] == "UNKNOWN" for row in instruments))

    def test_redirected_effective_url_cannot_attest_a_spot_account(self):
        self.fixture.refresh()
        read_spot = lambda: next(entry for entry in self.fixture.view()["accounts"] if entry["broker"] == "binance")
        self.assertEqual("VERIFIED", read_spot()["status"])
        opener = MagicMock()
        response = opener.open.return_value.__enter__.return_value
        response.status = 200
        response.geturl.return_value = "https://example.invalid/account"
        response.read.return_value = json.dumps(fake_spot_account(TEST_UID + 1)).encode()
        with patch.object(brokers, "send_prepared_request", live_adapters.send_prepared_request), patch(
            "live_trader.live_adapters.urllib.request.build_opener", return_value=opener,
        ):
            outcome = state.fetch_broker_snapshots(FakeReadRouter(), ("binance",))["binance"]
        self.assertIsInstance(outcome, brokers.BrokerNotReadyError)
        self.assertIn("redirect/effective URL change blocked", str(outcome))
        opener.open.assert_called_once()
        response.read.assert_not_called()
        self.assertEqual("UNKNOWN", read_spot()["status"])


if __name__ == "__main__":
    unittest.main()
