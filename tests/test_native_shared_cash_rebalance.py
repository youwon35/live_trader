from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import importlib
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from threading import RLock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import test_native_spot_quantity as fixture
from trading_runtime.continuous_runtime import (
    ClosedBar, OpenBoundary, PortfolioRuntimeEngine, RuntimeStrategySpec, StrategyBarDecision,
)
from trading_runtime.portfolio_runtime import required_warmup_bars


PACKAGE = fixture.PACKAGE
controller_module = importlib.import_module(PACKAGE + ".continuous_live")
rebalance = importlib.import_module(PACKAGE + ".native_shared_cash_rebalance")
NOW = datetime(2026, 7, 1, tzinfo=timezone.utc)


def live_sealed_specs():
    members = specs()
    policy = members[0].artifact["portfolioExecutionPolicy"]
    policy["sharedCash"].update(
        quantityModel="native-spot-quantity-v1",
        quantityContractHashes={
            spec.strategy_instance_id: spec.artifact["executionSizing"]["quantityContract"]["contractHash"]
            for spec in members
        },
    )
    return members


def specs(minimum_cash_weight=0, *, fractional=False, timeframe="1d", fee_percent=0, slippage_percent=0):
    weight = (1 - minimum_cash_weight) / 2
    policy = {
        "model": "target-weight-diff-orders", "feePercent": fee_percent, "slippagePercent": slippage_percent,
        "sharedCash": {"schemaVersion": "shared-cash-rebalance-v1", "schedule": "daily",
                       "orderTiming": "next-open", "strategyMode": "multi", "baseCurrency": "USDT",
                       "timeframe": timeframe, "targetVolatility": 0, "minimumCashWeight": minimum_cash_weight,
                       "weights": {"a": weight, "b": weight}, "positionFractions": {"a": 1, "b": 1}},
    }
    return tuple(RuntimeStrategySpec(
        "two-crypto", "f" * 64, key, key, key * 64, "ma_cross", f"BINANCE:{symbol}", symbol, timeframe,
        "binance", "binance", target_weight=weight, parameters={} if fractional else {"executionTiming": "next-open"},
        artifact={"portfolioExecutionPolicy": policy,
                  **({} if fractional else {"executionSizing": fixture.sizing(symbol=symbol, baseCurrency=asset, minNotional="1")})},
    ) for key, symbol, asset in (("a", "BTCUSDT", "BTC"), ("b", "ETHUSDT", "ETH")))


def candle(spec, boundary, price):
    start = boundary - timedelta(days=1) if spec.timeframe == "1d" else boundary - timedelta(minutes=1)
    observed = boundary + timedelta(milliseconds=50)
    return ClosedBar(
        spec.instrument_id, spec.symbol, spec.provider, spec.timeframe, start.isoformat(), boundary.isoformat(),
        price, price, price, price, 100, received_time=observed.isoformat(), source_provider=spec.provider,
    )


def opening(spec, boundary, price):
    return OpenBoundary(
        spec.instrument_id, spec.symbol, spec.provider, spec.timeframe, boundary.isoformat(), price,
        (boundary + timedelta(milliseconds=100)).isoformat(), spec.strategy_instance_id,
        spec.strategy_instance_id * 64, "BINANCE_WEBSOCKET", True,
    )


def projection(boundary, a, b, cash, **extra):
    return {
        "deploymentId": "fixture-deployment", "portfolioHash": "f" * 64, "quoteCurrency": "USDT",
        "equityScope": "OWNED_DEPLOYMENT_ONLY", "accountKnown": True, "accountFresh": True,
        "accountFingerprint": "1" * 64, "capitalScopeHash": "2" * 64, "reconciliationRequired": False,
        "ownedPositions": {"a": a, "b": b}, "ownedCash": cash, "availableCash": cash,
        "asOf": (boundary + timedelta(milliseconds=300)).isoformat(), **extra,
    }


def proof(plan, status, quantity, proceeds):
    return {"status": status, "filledQuantity": quantity, "netProceeds": proceeds,
            "evaluationKey": plan.observation.evidence["a"]["evaluationKey"]}


class NativeSharedCashRebalanceTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("transport forbidden")))
        fake_state = SimpleNamespace(
            STATE={"strategy_runner": {}}, append_audit=Mock(), snapshot=dict, RUNTIME_MODE_LOCK=RLock(),
            FUNCTIONAL_TEST_EXECUTION_PURPOSE="FUNCTIONAL_TEST",
        )
        self.enterContext(patch.dict(sys.modules, {PACKAGE + ".state": fake_state}))
        self.enterContext(patch.object(fixture.package, "state", fake_state, create=True))
        self.clock = SimpleNamespace(now=lambda *args: NOW + timedelta(seconds=1))
        self.enterContext(patch.object(controller_module, "datetime", self.clock))
        self.specs = specs()
        self.make_runtime(self.specs)

    def make_runtime(self, members):
        controller = controller_module.LiveContinuousController(fixture.APP)
        controller.profile_id = "crypto"
        controller.portfolio_id = "two-crypto"
        controller.deployment_id = "fixture-deployment"
        controller._configure_native_shared_cash_monitor(members)
        self.assertIsNotNone(controller._native_shared_cash_monitor, controller._native_shared_cash_issue)
        self.signals = {}

        def decision(spec, bar, history):
            return StrategyBarDecision(
                spec.strategy_instance_id, spec.strategy_id, self.signals[spec.strategy_instance_id],
                "isolated confirmed signal", bar, self.engine._evaluation_key(spec, bar),
                {"positionQuantity": 0},
            )

        self.monitor = controller._native_shared_cash_monitor
        self.controller = controller
        self.controller._submit_cycle_intent = Mock(side_effect=AssertionError("unexpected submit"))
        self.engine = PortfolioRuntimeEngine(
            members, mode="MONITOR", evaluator=decision, cycle_handler=controller._handle_cycle_locked,
            open_boundary_handler=controller._handle_native_open_boundary,
        )
        for spec in members:
            count = required_warmup_bars(spec)
            interval = timedelta(days=1) if spec.timeframe == "1d" else timedelta(minutes=1)
            history = (candle(spec, NOW - interval * steps, 100) for steps in range(count, 0, -1))
            self.engine.seed_history(spec.strategy_instance_id, history)
        self.controller.supervisor = SimpleNamespace(engine=self.engine)

    def synchronized_day(self, instant, signals, first_price, second_price, *, expect_rebalance=True):
        self.clock.now = lambda *args: instant + timedelta(seconds=1)
        self.signals = dict(zip(("a", "b"), signals))
        first, second = self.engine.specs
        self.engine.ingest_closed_bar(candle(first, instant, first_price))
        pending = self.engine.ingest_open_boundary(opening(first, instant, first_price))["sharedCashRebalance"]
        self.assertEqual(("WAITING_SYNCHRONIZED_OPEN", 1), (pending["status"], pending["observedMembers"]))
        self.engine.ingest_closed_bar(candle(second, instant, second_price))
        result = self.engine.ingest_open_boundary(opening(second, instant, second_price))
        self.assertFalse(result["orderAuthorityGranted"])
        self.assertFalse(result["sharedCashRebalance"]["orderAuthorityGranted"])
        expected = "SYNCHRONIZED_OBSERVATION" if expect_rebalance else "SYNCHRONIZED_NO_REBALANCE"
        self.assertEqual(expected, result["sharedCashRebalance"]["status"])
        return self.monitor.latest_observation

    def test_native_cycle_consumes_hold_at_next_daily_open(self):
        initial = self.synchronized_day(NOW, ("BUY", "BUY"), 100, 100)
        before = projection(NOW, "0", "0", "1000")
        first_plan = initial.plan(before, now=self.clock.now())
        self.assertEqual(first_plan.reductions, {})
        first_buys = first_plan.increases(before, terminal_reductions={}, now=self.clock.now())
        self.assertEqual({k: Decimal(v["quantity"]) for k, v in first_buys.items()}, {"a": 5, "b": 5})

        next_day = NOW + timedelta(days=1)
        daily = self.synchronized_day(next_day, ("HOLD", "HOLD"), 200, 100)
        before = projection(next_day, "5", "5", "0")
        plan = daily.plan(before, now=self.clock.now())
        self.assertEqual((daily.reason, plan.equity, plan.targets), ("daily", 1500, {"a": 750, "b": 750}))
        self.assertEqual(Decimal(plan.reductions["a"]["quantity"]), Decimal("1.25"))
        after = projection(next_day, "3.75", "5", "250")
        buy = plan.increases(after, terminal_reductions={"a": proof(plan, "FILLED", "1.25", "250")}, now=self.clock.now())
        self.assertEqual(Decimal(buy["b"]["quantity"]), Decimal("2.5"))
        self.assertEqual(Decimal("5") + Decimal(buy["b"]["quantity"]), Decimal("7.5"))
        self.controller._submit_cycle_intent.assert_not_called()

    def test_native_monitor_requires_timely_provider_event_and_receipt(self):
        cases = [(1, 1, True), (30, 30, True), (1, 30, True), (1, 30.000001, False),
                 (30.000001, 30.000001, False), (45, 45, False), (1, 121, False), (2, 1, False)]
        members = specs(timeframe="1m")
        for event_delay, receipt_delay, eligible in cases:
            with self.subTest(event=event_delay, receipt=receipt_delay):
                monitor = rebalance.NativeSharedCashMonitor(members, "fixture-deployment")
                for spec in members:
                    close = candle(spec, NOW, 90)
                    monitor.stage(StrategyBarDecision(spec.strategy_instance_id, spec.strategy_id, "BUY", "fixture",
                                                       close, spec.strategy_instance_id), now=NOW)
                    event = replace(opening(spec, NOW, 100), observed_time=(NOW + timedelta(seconds=event_delay)).isoformat())
                    result = monitor.observe(event, now=NOW + timedelta(seconds=receipt_delay))
                    self.assertFalse(result["orderAuthorityGranted"])
                self.assertEqual(monitor.latest_observation is not None, eligible)
                self.assertEqual(result["status"], "SYNCHRONIZED_OBSERVATION" if eligible else "UNVERIFIED_OPEN")

    def test_live_admission_checks_the_hash_and_exact_roster_of_native_source_contracts(self):
        members = live_sealed_specs()
        policy = members[0].artifact["portfolioExecutionPolicy"]
        self.assertEqual(rebalance.live_shared_cash_execution_blocker(policy, members), "")
        self.assertTrue(rebalance.live_shared_cash_execution_blocker(policy, members[:1]))
        self.assertTrue(rebalance.live_shared_cash_execution_blocker(policy, (
            replace(members[0], artifact={**members[0].artifact, "executionSizing": fixture.sizing(symbol="BTCUSDT", baseCurrency="BTC")}),
            members[1],
        )))
        fractional = specs(fractional=True)
        self.assertTrue(rebalance.live_shared_cash_execution_blocker(fractional[0].artifact["portfolioExecutionPolicy"], fractional))

    def test_live_controller_queues_after_checkpoint_and_reconciles_partial_sale_once(self):
        from test_native_shared_cash_dispatch import FakeBroker

        self.make_runtime(live_sealed_specs())
        controller = self.controller
        controller.mode = "SMALL_LIVE"
        controller.runtime_data_root = Path(self.enterContext(TemporaryDirectory()))
        controller.runtime_scope = SimpleNamespace(account_fingerprint="1" * 64, runtime_id="runtime-fake")
        controller.supervisor.running = True
        controller.supervisor.phase = "RUNNING"
        fake_state = sys.modules[PACKAGE + ".state"]
        lock = RLock()
        fake_state.RUNTIME_MODE_LOCK = SimpleNamespace(
            acquire=lock.acquire, release=lock.release, owned_by_current_thread=lock._is_owned,
        )
        fake_state.STATE["dry_run"] = False
        broker = FakeBroker()
        broker.positions = ("5", "0")
        order_legs = {}
        terminal_ids = []
        controller._native_runtime = SimpleNamespace(
            shared_cash_projection=broker.project,
            shared_cash_terminal_order=lambda observation, member_id, leg, *, idempotency_key: (
                terminal_ids.append((member_id, idempotency_key)) or broker.lookup(observation, leg)
            ),
        )

        def prepare(spec, observation, leg, projection, scope):
            self.assertFalse(lock._is_owned(), "read-only preflight under checkpoint lock")
            self.assertEqual(scope.account_fingerprint, leg["accountFingerprint"])
            self.assertEqual(leg["boundary"]["sourceArtifactHash"], spec.artifact_hash)
            order_legs[leg["intentKey"]] = leg
            return controller_module.OrderIntent(
                strategy_id=spec.strategy_id, asset="crypto", symbol=spec.symbol, side=leg["side"],
                quantity=float(leg["quantity"]), reference_price=float(leg["fillPrice"]),
                mode="SMALL_LIVE", reason="fake shared-cash signal", metadata={
                    "runtime_evaluation_key": leg["evaluationKey"], "broker_id": "binance",
                    "deployment_id": controller.deployment_id, "portfolio_id": controller.portfolio_id,
                    "portfolio_hash": spec.portfolio_hash, "shared_cash_round_id": leg["roundId"],
                    "shared_cash_intent_key": leg["intentKey"], "native_account_fingerprint": leg["accountFingerprint"],
                    "native_deployment_scope_hash": leg["capitalScopeHash"],
                },
            )

        def submit(intent):
            self.assertFalse(lock._is_owned(), "transport under checkpoint lock")
            leg = order_legs[intent.metadata["shared_cash_intent_key"]]
            broker.submit(leg)
            return {"ok": True, "order": {"order_id": leg["intentKey"], "state": "submitted"}}

        self.enterContext(patch.object(controller, "_shared_cash_order_intent", side_effect=prepare))
        self.enterContext(patch.object(controller, "_submit_deferred_intent", side_effect=submit))
        runtime = importlib.import_module(PACKAGE + ".native_shared_cash_runtime")

        class Clock(datetime):
            @classmethod
            def now(cls, *args):
                return broker.now

        self.enterContext(patch.object(runtime, "datetime", Clock))
        controller._configure_native_shared_cash_driver()
        driver = controller._native_shared_cash_driver
        with controller._dispatcher():
            self.synchronized_day(NOW, ("SELL", "BUY"), 200, 100)
            self.assertEqual(driver.advance_once()["status"], "WAITING_OPEN")
        self.assertEqual(driver.advance_once()["status"], "WAITING_SALE_TERMINAL")
        sale, = broker.sent
        broker.prove(sale, "PARTIALLY_FILLED", "1", "200")
        broker.positions = ("4", "0")
        broker.cash = "200"
        broker.as_of = NOW + timedelta(seconds=2)
        self.assertEqual(driver.advance_once()["status"], "WAITING_SALE_TERMINAL")
        broker.prove(sale, "CANCELED", "1", "200", seconds=3)
        self.assertEqual(driver.advance_once()["status"], "WAITING_SETTLED_CASH")
        broker.as_of = NOW + timedelta(seconds=4)
        self.assertEqual(driver.advance_once()["status"], "PURCHASES_STAGED")
        self.assertEqual(driver.advance_once()["status"], "WAITING_ORDER_TERMINAL")
        self.assertEqual([(leg["side"], leg["memberId"]) for leg in broker.sent], [("SELL", "a"), ("BUY", "b")])
        self.assertEqual(Decimal(broker.sent[1]["totalSpend"]), Decimal(200))
        self.assertEqual(driver.advance_once()["status"], "WAITING_ORDER_TERMINAL")
        self.assertEqual(len(broker.sent), 2)
        self.assertEqual(set(terminal_ids), {(leg["memberId"], leg["intentKey"]) for leg in broker.sent})

    def test_live_ticket_limits_binance_quote_after_repricing_account_fee(self):
        from test_native_spot_preflight import Reader, market, pre, ticket
        from trading_runtime.artifact_governance import stable_sha256

        controller = self.controller
        controller.mode = "SMALL_LIVE"
        fake_state = sys.modules[PACKAGE + ".state"]
        fake_state.asset_from_symbol = lambda *args, **kwargs: "crypto"
        fake_state.safe_float = lambda value, fallback: float(value)
        fake_state.runtime_market_integrity_dispatch_allowed = lambda intent: (True, "")
        spec = replace(live_sealed_specs()[1], parameters={
            "executionTiming": "next-open", "positionSize": 100, "fee": 0.1, "slippage": 0,
        })
        reader = Reader(spec)
        reader.mutations["/api/v3/exchangeInfo"] = {"symbols": [{
            **market(spec), "quoteOrderQtyMarketAllowed": True, "quoteAssetPrecision": 8,
        }]}
        contract = spec.artifact["executionSizing"]["quantityContract"]
        evidence = pre.observe_native_spot(reader, contract, side="BUY")
        instant = datetime.now(timezone.utc) - timedelta(seconds=1)
        observation = SimpleNamespace(
            opening=instant, policy=rebalance.shared_cash_policy(spec.artifact["portfolioExecutionPolicy"]),
        )
        boundary = {
            **opening(spec, instant, 100).to_dict(),
            "sourceArtifactHash": spec.artifact_hash, "evaluationKey": "fake-closed-evaluation",
            "closedBarEnd": instant.isoformat(), "closedBarHash": "c" * 64,
        }
        round_id = "e" * 64
        intent_key = "sc-" + stable_sha256([round_id, spec.strategy_instance_id, "BUY"])[:32]
        leg = {"side": "BUY", "accountFingerprint": "1" * 64, "capitalScopeHash": "2" * 64,
               "roundId": round_id, "intentKey": intent_key, "boundary": boundary, "evaluationKey": boundary["evaluationKey"],
               "quantity": "2", "referencePrice": "100", "totalSpend": "200", "reason": "daily"}
        balances = projection(instant, "4", "0", "200")
        context = {
            **balances, "deploymentEquity": "1000", "sourceArtifactHash": spec.artifact_hash,
            "strategyInstanceId": spec.strategy_instance_id, "nativeMarketObservation": evidence,
            "currentQuantityContract": evidence["currentQuantityContract"],
            "actualFeeRate": evidence["feeRate"], "asOf": evidence["asOf"],
        }
        actual = controller._shared_cash_order_intent(
            spec, observation, leg, {**balances, "memberContexts": {"b": {"BUY": context}}},
            SimpleNamespace(account_fingerprint=leg["accountFingerprint"], runtime_id="runtime-fake"),
        )
        order = ticket.validate_native_ticket(actual)
        model = actual.metadata["native_quantity_model"]
        self.assertEqual(order["clientOrderId"], intent_key)
        self.assertLess(Decimal(str(actual.quantity)), Decimal(leg["quantity"]))
        self.assertLessEqual(Decimal(order["quoteAmount"]) + Decimal(model["fee"]), Decimal(leg["totalSpend"]))

    def test_control_revocation_proves_only_the_exact_unsent_dispatch(self):
        dispatch = importlib.import_module(PACKAGE + ".continuous_dispatch")
        journal = dispatch.IntentJournal(Path(self.enterContext(TemporaryDirectory())) / "continuous.sqlite3")
        metadata = {
            "runtime_evaluation_key": "closed-evaluation", "broker_id": "binance",
            "deployment_id": "fixture-deployment", "portfolio_id": "two-crypto",
            "shared_cash_round_id": "c" * 64, "shared_cash_intent_key": "sc-" + "a" * 32,
        }
        intent = controller_module.OrderIntent(
            strategy_id="a", asset="crypto", symbol="BTCUSDT", side="SELL",
            quantity=1.0, reference_price=100.0, mode="SMALL_LIVE", reason="fake", metadata=metadata,
        )
        old_epoch = dispatch.dispatch_authority_epoch()
        control = dispatch.begin_control()
        dispatch.end_control(control)
        row = journal.enqueue(intent, expected_epoch=old_epoch)
        self.assertIsNone(journal.claim(row["command_id"]))
        self.assertTrue(journal.proven_never_dispatched(
            strategy="a", symbol="BTCUSDT", side="SELL", metadata=metadata,
        ))
        self.assertIsNone(journal.proven_never_dispatched(
            strategy="a", symbol="BTCUSDT", side="SELL",
            metadata={**metadata, "shared_cash_round_id": "d" * 64},
        ))

    def test_partial_terminal_sale_caps_buys_by_confirmed_cash(self):
        self.synchronized_day(NOW, ("BUY", "BUY"), 100, 100)
        next_day = NOW + timedelta(days=1)
        daily = self.synchronized_day(next_day, ("HOLD", "HOLD"), 200, 100)
        before = projection(next_day, "5", "5", "0")
        plan = daily.plan(before, now=self.clock.now())
        after = projection(next_day, "4.5", "5", "100")
        buy = plan.increases(after, terminal_reductions={"a": proof(plan, "CANCELED", "0.5", "100")}, now=self.clock.now())
        self.assertEqual({"b"}, set(buy))
        self.assertEqual(Decimal(buy["b"]["quantity"]), Decimal("1"))
        for terminal in ({}, {"a": proof(plan, "PARTIALLY_FILLED", "0.5", "100")}, {"a": proof(plan, "FILLED", "0.5", "100")},
                         {"a": {**proof(plan, "CANCELED", "0.5", "100"), "evaluationKey": "other"}}):
            with self.subTest(terminal=terminal), self.assertRaises(ValueError):
                plan.increases(after, terminal_reductions=terminal, now=self.clock.now())
        with self.assertRaisesRegex(ValueError, "정산액"):
            plan.increases({**after, "ownedCash": "200", "availableCash": "200"},
                           terminal_reductions={"a": proof(plan, "CANCELED", "0.5", "100")}, now=self.clock.now())
        with self.assertRaisesRegex(ValueError, "대조"):
            plan.increases({**after, "reconciliationRequired": True},
                           terminal_reductions={"a": proof(plan, "CANCELED", "0.5", "100")}, now=self.clock.now())
        with self.assertRaisesRegex(ValueError, "관측 시각"):
            plan.increases(after, terminal_reductions={"a": proof(plan, "CANCELED", "0.5", "100")},
                           now=next_day + timedelta(seconds=31))

    def test_buy_hold_stays_cash_and_sell_buy_respects_minimum_reserve(self):
        self.make_runtime(specs(0.2))
        first = self.synchronized_day(NOW, ("BUY", "HOLD"), 100, 100)
        before = projection(NOW, "0", "0", "1000")
        plan = first.plan(before, now=self.clock.now())
        self.assertEqual(plan.targets, {"a": 400.0, "b": 0.0})
        buys = plan.increases(before, terminal_reductions={}, now=self.clock.now())
        self.assertEqual(set(buys), {"a"})
        self.assertEqual(Decimal(buys["a"]["quantity"]), Decimal("4"))
        next_day = NOW + timedelta(days=1)
        rotated = self.synchronized_day(next_day, ("SELL", "BUY"), 100, 100)
        before = projection(next_day, "8", "0", "200")
        plan = rotated.plan(before, now=self.clock.now())
        self.assertEqual(plan.targets, {"a": 0.0, "b": 400.0})
        after = projection(next_day, "7", "0", "300")
        buys = plan.increases(after, terminal_reductions={"a": proof(plan, "CANCELED", "1", "100")}, now=self.clock.now())
        self.assertEqual(Decimal(buys["b"]["totalSpend"]), Decimal("100"))

    def test_stale_or_mismatched_open_and_live_route_cannot_submit(self):
        self.signals = {"a": "BUY", "b": "BUY"}
        first, second = self.engine.specs
        self.engine.ingest_closed_bar(candle(first, NOW, 100))
        pending = self.controller._handle_native_open_boundary(opening(first, NOW, 100))
        self.assertEqual(pending["sharedCashRebalance"]["status"], "WAITING_SYNCHRONIZED_OPEN")
        self.engine.ingest_closed_bar(candle(second, NOW, 100))
        self.clock.now = lambda *args: NOW + timedelta(seconds=31)
        stale = self.controller._handle_native_open_boundary(opening(second, NOW, 100))
        self.assertEqual(stale["sharedCashRebalance"]["status"], "UNVERIFIED_OPEN")
        self.assertIsNone(self.monitor.latest_observation)
        self.controller.mode = "SMALL_LIVE"
        denied = self.controller._handle_native_open_boundary(opening(first, NOW, 100))
        self.assertEqual(denied["action"], "SHARED_CASH_DISPATCH_BLOCKED")
        self.assertFalse(self.controller._spec_mode_allowed(first, "SMALL_LIVE"))
        self.controller._submit_cycle_intent.assert_not_called()

    def test_same_symbol_and_wrong_quote_are_rejected_before_monitoring(self):
        first, second = self.specs
        with self.assertRaisesRegex(ValueError, "서로 다른 종목"):
            rebalance.NativeSharedCashMonitor((first, replace(second, symbol=first.symbol)), "fixture-deployment")
        wrong = {**second.artifact, "executionSizing": fixture.sizing(symbol="ETHUSDC", quoteCurrency="USDC")}
        with self.assertRaisesRegex(ValueError, "동일 결제 통화"):
            rebalance.NativeSharedCashMonitor((first, replace(second, symbol="ETHUSDC", instrument_id="BINANCE:ETHUSDC", artifact=wrong)),
                                              "fixture-deployment")
        with self.assertRaisesRegex(ValueError, "봉 주기"):
            rebalance.NativeSharedCashMonitor(tuple(replace(spec, timeframe="1m") for spec in self.specs),
                                              "fixture-deployment")

    def test_exported_fractional_shape_uses_sealed_policy_and_distinct_model(self):
        self.make_runtime(specs(fractional=True, fee_percent=0.1, slippage_percent=0.2))
        opening = self.synchronized_day(NOW, ("BUY", "BUY"), 100, 100)
        before = projection(NOW, "0", "0", "1000")
        plan = opening.plan(before, now=self.clock.now())
        buys = plan.increases(before, terminal_reductions={}, now=self.clock.now())
        self.assertEqual("FRACTIONAL_RESEARCH_PROJECTION", self.monitor.status["quantityModel"])
        for model in buys.values():
            self.assertEqual("FRACTIONAL_RESEARCH_PROJECTION", model["quantityModel"])
            self.assertAlmostEqual(float(model["quantity"]), 500 / 1.001 / 100.2)
            self.assertLessEqual(Decimal(model["totalSpend"]), Decimal(500))
            self.assertFalse(model["orderAuthorityGranted"])
        self.controller._submit_cycle_intent.assert_not_called()

    def test_repeated_signal_in_same_utc_day_does_not_repeat_rebalance(self):
        self.make_runtime(specs(fractional=True, timeframe="1m"))
        first = self.synchronized_day(NOW, ("BUY", "HOLD"), 100, 100)
        unchanged = self.synchronized_day(NOW + timedelta(minutes=1), ("BUY", "HOLD"), 101, 99,
                                          expect_rebalance=False)
        self.assertIs(first, unchanged)
        revised = self.synchronized_day(NOW + timedelta(minutes=2), ("HOLD", "BUY"), 102, 98)
        self.assertEqual(revised.desired, {"a": True, "b": True})

    def test_early_native_open_is_buffered_until_its_own_predecessor(self):
        first, second = self.engine.specs
        self.signals = {"a": "BUY", "b": "BUY"}
        early = self.controller._handle_native_open_boundary(opening(first, NOW, 100))
        self.assertEqual(early["sharedCashRebalance"]["status"], "WAITING_VERIFIED_PREDECESSOR")
        self.engine.ingest_closed_bar(candle(second, NOW, 100))
        second_open = self.engine.ingest_open_boundary(opening(second, NOW, 100))
        self.assertEqual(second_open["sharedCashRebalance"]["status"], "WAITING_VERIFIED_PREDECESSOR")
        self.assertIsNone(self.monitor.latest_observation)
        self.engine.ingest_closed_bar(candle(first, NOW, 100))
        self.assertEqual(self.monitor.status["status"], "SYNCHRONIZED_OBSERVATION")
        self.assertEqual(self.monitor.status["targetSymbols"], {"a": "BTCUSDT", "b": "ETHUSDT"})
        self.controller._submit_cycle_intent.assert_not_called()

    def test_unbound_monitor_start_configures_read_only_shared_cash_without_deployment(self):
        members = specs(fractional=True)
        root = Path(self.enterContext(TemporaryDirectory()))
        source = root / "sealed_portfolio.json"
        source.touch()
        loaded = SimpleNamespace(
            path=source, specs=members, portfolio_id=members[0].portfolio_id, portfolio_hash=members[0].portfolio_hash,
            payload={"executionPolicy": members[0].artifact["portfolioExecutionPolicy"]},
        )
        manager = controller_module.LiveContinuousRuntimeManager(root, scope_resolver=lambda **scope: None)
        observer = manager.controllers["crypto"]
        supervisor = Mock()
        supervisor.snapshot.return_value = {"phase": "RUNNING", "running": True}
        self.enterContext(patch.object(observer, "_select_runtime_portfolio", return_value={"source_path": str(source)}))
        self.enterContext(patch.object(observer, "_loaded_portfolio_lineage_blocker", return_value=""))
        self.enterContext(patch.object(observer, "_matches_profile", return_value=True))
        self.enterContext(patch.object(observer, "_dispatch_status", return_value={"reconciliationRequired": False}))
        self.enterContext(patch.object(observer, "_ensure_native_runtime", side_effect=AssertionError("private native read")))
        self.enterContext(patch.object(controller_module, "load_portfolio_runtime_path", return_value=loaded))
        self.enterContext(patch.object(controller_module, "feeds_for_specs", return_value=[]))
        self.enterContext(patch.object(controller_module, "ContinuousRuntimeSupervisor", return_value=supervisor))
        self.enterContext(patch(PACKAGE + ".live_stock_profile_history.seed_profile_history", return_value=0))
        opened = manager.start("crypto", "MONITOR")
        self.assertTrue(opened["ok"], opened)
        self.assertEqual(opened["runtime"]["deploymentId"], "")
        self.assertEqual(opened["runtime"]["portfolioId"], members[0].portfolio_id)
        self.assertEqual(opened["runtime"]["sharedCashRebalance"],
                         {"status": "WAITING_SYNCHRONIZED_OPEN", "orderAuthorityGranted": False})
        self.assertFalse(manager._writer_leases)
        supervisor.start.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
