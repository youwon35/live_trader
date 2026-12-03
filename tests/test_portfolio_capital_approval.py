from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import os
import sqlite3
import unittest

from trading_runtime.order_coordination import CoordinationError, OrderCoordinator
from trading_runtime.portfolio_observation import approve_binance_spot_capital, binance_spot_binding
from live_trader import brokers, live_adapters, portfolio_capital, state
from live_trader.account_profiles import saved_account_profiles
from live_trader.owned_deployment_capital import OwnedCapitalStore
from live_trader.read_only_account import runtime_settings
from test_portfolio_risk_admission import FakePortfolioRiskReads


def fixture_spot_capital_binding(key, available="1000"):
    return binance_spot_binding({
        "accountType": "SPOT", "uid": 8765432101,
        "balances": [{"asset": "USDT", "free": available, "locked": "0"}],
    }, credential_id=key, binding_slot="live-trader-binance-spot", observed_at=datetime.now(timezone.utc), live=True)


def fixture_spot_capital_grant(coordinator, owner, *, key, principal="100"):
    return approve_binance_spot_capital(
        fixture_spot_capital_binding(key), coordinator,
        owner_id=owner, mandate_id="fixture:" + owner, approved_quote=Decimal(principal),
    )


class FakeLivePortfolioApproval:
    def __init__(self, root, coordinator, *, uid, key, available):
        self.root = Path(root)
        self.coordinator = coordinator
        self.uid = uid
        self.key = key
        self.available = available
        self.sent = []
        self.sessions = {}
        self.session_id = None
        self.risk = FakePortfolioRiskReads(key, "synthetic-test-secret", self.spot_account)
        self.risk_accounts = set()

    def spot_account(self):
        return {"accountType": "SPOT", "uid": self.uid,
                "balances": [{"asset": "USDT", "free": self.available, "locked": "0"}]}

    def private_request(self, request):
        assert request.headers["X-MBX-APIKEY"] == self.key
        if (request.method, request.endpoint) == ("GET", "/api/v3/account"):
            return {"ok": True, "json": self.spot_account()}
        assert (request.method, request.endpoint) == ("POST", "/api/v3/order")
        self.sent.append(dict(request.query))
        return {"ok": True, "json": {"orderId": len(self.sent), "status": "NEW"}}

    def review(self, deployment_id, percent):
        account = next(row for row in saved_account_profiles(runtime_settings()) if row["brokerId"] == "binance")
        deployment = {
            "deploymentId": deployment_id, "route": "binance", "environment": "LIVE",
            "revision": 1,
            "accountId": account["accountBindingId"],
            "permissions": {
                "liveReviewBindingHash": "a" * 64, "liveAccountProfileId": account["profileId"],
                "liveAccountFingerprint": account["accountFingerprint"],
                "liveAccountCredentialConfigurationHash": account["credentialConfigurationHash"],
                "liveCapitalPolicy": {"basis": "ACCOUNT_AVAILABLE_CASH", "percent": percent},
            },
        }
        scope = {
            "runtimeScopeId": "runtime-" + deployment_id, "brokerId": "binance", "deploymentId": deployment_id,
            "capitalCurrency": "USDT", "accountBindingId": account["accountBindingId"],
            "accountFingerprint": account["accountFingerprint"],
            "credentialConfigurationHash": account["credentialConfigurationHash"],
        }
        return deployment, scope

    def start(self, deployment_id="fake-live-deployment", percent="60"):
        deployment, scope = self.review(deployment_id, percent)
        strategy = {
            "deployment_id": deployment_id, "strategy_id": "strategy-fixture", "broker_id": "binance",
            "symbol": "ETHUSDT", "artifact_source_path": str(self.root / "fixture.json"),
        }
        binding = {"bindingHash": "c" * 64, "revision": deployment["revision"],
                   "executionPermissionDigest": state._normalized_execution_permission_digest(deployment["permissions"])}
        manifest = SimpleNamespace(deployment_id=deployment_id, manifest_hash="b" * 64, portfolio_artifact_hash="",
                                   metadata={"deploymentBinding": binding})

        def create(**kwargs):
            session = SimpleNamespace(**kwargs, lifecycle="PREFLIGHT")
            self.sessions[session.session_id] = session
            return session

        def transition(session_id, lifecycle, **_kwargs):
            self.sessions[session_id].lifecycle = lifecycle
            return self.sessions[session_id]

        with ExitStack() as stack:
            patches = (
                ("portfolio_rows", ()), ("strategy_rows", [strategy]), ("_operational_strategy", strategy),
                ("strategy_broker_id", "binance"), ("direct_execution_ready", True),
                ("ensure_operational_deployment_manifest", manifest), ("_live_deployment_binding_is_executable", True),
                ("_operational_manifest_inputs", {}), ("_operational_manifest_matches_inputs", True),
                ("resolve_continuous_runtime_scope", scope), ("_current_live_deployment_binding", binding),
            )
            for name, value in patches:
                stack.enter_context(patch.object(state, name, return_value=value))
            stack.enter_context(patch.object(state, "DeploymentStore", return_value=SimpleNamespace(get=lambda _: deployment)))
            stack.enter_context(patch.object(state, "OPERATIONAL_GOVERNANCE", SimpleNamespace(
                latest_preflight_for_deployment=lambda _: SimpleNamespace(snapshot_id="preflight"),
                preflight_validity=lambda _: {"valid": True}, create_runtime_session=create,
                transition_runtime_session=transition,
            )))
            session, _ = state._prepare_operational_runtime_session("crypto", "SMALL_LIVE", "", deployment_id, "strategy-fixture")
        self.session_id = session.session_id
        return session.metadata["capitalApproval"]

    def buy(self, session_id, quote, *, symbol="ETHUSDT", order_id="live-fixture-buy", risk_reducing=False):
        if self.uid is not None and self.uid not in self.risk_accounts:
            self.risk.configure(self.coordinator)
            self.risk_accounts.add(self.uid)
        router = brokers.LiveBrokerRouter(
            coordination_owner_id="live-runtime:" + session_id, order_coordinator=self.coordinator,
        )
        return router.place_order({
            "broker_id": "binance", "symbol": symbol, "side": "BUY", "order_type": "MARKET",
            "quantity": "1", "price": quote, "notional": quote, "identifier": order_id, "risk_reducing": risk_reducing,
        })


@contextmanager
def fake_live_portfolio_approval(root, coordinator, *, uid=8765432101, key="synthetic-live-capital-key", available="100"):
    fixture = FakeLivePortfolioApproval(root, coordinator, uid=uid, key=key, available=available)
    with ExitStack() as stack:
        fixture.risk.attach(stack)
        stack.enter_context(patch.dict(os.environ, {
            "BINANCE_API_KEY": key, "BINANCE_API_SECRET": "synthetic-test-secret",
            "BINANCE_BASE_URL": "", "BINANCE_FUTURES_BASE_URL": "",
        }))
        stack.enter_context(patch.object(state, "APP_DATA_ROOT", Path(root)))
        stack.enter_context(patch.dict(state.STATE, {"active_runtime_session_ids": {}}))
        stack.enter_context(patch.object(portfolio_capital, "OrderCoordinator", return_value=coordinator))
        stack.enter_context(patch.object(brokers, "send_prepared_request", side_effect=fixture.private_request))
        stack.enter_context(patch.object(brokers, "real_orders_enabled", return_value=True))
        stack.enter_context(patch.object(brokers, "ordinary_binance_final_mutation_boundary", return_value=nullcontext()))
        stack.enter_context(patch.object(live_adapters, "binance_symbol_rules", return_value={"minNotional": Decimal("0")}))
        yield fixture


class LivePortfolioCapitalApprovalTests(unittest.TestCase):
    def setUp(self):
        temporary = self.enterContext(TemporaryDirectory())
        self.root = Path(temporary)
        self.coordinator = OrderCoordinator(self.root / "coordinator.sqlite3")
        self.live = self.enterContext(fake_live_portfolio_approval(self.root, self.coordinator))

    def test_exact_runtime_approval_and_wire_budget(self):
        grant = self.live.start()
        self.assertEqual(6_000_000_000, grant["principalUnits"])
        self.assertEqual("live-runtime:" + self.live.session_id, grant["executionOwnerId"])
        with self.assertRaisesRegex(brokers.BrokerNotReadyError, "CAPITAL_ORDER_EXCEEDS_GRANT"):
            self.live.buy(self.live.session_id, "60", order_id="including-fee-exceeds")
        self.assertEqual([], self.live.sent)
        self.assertTrue(self.live.buy(self.live.session_id, "50")["ok"])
        with self.assertRaisesRegex(brokers.BrokerNotReadyError, "CAPITAL_ORDER_EXCEEDS_GRANT"):
            self.live.buy(self.live.session_id, "10", order_id="cumulative-exceeds")
        self.assertEqual(["50"], [row["quoteOrderQty"] for row in self.live.sent])

    def test_retry_remains_same_grant_and_overlapping_deployment_does_not_start(self):
        previous = self.live.start()
        session = self.live.session_id
        with self.assertRaisesRegex(CoordinationError, "CAPITAL_LIMIT_EXCEEDED"):
            self.live.start(deployment_id="another-deployment")
        self.assertEqual([session], list(self.live.sessions))
        again = self.live.start()
        self.assertNotEqual(session, self.live.session_id)
        self.assertEqual(previous["grantId"], again["grantId"])
        with closing(sqlite3.connect(self.coordinator.path)) as db:
            self.assertEqual(1, db.execute("SELECT COUNT(*) FROM capital_grants").fetchone()[0])

    def test_missing_uid_unapproved_owner_and_false_reducer_fail_before_wire(self):
        self.live.uid = None
        with self.assertRaisesRegex(CoordinationError, "CAPITAL_BINANCE_SPOT_UID_UNAVAILABLE"):
            self.live.start()
        self.assertEqual({}, self.live.sessions)
        self.live.uid = 76543
        with self.assertRaisesRegex(brokers.BrokerNotReadyError, "CAPITAL_OPERATING_APPROVAL_REQUIRED"):
            self.live.buy("unapproved", "1")
        self.live.start()
        with self.assertRaisesRegex(brokers.BrokerNotReadyError, "CAPITAL_BINANCE_SPOT_BUY_CANNOT_REDUCE"):
            self.live.buy(self.live.session_id, "80", risk_reducing=True)
        self.assertEqual([], self.live.sent)

    def test_signed_wire_key_must_match_verified_account_read(self):
        self.live.start()
        build = brokers.build_binance_spot_order_request

        def different_wire_key(intent):
            return replace(build(intent), headers={"X-MBX-APIKEY": "other-wire-key"})

        with patch.object(brokers, "build_binance_spot_order_request", side_effect=different_wire_key):
            with self.assertRaisesRegex(brokers.PortfolioRiskOrderNotSent, "PORTFOLIO_RISK_WIRE_UNVERIFIED"):
                self.live.buy(self.live.session_id, "10")
        self.assertEqual([], self.live.sent)

    def test_signed_wire_quote_controls_the_amount_reserved(self):
        self.live.start()
        build = brokers.build_binance_spot_order_request

        def different_wire_quote(intent):
            original = build(intent)
            expanded = build({**intent, "quote_order_qty": "70"})
            return replace(expanded, query=original.query)

        with patch.object(brokers, "build_binance_spot_order_request", side_effect=different_wire_quote):
            with self.assertRaisesRegex(brokers.BrokerNotReadyError, "CAPITAL_ORDER_EXCEEDS_GRANT"):
                self.live.buy(self.live.session_id, "10")
        self.assertEqual([], self.live.sent)

    def test_reviewed_native_legacy_principal_is_not_recomputed(self):
        deployment, scope = self.live.review("fake-live-deployment", "60")
        local_scope = {
            "deploymentId": deployment["deploymentId"], "accountFingerprint": scope["accountFingerprint"],
            "credentialConfigurationHash": scope["credentialConfigurationHash"],
            "accountProfileId": deployment["permissions"]["liveAccountProfileId"],
            "reviewBindingHash": deployment["permissions"]["liveReviewBindingHash"],
            "quoteCurrency": "USDT", "capitalPercent": "60", "members": [], "scopeHash": "c" * 64,
        }
        store = OwnedCapitalStore(self.root / "logs" / "native_owned_capital.sqlite3")
        from datetime import datetime, timezone
        observation = {
            "accountBinding": "SAVED_CREDENTIAL_CONFIGURATION_OBSERVED",
            "profileId": local_scope["accountProfileId"], "currency": "USDT",
            "openOrders": "SYMBOL_NONE_OBSERVED", "asOf": datetime.now(timezone.utc).isoformat(), "availableCash": "80",
        }
        old = store.initialize(local_scope, observation)
        self.assertEqual("48", old["initialPrincipal"])
        grant = self.live.start()
        self.assertEqual(4_800_000_000, grant["principalUnits"])
        with self.assertRaisesRegex(ValueError, "LIVE_CAPITAL_EXISTING_PRINCIPAL_MISMATCH"):
            store.initialize(local_scope, observation, approved_principal="60")
        self.assertEqual("48", store.initialize(local_scope, observation, approved_principal="48")["initialPrincipal"])


if __name__ == "__main__":
    unittest.main()
