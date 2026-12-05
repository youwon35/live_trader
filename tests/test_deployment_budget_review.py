from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from live_trader.account_profiles import saved_account_profiles
from live_trader import state
from live_trader.deployment_budget_review import BASIS, PATH, SCHEMA, deployment_budget_review
from live_trader.direct_strategy import SCHEMA as DIRECT_BINDING_SCHEMA
from live_trader.server import LiveTraderHandler
from trading_runtime import DeploymentStore, seal_strategy_artifact
from trading_runtime.artifact_governance import stable_sha256
from trading_runtime.capital_review import BinanceSpotCapitalReview, binance_spot_open_orders_proof
from trading_runtime.order_coordination import OrderCoordinator
from trading_runtime.portfolio_observation import approve_binance_spot_capital, binance_spot_binding


class DeploymentBudgetReviewTests(TestCase):
    deployment_id = "direct:fixture"
    account = "private-synthetic-account"
    now = datetime(2026, 12, 4, 9, tzinfo=timezone.utc)

    def setUp(self):
        area = TemporaryDirectory()
        self.addCleanup(area.cleanup)
        self.root = Path(area.name)
        self.store, self.entry = self.register(self.root)

    def register(self, root, *, permissions=None, lifecycle="before-live-small"):
        source = seal_strategy_artifact({"id": "sealed-source", "strategy_id": "sealed-source"})
        store = DeploymentStore(root)
        store.create_definition(deployment_id=self.deployment_id, strategy_artifact=source, portfolio_artifact=None,
                                account_id=self.account, environment="LIVE", symbol="SOXS", route="kis", permissions=permissions or {
                                    "liveReviewBindingHash": "a" * 64, "liveCapitalPolicy": {"basis": BASIS, "percent": 20.5},
                                })
        entry = store.transition(self.deployment_id, lifecycle=lifecycle, mode="MONITOR", actor="fixture",
                                 reason="native offline approval")
        return store, entry

    def proposal(self, **change):
        return {"schemaVersion": SCHEMA, "decisionId": "decision-a", "planId": "plan-a", "planVersion": 3,
                "deploymentId": self.deployment_id, "deploymentRevision": self.entry["revision"],
                "definitionHash": self.entry["definitionHash"], "capitalBasis": BASIS, "observedPercent": "20.50",
                "targetPercent": "12.75", "expiresAt": (self.now + timedelta(minutes=20)).isoformat(), **change}

    def assert_non_mutating(self, result):
        self.assertEqual({key: result[key] for key in ("deploymentChanged", "capitalChanged", "orderAuthorityGranted", "ordersSubmitted")},
                         {"deploymentChanged": False, "capitalChanged": False, "orderAuthorityGranted": False, "ordersSubmitted": 0})
        self.assertNotIn(self.account, json.dumps(result))

    def review(self, proposal, *, roots=None):
        result = deployment_budget_review({"deploymentId": self.deployment_id, "proposal": proposal},
                                          roots=roots or [self.root], now=self.now)
        self.assert_non_mutating(result)
        return result

    def test_compare_only_saved_revisions_and_do_not_open_any_write_path(self):
        files = {p: p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        with patch.object(DeploymentStore, "locked", side_effect=AssertionError("deployment write-lock taken")):
            scope = deployment_budget_review({"deploymentId": self.deployment_id}, roots=[self.root], now=self.now)
            self.assert_non_mutating(scope)
            self.assertEqual(scope["status"], "SCOPE_ONLY")
            self.assertEqual(scope["scope"]["observedPercent"], "20.5")
            current = self.review(self.proposal())
            self.assertTrue(current["ok"])
            self.assertEqual(current["status"], "BOUND_REVIEW_ONLY")
            self.assertEqual(current["review"]["direction"], "RECALL")
            self.assertEqual(current["review"]["deltaPercentagePoints"], "-7.75")
            self.assertEqual(current, self.review(self.proposal()))
            self.assertEqual(self.review(self.proposal(targetPercent="0"))["review"]["direction"], "RECALL")
            self.assertEqual(self.review(self.proposal(targetPercent="20.5"))["review"]["direction"], "KEEP")
            self.assertEqual(self.review(self.proposal(targetPercent="30"))["review"]["direction"], "INCREASE")
        self.assertEqual({p: p.read_bytes() for p in self.root.rglob("*") if p.is_file()}, files)

    def test_old_revisions_wrong_selected_deployments_and_amounts_fail_closed(self):
        for reason, fields in (
            ("LIVE_DEPLOYMENT_ID_MISMATCH", {"deploymentId": "different-deployment"}),
            ("LIVE_DEPLOYMENT_CHANGED", {"deploymentRevision": 1}),
            ("LIVE_DEPLOYMENT_CHANGED", {"definitionHash": "b" * 64}),
            ("LIVE_CAPITAL_POLICY_CHANGED", {"observedPercent": "20"}),
            ("LIVE_CAPITAL_POLICY_CHANGED", {"capitalBasis": "NAV"}),
            ("PROPOSAL_PERCENT_INVALID", {"targetPercent": "100.01"}),
            ("PROPOSAL_PERCENT_INVALID", {"targetPercent": "1\n"}),
            ("PROPOSAL_EXACT_FIELDS_REQUIRED", {"planVersion": True}),
            ("PROPOSAL_EXACT_FIELDS_REQUIRED", {"side": "SELL"}),
            ("PROPOSAL_EXPIRY_INVALID", {"expiresAt": "2026-12-04T10:00:00"}),
            ("PROPOSAL_EXPIRED", {"expiresAt": self.now.isoformat()}),
        ):
            with self.subTest(fields=fields):
                result = self.review(self.proposal(**fields))
                self.assertFalse(result["ok"])
                self.assertEqual(result["reasonCode"], reason)

    def test_exact_scope_detects_a_real_transition_and_duplicate_or_unfinished_store(self):
        other = self.root / "other"
        self.register(other)
        rejected = self.review(self.proposal(), roots=[self.root, other])
        self.assertEqual(rejected["reasonCode"], "LIVE_DEPLOYMENT_NOT_UNIQUE")
        self.store.transition(self.deployment_id, lifecycle="live-small", mode="MONITOR", actor="fixture",
                              reason="exact persisted revision", expected_revision=self.entry["revision"])
        self.assertEqual(self.review(self.proposal())["reasonCode"], "LIVE_DEPLOYMENT_CHANGED")
        journal = self.root / "deployments/.deployment-transaction.json"
        journal.write_text("do not recover in review", encoding="utf-8")
        self.assertEqual(self.review(self.proposal())["reasonCode"], "LIVE_DEPLOYMENT_EVIDENCE_UNAVAILABLE")
        self.assertEqual(journal.read_text(encoding="utf-8"), "do not recover in review")

    def test_direct_native_binding_must_match_the_same_saved_capital_basis(self):
        basis = {"basis": BASIS, "percent": 20.5}
        direct = {"schemaVersion": DIRECT_BINDING_SCHEMA, "brokerId": "kis", "accountBindingId": self.account,
                  "capitalPolicy": basis, "strategyArtifact": self.entry["strategyArtifact"], "portfolioArtifact": {}}
        direct["bindingHash"] = stable_sha256(direct)
        other = self.root / "direct"
        _, entry = self.register(other, permissions={"directExecutionBinding": direct, "liveCapitalPolicy": basis}, lifecycle="backtested")
        self.assertTrue(self.review(self.proposal(definitionHash=entry["definitionHash"]), roots=[other])["ok"])
        invalid = self.root / "invalid"
        _, entry = self.register(invalid, permissions={"directExecutionBinding": direct, "liveCapitalPolicy": {**basis, "percent": 30}}, lifecycle="backtested")
        self.assertEqual(self.review(self.proposal(definitionHash=entry["definitionHash"]), roots=[invalid])["reasonCode"],
                         "LIVE_CAPITAL_POLICY_UNVERIFIED")

    def test_unknown_or_unreviewed_legacy_lifecycle_is_never_admitted(self):
        for lifecycle in ("backtested", "paused", "arbitrary-imported-lifecycle"):
            with self.subTest(lifecycle=lifecycle):
                root = self.root / lifecycle
                _, entry = self.register(root, lifecycle=lifecycle)
                self.assertEqual(self.review(self.proposal(definitionHash=entry["definitionHash"]), roots=[root])["reasonCode"],
                                 "LIVE_DEPLOYMENT_NOT_REVIEWABLE")

    def test_native_handler_requires_session_and_does_not_dispatch_commands(self):
        def handler(path, authorized=True):
            value = object.__new__(LiveTraderHandler)
            value.path = path
            value._authorize_functional_http = Mock(return_value=authorized)
            value.send_json = Mock()
            value.read_json = Mock(return_value={"deploymentId": self.deployment_id, "proposal": self.proposal()})
            return value

        with patch("live_trader.deployment_budget_review.configured_artifact_roots", return_value=[self.root]), patch(
                "live_trader.deployment_budget_review.datetime", wraps=datetime) as clock:
            clock.now.return_value = self.now
            anonymous = handler(PATH, authorized=False)
            anonymous.do_POST()
            anonymous.read_json.assert_not_called()
            invalid = handler(PATH + "?apply=true")
            invalid.do_POST()
            self.assertEqual(invalid.send_json.call_args.args[0]["reasonCode"], "LIVE_DEPLOYMENT_EXACT_REQUEST_REQUIRED")
            reader = handler(PATH)
            reader.do_GET()
            self.assertEqual(reader.send_json.call_args.kwargs["status"], 405)
            post = handler(PATH)
            post.do_POST()
            post._authorize_functional_http.assert_called_once_with(require_origin=True)
            result = post.send_json.call_args.args[0]
            self.assertEqual(result["status"], "BOUND_REVIEW_ONLY")
            self.assert_non_mutating(result)

    def test_native_binance_proposal_requires_explicit_confirmation_and_replays_once(self):
        root = self.root / "binance"
        settings = {"BINANCE_API_KEY": "fixture-key", "BINANCE_API_SECRET": "fixture-secret", "BINANCE_BASE_URL": ""}
        account = saved_account_profiles(settings)[0]["accountBindingId"]
        source = seal_strategy_artifact({"id": "sealed-spot", "strategy_id": "sealed-spot"})
        store = DeploymentStore(root)
        store.create_definition(deployment_id=self.deployment_id, strategy_artifact=source, portfolio_artifact=None,
            account_id=account, environment="LIVE", symbol="BTCUSDT", route="binance", permissions={
                "liveReviewBindingHash": "a" * 64, "liveCapitalPolicy": {"basis": BASIS, "percent": 20.5},
            })
        self.entry = store.transition(self.deployment_id, lifecycle="before-live-small", mode="MONITOR", actor="fixture",
                                      reason="native offline approval")
        self.now = datetime.now(timezone.utc)
        proposal = self.proposal(targetPercent="15")
        coordinator = OrderCoordinator(root / "shared.sqlite3", clock=lambda: self.now.timestamp())
        service = BinanceSpotCapitalReview(coordinator, app_id="live_trader")

        def observation():
            return binance_spot_binding({"uid": 12345678, "accountType": "SPOT",
                "balances": [{"asset": "USDT", "free": "100", "locked": "0"}]},
                credential_id=settings["BINANCE_API_KEY"], binding_slot="live-trader:binance-spot",
                observed_at=self.now, live=True)

        def open_orders(*_):
            return binance_spot_open_orders_proof([], credential_id=settings["BINANCE_API_KEY"],
                                                   observed_at=self.now, live=True)

        target = approve_binance_spot_capital(observation(), coordinator, owner_id="live-runtime:proposal-a",
                    mandate_id=f"live-deployment:{self.deployment_id}", approved_quote="20.5")["grantId"]
        companion = approve_binance_spot_capital(observation(), coordinator, owner_id="live-runtime:proposal-b",
                    mandate_id="live-deployment:companion", approved_quote="20")["grantId"]
        recall = service.preview(observation(), event="RECALL", targets=[{"grantId": companion, "activeQuote": "10"}],
                                 open_orders=open_orders())
        self.now += timedelta(seconds=1)
        service.apply(observation(), review_id=recall["reviewId"], open_orders=open_orders())
        self.now += timedelta(seconds=1)

        def post(action, payload, authorize=True):
            handler = object.__new__(LiveTraderHandler)
            handler.path = "/api/portfolio-capital/" + action
            handler._authorize_functional_http = Mock(return_value=authorize)
            handler.send_json = Mock()
            handler.read_json = Mock(return_value=payload)
            handler.do_POST()
            if not authorize:
                handler.read_json.assert_not_called()
                return None
            return handler.send_json.call_args.args[0]

        prefix = "live_trader.portfolio_capital."
        preview_body = {"proposal": proposal, "companionGrantId": companion}
        with (patch("live_trader.deployment_budget_review.configured_artifact_roots", return_value=[root]),
              patch(prefix + "runtime_settings", return_value=settings),
              patch(prefix + "OrderCoordinator", return_value=coordinator),
              patch(prefix + "read_binance_spot_capital_account", side_effect=lambda **_: ({}, observation())),
              patch(prefix + "_read_binance_spot_open_orders", side_effect=open_orders),
              patch(prefix + "binance_functional_authority_open_fail_closed", return_value=False),
              patch(prefix + "_PENDING_CAPITAL_REVIEW", None)):
            post("proposal-preview", preview_body, authorize=False)
            review = post("proposal-preview", preview_body)
            self.assertTrue(review["ok"], review)
            self.assertEqual("TRANSFER", review["event"])
            self.assertFalse(review["orderAuthorityGranted"])
            self.assertEqual("20.50000000", {row["grantId"]: row["activeQuote"] for row in
                                                service.list_grants(observation())["grants"]}[target])
            self.now += timedelta(seconds=1)
            wrong = post("apply", {"reviewId": review["reviewId"]})
            self.assertEqual("CAPITAL_PROPOSAL_SCOPE_INVALID", wrong["reasonCode"])
            applied = post("proposal-apply", {"reviewId": review["reviewId"], "proposal": proposal})
            self.assertTrue(applied["applied"], applied)
            self.assertFalse(applied["orderAuthorityGranted"])
            self.assertTrue(post("proposal-preview", preview_body)["applied"])
            current = {row["grantId"]: row["activeQuote"] for row in service.list_grants(observation())["grants"]}
            self.assertEqual({target: "15.00000000", companion: "15.50000000"}, current)
            self.assertEqual([], coordinator.list_owned(owner_id="live-runtime:proposal-a")["intents"])
            store.transition(self.deployment_id, lifecycle="live-small", mode="MONITOR", actor="fixture",
                             reason="new revision", expected_revision=self.entry["revision"])
            stale = post("proposal-apply", {"reviewId": review["reviewId"], "proposal": proposal})
            self.assertEqual("LIVE_DEPLOYMENT_CHANGED", stale["reasonCode"])


class DeploymentComparisonTests(TestCase):
    def test_other_running_deployment_cannot_become_selected_comparison_baseline(self):
        current = Mock(previous_manifest_hash="")
        with (
            patch.object(state, "OPERATOR_REVIEW_STORE"),
            patch.object(state, "OPERATIONAL_GOVERNANCE") as store,
            patch.object(state, "LIVE_CONTINUOUS_CONTROLLER"),
            patch.object(state, "strategy_rows", return_value=[]),
            patch.object(state, "portfolio_rows", return_value=[]),
            patch.object(state, "_operational_strategy", return_value=None),
            patch.object(state, "operator_manifest_view", side_effect=lambda manifest: manifest),
            patch.object(state, "operator_runtime_bindings", return_value=[{
                "deploymentId": "other", "manifest": {"deploymentId": "other", "manifestHash": "a" * 64},
            }]),
        ):
            store.get_deployment_manifest.return_value = current
            response = state.operator_review_document("selected")
            self.assertEqual(response["comparisonBasis"], "현재 저장 버전")
            self.assertIs(response["before"], current)
            store.get_deployment_manifest_by_hash.assert_not_called()
