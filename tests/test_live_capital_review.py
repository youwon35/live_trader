from __future__ import annotations

from dataclasses import replace
from contextlib import closing
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from trading_runtime import DeploymentStore, seal_strategy_artifact
from trading_runtime.order_coordination import OrderCoordinator
from trading_runtime.portfolio_observation import approve_binance_spot_capital, binance_spot_binding

from live_trader import brokers, state
from live_trader.account_profiles import saved_account_profiles
from live_trader.deployment_budget_review import BASIS, PATH, SCHEMA
from live_trader.live_adapters import build_binance_spot_open_orders_request
from live_trader.portfolio_capital import live_capital_adjustment_request
from live_trader.portfolio_management import BINANCE_SPOT_BINDING_SLOT
from live_trader.read_only_account import runtime_settings
from live_trader.server import LiveTraderHandler


class LiveCapitalReviewTests(TestCase):
    def setUp(self):
        temporary = self.enterContext(TemporaryDirectory())
        path = Path(temporary) / "isolated-coordinator.sqlite3"
        self.coordinator = OrderCoordinator(path)
        self.account = {"uid": 246813579, "accountType": "SPOT", "balances": [
            {"asset": "USDT", "free": "100", "locked": "0"},
        ]}
        self.orders = []
        self.requests = []
        self.key = "isolated-binance-api-key"
        self.enterContext(patch.dict(os.environ, {
            "BINANCE_API_KEY": self.key, "BINANCE_API_SECRET": "isolated-binance-secret", "BINANCE_BASE_URL": "",
        }))
        self.enterContext(patch("live_trader.portfolio_capital.OrderCoordinator", return_value=self.coordinator))
        self.enterContext(patch("live_trader.portfolio_capital._PENDING_CAPITAL_REVIEW", None))
        self.functional_open = self.enterContext(patch(
            "live_trader.portfolio_capital.binance_functional_authority_open_fail_closed", return_value=False,
        ))
        self.enterContext(patch.object(brokers, "send_prepared_request", side_effect=self.fake_transport))
        observed = binance_spot_binding(self.account, credential_id=self.key, binding_slot=BINANCE_SPOT_BINDING_SLOT,
                                        observed_at=datetime.now(timezone.utc), live=True)
        self.grant = approve_binance_spot_capital(observed, self.coordinator, owner_id="live-runtime:isolated-session",
            mandate_id="live-deployment:isolated-deployment", approved_quote="60")

    def fake_transport(self, prepared):
        url = urlsplit(prepared.url)
        self.assertEqual("GET", prepared.method)
        self.assertEqual("api.binance.com", url.netloc)
        self.assertEqual(self.key, prepared.headers["X-MBX-APIKEY"])
        self.assertEqual({"timestamp", "signature"}, set(parse_qs(url.query)))
        self.requests.append(prepared.endpoint)
        if prepared.endpoint == "/api/v3/account":
            return {"ok": True, "json": self.account}
        if prepared.endpoint == "/api/v3/openOrders":
            return {"ok": True, "json": self.orders}
        self.fail(f"Unexpected fake transport request: {prepared.endpoint}")

    def preview(self, event, quote):
        return live_capital_adjustment_request("preview", {"event": event, "targets": [
            {"grantId": self.grant["grantId"], "activeQuote": quote},
        ]})

    def test_list_preview_apply_and_journal_replay_use_canonical_read_only_requests(self):
        listing = live_capital_adjustment_request("list", {})
        self.assertTrue(listing["ok"], listing)
        self.assertEqual(["/api/v3/account"], self.requests)
        self.assertEqual("60.00000000", listing["grants"][0]["activeQuote"])
        self.assertEqual("60.00000000", listing["grants"][0]["operatingMaxQuote"])
        preview = self.preview("INCREASE", "75")
        self.assertTrue(preview["ok"], preview)
        self.assertEqual(["/api/v3/account"] * 2, self.requests)
        self.assertEqual("60.00000000", live_capital_adjustment_request("list", {})["grants"][0]["activeQuote"])
        changed = live_capital_adjustment_request("apply", {"reviewId": preview["reviewId"]})
        self.assertTrue(changed["applied"], changed)
        repeated = live_capital_adjustment_request("apply", {"reviewId": preview["reviewId"]})
        self.assertTrue(repeated["replayed"], repeated)
        self.assertFalse(changed["orderAuthorityGranted"])
        self.assertEqual(["/api/v3/account", "/api/v3/openOrders"] * 2, self.requests[-4:])
        current = live_capital_adjustment_request("list", {})["grants"][0]
        self.assertEqual(("60.00000000", "75.00000000", "60.00000000", 2), tuple(current[field] for field in (
            "initialQuote", "activeQuote", "operatingMaxQuote", "revision",
        )))

    def test_recall_checks_full_open_orders_and_rejects_symbol_filtered_proof(self):
        self.orders = [{"symbol": "ETHUSDT", "orderId": 123}]
        self.assertEqual(self.preview("RECALL", "50")["reasonCode"], "CAPITAL_REVIEW_OPEN_ORDERS_UNVERIFIED")
        self.orders = []

        def filtered_request():
            original = build_binance_spot_open_orders_request()
            return replace(original, url=original.url + "&symbol=BTCUSDT")

        with patch("live_trader.live_adapters.build_binance_spot_open_orders_request", side_effect=filtered_request):
            self.assertEqual(self.preview("RECALL", "50")["reasonCode"], "CAPITAL_BINANCE_SPOT_READ_UNVERIFIED")
        self.assertEqual(["/api/v3/account", "/api/v3/openOrders", "/api/v3/account"], self.requests)
        preview = self.preview("RECALL", "50")
        self.assertTrue(preview["ok"], preview)
        self.orders = [{"symbol": "ETHUSDT", "orderId": 456}]
        result = live_capital_adjustment_request("apply", {"reviewId": preview["reviewId"]})
        self.assertEqual(result["reasonCode"], "CAPITAL_REVIEW_OPEN_ORDERS_UNVERIFIED")
        self.assertEqual("60.00000000", live_capital_adjustment_request("list", {})["grants"][0]["activeQuote"])
        self.orders = []
        accepted = live_capital_adjustment_request("apply", {"reviewId": preview["reviewId"]})
        self.assertTrue(accepted["applied"], accepted)
        self.assertEqual("50.00000000", live_capital_adjustment_request("list", {})["grants"][0]["activeQuote"])

    def test_custom_origin_invalid_input_and_credential_rotation_never_apply(self):
        invalid = live_capital_adjustment_request("apply", {"reviewId": "ignored", "order": True})
        self.assertEqual("CAPITAL_EXACT_REQUEST_REQUIRED", invalid["reasonCode"])
        with patch.dict(os.environ, {"BINANCE_BASE_URL": "https://synthetic.example"}):
            alternate = live_capital_adjustment_request("list", {})
        self.assertEqual("CAPITAL_BINANCE_SPOT_READ_UNVERIFIED", alternate["reasonCode"])
        self.assertEqual([], self.requests)

        def rotated_account(prepared):
            response = self.fake_transport(prepared)
            os.environ["BINANCE_API_KEY"] = "rotated-key"
            return response

        with patch.object(brokers, "send_prepared_request", side_effect=rotated_account):
            raced = self.preview("INCREASE", "75")
        self.assertEqual("CAPITAL_BINDING_CREDENTIAL_CHANGED", raced["reasonCode"])
        self.assertEqual(["/api/v3/account"], self.requests)

    def test_settings_revision_change_and_functional_authority_block_commit(self):
        def settings_changed(prepared):
            response = self.fake_transport(prepared)
            state.STATE["config_revision"] += 1
            return response

        with patch.dict(state.STATE, {"config_revision": 42}), patch.object(
            brokers, "send_prepared_request", side_effect=settings_changed,
        ):
            self.assertEqual(self.preview("INCREASE", "75")["reasonCode"], "CAPITAL_BINDING_CREDENTIAL_CHANGED")
        prepared = self.preview("INCREASE", "75")
        self.assertTrue(prepared["ok"], prepared)
        requests_before = list(self.requests)
        with patch.dict(state.STATE, {"config_revision": state.STATE["config_revision"] + 1}):
            blocked = live_capital_adjustment_request("apply", {"reviewId": prepared["reviewId"]})
        self.assertEqual(blocked["reasonCode"], "CAPITAL_REVIEW_LOCAL_CONFIG_CHANGED")
        self.assertEqual(requests_before, self.requests)
        self.functional_open.return_value = True
        blocked = live_capital_adjustment_request("apply", {"reviewId": prepared["reviewId"]})
        self.assertEqual(blocked["reasonCode"], "CAPITAL_BINANCE_FUNCTIONAL_AUTHORITY_OPEN")
        self.assertEqual("60.00000000", live_capital_adjustment_request("list", {})["grants"][0]["activeQuote"])

    def test_saved_live_deployment_reallocates_twice_from_current_capital_through_native_routes(self):
        root = self.coordinator.path.parent / "strategy-core"
        deployment_id = "central:btc-offline"
        account = saved_account_profiles(runtime_settings())[0]["accountBindingId"]
        store = DeploymentStore(root)
        store.create_definition(deployment_id=deployment_id,
            strategy_artifact=seal_strategy_artifact({"id": "sealed-btc", "strategy_id": "sealed-btc"}),
            portfolio_artifact=None, account_id=account, environment="LIVE", symbol="BTCUSDT", route="binance",
            permissions={"liveReviewBindingHash": "a" * 64, "liveCapitalPolicy": {"basis": BASIS, "percent": 30}})
        entry = store.transition(deployment_id, lifecycle="before-live-small", mode="MONITOR",
                                 actor="fixture", reason="native offline approval")
        observation = binance_spot_binding(self.account, credential_id=self.key, binding_slot=BINANCE_SPOT_BINDING_SLOT,
                                           observed_at=datetime.now(timezone.utc), live=True)
        target = approve_binance_spot_capital(observation, self.coordinator, owner_id="live-runtime:central-offline",
            mandate_id=f"live-deployment:{deployment_id}", approved_quote="30")["grantId"]
        companion = self.grant["grantId"]
        recall = self.preview("RECALL", "40")
        self.assertTrue(live_capital_adjustment_request("apply", {"reviewId": recall["reviewId"]})["applied"])

        def proposal(decision, observed, target_percent):
            return {"schemaVersion": SCHEMA, "decisionId": decision, "planId": "offline-plan", "planVersion": 1,
                    "deploymentId": deployment_id, "deploymentRevision": entry["revision"],
                    "definitionHash": entry["definitionHash"], "capitalBasis": BASIS, "observedPercent": observed,
                    "targetPercent": target_percent, "expiresAt": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()}

        def post(path, payload):
            handler = object.__new__(LiveTraderHandler)
            handler.path = path
            handler._authorize_functional_http = Mock(return_value=True)
            handler.read_json = Mock(return_value=payload)
            handler.send_json = Mock()
            handler.do_POST()
            handler._authorize_functional_http.assert_called_once_with(require_origin=True)
            response = handler.send_json.call_args.args[0]
            self.assertFalse(response["orderAuthorityGranted"])
            return response

        def compare(value):
            return post(PATH, {"deploymentId": deployment_id, "proposal": value})

        def preview(value):
            return post("/api/portfolio-capital/proposal-preview", {"proposal": value, "companionGrantId": companion})

        def confirm(value, receipt):
            return post("/api/portfolio-capital/proposal-apply", {"proposal": value, "reviewId": receipt["reviewId"]})

        with patch("live_trader.deployment_budget_review.configured_artifact_roots", return_value=[root]):
            first = proposal("adjust-first", "30", "25")
            first_review = compare(first)
            self.assertTrue(first_review["ok"], first_review)
            self.assertEqual("30.00000000", first_review["scope"]["currentAllocation"]["activeQuote"])
            first_preview = preview(first)
            self.assertEqual("100.00000000", first_preview["quoteBasis"])
            self.assertIsNotNone(first_preview["quoteBasisObservedAt"])
            with patch("live_trader.portfolio_capital._PENDING_CAPITAL_REVIEW", None):
                blocked = confirm(first, first_preview)
                self.assertEqual("CAPITAL_REVIEW_LOCAL_CONFIG_CHANGED", blocked["reasonCode"])
                self.assertEqual("30.00000000", compare(first)["scope"]["currentAllocation"]["activeQuote"])
            self.account["balances"][0]["free"] = "99"
            self.assertEqual("CAPITAL_PROPOSAL_BASELINE_CHANGED", confirm(first, first_preview)["reasonCode"])
            self.account["balances"][0]["free"] = "100"
            original_receipt = confirm(first, first_preview)
            self.assertTrue(original_receipt["applied"])
            self.assertTrue(confirm(first, first_preview)["replayed"])
            with patch("live_trader.portfolio_capital._PENDING_CAPITAL_REVIEW", None):
                before_reads = len(self.requests)
                with closing(sqlite3.connect(self.coordinator.path)) as db:
                    before_revisions = db.execute("SELECT COUNT(*) FROM capital_binding_revisions").fetchone()[0]
                replay = confirm(first, first_preview)
                self.assertEqual({**original_receipt, "replayed": True}, replay)
                self.assertEqual(["/api/v3/account"], self.requests[before_reads:])
                with closing(sqlite3.connect(self.coordinator.path)) as db:
                    self.assertEqual(before_revisions, db.execute("SELECT COUNT(*) FROM capital_binding_revisions").fetchone()[0])
                self.assertEqual("CAPITAL_PROPOSAL_SCOPE_INVALID", confirm({**first, "targetPercent": "24"}, first_preview)["reasonCode"])
                with patch.dict(self.account, {"uid": self.account["uid"] + 1}):
                    self.assertEqual("CAPITAL_REVIEW_SCOPE_INVALID", confirm(first, first_preview)["reasonCode"])
                with patch("live_trader.deployment_budget_review.datetime", wraps=datetime) as review_clock:
                    review_clock.now.return_value = datetime.now(timezone.utc) + timedelta(minutes=6)
                    self.assertEqual("PROPOSAL_EXPIRED", confirm(first, first_preview)["reasonCode"])

            stale = proposal("adjust-with-old-baseline", "30", "28")
            self.assertEqual("CAPITAL_PROPOSAL_BASELINE_CHANGED", compare(stale)["reasonCode"])
            self.assertEqual("CAPITAL_PROPOSAL_BASELINE_CHANGED", preview(stale)["reasonCode"])
            above_ceiling = proposal("adjust-over-limit", "25", "31")
            self.assertEqual("CAPITAL_PROPOSAL_OPERATING_LIMIT_EXCEEDED", preview(above_ceiling)["reasonCode"])

            second = proposal("adjust-second", "25", "28")
            current = compare(second)["scope"]
            self.assertEqual("30", current["initialAllocationPercent"])
            self.assertEqual(("25.00000000", 2, "30.00000000"), tuple(current["currentAllocation"][key] for key in (
                "activeQuote", "revision", "operatingMaxQuote",
            )))
            second_preview = preview(second)
            self.orders = [{"symbol": "BTCUSDT", "orderId": 2}]
            self.assertEqual("CAPITAL_REVIEW_OPEN_ORDERS_UNVERIFIED", confirm(second, second_preview)["reasonCode"])
            self.orders = []
            self.assertTrue(confirm(second, second_preview)["applied"])
            self.assertTrue(confirm(second, second_preview)["replayed"])
            self.assertEqual(entry["definitionHash"], compare(proposal("read-final", "28", "28"))["scope"]["definitionHash"])
        rows = {row["grantId"]: row for row in live_capital_adjustment_request("list", {})["grants"]}
        self.assertEqual(("28.00000000", 3, "30.00000000"), tuple(rows[target][key] for key in (
            "activeQuote", "revision", "operatingMaxQuote",
        )))
        self.assertEqual("42.00000000", rows[companion]["activeQuote"])
        self.assertCountEqual({"/api/v3/account", "/api/v3/openOrders"}, set(self.requests))
        with closing(sqlite3.connect(self.coordinator.path)) as db:
            self.assertEqual(3, db.execute("SELECT COUNT(*) FROM capital_grant_changes").fetchone()[0])
            self.assertEqual(0, db.execute("SELECT COUNT(*) FROM intents").fetchone()[0])


class LiveCapitalNativeRouteTests(TestCase):
    def handler(self, path, *, authorized=True):
        handler = object.__new__(LiveTraderHandler)
        handler.path = path
        handler._authorize_functional_http = Mock(return_value=authorized)
        handler.read_json = Mock(return_value={})
        handler.send_json = Mock()
        return handler

    def test_all_native_mutation_route_paths_require_origin_before_dispatch(self):
        with patch("live_trader.portfolio_capital.live_capital_adjustment_request") as action:
            for name in ("list", "preview", "apply", "proposal-preview", "proposal-apply"):
                rejected = self.handler(f"/api/portfolio-capital/{name}", authorized=False)
                rejected.do_POST()
                rejected._authorize_functional_http.assert_called_once_with(require_origin=True)
                rejected.read_json.assert_not_called()
                read_only = self.handler(f"/api/portfolio-capital/{name}")
                read_only.do_GET()
                read_only.send_json.assert_called_once_with({"ok": False, "reasonCode": "CAPITAL_NATIVE_POST_REQUIRED"}, status=405)
            action.assert_not_called()

    def test_native_exact_post_calls_single_account_request(self):
        path = "/api/portfolio-capital/list"
        with patch("live_trader.portfolio_capital.live_capital_adjustment_request", return_value={"ok": True}) as action:
            wrong = self.handler(path + "?unexpected=true")
            wrong.do_POST()
            wrong.send_json.assert_called_once_with({"ok": False, "reasonCode": "CAPITAL_EXACT_REQUEST_REQUIRED"})
            action.assert_not_called()
            valid = self.handler(path)
            valid.do_POST()
            action.assert_called_once_with("list", {})
            valid.send_json.assert_called_once_with({"ok": True})
