"""Offline route and read-only regression; never constructs production state."""
import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from live_trader import read_only_preparation
from live_trader.market_routes import market_profile
from live_trader.read_only_account import ReadOnlyBrokerReader
from trading_runtime.artifact_governance import stable_sha256
from test_toss_adapter import FakeToss


class TossPreparationRouteTests(unittest.TestCase):
    def test_account_read_keeps_buying_power_separate_from_cash_and_equity(self):
        api = FakeToss()
        reader = ReadOnlyBrokerReader({"TOSS_CLIENT_ID": "fixture", "TOSS_CLIENT_SECRET": "fixture",
            "TOSS_ACCOUNT_SEQ": "1"}, toss_client=api)
        report = reader.observe_preparation("toss-kr", "005930")
        self.assertEqual(report["account"], "AVAILABLE")
        self.assertEqual(report["status"], "PARTIAL")
        self.assertIsNone(report["availableCash"])
        self.assertEqual(report["buyingPower"], 200000)
        self.assertEqual(report["fundsCheck"], "UNKNOWN")
        self.assertEqual(report["currency"], "KRW")

    def test_public_read_does_not_leak_private_amounts(self):
        report = ReadOnlyBrokerReader({"TOSS_ACCOUNT_SEQ": "1"}, toss_client=FakeToss()).read("toss-kr", "005930")
        self.assertNotIn("buyingPower", report)
        self.assertNotIn("maskedAccount", report)
        self.assertEqual(report["account"], "AVAILABLE")

    def test_wrong_snapshot_account_does_not_fallback_to_environment(self):
        report = ReadOnlyBrokerReader({"TOSS_ACCOUNT_SEQ": "99"}, toss_client=FakeToss()).observe_preparation("toss-kr", "005930")
        self.assertEqual(report["account"], "UNKNOWN")
        self.assertIsNone(report["availableCash"])

    def test_toss_cannot_be_classified_as_24_hour_crypto(self):
        for source_symbol, source_broker, symbol, lane, country, currency in (
            ("0101N0", "toss", "0101N0", "toss-kr", "KR", "KRW"),
            ("0101N0.KS", "toss-kr", "0101N0", "toss-kr", "KR", "KRW"),
            ("AAPL", "toss", "AAPL", "toss-us", "US", "USD"),
            ("AAPL", "toss-us", "AAPL", "toss-us", "US", "USD"),
        ):
            with self.subTest(symbol=source_symbol, broker=source_broker):
                self.assertEqual(market_profile(symbol, broker_id="toss"), "stock")
                api = FakeToss()
                api.market = country
                reader = ReadOnlyBrokerReader({"TOSS_ACCOUNT_SEQ": "1"}, toss_client=api)
                request = {"source": {"kind": "NON_PROMOTION"}, "draft": {"instanceId": "i"}, "readAccount": True}
                with (
                    patch.object(read_only_preparation, "source_snapshot", side_effect=lambda *_: {
                        "kind": "NON_PROMOTION", "instruments": [read_only_preparation._instrument(
                            "i", source_symbol, "toss", source_broker)],
                    }),
                    patch.object(reader, "read", wraps=reader.read) as read,
                    patch.object(api, "stocks", wraps=api.stocks) as stocks,
                ):
                    report = read_only_preparation.prepare_read_only(request, roots=[], reader=reader)
                self.assertEqual(report["source"]["instruments"][0]["broker"], lane)
                self.assertEqual((report["observation"]["account"], report["observation"]["currency"]), ("AVAILABLE", currency))
                self.assertNotIn("marketSession", report["observation"])
                self.assertTrue(report["readOnly"])
                self.assertFalse(report["authorityGranted"])
                self.assertFalse(report["executable"])
                self.assertEqual(report["ordersSubmitted"], 0)
                read.assert_called_once_with(lane, symbol, side="", quantity=None, limit_price=None)
                stocks.assert_called_once_with([symbol])
                self.assertEqual(api.calls.count("accounts"), 1)

    def test_invalid_toss_symbol_or_explicit_market_never_reads_account(self):
        for symbol, lane in (
            ("../AAPL", "toss"), ("AAPL.KS", "toss"), ("AAPL.KS ", "toss-us"), ("AAPL", "toss-kr"),
            ("0101N0", "toss-us"), ("0101N0.KQ", "toss-us"), ("AAPL", "toss-eu"),
        ):
            with self.subTest(symbol=symbol, lane=lane):
                api = FakeToss()
                reader = ReadOnlyBrokerReader({"TOSS_ACCOUNT_SEQ": "1"}, toss_client=api)
                request = {"source": {"kind": "NON_PROMOTION"}, "draft": {"instanceId": "i"}, "readAccount": True}
                with patch.object(read_only_preparation, "source_snapshot", side_effect=lambda *_: {
                    "kind": "NON_PROMOTION", "instruments": [read_only_preparation._instrument("i", symbol, "toss", lane)],
                }):
                    report = read_only_preparation.preparation_response(request, roots=[], reader=reader)
                self.assertFalse(report["ok"])
                self.assertFalse(report["authorizationGranted"])
                self.assertEqual(report["ordersSubmitted"], 0)
                self.assertEqual(api.calls, [])

    def test_existing_nonpromotion_selection_keeps_its_identity_with_resolved_toss_lane(self):
        root = Path(__file__).resolve().parent
        spec = SimpleNamespace(strategy_instance_id="i", strategy_id="s", artifact_hash="strategy-hash",
                               artifact={"strategyInstance": {"instanceId": "i", "sourceInstanceHash": "instance-hash",
                                                              "verifiedStrategyInstance": {}}},
                               symbol="0101N0.KS", provider="toss", broker_id="toss")
        portfolio = SimpleNamespace(portfolio_id="p", portfolio_hash="portfolio-hash", specs=[spec])
        legacy_identity = stable_sha256({
            "portfolioId": "p", "portfolioHash": "portfolio-hash", "bindings": [{
                "instanceId": "i", "instanceHash": "instance-hash", "strategyId": "s", "strategyHash": "strategy-hash",
                "symbol": "0101N0.KS", "provider": "toss", "broker": "toss",
            }],
        })
        source = {"kind": "NON_PROMOTION", "rootKey": stable_sha256(str(root)), "portfolioId": "p",
                  "portfolioHash": "portfolio-hash", "identityHash": legacy_identity}
        request = {"source": source, "draft": {"instanceId": "i"}, "readAccount": True}
        artifact = {"evidenceClass": "FUNCTIONAL_TEST_NON_PROMOTION", "promotionEligible": False,
                    "useAsPromotionEvidence": False, "backtester_verified": True,
                    "permissions": {"live_allowed": False, "live_small_eligible": False, "live_eligible": False},
                    "traderContract": {"canPlaceOrders": False}}
        api = FakeToss()
        reader = ReadOnlyBrokerReader({"TOSS_ACCOUNT_SEQ": "1"}, toss_client=api)
        inbox = read_only_preparation.inbox
        with (
            patch.object(inbox, "_catalog", return_value={}),
            patch.object(inbox, "_exact_artifact", return_value=artifact),
            patch.object(inbox, "_instance_catalog", return_value={}),
            patch.object(inbox, "_exact_instance", return_value=({}, "instance-hash")),
            patch.object(read_only_preparation, "load_portfolio_runtime", return_value=portfolio),
            patch.object(reader, "read", wraps=reader.read) as read,
        ):
            report = read_only_preparation.prepare_read_only(request, roots=[root], reader=reader)
            self.assertEqual(report["source"]["identityHash"], legacy_identity)
            self.assertEqual(report["source"]["instruments"][0]["broker"], "toss-kr")
            self.assertEqual(report["observation"]["currency"], "KRW")
            read.assert_called_once_with("toss-kr", "0101N0", side="", quantity=None, limit_price=None)

            request["source"] = {**source, "identityHash": "0" * 64}
            self.assertFalse(read_only_preparation.preparation_response(request, roots=[root], reader=reader)["ok"])
            self.assertEqual(read.call_count, 1)

    def test_server_saved_exact_selection_controls_kis_route_guard(self):
        source = (Path(__file__).parents[1] / "live_trader/state.py").read_text(encoding="utf-8")
        names = {"_selected_continuous_start_broker", "_continuous_start_requires_kis_route"}
        functions = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in names]
        selected = {"broker_id": "toss", "deployment_id": "d", "strategy_id": "s", "portfolio_gate": {"portfolioId": "p"}}
        rows = [selected, {"broker_id": "kis", "deployment_id": "kis-d", "strategy_id": "kis-s", "portfolio_gate": {"portfolioId": "kis-p"}}]
        scope = {"strategy_rows": lambda p: p, "portfolio_rows": lambda: rows,
                 "strategy_broker_id": lambda s: s["broker_id"]}
        exec(compile(ast.Module(body=functions, type_ignores=[]), "route-boundary-fixture", "exec"), scope)
        guard = scope["_continuous_start_requires_kis_route"]
        self.assertFalse(guard("stock", "SMALL_LIVE", "p", "d", "s"))
        with self.assertRaisesRegex(ValueError, "current-deployment-missing"):
            guard("stock", "SMALL_LIVE", "p", "unknown", "s")
        with self.assertRaisesRegex(ValueError, "current-deployment-missing"):
            guard("stock", "SMALL_LIVE", "p", "kis-d", "s")
        selected["broker_id"] = "kis"
        self.assertTrue(guard("stock", "SMALL_LIVE", "p", "d", "s"))
        self.assertTrue(guard("stock", "SMALL_LIVE"))
        with self.assertRaisesRegex(ValueError, "current-deployment-missing"):
            guard("stock", "SMALL_LIVE", "p", "missing", "s")


if __name__ == "__main__":
    unittest.main()
