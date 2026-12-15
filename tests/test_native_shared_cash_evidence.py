from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import socket
import unittest
from unittest.mock import patch

from test_native_spot_preflight import P, Reader, deployment, runtime_module, spec
from trading_runtime.order_coordination import (
    CoordinationError, OrderCoordinator, canonical_request_hash, credential_account_identity,
)


class SettlementReader(Reader):
    def __init__(self, source):
        super().__init__(source)
        self.orders = {}
        self.history = {}
        self.base = "0"
        self.account_update = 0

    def _get(self, provider, path, **options):
        if provider == "binance" and path == "/api/v3/account":
            self.calls.append((provider, path))
            return {
                "canTrade": True, "updateTime": self.account_update,
                "balances": [{"asset": "USDT", "free": self.cash}, {"asset": "ETH", "free": self.base}],
            }, {}
        if provider == "binance" and path in {"/api/v3/order", "/api/v3/myTrades"}:
            from urllib.parse import parse_qs

            self.calls.append((provider, path))
            order_id = int(parse_qs(options["query"])["orderId"][0])
            result = self.orders[order_id] if path.endswith("/order") else self.history[order_id]
            return deepcopy(result), {}
        return super()._get(provider, path, **options)


class NativeSharedCashEvidenceTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        patcher = patch.object(socket, "socket", side_effect=AssertionError("real network forbidden"))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(temporary.cleanup)
        self.source = spec(minutes=0)
        self.reader = SettlementReader(self.source)
        self.rows = []
        self.root = Path(temporary.name)
        self.deployment, _, self.scope = deployment(self.source)
        self.runtime = self.new_runtime()
        self.runtime.initialize_at_reviewed_manual_start()
        opening = datetime.now(timezone.utc)
        self.stamp = int(opening.timestamp() * 1000)
        self.member = self.source.strategy_instance_id
        self.observation = SimpleNamespace(
            deployment_id="deployment", portfolio_hash=self.source.portfolio_hash,
            policy=SimpleNamespace(base_currency="USDT"), opening=opening,
            prices={self.member: Decimal("100")},
            contracts={self.member: self.source.artifact["executionSizing"]["quantityContract"]},
            evidence={self.member: {"boundaryHash": "boundary", "evaluationKey": "evaluation"}},
            boundary_receipts={self.member: {}},
        )
        self.metadata = {
            "deployment_id": self.scope["deploymentId"], "strategy_instance_id": self.member,
            "source_artifact_hash": self.source.artifact_hash, "portfolio_hash": self.source.portfolio_hash,
            "native_account_fingerprint": self.scope["accountFingerprint"],
        }
        self.rows.append({
            "idempotency_key": "seed-buy", "broker_order_id": "10", "broker_id": "binance",
            "broker_request": {"identifier":"seed-buy", "symbol":self.source.symbol, "side":"BUY",
                               "order_type":"LIMIT","quantity":"1"},
            "metadata": dict(self.metadata), "symbol": self.source.symbol, "side": "BUY",
        })
        self.reader.orders[10] = {
            "symbol": self.source.symbol, "orderId": 10, "side": "BUY", "status": "FILLED", "executedQty": "1",
            "clientOrderId":"seed-buy", "type":"LIMIT", "origQty":"1",
        }
        self.reader.history[10] = [self.trade(10, "BUY", "1", "100", "0", self.stamp)]
        self.reader.cash, self.reader.base = "900", "1"
        self.reader.account_update = self.stamp

    def new_runtime(self, **options):
        return runtime_module.NativeSpotRuntime(
            self.root, "deployment", (self.source,), reader=self.reader, roots=[],
            deployment_reader=lambda *_: self.deployment, dispatch_reader=lambda: self.rows, **options,
        )

    def trade(self, order_id, side, quantity, quote, commission, stamp):
        return {
            "symbol": self.source.symbol, "orderId": order_id, "isBuyer": side == "BUY",
            "id": order_id + 800, "time": stamp, "qty": quantity,
            "price": "100", "quoteQty": quote, "commissionAsset": "USDT", "commission": commission,
        }

    def add_shared_order(self, side="SELL"):
        key = "sc-" + ("a" if side == "SELL" else "b") * 32
        leg = {
            "memberId": self.member, "opening": self.observation.opening.isoformat(),
            "claimedAt": self.observation.opening.isoformat(), "portfolioHash": self.source.portfolio_hash,
            "deploymentId": "deployment", "capitalScopeHash": self.scope["scopeHash"],
            "accountFingerprint": self.scope["accountFingerprint"], "sourceArtifactHash": self.source.artifact_hash,
            "boundaryHash": "boundary", "evaluationKey": "evaluation", "roundId": "round",
            "quantity": "1", "side": side, "intentKey": key,
        }
        row = {
            "idempotency_key": "next-open:" + side, "broker_order_id": "11", "broker_id": "binance",
            "symbol": self.source.symbol, "side": side,
            "metadata": {
                **self.metadata, "shared_cash_round_id": "round", "shared_cash_intent_key": key,
                "runtime_evaluation_key": "evaluation", "native_deployment_scope_hash": self.scope["scopeHash"],
            },
            "broker_request": {
                "quantity": 1.0, "symbol": self.source.symbol, "side": side, "order_type": "MARKET", "identifier": key,
            },
        }
        if side == "BUY":
            row["broker_request"].update(shared_cash_quote_amount="120", notional="120")
        self.rows.append(row)
        executed, quote = ("0.5", "50") if side == "SELL" else ("1.2", "120")
        self.reader.orders[11] = {
            "symbol": self.source.symbol, "orderId": 11, "side": side, "status": "PARTIALLY_FILLED",
            "executedQty": executed, "cummulativeQuoteQty": quote, "origQty": "1",
            "origQuoteOrderQty": "120" if side == "BUY" else "0", "clientOrderId": key, "type": "MARKET",
            "time": self.stamp, "updateTime": self.stamp + 1,
        }
        self.reader.history[11] = [self.trade(11, side, executed, quote, "1", self.stamp + 1)]
        return row, leg

    def terminal(self, row, leg, runtime=None):
        return (runtime or self.runtime).shared_cash_terminal_order(
            self.observation, self.member, leg, idempotency_key=row["idempotency_key"],
        )

    def test_partial_sale_waits_for_terminal_trade_then_fresh_spendable_cash(self):
        baseline = self.runtime.shared_cash_projection(self.observation)
        self.assertEqual("900", baseline["ownedCash"])
        row, leg = self.add_shared_order()
        self.assertEqual({"status": "UNKNOWN"}, self.terminal(row, leg))
        self.reader.orders[11]["status"] = "CANCELED"
        proof = self.terminal(row, leg)
        self.assertEqual(("CANCELED", "0.5", "49"), (proof["status"], proof["filledQuantity"], proof["netProceeds"]))
        self.assertEqual("900", self.runtime.store.project(self.scope, {})["ownedCash"])
        self.reader.cash = "949"
        self.reader.base = "0.5"
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_SETTLEMENT_ACCOUNT_STALE"):
            self.runtime.shared_cash_projection(self.observation, {self.member: proof})
        self.reader.account_update += 1
        self.reader.cash = "948"
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_SETTLEMENT_NOT_AVAILABLE"):
            self.runtime.shared_cash_projection(self.observation, {self.member: proof})
        self.reader.cash = "949"
        reader_calls = len(self.reader.calls)
        restarted = self.new_runtime()
        proof_again = self.terminal(row, leg, restarted)
        self.assertEqual(reader_calls, len(self.reader.calls))
        fresh = restarted.shared_cash_projection(self.observation, {self.member: proof_again})
        self.assertEqual((Decimal("949"), Decimal("0.5"), 2),
                         (Decimal(fresh["availableCash"]), Decimal(fresh["ownedPositions"][self.member]), fresh["fillCount"]))
        self.assertGreaterEqual(fresh["asOf"], proof_again["observedAt"])
        self.assertEqual("BUY", fresh["memberContexts"][self.member]["BUY"]["nativeMarketObservation"]["side"])
        self.assertEqual(2, restarted.shared_cash_projection(self.observation)["fillCount"])
        read_count = len(self.reader.calls)
        display = restarted.shared_cash_display_projection(self.observation)
        self.assertEqual((Decimal(display["ownedCash"]), display["ownedPositions"][self.member], display["fillCount"]),
                         (Decimal("949"), "0.5", 2))
        self.assertNotIn("memberContexts", display)
        self.assertEqual(self.reader.calls[read_count:], [("binance", "/api/v3/time"), ("binance", "/api/v3/account")])

    def test_wire_identity_and_unpriced_fee_cannot_establish_sale_proceeds(self):
        self.runtime.shared_cash_projection(self.observation)
        row, leg = self.add_shared_order()
        order = self.reader.orders[11]
        order.update(status="CANCELED", clientOrderId="another-order")
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_EXACT_TERMINAL_ORDER_UNPROVEN"):
            self.terminal(row, leg)
        order["clientOrderId"] = leg["intentKey"]
        self.reader.history[11][0]["commissionAsset"] = "BNB"
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_FEE_CURRENCY_UNPRICED"):
            self.terminal(row, leg)
        self.assertEqual(1, self.runtime.store.project(self.scope, {})["fillCount"])
        restarted = self.new_runtime()
        identity = runtime_module.terminal_identity(self.scope, self.source, row)
        receipt = restarted.terminal_cache.unpriced_shared_cash(identity)
        self.assertEqual((receipt["status"], receipt["trades"][0]["commissionAsset"],
                          receipt["trades"][0]["commission"], receipt["orderAuthorityGranted"]),
                         ("UNVERIFIED", "BNB", "1", False))
        self.assertIsNone(restarted.terminal_cache.get(identity))
        counts = len(self.reader.calls)
        self.reader.history.pop(11)
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_FEE_CURRENCY_UNPRICED"):
            self.terminal(row, leg, restarted)
        self.assertEqual(len(self.reader.calls), counts)
        self.assertEqual(restarted.store.project(self.scope, {})["fillCount"], 1)

    def test_canceled_order_can_have_new_client_id_with_exact_original_ack(self):
        self.runtime.shared_cash_projection(self.observation)
        row, leg = self.add_shared_order()
        self.reader.orders[11].update(status="CANCELED", clientOrderId="exchange-cancellation-id")
        row["broker_response"] = {"ok": True, "json": {
            "clientOrderId": leg["intentKey"], "symbol": self.source.symbol,
            "orderId": 11, "transactTime": self.stamp,
        }}
        self.assertEqual("0.5", self.terminal(row, leg)["filledQuantity"])

    def test_only_proven_pre_send_block_can_reconcile_without_broker_order_id(self):
        self.runtime.shared_cash_projection(self.observation)
        row, leg = self.add_shared_order()
        row.update(broker_order_id="-", state="dispatch_pending")
        self.assertEqual({"status": "UNKNOWN"}, self.terminal(row, leg))
        with self.assertRaisesRegex(ValueError, "OWNED_DISPATCH_UNRESOLVED"):
            self.runtime.shared_cash_projection(self.observation)
        row.update(state="risk_blocked", queue_state="blocked")
        broker_calls = len(self.reader.calls)
        terminal = self.terminal(row, leg)
        self.assertEqual(broker_calls, len(self.reader.calls))
        self.assertEqual(("REJECTED", "0"), (terminal["status"], terminal["netProceeds"]))
        self.assertEqual(1, self.runtime.shared_cash_projection(self.observation)["fillCount"])

    def test_quote_buy_reconciles_exact_cash_debit_when_actual_quantity_differs(self):
        self.runtime.shared_cash_projection(self.observation)
        row, leg = self.add_shared_order("BUY")
        row["broker_request"]["quantity"] = 0.9
        self.reader.orders[11]["status"] = "FILLED"
        proof = self.terminal(row, leg)
        self.assertEqual(("1.2", "121", "120"), (proof["filledQuantity"], proof["quoteDebit"], proof["orderedQuote"]))
        self.reader.cash, self.reader.base = "779", "2.2"
        self.reader.account_update += 1
        fresh = self.runtime.shared_cash_projection(self.observation)
        self.assertEqual((Decimal("779"), Decimal("2.2")),
                         (Decimal(fresh["ownedCash"]), Decimal(fresh["ownedPositions"][self.member])))
        row["broker_request"]["notional"] = "119"
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_TERMINAL_REQUEST_CHANGED"):
            self.terminal(row, leg)

    def test_terminal_buy_reports_exact_base_fee_and_last_trade_after_restart(self):
        row, leg = self.add_shared_order("BUY")
        self.reader.orders[11].update(status="CANCELED", updateTime=self.stamp + 100)
        self.reader.history[11][0].update(commissionAsset="ETH", commission="0.012")
        proof = self.terminal(row, leg)
        self.assertEqual(self.stamp + 1, proof["lastTradeMilliseconds"])
        self.assertEqual(self.stamp + 100, proof["settledThroughMilliseconds"])
        self.assertEqual("0.012", proof["baseFeeQuantity"])
        self.assertEqual("120", proof["quoteDebit"])
        calls = len(self.reader.calls)
        cached = self.terminal(row, leg, self.new_runtime())
        self.assertEqual(calls, len(self.reader.calls))
        self.assertEqual(proof["baseFeeQuantity"], cached["baseFeeQuantity"])
        self.assertEqual(proof["lastTradeMilliseconds"], cached["lastTradeMilliseconds"])
        self.assertEqual("120", cached["orderedQuote"])

    def test_display_marks_use_public_trades_and_reject_temporal_or_payload_gaps(self):
        captured = datetime(2026, 12, 7, tzinfo=timezone.utc)
        cutoff = captured - timedelta(seconds=3)
        trade_at = captured - timedelta(seconds=1)
        row = {"id": 1, "time": int(trade_at.timestamp() * 1000), "price": "120.125", "qty": "0.02"}
        symbol = self.source.symbol
        observe = self.runtime.shared_cash_display_marks
        with patch.object(self.reader, "_get", return_value=([row], {})) as read:
            self.assertEqual({symbol: {"price": "120.125", "asOf": trade_at.isoformat()}},
                             observe([symbol], after=cutoff, now=captured))
            read.assert_called_once_with("binance", "/api/v3/trades", query={"symbol": symbol, "limit": 1})
            for request in ([symbol, symbol], ["BTCUSDT"], [symbol] * 33):
                read.reset_mock()
                with self.assertRaisesRegex(ValueError, "DISPLAY_SYMBOLS_INVALID"):
                    observe(request, after=cutoff, now=captured)
                read.assert_not_called()
        for payload, after in (
            ([], cutoff), ([row, row], cutoff), ([{**row, "id": False}], cutoff),
            ([{**row, "price": "NaN"}], cutoff), ([{**row, "symbol": "BTCUSDT"}], cutoff),
            ([{**row, "time": int(cutoff.timestamp() * 1000)}], cutoff),
            ([{**row, "time": int(captured.timestamp() * 1000) + 1}], cutoff),
            ([{**row, "time": int(captured.timestamp() * 1000) - 16000}], captured - timedelta(seconds=20)),
        ):
            with self.subTest(payload=payload), patch.object(self.reader, "_get", return_value=(payload, {})):
                with self.assertRaises(ValueError):
                    observe([symbol], after=after, now=captured)
        with patch.object(self.reader, "_get") as read, patch.object(runtime_module, "monotonic", side_effect=(0, 8)):
            with self.assertRaisesRegex(ValueError, "DISPLAY_READ_BUDGET"):
                observe([symbol], after=cutoff, now=captured)
            read.assert_not_called()

    def test_display_marks_hold_when_any_bound_member_quote_is_missing(self):
        from trading_runtime.execution_quantity import seal_quantity_contract

        btc = spec(minutes=0)
        btc.symbol = "BTCUSDT"
        contract = btc.artifact["executionSizing"]["quantityContract"]
        btc.artifact["executionSizing"]["quantityContract"] = seal_quantity_contract({
            **{key: value for key, value in contract.items() if key != "contractHash"},
            "symbol": btc.symbol, "baseCurrency": "BTC",
        })
        self.runtime.specs = (self.source, btc)
        captured = datetime(2026, 12, 7, tzinfo=timezone.utc)
        cutoff = captured - timedelta(seconds=3)
        mark_time = captured - timedelta(seconds=1)
        trade = {"id": 1, "time": int(mark_time.timestamp() * 1000), "price": "200", "qty": "0.01"}
        with patch.object(self.reader, "_get", side_effect=(([trade], {}), ([], {}))) as read:
            with self.assertRaisesRegex(ValueError, "DISPLAY_TRADE_UNVERIFIED"):
                self.runtime.shared_cash_display_marks(["BTCUSDT", "ETHUSDT"], after=cutoff, now=captured)
            self.assertEqual(["BTCUSDT", "ETHUSDT"], [call.kwargs["query"]["symbol"] for call in read.call_args_list])
        with patch.object(self.reader, "_get", side_effect=(([trade], {}), ([{**trade, "price": "100"}], {}))):
            marks = self.runtime.shared_cash_display_marks(["BTCUSDT", "ETHUSDT"], after=cutoff, now=captured)
        self.assertEqual({"BTCUSDT": "200", "ETHUSDT": "100"}, {symbol: value["price"] for symbol, value in marks.items()})

    def test_exact_settled_buy_releases_reservation_without_releasing_symbol(self):
        self.runtime.shared_cash_projection(self.observation)
        row, leg = self.add_shared_order("BUY")
        owner = row["coordination_owner_id"] = "live-runtime:fixture"
        client = leg["intentKey"]
        coordinator = OrderCoordinator(self.root / "coordination.sqlite3")
        account_identity = credential_account_identity(broker="binance", api_key="fixture-key")
        scope = coordinator.claim_scope(
            owner_id=owner, broker="binance", account_identity=account_identity,
            market="SPOT", symbol=self.source.symbol,
        )
        item = coordinator.reserve_intent(
            scope_key=scope["scopeKey"], owner_id=owner, intent_key=client,
            request_hash=canonical_request_hash(row["broker_request"]),
            currency="USDT", amount_units=800, available_units=1000, unit_scale=8,
            observed_at=datetime.now(timezone.utc).timestamp(), external_client_order_id=client,
        )
        coordinator.begin_submission(intent_id=item["intentId"], owner_id=owner)
        coordinator.record_result(intent_id=item["intentId"], owner_id=owner, status="ACKNOWLEDGED", broker_order_id="11")
        self.reader.orders[11]["status"] = "FILLED"
        adapter = import_module(P + ".order_coordination").LiveOrderCoordination(coordinator)
        runtime = self.new_runtime(settled_order_observer=adapter.reconcile_shared_cash_order)
        self.terminal(row, leg, runtime)
        self.reader.cash, self.reader.base = "779", "2.2"
        with self.assertRaisesRegex(ValueError, "OWNED_SHARED_CASH_SETTLEMENT_ACCOUNT_STALE"):
            runtime.shared_cash_projection(self.observation)
        self.assertFalse(coordinator.inspect_intent(intent_id=item["intentId"], owner_id=owner)["reconciled"])
        self.reader.account_update += 1
        row["coordination_owner_id"] = "live-runtime:another"
        with self.assertRaisesRegex(CoordinationError, "SHARED_CASH_COORDINATION_INTENT_MISSING"):
            runtime.shared_cash_projection(self.observation)
        row["coordination_owner_id"] = owner
        self.assertIsNotNone(runtime.shared_cash_projection(self.observation))
        self.assertTrue(coordinator.inspect_intent(intent_id=item["intentId"], owner_id=owner)["reconciled"])
        self.assertEqual("CLAIMED", coordinator.inspect_scope(scope_key=scope["scopeKey"])["status"])
        with self.assertRaisesRegex(CoordinationError, "SCOPE_OWNED_BY_ANOTHER_RUN"):
            coordinator.claim_scope(owner_id="other", broker="binance", account_identity=account_identity,
                                    market="SPOT", symbol=self.source.symbol)
