from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import importlib
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Barrier, Lock
import unittest
from unittest.mock import patch

from test_native_shared_cash_rebalance import NOW, PACKAGE, projection, rebalance, specs


dispatch = importlib.import_module(PACKAGE + ".native_shared_cash_dispatch")


def observed(floor=0, *, boundary=NOW, deployment="fixture-deployment"):
    source = rebalance.NativeSharedCashMonitor(specs(minimum_cash_weight=floor), deployment)
    return rebalance.ObservedSharedCashRebalance(
        opening=boundary, deployment_id=deployment, portfolio_hash="f" * 64, reason="daily",
        policy=source.policy, contracts=source.contracts,
        prices={"a": Decimal(200), "b": Decimal(100)}, desired={"a": True, "b": True},
        evidence={key: {"evaluationKey": f"evaluation-{key}", "sourceArtifactHash": key * 64,
                        "boundaryHash": key * 64}
                  for key in ("a", "b")},
    )


class FakeBroker:
    def __init__(self):
        self.sent = []
        self.receipts = {}
        self.cash = "0"
        self.positions = ("5", "5")
        self.as_of = NOW + timedelta(milliseconds=300)
        self.now = NOW + timedelta(seconds=1)
        self.eligible = True
        self.prepared = True
        self.fail_after_send = False
        self.lock = Lock()

    def project(self, observation, terminal_sales):
        return projection(
            observation.opening, *self.positions, self.cash,
            deploymentId=observation.deployment_id, asOf=self.as_of.isoformat(),
        )

    def lookup(self, observation, leg):
        return self.receipts.get(leg["intentKey"])

    def submit(self, leg):
        with self.lock:
            self.sent.append(leg)
        if self.fail_after_send:
            raise IOError("fake transport response lost")
        return {"status": "ACKNOWLEDGED", "clientOrderId": leg["intentKey"]}

    def prove(self, leg, status, quantity="0", funds="0", *, seconds=1, **overrides):
        observed_at = NOW + timedelta(seconds=seconds)
        self.now = max(self.now, observed_at + timedelta(seconds=1))
        self.receipts[leg["intentKey"]] = {
            **{key: leg[key] for key in ("intentKey", "evaluationKey", "accountFingerprint", "capitalScopeHash")},
            "status": status, "filledQuantity": quantity, "netProceeds": funds,
            "reconciled": True, "observedAt": observed_at.isoformat(),
            **({"quoteDebit": leg["totalSpend"] if Decimal(quantity) > 0 else "0"} if leg["side"] == "BUY" else {}),
            **overrides,
        }


class DurableSharedCashDispatchTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(socket, "socket", side_effect=AssertionError("real transport is forbidden")))
        directory = self.enterContext(TemporaryDirectory())
        self.path = Path(directory) / "rebalance.sqlite3"
        self.journal = dispatch.SharedCashDispatchJournal(self.path)
        self.fake = FakeBroker()
        self.observation = observed()

    def advance(self, observation=None, journal=None, *, override_deployment=None):
        return (journal or self.journal).advance(
            observation, deployment_id=override_deployment or self.observation.deployment_id,
            now=lambda: self.fake.now,
            project=self.fake.project, lookup=self.fake.lookup, submit=self.fake.submit,
            prepare=lambda leg: self.fake.prepared,
            eligible=lambda: self.fake.eligible,
        )["status"]

    def test_partial_fill_only_unlocks_purchase_after_terminal_credit_and_ownership(self):
        self.observation = observed(0.1)
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.assertEqual(sale["side"], "SELL")
        self.assertEqual(sale["memberId"], "a")
        self.fake.positions = ("4", "5")
        self.fake.cash = "200"
        self.fake.as_of = NOW + timedelta(seconds=2)
        self.fake.prove(sale, "PARTIALLY_FILLED", "1", "200")
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        self.assertEqual(len(self.fake.sent), 1)

        self.fake.prove(sale, "CANCELED", "1", "200", seconds=3)
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.fake.cash = "199.99"
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.cash = "200"
        self.assertEqual(self.advance(), "PURCHASES_STAGED")
        self.assertEqual(self.advance(), "WAITING_ORDER_TERMINAL")
        buy = self.fake.sent[1]
        self.assertEqual((buy["side"], buy["memberId"], Decimal(buy["quantity"])), ("BUY", "b", Decimal("0.5")))
        self.assertEqual(Decimal(buy["totalSpend"]), Decimal(50))
        self.assertNotEqual(buy["intentKey"], sale["intentKey"])

    def test_zero_fill_sales_do_not_authorize_new_purchase_from_existing_cash(self):
        self.fake.cash = "50"
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED")
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.now = self.fake.as_of
        self.assertEqual(self.advance(), "NO_SETTLED_SALE")
        self.assertEqual(self.advance(self.observation), "NO_SETTLED_SALE")
        self.assertEqual(len(self.fake.sent), 1)

    def test_second_sale_waits_for_fresh_exact_owned_holdings(self):
        self.observation = replace(self.observation, desired={"a": False, "b": False})
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100", seconds=3)
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.fake.cash = "100"
        self.fake.positions = ("4.5", "4.9")
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.assertEqual(len(self.fake.sent), 1)
        self.fake.positions = ("4.5", "5")
        self.assertEqual(self.advance(), "WAITING_SALE_TERMINAL")
        self.assertEqual([leg["memberId"] for leg in self.fake.sent], ["a", "b"])

    def test_restart_waits_for_a_claim_with_missing_or_wrong_coordinator_receipt(self):
        self.fake.fail_after_send = True
        self.assertEqual(self.advance(self.observation), "RECONCILIATION_REQUIRED")
        sale, = self.fake.sent
        restarted = dispatch.SharedCashDispatchJournal(self.path)
        self.fake.fail_after_send = False
        self.assertEqual(self.advance(self.observation, restarted), "WAITING_SALE_TERMINAL")
        self.fake.prove(sale, "CANCELED", "0.5", "100", intentKey="a-different-broker-order")
        self.assertEqual(self.advance(journal=restarted), "WAITING_SALE_TERMINAL")
        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.fake.positions = ("4.5", "5")
        self.fake.cash = "100"
        self.fake.as_of = NOW + timedelta(seconds=3)
        self.fake.now = NOW + timedelta(seconds=4)
        self.assertEqual(self.advance(journal=restarted), "PURCHASES_STAGED")
        self.assertEqual(self.advance(journal=restarted), "WAITING_ORDER_TERMINAL")
        self.assertEqual(self.advance(self.observation), "WAITING_ORDER_TERMINAL")
        self.assertEqual([leg["side"] for leg in self.fake.sent], ["SELL", "BUY"])

    def test_stale_unknown_sale_fences_a_new_deployment_in_the_same_owned_cash_scope(self):
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.now = NOW + timedelta(minutes=1, seconds=2)
        opening = NOW + timedelta(minutes=1)
        next_round = observed(boundary=opening, deployment="second-deployment")
        self.fake.as_of = opening + timedelta(seconds=1)
        self.assertEqual(self.advance(), "EXPIRED_PENDING_RECONCILIATION")
        self.assertEqual(self.advance(next_round, override_deployment=next_round.deployment_id), "CAPITAL_SCOPE_BUSY")

        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.assertEqual(self.advance(next_round, override_deployment=next_round.deployment_id), "CAPITAL_SCOPE_BUSY")
        self.fake.cash = "100"
        self.fake.positions = ("4.5", "5")
        self.assertEqual(self.advance(), "EXPIRED")
        self.assertEqual(len(self.fake.sent), 1)

    def test_buy_only_round_rechecks_cash_before_first_and_second_dispatch(self):
        self.fake.positions = ("0", "0")
        self.fake.cash = "1000"
        self.assertEqual(self.advance(self.observation), "PURCHASES_STAGED")
        self.fake.cash = "0"
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.assertEqual(self.fake.sent, [])
        self.fake.cash = "1000"
        self.assertEqual(self.advance(), "WAITING_ORDER_TERMINAL")
        purchase, = self.fake.sent
        # Quote-sized market buys can get a larger fill at a better price.
        improved = str(Decimal(purchase["quantity"]) + Decimal("0.01"))
        self.fake.prove(purchase, "FILLED", improved, seconds=3)
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.fake.cash = "499.99"
        self.fake.positions = (improved, "0")
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.assertEqual(len(self.fake.sent), 1)
        self.fake.cash = "500"
        self.assertEqual(self.advance(), "WAITING_ORDER_TERMINAL")
        self.assertEqual([leg["memberId"] for leg in self.fake.sent], ["a", "b"])

    def test_last_purchase_waits_for_settlement_before_releasing_round(self):
        self.fake.cash = "1000"
        self.fake.positions = ("1", "0")
        self.observation = replace(self.observation, desired={"a": True, "b": False})
        self.assertEqual(self.advance(self.observation), "PURCHASES_STAGED")
        self.assertEqual(self.advance(), "WAITING_ORDER_TERMINAL")
        buy, = self.fake.sent
        self.fake.prove(
            buy, "FILLED", buy["quantity"], seconds=3, clientOrderId=buy["intentKey"], brokerOrderId="42",
            settledThroughMilliseconds=int((NOW + timedelta(seconds=3)).timestamp() * 1000),
        )
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.cash = str(Decimal(1000) - Decimal(buy["totalSpend"]))
        self.fake.positions = (str(Decimal(1) + Decimal(buy["quantity"])), "0")
        self.assertEqual(self.advance(), "COMPLETE")
        self.assertEqual(len(self.fake.sent), 1)

    def test_distinct_workers_claim_each_exact_sale_at_most_once(self):
        other = dispatch.SharedCashDispatchJournal(self.path)
        barrier = Barrier(2)

        def worker(journal):
            barrier.wait(timeout=3)
            return self.advance(self.observation, journal)

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(worker, (self.journal, other)))
        sale, = self.fake.sent
        self.assertEqual(sale["side"], "SELL")
        self.assertRegex(sale["roundId"], r"^[0-9a-f]{64}$")
        self.assertEqual(len(sale["intentKey"]), 35)

    def test_failed_preflight_can_recover_before_any_durable_dispatch_claim(self):
        self.fake.prepared = False
        self.assertEqual(self.advance(self.observation), "WAITING_PREFLIGHT")
        self.assertEqual(self.fake.sent, [])
        self.fake.prepared = True
        self.assertEqual(self.advance(), "WAITING_SALE_TERMINAL")
        self.assertEqual(len(self.fake.sent), 1)

    def test_market_revision_conflict_never_dispatches_staged_buys(self):
        self.fake.cash = "1000"
        self.fake.positions = ("0", "0")
        self.assertEqual(self.advance(self.observation), "PURCHASES_STAGED")
        mutant = replace(self.observation, prices={"a": Decimal(201), "b": Decimal(100)})
        self.assertEqual(self.advance(mutant), "CONFLICT")
        self.assertEqual(self.advance(self.observation), "CONFLICT")
        self.assertEqual(self.fake.sent, [])

    def test_stop_before_purchase_reconciles_sale_without_new_transport(self):
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.fake.eligible = False
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        self.fake.as_of = NOW + timedelta(seconds=2)
        self.fake.cash = "100"
        self.fake.positions = ("4.5", "5")
        self.assertEqual(self.advance(), "STOPPED")
        self.fake.eligible = True
        self.assertEqual(self.advance(self.observation), "STOPPED")
        self.assertEqual(len(self.fake.sent), 1)
