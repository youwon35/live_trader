from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import importlib
import json
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Barrier, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_native_shared_cash_rebalance import NOW, PACKAGE, projection, rebalance, specs


dispatch = importlib.import_module(PACKAGE + ".native_shared_cash_dispatch")
runtime = importlib.import_module(PACKAGE + ".native_shared_cash_runtime")
reporting = importlib.import_module(PACKAGE + ".native_shared_cash_reporting")


def observed(floor=0, *, boundary=NOW, deployment="fixture-deployment", rebalance_module=rebalance):
    source = rebalance_module.NativeSharedCashMonitor(specs(minimum_cash_weight=floor), deployment)
    return rebalance_module.ObservedSharedCashRebalance(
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

    def advance(self, observation=None, journal=None, *, override_deployment=None, submit=None, authority_epoch=""):
        return (journal or self.journal).advance(
            observation, deployment_id=override_deployment or self.observation.deployment_id,
            now=lambda: self.fake.now,
            project=self.fake.project, lookup=self.fake.lookup, submit=self.fake.submit if submit is None else submit,
            prepare=lambda leg: self.fake.prepared,
            eligible=lambda: self.fake.eligible,
            authority_epoch=authority_epoch,
        )["status"]

    def test_stop_at_runtime_sender_records_exact_no_attempt_and_releases_after_restart(self):
        def live():
            row = driver.journal._round(self.observation.deployment_id, active_only=True)
            if row is not None and any(item["state"] == "CLAIMED" for item in json.loads(row["document"])["legs"]):
                driver.stop()
            return True

        driver = runtime.SharedCashRuntimeDriver(
            self.path, self.observation.deployment_id, project=self.fake.project, lookup=self.fake.lookup,
            prepare=lambda _obs, leg, _projection: leg, submit=lambda leg, _epoch: self.fake.submit(leg), live=live,
        )
        epoch = "fixture-authority"
        driver.offer(self.observation, epoch)
        with patch.object(runtime, "dispatch_authority_epoch", return_value=epoch), \
                patch.object(runtime, "datetime", wraps=datetime) as clock:
            clock.now.return_value = self.fake.now
            self.assertEqual(driver.advance_once()["status"], "STOPPED")
        self.assertEqual(self.fake.sent, [])
        restarted = dispatch.SharedCashDispatchJournal(self.path)
        row = restarted._round(self.observation.deployment_id)
        leg, = json.loads(row["document"])["legs"]
        self.assertEqual(leg["state"], "NO_ATTEMPT")
        self.assertEqual(leg["noAttempt"], {
            "status": "NO_ATTEMPT", "roundId": row["round_id"], "intentKey": leg["leg"]["intentKey"],
            "authorityEpoch": epoch, "observedAt": self.fake.now.isoformat(),
        })
        self.assertEqual(self.advance(self.observation, restarted), "STOPPED")
        self.assertEqual(self.fake.sent, [])

        new_round = observed(deployment="next-deployment")
        self.assertEqual(self.advance(new_round, restarted, override_deployment=new_round.deployment_id),
                         "WAITING_SALE_TERMINAL")
        self.assertEqual([leg["deploymentId"] for leg in self.fake.sent], [new_round.deployment_id])

    def test_untyped_or_mismatched_no_attempt_preserves_claim_after_restart(self):
        for outcome in (
            lambda _leg: {"ok": False},
            lambda leg: {"status": "NO_ATTEMPT", "roundId": leg["roundId"], "intentKey": leg["intentKey"],
                         "authorityEpoch": "fixture-authority"},
            lambda leg: dispatch.SharedCashNoAttempt(leg["roundId"], leg["intentKey"], "different-authority"),
        ):
            with self.subTest(outcome=outcome):
                directory = self.enterContext(TemporaryDirectory())
                path = Path(directory) / "journal.sqlite3"
                journal = dispatch.SharedCashDispatchJournal(path)
                self.assertEqual(self.advance(self.observation, journal, submit=outcome,
                                              authority_epoch="fixture-authority"), "WAITING_SALE_TERMINAL")
                restarted = dispatch.SharedCashDispatchJournal(path)
                self.assertEqual(self.advance(self.observation, restarted), "WAITING_SALE_TERMINAL")
                new_round = observed(deployment="next-deployment")
                self.assertEqual(self.advance(new_round, restarted, override_deployment=new_round.deployment_id),
                                 "CAPITAL_SCOPE_BUSY")
        self.assertEqual(self.fake.sent, [])

    def test_no_attempt_keeps_prior_terminal_leg_in_scope_until_exact_settlement(self):
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.fake.as_of = NOW + timedelta(seconds=2)
        self.fake.cash = "100"
        self.fake.positions = ("4.5", "5")
        self.assertEqual(self.advance(), "PURCHASES_STAGED")

        def no_attempt(leg):
            self.fake.cash = "99"
            return dispatch.SharedCashNoAttempt(leg["roundId"], leg["intentKey"], "fixture-authority")

        self.assertEqual(self.advance(submit=no_attempt, authority_epoch="fixture-authority"), "WAITING_SETTLED_CASH")
        restarted = dispatch.SharedCashDispatchJournal(self.path)
        self.assertEqual(self.advance(journal=restarted), "WAITING_SETTLED_CASH")
        new_round = observed(deployment="next-deployment")
        self.assertEqual(self.advance(new_round, restarted, override_deployment=new_round.deployment_id),
                         "CAPITAL_SCOPE_BUSY")
        self.fake.cash = "100"
        self.assertEqual(self.advance(journal=restarted), "STOPPED")
        self.assertEqual(self.fake.sent, [sale])

    def test_stopping_sender_checks_exact_prior_settlement_in_same_pass(self):
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.fake.as_of = self.fake.now
        self.fake.cash = "100"
        self.fake.positions = ("4.5", "5")
        self.assertEqual(self.advance(), "PURCHASES_STAGED")

        def no_attempt(leg):
            return dispatch.SharedCashNoAttempt(leg["roundId"], leg["intentKey"], "fixture-authority")

        self.assertEqual(self.advance(submit=no_attempt, authority_epoch="fixture-authority"), "STOPPED")
        self.assertEqual(self.fake.sent, [sale])

    def test_status_cash_is_scoped_to_fresh_verified_sale_and_purchase_settlement(self):
        def current_status():
            return self.journal.advance(
                self.observation, deployment_id=self.observation.deployment_id, now=lambda: self.fake.now,
                project=self.fake.project, lookup=self.fake.lookup, submit=self.fake.submit,
            )

        self.assertNotIn("settlement", current_status())
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100")
        self.fake.positions = ("4.5", "5")
        self.fake.cash = "100"
        self.assertNotIn("settlement", current_status())
        self.fake.as_of = self.fake.now
        self.fake.cash = "99.99"
        self.assertNotIn("settlement", current_status())
        self.fake.cash = "100"
        status = current_status()
        self.assertEqual(status["status"], "PURCHASES_STAGED")
        self.assertEqual(status["settlement"], {
            "ownedCash": "100", "quoteCurrency": self.observation.policy.base_currency,
            "asOf": self.fake.as_of.isoformat(),
        })
        self.assertNotIn("settlement", current_status())
        purchase = self.fake.sent[1]
        self.fake.prove(purchase, "FILLED", purchase["quantity"], seconds=3)
        self.assertNotIn("settlement", current_status())
        self.fake.as_of = self.fake.now
        self.fake.cash = str(Decimal("100") - Decimal(purchase["totalSpend"]))
        self.assertEqual(current_status()["settlement"]["ownedCash"], self.fake.cash)
        self.assertNotIn("settlement", current_status())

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

    def test_display_reports_only_reconciled_terminal_partial_with_post_fill_marks(self):
        messages = []
        marks_read = []
        scope = {"deploymentId": self.observation.deployment_id, "scopeHash": "2" * 64,
                 "accountFingerprint": "1" * 64, "quoteCurrency": "USDT"}

        def marks(symbols, *, after):
            marks_read.append((symbols, after))
            return {symbol: {"price": price, "asOf": (after + timedelta(milliseconds=index)).isoformat()}
                    for index, (symbol, price) in enumerate(zip(symbols, ("220", "90"), strict=True), start=1)}

        def publish(current, sections, *, round_revision):
            self.assertEqual(current, scope)
            messages.append((round_revision, sections))
            return True

        reporter = reporting.SharedCashDecisionReporter(lambda: dict(scope), marks, publish, clock=lambda: self.fake.now)

        def report(journal=None, **inputs):
            reporter.refresh(journal or self.journal, self.observation.deployment_id, **inputs)
            return messages[-1][1]["allocation"]["rows"][0]

        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "PARTIALLY_FILLED", "0.5", "100")
        self.assertEqual(self.advance(), "WAITING_SALE_TERMINAL")
        pending = report()
        self.assertEqual(pending["decisionOrderStatus"], "UNKNOWN")
        self.assertNotIn("decisionFilledQuantity", pending)
        self.assertNotIn("postOrderActual", pending)
        self.assertFalse(marks_read)

        self.fake.prove(sale, "CANCELED", "0.5", "100", seconds=2,
                        clientOrderId=sale["intentKey"], brokerOrderId="42",
                        settledThroughMilliseconds=int((NOW + timedelta(seconds=2)).timestamp() * 1000),
                        lastTradeMilliseconds=int((NOW + timedelta(seconds=1)).timestamp() * 1000))
        self.fake.as_of = NOW + timedelta(seconds=3)
        self.fake.now = NOW + timedelta(seconds=4)
        self.fake.positions = ("4.5", "5")
        self.fake.cash = "99.99"
        self.assertEqual(self.advance(), "WAITING_SETTLED_CASH")
        invalid_projection = self.fake.project(self.observation, {})
        terminal = report(projection=invalid_projection)
        self.assertEqual((terminal["decisionOrderStatus"], terminal["decisionFilledQuantity"]), ("CANCELED", "0.5"))
        self.assertEqual((terminal["action"], terminal["decisionQuantityUnit"]), ("SELL", "BTC"))
        self.assertEqual(Decimal(terminal["decisionOrderedQuantity"]), Decimal(sale["quantity"]))
        self.assertNotIn("postOrderActual", terminal)

        self.fake.cash = "100"
        self.assertEqual(self.advance(), "PURCHASES_STAGED")
        projection = self.fake.project(self.observation, {})
        projection["accountUpdateMilliseconds"] = int(NOW.timestamp() * 1000)
        self.assertNotIn("postOrderActual", report(projection=projection))
        self.assertFalse(marks_read)
        projection["accountUpdateMilliseconds"] += 1000
        confirmed = report(projection=projection)
        self.assertEqual(confirmed["postOrderActual"], {
            "basis": "NOTIONAL", "denominator": "DEPLOYMENT_NAV", "weight": "64.285714",
            "asOf": (self.fake.as_of + timedelta(milliseconds=1)).isoformat(),
        })
        self.assertEqual(len(marks_read), 1)
        self.assertNotIn("brokerOrderId", json.dumps(messages[-1][1]))
        self.assertNotIn(sale["intentKey"], json.dumps(messages[-1][1]))

        reporter = reporting.SharedCashDecisionReporter(lambda: dict(scope), marks, publish, clock=lambda: self.fake.now)
        restarted = dispatch.SharedCashDispatchJournal(self.path)
        self.assertEqual(report(restarted), confirmed)
        self.assertEqual(len(marks_read), 1)
        self.assertEqual(len(self.fake.sent), 1)

        self.assertEqual(self.advance(journal=restarted), "WAITING_ORDER_TERMINAL")
        self.assertNotIn("postOrderActual", report(restarted))
        self.assertEqual(len(marks_read), 1)

    def test_completed_valuation_retries_after_restart_without_resending(self):
        self.observation = replace(self.observation, desired={"a": True, "b": False})
        self.fake.positions = ("5", "0")
        epoch = runtime.dispatch_authority_epoch()
        scope = {"deploymentId": self.observation.deployment_id, "scopeHash": "2" * 64,
                 "accountFingerprint": "1" * 64, "quoteCurrency": "USDT"}
        published, price_reads, balance_reads = [], [], []
        scans = {"price": None}

        class CapturedReporter(reporting.SharedCashDecisionReporter):
            # Run the same production refresh synchronously for a deterministic
            # driver/restart test. No fake clock can race a wall-time thread.
            def offer(self, journal, deployment_id, projection=None):
                self.refresh(journal, deployment_id, projection)

        def marks(symbols, *, after):
            price_reads.append((symbols, after))
            if scans["price"] is None:
                raise OSError("fixture mark endpoint unavailable")
            return {"BTCUSDT": {"price": scans["price"],
                                "asOf": (self.fake.now - timedelta(milliseconds=50)).isoformat()}}

        def publish(_scope, sections, *, round_revision):
            published.append(sections["allocation"]["rows"][0])
            return True

        def project(observation, sales):
            return {**self.fake.project(observation, sales), "accountUpdateMilliseconds": int(NOW.timestamp() * 1000) + 2000}

        def display_only(observation):
            balance_reads.append(observation.opening)
            self.fake.as_of = self.fake.now - timedelta(milliseconds=10)
            return project(observation, {})

        def driver():
            reporter = CapturedReporter(lambda: scope, marks, publish,
                                        read_projection=display_only, clock=lambda: self.fake.now)
            return runtime.SharedCashRuntimeDriver(
                self.path, self.observation.deployment_id, project=project, lookup=self.fake.lookup,
                prepare=lambda _observation, leg, _projection: leg, submit=lambda leg, _epoch: self.fake.submit(leg),
                live=lambda: True, reporter=reporter,
            )

        clock = SimpleNamespace(now=lambda _tz: self.fake.now, fromisoformat=datetime.fromisoformat)
        with patch.object(runtime, "datetime", clock):
            initial = driver()
            initial.offer(self.observation, epoch)
            self.assertEqual(initial.advance_once()["status"], "WAITING_SALE_TERMINAL")
            sale, = self.fake.sent
            self.fake.prove(sale, "CANCELED", "0.5", "100", seconds=2, clientOrderId=sale["intentKey"],
                            brokerOrderId="42", settledThroughMilliseconds=int(NOW.timestamp() * 1000) + 2000,
                            lastTradeMilliseconds=int(NOW.timestamp() * 1000) + 1000)
            self.fake.positions, self.fake.cash = ("4.5", "0"), "100"
            self.fake.now = NOW + timedelta(seconds=4)
            self.fake.as_of = NOW + timedelta(seconds=3)
            self.assertEqual(initial.advance_once()["status"], "COMPLETE")
            self.assertEqual((published[-1]["decisionFilledQuantity"], len(price_reads)), ("0.5", 1))
            self.assertNotIn("postOrderActual", published[-1])
            for seconds in (5, 6, 8):
                self.fake.now = NOW + timedelta(seconds=seconds)
                initial.advance_once()
            self.assertEqual(len(price_reads), 1)
            self.fake.now = NOW + timedelta(seconds=10)
            initial.advance_once()
            self.assertEqual((len(price_reads), len(balance_reads)), (2, 1))
            self.assertNotIn("postOrderActual", published[-1])

            # No market observation or dispatch authority is restored. The
            # read-only observer uses the exact durable settlement checkpoint.
            self.fake.now = NOW + timedelta(seconds=21)
            scans["price"] = "220"
            restarted = driver()
            self.assertEqual(restarted.advance_once()["status"], "COMPLETE")
            self.assertEqual(published[-1]["postOrderActual"]["weight"], "90.825688")
            self.assertGreater(datetime.fromisoformat(published[-1]["postOrderActual"]["asOf"]),
                               NOW + timedelta(seconds=20))
            self.assertEqual((len(price_reads), len(balance_reads), len(self.fake.sent)), (3, 2, 1))
            self.assertEqual(price_reads[-1][1], NOW + timedelta(seconds=3))

            self.fake.now += timedelta(seconds=6)
            restarted.advance_once()
            driver().advance_once()
            self.assertEqual((len(price_reads), len(balance_reads), len(self.fake.sent)), (3, 2, 1))

    def test_inflight_valuation_cannot_backfill_after_the_next_rebalance_starts(self):
        self.observation = replace(self.observation, desired={"a": True, "b": False})
        self.fake.positions = ("5", "0")
        self.assertEqual(self.advance(self.observation), "WAITING_SALE_TERMINAL")
        sale, = self.fake.sent
        self.fake.prove(sale, "CANCELED", "0.5", "100", seconds=2, clientOrderId=sale["intentKey"],
                        brokerOrderId="42", settledThroughMilliseconds=int(NOW.timestamp() * 1000) + 2000,
                        lastTradeMilliseconds=int(NOW.timestamp() * 1000) + 1000)
        self.fake.positions, self.fake.cash = ("4.5", "0"), "100"
        self.fake.now, self.fake.as_of = NOW + timedelta(seconds=4), NOW + timedelta(seconds=3)
        self.assertEqual(self.advance(), "COMPLETE")
        old = self.journal.display_round(self.observation.deployment_id)[0]
        scope = {"deploymentId": self.observation.deployment_id, "scopeHash": "2" * 64,
                 "accountFingerprint": "1" * 64, "quoteCurrency": "USDT"}
        messages = []

        def mark_during_next_round(symbols, *, after):
            self.assertEqual(symbols, ("BTCUSDT",))
            boundary = NOW + timedelta(seconds=5)
            self.fake.now = boundary + timedelta(seconds=1)
            self.fake.as_of = boundary + timedelta(milliseconds=300)
            self.assertEqual(self.advance(observed(boundary=boundary)), "WAITING_SALE_TERMINAL")
            return {"BTCUSDT": {"price": "220", "asOf": (after + timedelta(milliseconds=1)).isoformat()}}

        projection = {**self.fake.project(self.observation, {}),
                      "accountUpdateMilliseconds": int(NOW.timestamp() * 1000) + 1000}
        reporter = reporting.SharedCashDecisionReporter(
            lambda: scope, mark_during_next_round, lambda _scope, sections, **_: messages.append(sections) or True,
            clock=lambda: self.fake.now,
        )
        reporter.refresh(self.journal, self.observation.deployment_id, projection)
        self.assertIsNone(self.journal.read_display_observation(old))
        self.assertEqual(messages, [])
        self.assertEqual(len(self.fake.sent), 2)
        self.assertNotEqual(self.fake.sent[-1]["roundId"], sale["roundId"])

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

    def test_quote_sized_buy_weight_uses_net_base_after_fee(self):
        self.fake.cash = "1000"
        self.fake.positions = ("1", "0")
        self.observation = replace(self.observation, desired={"a": True, "b": False})
        self.assertEqual(self.advance(self.observation), "PURCHASES_STAGED")
        self.assertEqual(self.advance(), "WAITING_ORDER_TERMINAL")
        buy, = self.fake.sent
        quantity = Decimal(buy["quantity"])
        fee = Decimal("0.01")
        trade_time = int((NOW + timedelta(seconds=2)).timestamp() * 1000)
        self.fake.prove(buy, "FILLED", str(quantity), seconds=3, clientOrderId=buy["intentKey"], brokerOrderId="42",
                        settledThroughMilliseconds=trade_time + 100, lastTradeMilliseconds=trade_time,
                        baseFeeQuantity=str(fee), orderedQuote=buy["notional"])
        self.fake.as_of = NOW + timedelta(seconds=4)
        self.fake.now = NOW + timedelta(seconds=5)
        cash = Decimal(1000) - Decimal(buy["totalSpend"])
        self.fake.cash = str(cash)
        self.fake.positions = (str(1 + quantity - fee), "0")
        self.assertEqual(self.advance(), "COMPLETE")
        fresh = self.fake.project(self.observation, {})
        fresh["accountUpdateMilliseconds"] = trade_time
        reports = []

        def publish(scope, sections, *, round_revision):
            reports.append(sections)
            return True

        reporter = reporting.SharedCashDecisionReporter(
            lambda: {"deploymentId": self.observation.deployment_id, "scopeHash": "2" * 64,
                     "accountFingerprint": "1" * 64, "quoteCurrency": "USDT"},
            lambda symbols, after: {symbol: {"price": "300", "asOf": self.fake.now.isoformat()} for symbol in symbols},
            publish, clock=lambda: self.fake.now,
        )
        miscounted = {**fresh, "ownedPositions": {"a": str(1 + quantity), "b": "0"}}
        reporter.refresh(self.journal, self.observation.deployment_id, miscounted)
        self.assertNotIn("postOrderActual", reports[-1]["allocation"]["rows"][0])
        reporter.refresh(self.journal, self.observation.deployment_id, fresh)
        row = reports[-1]["allocation"]["rows"][0]
        self.assertEqual(row["decisionOrderStatus"], "FILLED")
        self.assertNotIn("decisionOrderedQuantity", row)
        self.assertEqual((row["action"], row["decisionQuantityUnit"], row["decisionQuoteCurrency"]), ("BUY", "BTC", "USDT"))
        self.assertEqual(Decimal(row["decisionFilledQuantity"]), quantity)
        self.assertEqual(Decimal(row["decisionOrderedQuoteAmount"]), Decimal(buy["notional"]))
        notional = (1 + quantity - fee) * 300
        self.assertEqual(Decimal(row["postOrderActual"]["weight"]), round(notional / (notional + cash) * 100, 6))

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
