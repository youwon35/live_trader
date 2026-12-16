from __future__ import annotations

import copy
from contextlib import closing, nullcontext
import os
import re
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from live_trader import state
from live_trader.emergency_stop import (
    _reset_emergency_stop_sticky_for_tests,
    engage_emergency_stop,
)
from live_trader.process_safety import release_held_leases_for_tests
from live_trader.order_management import OrderIntent
from live_trader.program_ledger import ProgramLedger
from live_trader.risk_engine import PreTradeRiskReport, RiskCheck


class OrderDispatchSafetyTest(unittest.TestCase):
    def setUp(self) -> None:
        # This fixture isolates OMS/lease/latch ordering. Exact runtime Source
        # and clock bindings are exercised in test_runtime_market_integrity.
        self.integrity_fixture = patch.object(state, "runtime_market_integrity_dispatch_allowed", return_value=(True, ""))
        self.integrity_fixture.start()
        self.addCleanup(self.integrity_fixture.stop)
        # Contract tests must not depend on (or read) the operator's real keys.
        self.fixture_credentials = patch.dict(os.environ, {
            "KIS_APP_KEY": "dispatch-fixture-key", "KIS_APP_SECRET": "dispatch-fixture-secret",
            "KIS_ACCOUNT_NO": "12345678", "KIS_ACCOUNT_PRODUCT_CODE": "01",
            "KIS_BASE_URL": "https://openapi.koreainvestment.com:9443",
        })
        self.fixture_credentials.start()
        self.addCleanup(self.fixture_credentials.stop)
        _reset_emergency_stop_sticky_for_tests()
        self.original_state = copy.deepcopy(state.STATE)
        self.original_ledger = state.PROGRAM_LEDGER
        self.original_recovery = state.RECOVERY_JOURNAL
        self.original_trace_store = state.DECISION_TRACE_STORE
        self.original_oms = state.LIVE_OMS
        self.temporary = tempfile.TemporaryDirectory()
        root = Path(self.temporary.name)
        self.previous_emergency_stop_path = os.environ.get(
            "LIVE_TRADER_EMERGENCY_STOP_PATH"
        )
        self.previous_process_lock_dir = os.environ.get(
            "LIVE_TRADER_PROCESS_LOCK_DIR"
        )
        os.environ["LIVE_TRADER_EMERGENCY_STOP_PATH"] = str(
            root / "emergency-stop.json"
        )
        os.environ["LIVE_TRADER_PROCESS_LOCK_DIR"] = str(root / "locks")
        self.ledger_path = root / "program-ledger.sqlite3"
        self.ledger = ProgramLedger(self.ledger_path)
        state.PROGRAM_LEDGER = self.ledger
        state.RECOVERY_JOURNAL = state.RecoveryJournal(
            root / "recovery-journal"
        )
        state.DECISION_TRACE_STORE = state.DecisionTraceStore(
            root / "decision-trace.jsonl"
        )
        state.LIVE_OMS = state.OrderManagementSystem()
        state.STATE["orders"] = []
        state.STATE["audit"] = []
        state.STATE["persisted_idempotency_keys"] = []
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["dry_run"] = False
        state.STATE["operator_confirmed"] = True
        state.STATE["new_entries_blocked"] = False

    def tearDown(self) -> None:
        state.PROGRAM_LEDGER = self.original_ledger
        state.RECOVERY_JOURNAL = self.original_recovery
        state.DECISION_TRACE_STORE = self.original_trace_store
        state.LIVE_OMS = self.original_oms
        state.STATE.clear()
        state.STATE.update(copy.deepcopy(self.original_state))
        release_held_leases_for_tests()
        _reset_emergency_stop_sticky_for_tests()
        if self.previous_emergency_stop_path is None:
            os.environ.pop("LIVE_TRADER_EMERGENCY_STOP_PATH", None)
        else:
            os.environ["LIVE_TRADER_EMERGENCY_STOP_PATH"] = (
                self.previous_emergency_stop_path
            )
        if self.previous_process_lock_dir is None:
            os.environ.pop("LIVE_TRADER_PROCESS_LOCK_DIR", None)
        else:
            os.environ["LIVE_TRADER_PROCESS_LOCK_DIR"] = (
                self.previous_process_lock_dir
            )
        self.temporary.cleanup()
        self.fixture_credentials.stop()
        # Integration fixtures call tearDown directly as well as unittest cleanup.
        self.integrity_fixture.stop()

    @staticmethod
    def passing_report() -> PreTradeRiskReport:
        return PreTradeRiskReport(
            datetime.now(),
            (RiskCheck("base", "pass", "ok"),),
        )

    @staticmethod
    def kis_wire_account_binding() -> dict[str, object]:
        current = state._kis_environment_order_account_binding()
        return {
            key: current[key]
            for key in (
                "schemaVersion",
                "accountCanoHash",
                "accountProductCode",
                "accountFingerprint",
                "credentialConfigurationHash",
            )
        }

    @staticmethod
    def intent(
        mode: str = "SMALL_LIVE",
        *,
        target_revision: int = 1,
    ) -> OrderIntent:
        return OrderIntent(
            strategy_id="dispatch-safety",
            asset="KR_STOCK",
            symbol="005930",
            side="BUY",
            quantity=1,
            reference_price=70_000,
            mode=mode,
            reason="dispatch safety regression",
            metadata={
                "broker_id": "kis",
                "portfolio_id": "dispatch-safety-portfolio",
                "strategy_instance_id": "dispatch-safety",
                "instrument_id": "KRX:005930",
                "target_revision": target_revision,
                "confirmed_bar_end": datetime.now(timezone.utc).isoformat(),
                "order_type": "01",
            },
        )

    @staticmethod
    def eligible_canary_scope(intent: OrderIntent) -> dict:
        return {
            "schemaVersion": state.CANARY_SCOPE_SCHEMA_VERSION,
            "strategyId": intent.strategy_id,
            "strategyArtifactId": "dispatch-safety-artifact",
            "strategyArtifactHash": "a" * 64,
            "strategyContentHash": "b" * 64,
            "deploymentId": "dispatch-safety-live-deployment",
            "deploymentRevision": 2,
            "currentDeploymentRevision": 2,
            "beforeLiveSmallAt": "2026-08-01T00:00:00+00:00",
            "paperEvidenceId": "dispatch-safety-paper-evidence",
            "paperEvidenceHash": "c" * 64,
            "paperEvidenceBundleHash": "d" * 64,
            "paperFinalBindingHash": "e" * 64,
            "paperGovernanceDeploymentId": (
                "dispatch-safety-paper-deployment"
            ),
            "paperStrategyInstanceId": "dispatch-safety",
            "paperPortfolioRequired": True,
            "paperPortfolioArtifactId": "dispatch-safety-portfolio",
            "paperPortfolioArtifactHash": "f" * 64,
            "paperPortfolioInstanceId": "dispatch-safety",
            "eligible": True,
            "issues": [],
            "scopeId": "1" * 64,
        }

    def submit_with_passing_gate(
        self,
        intent: OrderIntent,
    ) -> dict:
        passing = self.passing_report()
        # This journal/OMS fixture fakes external order authority. Dedicated
        # scoped-authority tests exercise the actual native/permit boundary.
        with (
            patch("live_trader.kis_order_authority.kis_scoped_operational_dispatch_boundary", side_effect=lambda *a, **kw: nullcontext()),
            patch.object(
                state,
                "evaluate_order_gate_with_report",
                return_value=(
                    True,
                    "approved",
                    "ready",
                    "passed",
                    passing,
                ),
            ),
            patch.object(
                state,
                "snapshot",
                return_value={"summary": {}},
            ),
            patch.object(state, "real_orders_enabled", return_value=True),
            patch.object(
                state,
                "durable_control_halt_active",
                return_value=False,
            ),
            patch.object(
                state,
                "operational_runtime_dispatch_allowed",
                return_value=(True, "operational-runtime-authorized", {}),
            ),
            patch.object(
                state,
                "current_live_canary_scope",
                return_value=self.eligible_canary_scope(intent),
            ),
        ):
            return state.submit_order_intent(
                {"summary": {}},
                intent,
                dry_run=False,
                audit_event="dispatch safety",
            )

    def test_non_live_intents_never_reach_broker_dispatch(self) -> None:
        for index, mode in enumerate(
            ("PAPER", "SHADOW", "MONITOR", "OFF"),
            start=1,
        ):
            with self.subTest(mode=mode):
                router = Mock()
                with patch.object(
                    state,
                    "LiveBrokerRouter",
                    return_value=router,
                ):
                    result = self.submit_with_passing_gate(
                        self.intent(mode, target_revision=100 + index)
                    )
                self.assertFalse(result["ok"])
                self.assertEqual(
                    "non-live-intent-broker-dispatch-forbidden",
                    result["reason"],
                )
                self.assertEqual(
                    "risk_blocked",
                    result["order"]["state"],
                )
                router.place_order.assert_not_called()
                self.assertEqual(
                    [],
                    self.ledger.order_dispatch_rows(),
                )

    def test_checkpoint_exists_before_kis_dispatch_and_terminal_is_saved(
        self,
    ) -> None:
        router = Mock()

        def place_order(payload: dict) -> dict:
            pending = self.ledger.order_dispatch_for_idempotency_key(
                str(payload["identifier"])
            )
            self.assertIsNotNone(pending)
            self.assertEqual("dispatch_pending", pending["state"])
            self.assertEqual(
                "reconcile_required",
                pending["queue_state"],
            )
            return {
                "ok": True,
                "statusCode": 200,
                "kisOrderAccountBinding": self.kis_wire_account_binding(),
                "json": {
                    "output": {
                        "ODNO": "KIS-ACK-1",
                        "ORD_DT": "20260809",
                        "KRX_FWDG_ORD_ORGNO": "001",
                    }
                },
            }

        router.place_order.side_effect = place_order
        with patch.object(
            state,
            "LiveBrokerRouter",
            return_value=router,
        ):
            result = self.submit_with_passing_gate(
                self.intent(target_revision=201)
            )

        self.assertTrue(result["ok"])
        self.assertEqual("acknowledged", result["order"]["state"])
        durable = self.ledger.order_dispatch_for_idempotency_key(
            result["order"]["idempotency_key"]
        )
        self.assertEqual("acknowledged", durable["state"])
        self.assertEqual("KIS-ACK-1", durable["broker_order_id"])
        self.assertEqual("20260809", durable["order_date"])
        self.assertEqual("001", durable["organization_no"])
        self.assertEqual(
            "20260809:001:KIS-ACK-1",
            durable["broker_order_key"],
        )
        self.assertEqual(
            result["order"]["idempotency_key"],
            durable["broker_request"]["identifier"],
        )

    def test_uncertain_wire_reply_never_closes_as_rejection_or_acknowledgement(self) -> None:
        cases = [
            {"ok": False, "statusCode": 503, "json": {"message": "timeout"}},
            {"ok": False, "statusCode": 408, "json": {}},
            {"ok": True, "statusCode": 200, "json": {"clientOrderId": "local-key"}},
            {"ok": True, "statusCode": 200, "outcomeAmbiguous": True,
             "json": {"output": {"ODNO": "ambiguous-123"}}},
            {"ok": True, "statusCode": 200, "json": {"output": {"ODNO": "  "}}},
            {"ok": False, "statusCode": 400, "json": {"output": {"ODNO": "conflicting-123"}}},
        ]
        for revision, case in enumerate(cases, 501):
            with self.subTest(revision=revision), patch.object(state, "LiveBrokerRouter") as router:
                router.return_value.place_order.return_value = dict(
                    case, kisOrderAccountBinding=self.kis_wire_account_binding(),
                )
                result = self.submit_with_passing_gate(self.intent(target_revision=revision))
                router.return_value.place_order.assert_called_once()
                self.assertFalse(result["ok"])
                order = result["order"]
                self.assertEqual("unknown", order["state"])
                self.assertEqual("reconcile_required", order["queue_state"])
                durable = self.ledger.order_dispatch_for_idempotency_key(order["idempotency_key"])
                self.assertEqual("unknown", durable["state"])

    def test_independent_emergency_latch_blocks_at_final_post_boundary(self) -> None:
        router = Mock()
        self.assertTrue(engage_emergency_stop("native kill")["ok"])
        with patch.object(state, "LiveBrokerRouter", return_value=router):
            result = self.submit_with_passing_gate(
                self.intent(target_revision=202)
            )

        self.assertFalse(result["ok"])
        self.assertEqual(
            "emergency-stop-latch-broker-dispatch-forbidden",
            result["reason"],
        )
        router.place_order.assert_not_called()
        durable = self.ledger.order_dispatch_for_idempotency_key(
            result["order"]["idempotency_key"]
        )
        self.assertEqual("risk_blocked", durable["state"])

    def test_deleted_initialized_latch_is_fail_closed_after_process_restart(self) -> None:
        self.assertTrue(engage_emergency_stop("native kill")["ok"])
        Path(os.environ["LIVE_TRADER_EMERGENCY_STOP_PATH"]).unlink()
        _reset_emergency_stop_sticky_for_tests()
        router = Mock()

        with patch.object(state, "LiveBrokerRouter", return_value=router):
            result = self.submit_with_passing_gate(
                self.intent(target_revision=205)
            )

        self.assertFalse(result["ok"])
        self.assertEqual(
            "emergency-stop-latch-broker-dispatch-forbidden",
            result["reason"],
        )
        router.place_order.assert_not_called()

    def test_native_kill_linearizes_after_inflight_post_and_blocks_next_post(self) -> None:
        entered = threading.Event()
        release = threading.Event()
        router = Mock()

        def place_order(_payload: dict) -> dict:
            entered.set()
            self.assertTrue(release.wait(timeout=5))
            return {
                "ok": True,
                "kisOrderAccountBinding": self.kis_wire_account_binding(),
                "json": {
                    "output": {
                        "ODNO": "INFLIGHT-1",
                        "ORD_DT": "20260809",
                        "KRX_FWDG_ORD_ORGNO": "001",
                    }
                },
            }

        router.place_order.side_effect = place_order
        submit_result: list[dict] = []
        kill_result: list[dict] = []
        with patch.object(state, "LiveBrokerRouter", return_value=router):
            submit_thread = threading.Thread(
                target=lambda: submit_result.append(
                    self.submit_with_passing_gate(
                        self.intent(target_revision=206)
                    )
                )
            )
            submit_thread.start()
            self.assertTrue(entered.wait(timeout=5))
            kill_thread = threading.Thread(
                target=lambda: kill_result.append(
                    engage_emergency_stop("concurrent native kill")
                )
            )
            kill_thread.start()
            # ON is written immediately, but the native call cannot report
            # completion until the already-entered POST leaves the boundary.
            self.assertTrue(kill_thread.is_alive())
            release.set()
            submit_thread.join(timeout=5)
            kill_thread.join(timeout=5)
            self.assertFalse(submit_thread.is_alive())
            self.assertFalse(kill_thread.is_alive())
            self.assertTrue(kill_result[0]["active"])

            after_kill = self.submit_with_passing_gate(
                self.intent(target_revision=207)
            )

        self.assertTrue(submit_result[0]["ok"])
        self.assertFalse(after_kill["ok"])
        self.assertEqual(1, router.place_order.call_count)

    def test_failed_latch_write_is_sticky_and_next_broker_post_is_zero(self) -> None:
        router = Mock()
        with patch(
            "live_trader.emergency_stop._write_atomic",
            side_effect=PermissionError("control directory denied"),
        ):
            latch = engage_emergency_stop("api down native Kill")

        self.assertFalse(latch["ok"])
        self.assertTrue(latch["active"])
        with patch.object(state, "LiveBrokerRouter", return_value=router):
            result = self.submit_with_passing_gate(
                self.intent(target_revision=204)
            )

        self.assertFalse(result["ok"])
        self.assertEqual(
            "emergency-stop-latch-broker-dispatch-forbidden",
            result["reason"],
        )
        router.place_order.assert_not_called()

    def test_cross_process_kis_lease_conflict_blocks_before_post(self) -> None:
        router = Mock()
        denied = {
            "acquired": False,
            "reason": "process-lease-owned-by-another-process",
            "kind": "kis-account",
        }
        with (
            patch.object(state, "LiveBrokerRouter", return_value=router),
            patch.object(
                state,
                "kis_cross_process_dispatch_lease",
                return_value=denied,
            ),
        ):
            result = self.submit_with_passing_gate(
                self.intent(target_revision=203)
            )

        self.assertFalse(result["ok"])
        self.assertEqual(
            "process-lease-owned-by-another-process",
            result["reason"],
        )
        router.place_order.assert_not_called()

    def test_scope_revision_change_after_checkpoint_never_reaches_broker(
        self,
    ) -> None:
        intent = self.intent(target_revision=211)
        stored_scope = self.eligible_canary_scope(intent)
        changed_scope = {
            **stored_scope,
            "currentDeploymentRevision": 3,
            "scopeId": "2" * 64,
        }
        passing = self.passing_report()
        router = Mock()
        with (
            patch.object(
                state,
                "evaluate_order_gate_with_report",
                return_value=(
                    True,
                    "approved",
                    "ready",
                    "passed",
                    passing,
                ),
            ),
            patch.object(state, "snapshot", return_value={"summary": {}}),
            patch.object(state, "real_orders_enabled", return_value=True),
            patch.object(
                state,
                "durable_control_halt_active",
                return_value=False,
            ),
            patch.object(
                state,
                "operational_runtime_dispatch_allowed",
                return_value=(True, "operational-runtime-authorized", {}),
            ),
            patch.object(
                state,
                "current_live_canary_scope",
                side_effect=[stored_scope, stored_scope, changed_scope],
            ),
            patch.object(state, "LiveBrokerRouter", return_value=router),
        ):
            result = state.submit_order_intent(
                {"summary": {}},
                intent,
                dry_run=False,
                audit_event="dispatch safety",
            )

        self.assertFalse(result["ok"])
        self.assertIn("scope-changed", result["reason"])
        self.assertEqual("risk_blocked", result["order"]["state"])
        self.assertEqual(
            "blocked",
            result["order"]["queue_state"],
        )
        router.place_order.assert_not_called()
        durable = self.ledger.order_dispatch_for_idempotency_key(
            result["order"]["idempotency_key"]
        )
        self.assertEqual("risk_blocked", durable["state"])
        self.assertEqual(
            "blocked",
            durable["queue_state"],
        )

    def test_dispatch_exception_stays_unknown_and_restart_blocks_duplicate(
        self,
    ) -> None:
        first_router = Mock()
        first_router.place_order.side_effect = RuntimeError(
            "connection dropped after send"
        )
        intent = self.intent(target_revision=202)
        with patch.object(
            state,
            "LiveBrokerRouter",
            return_value=first_router,
        ):
            first = self.submit_with_passing_gate(intent)

        self.assertFalse(first["ok"])
        self.assertEqual("unknown", first["order"]["state"])
        self.assertEqual(
            "reconcile_required",
            first["order"]["queue_state"],
        )
        durable = self.ledger.order_dispatch_for_idempotency_key(
            first["order"]["idempotency_key"]
        )
        self.assertEqual("unknown", durable["state"])

        # Simulate a new process: no in-memory order, OMS, or recovered key.
        state.STATE["orders"] = []
        state.STATE["persisted_idempotency_keys"] = []
        state.LIVE_OMS = state.OrderManagementSystem()
        state.PROGRAM_LEDGER = ProgramLedger(self.ledger_path)
        second_router = Mock()
        with patch.object(
            state,
            "LiveBrokerRouter",
            return_value=second_router,
        ):
            second = self.submit_with_passing_gate(intent)
        self.assertFalse(second["ok"])
        self.assertTrue(second["duplicate"])
        self.assertEqual(
            "durable-dispatch-idempotency-key-exists",
            second["reason"],
        )
        second_router.place_order.assert_not_called()

    def _no_wait_sqlite(self):
        connect = self.ledger.connect

        def immediate():
            connection = connect()
            connection.execute("PRAGMA busy_timeout=0")
            return connection

        return patch.object(self.ledger, "connect", side_effect=immediate)

    def _accepted_reply(self):
        return {
            "ok": True, "statusCode": 200,
            "kisOrderAccountBinding": self.kis_wire_account_binding(),
            "json": {"output": {"ODNO": "KIS-ACK-1", "ORD_DT": "20260809", "KRX_FWDG_ORD_ORGNO": "001"}},
        }

    def test_fill_committed_by_another_worker_beats_a_delayed_http_ack(self):
        def send(payload):
            other = ProgramLedger(self.ledger_path)
            found = other.order_dispatch_for_idempotency_key(payload["identifier"])
            self.assertEqual("dispatch_pending", found["state"])
            fill = dict(event_id="early", broker_id="kis", broker_order_id="KIS-ACK-1",
                        order_id=found["order_id"], symbol="005930", side="BUY", quantity=1,
                        price=69999, fee=10, state="filled")
            found.update(broker_order_id="KIS-ACK-1", last_execution_event_id="early",
                         state="filled", queue_state="completed", filled_quantity=1,
                         average_fill_price=69999, fee=10, reason="broker-filled")
            other.record_execution_events([fill], order_updates=[found])
            return self._accepted_reply()

        with patch.object(state, "LiveBrokerRouter") as router:
            router.return_value.place_order.side_effect = send
            result = self.submit_with_passing_gate(self.intent(target_revision=971))
        router.return_value.place_order.assert_called_once()
        self.assertTrue(result["ok"], result.get("reason"))
        for row in (result["order"], self.ledger.order_dispatch_rows()[0]):
            self.assertEqual(("filled", 1, 69999, 10), tuple(row.get(k) for k in
                             ("state", "filled_quantity", "average_fill_price", "fee")))
        managed = state.LIVE_OMS.orders[result["order"]["oms_order_id"]]
        self.assertEqual(("FILLED", 1, 69999, 10),
                         (managed.status, managed.filled_quantity, managed.average_fill_price, managed.fee))

    def test_locked_dispatch_db_does_not_verify_an_older_empty_checkpoint(self):
        state.RECOVERY_JOURNAL.save({"orders": []}, reason="before-submit")
        self.ledger.checkpoint_order_dispatch({
            "order_id": "interrupted", "idempotency_key": "reserved", "broker_id": "kis",
            "state": "dispatch_pending", "queue_state": "reconcile_required",
        })
        with closing(self.ledger.connect()) as lock, self._no_wait_sqlite():
            lock.execute("BEGIN EXCLUSIVE")
            restored = state.restore_runtime_from_checkpoint()
        self.assertFalse(restored["verified"])
        self.assertTrue(restored["safeMode"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertEqual("durable-dispatch-journal-unavailable", restored["reason"])
        state.restore_runtime_from_checkpoint()
        self.assertIn("reserved", state.STATE["persisted_idempotency_keys"])

    def test_database_locked_before_checkpoint_never_submits_or_claims_recovery(self):
        with (closing(self.ledger.connect()) as lock, self._no_wait_sqlite(),
              patch.object(state, "LiveBrokerRouter") as router):
            lock.execute("BEGIN IMMEDIATE")
            result = self.submit_with_passing_gate(self.intent(target_revision=212))
        router.return_value.place_order.assert_not_called()
        self.assertEqual("durable-dispatch-checkpoint-failed", result["reason"])
        self.assertIsNone(result["snapshot"])
        self.assertTrue(result["recovery"]["storageFailure"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertFalse(state.STATE["recovery_status"]["verified"])
        self.assertTrue(state.STATE["recovery_status"]["safeMode"])

    def test_database_locked_after_send_does_not_report_recovery_success(self):
        with (closing(self.ledger.connect()) as lock, self._no_wait_sqlite(),
              patch.object(state, "LiveBrokerRouter") as router):
            def accepted(payload):
                lock.execute("BEGIN IMMEDIATE")
                return self._accepted_reply()

            router.return_value.place_order.side_effect = accepted
            result = self.submit_with_passing_gate(self.intent(target_revision=213))
        router.return_value.place_order.assert_called_once()
        self.assertFalse(result["ok"])
        self.assertEqual("dispatch-terminal-checkpoint-failed", result["reason"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertFalse(state.STATE["recovery_status"]["verified"])
        self.assertTrue(state.STATE["recovery_status"]["safeMode"])
        self.assertEqual("dispatch_pending", self.ledger.order_dispatch_rows()[0]["state"])

    def test_failed_after_order_save_preserves_ack_and_blocks_resubmission(self):
        original = state.RECOVERY_JOURNAL.save

        def fail_after_order(*args, **kwargs):
            if kwargs.get("reason") == "after-order":
                raise OSError("disk full")
            return original(*args, **kwargs)

        intent = self.intent(target_revision=214)
        with (patch.object(state, "LiveBrokerRouter") as router,
              patch.object(state.RECOVERY_JOURNAL, "save", side_effect=fail_after_order)):
            router.return_value.place_order.return_value = self._accepted_reply()
            result = self.submit_with_passing_gate(intent)
            self.assertTrue(result["ok"])
            self.assertEqual("acknowledged", result["order"]["state"])
            self.assertTrue(state.STATE["new_entries_blocked"])
            self.assertFalse(state.STATE["recovery_status"]["verified"])
            self.assertTrue(state.STATE["recovery_status"]["safeMode"])
            state.restore_runtime_from_checkpoint()
            self.assertEqual("KIS-ACK-1", state.STATE["orders"][0]["broker_order_id"])
            self.assertTrue(self.submit_with_passing_gate(intent)["duplicate"])
            router.return_value.place_order.assert_called_once()

    def test_recovery_drill_does_not_certify_missing_or_unresolved_dispatches(self):
        self.ledger.checkpoint_order_dispatch({
            "order_id": "lost", "idempotency_key": "pending", "broker_id": "kis",
            "state": "dispatch_pending", "queue_state": "reconcile_required",
        })
        with (patch.object(state, "snapshot", return_value={}),
              patch.object(state, "reconciliation_snapshot", return_value={"summary": {"status": "pass"}})):
            with closing(self.ledger.connect()) as lock, self._no_wait_sqlite():
                lock.execute("BEGIN EXCLUSIVE")
                blocked = state.run_recovery_drill()
            self.assertFalse(blocked["ok"])
            self.assertIsNone(blocked["snapshot"])
            self.assertTrue(blocked["recovery"]["safeMode"])
            unresolved = state.run_recovery_drill()
            self.assertFalse(unresolved["ok"])
            self.assertTrue(unresolved["recovery"]["safeMode"])
            self.assertFalse(unresolved["recovery"]["assurance"]["checks"]["brokerReconciled"])

    def test_drill_requires_a_terminal_dispatch_even_when_balances_match(self):
        # A broker receipt is not a fill. Neither an old row nor a completed
        # local queue proves that the broker stopped working the order.
        with (patch.object(state, "snapshot", return_value={}),
              patch.object(state, "reconciliation_snapshot", return_value={"summary": {"status": "pass"}})):
            for index, (status, queue) in enumerate((
                ("acknowledged", "submitted"), ("partially_filled", "submitted"),
                ("cancel_pending", "submitted"), (" UNKNOWN ", "completed"),
                ("filled", " RECONCILE_REQUIRED "),
            )):
                row = {
                    "order_id": f"order-{index}", "idempotency_key": f"key-{index}",
                    "broker_id": "kis", "broker_order_id": f"receipt-{index}", "dry_run": False,
                    "state": status, "queue_state": queue, "created_at": "2026-07-30 01:00:00",
                    "cancel_acknowledged_at": "2026-07-30T01:01:00+09:00" if status == "cancel_pending" else "",
                }
                with self.subTest(status=status), patch.object(
                    state, "PROGRAM_LEDGER", ProgramLedger(self.ledger_path.with_name(f"scenario-{index}.sqlite3"))
                ):
                    self.assertTrue(state.PROGRAM_LEDGER.checkpoint_order_dispatch(row)["created"])
                    result = state.run_recovery_drill()
                    self.assertFalse(result["ok"])
                    self.assertFalse(result["recovery"]["assurance"]["newEntriesAllowed"])
                    self.assertFalse(result["recovery"]["assurance"]["checks"]["brokerReconciled"])
                    self.assertTrue(state.STATE["new_entries_blocked"])
                    self.assertEqual("MONITOR", state.STATE["mode"])

    def test_drill_accepts_restored_settlement_and_ignores_simulated_orders(self):
        pending = {
            "order_id": "working", "idempotency_key": "pending", "broker_id": "kis",
            "broker_order_id": "receipt", "state": "acknowledged", "queue_state": "submitted",
            "dry_run": False, "created_at": "2026-07-30 01:00:00",
        }
        self.assertTrue(self.ledger.checkpoint_order_dispatch(pending)["created"])
        state.STATE["orders"] = [pending]
        state.RECOVERY_JOURNAL.save(state.recovery_state_payload(), reason="before-fill", idempotency_keys=["pending"])
        self.assertTrue(self.ledger.update_order_dispatch({
            **pending, "state": "filled", "queue_state": "completed", "updated_at": "2026-07-31 02:00:00",
        }))
        with (patch.object(state, "snapshot", return_value={}),
              patch.object(state, "reconciliation_snapshot", return_value={"summary": {"status": "pass"}})):
            state.restore_runtime_from_checkpoint()
            self.assertEqual("filled", state.STATE["orders"][0]["state"])
            simulated = dict(pending, order_id="simulated", idempotency_key="test", dry_run=True)
            state.STATE["orders"].append(simulated)
            self.assertTrue(state.run_recovery_drill()["ok"])
            simulated["dry_run"] = False
            self.assertFalse(state.run_recovery_drill()["ok"])

    def test_restart_plan_considers_supervisor_and_legacy_gap_counters_only_once(self):
        state.STATE.update(recovery_status={"verified": True}, orders=[], persisted_idempotency_keys=[])
        for runtime, count in [
            ({"engine": {"gapCount": 14}}, 14),
            ({"engine": {"gap_count": "2"}, "gapCount": 0}, 2),
            ({"engine": {"gapCount": 14}, "gap_count": 14}, 14),
            ({"engine": {"gapCount": 1}, "gap_count": 8}, 8),
            ({"gapCount": 700}, 100),
            ({"gapCount": "000000037"}, 37),
            ({"engine": {"gapCount": "9" * 5000}}, 100),
        ]:
            with self.subTest(runtime=runtime):
                plan = state.restart_recovery_plan_snapshot({}, runtime, {})
                self.assertFalse(plan["canResume"])
                self.assertTrue(plan["newEntriesBlocked"])
                self.assertEqual("MONITOR", plan["requiredMode"])
                self.assertEqual(["missing-bars"], plan["blockers"])
                self.assertEqual(count, len(plan["missingBarIds"]))
        for runtime in ({}, {"engine": {}}, {"engine": {"gapCount": 0}}, {"gap_count": "0"}):
            self.assertTrue(state.restart_recovery_plan_snapshot({}, runtime, {})["canResume"])

    def test_restart_plan_bad_gap_counter_requires_review(self):
        state.STATE.update(recovery_status={"verified": True}, orders=[], persisted_idempotency_keys=[])
        for value in (False, None, -1, "?", 0.5, {}, []):
            with self.subTest(value=value):
                runtime = {"gapCount": 0, "engine": {"gapCount": value}}
                plan = state.restart_recovery_plan_snapshot({}, runtime, {})
                self.assertFalse(plan["canResume"])
                self.assertEqual("MONITOR", plan["requiredMode"])
                self.assertEqual(["continuous-gap-count-unknown"], plan["missingBarIds"])

    def test_restart_plan_does_not_hide_unsettled_or_unidentified_orders(self):
        state.STATE["recovery_status"] = {"verified": True}
        state.STATE["orders"] = [
            {"order_id": "old", "state": "filled", "queue_state": "completed"},
            {"order_id": "partial", "state": "partially_filled", "queue_state": "partially_filled"},
            {"order_id": "working", "state": "accepted", "queue_state": "sent"},
            {"order_id": "settlement", "state": "filled", "queue_state": "reconcile_required"},
            {"state": "unknown"},
        ]
        plan = state.restart_recovery_plan_snapshot({}, {}, {})
        self.assertEqual("MONITOR", plan["requiredMode"])
        self.assertFalse(plan["canResume"])
        self.assertCountEqual(["partial", "working", "settlement", "missing-order-id"], plan["unknownOrderIds"])
        state.STATE["orders"] = state.STATE["orders"][:1]
        self.assertTrue(state.restart_recovery_plan_snapshot({}, {}, {})["canResume"])

    def test_recovery_drill_file_write_failure_returns_a_blocked_result(self):
        with (patch.object(state, "snapshot", return_value={}),
              patch.object(state.RECOVERY_JOURNAL, "save", side_effect=OSError("disk full"))):
            result = state.run_recovery_drill()
        self.assertFalse(result["ok"])
        self.assertFalse(result["recovery"]["verified"])
        self.assertTrue(result["recovery"]["safeMode"])
        self.assertTrue(state.STATE["new_entries_blocked"])

    def test_gate_evidence_is_append_only(self) -> None:
        order = {
            "order_id": "LIVE-ORDER-LEGACY-0001",
            "strategy_id": "strategy",
            "broker_id": "kis",
            "mode": "SMALL_LIVE",
            "dry_run": False,
            "state": "dispatch_pending",
            "created_at": "2026-07-31 00:00:00",
        }
        self.ledger.record_order_gate_event(order)
        self.ledger.record_order_gate_event(
            {**order, "state": "acknowledged"}
        )
        rows = self.ledger.order_gate_event_rows()
        self.assertEqual(2, len(rows))
        self.assertEqual(
            {"dispatch_pending", "acknowledged"},
            {row["state"] for row in rows},
        )
        self.assertEqual(2, len({row["event_id"] for row in rows}))

    def test_order_ids_keep_legacy_prefix_but_never_reuse_local_length(
        self,
    ) -> None:
        first = state.next_order_id("approved", False)
        state.STATE["orders"] = []
        second = state.next_order_id("approved", False)
        pattern = re.compile(r"^LIVE-ORDER-[0-9A-F]{32}$")
        self.assertRegex(first, pattern)
        self.assertRegex(second, pattern)
        self.assertNotEqual(first, second)

    def test_pending_dispatch_restores_without_recovery_checkpoint(
        self,
    ) -> None:
        pending = {
            "order_id": "LIVE-ORDER-LEGACY-0002",
            "idempotency_key": "persisted-pending-key",
            "broker_id": "kis",
            "broker_order_id": "-",
            "state": "dispatch_pending",
            "queue_state": "reconcile_required",
            "created_at": "2026-07-31 00:00:00",
            "updated_at": "2026-07-31 00:00:00",
        }
        self.ledger.checkpoint_order_dispatch(pending)
        restored = state.restore_runtime_from_checkpoint()
        self.assertTrue(restored["safeMode"])
        self.assertEqual("MONITOR", state.STATE["mode"])
        self.assertEqual(
            "LIVE-ORDER-LEGACY-0002",
            state.STATE["orders"][0]["order_id"],
        )
        self.assertIn(
            "persisted-pending-key",
            state.STATE["persisted_idempotency_keys"],
        )

    def test_non_finite_futures_soak_duration_is_fail_closed(self) -> None:
        scope = {
            field: f"value-{field}"
            for field in state.CANARY_SCOPE_FIELDS
        }
        base = {
            "runId": "non-finite",
            "status": "STOPPED",
            "verdict": "PASS",
            "durationSeconds": 18_000,
            "targetDurationSeconds": 18_000,
            "endedAt": datetime.now(timezone.utc).isoformat(),
            "metadata": {
                "profiles": ["crypto"],
                "strategyScopes": [dict(scope)],
            },
        }
        for field, value, blocker in (
            ("durationSeconds", float("nan"), "soak-duration-invalid"),
            ("durationSeconds", float("inf"), "soak-duration-invalid"),
            (
                "targetDurationSeconds",
                float("nan"),
                "soak-target-duration-invalid",
            ),
            (
                "targetDurationSeconds",
                float("inf"),
                "soak-target-duration-invalid",
            ),
        ):
            with self.subTest(field=field, value=value):
                assessment = state._accepted_futures_soak_report(
                    {**base, field: value},
                    scope,
                )
                self.assertFalse(assessment["accepted"])
                self.assertIn(blocker, assessment["blockers"])


if __name__ == "__main__":
    unittest.main()
