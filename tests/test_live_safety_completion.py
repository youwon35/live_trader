from __future__ import annotations

from live_trader.status_observation import completed_broker_poll_observations

import copy
import os
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from live_trader import env_settings, state
from live_trader.emergency_stop import engage_emergency_stop, _reset_emergency_stop_sticky_for_tests
from live_trader.operational_governance import OperationalGovernanceStore
from live_trader.order_management import OrderIntent


class LiveSafetyCompletionTests(unittest.TestCase):
    def setUp(self) -> None:
        _reset_emergency_stop_sticky_for_tests()
        self.original_state = copy.deepcopy(state.STATE)
        self.original_emergency_recovery = (
            state.DURABLE_EMERGENCY_RECOVERY_REVISION,
            copy.deepcopy(state.DURABLE_EMERGENCY_RECOVERY_OUTCOME),
            state.DURABLE_EMERGENCY_RECOVERY_ATTEMPT_REVISION,
            state.DURABLE_EMERGENCY_RECOVERY_LAST_ATTEMPT_MONOTONIC,
            state.DURABLE_EMERGENCY_RECOVERY_EVIDENCE_REVISION,
        )
        state.DURABLE_EMERGENCY_RECOVERY_REVISION = ""
        state.DURABLE_EMERGENCY_RECOVERY_OUTCOME = {}
        state.DURABLE_EMERGENCY_RECOVERY_ATTEMPT_REVISION = ""
        state.DURABLE_EMERGENCY_RECOVERY_LAST_ATTEMPT_MONOTONIC = 0.0
        state.DURABLE_EMERGENCY_RECOVERY_EVIDENCE_REVISION = ""
        self.emergency_temp_dir = tempfile.TemporaryDirectory()
        self.previous_emergency_stop_path = os.environ.get(
            "LIVE_TRADER_EMERGENCY_STOP_PATH"
        )
        os.environ["LIVE_TRADER_EMERGENCY_STOP_PATH"] = str(
            Path(self.emergency_temp_dir.name) / "emergency-stop.json"
        )

    def tearDown(self) -> None:
        _reset_emergency_stop_sticky_for_tests()
        state.STATE.clear()
        state.STATE.update(copy.deepcopy(self.original_state))
        (
            state.DURABLE_EMERGENCY_RECOVERY_REVISION,
            state.DURABLE_EMERGENCY_RECOVERY_OUTCOME,
            state.DURABLE_EMERGENCY_RECOVERY_ATTEMPT_REVISION,
            state.DURABLE_EMERGENCY_RECOVERY_LAST_ATTEMPT_MONOTONIC,
            state.DURABLE_EMERGENCY_RECOVERY_EVIDENCE_REVISION,
        ) = self.original_emergency_recovery
        if self.previous_emergency_stop_path is None:
            os.environ.pop("LIVE_TRADER_EMERGENCY_STOP_PATH", None)
        else:
            os.environ["LIVE_TRADER_EMERGENCY_STOP_PATH"] = (
                self.previous_emergency_stop_path
            )
        self.emergency_temp_dir.cleanup()

    @staticmethod
    def _intent(*, risk_reducing: bool = False) -> OrderIntent:
        return OrderIntent(
            strategy_id="strategy-1",
            asset="CRYPTO",
            symbol="BTCUSDT",
            side="SELL" if risk_reducing else "BUY",
            quantity=0.001,
            reference_price=60_000,
            mode="SMALL_LIVE",
            reason="unit",
            metadata={
                "broker_id": "binance",
                "risk_reducing": risk_reducing,
                "confirmed_bar_end": datetime.now().astimezone().isoformat(),
            },
        )

    def test_watchdog_incident_opens_and_resolves_with_health(self) -> None:
        critical = {
            "status": "fail",
            "status_label": "차단",
            "checks": [],
            "critical_count": 1,
            "warning_count": 0,
            "next_actions": ["시장 데이터 신선도"],
        }
        healthy = {
            "status": "pass",
            "status_label": "정상",
            "checks": [],
            "critical_count": 0,
            "warning_count": 0,
            "next_actions": ["Watchdog 정상"],
        }
        incident = Mock()
        with patch.object(state, "broker_readiness", return_value=[]), patch.object(
            state, "reconciliation_snapshot", return_value={"summary": {}}
        ), patch.object(state, "order_queue_summary", return_value={}), patch.object(
            state, "watchdog_snapshot", side_effect=[critical, critical]
        ), patch.object(state, "apply_watchdog_fail_closed", return_value=False), patch.object(
            state, "append_audit"
        ), patch.object(state, "sync_operational_incident", incident):
            state.run_watchdog(include_snapshot=False)

        self.assertTrue(incident.call_args.kwargs["active"])
        self.assertEqual("WATCHDOG_CRITICAL", incident.call_args.kwargs["code"])

        incident.reset_mock()
        with patch.object(state, "broker_readiness", return_value=[]), patch.object(
            state, "reconciliation_snapshot", return_value={"summary": {}}
        ), patch.object(state, "order_queue_summary", return_value={}), patch.object(
            state, "watchdog_snapshot", side_effect=[healthy, healthy]
        ), patch.object(state, "apply_watchdog_fail_closed", return_value=False), patch.object(
            state, "append_audit"
        ), patch.object(state, "sync_operational_incident", incident):
            state.run_watchdog(include_snapshot=False)

        self.assertFalse(incident.call_args.kwargs["active"])

    def test_watchdog_is_api_independent_emergency_recovery_safe_point(self) -> None:
        healthy = {
            "status": "pass",
            "status_label": "정상",
            "checks": [],
            "critical_count": 0,
            "warning_count": 0,
            "next_actions": [],
        }
        recovery = Mock(
            side_effect=[
                {"ok": False, "reason": "retry-backoff"},
                {"ok": True, "recovered": True},
            ]
        )
        with (
            patch.object(
                state, "recover_durable_emergency_stop", recovery
            ),
            patch.object(state, "broker_readiness", return_value=[]),
            patch.object(
                state,
                "reconciliation_snapshot",
                return_value={"summary": {}},
            ),
            patch.object(state, "order_queue_summary", return_value={}),
            patch.object(state, "watchdog_snapshot", return_value=healthy),
            patch.object(state, "apply_watchdog_fail_closed", return_value=False),
            patch.object(state, "sync_operational_incident"),
            patch.object(state, "append_audit"),
        ):
            first = state.run_watchdog(include_snapshot=False)
            second = state.run_watchdog(include_snapshot=False)

        self.assertEqual(2, recovery.call_count)
        self.assertFalse(first["emergency_stop_recovery"]["ok"])
        self.assertTrue(second["emergency_stop_recovery"]["ok"])

    def test_recovery_poll_distinguishes_equal_counts_and_rejects_partial_data(self):
        data = {
            "errors": [{"broker_id": "a", "detail": "offline"}],
            "accounts": [], "positions": [], "account_review_scopes": {},
            "successful_account_brokers": [], "successful_position_brokers": [],
            "position_observations": {}, "account_observations": {},
        }
        report = {
            "summary": {"mismatch_count": 0, "api_required_count": 1},
            "positions": [], "accounts": [{"currency": "KRW"}],
        }
        truth = {"lines": [], "newEntriesBlocked": True}
        failure = state._empty_recovery_failure
        key = failure("r1", data, report, truth)
        self.assertIsNotNone(key)
        self.assertIsNone(failure("", data, report, truth))
        self.assertEqual(key, failure("r1", dict(data, fetched_at="later"), report, truth))
        self.assertNotEqual(key, failure("r2", data, report, truth))
        self.assertNotEqual(key, failure("r1", data, dict(report, accounts=[{"currency": "USD"}]), truth))
        self.assertNotEqual(key, failure("r1", dict(data, errors=[{"broker_id": "b"}]), report, truth))
        for field in ("accounts", "positions", "successful_account_brokers", "successful_position_brokers"):
            self.assertIsNone(failure("r1", {**data, field: ["a"]}, report, truth))
        self.assertIsNone(failure("r1", data, dict(report, positions=[{"quantity": 1}]), truth))
        self.assertIsNone(failure("r1", data, report, dict(truth, lines=["trade"])))

    def test_reconciliation_incident_tracks_block_and_recovery(self) -> None:
        blocked_summary = {
            "status": "fail",
            "status_label": "차단",
            "api_required_count": 0,
            "capability_gap_count": 0,
            "mismatch_count": 1,
        }
        broker_data = {"errors": [], "accounts": [], "positions": []}
        incident = Mock()
        with patch.object(state, "refresh_broker_reconciliation", return_value=broker_data), patch.object(
            state, "reconciliation_snapshot", return_value={"summary": blocked_summary}
        ), patch.object(
            state,
            "broker_position_truth_snapshot",
            return_value={"newEntriesBlocked": True},
        ), patch.object(state, "automatic_live_promotion_sweep", return_value=[]), patch.object(
            state, "append_audit"
        ), patch.object(state, "sync_operational_incident", incident):
            state.run_reconciliation(include_snapshot=False)

        self.assertTrue(incident.call_args.kwargs["active"])
        self.assertEqual("CRITICAL", incident.call_args.kwargs["severity"])

        recovered_summary = {
            **blocked_summary,
            "status": "pass",
            "status_label": "정상",
            "mismatch_count": 0,
        }
        incident.reset_mock()
        with patch.object(state, "refresh_broker_reconciliation", return_value=broker_data), patch.object(
            state, "reconciliation_snapshot", return_value={"summary": recovered_summary}
        ), patch.object(
            state,
            "broker_position_truth_snapshot",
            return_value={"newEntriesBlocked": False},
        ), patch.object(state, "automatic_live_promotion_sweep", return_value=[]), patch.object(
            state, "append_audit"
        ), patch.object(state, "sync_operational_incident", incident):
            state.run_reconciliation(include_snapshot=False)

        self.assertFalse(incident.call_args.kwargs["active"])

    @patch.dict(os.environ, {"KIS_APP_KEY":"fixture-key", "KIS_APP_SECRET":"fixture-secret",
        "KIS_ACCOUNT_NO":"12345678", "KIS_ACCOUNT_PRODUCT_CODE":"01",
        "KIS_BASE_URL":"https://openapi.koreainvestment.com:9443"})
    def test_kill_switch_cancels_known_working_orders_without_flattening(self) -> None:
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["new_entries_blocked"] = False
        state.STATE["automation"]["crypto"].update(
            {"enabled": True, "mode": "SMALL_LIVE"}
        )
        state.STATE["orders"] = [
            {
                "order_id": "known-working",
                "state": "acknowledged",
                "queue_state": "submitted",
                "broker_order_id": "broker-1",
                "dry_run": False,
            },
            {
                "order_id": "ambiguous-working",
                "state": "unknown",
                "queue_state": "reconcile_required",
                "broker_order_id": "",
                "dry_run": False,
            },
            {
                "order_id": "already-filled",
                "state": "filled",
                "queue_state": "filled",
                "broker_order_id": "broker-2",
                "dry_run": False,
            },
        ]
        state.STATE["active_runtime_session_ids"] = {"crypto": "session-1"}
        state.record_complete_kis_order_truth(
            {
                "complete": True,
                "pagination_complete": True,
                "orders": [],
                "absence_is_authoritative": True,
            }
        )

        class FakeGovernance:
            lifecycle = "RUNNING"

            def __init__(self) -> None:
                self.transitions: list[str] = []

            def get_runtime_session(self, _session_id: str) -> SimpleNamespace:
                return SimpleNamespace(session_id="session-1", lifecycle=self.lifecycle)

            def transition_runtime_session(self, _session_id: str, lifecycle: str, **_kwargs: object) -> SimpleNamespace:
                self.lifecycle = lifecycle
                self.transitions.append(lifecycle)
                return SimpleNamespace(session_id="session-1", lifecycle=lifecycle)

        governance = FakeGovernance()
        controller = Mock()
        controller.transition_running.return_value = {"ok": True, "results": {"crypto": {}}}
        cancel = Mock(return_value={"ok": True, "reason": "order canceled"})
        with patch.object(state, "LIVE_CONTINUOUS_CONTROLLER", controller), patch.object(
            state, "OPERATIONAL_GOVERNANCE", governance
        ), patch.object(
            state,
            "refresh_kis_order_truth_for_kill_switch",
            return_value={
                "ok": True,
                "truth": state.kis_order_truth_snapshot(),
            },
        ), patch.object(state, "cancel_order", cancel), patch.object(
            state, "append_audit"
        ), patch.object(state, "sync_operational_incident"), patch.object(
            state, "run_reconciliation", return_value={"ok": True}
        ), patch.object(
            state, "snapshot", return_value={}
        ):
            result = state.set_flag("kill_switch", True)

        self.assertTrue(result["ok"])
        self.assertTrue(state.STATE["kill_switch"])
        self.assertTrue(state.STATE["kill_switch_rearm_required"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertEqual("MONITOR", state.STATE["mode"])
        cancel.assert_called_once_with("known-working")
        action = result["kill_switch_action"]
        self.assertFalse(action["flatten_requested"])
        self.assertEqual(1, action["cancellation"]["unresolved_count"])
        self.assertEqual(["DRAINING", "STOPPING", "STOPPED"], governance.transitions)
        self.assertNotIn("crypto", state.STATE["active_runtime_session_ids"])

    def test_api_kill_refresh_failure_never_posts_kis_cancel(self) -> None:
        today = datetime.now().strftime("%Y%m%d")
        order = {
            "order_id": "kis-kill-refresh-failed",
            "state": "acknowledged",
            "queue_state": "submitted",
            "dry_run": False,
            "broker_id": "kis",
            "broker_order_id": "700099",
            "broker_order_key": f"{today}:001:700099",
            "order_date": today,
            "organization_no": "001",
            "symbol": "005930",
            "asset": "KR_STOCK",
            "qty": 1,
        }
        stale_truth = {
            "complete": True,
            "fresh": False,
            "absenceIsAuthoritative": True,
            "lastError": "timeout",
            "ambiguousBrokerOrderIds": [],
            "workingOrders": [dict(order)],
        }
        state.STATE["orders"] = [order]
        controller = Mock()
        controller.transition_running.return_value = {
            "ok": True,
            "results": {},
        }
        router = Mock()
        with (
            patch.object(state, "LIVE_CONTINUOUS_CONTROLLER", controller),
            patch.object(
                state,
                "refresh_kis_order_truth_for_kill_switch",
                return_value={"ok": False, "truth": stale_truth},
            ) as truth_refresh,
            patch.object(state, "LiveBrokerRouter", return_value=router),
            patch.object(
                state,
                "stop_operational_runtime_sessions_for_kill",
                return_value=[],
            ),
            patch.object(state, "append_audit"),
            patch.object(state, "sync_operational_incident"),
            patch.object(state, "run_reconciliation", return_value={"ok": True}),
            patch.object(state, "snapshot", return_value={}),
        ):
            result = state.set_flag("kill_switch", True)

        self.assertTrue(result["ok"])
        truth_refresh.assert_called_once_with()
        router.cancel_order.assert_not_called()
        cancellation = result["kill_switch_action"]["cancellation"]
        self.assertFalse(cancellation["cleanup_complete"])
        self.assertFalse(cancellation["kis_order_truth_authoritative"])
        self.assertGreaterEqual(cancellation["unresolved_count"], 1)

    def test_api_kill_success_recovers_generation_exactly_once(self) -> None:
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["new_entries_blocked"] = False
        truth = {
            "complete": True,
            "fresh": True,
            "absenceIsAuthoritative": True,
            "lastError": "",
            "workingOrders": [],
            "ambiguousBrokerOrderIds": [],
        }
        cancellation = {
            "working_count": 0,
            "cancel_requested_count": 0,
            "failed_count": 0,
            "unresolved_count": 0,
            "cleanup_complete": True,
            "flatten_requested": False,
            "results": [],
        }
        controller = Mock()
        controller.transition_running.return_value = {
            "ok": True,
            "results": {},
        }
        cleanup_lock_observations: list[tuple[bool, bool, bool]] = []
        cleanup_call_order: list[str] = []

        def global_cleanup(_reason: str) -> dict[str, object]:
            cleanup_call_order.append("global")
            return {"ok": True, "entryAuthorityRevoked": True}

        def functional_cleanup() -> dict[str, object]:
            cleanup_call_order.append("broker")
            cleanup_lock_observations.append(
                (
                    bool(state.SAFETY_CONFIRMATION_MUTATION_LOCK._is_owned()),
                    state.UPBIT_ORDER_AUTHORITY_MUTATION_LOCK.owned_by_current_thread(),
                    bool(state.RUNTIME_CONTROL_LOCK._is_owned()),
                )
            )
            return {"ok": True, "state": "NO_ACTIVE_FUNCTIONAL_SESSION"}

        with (
            patch.object(state, "LIVE_CONTINUOUS_CONTROLLER", controller),
            patch.object(
                state,
                "refresh_kis_order_truth_for_kill_switch",
                return_value={"ok": True, "truth": truth},
            ) as truth_refresh,
            patch.object(
                state,
                "cancel_working_orders_for_kill_switch",
                return_value=cancellation,
            ) as cancel,
            patch.object(
                state,
                "stop_operational_runtime_sessions_for_kill",
                return_value=[],
            ) as stop_sessions,
            patch.object(
                state,
                "_run_reconciliation_without_public_fence",
                return_value={"ok": True},
            ) as reconcile,
            patch.object(
                state,
                "_revoke_crypto_first_live_entry_before_cleanup",
                side_effect=global_cleanup,
            ) as global_revoke,
            patch.object(state, "append_audit"),
            patch.object(state, "queue_live_audit_telegram"),
            patch.object(state, "sync_operational_incident"),
            patch.object(state, "snapshot", return_value={}),
            patch.object(
                state,
                "_upbit_functional_emergency_cleanup_after_latch",
                side_effect=functional_cleanup,
            ) as upbit_cleanup,
            patch.object(
                state,
                "_binance_spot_functional_emergency_cleanup_after_latch",
                side_effect=functional_cleanup,
            ) as binance_cleanup,
        ):
            first = state.set_flag("kill_switch", True)
            second = state.recover_durable_emergency_stop()

        self.assertTrue(first["ok"])
        self.assertTrue(first["kill_switch_action"]["ok"])
        self.assertTrue(first["kill_switch_action"]["recovered"])
        self.assertFalse(second["recovered"])
        self.assertEqual(
            "emergency-stop-generation-already-recovered", second["reason"]
        )
        truth_refresh.assert_called_once_with()
        cancel.assert_called_once_with(kis_truth=truth)
        stop_sessions.assert_called_once()
        reconcile.assert_called_once_with(
            refresh_brokers=True,
            include_snapshot=False,
        )
        global_revoke.assert_called_once_with("durable-emergency-stop")
        upbit_cleanup.assert_called_once_with()
        binance_cleanup.assert_called_once_with()
        self.assertEqual(["global", "broker", "broker"], cleanup_call_order)
        self.assertEqual([(False, False, False), (False, False, False)], cleanup_lock_observations)

    def test_api_recovery_applies_native_kill_cancel_reconcile_and_telegram_evidence(self) -> None:
        self.assertTrue(
            engage_emergency_stop(
                "api was unavailable",
                source="pywebview-native-bridge",
            )["ok"]
        )
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["kill_switch"] = False
        state.STATE["new_entries_blocked"] = False
        controller = Mock()
        controller.transition_running.return_value = {
            "ok": True,
            "results": {"stock": {}},
        }
        cancellation = {
            "working_count": 2,
            "cancel_requested_count": 1,
            "failed_count": 0,
            "unresolved_count": 1,
            "cleanup_complete": False,
            "flatten_requested": False,
            "results": [],
        }
        reconciliation = {"ok": True, "reason": "reconciled"}
        telegram = Mock(return_value=True)
        with (
            patch.object(state, "LIVE_CONTINUOUS_CONTROLLER", controller),
            patch.object(
                state,
                "refresh_kis_order_truth_for_kill_switch",
                return_value={"ok": True, "truth": {}},
            ) as truth_refresh,
            patch.object(
                state,
                "cancel_working_orders_for_kill_switch",
                return_value=cancellation,
            ) as cancel,
            patch.object(
                state,
                "stop_operational_runtime_sessions_for_kill",
                return_value=[],
            ),
            patch.object(
                state,
                "_run_reconciliation_without_public_fence",
                return_value=reconciliation,
            ) as reconcile,
            patch.object(state, "persist_audit_event"),
            patch.object(state, "queue_live_audit_telegram", telegram),
            patch.object(state, "sync_operational_incident"),
        ):
            result = state.recover_durable_emergency_stop()

        self.assertTrue(result["recovered"])
        self.assertFalse(result["ok"])
        self.assertTrue(state.STATE["kill_switch"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertFalse(result["flatten_requested"])
        cancel.assert_called_once_with(kis_truth={})
        truth_refresh.assert_called_once_with()
        reconcile.assert_called_once_with(
            refresh_brokers=True,
            include_snapshot=False,
        )
        telegram.assert_called_once()
        self.assertEqual("Kill Switch", telegram.call_args.args[1])

    def test_failed_native_kill_cleanup_retries_then_deduplicates_success(self) -> None:
        self.assertTrue(engage_emergency_stop("native kill")["ok"])
        controller = Mock()
        controller.transition_running.return_value = {"ok": True, "results": {}}
        incomplete = {
            "working_count": 1,
            "unresolved_count": 1,
            "cleanup_complete": False,
        }
        complete = {
            "working_count": 0,
            "unresolved_count": 0,
            "cleanup_complete": True,
        }
        audit = Mock()
        incident = Mock()
        with (
            patch.object(state, "LIVE_CONTINUOUS_CONTROLLER", controller),
            patch.object(
                state,
                "refresh_kis_order_truth_for_kill_switch",
                return_value={"ok": True},
            ) as truth,
            patch.object(
                state,
                "cancel_working_orders_for_kill_switch",
                side_effect=[incomplete, complete],
            ) as cancel,
            patch.object(
                state,
                "stop_operational_runtime_sessions_for_kill",
                return_value=[],
            ),
            patch.object(
                state,
                "_run_reconciliation_without_public_fence",
                return_value={"ok": True},
            ) as reconcile,
            patch.object(
                state,
                "_revoke_crypto_first_live_entry_before_cleanup",
                return_value={"ok": True, "entryAuthorityRevoked": True},
            ) as global_revoke,
            patch.object(state, "append_audit", audit),
            patch.object(state, "sync_operational_incident", incident),
            patch.object(
                state,
                "DURABLE_EMERGENCY_RECOVERY_RETRY_SECONDS",
                0.0,
            ),
        ):
            first = state.recover_durable_emergency_stop()
            second = state.recover_durable_emergency_stop()
            third = state.recover_durable_emergency_stop()

        self.assertFalse(first["ok"])
        self.assertTrue(second["ok"])
        self.assertFalse(third["recovered"])
        self.assertEqual(
            "emergency-stop-generation-already-recovered", third["reason"]
        )
        self.assertEqual(2, truth.call_count)
        self.assertEqual(2, cancel.call_count)
        self.assertEqual(2, reconcile.call_count)
        self.assertEqual(2, global_revoke.call_count)
        self.assertEqual(2, audit.call_count)
        self.assertEqual(2, incident.call_count)
        self.assertIn("미완료", str(audit.call_args_list[0]))
        self.assertIn("완료", str(audit.call_args_list[1]))

    @patch.dict(os.environ, {"KIS_APP_KEY":"fixture-key", "KIS_APP_SECRET":"fixture-secret",
        "KIS_ACCOUNT_NO":"12345678", "KIS_ACCOUNT_PRODUCT_CODE":"01",
        "KIS_BASE_URL":"https://openapi.koreainvestment.com:9443"})
    def test_unmatched_official_kis_working_order_keeps_kill_cleanup_incomplete(self) -> None:
        state.STATE["orders"] = []
        state.record_complete_kis_order_truth(
            {
                "complete": True,
                "pagination_complete": True,
                "orders": [
                    {
                        "broker_order_id": "KIS-OFFICIAL-UNMATCHED-P0",
                        "broker_order_key": (
                            "20260809:001:KIS-OFFICIAL-UNMATCHED-P0"
                        ),
                        "order_date": "20260809",
                        "organization_no": "001",
                        "state": "accepted",
                        "remaining_quantity": 1.0,
                    }
                ],
                "absence_is_authoritative": True,
            }
        )

        with patch.object(
            state.PROGRAM_LEDGER,
            "order_dispatch_rows",
            return_value=[],
        ), patch.object(state, "append_audit"), patch.object(
            state,
            "sync_operational_incident",
        ):
            result = state.cancel_working_orders_for_kill_switch()

        self.assertFalse(result["cleanup_complete"])
        self.assertTrue(result["kis_order_truth_authoritative"])
        self.assertEqual(1, result["working_count"])
        self.assertEqual(1, result["unresolved_count"])
        self.assertEqual(1, result["kis_unmatched_working_count"])
        unresolved = result["results"][0]
        self.assertEqual("reconciliation_required", unresolved["status"])
        self.assertEqual("kis-official-order-truth", unresolved["source"])

    def test_kill_cleanup_never_cancels_ambiguous_kis_odno(self) -> None:
        state.STATE["orders"] = [
            {
                "order_id": "local-old-order",
                "broker_id": "kis",
                "broker_order_id": "700003",
                "broker_order_key": "20260801:001:700003",
                "order_date": "20260801",
                "organization_no": "001",
                "state": "acknowledged",
                "queue_state": "submitted",
                "dry_run": False,
            }
        ]
        truth = {
            "complete": True,
            "fresh": True,
            "absenceIsAuthoritative": True,
            "ambiguousBrokerOrderIds": ["700003"],
            "workingOrders": [],
            "workingOrderCount": 0,
            "unmatchedWorkingOrderCount": 0,
        }
        with (
            patch.object(state, "kis_order_truth_snapshot", return_value=truth),
            patch.object(state, "cancel_order") as cancel,
            patch.object(state, "append_audit"),
        ):
            result = state.cancel_working_orders_for_kill_switch()

        cancel.assert_not_called()
        self.assertFalse(result["cleanup_complete"])
        self.assertEqual(1, result["unresolved_count"])
        self.assertEqual(
            "reconciliation_required", result["results"][0]["status"]
        )

    def test_dispatch_rechecks_kill_real_route_and_risk_increase(self) -> None:
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["dry_run"] = False
        state.STATE["operator_confirmed"] = True
        state.STATE["kill_switch"] = False
        state.STATE["new_entries_blocked"] = True
        state.STATE["broker_reconciliation"] = {
            "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "successful_position_brokers": ["binance"],
            "errors": [],
            "positions": [
                {
                    "broker_id": "binance",
                    "symbol": "BTCUSDT",
                    "broker_qty": 0.01,
                }
            ],
        }
        # Isolate the existing kill/reduce-only contract from the separately
        # tested exact-runtime and native-currency prerequisites.
        with patch.object(state, "real_orders_enabled", return_value=True), patch.object(
            state, "durable_control_halt_active", return_value=False
        ), patch.object(state, "runtime_market_integrity_dispatch_allowed", return_value=(True, "")), patch.object(
            state, "absolute_currency_limits_for_intent", return_value={"status":"READY"}
        ):
            allowed, reason = state.live_broker_dispatch_allowed(
                self._intent(), dry_run=False
            )
            reduce_allowed, _ = state.live_broker_dispatch_allowed(
                self._intent(risk_reducing=True), dry_run=False
            )
            state.STATE["kill_switch"] = True
            killed, kill_reason = state.live_broker_dispatch_allowed(
                self._intent(risk_reducing=True), dry_run=False
            )

        self.assertFalse(allowed)
        self.assertEqual("risk-increasing-order-blocked", reason)
        self.assertTrue(reduce_allowed)
        self.assertFalse(killed)
        self.assertEqual("kill-switch-broker-dispatch-forbidden", kill_reason)

    def test_market_freshness_uses_actual_closed_bar_not_heartbeat(self) -> None:
        now = datetime(2026, 8, 1, 12, 0, 0, tzinfo=timezone.utc)
        stale_end = (now - timedelta(days=10)).isoformat()
        continuous = {
            "profiles": {
                "crypto": {
                    "running": True,
                    "phase": "RUNNING",
                    "lastHeartbeat": now.isoformat(),
                    "lastDataAt": now.isoformat(),
                    "engine": {
                        "latestBars": {
                            "strategy-1": {
                                "endTime": stale_end,
                                "receivedTime": now.isoformat(),
                                "timeframe": "1h",
                            }
                        }
                    },
                }
            }
        }
        result = state.market_data_freshness_snapshot(
            continuous, now=now, stale_limit=90
        )

        self.assertTrue(result["available"])
        self.assertFalse(result["fresh"])
        self.assertEqual("closed-bar-end-time", result["source"])
        self.assertGreater(result["age_seconds"], result["allowed_age_seconds"])

    def test_market_freshness_does_not_replace_a_bad_bar_with_a_new_receipt(self) -> None:
        now = datetime(2026, 12, 16, 9, 5, tzinfo=timezone.utc)
        stamp = now.isoformat()
        future = (now + timedelta(microseconds=1)).isoformat()
        profile = {"running": True, "phase": "RUNNING", "lastDataAt": stamp}
        for bars in (
            {"a": {"endTime": future}},
            {"a": {"endTime": now.replace(tzinfo=None).isoformat()}},
            {"a": {"endTime": "invalid"}},
            {"a": {"endTime": "", "eventTime": stamp}},
            {"a": None},
            {"a": {"endTime": stamp}, "b": {}, "c": {"endTime": future}},
            ["damaged"],
        ):
            with self.subTest(bars=bars):
                profile["engine"] = {"latestBars": bars}
                result = state.market_data_freshness_snapshot({"profiles": {"test": profile}}, now=now)
                self.assertFalse(result["fresh"])
                self.assertFalse(result["available"])
                self.assertEqual(["test"], result["missing_profiles"])
                self.assertNotEqual("feed-received-time", result["source"])

    def test_market_freshness_accepts_first_receipt_and_legacy_bar_only_when_due(self) -> None:
        now = datetime(2026, 12, 16, 9, 5, tzinfo=timezone(timedelta(hours=9)))
        profile = {"running": True, "phase": "DEGRADED", "engine": {"latestBars": {}}}
        runtime = {"profiles": {"test": profile}}
        profile["lastDataAt"] = (now + timedelta(minutes=10)).isoformat()
        self.assertFalse(state.market_data_freshness_snapshot(runtime, now=now)["fresh"])
        profile["lastDataAt"] = "2026-12-16T00:05:00Z"
        result = state.market_data_freshness_snapshot(runtime, now=now)
        self.assertTrue(result["fresh"])
        self.assertEqual("feed-received-time", result["source"])
        profile["engine"]["latestBars"]["a"] = {"eventTime": now.isoformat()}
        self.assertTrue(state.market_data_freshness_snapshot(runtime, now=now)["fresh"])

    def test_market_freshness_rejects_a_future_verified_runner_event(self) -> None:
        now = datetime(2026, 12, 16, 9, 5, tzinfo=timezone.utc)
        runner = {"last_market_verified": True, "last_market_event_at": (now + timedelta(minutes=10)).isoformat()}
        with patch.dict(state.STATE, {"strategy_runner": runner}):
            self.assertFalse(state.market_data_freshness_snapshot({}, now=now)["fresh"])
            runner["last_market_event_at"] = now.isoformat()
            self.assertTrue(state.market_data_freshness_snapshot({}, now=now)["fresh"])

    def test_live_intent_requires_a_valid_confirmed_market_clock(self) -> None:
        now = datetime.now(timezone.utc)
        future = (now + timedelta(minutes=10)).isoformat()
        for metadata in (
            {"confirmed_bar_end": future},
            {"confirmed_bar_end": now.replace(tzinfo=None).isoformat()},
            {"market_event_time": future, "market_data_verified": True},
            {"price_time": future, "fresh_quote_verified": True},
        ):
            with self.subTest(metadata=metadata):
                self.assertEqual(16, state.intent_market_data_age_seconds(metadata, required=True, maximum_age_seconds=15))
        self.assertEqual(90, state.intent_market_data_age_seconds(
            {"confirmed_bar_end": now.isoformat(), "market_data_latency_seconds": 90}, required=True
        ))

    def test_live_intent_without_confirmed_market_time_fails_closed(self) -> None:
        self.assertEqual(
            121,
            state.intent_market_data_age_seconds({}, required=True),
        )
        current = datetime.now().astimezone().isoformat()
        self.assertLessEqual(
            state.intent_market_data_age_seconds(
                {"confirmed_bar_end": current}, required=True
            ),
            1,
        )

    def test_environment_change_invalidates_preflight_without_logging_values(self) -> None:
        state.STATE["mode"] = "SMALL_LIVE"
        state.STATE["new_entries_blocked"] = False
        state.STATE["config_revision"] = 7
        state.STATE["latest_preflight_snapshot_id"] = "preflight-old"
        before = {
            "fields": [
                {"key": "BINANCE_API_SECRET", "value": "", "configured": True},
                {"key": "LIVE_TRADER_ENABLE_REAL_ORDERS", "value": "false", "configured": True},
            ]
        }
        after = {
            "fields": [
                {"key": "BINANCE_API_SECRET", "value": "", "configured": True},
                {"key": "LIVE_TRADER_ENABLE_REAL_ORDERS", "value": "false", "configured": True},
            ]
        }
        audit = Mock()
        with patch.object(env_settings, "env_settings_snapshot", return_value=before), patch.object(
            env_settings, "save_env_settings", return_value=after
        ), patch.object(state, "append_audit", audit), patch.object(
            state, "snapshot", return_value={}
        ):
            result = state.save_environment_settings(
                {
                    "BINANCE_API_SECRET": "never-log-this-secret",
                }
            )

        self.assertEqual(8, state.STATE["config_revision"])
        self.assertEqual("", state.STATE["latest_preflight_snapshot_id"])
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertCountEqual(
            ["BINANCE_API_SECRET"],
            result["changed_keys"],
        )
        audit_text = " ".join(str(item) for item in audit.call_args.args)
        self.assertNotIn("never-log-this-secret", audit_text)

    def test_identity_rotation_forces_real_orders_off_and_rearms_controls(self) -> None:
        state.STATE["new_entries_blocked"] = False
        state.STATE["manual_new_entries_blocked"] = False
        state.STATE["dry_run"] = False
        state.STATE["operator_confirmed"] = True
        before = {
            "fields": [
                {
                    "key": "KIS_APP_KEY",
                    "kind": "secret",
                    "value": "",
                    "configured": True,
                },
                {
                    "key": "LIVE_TRADER_ENABLE_REAL_ORDERS",
                    "kind": "bool",
                    "value": "true",
                    "configured": True,
                },
            ]
        }
        after = {
            "fields": [
                *before["fields"][:1],
                {
                    "key": "LIVE_TRADER_ENABLE_REAL_ORDERS",
                    "kind": "bool",
                    "value": "false",
                    "configured": True,
                },
            ]
        }
        with (
            patch.object(state, "real_orders_enabled", return_value=True),
            patch.object(
                env_settings,
                "env_settings_snapshot",
                side_effect=[before, after],
            ),
            patch.object(
                env_settings, "save_env_settings", return_value=after
            ) as save,
            patch.object(state, "disarm_real_orders_for_process_start") as disarm,
            patch.object(state, "append_audit"),
            patch.object(state, "snapshot", return_value={}),
        ):
            result = state.save_environment_settings(
                {
                    "KIS_APP_KEY": "rotated-secret",
                },
                confirmed=True,
            )

        self.assertTrue(result["ok"])
        self.assertTrue(result["real_orders_forced_disabled"])
        disarm.assert_called_once_with()
        save.assert_called_once_with({"KIS_APP_KEY": "rotated-secret"})
        self.assertTrue(state.STATE["new_entries_blocked"])
        self.assertTrue(state.STATE["manual_new_entries_blocked"])
        self.assertTrue(state.STATE["dry_run"])
        self.assertFalse(state.STATE["operator_confirmed"])

    def test_incident_transition_limits_actions_and_redacts_operator_note(self) -> None:
        incident = SimpleNamespace(
            to_dict=lambda: {"incidentId": "incident-1", "state": "ACKNOWLEDGED"}
        )
        governance = Mock()
        governance.transition_incident.return_value = incident
        with patch.object(state, "OPERATIONAL_GOVERNANCE", governance), patch.object(
            state, "append_audit"
        ), patch.object(state, "snapshot", return_value={"governance": {}}), patch.dict(
            state.os.environ,
            {"BINANCE_API_SECRET": "actual-secret-value"},
            clear=False,
        ):
            result = state.transition_operational_incident(
                "incident-1",
                "acknowledge",
                "api_secret=actual-secret-value investigated",
            )
            rejected = state.transition_operational_incident(
                "incident-1", "reopen", "not allowed"
            )

        self.assertTrue(result["ok"])
        self.assertIn("snapshot", result)
        payload = governance.transition_incident.call_args.kwargs["payload"]
        self.assertNotIn("actual-secret-value", payload["note"])
        self.assertIn("***", payload["note"])
        self.assertFalse(rejected["ok"])
        self.assertIn("snapshot", rejected)

    def test_explicit_unknown_preflight_context_is_fail_closed(self) -> None:
        data = {
            "strategies": [
                {"deployment_id": "dep-real", "strategy_id": "strategy-real"}
            ],
            "final_preflight": [],
            "mode": "MONITOR",
        }
        diagnostic = Mock(return_value={"latest": {}})
        with patch.object(state, "snapshot", return_value=data), patch.object(
            state, "persist_doctor_diagnostic_snapshot", diagnostic
        ), patch.object(state, "append_audit"), patch.object(
            state, "ensure_operational_deployment_manifest"
        ) as ensure_manifest:
            result = state.run_final_preflight("dep-missing", "strategy-missing")

        self.assertFalse(result["ok"])
        self.assertEqual("BLOCKED", result["preflight_snapshot"]["status"])
        ensure_manifest.assert_not_called()
        recorded = diagnostic.call_args.args[0]
        self.assertEqual("Deployment 실행 컨텍스트", recorded["final_preflight"][0]["label"])

    def test_scoped_preflight_is_written_to_doctor_history(self) -> None:
        state.STATE["kill_switch_rearm_required"] = True
        strategy = {
            "deployment_id": "dep-1",
            "strategy_id": "strategy-1",
            "portfolio_gate": {},
        }
        data = {
            "strategies": [strategy],
            "brokers": [],
            "reconciliation": {"summary": {}, "positions": [], "accounts": []},
            "execution_streams": {},
            "generated_at": "2026-08-01 12:00:00",
            "mode": "MONITOR",
            "final_preflight": [{"label": "global", "status": "fail", "detail": "inventory"}],
        }
        scoped = [{"label": "현재 Deployment", "status": "pass", "detail": "ok"}]
        manifest = SimpleNamespace(deployment_id="dep-1", manifest_hash="a" * 64)
        preflight = SimpleNamespace(
            snapshot_id="preflight-1",
            to_dict=lambda: {"snapshotId": "preflight-1", "status": "PASS"},
        )
        diagnostic = Mock(return_value={"latest": {}})
        with patch.object(state, "snapshot", return_value=data), patch.object(
            state, "final_preflight_checks", return_value=scoped
        ), patch.object(
            state,
            "refresh_preflight_reconciliation",
            return_value=data["reconciliation"],
        ), patch.object(
            state, "ensure_operational_deployment_manifest", return_value=manifest
        ), patch.object(
            state.OPERATIONAL_GOVERNANCE,
            "create_preflight_snapshot",
            return_value=preflight,
        ), patch.object(
            state, "persist_doctor_diagnostic_snapshot", diagnostic
        ), patch.object(state, "append_audit"):
            result = state.run_final_preflight("dep-1", "strategy-1")

        self.assertTrue(result["ok"])
        self.assertFalse(state.STATE["kill_switch_rearm_required"])
        recorded = diagnostic.call_args.args[0]
        self.assertEqual(scoped, recorded["final_preflight"])
        self.assertEqual(0, recorded["launch_report"]["hard_stop_count"])

    def test_runtime_start_rejects_mixed_explicit_context(self) -> None:
        strategy = {
            "deployment_id": "dep-old",
            "strategy_id": "strategy-old",
            "portfolio_gate": {"portfolioId": "portfolio-old"},
        }
        with patch.object(state, "portfolio_rows", return_value=[]), patch.object(
            state, "strategy_rows", return_value=[strategy]
        ), patch.object(state, "ensure_operational_deployment_manifest") as ensure_manifest:
            with self.assertRaisesRegex(ValueError, "실행 컨텍스트"):
                state._prepare_operational_runtime_session(
                    "crypto",
                    "SMALL_LIVE",
                    "portfolio-new",
                    "dep-new",
                    "strategy-new",
                )

        ensure_manifest.assert_not_called()

    def test_monitor_start_does_not_fallback_when_context_is_explicit(self) -> None:
        with patch.object(state, "portfolio_rows", return_value=[]), patch.object(
            state, "strategy_rows", return_value=[]
        ):
            with self.assertRaisesRegex(ValueError, "요청한 Live Deployment"):
                state._prepare_operational_runtime_session(
                    "crypto",
                    "MONITOR",
                    "",
                    "dep-missing",
                    "strategy-missing",
                )

    def test_order_queue_reports_active_separately_from_history(self) -> None:
        state.STATE["orders"] = [
            {"state": "acknowledged", "queue_state": "submitted"},
            {"state": "filled", "queue_state": "filled"},
            {"state": "canceled", "queue_state": "canceled"},
        ]
        summary = state.order_queue_summary()
        self.assertEqual(3, summary["total"])
        self.assertEqual(1, summary["active"])

    def test_preflight_reconciliation_rejects_coalesced_stale_cache(self) -> None:
        stale = (datetime.now() - timedelta(minutes=5)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        state.STATE["broker_reconciliation"] = {
            "fetched_at": stale,
            "accounts": [],
            "positions": [],
            "errors": [],
            "successful_account_brokers": ["binance"],
            "successful_position_brokers": ["binance"],
        }
        state.STATE["execution_events"].update(
            {"last_poll": stale, "errors": []}
        )
        state.STATE["program_ledger"]["last_event_sync"] = stale
        state.STATE["new_entries_blocked"] = False
        cached_pass = {
            "summary": {"status": "pass", "status_label": "정상"},
            "positions": [{"broker_id": "binance", "status": "pass"}],
            "accounts": [{"broker_id": "binance", "status": "pass"}],
            "errors": [],
        }
        with patch.object(
            state,
            "poll_execution_events",
            return_value={"ok": True, "coalesced": True, "errors": []},
        ), patch.object(state, "reconciliation_snapshot", return_value=cached_pass):
            result = state.refresh_preflight_reconciliation(
                {"broker_id": "binance", "symbol": "BTCUSDT"},
                maximum_age_seconds=60,
            )

        self.assertFalse(result["summary"]["fresh"])
        self.assertFalse(result["summary"]["three_way_verified"])
        self.assertIn(
            "broker-poll-coalesced",
            result["summary"]["freshness_detail"],
        )
        self.assertTrue(state.STATE["new_entries_blocked"])

    def test_safety_tightening_keeps_revision_but_release_invalidates(self) -> None:
        state.STATE["config_revision"] = 9
        state.STATE["latest_preflight_snapshot_id"] = "preflight-current"
        state.STATE["new_entries_blocked"] = False
        state.STATE["manual_new_entries_blocked"] = False
        with patch.object(state, "append_audit"), patch.object(
            state, "snapshot", return_value={}
        ):
            tightened = state.set_flag("new_entries_blocked", True)

        self.assertTrue(tightened["ok"])
        self.assertEqual(9, state.STATE["config_revision"])
        self.assertEqual(
            "preflight-current", state.STATE["latest_preflight_snapshot_id"]
        )

        with patch.object(state, "append_audit"), patch.object(
            state, "snapshot", return_value={}
        ):
            issued = state.issue_safety_confirmation(
                "NEW_ENTRIES_BLOCKED_OFF",
                {"name": "new_entries_blocked", "value": False},
            )
            released = state.set_flag(
                "new_entries_blocked",
                False,
                confirmed=True,
                safety_confirmation={
                    "challengeId": issued["challengeId"],
                    "token": issued["token"],
                    "typedPhrase": issued["expectedPhrase"],
                },
            )

        self.assertTrue(released["ok"])
        self.assertEqual(10, state.STATE["config_revision"])
        self.assertEqual("", state.STATE["latest_preflight_snapshot_id"])

    def test_manifest_hash_excludes_dynamic_account_and_transient_controls(self) -> None:
        strategy = {
            "deployment_id": "dep-hash",
            "strategy_id": "strategy-hash",
            "broker_id": "binance",
            "symbol": "BTCUSDT",
            "timeframe": "1h",
            "portfolio_gate": {},
            "artifact_reference": {
                "artifactId": "artifact-hash",
                "artifactHash": "c" * 64,
                "contentHash": "d" * 64,
            },
        }
        state.STATE["risk_policy_revision"] = 4
        state.STATE["account_risk"] = {
            "fetched_at": "2026-08-01 12:00:00",
            "equity": 100,
        }
        state.STATE.update(
            {
                "dry_run": False,
                "operator_confirmed": True,
                "new_entries_blocked": False,
                "kill_switch": False,
            }
        )
        with patch.object(state, "real_orders_enabled", return_value=True):
            before = state._operational_manifest_inputs(strategy)
            state.STATE["account_risk"] = {
                "fetched_at": "2026-08-01 12:00:30",
                "equity": 87,
                "daily_pnl_pct": -2.0,
            }
            state.STATE.update(
                {
                    "dry_run": True,
                    "operator_confirmed": False,
                    "new_entries_blocked": True,
                    "kill_switch": True,
                }
            )
            after_dynamic_change = state._operational_manifest_inputs(strategy)
            state.STATE["risk_settings"]["max_open_orders"] = (
                float(state.STATE["risk_settings"]["max_open_orders"]) + 1
            )
            state.STATE["risk_policy_revision"] = 5
            after_policy_change = state._operational_manifest_inputs(strategy)

        self.assertEqual(
            before["risk_policy_hash"],
            after_dynamic_change["risk_policy_hash"],
        )
        self.assertEqual(before["config_hash"], after_dynamic_change["config_hash"])
        self.assertNotEqual(
            before["risk_policy_hash"],
            after_policy_change["risk_policy_hash"],
        )

    @patch.dict(os.environ, {"BINANCE_API_KEY":"fixture-key", "BINANCE_API_SECRET":"fixture-secret",
        "BINANCE_BASE_URL":"https://api.binance.com"})
    def test_real_intent_fresh_preflight_reaches_runtime_authorization(self) -> None:
        from live_trader.account_profiles import saved_account_profiles
        from live_trader import portfolio_capital
        from trading_runtime.order_coordination import OrderCoordinator
        from test_portfolio_capital_approval import fixture_spot_capital_binding
        account = next(row for row in saved_account_profiles(state.runtime_settings()) if row["brokerId"] == "binance")
        reviewed_deployment = {"deploymentId": "dep-real-e2e", "revision": 2, "environment": "LIVE",
            "route":"binance", "accountId":account["accountBindingId"], "permissions":{
            "liveAccountProfileId":account["profileId"], "liveAccountFingerprint":account["accountFingerprint"],
            "liveAccountCredentialConfigurationHash":account["credentialConfigurationHash"],
            "liveReviewBindingHash": "d" * 64,
            "liveCapitalPolicy": {"basis": "ACCOUNT_AVAILABLE_CASH", "percent": "60"}}}
        strategy = {
            "deployment_id": "dep-real-e2e",
            "strategy_id": "strategy-real-e2e",
            "broker_id": "binance",
            "provider": "binance",
            "asset": "CRYPTO",
            "symbol": "BTCUSDT",
            "timeframe": "1h",
            "live_allowed": True,
            "live_small_eligible": True,
            "live_eligible": False,
            "lifecycle_status": "before-live-small",
            "portfolio_gate": {},
            "artifact_reference": {
                "artifactId": "artifact-real-e2e",
                "artifactHash": "a" * 64,
                "contentHash": "b" * 64,
            },
            "strategy_instance_id": "standalone:strategy-real-e2e",
            "paper_live_qualification": {
                "required": True,
                "ready": True,
                "issues": [],
                "evidenceId": "paper-e2e",
                "evidenceHash": "c" * 64,
                "evidenceBundleHash": "e" * 64,
                "bindingHash": "d" * 64,
                "paperGovernanceDeploymentId": "paper-deployment-e2e",
                "strategyArtifactId": "artifact-real-e2e",
                "strategyArtifactHash": "a" * 64,
                "strategyInstanceId": "standalone:strategy-real-e2e",
                "portfolioRequired": False,
                "portfolioArtifactId": "",
                "portfolioArtifactHash": "",
                "portfolioInstanceId": "",
            },
        }
        deployment_binding = {
            "source": "deployment-store",
            "deploymentId": "dep-real-e2e",
            "revision": 2,
            "lifecycle": "before-live-small",
            "environment": "LIVE",
            "mode": "SMALL_LIVE",
            "executionPermissionDigest": state._normalized_execution_permission_digest(reviewed_deployment["permissions"]),
            "strategyArtifact": dict(strategy["artifact_reference"]),
            "portfolioArtifact": {
                "artifactId": "",
                "artifactHash": "",
                "contentHash": "",
            },
        }
        deployment_binding["bindingHash"] = state.governance_sha256(
            deployment_binding
        )
        brokers = [
            {
                "broker_id": "binance",
                "status": "ready",
                "live_order_adapter_ready": True,
            }
        ]
        reconciliation = {
            "summary": {"status": "pass", "status_label": "정상"},
            "positions": [{"broker_id": "binance", "status": "pass"}],
            "accounts": [{"broker_id": "binance", "status": "pass"}],
            "errors": [],
        }
        data = {
            "strategies": [strategy],
            "brokers": brokers,
            "reconciliation": reconciliation,
            "execution_streams": {},
            "generated_at": datetime.now().isoformat(),
            "mode": "MONITOR",
            "final_preflight": [],
        }
        state.STATE.update(
            {
                "mode": "SMALL_LIVE",
                "dry_run": False,
                "operator_confirmed": True,
                "new_entries_blocked": False,
                "manual_new_entries_blocked": False,
                "kill_switch": False,
                "kill_switch_rearm_required": False,
                "config_revision": 17,
                "risk_policy_revision": 5,
                "latest_preflight_snapshot_id": "",
                "active_runtime_session_ids": {},
                "orders": [],
            }
        )

        def fresh_poll(
            broker_id: str,
            *,
            force_snapshot: bool | None = None,
            include_snapshot: bool = True,
        ) -> dict[str, object]:
            self.assertEqual("binance", broker_id)
            self.assertTrue(force_snapshot)
            self.assertFalse(include_snapshot)
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            state.STATE["broker_reconciliation"] = {
                "fetched_at": now,
                "accounts": [{"broker_id": "binance", "account": "SYNTHETIC", "currency": "USDT", "broker_cash": 100.0}],
                "account_observations": {"binance": {"observedAt": now}},
                "positions": [],
                "errors": [],
                "successful_account_brokers": ["binance"],
                "successful_position_brokers": ["binance"],
                "position_observations": {
                    "binance": {"observedAt": now}
                },
            }
            state.STATE["execution_events"].update(
                {"last_poll": now, "errors": []}
            )
            state.STATE["program_ledger"]["last_event_sync"] = now
            proof = completed_broker_poll_observations(state.STATE["broker_reconciliation"], {"binance"}, {}, [], observed_at=now, execution_reads={"binance": {"status": "success", "coverage": "COMPLETE_ORDER_EXECUTION_READ", "source": "SYNTHETIC_EXACT_EXECUTION_READER"}})
            state.STATE["execution_events"]["broker_observations"] = proof
            state.STATE["program_ledger"]["broker_observations"] = proof
            for account_row in reconciliation["accounts"]:
                account_row.update(program_source="synthetic_execution_ledger", program_updated_at=now)
            return {"ok": True, "errors": []}

        with TemporaryDirectory() as directory:
            governance = OperationalGovernanceStore(
                Path(directory) / "operational-governance.sqlite3"
            )
            router_factory = Mock(
                side_effect=AssertionError("broker router must not be called")
            )
            with patch.object(
                state, "OPERATIONAL_GOVERNANCE", governance
            ), patch.object(
                state, "snapshot", return_value=data
            ), patch.object(
                state, "portfolio_rows", return_value=[]
            ), patch.object(
                state, "strategy_rows", return_value=[strategy]
            ), patch.object(
                state,
                "_current_live_deployment_binding",
                return_value=deployment_binding,
            ), patch.object(
                state, "checklist_rows", return_value=[]
            ), patch.object(
                state, "order_queue_summary", return_value={
                    "total": 0,
                    "active": 0,
                    "blocked": 0,
                    "dry_run": 0,
                    "retryable": 0,
                    "canceled": 0,
                }
            ), patch.object(
                state, "real_orders_enabled", return_value=True
            ), patch.object(
                state, "poll_execution_events", side_effect=fresh_poll
            ), patch.object(
                state, "reconciliation_snapshot", return_value=reconciliation
            ), patch.object(
                state, "persist_doctor_diagnostic_snapshot", return_value={"latest": {}}
            ), patch.object(
                state, "append_audit"
            ), patch.object(
                state, "LiveBrokerRouter", router_factory
            ), patch.object(state, "APP_DATA_ROOT", Path(directory)), patch.object(
                portfolio_capital, "OrderCoordinator", return_value=OrderCoordinator(Path(directory) / "portfolio.sqlite3")
            ), patch.object(
                portfolio_capital, "read_binance_spot_capital_account", return_value=(None, fixture_spot_capital_binding("fixture-key"))
            ), patch.object(state, "DeploymentStore", return_value=SimpleNamespace(get=lambda deployment_id: reviewed_deployment)):
                preflight_result = state.run_final_preflight(
                    "dep-real-e2e",
                    "strategy-real-e2e",
                )
                self.assertTrue(preflight_result["ok"])
                self.assertEqual(
                    "PASS", preflight_result["preflight_snapshot"]["status"]
                )
                preflight_id = str(
                    preflight_result["preflight_snapshot"]["snapshotId"]
                )
                self.assertTrue(
                    governance.preflight_validity(preflight_id)["valid"]
                )

                session, _ = state._prepare_operational_runtime_session(
                    "crypto",
                    "SMALL_LIVE",
                    "",
                    "dep-real-e2e",
                    "strategy-real-e2e",
                )
                self.assertIsNotNone(session)
                state._finish_operational_runtime_start(
                    session,
                    True,
                    "runtime started",
                )
                intent = OrderIntent(
                    strategy_id="strategy-real-e2e",
                    asset="CRYPTO",
                    symbol="BTCUSDT",
                    side="BUY",
                    quantity=0.0001,
                    reference_price=60_000,
                    mode="SMALL_LIVE",
                    reason="e2e authorization only",
                    metadata={
                        "broker_id": "binance",
                        "strategy_instance_id": "standalone:strategy-real-e2e",
                        "confirmed_bar_end": datetime.now().astimezone().isoformat(),
                    },
                )
                allowed, reason, authorization = (
                    state.operational_runtime_dispatch_allowed(intent)
                )
                cash_sale = replace(intent, side="SELL")
                self.assertEqual(state.operational_runtime_dispatch_allowed(cash_sale)[:2],
                                 (False, "operational-owned-sale-quantity-unverified"))
                with patch.object(state, "_operational_owned_cash_sale_verified", return_value=True) as verify:
                    close_allowed, _, close_auth = state.operational_runtime_dispatch_allowed(
                        cash_sale, pending_dispatch_key="current")
                self.assertTrue(close_allowed)
                self.assertNotIn("entryBlockedReasons", close_auth)
                self.assertEqual(verify.call_args.kwargs["pending_dispatch_key"], "current")
                with patch.dict(strategy, {
                    "live_small_eligible": False,
                    "revalidation": {
                        "required": True, "expired": True,
                        "validatedUntil": (datetime.now().astimezone() - timedelta(seconds=1)).isoformat(),
                        "eligibilityBeforeExpiry": {"live_small_eligible": True},
                    },
                }):
                    self.assertEqual(
                        state.operational_runtime_dispatch_allowed(intent)[0:2],
                        (False, "operational-strategy-revalidation-expired"),
                    )
                    with patch.object(state, "_operational_owned_cash_sale_verified", return_value=True):
                        closed_allowed, _, closed_auth = state.operational_runtime_dispatch_allowed(
                            replace(intent, side="SELL"),
                        )
                    self.assertTrue(closed_allowed)
                    self.assertEqual(closed_auth["entryBlockedReasons"], ["strategy-revalidation-expired"])
                missing_instance_allowed, missing_instance_reason, _ = (
                    state.operational_runtime_dispatch_allowed(
                        OrderIntent(
                            **{
                                **intent.__dict__,
                                "metadata": {
                                    "broker_id": "binance",
                                    "confirmed_bar_end": intent.metadata[
                                        "confirmed_bar_end"
                                    ],
                                },
                            }
                        )
                    )
                )
                standalone_portfolio_allowed, standalone_portfolio_reason, _ = (
                    state.operational_runtime_dispatch_allowed(
                        OrderIntent(
                            **{
                                **intent.__dict__,
                                "metadata": {
                                    **intent.metadata,
                                    "portfolio_id": "portfolio-not-authorized",
                                },
                            }
                        )
                    )
                )
                state.STATE["config_revision"] = 18
                stale_allowed, stale_reason, _ = (
                    state.operational_runtime_dispatch_allowed(intent)
                )
                state.STATE["config_revision"] = 17
                deadline = datetime.fromisoformat(
                    preflight_result["preflight_snapshot"]["expiresAt"].replace("Z", "+00:00")
                )
                with patch.object(governance, "_clock", return_value=deadline):
                    self.assertEqual(
                        state.operational_runtime_dispatch_allowed(intent)[0:2],
                        (False, "operational-runtime-authorization-blocked:preflight-expired"),
                    )
                    sell = replace(intent, side="SELL")
                    with patch.object(state, "_operational_owned_cash_sale_verified", return_value=True):
                        closed_allowed, _, closed_auth = state.operational_runtime_dispatch_allowed(sell)
                    self.assertTrue(closed_allowed)
                    self.assertEqual(closed_auth["operation"], "REDUCE_OWNED_POSITION")
                    self.assertEqual(closed_auth["entryBlockedReasons"], ["preflight-expired"])

            self.assertTrue(allowed, reason)
            self.assertTrue(authorization["allowed"])
            self.assertFalse(missing_instance_allowed)
            self.assertEqual(
                "operational-strategy-instance-context-missing",
                missing_instance_reason,
            )
            self.assertFalse(standalone_portfolio_allowed)
            self.assertEqual(
                "operational-standalone-portfolio-context-not-empty",
                standalone_portfolio_reason,
            )
            self.assertFalse(stale_allowed)
            self.assertEqual(
                "operational-config-revision-changed",
                stale_reason,
            )
            router_factory.assert_not_called()


if __name__ == "__main__":
    unittest.main()
