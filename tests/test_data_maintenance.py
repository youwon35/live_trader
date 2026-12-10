
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import uuid

from live_trader import state
from live_trader import data_maintenance as maintenance
from live_trader import monitor_trial
from test_monitor_trial import fixture
from trading_runtime.workspace_maintenance import WorkspaceMaintenanceError


class LiveDataMaintenanceTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(state, "APP_DATA_ROOT", self.root))
        self.enterContext(patch(
            "live_trader.process_safety.live_trader_instance_lease_status", return_value={"acquired": True},
        ))
        self.artifacts = self.root / "shared"
        fixture(self.artifacts)
        self.enterContext(patch(
            "live_trader.paper_candidate_inbox.configured_artifact_roots", return_value=[self.artifacts],
        ))
        self.report_root = maintenance.report_directory(self.root)
        self.report_request = monitor_trial.list_monitor_trials([self.artifacts])[0]["request"]
        self.report = Path(state.run_local_monitor_trial(self.report_request)["reportPath"])
        self.ledger = self.report_root.parent / "live_trader_program_ledger.sqlite3"
        self.ledger.write_bytes(b"real execution ledger must never be changed")
        self.wal = self.ledger.with_name(self.ledger.name + "-wal")
        self.wal.write_bytes(b"journal")
        self.backup = self.artifacts / "strategy.json"
        self.original = self.backup.read_bytes()

    def preview(self, scope=maintenance.SCOPE_REPORTS):
        return state.live_data_maintenance("preview", {"scope": scope})

    def execute(self, plan, *, operation=None, confirmation="영구 삭제"):
        return state.live_data_maintenance("execute", {"scope": plan["scope"], "planId": plan["planId"],
                                                        "operationId": operation or str(uuid.uuid4()), "confirmation": confirmation})

    def test_preserves_orders_and_rejects_previous_trial_generation(self):
        plan = self.preview()
        self.assertEqual(plan["inventory"]["fileCount"], 1)
        self.assertTrue(self.report.exists())
        with self.assertRaisesRegex(WorkspaceMaintenanceError, "영구 삭제"):
            self.execute(plan, confirmation="")
        operation = str(uuid.uuid4())
        result = self.execute(plan, operation=operation)
        self.assertEqual((result["phase"], result["generation"], result["result"]["deleted"]), ("complete", 1, 1))
        self.assertEqual(self.ledger.read_bytes(), b"real execution ledger must never be changed")
        self.assertEqual(self.wal.read_bytes(), b"journal")
        self.assertEqual(self.backup.read_bytes(), self.original)
        self.assertFalse(self.report.exists())
        self.assertEqual(state.run_local_monitor_trial(self.report_request)["reasonCode"], "STALE_GENERATION")
        self.assertEqual(state.run_local_monitor_trial({**self.report_request, "reportGeneration": 0})["reasonCode"], "STALE_GENERATION")
        new = Path(state.run_local_monitor_trial({**self.report_request, "reportGeneration": 1})["reportPath"])
        self.assertEqual(self.execute(plan, operation=operation)["generation"], 1)
        self.assertTrue(new.exists())
        self.assertEqual(state.live_data_maintenance("status", {"operationId": operation})["phase"], "complete")

    def test_display_history_reset_keeps_operational_evidence_and_fences_late_results(self):
        doctor = self.root / "logs" / "doctor-diagnostics.json"
        cached = {"schema_version": 1, "latest": {"run_id": "display-only"}, "history": [{"run_id": "display-only"}]}
        doctor.write_text(json.dumps(cached), encoding="utf-8")
        temporary = doctor.with_suffix(".json.123.tmp")
        temporary.write_bytes(doctor.read_bytes())
        with patch.object(state, "DOCTOR_DIAGNOSTICS_PATH", doctor):
            previous = state.doctor_diagnostics_generation()
            plan = self.preview(maintenance.SCOPE_DOCTOR)
            self.assertEqual(plan["inventory"]["fileCount"], 2)
            receipt = self.execute(plan)
            self.assertEqual((receipt["phase"], receipt["result"]["deleted"]), ("complete", 2))
            self.assertFalse(doctor.exists())
            self.assertFalse(temporary.exists())
            self.assertTrue(self.report.exists())
            self.assertEqual(self.ledger.read_bytes(), b"real execution ledger must never be changed")
            self.assertEqual(self.wal.read_bytes(), b"journal")
            with patch.object(state, "_persist_doctor_diagnostic_snapshot") as writer:
                self.assertIsNone(state.persist_doctor_diagnostic_snapshot({}, generation=previous)["latest"])
                writer.assert_not_called()
                state.persist_doctor_diagnostic_snapshot({}, generation=state.doctor_diagnostics_generation())
                writer.assert_called_once_with({})

    def test_foreign_files_and_sharing_prevent_reset(self):
        for scope in (maintenance.SCOPE_ARTIFACTS, maintenance.SCOPE_OBSERVATIONS):
            plan = self.preview(scope)
            self.assertTrue(plan["inventory"]["blockers"])
            with self.assertRaises(WorkspaceMaintenanceError) as caught:
                self.execute(plan)
            self.assertEqual(caught.exception.code, "SCOPE_NOT_READY")
        with patch("live_trader.process_safety.live_trader_instance_lease_status", return_value={"acquired": False}):
            self.assertTrue(self.preview()["inventory"]["blockers"])
        self.report.with_name("unknown.json").write_text("{}", encoding="utf-8")
        plan = self.preview()
        self.assertTrue(plan["inventory"]["blockers"])
        with self.assertRaises(WorkspaceMaintenanceError) as caught:
            self.execute(plan)
        self.assertEqual(caught.exception.code, "PLAN_BLOCKED")
        self.assertTrue(self.report.exists())

    def test_modified_report_and_partial_reset_recheck(self):
        before = self.preview()
        self.report.write_bytes(self.report.read_bytes() + b" ")
        with self.assertRaises(WorkspaceMaintenanceError) as caught:
            self.execute(before)
        self.assertEqual(caught.exception.code, "PLAN_CHANGED")
        original_unlink = Path.unlink

        def simulated_lock(path, *args, **kwargs):
            if path == self.report:
                raise PermissionError("test file is open")
            return original_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", simulated_lock):
            result = self.execute(self.preview())
        self.assertEqual((result["phase"], result["result"]["remaining"]), ("partial", 1))
        self.assertTrue(self.report.exists())
        self.assertEqual(state.run_local_monitor_trial(self.report_request)["reasonCode"], "MAINTENANCE_PENDING")
        self.assertEqual(self.execute(self.preview())["phase"], "complete")


if __name__ == "__main__":
    unittest.main()

