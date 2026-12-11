from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest import TestCase
from unittest.mock import Mock, patch
from uuid import uuid4

from live_trader import server
from live_trader.runtime_action_receipts import REQUEST_ID_HEADER, RuntimeActionReceipts, runtime_action_scope


START = {"profile_id": "crypto", "mode": "MONITOR", "deployment_id": "deployment-1", "strategy_id": "strategy-1", "portfolio_id": ""}
STOP = {"profile_id": "stock", "runtime_id": "runtime-1", "deployment_id": "deployment-1"}


class RuntimeActionReceiptTests(TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())
        self.settings = Path(self.directory)
        self.enterContext(patch.object(server, "SETTINGS_DIR", self.settings))
        self.request_id = str(uuid4())
        self.status_path = f"/api/runtime/action-receipt?requestId={self.request_id}"

    @staticmethod
    def handler(path, payload=None, request_id=None, authorized=True):
        handler = object.__new__(server.LiveTraderHandler)
        handler.path = path
        handler.headers = Message()
        if request_id is not None:
            handler.headers[REQUEST_ID_HEADER] = request_id
        handler._authorize_functional_http = Mock(return_value=authorized)
        handler._send_functional_http_denial = Mock()
        handler.read_json = Mock(return_value=payload)
        handler.send_json = Mock()
        return handler

    def read_receipt(self):
        handler = self.handler(self.status_path)
        handler.do_GET()
        handler._authorize_functional_http.assert_called_once_with(require_origin=False)
        return handler.send_json.call_args.args[0]["receipt"]

    def test_exact_authenticated_start_records_before_dispatch_and_never_reexecutes(self):
        payload = {**START, "safety_confirmation": {"token": "secret confirmation"}}
        handler = self.handler("/api/runtime/start", payload, self.request_id)

        def perform(*_args, **_kwargs):
            receipt = self.read_receipt()
            self.assertEqual(receipt["status"], "IN_PROGRESS")
            self.assertEqual(receipt["scope"]["deploymentId"], START["deployment_id"])
            self.assertEqual(receipt["scope"]["mode"], START["mode"])
            self.assertIsNone(receipt["result"])
            return {"ok": True, "runtimeStarted": True, "snapshot": {"account": "private account"}}

        with patch.object(server.state, "start_continuous_runtime", side_effect=perform) as start:
            handler.do_POST()
            self.assertEqual(handler.send_json.call_args.args[0]["snapshot"], {"account": "private account"})
            handler._authorize_functional_http.assert_called_once_with(require_origin=True)
            duplicate = self.handler("/api/runtime/start", payload, self.request_id)
            duplicate.do_POST()
            changed = self.handler("/api/runtime/start", {**payload, "mode": "FULL_LIVE"}, self.request_id)
            changed.do_POST()
            self.assertEqual(duplicate.send_json.call_args.args[0]["receipt"]["status"], "SUCCEEDED")
            self.assertEqual(changed.send_json.call_args.args[0]["reasonCode"], "RUNTIME_ACTION_RECEIPT_SCOPE_MISMATCH")
            self.assertNotIn("receipt", changed.send_json.call_args.args[0])
            start.assert_called_once()
        receipt = self.read_receipt()
        self.assertEqual(receipt["result"], {"ok": True, "runtimeStarted": True})
        self.assertNotIn("private", str(receipt))
        self.assertNotIn("secret", str(receipt))

    def test_receipts_are_session_guarded_and_exact_id_reads_never_create_storage(self):
        denied = self.handler("/api/runtime/start", START, self.request_id, authorized=False)
        denied.do_POST()
        denied.read_json.assert_not_called()
        denied_status = self.handler(self.status_path, authorized=False)
        denied_status.do_GET()
        denied_status.send_json.assert_not_called()
        for path in ("/api/runtime/action-receipt", self.status_path + "&requestId=x", self.status_path + "&other=x"):
            invalid = self.handler(path)
            invalid.do_GET()
            self.assertEqual(invalid.send_json.call_args.kwargs["status"], 400)
        missing = self.handler(self.status_path)
        missing.do_GET()
        self.assertEqual(missing.send_json.call_args.kwargs["status"], 404)
        self.assertEqual(list(self.settings.iterdir()), [])

    def test_known_rejection_and_partial_kis_stop_preserve_distinct_results(self):
        rejected = {"ok": False, "runtimeStarted": False, "reason": "runtime-account-already-running-another-deployment"}
        handler = self.handler("/api/runtime/start", START, self.request_id)
        with patch.object(server.state, "start_continuous_runtime", return_value=rejected):
            handler.do_POST()
        self.assertEqual(self.read_receipt()["result"], {"ok": False, "runtimeStarted": False,
                                                         "reasonCode": rejected["reason"]})
        self.assertEqual(self.read_receipt()["status"], "REJECTED")

        self.request_id = str(uuid4())
        self.status_path = f"/api/runtime/action-receipt?requestId={self.request_id}"
        handler = self.handler("/api/runtime/kis-stop-and-reconcile", STOP, self.request_id)
        partial = {"ok": False, "runtimeStopped": True, "cleanupStatus": "STOPPED_PENDING_RECONCILIATION",
                   "reason": "runtime-stopped-owned-pending-terminal-reconciliation-required", "cleanup": {"secret": True}}
        with patch.object(server.state, "stop_continuous_runtime", return_value=partial) as stop:
            handler.do_POST()
            stop.assert_called_once_with("stock", runtime_id="runtime-1", deployment_id="deployment-1", cleanup_requested=True)
        receipt = self.read_receipt()
        self.assertEqual(receipt["status"], "PARTIAL")
        self.assertEqual(receipt["scope"]["action"], "kis-stop-and-reconcile")
        self.assertEqual(receipt["scope"]["runtimeId"], "runtime-1")
        self.assertEqual(receipt["result"]["cleanupStatus"], "STOPPED_PENDING_RECONCILIATION")
        self.assertIs(receipt["result"]["runtimeStopped"], True)
        self.assertNotIn("cleanup", receipt["result"])

    def test_exception_and_owner_restart_keep_an_immutable_unknown_claim(self):
        handler = self.handler("/api/runtime/stop", STOP, self.request_id)
        with patch.object(server.state, "stop_continuous_runtime", side_effect=RuntimeError("private diagnostic")) as stop:
            handler.do_POST()
            handler.do_POST()
            stop.assert_called_once()
        self.assertEqual(self.read_receipt()["status"], "UNKNOWN")
        self.assertNotIn("private", str(self.read_receipt()))

        request_id = str(uuid4())
        receipts = RuntimeActionReceipts(self.settings / "runtime-action-receipts-v1.sqlite3")
        scope = runtime_action_scope("stop", STOP)
        self.assertTrue(receipts.claim(request_id, scope)[0])
        with patch("live_trader.runtime_action_receipts._OWNER_ID", str(uuid4())):
            claimed, previous = receipts.claim(request_id, scope)
            self.assertFalse(claimed)
            self.assertEqual(previous["status"], "UNKNOWN")
            self.assertEqual(previous["result"]["reasonCode"], "RUNTIME_ACTION_OWNER_RESTARTED")

    def test_competing_claims_create_at_most_one_dispatch(self):
        receipts = RuntimeActionReceipts(self.settings / "competing.sqlite3")
        scope = runtime_action_scope("start", START)
        barrier = Barrier(2)

        def claim():
            barrier.wait()
            return receipts.claim(self.request_id, scope)[0]

        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(claim) for _ in range(2)]
            self.assertEqual(sorted(future.result() for future in futures), [False, True])

    def test_invalid_scope_does_not_dispatch_and_missing_header_preserves_ordinary_stop(self):
        scope_missing = self.handler("/api/runtime/stop", {"profile_id": "stock"}, self.request_id)
        no_header = self.handler("/api/runtime/stop", {"profile_id": "stock"})
        with patch.object(server.state, "stop_continuous_runtime", return_value={"ok": True}) as stop:
            scope_missing.do_POST()
            stop.assert_not_called()
            no_header.do_POST()
            stop.assert_called_once_with("stock", runtime_id="", deployment_id="")
        self.assertEqual(scope_missing.send_json.call_args.kwargs["status"], 400)
        no_header.send_json.assert_called_once_with({"ok": True})
        self.assertEqual(list(self.settings.iterdir()), [])
