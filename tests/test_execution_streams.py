from __future__ import annotations

import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import inspect
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import urllib.error
import urllib.request

from live_trader import state
from live_trader import execution_streams as execution_stream_module
from live_trader.execution_streams import ExecutionStreamManager, binance_stream_subscription_params, parse_binance_execution_report, parse_kis_domestic_execution, parse_kis_overseas_execution, parse_upbit_my_order, upbit_websocket_token
from trading_runtime import realtime_feeds
from trading_runtime.kis_websocket_owner import KisWebSocketOwnershipRegistry
from trading_runtime.realtime_feeds import FeedSubscription, KisWebSocketClosedBarFeed


class ExecutionStreamTest(unittest.TestCase):
    def _run_until_delays(self, broker: str, count: int):
        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        manager._status[broker] = {"running": True, "connected": False}
        stop = threading.Event()
        delays = []

        def retry(delay):
            snapshot = manager.snapshot()["brokers"][broker]
            self.assertFalse(snapshot["connected"])
            self.assertNotIn("SENSITIVE", snapshot["lastError"])
            delays.append(delay)
            if len(delays) == count:
                stop.set()

        with patch.object(stop, "wait", side_effect=retry):
            manager._run(broker, stop)
        self.assertEqual(count, manager._status[broker]["reconnectCount"])
        return delays

    def test_reconnect_backoff_resets_on_confirmed_subscription_only(self):
        reject = Mock()
        reject.recv.return_value = json.dumps({"id": "request", "status": 401, "error": "SENSITIVE"})
        accepted = Mock()
        accepted.recv.side_effect = [
            json.dumps({"id": "request", "status": 200, "result": {"subscriptionId": 0}}),
            ConnectionResetError("SENSITIVE"),
        ]
        with (
            patch.dict("os.environ", {"BINANCE_API_KEY": "stub", "BINANCE_API_SECRET": "stub"}),
            patch.object(execution_stream_module, "binance_stream_subscription_params", return_value={}),
            patch.object(execution_stream_module.uuid, "uuid4", return_value="request"),
            patch("websocket.create_connection", side_effect=[
                ConnectionRefusedError("SENSITIVE"), *([reject] * 6), accepted,
            ]),
        ):
            self.assertEqual([2, 2, 4, 8, 16, 30, 30, 2], self._run_until_delays("binance", 8))
        self.assertEqual(6, reject.close.call_count)
        accepted.close.assert_called_once()

    def test_explicit_broker_throttles_override_normal_backoff(self):
        from websocket import WebSocketBadStatusException

        def http(code, hint):
            return urllib.error.HTTPError("https://example.invalid/", code, "SENSITIVE",
                                          {"Retry-After": hint}, io.BytesIO())

        with patch.object(execution_stream_module.time, "time", return_value=1_000):
            for exc, delay in (
                (http(429, "15"), 15),
                (http(418, "Thu, 01 Jan 1970 00:17:50 GMT"), 70),
                (http(429, "invalid"), 60),
                (WebSocketBadStatusException("SENSITIVE", 429, resp_headers={"retry-after": "120"}), 120),
            ):
                with self.subTest(kind=type(exc).__name__, delay=delay):
                    error, wait = execution_stream_module._stream_failure(exc)
                    self.assertEqual(delay, wait)
                    self.assertNotIn("SENSITIVE", error)
                    if isinstance(exc, urllib.error.HTTPError):
                        self.assertTrue(exc.closed)

        for code in (418, 429):
            with self.subTest(code=code):
                socket = Mock()
                socket.recv.return_value = json.dumps({
                    "id": "request", "status": code,
                    "error": {"msg": "SENSITIVE", "data": {"serverTime": 1_000_000, "retryAfter": 1_045_000}},
                })
                with (
                    patch.dict("os.environ", {"BINANCE_API_KEY": "stub", "BINANCE_API_SECRET": "stub"}),
                    patch.object(execution_stream_module, "binance_stream_subscription_params", return_value={}),
                    patch.object(execution_stream_module.uuid, "uuid4", return_value="request"),
                    patch("websocket.create_connection", return_value=socket),
                ):
                    self.assertEqual([45], self._run_until_delays("binance", 1))
                socket.close.assert_called_once()

    def test_broken_throttle_response_does_not_stop_reconnect_loop(self):
        failure = urllib.error.HTTPError(
            "https://example.invalid/", 429, "SENSITIVE", {"Retry-After": "27"}, io.BytesIO()
        )
        with (
            patch.object(failure, "close", side_effect=OSError("SENSITIVE")),
            patch.object(ExecutionStreamManager, "_run_binance_futures", side_effect=failure),
        ):
            self.assertEqual([27, 27], self._run_until_delays("binance-futures", 2))
        failure.close()

    def test_explicit_private_stream_rejection_is_not_a_healthy_connection(self):
        for broker, frames in (
            ("upbit", [{"error": {"name": "INVALID_AUTH", "message": "SENSITIVE"}}]),
            ("kis", [
                {"header": {"tr_id": "H0STCNI0"}, "body": {"rt_cd": "0"}},
                {"header": {"tr_id": "H0GSCNI0"}, "body": {"rt_cd": "1", "msg1": "SENSITIVE"}},
            ]),
        ):
            socket = Mock()
            socket.recv.side_effect = [json.dumps(frame) for frame in frames] * 3
            with (
                self.subTest(broker=broker),
                patch.dict("os.environ", {
                    "KIS_APP_KEY": "stub", "KIS_APP_SECRET": "stub", "KIS_HTS_ID": "stub",
                    "UPBIT_ACCESS_KEY": "stub", "UPBIT_SECRET_KEY": "stub",
                }),
                patch.object(execution_stream_module, "GLOBAL_KIS_WEBSOCKET_OWNERS") as owners,
                patch.object(execution_stream_module, "GLOBAL_KIS_REST_LIMITERS"),
                patch.object(execution_stream_module, "_open_authenticated_broker_request",
                             side_effect=lambda *a, **kw: io.BytesIO(b'{"approval_key":"test"}')),
                patch("websocket.create_connection", return_value=socket),
            ):
                self.assertEqual([2, 2, 4], self._run_until_delays(broker, 3))
                self.assertEqual(3 * len(frames), socket.recv.call_count)
                self.assertEqual(3, socket.close.call_count)
                self.assertEqual(3 if broker == "kis" else 0, owners.release.call_count)

    def test_stop_interrupts_extended_private_stream_backoff(self):
        from websocket import WebSocketBadStatusException

        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        with (
            patch.dict("os.environ", {"UPBIT_ACCESS_KEY": "stub", "UPBIT_SECRET_KEY": "stub"}),
            patch("websocket.create_connection", side_effect=WebSocketBadStatusException(
                "SENSITIVE", 429, resp_headers={"retry-after": "180"}
            )) as create,
        ):
            manager.start(["upbit"])
            try:
                deadline = time.monotonic() + 3
                while not manager.snapshot()["brokers"]["upbit"]["reconnectCount"] and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertIn("429", manager.snapshot()["brokers"]["upbit"]["lastError"])
            finally:
                self.assertFalse(manager.stop(timeout=2)["running"])
            create.assert_called_once()

    def test_ledger_retry_is_bounded_ordered_and_scoped_to_account_and_broker(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        manager = ExecutionStreamManager(root)
        self.enterContext(patch.object(execution_stream_module, "account_observation_scopes",
                                       return_value={"upbit": "original"}))
        manager._events["upbit"] = deque(maxlen=2)
        rows = [{"event_id": str(i)} for i in range(4)]
        for row in rows[:2]:
            manager._record("upbit", row)
        initial = manager.drain("upbit", ledger_scope="original")
        self.assertTrue(manager.has_queue_gap())
        self.assertEqual([], manager.drain("binance", ledger_scope="other"))
        with self.assertRaises(RuntimeError):
            manager.drain("upbit", ledger_scope="other")
        for row in rows[2:]:
            manager._record("upbit", row)
        for _ in range(3):
            with self.assertRaises(execution_stream_module.ExecutionStreamGap) as gap:
                manager.drain("upbit", ledger_scope="original")
            retry = gap.exception.rows
            self.assertEqual(rows[:3], retry)
            manager.commit_drain("upbit", initial)
            self.assertEqual(4, manager.snapshot()["brokers"]["upbit"]["queuedEvents"])
        manager.commit_drain("upbit", retry)
        last = manager.drain("upbit", ledger_scope="original")
        self.assertEqual(rows[3:], last)
        manager.commit_drain("upbit", last)
        self.assertFalse(manager.has_queue_gap())
        self.assertEqual(0, manager.snapshot()["brokers"]["upbit"]["queuedEvents"])

    def test_later_account_report_does_not_join_a_failed_batch_on_switch_back(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        manager = ExecutionStreamManager(root)
        for scope in ("first", "second"):
            with patch.object(execution_stream_module, "account_observation_scopes", return_value={"upbit": scope}):
                manager._record("upbit", {"event_id": scope})
            if scope == "first":
                manager.drain("upbit", ledger_scope=scope)
        with self.assertRaises(RuntimeError):
            manager.drain("upbit", ledger_scope="second")
        for scope in ("first", "second"):
            with self.assertRaises(execution_stream_module.ExecutionStreamGap) as gap:
                manager.drain("upbit", ledger_scope=scope)
            batch = gap.exception.rows
            self.assertEqual([{"event_id": scope}], batch)
            manager.commit_drain("upbit", batch)
        self.assertFalse(manager.has_queue_gap())

    def test_full_queue_keeps_the_first_fill_and_accepts_exact_retransmission(self) -> None:
        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        rows = [{"event_id": str(i)} for i in range(1000)]
        manager._events["upbit"].extend(rows)
        manager._record("upbit", dict(rows[-1]))
        self.assertEqual(rows, manager.drain("upbit"))
        self.assertFalse(manager.has_queue_gap())

    def test_full_queue_hands_changed_report_to_consumer_in_order(self) -> None:
        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        first = {"event_id": "trade", "quantity": 1}
        changed = dict(first, quantity=2)
        manager._events["upbit"] = deque([first], maxlen=1)
        waiting = threading.Event()
        original = manager._queue_space.wait_for

        def wait(predicate, timeout):
            waiting.set()
            return original(predicate, timeout)

        with patch.object(manager._queue_space, "wait_for", side_effect=wait), ThreadPoolExecutor(1) as pool:
            producer = pool.submit(manager._record, "upbit", changed)
            self.assertTrue(waiting.wait(3))
            self.assertEqual(2, manager.snapshot()["brokers"]["upbit"]["queuedEvents"])
            self.assertEqual([first, changed], manager.drain("upbit"))
            producer.result(timeout=3)
        self.assertFalse(manager.has_queue_gap())
        self.assertEqual([], manager.drain("upbit"))

    def test_stop_wakes_full_queue_and_preserves_both_reports_for_review(self) -> None:
        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        first, last = {"event_id": "first"}, {"event_id": "last"}
        manager._events["upbit"] = deque([first], maxlen=1)
        waiting = threading.Event()
        original = manager._queue_space.wait_for

        def wait(predicate, timeout):
            waiting.set()
            return original(predicate, timeout)

        with (
            patch.object(manager, "_run_upbit", side_effect=lambda stop: manager._record("upbit", last)),
            patch.object(manager._queue_space, "wait_for", side_effect=wait),
        ):
            manager.start(["upbit"])
            try:
                self.assertTrue(waiting.wait(3))
            finally:
                status = manager.stop(timeout=1)
        self.assertFalse(status["running"])
        self.assertTrue(manager.has_queue_gap())
        with self.assertRaises(execution_stream_module.ExecutionStreamGap) as failure:
            manager.drain("upbit")
        self.assertEqual([first, last], failure.exception.rows)
        self.assertFalse(manager.has_queue_gap())

    def test_full_queue_does_not_lose_handoff_if_audit_write_fails(self) -> None:
        manager = ExecutionStreamManager(Path(self.enterContext(tempfile.TemporaryDirectory())))
        first, last = {"event_id": "first"}, {"event_id": "last"}
        manager._events["kis"] = deque([first], maxlen=1)
        with patch.object(manager, "_write_audit", side_effect=OSError("busy")), self.assertRaises(OSError):
            manager._record("kis", last)
        with self.assertRaises(execution_stream_module.ExecutionStreamGap) as failure:
            manager.drain("kis")
        self.assertEqual([first, last], failure.exception.rows)

    def test_journaled_binance_observer_does_not_wait_for_an_unused_consumer(self) -> None:
        manager = ExecutionStreamManager(
            Path(self.enterContext(tempfile.TemporaryDirectory())), binance_functional_stream_bridge=Mock()
        )
        manager._events["binance"] = deque([{"event_id": "earlier"}], maxlen=1)
        manager._record("binance", {"event_id": "later"})
        self.assertEqual([{"event_id": "later"}], manager.drain("binance"))
        self.assertFalse(manager.has_queue_gap())

    def test_failed_subscription_closes_socket_before_reconnect(self) -> None:
        with (
            patch.dict("os.environ", {
                "UPBIT_ACCESS_KEY": "stub", "UPBIT_SECRET_KEY": "stub",
                "BINANCE_API_KEY": "stub", "BINANCE_API_SECRET": "stub",
            }),
            patch.object(execution_stream_module, "upbit_websocket_token", return_value="stub"),
            patch.object(execution_stream_module, "binance_stream_subscription_params", return_value={}),
        ):
            manager = ExecutionStreamManager(Path("."))
            for broker in ("upbit", "binance"):
                with self.subTest(broker=broker):
                    socket = Mock()
                    socket.send.side_effect = ConnectionResetError("subscription failed")
                    manager._status[broker] = {"running": True, "connected": False}
                    stop = threading.Event()

                    def stop_on_retry(_timeout: float) -> None:
                        stop.set()
                        socket.close.assert_called_once_with()

                    with (
                        patch("websocket.create_connection", return_value=socket),
                        patch.object(stop, "wait", side_effect=stop_on_retry),
                    ):
                        manager._run(broker, stop)
                    self.assertEqual(1, manager._status[broker]["reconnectCount"])
                    self.assertIn("subscription failed", manager._status[broker]["lastError"])
                    self.assertFalse(manager._status[broker]["connected"])
                    socket.recv.assert_not_called()

    def test_binance_socket_closes_on_disconnect_journal_error(self) -> None:
        bridge = Mock()
        bridge.on_disconnect.side_effect = OSError("journal unavailable")
        manager = ExecutionStreamManager(Path("."), binance_functional_stream_bridge=bridge)
        stop = threading.Event()
        stop.set()
        with (
            patch.dict("os.environ", {"BINANCE_API_KEY": "stub", "BINANCE_API_SECRET": "stub"}),
            patch.object(execution_stream_module, "binance_stream_subscription_params", return_value={}),
            patch("websocket.create_connection") as create,
            self.assertRaisesRegex(OSError, "journal unavailable"),
        ):
            manager._run_binance(stop)
        create.return_value.close.assert_called_once_with()

    def test_peer_close_retires_private_transport_before_retry(self) -> None:
        with (
            patch.dict("os.environ", {
                "UPBIT_ACCESS_KEY": "stub", "UPBIT_SECRET_KEY": "stub",
                "BINANCE_API_KEY": "stub", "BINANCE_API_SECRET": "stub",
                "KIS_APP_KEY": "stub", "KIS_APP_SECRET": "stub", "KIS_HTS_ID": "stub",
            }, clear=True),
            patch.object(execution_stream_module, "GLOBAL_KIS_WEBSOCKET_OWNERS") as owners,
            patch.object(execution_stream_module, "GLOBAL_KIS_REST_LIMITERS"),
            patch.object(execution_stream_module, "binance_stream_subscription_params", return_value={}),
            patch.object(execution_stream_module, "_open_authenticated_broker_request") as rest,
        ):
            rest.side_effect = lambda *_a, **_k: io.BytesIO(b'{"approval_key":"test","listenKey":"test"}')
            for broker in ("upbit", "binance", "binance-futures", "kis"):
                with self.subTest(broker=broker):
                    manager = ExecutionStreamManager(Path("."))
                    manager._status[broker] = {"running": True, "connected": False}
                    stop = threading.Event()
                    socket = Mock(connected=False, sock=object())
                    socket.recv.side_effect = ["", AssertionError("read after CLOSE")]

                    def retry(_timeout):
                        stop.set()
                        socket.close.assert_called_once_with()
                        socket.shutdown.assert_called_once_with()
                        socket.recv.assert_called_once_with()

                    with (
                        patch("websocket.create_connection", return_value=socket),
                        patch.object(stop, "wait", side_effect=retry),
                    ):
                        manager._run(broker, stop)
                    self.assertFalse(manager._status[broker]["connected"])
                    self.assertEqual(1, manager._status[broker]["reconnectCount"])
                    self.assertEqual([], manager.drain(broker))
            owners.release.assert_called_once()

    def test_kis_approval_failure_releases_account_lock_before_next_owner(self) -> None:
        folder = self.enterContext(tempfile.TemporaryDirectory())
        owners = self.enterContext(KisWebSocketOwnershipRegistry(lock_dir=folder))
        other = self.enterContext(KisWebSocketOwnershipRegistry(lock_dir=folder))
        key = {"account_id": "123-01", "app_key_id": "sha256:" + hashlib.sha256(b"stub").hexdigest()}
        with (
            patch.dict("os.environ", {
                "KIS_APP_KEY": "stub", "KIS_APP_SECRET": "stub", "KIS_HTS_ID": "stub",
                "KIS_ACCOUNT_NO": "123", "KIS_ACCOUNT_PRODUCT_CODE": "01",
            }),
            patch.object(execution_stream_module, "GLOBAL_KIS_WEBSOCKET_OWNERS", owners),
            patch.object(execution_stream_module, "GLOBAL_KIS_REST_LIMITERS") as limits,
            patch.object(execution_stream_module, "_open_authenticated_broker_request", return_value=io.BytesIO(b"[]")) as rest,
            patch("websocket.create_connection") as connect,
        ):
            limits.get_approval.return_value.acquire.side_effect = [TimeoutError(), None]
            manager = ExecutionStreamManager(Path(folder))
            for expected in (TimeoutError, RuntimeError):
                with self.assertRaises(expected):
                    manager._run_kis(threading.Event())
                self.assertIsNone(owners.get(**key))
                other.claim(**key, owner_id="other", environment="LIVE")
                other.release(**key, owner_id="other")
            rest.assert_called_once()
            connect.assert_not_called()

    def test_close_error_still_releases_kis_owner_and_futures_listen_key(self) -> None:
        manager = ExecutionStreamManager(Path("."))
        manager._status = {"kis": {}, "binance-futures": {}}
        stop = threading.Event()
        stop.set()
        socket = Mock(connected=False, sock=None)
        socket.close.side_effect = OSError("after close")
        with (
            patch.dict("os.environ", {
                "KIS_APP_KEY": "stub", "KIS_APP_SECRET": "stub", "KIS_HTS_ID": "stub",
                "BINANCE_API_KEY": "stub",
            }, clear=True),
            patch.object(execution_stream_module, "GLOBAL_KIS_WEBSOCKET_OWNERS") as owners,
            patch.object(execution_stream_module, "GLOBAL_KIS_REST_LIMITERS"),
            patch.object(execution_stream_module, "_open_authenticated_broker_request") as rest,
            patch("websocket.create_connection", return_value=socket),
        ):
            rest.side_effect = lambda *_a, **_k: io.BytesIO(b'{"approval_key":"test","listenKey":"test"}')
            for runner in (manager._run_kis, manager._run_binance_futures):
                with self.assertRaisesRegex(OSError, "after close"):
                    runner(stop)
            socket.shutdown.assert_not_called()
            owners.release.assert_called_once()
            self.assertEqual(["POST", "POST", "DELETE"], [call.args[0].method for call in rest.call_args_list])

    def test_failed_futures_connection_does_not_delete_a_shared_listen_key(self) -> None:
        with (
            patch.dict("os.environ", {"BINANCE_API_KEY": "stub"}, clear=True),
            patch.object(execution_stream_module, "_open_authenticated_broker_request",
                         return_value=io.BytesIO(b'{"listenKey":"shared"}')) as rest,
            patch("websocket.create_connection", side_effect=ConnectionRefusedError()) as connect,
        ):
            with self.assertRaises(ConnectionRefusedError):
                ExecutionStreamManager(Path("."))._run_binance_futures(threading.Event())
            connect.assert_called_once()
            rest.assert_called_once()
            self.assertEqual("POST", rest.call_args.args[0].method)

    def test_private_and_market_kis_approval_calls_share_one_limiter(self) -> None:
        self.assertIs(
            execution_stream_module.GLOBAL_KIS_REST_LIMITERS,
            realtime_feeds.GLOBAL_KIS_REST_LIMITERS,
        )

    def test_private_execution_stream_limits_before_approval_http(self) -> None:
        order: list[str] = []
        registry = Mock()
        registry.get_approval.return_value.acquire.side_effect = (
            lambda: order.append("acquire")
        )
        response = Mock()
        response.read.return_value = b'{"approval_key":"approval"}'
        response.status = 200
        response.geturl.return_value = (
            "https://openapi.koreainvestment.com:9443/oauth2/Approval"
        )
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        opener = Mock()
        socket = Mock()
        stop = threading.Event()
        stop.set()

        def open_approval(*_args, **_kwargs):
            order.append("http")
            return response

        opener.open.side_effect = open_approval

        with (
            patch.object(
                execution_stream_module,
                "GLOBAL_KIS_REST_LIMITERS",
                registry,
            ),
            patch.dict(
                execution_stream_module.os.environ,
                {
                    "KIS_APP_KEY": "shared-app-key",
                    "KIS_APP_SECRET": "secret",
                    "KIS_HTS_ID": "user-id",
                },
                clear=False,
            ),
            patch(
                "live_trader.execution_streams.urllib.request.build_opener",
                return_value=opener,
            ) as build_opener,
            patch(
                "live_trader.execution_streams.urllib.request.urlopen",
            ) as default_urlopen,
            patch("websocket.create_connection", return_value=socket),
        ):
            manager = ExecutionStreamManager(Path("."))
            manager._status["kis"] = {
                "running": True,
                "connected": False,
                "lastEventAt": "",
                "lastError": "",
                "reconnectCount": 0,
            }
            manager._run_kis(stop)

        self.assertEqual(["acquire", "http"], order)
        registry.get_approval.assert_called_once_with("shared-app-key")
        build_opener.assert_called_once()
        self.assertIsInstance(
            build_opener.call_args.args[0],
            execution_stream_module._AuthenticatedBrokerNoRedirectHandler,
        )
        opener.open.assert_called_once_with(
            unittest.mock.ANY,
            timeout=10,
        )
        default_urlopen.assert_not_called()
        socket.close.assert_called_once()

    def test_authenticated_broker_redirects_never_reach_location_socket(self) -> None:
        redirect_location = "https://attacker.invalid/credential-capture"
        requests = (
            urllib.request.Request(
                "https://fapi.binance.com/fapi/v1/listenKey",
                data=b"",
                headers={"X-MBX-APIKEY": "binance-secret-key"},
                method="POST",
            ),
            urllib.request.Request(
                "https://fapi.binance.com/fapi/v1/listenKey",
                data=b"",
                headers={"X-MBX-APIKEY": "binance-secret-key"},
                method="PUT",
            ),
            urllib.request.Request(
                "https://fapi.binance.com/fapi/v1/listenKey",
                data=b"",
                headers={"X-MBX-APIKEY": "binance-secret-key"},
                method="DELETE",
            ),
            urllib.request.Request(
                "https://openapi.koreainvestment.com:9443/oauth2/Approval",
                data=b'{"appkey":"kis-key","secretkey":"kis-secret"}',
                headers={"content-type": "application/json"},
                method="POST",
            ),
        )

        for request in requests:
            for status in (301, 302, 307, 308):
                with self.subTest(method=request.method, status=status):
                    opened: list[tuple[str, bytes | None, dict[str, str]]] = []
                    opener = Mock()

                    def reject_redirect(candidate, *, timeout):
                        self.assertEqual(10, timeout)
                        opened.append(
                            (
                                candidate.full_url,
                                candidate.data,
                                dict(candidate.header_items()),
                            )
                        )
                        raise urllib.error.HTTPError(
                            candidate.full_url,
                            status,
                            "redirect",
                            {"Location": redirect_location},
                            io.BytesIO(),
                        )

                    opener.open.side_effect = reject_redirect
                    with (
                        patch(
                            "live_trader.execution_streams.urllib.request.build_opener",
                            return_value=opener,
                        ) as build_opener,
                        patch(
                            "live_trader.execution_streams.urllib.request.urlopen",
                        ) as default_urlopen,
                    ):
                        with self.assertRaisesRegex(
                            RuntimeError,
                            "redirect is forbidden",
                        ):
                            execution_stream_module._open_authenticated_broker_request(
                                request,
                                timeout=10,
                            )

                    build_opener.assert_called_once()
                    self.assertIsInstance(
                        build_opener.call_args.args[0],
                        execution_stream_module._AuthenticatedBrokerNoRedirectHandler,
                    )
                    default_urlopen.assert_not_called()
                    self.assertEqual(1, len(opened))
                    self.assertEqual(request.full_url, opened[0][0])
                    self.assertNotEqual(redirect_location, opened[0][0])
                    if request.full_url.startswith("https://fapi.binance.com"):
                        self.assertEqual(
                            "binance-secret-key",
                            {key.lower(): value for key, value in opened[0][2].items()}[
                                "x-mbx-apikey"
                            ],
                        )
                    else:
                        self.assertIn(b"kis-secret", opened[0][1] or b"")

    def test_authenticated_broker_response_requires_exact_effective_url(self) -> None:
        request = urllib.request.Request(
            "https://fapi.binance.com/fapi/v1/listenKey",
            headers={"X-MBX-APIKEY": "binance-secret-key"},
        )
        response = Mock(status=200)
        response.geturl.return_value = request.full_url
        opener = Mock()
        opener.open.return_value = response

        with (
            patch(
                "live_trader.execution_streams.urllib.request.build_opener",
                return_value=opener,
            ),
            patch(
                "live_trader.execution_streams.urllib.request.urlopen",
            ) as default_urlopen,
        ):
            opened = execution_stream_module._open_authenticated_broker_request(
                request,
                timeout=10,
            )

        self.assertIs(response, opened)
        response.close.assert_not_called()
        default_urlopen.assert_not_called()

        changed_response = Mock(status=200)
        changed_response.geturl.return_value = "https://attacker.invalid/changed"
        changed_opener = Mock()
        changed_opener.open.return_value = changed_response
        with patch(
            "live_trader.execution_streams.urllib.request.build_opener",
            return_value=changed_opener,
        ):
            with self.assertRaisesRegex(RuntimeError, "response URL changed"):
                execution_stream_module._open_authenticated_broker_request(
                    request,
                    timeout=10,
                )
        changed_response.close.assert_called_once_with()

    def test_all_credentialed_execution_http_calls_use_owned_opener(self) -> None:
        binance_source = inspect.getsource(
            ExecutionStreamManager._run_binance_futures
        )
        kis_source = inspect.getsource(ExecutionStreamManager._run_kis)

        self.assertNotIn("urllib.request.urlopen", binance_source)
        self.assertNotIn("urllib.request.urlopen", kis_source)
        self.assertEqual(
            3,
            binance_source.count("_open_authenticated_broker_request("),
        )
        self.assertEqual(
            1,
            kis_source.count("_open_authenticated_broker_request("),
        )

    def test_binance_futures_rejects_foreign_origins_before_any_socket(self) -> None:
        configurations = (
            {
                "BINANCE_FUTURES_BASE_URL": "https://attacker.invalid",
                "BINANCE_FUTURES_STREAM_URL": (
                    execution_stream_module._BINANCE_FUTURES_PRIVATE_STREAM_BASE
                ),
            },
            {
                "BINANCE_FUTURES_BASE_URL": (
                    execution_stream_module._BINANCE_FUTURES_PRIVATE_REST_BASE
                ),
                "BINANCE_FUTURES_STREAM_URL": "wss://attacker.invalid/ws",
            },
        )

        for configured in configurations:
            with self.subTest(configured=configured):
                environment = {
                    "BINANCE_API_KEY": "binance-secret-key",
                    **configured,
                }
                with (
                    patch.dict(
                        execution_stream_module.os.environ,
                        environment,
                        clear=False,
                    ),
                    patch(
                        "live_trader.execution_streams.urllib.request.build_opener",
                    ) as build_opener,
                    patch(
                        "live_trader.execution_streams.urllib.request.urlopen",
                    ) as default_urlopen,
                    patch("websocket.create_connection") as websocket_open,
                ):
                    manager = ExecutionStreamManager(Path("."))
                    with self.assertRaisesRegex(
                        RuntimeError,
                        "official production endpoint",
                    ):
                        manager._run_binance_futures(threading.Event())

                build_opener.assert_not_called()
                default_urlopen.assert_not_called()
                websocket_open.assert_not_called()

    def test_market_feed_limits_before_approval_fetch(self) -> None:
        order: list[str] = []
        registry = Mock()
        registry.get_approval.return_value.acquire.side_effect = (
            lambda: order.append("acquire")
        )
        socket = Mock()

        def approval_fetcher(_url, _payload):
            order.append("http")
            return {"approval_key": "approval"}

        feed = KisWebSocketClosedBarFeed(
            (
                FeedSubscription(
                    "KRX:005930",
                    "005930.KS",
                    "1m",
                ),
            ),
            app_key="shared-app-key",
            app_secret="secret",
            approval_fetcher=approval_fetcher,
        )
        with (
            patch.object(
                realtime_feeds,
                "GLOBAL_KIS_REST_LIMITERS",
                registry,
            ),
            patch("websocket.create_connection", return_value=socket),
        ):
            feed.connect()
            feed.disconnect()

        self.assertEqual(["acquire", "http"], order)
        registry.get_approval.assert_called_once_with("shared-app-key")

    def test_owned_kis_stream_stops_without_stopping_shared_peer(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manager = ExecutionStreamManager(Path(temporary))
            started = {
                "kis": threading.Event(),
                "upbit": threading.Event(),
            }

            def fake_run(broker_id, stop_event):
                started[broker_id].set()
                stop_event.wait(2.0)

            with patch.object(manager, "_run", side_effect=fake_run):
                manager.start(("kis", "upbit"))
                self.assertTrue(started["kis"].wait(1.0))
                self.assertTrue(started["upbit"].wait(1.0))
                snapshot = manager.stop_brokers(("kis",), timeout=1.0)

                self.assertFalse(snapshot["brokers"]["kis"]["running"])
                self.assertTrue(snapshot["brokers"]["upbit"]["running"])
                manager.stop(timeout=1.0)

    def test_mux_sink_records_domestic_notice_and_rejects_malformed_frame(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manager = ExecutionStreamManager(Path(temporary))
            fields = [""] * 26
            fields[2] = "12345"
            fields[4] = "02"
            fields[8] = "005930"
            fields[9] = "1"
            fields[10] = "70000"
            fields[11] = "090001"
            fields[12] = "0"
            fields[13] = "1"
            fields[19] = "1"

            event = manager.ingest_kis_domestic_fields(
                "H0STCNI0",
                tuple(fields),
            )

            self.assertEqual("kis", event["broker_id"])
            self.assertEqual("005930.KS", event["symbol"])
            self.assertEqual([event], manager.drain("kis"))
            with self.assertRaisesRegex(ValueError, "malformed"):
                manager.ingest_kis_domestic_fields(
                    "H0STCNI0",
                    ("too", "short"),
                )
            with self.assertRaisesRegex(ValueError, "unsupported"):
                manager.ingest_kis_domestic_fields(
                    "H0GSCNI0",
                    tuple(fields),
                )

    def test_binance_subscription_uses_server_adjusted_timestamp(self) -> None:
        with patch("live_trader.execution_streams.refresh_binance_time_offset") as refresh, patch(
            "live_trader.execution_streams.binance_timestamp_ms",
            return_value=1700000005123,
        ):
            params = binance_stream_subscription_params("key", "secret")

        refresh.assert_called_once_with()
        self.assertEqual(1700000005123, params["timestamp"])
        expected = hmac.new(
            b"secret",
            b"apiKey=key&timestamp=1700000005123",
            hashlib.sha256,
        ).hexdigest()
        self.assertEqual(expected, params["signature"])

    def test_binance_execution_report_normalizes_fill(self) -> None:
        event = parse_binance_execution_report({
            "subscriptionId": 0,
            "event": {
                "e": "executionReport", "E": 1700000000123, "s": "BTCUSDT", "c": "client-1",
                "S": "BUY", "x": "TRADE", "X": "FILLED", "i": 42, "l": "0.01", "L": "43000", "n": "0.00001", "t": 7,
            },
        })
        self.assertIsNotNone(event)
        self.assertEqual("binance", event["broker_id"])
        self.assertEqual("filled", event["state"])
        self.assertEqual("42", event["broker_order_id"])
        self.assertEqual(0.01, event["quantity"])

    def test_supplied_zero_is_valid_even_with_a_nonzero_fallback(self) -> None:
        spot = parse_binance_execution_report(dict(
            e="executionReport", i=1, X="NEW", l=0, L=0, n=0,
            lastExecutedQuantity=7, lastExecutedPrice=8, commissionAmount=9,
        ))
        futures = execution_stream_module.parse_binance_futures_order_update(dict(
            e="ORDER_TRADE_UPDATE", o=dict(i=1, X="NEW", l=0, L=0, ap=8, n=0),
        ))
        upbit = parse_upbit_my_order(dict(
            type="myOrder", uuid="up", state="wait", executed_volume=0, paid_fee=0,
            avg_price=0, avgPrice=8,
        ))
        for event in (spot, futures, upbit):
            with self.subTest(broker=event["broker_id"]):
                self.assertNotIn("invalid_execution_amount", event)
                self.assertEqual((0, 0, 0), (event["quantity"], event["price"], event["fee"]))
        self.assertTrue(spot["actual_fee_observed"])

    def test_malformed_wire_amounts_remain_identifiable_after_parsing(self) -> None:
        for invalid in ("abc", "NaN", "-Infinity", [], {}):
            with self.subTest(invalid=invalid):
                spot = parse_binance_execution_report(dict(e="executionReport", i=1, l=invalid))
                futures = execution_stream_module.parse_binance_futures_order_update(dict(
                    e="ORDER_TRADE_UPDATE", o=dict(i=1, n=invalid),
                ))
                upbit = parse_upbit_my_order(dict(
                    type="myOrder", uuid="up", state="trade", remaining_volume=invalid,
                ))
                for event in (spot, futures, upbit):
                    self.assertTrue(event["invalid_execution_amount"])
                    json.dumps(event, allow_nan=False)

    def test_execution_log_rotates_with_bounded_backups(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manager = ExecutionStreamManager(Path(temporary), log_max_bytes=1024, log_backup_count=2)
            manager._status["upbit"] = {"lastEventAt": ""}
            for index in range(30):
                manager._record("upbit", {"event_id": f"event-{index}", "occurred_at": "now", "detail": "x" * 120})
            log_dir = Path(temporary) / "logs"
            self.assertTrue((log_dir / "broker_execution_stream.jsonl").exists())
            self.assertTrue((log_dir / "broker_execution_stream.jsonl.1").exists())
            self.assertFalse((log_dir / "broker_execution_stream.jsonl.3").exists())

    def test_upbit_jwt_is_hs512_and_signature_is_valid(self) -> None:
        token = upbit_websocket_token("access", "secret", "fixed-nonce")
        header, payload, signature = token.split(".")
        decoded_header = json.loads(base64.urlsafe_b64decode(header + "=="))
        decoded_payload = json.loads(base64.urlsafe_b64decode(payload + "=="))
        expected = base64.urlsafe_b64encode(
            hmac.new(b"secret", f"{header}.{payload}".encode(), hashlib.sha512).digest()
        ).rstrip(b"=").decode()
        self.assertEqual("HS512", decoded_header["alg"])
        self.assertEqual("fixed-nonce", decoded_payload["nonce"])
        self.assertEqual(expected, signature)

    def test_upbit_my_order_normalizes_fill(self) -> None:
        event = parse_upbit_my_order({
            "type": "myOrder", "uuid": "broker-id", "identifier": "client-id", "code": "KRW-BTC",
            "ask_bid": "BID", "state": "done", "executed_volume": "0.1", "trade_price": "100",
        })
        self.assertIsNotNone(event)
        self.assertEqual("filled", event["state"])
        self.assertEqual("BUY", event["side"])
        self.assertEqual(0.1, event["quantity"])
        self.assertEqual("cumulative", event["quantity_mode"])

    def test_upbit_trade_exposes_delta_with_cumulative_watermarks(self) -> None:
        event = parse_upbit_my_order({
            "type": "myOrder",
            "uuid": "broker-id",
            "identifier": "client-id",
            "code": "KRW-BTC",
            "ask_bid": "BID",
            "state": "trade",
            "trade_uuid": "trade-2",
            "volume": "0.1",
            "remaining_volume": "0.1",
            "executed_volume": "0.2",
            "price": "200",
            "avg_price": "150",
            "trade_fee": "0.02",
            "paid_fee": "0.03",
        })

        self.assertIsNotNone(event)
        self.assertEqual("partially_filled", event["state"])
        self.assertEqual("upbit:broker-id:trade-2:trade", event["event_id"])
        self.assertEqual(0.1, event["quantity"])
        self.assertEqual(0.02, event["fee"])
        self.assertEqual("delta", event["quantity_mode"])
        self.assertEqual("delta", event["fee_mode"])
        self.assertEqual(0.2, event["cumulative_quantity"])
        self.assertEqual(0.03, event["cumulative_fee"])

    def test_kis_domestic_execution_normalizes_fill(self) -> None:
        fields = ["customer", "account", "order-1", "", "02", "", "", "", "069500", "2", "35000", "090001", "0", "2"] + [""] * 12
        fields[19] = "1"
        event = parse_kis_domestic_execution(fields)
        self.assertIsNotNone(event)
        self.assertEqual("069500.KS", event["symbol"])
        self.assertEqual("partially_filled", event["state"])
        self.assertIs(event["terminal"], False)
        self.assertEqual(2.0, event["quantity"])

    def test_kis_overseas_execution_normalizes_official_25_columns(self) -> None:
        fields = [""] * 25
        fields[2] = "order-us-1"
        fields[4] = "02"
        fields[7] = "AAPL"
        fields[8] = "1"
        fields[9] = "003276900"
        fields[10] = "160001"
        fields[11] = "0"
        fields[12] = "2"
        fields[18] = "6"
        event = parse_kis_overseas_execution(fields)
        self.assertIsNotNone(event)
        self.assertEqual("AAPL", event["symbol"])
        self.assertEqual("partially_filled", event["state"])
        self.assertIs(event["terminal"], False)
        self.assertEqual(327.69, event["price"])

    def test_new_fill_queues_telegram_with_ledger_position(self) -> None:
        event = {
            "broker_id": "binance",
            "event_id": "trade-telegram-1",
            "order_id": "client-1",
            "broker_order_id": "broker-1",
            "symbol": "BTCUSDT",
            "side": "BUY",
            "quantity": 0.001,
            "price": 50_000,
            "fee": 0.01,
            "state": "filled",
            "occurred_at": "2026-07-25T00:00:00Z",
            "raw": {},
        }
        with patch.object(state.PROGRAM_LEDGER, "position_rows", return_value=[
            {"broker_id": "binance", "symbol": "BTCUSDT", "quantity": 0.002, "value": 100, "currency": "USDT"}
        ]), patch.object(state.PROGRAM_LEDGER, "cash_rows", return_value=[
            {"broker_id": "binance", "cash": 20, "currency": "USDT"}
        ]), patch.object(state.TELEGRAM_DISPATCHER, "send_async", return_value=True) as send:
            count = state.notify_new_live_fills([event], set())

        self.assertEqual(1, count)
        send.assert_called_once()
        message = send.call_args.args[0]
        self.assertIn("BTCUSDT", message)
        self.assertIn("0.001 → 0.002", message)
        self.assertEqual(
            "live-order:binance:broker-1",
            send.call_args.kwargs["message_key"],
        )
        self.assertTrue(send.call_args.kwargs["message_final"])


if __name__ == "__main__":
    unittest.main()
