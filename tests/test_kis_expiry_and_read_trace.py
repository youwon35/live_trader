"""Offline recovery checks. No secrets, account profiles or network."""
from datetime import datetime, timedelta, timezone
from io import BytesIO
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from live_trader import live_adapters as live, read_only_account as ro

NOW = 1800000000.0
SETTINGS = {"KIS_APP_KEY": "fixture-app", "KIS_APP_SECRET": "fixture-secret"}
PATH = "/uapi/domestic-stock/v1/trading/inquire-balance"
EXPIRED = {"rt_cd": "1", "msg_cd": "EGW00123"}
TOKEN = {"access_token": "first", "expires_in": 86400}


def kst(offset):
    return datetime.fromtimestamp(NOW + offset, timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


class ExpiryTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(ro._TOKEN_CACHE, {}, clear=True))
        self.enterContext(patch.object(ro.ReadOnlyBrokerReader, "_pace_kis"))
        self.enterContext(patch.dict(live._KIS_TOKEN_CACHE, {}, clear=True))
        self.enterContext(patch.object(live, "env_value", side_effect=lambda key: SETTINGS.get(key, "")))
        self.enterContext(patch.object(live, "missing_env", return_value=[]))
        self.authority = self.enterContext(patch.object(live, "require_kis_token_authority"))
        self.clock = self.enterContext(patch.object(ro.time, "time", return_value=NOW))
        self.sender = self.enterContext(patch.object(live, "_send_kis_http_json"))
        self.transport = Mock()
        self.reader = ro.ReadOnlyBrokerReader(SETTINGS, transport=self.transport)

    def test_reused_token_cannot_outlive_earlier_server_expiration_after_wake(self):
        first = dict(TOKEN, access_token_token_expired=kst(125))
        next_token = dict(TOKEN, access_token="next")
        self.transport.request.side_effect = [(first, {}), (next_token, {})]
        self.sender.side_effect = [{"json": first}, {"json": next_token}]
        for delta, expected in [(0, "first"), (45, "first"), (70, "next")]:
            # Wall time advanced, but the elapsed-time clock barely moved.
            self.clock.return_value = NOW + delta
            self.assertEqual(expected, self.reader._kis_token())
            self.assertEqual(expected, live.issue_kis_access_token())
        self.assertEqual(2, self.transport.request.call_count)
        self.assertEqual(2, self.sender.call_count)
        self.assertEqual(3, self.authority.call_count)

    def test_already_expired_and_malformed_values_never_enter_either_cache(self):
        for fields in ({"access_token_token_expired": kst(-1)}, {"access_token_token_expired": "bad"},
                       {"expires_in": False}, {"expires_in": 0}, {"expires_in": float("inf")},
                       {"access_token": " "}, {"access_token": True}, EXPIRED):
            with self.subTest(fields=fields):
                self.transport.request.return_value = ({**TOKEN, **fields}, {})
                self.sender.return_value = {"json": {**TOKEN, **fields}}
                with self.assertRaises(ro.ReadFailure):
                    self.reader._kis_token()
                with self.assertRaises(RuntimeError):
                    live.issue_kis_access_token()
                self.assertFalse(ro._TOKEN_CACHE)
                self.assertFalse(live._KIS_TOKEN_CACHE.get("token"))

    def test_prepared_rejection_does_not_replay_or_invalidate_newer_token(self):
        self.sender.side_effect = [
            {"json": TOKEN}, {"statusCode": 401, "json": {}},
            {"json": dict(TOKEN, access_token="new")}, {"statusCode": 200, "json": EXPIRED},
        ]
        prepared = live.PreparedRequest("kis", "GET", live.KIS_LIVE_BASE_URL + PATH, PATH,
                                        {"Authorization": "Bearer " + live.issue_kis_access_token()},
                                        {}, None, {}, [])
        with patch.object(live, "_guard_kis_owned_http_edge") as guard:
            for _ in range(2):
                live.send_prepared_request(prepared)
                self.assertEqual("new", live.issue_kis_access_token())
            self.assertEqual(2, guard.call_count)
        self.assertEqual(["POST", "GET", "POST", "GET"],
                         [call.args[0] for call in self.sender.call_args_list])

    def test_read_rejection_drops_only_that_token_without_replaying_get(self):
        issued = dict(TOKEN, access_token="new")
        self.transport.request.side_effect = [(TOKEN, {}), (EXPIRED, {}), (issued, {}), (EXPIRED, {})]
        self.assertEqual("first", self.reader._kis_token())
        for _ in range(2):
            with self.assertRaises(ro.ReadFailure):
                self.reader._get("kis", PATH, headers={"authorization": "Bearer first"})
            self.assertEqual("new", self.reader._kis_token())
        self.assertEqual(["POST", "GET", "POST", "GET"],
                         [c.args[1] for c in self.transport.request.call_args_list])

    def test_http_rejections_are_classified_without_leaking_or_retrying(self):
        for code, raw, expired in [(401, b"", True), (403, b'{"msg_cd":"EGW00123"}', True),
                                   (500, b'{"msg_cd":"EGW00123"}', True),
                                   (403, b'{"msg_cd":"EGW00201"}', False), (503, b"bad", False)]:
            with self.subTest(code=code, raw=raw):
                ro._TOKEN_CACHE.clear()
                self.transport.request.return_value = (TOKEN, {})
                self.reader._kis_token()
                t = ro.ReadOnlyTransport()
                t.opener = Mock()
                err = HTTPError("https://example.invalid", code, "masked", {}, BytesIO(raw))
                t.opener.open.side_effect = err
                reader = ro.ReadOnlyBrokerReader(SETTINGS, transport=t)
                with self.assertRaises(ro.ReadFailure) as failure:
                    reader._get("kis", PATH, headers={"authorization": "Bearer first",
                                                     "tr_id": ro.KIS_TR_IDS[PATH]})
                self.assertNotIn("first", str(failure.exception))
                self.assertEqual(expired, not bool(ro._TOKEN_CACHE))
                t.opener.open.assert_called_once()
                self.assertTrue(err.closed)

    def test_transport_diagnostic_events_are_bounded_across_long_polling(self):
        from contextlib import nullcontext
        t = ro.ReadOnlyTransport()
        t.opener = Mock()
        t.opener.open.side_effect = lambda *a, **k: (_ for _ in ()).throw(TimeoutError())
        with patch.object(ro, "critical_request_scope", return_value=nullcontext()):
            for _ in range(1300):
                with self.assertRaises(ro.ReadFailure):
                    t.request("upbit", "GET", "/v1/accounts")
        self.assertLessEqual(len(t.events), 1024)
        self.assertEqual("UNAVAILABLE", t.events[-1]["status"])
        self.assertEqual(1300, t.opener.open.call_count)
