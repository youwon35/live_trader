from email.message import Message
from io import BytesIO
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from live_trader.functional_http_session import APP_SESSION_COOKIE, CSRF_HEADER, FunctionalHttpSessionAuthority
from live_trader.server import LiveTraderHandler


class MutationBoundaryTests(unittest.TestCase):
    def handler(self, body, *, content_type="application/json", trusted=True):
        authority = FunctionalHttpSessionAuthority.mint(host="127.0.0.1", port=18795)
        handler = object.__new__(LiveTraderHandler)
        handler.path = "/api/risk-setting"
        handler.client_address = ("127.0.0.1", 45555)
        handler.server = SimpleNamespace(functional_http_session_authority=authority)
        handler.headers = Message()
        handler.headers["Host"] = authority.expected_host_header
        handler.headers["Origin"] = authority.expected_origin
        handler.headers["Content-Type"] = content_type
        handler.headers["Content-Length"] = str(len(body))
        if trusted:
            handler.headers["Cookie"] = f"{APP_SESSION_COOKIE}={authority.app_session_token}"
            handler.headers[CSRF_HEADER] = authority.csrf_token
        handler.rfile = BytesIO(body)
        handler.send_json = Mock()
        handler._send_functional_http_denial = Mock()
        return handler

    def test_missing_session_does_not_read_or_dispatch_mutation(self):
        handler = self.handler(b'{"name":"daily_loss_pct","value":2}', trusted=False)
        with patch("live_trader.server.state.set_risk_setting") as setter:
            handler.do_POST()
        self.assertEqual(handler.rfile.tell(), 0)
        handler._send_functional_http_denial.assert_called_once()
        setter.assert_not_called()

    def test_malformed_or_wrong_media_type_fails_before_setter(self):
        for body, content_type, status in ((b"[]", "application/json", 400), (b"{}", "text/plain", 415)):
            with self.subTest(status=status), patch("live_trader.server.state.set_risk_setting") as setter:
                handler = self.handler(body, content_type=content_type)
                handler.do_POST()
                self.assertEqual(handler.send_json.call_args.kwargs["status"], status)
                setter.assert_not_called()

    def test_valid_native_session_reaches_existing_risk_setter(self):
        handler = self.handler(b'{"name":"daily_loss_pct","value":2}')
        with patch("live_trader.server.state.set_risk_setting", return_value={"ok": True}) as setter:
            handler.do_POST()
        setter.assert_called_once_with("daily_loss_pct", 2)
