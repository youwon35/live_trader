from unittest import TestCase
from unittest.mock import patch
from urllib.request import ProxyHandler, Request, build_opener

from live_trader import execution_streams, live_adapters


class PrivateOpenerTests(TestCase):
    def test_rejected_dispatch_releases_handlers_without_opening_a_connection(self):
        opener = build_opener(ProxyHandler({}), live_adapters._KisTradingNoRedirectHandler())
        with patch.object(live_adapters, "_guard_kis_owned_http_edge", return_value="READ"), \
                patch.object(live_adapters, "_consume_kis_http_dispatch", side_effect=ValueError("blocked")), \
                patch("urllib.request.build_opener", return_value=opener), \
                patch.object(opener, "open") as send:
            with self.assertRaisesRegex(ValueError, "blocked"):
                live_adapters.http_json("GET", "https://example.invalid/quote",
                                        body=None, headers={}, timeout_seconds=1)
        send.assert_not_called()
        self.assertFalse(any(h.parent is opener for h in opener.handlers))

    def test_stream_timeout_keeps_the_original_error_and_does_not_retry(self):
        opener = build_opener(ProxyHandler({}), execution_streams._AuthenticatedBrokerNoRedirectHandler())
        with patch("urllib.request.build_opener", return_value=opener), \
                patch.object(opener, "open", side_effect=TimeoutError("disconnected")) as send:
            with self.assertRaisesRegex(TimeoutError, "disconnected"):
                execution_streams._open_authenticated_broker_request(
                    Request("https://example.invalid/stream"), timeout=1)
        send.assert_called_once()
        self.assertFalse(any(h.parent is opener for h in opener.handlers))
