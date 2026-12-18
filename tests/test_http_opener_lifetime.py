from unittest import TestCase
from unittest.mock import patch
from urllib.request import ProxyHandler, Request, build_opener

from live_trader import execution_streams, live_adapters, read_only_account
from live_trader import kis_domestic_functional_get_client as kis_get


class PrivateOpenerTests(TestCase):
    def test_idle_or_rejected_statement_poll_builds_no_http_director(self):
        with patch("urllib.request.build_opener") as build:
            for _ in range(160):
                transport = read_only_account.ReadOnlyTransport(statements=True)
                with self.assertRaises(read_only_account.ReadBoundaryError):
                    transport.request("kis", "POST", "/not-an-account-endpoint")
        build.assert_not_called()

    def test_read_director_is_private_reused_and_released_without_cyclic_gc(self):
        import weakref
        from concurrent.futures import ThreadPoolExecutor

        transport = read_only_account.ReadOnlyTransport()
        reference = weakref.ref(transport)
        with ThreadPoolExecutor(max_workers=4) as pool:
            directors = list(pool.map(lambda _: transport.opener, range(16)))
        director = directors[0]
        self.assertTrue(all(item is director for item in directors))
        self.assertTrue(any(isinstance(h, read_only_account.NoRedirect) for h in director.handlers))
        self.assertTrue(all(h.parent is director for h in director.handlers))
        other = read_only_account.ReadOnlyTransport()
        self.assertIsNot(other.opener, director)
        del transport
        self.assertIsNone(reference())
        self.assertFalse(any(h.parent is director for h in director.handlers))
        self.assertTrue(all(h.parent is other.opener for h in other.opener.handlers))

    def test_injected_director_is_not_owned_by_reader(self):
        director = build_opener(ProxyHandler({}))
        self.addCleanup(lambda: [h.add_parent(None) for h in director.handlers])
        transport = read_only_account.ReadOnlyTransport()
        transport.opener = director
        self.assertIs(director, transport.opener)
        del transport
        self.assertTrue(all(h.parent is director for h in director.handlers))

    def test_kis_one_shot_read_timeout_releases_director_and_does_not_retry(self):
        director = build_opener(ProxyHandler({}), kis_get._NoRedirectHandler())
        with patch("urllib.request.build_opener", return_value=director), \
                patch.object(director, "open", side_effect=TimeoutError()) as send:
            with self.assertRaises(kis_get.KisDomesticFunctionalGetBlocked):
                kis_get._owned_no_redirect_json_request(
                    "GET", "https://openapi.koreainvestment.com:9443" + next(iter(kis_get._ROUTES)).endpoint,
                    body=None, headers={}, timeout_seconds=1,
                )
        send.assert_called_once()
        self.assertFalse(any(h.parent is director for h in director.handlers))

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
