from base64 import urlsafe_b64decode
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
import hashlib
import hmac
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, unquote, urlsplit

from trading_runtime.portfolio_account_ledger import read_account_ledger
from trading_runtime.portfolio_statement_collection import StatementCollector
from trading_runtime.upbit_statement import read_upbit_wallet

from live_trader import brokers, state
from live_trader.portfolio_management import PortfolioManagementReads
from live_trader.read_only_account import ReadBoundaryError, ReadFailure, ReadOnlyTransport, runtime_settings
from live_trader.statement_reads import _StatementReader
from test_kis_domestic_order_truth import _complete_payload, _read_authority_snapshot


_KST = timezone(timedelta(hours=9))
_KEY = "fake-live-upbit-key"
_SECRET = "fake-live-upbit-secret"
_POCKET = "00000000-0000-4000-8000-000000000001"


def _decode_base64(value):
    return urlsafe_b64decode(value + "=" * (-len(value) % 4))


class _Response:
    def __init__(self, url, payload, status=200, headers=None):
        self.url = url
        self.value = payload
        self.status = status
        self.headers = headers or {}

    def geturl(self):
        return self.url

    def read(self, limit):
        return json.dumps(self.value).encode()[:limit]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None


class FakeUpbit:
    def __init__(self, when):
        self.when = when
        self.free = "95"
        self.deny_withdrawals = False
        self.paths = []
        self.nonces = set()
        self.background_scopes = []

    def now(self):
        return self.when

    def balance(self):
        return [{"currency": "KRW", "balance": self.free, "locked": "5"}]

    def router(self, request, **_kwargs):
        assert (request.provider, request.method, request.endpoint) == ("upbit", "GET", "/v1/accounts")
        return {"ok": True, "json": self.balance()}

    @contextmanager
    def background(self, provider, timeout_seconds):
        self.background_scopes.append((provider, timeout_seconds))
        yield

    def open(self, request, *, timeout):
        url = urlsplit(request.full_url)
        assert request.get_method() == "GET" and request.data is None
        assert url.scheme == "https" and url.netloc == "api.upbit.com" and 0 < timeout <= 3
        scheme, jwt = request.get_header("Authorization").split()
        header, claims, signature = jwt.split(".")
        expected = hmac.new(_SECRET.encode(), f"{header}.{claims}".encode(), hashlib.sha512).digest()
        assert scheme == "Bearer" and json.loads(_decode_base64(header))["alg"] == "HS512"
        assert hmac.compare_digest(_decode_base64(signature), expected)
        info = json.loads(_decode_base64(claims))
        assert info["access_key"] == _KEY and info["nonce"] not in self.nonces
        self.nonces.add(info["nonce"])
        if url.query:
            assert info["query_hash"] == hashlib.sha512(unquote(url.query).encode()).hexdigest()
        self.paths.append(url.path)
        if url.path == "/v1/pockets":
            return _Response(request.full_url, [{"uuid": _POCKET, "type": "main", "name": "synthetic private label"}])
        if url.path == "/v1/accounts":
            return _Response(request.full_url, self.balance())
        if url.path == "/v1/pockets/universal_transfers":
            assert "%3A" in url.query and "start_time" in url.query and "end_time" in url.query
            return _Response(request.full_url, [])
        if url.path == "/v1/deposits" or url.path == "/v1/withdraws":
            withdrawal = url.path == "/v1/withdraws"
            if withdrawal and self.deny_withdrawals:
                return _Response(request.full_url, {"error": {"name": "out_of_scope"}}, 403)
            done = self.event_at + timedelta(seconds=30 if withdrawal else 0)
            return _Response(request.full_url, [{
                "type": "withdraw" if withdrawal else "deposit", "currency": "KRW",
                "uuid": "00000000-0000-4000-8000-00000000000" + ("2" if withdrawal else "3"),
                "created_at": (done - timedelta(seconds=10)).astimezone(_KST).isoformat(),
                "done_at": done.astimezone(_KST).isoformat(), "state": "DONE" if withdrawal else "ACCEPTED",
                "fee": "0", "amount": "10" if withdrawal else "60", "transaction_type": "default",
            }])
        raise AssertionError(f"unexpected statement endpoint {url.path}")


class StatementReadsTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict("os.environ", {
            "UPBIT_ACCESS_KEY": _KEY, "UPBIT_SECRET_KEY": _SECRET, "UPBIT_BASE_URL": "https://api.upbit.com",
            "BINANCE_API_KEY": "", "BINANCE_API_SECRET": "", "KIS_APP_KEY": "", "TOSS_CLIENT_ID": "",
            "TRADING_SYSTEM_PORTFOLIO_MANAGER_DIR": str(self.directory),
        }))

    def _upbit_refresh_twice(self, *, incomplete):
        end = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=1)
        opening = end - timedelta(minutes=10)
        broker = FakeUpbit(opening)
        broker.event_at = opening + timedelta(minutes=3)
        collector = StatementCollector("live_trader", clock=broker.now, retry=timedelta(minutes=1))
        readings = PortfolioManagementReads(statement_collector=collector)
        with patch.object(brokers, "send_prepared_request", side_effect=broker.router), \
             patch("live_trader.read_only_account.urllib.request.build_opener", return_value=broker), \
             patch("live_trader.read_only_account.background_request_slot", side_effect=broker.background), \
             patch("trading_runtime.upbit_statement.read_upbit_wallet", side_effect=lambda fetch: read_upbit_wallet(fetch, now=broker.now)), \
             patch.object(state, "PORTFOLIO_MANAGEMENT_READS", readings):
            router = brokers.LiveBrokerRouter()
            state.fetch_broker_snapshots(router, ("upbit",))
            self.assertEqual(broker.paths, [])
            state.fetch_broker_snapshots(router, ("upbit",), collect_statements=True)
            self.assertTrue(collector.wait(4))
            broker.when, broker.free, broker.deny_withdrawals = end, "155", incomplete
            state.fetch_broker_snapshots(router, ("upbit",), collect_statements=True)
            self.assertTrue(collector.wait(4))
        self.assertIn("/v1/deposits", broker.paths)
        self.assertIn("/v1/withdraws", broker.paths)
        self.assertIn("/v1/pockets/universal_transfers", broker.paths)
        self.assertEqual(broker.background_scopes, [("upbit", 3)] * len(broker.paths))
        for path in self.directory.glob("*.json"):
            contents = path.read_text(encoding="utf-8")
            for value in (_KEY, _SECRET, _POCKET, "synthetic private label"):
                self.assertNotIn(value, contents)
        return read_account_ledger(self.directory)["periods"][0]

    def test_live_refresh_collects_signed_pocket_statement_and_publishes_measured_period(self):
        period = self._upbit_refresh_twice(incomplete=False)
        self.assertEqual(period["status"], "MEASURED")
        self.assertEqual((period["initialEquity"], period["finalEquity"], period["netPnl"]), ("100", "160", "10"))
        self.assertEqual((period["externalDeposits"], period["externalWithdrawals"], period["internalNet"]), ("60", "10", "0"))

    def test_live_refresh_keeps_missing_statement_unverified(self):
        period = self._upbit_refresh_twice(incomplete=True)
        self.assertEqual(period["status"], "UNVERIFIED")
        self.assertNotIn("netPnl", period)
        self.assertIn("BROKER_READ_FAILED", period["collection"]["missing"])

    def test_statement_transport_rejects_order_method_routes_and_alternate_origin(self):
        transport = ReadOnlyTransport(statements=True)
        with self.assertRaises(ReadBoundaryError):
            transport.request("upbit", "POST", "/v1/deposits", body={})
        with self.assertRaises(ReadBoundaryError):
            transport.request("upbit", "GET", "/v1/orders")
        with self.assertRaises(ReadBoundaryError):
            ReadOnlyTransport().request("upbit", "GET", "/v1/deposits")
        with self.assertRaisesRegex(ReadFailure, "CONFIGURED_ORIGIN_BLOCKED"):
            _StatementReader({**runtime_settings(), "UPBIT_BASE_URL": "https://example.invalid"},
                             lambda: True).upbit("/v1/deposits", {})
        with self.assertRaisesRegex(ReadFailure, "STATEMENT_SETTINGS_CHANGED"):
            _StatementReader(runtime_settings(), lambda: False).upbit("/v1/deposits", {})

    def test_binance_statement_reads_bind_the_wire_query_to_each_official_host(self):
        secret = "fake-binance-statement-secret"
        paths = []

        class FakeBinance:
            def open(self, request, *, timeout):
                uri = urlsplit(request.full_url)
                paths.append((request.get_method(), uri.netloc, uri.path))
                if uri.path.endswith("/time"):
                    return _Response(request.full_url, {"serverTime": 1785500000000})
                self.assert_authentically_signed(request, uri.query)
                return _Response(request.full_url, [])

            @staticmethod
            def assert_authentically_signed(request, query):
                values, _, signature = query.rpartition("&signature=")
                assert request.get_header("X-mbx-apikey") == "fake-binance-statement-key"
                assert hmac.compare_digest(signature, hmac.new(secret.encode(), values.encode(), hashlib.sha256).hexdigest())
                assert parse_qs(values)["startTime"] == ["100"]

        with patch("live_trader.read_only_account.urllib.request.build_opener", return_value=FakeBinance()), \
             patch("live_trader.read_only_account.background_request_slot", side_effect=FakeUpbit(datetime.now(UTC)).background):
            reader = _StatementReader({**runtime_settings(), "BINANCE_API_KEY": "fake-binance-statement-key",
                "BINANCE_API_SECRET": secret, "BINANCE_BASE_URL": "", "BINANCE_FUTURES_BASE_URL": ""}, lambda: True)
            self.assertEqual(reader.binance("/sapi/v1/capital/deposit/hisrec", {"startTime": 100}), [])
            self.assertEqual(reader.binance("/fapi/v1/income", {"startTime": 100}), [])
            with self.assertRaisesRegex(ReadFailure, "STATEMENT_ENDPOINT_BLOCKED"):
                reader.binance("/api/v3/order", {})
        self.assertEqual(paths, [("GET", "api.binance.com", "/api/v3/time"),
            ("GET", "api.binance.com", "/sapi/v1/capital/deposit/hisrec"),
            ("GET", "fapi.binance.com", "/fapi/v1/time"), ("GET", "fapi.binance.com", "/fapi/v1/income")])

    def test_live_kis_refresh_uses_bound_holdings_and_read_only_settlement_paths(self):
        cano, product = "87654321", "01"
        paths = []
        existing = []

        def holdings(request, **_kwargs):
            existing.append(request.endpoint)
            return {"ok": True, "trCont": "D", "json": {"rt_cd": "0", "output1": [{
                "cano": cano, "acnt_prdt_cd": product, "ovrs_cblc_qty": "1", "ovrs_pdno": "SOXS"}], "output2": []}}

        def order_truth(_token, *, start_date, end_date):
            return {**_complete_payload(), "query_start_date": start_date, "query_end_date": end_date}

        class FakeKis:
            def open(self, request, *, timeout):
                uri = urlsplit(request.full_url)
                assert request.get_method() == "GET" and request.data is None
                assert uri.netloc == "openapi.koreainvestment.com:9443"
                assert parse_qs(uri.query)["CANO"] == [cano]
                transaction_id = request.get_header("Tr_id")
                paths.append((uri.path, transaction_id))
                payload = {"rt_cd": "0", "output1": [], "output2": [], "output3": []}
                return _Response(request.full_url, payload, headers={"tr_cont": "D"})

        collector = StatementCollector("live_trader")
        readings = PortfolioManagementReads(statement_collector=collector)
        with patch.dict("os.environ", {"UPBIT_ACCESS_KEY": "", "UPBIT_SECRET_KEY": "", "KIS_APP_KEY": "fake-kis-key",
                 "KIS_APP_SECRET": "fake-kis-secret", "KIS_ACCOUNT_NO": cano, "KIS_ACCOUNT_PRODUCT_CODE": product,
                 "KIS_BASE_URL": "", "KIS_ENV": "real"}), \
             patch("live_trader.kis_order_authority._AUTHORITY_READER", _read_authority_snapshot), \
             patch.object(brokers, "issue_kis_access_token", return_value="fake-kis-oauth"), \
             patch.object(brokers, "fetch_kis_domestic_balance", return_value={"output1": [], "output2": []}), \
             patch.object(brokers, "fetch_kis_domestic_order_truth", side_effect=order_truth), \
             patch.object(brokers, "send_prepared_request", side_effect=holdings), \
             patch("live_trader.read_only_account.urllib.request.build_opener", return_value=FakeKis()), \
             patch("live_trader.read_only_account.background_request_slot", side_effect=FakeUpbit(datetime.now(UTC)).background), \
             patch.object(_StatementReader, "_kis_token", return_value="fake-kis-oauth"), \
             patch.object(_StatementReader, "_pace_kis"):
            raw = readings.poll(brokers.LiveBrokerRouter(), "kis", collect_statements=True)
            self.assertNotIn("_portfolio_statement_kis_wallet", raw)
            self.assertTrue(collector.wait(4))
        self.assertEqual(len(existing), 1)
        self.assertEqual(paths, [("/uapi/overseas-stock/v1/trading/inquire-period-trans", "CTOS4001R"),
            ("/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance", "CTRP6010R"),
            ("/uapi/overseas-stock/v1/trading/inquire-paymt-stdr-balance", "CTRP6010R")])
        report = read_account_ledger(self.directory)["periods"][0]
        self.assertEqual((report["broker"], report["status"]), ("KIS", "UNVERIFIED"))
        self.assertNotIn("netPnl", report)
        self.assertNotIn(cano, str(report))

    def test_live_toss_refresh_uses_read_only_account_and_transaction_receipts(self):
        methods = []

        def fake_toss(method, url, headers, body, timeout):
            uri = urlsplit(url)
            assert uri.scheme == "https" and uri.netloc == "openapi.tossinvest.com" and timeout == 3
            methods.append((method, uri.path))
            if uri.path == "/oauth2/token":
                assert method == "POST"
                return 200, {}, {"access_token": "fake-readonly-access", "token_type": "Bearer", "expires_in": 3600}
            assert method == "GET" and body is None
            if uri.path == "/api/v1/accounts":
                return 200, {}, {"result": [{"accountSeq": 3, "accountNo": "880011226677", "accountType": "BROKERAGE"}]}
            if uri.path == "/api/v1/transactions":
                assert headers["X-Tossinvest-Account"] == "3"
                return 200, {}, {"result": {"transactions": [], "hasNext": False, "nextCursor": None}}
            raise AssertionError(uri.path)

        collector = StatementCollector("live_trader")
        readings = PortfolioManagementReads(statement_collector=collector)
        with patch.dict("os.environ", {"UPBIT_ACCESS_KEY": "", "UPBIT_SECRET_KEY": "", "TOSS_CLIENT_ID": "fake-live-toss",
                "TOSS_CLIENT_SECRET": "fake-toss-secret", "TOSS_ACCOUNT_SEQ": "3", "TOSS_BASE_URL": ""}), \
             patch("live_trader.toss_adapter.account_snapshot", return_value={"accounts": [], "positions": []}), \
             patch("trading_runtime.toss_securities._transport", side_effect=fake_toss):
            readings.poll(brokers.LiveBrokerRouter(), "toss", collect_statements=True)
            self.assertTrue(collector.wait(5))
        self.assertEqual(methods, [("POST", "/oauth2/token"), ("GET", "/api/v1/accounts"), ("GET", "/api/v1/transactions")])
        report = read_account_ledger(self.directory)["periods"]
        self.assertEqual({(row["currency"], row["status"]) for row in report}, {("KRW", "UNVERIFIED"), ("USD", "UNVERIFIED")})
        self.assertFalse(any("netPnl" in row for row in report))
