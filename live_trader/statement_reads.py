"""Authenticate background statement requests at Live's read-only broker boundary."""

from time import monotonic

from trading_runtime.portfolio_statement_collection import StatementSource

from .live_adapters import sign_binance_query, split_kis_account
from .read_only_account import ReadFailure, ReadOnlyBrokerReader, ReadOnlyTransport, STATEMENT_PATHS


class _StatementReader(ReadOnlyBrokerReader):
    def __init__(self, settings, active):
        super().__init__(settings, transport=ReadOnlyTransport(timeout=3, statements=True))
        self._active = active
        self._binance_clocks = {}

    def _assert_active(self):
        if not self._active():
            raise ReadFailure("STATEMENT_SETTINGS_CHANGED")

    def upbit(self, path, params):
        from .upbit_functional_transport import build_upbit_functional_authorization

        self._assert_active()
        self._credentials("upbit")
        if path not in STATEMENT_PATHS["upbit"]:
            raise ReadFailure("STATEMENT_ENDPOINT_BLOCKED")
        authorization = build_upbit_functional_authorization(self.settings["UPBIT_ACCESS_KEY"],
            self.settings["UPBIT_SECRET_KEY"], tuple(params.items()))
        return self._get("upbit", path, query=params, headers={"Authorization": authorization})[0]

    def binance(self, path, params):
        self._assert_active()
        futures = path.startswith("/fapi/")
        provider, clock_path = ("binance-futures", "/fapi/v1/time") if futures else ("binance", "/api/v3/time")
        self._credentials(provider)
        if path not in STATEMENT_PATHS[provider] or path == clock_path:
            raise ReadFailure("STATEMENT_ENDPOINT_BLOCKED")
        instant = monotonic()
        clock = self._binance_clocks.get(provider)
        if clock is None or instant - clock[1] > 30:
            reading, _ = self._get(provider, clock_path)
            stamp = reading.get("serverTime") if isinstance(reading, dict) else None
            if type(stamp) is not int or stamp <= 0:
                raise ReadFailure("STATEMENT_CLOCK_INVALID")
            clock = self._binance_clocks[provider] = (stamp, monotonic())
        self._assert_active()
        timestamp = clock[0] + int((monotonic() - clock[1]) * 1000)
        signed = sign_binance_query({**params, "timestamp": timestamp, "recvWindow": 5000}, self.settings["BINANCE_API_SECRET"])
        return self._get(provider, path, query=signed, headers={"X-MBX-APIKEY": self.settings["BINANCE_API_KEY"]})[0]

    def kis(self, path, tr_id, params, continuation):
        self._assert_active()
        self._credentials("kis")
        if path not in STATEMENT_PATHS["kis"] or self.settings.get("KIS_ENV", "").lower() not in {"", "real", "live"}:
            raise ReadFailure("STATEMENT_ENDPOINT_BLOCKED")
        token = self._kis_token()
        self._pace_kis()
        self._assert_active()
        headers = {"authorization": "Bearer " + token, "appkey": self.settings["KIS_APP_KEY"],
                   "appsecret": self.settings["KIS_APP_SECRET"], "tr_id": tr_id, "custtype": "P"}
        if continuation:
            headers["tr_cont"] = continuation
        return self._get("kis", path, query=params, headers=headers)


def live_statement_source(broker, settings, *, active):
    if broker == "binance":
        from trading_runtime.binance_statement import capture_binance_usdm_wallet, collect_binance_statement

        reader = _StatementReader(settings, active)

        def capture(wallets):
            spot = next((row for row in wallets if row["wallet"] == "SPOT" and row.get("accountKey")), None)
            if spot is None:
                return ()
            futures = capture_binance_usdm_wallet(reader.binance, spot)
            return (futures,) if futures else ()

        def read(account_key, start, end, opening, closing):
            return collect_binance_statement(reader.binance, account_key=account_key, start=start, end=end,
                                               opening=opening, closing=closing)

        return StatementSource("BINANCE", read, capture)
    if broker == "upbit":
        from trading_runtime.upbit_statement import collect_upbit_statement, read_upbit_wallet

        reader = _StatementReader(settings, active)

        def read(account_key, start, end, opening, closing):
            return collect_upbit_statement(reader.upbit, account_key, start, end, opening, closing)

        return StatementSource("UPBIT", read, lambda _: (read_upbit_wallet(reader.upbit),))
    if broker == "kis" and settings.get("KIS_ENV", "").lower() in {"", "real", "live"}:
        from trading_runtime.kis_statement import KisStatementReader

        cano, product = split_kis_account(settings["KIS_ACCOUNT_NO"], settings["KIS_ACCOUNT_PRODUCT_CODE"])
        reader = _StatementReader(settings, active)

        def read_page(path, tr_id, params, continuation):
            try:
                return reader.kis(path, tr_id, params, continuation)
            except ReadFailure:
                return None

        statement = KisStatementReader(read_page, account_number=cano, account_product=product)
        return StatementSource("KIS", statement.read)
    if broker == "toss":
        from trading_runtime.toss_securities import TossClient, TossError, _transport
        from trading_runtime.toss_statement import TossStatementReader

        def guarded_transport(*args, **kwargs):
            if not active():
                raise TossError("STATEMENT_SETTINGS_CHANGED")
            return _transport(*args, **kwargs)

        def client():
            return TossClient.from_settings(settings, read_only=True, timeout=3, transport=guarded_transport)

        statement = TossStatementReader(client, settings["TOSS_ACCOUNT_SEQ"])
        return StatementSource("TOSS", statement.read, statement.capture)
    return None
