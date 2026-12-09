import unittest
from datetime import datetime, timedelta, timezone

from live_trader.toss_account_display import toss_allocation_accounts, toss_scoped_display_positions
from live_trader.toss_adapter import TossAdapterError, account_snapshot
from trading_runtime.toss_securities import TossError


SETTINGS = {"TOSS_CLIENT_ID": "fixture-client", "TOSS_CLIENT_SECRET": "fixture-secret", "TOSS_ACCOUNT_SEQ": "7"}


class ReadOnlyToss:
    def __init__(self, usd_error=None):
        self.usd_error = usd_error
        self.calls = []

    def accounts(self):
        self.calls.append("accounts")
        return [{"accountSeq": 7, "accountNo": "90001234", "accountType": "BROKERAGE"}]

    def holdings(self):
        self.calls.append("holdings")
        return {"items": [
            {"symbol": symbol, "marketCountry": country, "currency": currency, "quantity": "1",
             "marketValue": {"amount": "50"}, "averagePurchasePrice": "40", "lastPrice": "50"}
            for symbol, country, currency in (("005930", "KR", "KRW"), ("AAPL", "US", "USD"))
        ]}

    def buying_power(self, currency):
        self.calls.append(currency)
        if currency == "USD" and self.usd_error:
            raise self.usd_error
        return {"currency": currency, "cashBuyingPower": "1000" if currency == "KRW" else "0"}


def observation_cache(snapshot, *, age=0):
    at = (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat()
    return {**snapshot, "successful_account_brokers": ["toss"], "successful_position_brokers": ["toss"],
            "account_observations": {"toss": {"observedAt": at}}}


class TossAccountDisplayTests(unittest.TestCase):
    def test_one_verified_brokerage_account_displays_separate_currencies_without_equity(self):
        api = ReadOnlyToss()
        cache = observation_cache(account_snapshot(api, SETTINGS, allow_partial_buying_power=True))
        rows = toss_allocation_accounts(cache, SETTINGS, maximum_age_seconds=60)
        self.assertEqual(api.calls, ["accounts", "holdings", "KRW", "USD"])
        self.assertEqual([(row["currency"], row["market_country"]) for row in rows], [("KRW", "KR"), ("USD", "US")])
        self.assertEqual([row["broker_available_cash_value"] for row in rows], [1000.0, 0.0])
        for row in rows:
            self.assertEqual(row["account"], "토스증권 ••••1234")
            self.assertTrue(row["account_identity_verified"])
            self.assertTrue(row["toss_holdings_observed"])
            self.assertIsNone(row["broker_cash_value"])
            self.assertIsNone(row["broker_equity_value"])
            self.assertFalse(row["authority_granted"])
        self.assertNotIn("90001234", str(rows))
        self.assertNotIn("account_observation_scope", str(rows))

    def test_partial_buying_power_preserves_holdings_without_making_cash_authoritative(self):
        api = ReadOnlyToss(TossError("provider-private-sentinel", status=503))
        with self.assertRaises(TossError):
            account_snapshot(api, SETTINGS)
        cache = observation_cache(account_snapshot(api, SETTINGS, allow_partial_buying_power=True))
        rows = toss_allocation_accounts(cache, SETTINGS, maximum_age_seconds=60)
        self.assertTrue(rows[1]["toss_holdings_observed"])
        self.assertIsNone(rows[1]["broker_available_cash_value"])
        self.assertIn("매수 가능 금액은 조회하지 못했습니다", rows[1]["detail"])
        self.assertNotIn("provider-private-sentinel", str(rows))
        self.assertEqual(rows[0]["broker_available_cash_value"], 1000.0)
        self.assertEqual(len(cache["positions"]), 2)
        with self.assertRaises(TossError):
            account_snapshot(ReadOnlyToss(TossError("TOSS_ACCOUNT_SCOPE_CHANGED")), SETTINGS,
                             allow_partial_buying_power=True)

    def test_switched_account_hides_cached_amounts_and_does_not_attach_old_position_scope(self):
        cache = observation_cache(account_snapshot(ReadOnlyToss(), SETTINGS, allow_partial_buying_power=True))
        positions = [{key: row[key] for key in ("broker_id", "symbol", "currency")} for row in cache["positions"]]
        current_accounts = toss_allocation_accounts(cache, SETTINGS, maximum_age_seconds=60)
        current_positions = toss_scoped_display_positions(positions, cache["positions"], current_accounts)
        self.assertEqual([row["account"] for row in current_positions], ["토스증권 ••••1234"] * 2)
        updated_settings = {**SETTINGS, "TOSS_ACCOUNT_SEQ": "8"}
        switched = toss_allocation_accounts(cache, updated_settings, maximum_age_seconds=60)
        self.assertTrue(all(not row["account_identity_verified"] and row["broker_available_cash_value"] is None for row in switched))
        self.assertTrue(all(row["lookup_status"] == "unknown" and not row["observed_at"] for row in switched))
        self.assertEqual(toss_scoped_display_positions(positions, cache["positions"], switched), positions)
        self.assertNotIn("1234", str(switched))

    def test_missing_setup_and_stale_read_have_distinct_safe_reasons(self):
        self.assertEqual(toss_allocation_accounts({}, {}, maximum_age_seconds=60), [])
        rows = toss_allocation_accounts({}, {**SETTINGS, "TOSS_ACCOUNT_SEQ": ""}, maximum_age_seconds=60)
        self.assertIn("사용할 종합매매 계좌를 선택", rows[0]["detail"])
        cache = observation_cache(account_snapshot(ReadOnlyToss(), SETTINGS, allow_partial_buying_power=True), age=100)
        stale = toss_allocation_accounts(cache, SETTINGS, maximum_age_seconds=60)
        self.assertTrue(all(row["lookup_status"] == "stale" and row["broker_available_cash_value"] is None for row in stale))
        self.assertIn("만료", stale[0]["detail"])
