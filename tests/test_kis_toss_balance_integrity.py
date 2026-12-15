"""Offline broker response fixtures; no client or token issuance."""
import unittest

from live_trader.brokers import (
    BrokerNotReadyError,
    broker_snapshot_events,
    ensure_kis_payload_ok,
    parse_kis_accounts,
    parse_kis_overseas_positions,
    parse_kis_positions,
)
from live_trader.toss_adapter import TossAdapterError, account_snapshot, positions
from trading_runtime.toss_securities import TossConfigurationError, TossError


class KisBalanceIntegrityTests(unittest.TestCase):
    def test_equity_and_next_settlement_do_not_imply_cash_or_a_cash_event(self):
        for extra in ({}, {"nxdy_excc_amt": "9000"}, {"dnca_tot_amt": "bad"}):
            with self.subTest(extra=extra):
                row, = parse_kis_accounts({"output2": [{"tot_evlu_amt": "10,000", **extra}]})
                self.assertEqual(row["broker_equity"], 10000)
                self.assertIsNone(row["broker_cash"])
                self.assertFalse(row["valuation_complete"])
                self.assertEqual(broker_snapshot_events([row], []), [])

    def test_cash_is_not_equity_and_real_zero_is_observed(self):
        row, = parse_kis_accounts({"output2": {"dnca_tot_amt": 0}})
        self.assertIsNone(row["broker_equity"])
        self.assertEqual(row["broker_cash"], 0)
        self.assertFalse(row["valuation_complete"])
        self.assertEqual(broker_snapshot_events([row], [])[0]["cash"], 0)
        complete, = parse_kis_accounts({"output2": [{"dnca_tot_amt": "0", "tot_evlu_amt": "0"}]})
        self.assertTrue(complete["valuation_complete"])

    def test_absent_or_invalid_amounts_stay_unavailable(self):
        for summary in ([], [{}], {"dnca_tot_amt": "NaN", "tot_evlu_amt": "Infinity"},
                        {"dnca_tot_amt": "1,2", "tot_evlu_amt": "1e309"}):
            with self.subTest(summary=summary):
                row, = parse_kis_accounts({"output2": summary})
                self.assertIsNone(row["broker_cash"])
                self.assertIsNone(row["broker_equity"])
                self.assertFalse(row["valuation_complete"])

    def test_purchase_price_and_cost_are_not_position_market_value(self):
        for parse, holding in (
            (parse_kis_positions, {"pdno": "005930", "hldg_qty": "2", "pchs_avg_pric": "50000",
                                   "pchs_amt": "100000"}),
            (parse_kis_overseas_positions, {"ovrs_pdno": "ABC", "ovrs_cblc_qty": "2",
                                            "frcr_pchs_amt1": "120"}),
        ):
            with self.subTest(parse=parse.__name__):
                row, = parse({"output1": [holding]})
                self.assertEqual(row["broker_qty"], 2)
                self.assertIsNone(row["broker_value"])
                self.assertEqual(row["valuation_basis"], "unavailable")
                with self.assertRaises(BrokerNotReadyError):
                    parse({"output1": [{"pdno": "005930", "ovrs_pdno": "ABC", "ord_psbl_qty": "0"}]})

    def test_application_success_requires_explicit_valid_code(self):
        for missing in ({}, {"rt_cd": ""}, {"rt_cd": None}, {"rt_cd": False}):
            with self.subTest(missing=missing), self.assertRaisesRegex(BrokerNotReadyError, "인증 실패"):
                ensure_kis_payload_ok({"ok": True, "json": {**missing, "msg_cd": "EGW00123",
                                                           "output1": []}}, scope="국내주식 잔고")
        for code in ("0", 0):
            payload = {"rt_cd": code, "output1": []}
            self.assertEqual(ensure_kis_payload_ok({"ok": True, "json": payload}, scope="해외주식 잔고"), payload)


class TossBalanceIntegrityTests(unittest.TestCase):
    def test_auth_failure_on_second_currency_invalidates_entire_observation(self):
        class Fixture:
            def accounts(self):
                return [{"accountSeq": 7, "accountType": "BROKERAGE", "accountNo": "90001234"}]

            def holdings(self):
                return {"items": []}

            def buying_power(self, *, currency):
                if currency == "USD":
                    raise failure
                return {"currency": "KRW", "cashBuyingPower": "12000"}

        for failure in (TossConfigurationError("TOSS_AUTH_REJECTED", status=400),
                        TossConfigurationError("TOSS_TOKEN_RESPONSE_INVALID"),
                        TossConfigurationError("TOSS_AUTH_UNAVAILABLE"),
                        TossError("expired", status=401), TossError("denied", status=403)):
            with self.subTest(error=failure), self.assertRaises(TossError):
                account_snapshot(Fixture(), {"TOSS_ACCOUNT_SEQ": "7"}, allow_partial_buying_power=True)

    def test_us_holding_cannot_be_valued_with_a_krw_amount_or_nonfinite_data(self):
        row = {"symbol": "ABC", "marketCountry": "US", "currency": "USD", "quantity": "2",
               "averagePurchasePrice": "35", "lastPrice": "40",
               "marketValue": {"amount": "80", "currency": "USD"}}
        self.assertEqual(positions({"items": [row]})[0]["broker_value"], 80)
        for invalid in ({"marketValue": {"amount": "105000", "currency": "KRW"}},
                        {"quantity": "1e999"}, {"lastPrice": "1e999"}):
            with self.subTest(invalid=invalid), self.assertRaises(TossAdapterError):
                positions({"items": [{**row, **invalid}]})
