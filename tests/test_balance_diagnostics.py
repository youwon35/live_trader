from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import unittest

from live_trader.balance_diagnostics import build_balance_diagnostics


class BalanceDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
        self.observed = (self.now - timedelta(seconds=5)).isoformat()
        self.older = (self.now - timedelta(minutes=5)).isoformat()
        self.broker = "kis"
        self.account = {"broker_id": self.broker, "account": "PRIVATE-ACCOUNT", "currency": "KRW"}
        self.stock = {"broker_id": self.broker, "symbol": "PRIVATE-SYMBOL", "currency": "KRW"}
        self.cache = {
            "accounts": [{**self.account, "broker_cash": "10000", "detail": "PRIVATE-DETAIL"}],
            "positions": [{**self.stock, "broker_qty": "2"}],
            "successful_account_brokers": [self.broker],
            "successful_position_brokers": [self.broker],
            "account_observations": {self.broker: {"observedAt": self.observed}},
            "position_observations": {self.broker: {"observedAt": self.observed}},
            "account_review_scopes": {self.broker: "a" * 64},
            "errors": [],
        }
        self.cash = [{**self.account, "cash": 10000, "updated_at": self.older, "source": "broker_snapshot"}]
        self.positions = [{**self.stock, "quantity": 2, "updated_at": self.older}]

    def compare(self, previous=None, **kwargs):
        return build_balance_diagnostics(
            self.broker, self.cache, self.cash, self.positions, previous=previous, now=self.now, **kwargs
        )

    def next_poll(self):
        for section in ("account_observations", "position_observations"):
            self.cache[section][self.broker]["observedAt"] = self.now.isoformat()

    def test_anonymous_projection_has_no_side_effects(self):
        state = (self.cache, self.cash, self.positions)
        expected = deepcopy(state)
        result = self.compare()
        self.assertEqual(state, expected)
        self.assertEqual(["B001", "B002"], [row["reference"] for row in result["rows"]])
        self.assertEqual(["cash", "position"], [row["kind"] for row in result["rows"]])
        self.assertTrue(all(row["status"] == "match" and row["delta"] == "0" for row in result["rows"]))
        self.assertEqual(result["restart"]["status"], "review")
        self.assertIsNotNone(result["baseline"])
        serialized = json.dumps(result)
        self.assertNotIn("PRIVATE", serialized)
        self.assertNotIn("a" * 64, serialized)
        self.assertRegex(result["baseline"]["values"], r"^[a-f0-9]{64}$")

    def test_exact_deltas_ledger_minus_broker_and_true_zero(self):
        self.cash[0]["cash"] = Decimal("10000.0000000000000000001")
        self.positions[0]["quantity"] = 0
        cash, position = self.compare()["rows"]
        self.assertEqual(("mismatch", "0.0000000000000000001"), (cash["status"], cash["delta"]))
        self.assertEqual(("mismatch", "-2"), (position["status"], position["delta"]))
        self.cache["accounts"][0]["broker_cash"] = 0
        self.cash[0]["cash"] = "-0.0"
        self.assertEqual(self.compare()["rows"][0]["status"], "match")

    def test_untrusted_numbers_are_not_zero_or_unbounded_output(self):
        for value in (None, False, {}, "nan", float("inf"), "1e9000000", "1e-900000", "1_0000", "0x0", "9" * 100):
            with self.subTest(value=value):
                self.cache["accounts"][0]["broker_cash"] = value
                result = self.compare()
                self.assertEqual("review", result["rows"][0]["status"])
                self.assertIsNone(result["rows"][0]["delta"])
                self.assertIsNone(result["baseline"])

    def test_same_account_multiple_currencies_and_unrelated_failures_stay_separate(self):
        self.cache["accounts"].append({**self.account, "currency": "USD", "broker_cash": "5"})
        self.cash.insert(0, {**self.cash[0], "currency": "USD", "cash": 4.9})
        self.cache["errors"].append({"broker_id": "upbit", "detail": "PRIVATE-ERROR"})
        self.cache["accounts"].append({**self.account, "broker_id": "upbit", "broker_cash": 4.9})
        won, usd, stock = self.compare()["rows"]
        self.assertEqual(("KRW", "match"), (won["currency"], won["status"]))
        self.assertEqual(("USD", "mismatch", "-0.1"), (usd["currency"], usd["status"], usd["delta"]))
        self.assertEqual("match", stock["status"])

    def test_account_change_and_currency_change_never_compare_equal_figures(self):
        for key, value in (("account", "OTHER"), ("currency", "USD"), ("account", ""), ("currency", "")):
            with self.subTest(field=key, value=value):
                self.cache["accounts"][0] = {**self.account, "broker_cash": 10000, key: value}
                result = self.compare()
                self.assertTrue(all(row["status"] == "review" for row in result["rows"]))
                self.assertIsNone(result["baseline"])

    def test_ambiguous_account_does_not_bind_an_unscoped_position(self):
        self.cache["accounts"].append({**self.cache["accounts"][0], "account": "OTHER"})
        self.cash.append({**self.cash[0], "account": "OTHER"})
        result = self.compare()
        self.assertEqual(["match", "match", "review"], [row["status"] for row in result["rows"]])
        self.assertIsNone(result["baseline"])

    def test_duplicate_observations_and_ledger_rows_are_ambiguous(self):
        for group in (self.cache["accounts"], self.cache["positions"], self.cash, self.positions):
            with self.subTest(group=group):
                group.append(dict(group[0]))
                result = self.compare()
                self.assertIn("review", [row["status"] for row in result["rows"]])
                self.assertIsNone(result["baseline"])
                group.pop()

    def test_missing_position_is_not_assumed_to_be_zero(self):
        self.positions[0]["quantity"] = 0
        self.cache["positions"].clear()
        result = self.compare()
        self.assertEqual("review", result["rows"][1]["status"])
        self.assertIsNone(result["rows"][1]["broker_value"])
        self.assertIsNone(result["baseline"])
        self.positions.clear()
        self.assertEqual(1, self.compare()["baseline"]["count"])

    def test_observation_time_not_inferred_from_global_poll(self):
        self.cache["fetched_at"] = self.now.isoformat()
        for value in (None, "invalid", self.older, (self.now + timedelta(seconds=1)).isoformat()):
            with self.subTest(observed=value):
                self.cache["account_observations"][self.broker]["observedAt"] = value
                result = self.compare()
                self.assertTrue(all(row["status"] == "review" for row in result["rows"]))
                self.assertIsNone(result["baseline"])

    def test_cached_success_after_failed_read_not_authoritative(self):
        self.cache["errors"] = [{"broker_id": self.broker, "detail": "PRIVATE-ERROR"}]
        result = self.compare()
        self.assertTrue(all(row["status"] == "review" for row in result["rows"]))
        self.assertNotIn("PRIVATE", json.dumps(result))

    def test_position_only_error_keeps_cash_comparison(self):
        self.cache["errors"] = [{"broker_id": self.broker, "scope": "positions"}]
        result = self.compare()
        self.assertEqual(["match", "review"], [row["status"] for row in result["rows"]])
        self.assertIsNone(result["baseline"])

    def test_later_failed_attempt_is_not_a_new_observation(self):
        self.cache["account_observations"][self.broker]["lastAttemptAt"] = self.now.isoformat()
        self.assertTrue(all(row["status"] == "review" for row in self.compare()["rows"]))

    def test_an_unrecognized_currency_is_not_exposed_as_an_identifier(self):
        self.cache["positions"][0]["currency"] = self.positions[0]["currency"] = "PRIVATE-TOKEN"
        result = self.compare()
        self.assertEqual("review", result["rows"][1]["status"])
        self.assertNotIn("PRIVATE", json.dumps(result))

    def test_position_with_an_explicit_different_account_is_not_inferred(self):
        self.cache["positions"][0]["account"] = "OTHER"
        result = self.compare()
        self.assertEqual(["match", "review"], [row["status"] for row in result["rows"]])
        self.assertIsNone(result["baseline"])

    def test_inconsistent_times_and_missing_position_poll_do_not_produce_baseline(self):
        self.cache["position_observations"][self.broker]["observedAt"] = self.now.isoformat()
        self.assertIsNone(self.compare()["baseline"])
        self.cache["position_observations"][self.broker]["observedAt"] = self.observed
        self.cache["successful_position_brokers"] = []
        self.cache["positions"] = []
        self.positions.clear()
        result = self.compare()
        self.assertIsNone(result["baseline"])
        self.assertEqual(["match", "review"], [row["status"] for row in result["rows"]])

    def test_newer_or_contemporaneous_ledger_requires_new_observation(self):
        for stamp in (None, self.observed, self.now.isoformat(), "PRIVATE-TIME"):
            with self.subTest(stamp=stamp):
                self.cash[0]["updated_at"] = stamp
                result = self.compare()
                self.assertEqual(result["rows"][0]["status"], "review")
                self.assertIsNone(result["baseline"])

    def test_ledger_timestamp_truncation_cannot_make_a_snapshot_independent(self):
        later_in_same_second = (self.now - timedelta(seconds=4.5)).isoformat()
        for section in ("account_observations", "position_observations"):
            self.cache[section][self.broker]["observedAt"] = later_in_same_second
        self.cash[0]["updated_at"] = self.observed
        self.assertEqual(self.compare()["rows"][0]["status"], "review")
        self.assertIsNone(self.compare()["baseline"])

    def test_toss_buying_power_is_not_cash(self):
        self.cache["accounts"][0].update(valuation_basis="buying_power_only", buying_power=10000)
        self.assertEqual(self.compare()["rows"][0]["status"], "review")
        self.assertIsNone(self.compare()["baseline"])

    def test_futures_hedge_sides_are_distinct(self):
        cache = json.loads(json.dumps(self.cache).replace('"kis"', '"binance-futures"'))
        cache["positions"][0]["positionSide"] = "LONG"
        cache["positions"].append({**cache["positions"][0], "positionSide": "SHORT", "broker_qty": "-2"})
        self.cache = cache
        self.broker = "binance-futures"
        self.cash[0]["broker_id"] = self.broker
        self.positions[0].update(broker_id=self.broker, position_side="LONG")
        self.positions.append({**self.positions[0], "position_side": "SHORT", "quantity": -2})
        result = self.compare()
        self.assertEqual([None, "LONG", "SHORT"], [row["position_side"] for row in result["rows"]])
        self.assertTrue(all(row["status"] == "match" for row in result["rows"]))
        self.positions[1]["quantity"] = 2
        self.assertEqual(self.compare()["rows"][2]["status"], "review")
        self.positions[1].pop("position_side")
        self.assertIsNone(self.compare()["baseline"])

    def test_restart_normalizes_decimal_spelling_and_requires_new_read(self):
        baseline = self.compare()["baseline"]
        self.assertEqual("review", self.compare(baseline)["restart"]["status"])
        self.cache["accounts"][0]["broker_cash"] = "1e4"
        self.positions[0]["quantity"] = 2.0
        self.next_poll()
        self.assertEqual({"status": "match", "count": 2, "issue": None}, self.compare(baseline)["restart"])

    def test_restart_detects_changed_amount_even_when_ledger_and_broker_agree(self):
        baseline = self.compare()["baseline"]
        self.next_poll()
        self.cache["accounts"][0]["broker_cash"] = self.cash[0]["cash"] = 9999
        result = self.compare(baseline)
        self.assertEqual(result["rows"][0]["status"], "match")
        self.assertEqual(result["restart"]["status"], "mismatch")

    def test_restart_detects_position_substitution_even_if_quantities_agree(self):
        baseline = self.compare()["baseline"]
        self.next_poll()
        self.cache["positions"][0]["symbol"] = self.positions[0]["symbol"] = "OTHER-STOCK"
        self.assertEqual(self.compare(baseline)["restart"]["status"], "mismatch")

    def test_restart_rejects_missing_or_changed_scope_and_partial_baseline(self):
        baseline = self.compare()["baseline"]
        self.next_poll()
        for key in baseline:
            with self.subTest(key=key):
                incomplete = dict(baseline)
                del incomplete[key]
                self.assertEqual("review", self.compare(incomplete)["restart"]["status"])
        self.cache["account_review_scopes"][self.broker] = "b" * 64
        self.assertEqual("review", self.compare(baseline)["restart"]["status"])
        self.cache["account_review_scopes"].clear()
        self.assertIsNone(self.compare(baseline)["baseline"])

    def test_malformed_inputs_do_not_generate_a_clean_result(self):
        for cache in (None, {}, {**self.cache, "accounts": [None]}, {**self.cache, "positions": "omitted"}):
            with self.subTest(cache=cache):
                output = build_balance_diagnostics("kis", cache, self.cash, self.positions, now=self.now)
                self.assertIn("review", [row["status"] for row in output["rows"]])
                self.assertIsNone(output["baseline"])


if __name__ == "__main__":
    unittest.main()
