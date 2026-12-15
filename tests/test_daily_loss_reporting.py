from datetime import datetime
from pathlib import Path
import tempfile
from unittest.mock import patch
import unittest

from live_trader import state
from live_trader.account_risk import update_account_risk_budget
from live_trader.soak_monitor import collect_live_soak_sample
from test_soak_monitor import FakeState, status


class DailyLossReportingTests(unittest.TestCase):
    def sample(self, **flags):
        risk = dict(broker_id="binance-futures", currency="USDT", current_equity=98,
                    daily_pnl_pct=-2, minimum_daily_pnl_pct=-10, available_cash=80,
                    observed_epoch=datetime.now().timestamp())
        return {"risk_settings": {**state.STATE["risk_settings"], "daily_loss_limit_pct": -10},
                "account_risk": {"budgets": {"binance-futures:USDT":risk}},
                "daily_loss_gate_tripped":False, "daily_loss_entries_blocked":False, **flags}

    def check(self, sample):
        with patch.dict(state.STATE, sample), patch.object(state, "live_exposure_active", return_value=False):
            return state.risk_checks({"status":"pass", "status_label":"일치"})[0]

    def test_recovered_intraday_loss_is_still_blocked_in_diagnostics_and_monitor(self):
        sample = self.sample()
        self.assertEqual("fail", self.check(sample)["status"])
        with patch.dict(FakeState.STATE, sample):
            report = collect_live_soak_sample(status("2026-07-30T00:00:00Z"), FakeState, resources={})
        self.assertEqual(-2, report["dailyPnlPct"])
        self.assertTrue(report["lossGateTripped"])
        self.assertTrue(report["monitorIntegrity"]["lossGateTripped"])

    def test_exact_daily_threshold_and_recovery_preserve_the_true_minimum(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "risk.json"
            for equity in (100.0, 99.9, 100.0):
                account = dict(broker_id="binance-futures", currency="USDT",
                               broker_cash=equity, broker_equity=equity)
                budget = update_account_risk_budget(path, [account])
            result = budget["budgets"]["binance-futures:USDT"]
            self.assertEqual(-0.1, result["minimum_daily_pnl_pct"])
            self.assertEqual(0, result["daily_pnl_pct"])

    def test_other_broker_loss_and_stale_budget_cannot_be_green(self):
        sample = self.sample(daily_loss_entries_blocked=True)
        budget = sample["account_risk"]["budgets"]["binance-futures:USDT"]
        budget["minimum_daily_pnl_pct"] = -2
        self.assertEqual("fail", self.check(sample)["status"])
        sample["daily_loss_entries_blocked"] = False
        budget["observed_epoch"] = 1
        self.assertEqual("warn", self.check(sample)["status"])
