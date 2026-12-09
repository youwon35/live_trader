from __future__ import annotations
import os
os.environ["TELEGRAM_ENABLED"] = "false"
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from live_trader import state
from trading_runtime.telegram_notifications import TelegramDispatcher, TelegramSettings


class ImportantTelegramIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sent = []
        settings = TelegramSettings("live_trader", True, "test-token", "test-chat", min_severity="warning")
        patch = mock.patch.object(TelegramDispatcher, "settings", new_callable=mock.PropertyMock, return_value=settings)
        patch.start(); self.addCleanup(patch.stop)
        self.dispatcher = TelegramDispatcher("live_trader", config_path=Path(self.tmp.name)/"telegram.json", sender=lambda settings,text:self.sent.append(text))
        patch = mock.patch.object(state, "TELEGRAM_DISPATCHER", self.dispatcher)
        patch.start(); self.addCleanup(patch.stop)
        self.addCleanup(self.dispatcher.close)

    def event(self, level, detail, *, incident=True):
        with mock.patch.object(state, "persist_audit_event"), mock.patch.dict(state.STATE):
            state.append_audit(level, "Watchdog Fail Closed", detail, telegram_alert=incident)
        self.dispatcher.queue.join()

    def test_measurement_drift_does_not_repeat_urgent_alert(self):
        self.event("warning", "binance timeout 3회 지연 50초")
        self.event("warning", "binance timeout 8회 지연 70초")
        self.event("info", "binance 연결 복구", incident=False)
        self.assertEqual(1, len(self.sent))
        self.assertIn("Watchdog Fail Closed", self.sent[0])

    def test_another_broker_and_critical_escalation_still_notify(self):
        self.event("warning", "binance timeout 1회")
        self.event("warning", "upbit timeout 2회")
        self.event("danger", "upbit timeout 3회")
        self.assertEqual(3, len(self.sent))


    def test_critical_only_still_suppresses_warning_safety_events(self):
        settings = TelegramSettings("live_trader", True, "test-token", "test-chat", min_severity="critical")
        with mock.patch.object(TelegramDispatcher, "settings", new_callable=mock.PropertyMock, return_value=settings):
            self.event("warning", "binance timeout")
            self.assertEqual([], self.sent)
            self.event("danger", "binance timeout")
        self.assertEqual(1, len(self.sent))


if __name__ == "__main__": unittest.main()
