import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from live_trader.notification_storage import read_state, write_state


class LiveNotificationStorageTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.path = Path(workspace.name) / "application" / "notification-center-v1.json"
        self.state = {
            "version": 1,
            "conditions": {"scope-1": {"status": "open"}},
            "frames": {},
            "events": [{"id": "observed-1"}],
            "readIds": ["observed-1"],
        }

    def test_missing_and_round_trip(self):
        self.assertIsNone(read_state(self.path))
        write_state(self.path, {**self.state, "ignored": 1})
        self.assertEqual(read_state(self.path), self.state)

    def test_failed_write_keeps_previous_state(self):
        write_state(self.path, self.state)
        with self.assertRaises(ValueError):
            write_state(self.path, {"version": 2})
        with patch.object(Path, "replace", side_effect=OSError("fixture")):
            with self.assertRaises(OSError):
                write_state(self.path, {**self.state, "readIds": []})
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
        self.assertEqual(read_state(self.path), self.state)
