from __future__ import annotations

import ctypes
import unittest
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from live_trader.desktop import _default_window_state, _load_window_state, _save_window_state, _show_webview_recovery


class _NativeWindow:
    WindowState = "Maximized"


class _FakeWindow:
    width = 1520
    height = 920
    x = 3900
    y = 60
    native = _NativeWindow()


class DesktopLifecycleTests(unittest.TestCase):
    def test_default_window_state_targets_right_monitor(self) -> None:
        self.assertEqual(
            _default_window_state(),
            {"width": 1360, "height": 820, "x": 3840, "y": 0, "maximized": True},
        )

    def test_window_state_round_trip_includes_maximized_state(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                patch("live_trader.desktop._app_data_root", return_value=root),
                patch("live_trader.desktop._window_state_path", return_value=root / "window_state.json"),
            ):
                _save_window_state(_FakeWindow())
                self.assertEqual(
                    _load_window_state(),
                    {"width": 1520, "height": 920, "x": 3900, "y": 60, "maximized": True},
                )

    def test_packaged_windows_recovery_names_runtime_repair_and_restart(self) -> None:
        with patch.object(ctypes, "windll", SimpleNamespace(user32=SimpleNamespace()), create=True) as windows:
            with patch.object(windows.user32, "MessageBoxW", create=True) as dialog:
                with patch("live_trader.desktop.sys.platform", "win32"):
                    _show_webview_recovery()
        dialog.assert_called_once()
        _, message, title, _ = dialog.call_args.args
        self.assertIn("Microsoft Edge WebView2 Runtime", message)
        self.assertIn("설치 또는 복구", message)
        self.assertIn("다시 실행", message)
        self.assertIn("Live Trader", title)


if __name__ == "__main__":
    unittest.main()
