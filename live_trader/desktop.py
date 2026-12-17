from __future__ import annotations

import json
import sys
from pathlib import Path

from trading_runtime.desktop_tray import DesktopTrayController, disable_unused_webview_responses

from .emergency_stop import DesktopEmergencyStopBridge
from .server import start_in_thread
from .env_loader import default_runtime_data_root
from .process_safety import live_trader_instance_lease_status

from .kis_operational_native_confirmation import KIS_NATIVE_OPERATIONAL_START_CONFIRMATIONS

WINDOW_STATE_VERSION = 4
DEFAULT_WINDOW_WIDTH = 1360
DEFAULT_WINDOW_HEIGHT = 820
DEFAULT_WINDOW_X = 3840
DEFAULT_WINDOW_Y = 0
MIN_WINDOW_WIDTH = 1180
MIN_WINDOW_HEIGHT = 760


def main() -> int:
    if live_trader_instance_lease_status().get("acquired") is not True:
        raise RuntimeError(
            "Live Trader desktop requires the official application-instance lease"
        )
    server, _ = start_in_thread()
    startup_failed = False
    window_was_visible = False
    shutdown_requested = False
    tray: DesktopTrayController | None = None
    try:
        import webview

        window_state = _load_window_state()
        authority = getattr(
            server, "functional_http_session_authority", None
        )
        if authority is None:
            raise RuntimeError(
                "trusted functional HTTP session was not attached to server"
            )
        window = webview.create_window(
            "[LIVE] Live Trader",
            authority.native_bootstrap_url,
            js_api=DesktopEmergencyStopBridge(
                functional_http_bootstrap=authority.trusted_native_bootstrap,
                kis_operational_start_confirmations=KIS_NATIVE_OPERATIONAL_START_CONFIRMATIONS,
            ),
            width=window_state["width"],
            height=window_state["height"],
            x=window_state["x"],
            y=window_state["y"],
            maximized=window_state["maximized"],
            min_size=(MIN_WINDOW_WIDTH, MIN_WINDOW_HEIGHT),
        )
        disable_unused_webview_responses(window)

        tray = DesktopTrayController(window, app_id="live-trader", title="Live Trader")
        tray.start()
        getattr(tray, "expose_task_notifications", lambda: None)()

        def remember_window_state(*_args: object) -> bool | None:
            nonlocal shutdown_requested
            # X only hides the genuine native owner. Do not stop its service,
            # release its process lease or replace it with a browser owner.
            if tray.on_closing(*_args) is False:
                _save_window_state(window)
                return False
            shutdown_requested = True
            from .short_live_runtime import desktop_window_closing
            desktop_window_closing()
            from .server import shutdown_toss_cash_operation
            if not shutdown_toss_cash_operation():
                shutdown_requested = False
                return False
            _save_window_state(window)

        def mark_window_visible(*_args: object) -> None:
            nonlocal window_was_visible
            window_was_visible = True
            from .short_live_runtime import desktop_window_shown
            desktop_window_shown()

        try:
            window.events.closing += remember_window_state
        except Exception:
            pass
        for event_name in ("shown", "loaded"):
            try:
                event = getattr(window.events, event_name)
                event += mark_window_visible
            except Exception:
                pass
        webview.start(gui="edgechromium")
        _save_window_state(window)
    except Exception as exc:
        if not window_was_visible and not shutdown_requested:
            startup_failed = True
            print(f"Live Trader WebView2 시작 실패: {type(exc).__name__}")
        else:
            print(f"WebView 종료 중 예외가 발생해 서버를 정리합니다: {exc}")
    finally:
        if tray is not None:
            try:
                tray.stop()
            except Exception:
                pass
        from .short_live_runtime import desktop_window_closing
        desktop_window_closing()
        from .server import shutdown_toss_cash_operation
        shutdown_toss_cash_operation()
        server.shutdown()
    if startup_failed:
        _show_webview_recovery()
        return 1
    return 0


def _show_webview_recovery() -> None:
    message = (
        "Live Trader 창을 시작하려면 Microsoft Edge WebView2 Runtime이 필요합니다.\n"
        "Windows 설정의 설치된 앱에서 WebView2 Runtime을 확인하고 설치 또는 복구한 뒤 "
        "Live Trader를 다시 실행하세요."
    )
    print(message)
    if sys.platform == "win32":
        from ctypes import windll

        # The packaged executable has no console, so show the recovery steps in a native dialog.
        windll.user32.MessageBoxW(None, message, "Live Trader 시작 실패", 0x10 | 0x40000)


def _app_data_root() -> Path:
    return default_runtime_data_root()


def _window_state_path() -> Path:
    return _app_data_root() / "window_state.json"


def _load_window_state() -> dict[str, int | bool]:
    defaults = _default_window_state()
    try:
        data = json.loads(_window_state_path().read_text(encoding="utf-8"))
    except Exception:
        return defaults
    if data.get("version") != WINDOW_STATE_VERSION:
        return defaults
    return {
        "width": _clamp_int(data.get("width"), DEFAULT_WINDOW_WIDTH, MIN_WINDOW_WIDTH, 7680),
        "height": _clamp_int(data.get("height"), DEFAULT_WINDOW_HEIGHT, MIN_WINDOW_HEIGHT, 4320),
        "x": _clamp_int(data.get("x"), DEFAULT_WINDOW_X, -16384, 16384),
        "y": _clamp_int(data.get("y"), DEFAULT_WINDOW_Y, -16384, 16384),
        "maximized": bool(data.get("maximized")),
    }


def _default_window_state() -> dict[str, int | bool]:
    return {
        "width": DEFAULT_WINDOW_WIDTH,
        "height": DEFAULT_WINDOW_HEIGHT,
        "x": DEFAULT_WINDOW_X,
        "y": DEFAULT_WINDOW_Y,
        "maximized": True,
    }


def _save_window_state(window: object | None) -> None:
    if window is None:
        return
    width = _read_window_dimension(window, "width", MIN_WINDOW_WIDTH, 7680)
    height = _read_window_dimension(window, "height", MIN_WINDOW_HEIGHT, 4320)
    x = _read_window_dimension(window, "x", -16384, 16384)
    y = _read_window_dimension(window, "y", -16384, 16384)
    try:
        root = _app_data_root()
        root.mkdir(parents=True, exist_ok=True)
        _window_state_path().write_text(
            json.dumps(
                {
                    "version": WINDOW_STATE_VERSION,
                    "width": width,
                    "height": height,
                    "x": x,
                    "y": y,
                    "maximized": _read_window_maximized(window),
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
    except Exception:
        pass


def _read_window_dimension(window: object, name: str, minimum: int, maximum: int) -> int:
    value = getattr(window, name, None)
    if callable(value):
        try:
            value = value()
        except Exception:
            value = None
    fallbacks = {
        "width": DEFAULT_WINDOW_WIDTH,
        "height": DEFAULT_WINDOW_HEIGHT,
        "x": DEFAULT_WINDOW_X,
        "y": DEFAULT_WINDOW_Y,
    }
    return _clamp_int(value, fallbacks[name], minimum, maximum)


def _read_window_maximized(window: object) -> bool:
    try:
        return str(getattr(getattr(window, "native", None), "WindowState", "")).lower().endswith("maximized")
    except (AttributeError, OSError, RuntimeError, TypeError):
        return False


def _clamp_int(value: object, fallback: int, minimum: int, maximum: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return fallback
    return min(maximum, max(minimum, number))
