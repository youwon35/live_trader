"""Store a verified, masked account label for the connection settings card."""

import hashlib
import json
import re
import time
from collections.abc import Mapping
from threading import Lock

from .env_loader import live_secret_name

_DISPLAY_KEY = live_secret_name("TOSS_ACCOUNT_DISPLAY")
_MASKED = re.compile(r"••••[0-9]{4}")
_MAX_LOOKUP_AGE_SECONDS = 900
_lookup_lock = Lock()
_latest_lookup: tuple[str, float, dict[str, str]] = ("", 0, {})


def _fingerprint(*parts: str) -> str:
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest() if all(parts) else ""


def _connection(settings: Mapping[str, str]) -> str:
    return _fingerprint(settings.get("TOSS_CLIENT_ID", ""), settings.get("TOSS_CLIENT_SECRET", ""))


def remember_toss_account_choices(settings: Mapping[str, str], choices: list[dict]) -> None:
    global _latest_lookup
    labels = {
        row["accountSeq"]: label
        for row in choices
        if _MASKED.fullmatch(label := row["label"].removeprefix("토스증권 · "))
    }
    with _lookup_lock:
        _latest_lookup = (_connection(settings), time.monotonic(), labels)


def save_toss_account_display(settings: Mapping[str, str], store) -> None:
    connection = _connection(settings)
    account = settings.get("TOSS_ACCOUNT_SEQ", "")
    scope = _fingerprint(connection, account)
    with _lookup_lock:
        observed_connection, observed_at, labels = _latest_lookup
        if not scope or connection != observed_connection or time.monotonic() - observed_at > _MAX_LOOKUP_AGE_SECONDS:
            return
        label = labels.get(account)
    if label:
        try:
            store.set(_DISPLAY_KEY, json.dumps({"scope": scope, "label": label}))
        except (OSError, ValueError):
            # A label-cache failure does not undo a confirmed account save.
            pass


def read_toss_account_display(settings: Mapping[str, str], store) -> str:
    scope = _fingerprint(_connection(settings), settings.get("TOSS_ACCOUNT_SEQ", ""))
    if not scope:
        return ""
    try:
        display = json.loads(store.get(_DISPLAY_KEY) or "{}")
    except (OSError, ValueError):
        return ""
    if not isinstance(display, dict) or display.get("scope") != scope:
        return ""
    label = display.get("label")
    return label if isinstance(label, str) and _MASKED.fullmatch(label) else ""
