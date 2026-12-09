"""Atomic local storage for the display-only notification center."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from threading import Lock
from typing import Any

_LIMIT_BYTES = 4 * 1024 * 1024
_LOCK = Lock()


def _validated_state(value: Any) -> dict:
    if (
        not isinstance(value, dict)
        or value.get("version") != 1
        or not isinstance(value.get("conditions"), dict)
        or not isinstance(value.get("frames"), dict)
        or not isinstance(value.get("events"), list)
        or not isinstance(value.get("readIds"), list)
    ):
        raise ValueError("invalid notification center data")
    # This sidecar receives only the UI evidence envelope and stores no settings
    # or permissions. Preserve contract fields without accepting unrelated keys.
    return {key: value[key] for key in ("version", "conditions", "frames", "events", "readIds")}


def read_state(path: Path) -> dict | None:
    with _LOCK:
        if not path.exists():
            return None
        if path.stat().st_size > _LIMIT_BYTES:
            raise ValueError("notification center data size exceeds the limit")
        with path.open(encoding="utf-8") as stream:
            return _validated_state(json.load(stream))


def write_state(path: Path, value: object) -> None:
    encoded = json.dumps(_validated_state(value), ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > _LIMIT_BYTES:
        raise ValueError("notification center data size exceeds the limit")
    with _LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as temporary:
                temporary_path = Path(temporary.name)
                temporary.write(encoded)
            temporary_path.replace(path)
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
