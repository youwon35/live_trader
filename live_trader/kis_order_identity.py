"""Canonical KIS order identity shared by OMS and portfolio accounting."""

from collections.abc import Mapping
from datetime import datetime
import re


def kis_order_key(payload: object) -> str:
    if not isinstance(payload, Mapping):
        return ""
    raw = payload.get("raw")
    rows = (payload, raw) if isinstance(raw, Mapping) else (payload,)
    explicit = set()
    values = [set(), set(), set()]
    for row in rows:
        value = str(row.get("broker_order_key") or "").strip()
        if value:
            parts = value.split(":")
            if len(parts) != 3:
                return ""
            explicit.add((parts[0].strip(), parts[1].strip().upper(), parts[2].strip()))
        for position, field in enumerate(("order_date", "organization_no", "broker_order_id")):
            part = str(row.get(field) or "").strip()
            if part:
                values[position].add(part.upper() if position == 1 else part)
    for parts in explicit:
        for options, part in zip(values, parts):
            options.add(part)
    if any(len(options) != 1 for options in values):
        return ""
    day, organization, number = (next(iter(options)) for options in values)
    if (not re.fullmatch(r"[0-9]{8}", day) or not re.fullmatch(r"[A-Z0-9]+", organization)
            or not re.fullmatch(r"[A-Za-z0-9_-]+", number) or number == "-"):
        return ""
    try:
        datetime.strptime(day, "%Y%m%d")
    except ValueError:
        return ""
    return f"{day}:{organization}:{number}"
