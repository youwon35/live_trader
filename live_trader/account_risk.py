from __future__ import annotations

import json
import math
import os
from collections import Counter
from datetime import datetime
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Any


SCHEMA_VERSION = "live-account-risk-budget-v1"


def _number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _account_key(row: dict[str, Any]) -> str:
    broker_id = str(row.get("broker_id") or "").strip().lower()
    currency = str(row.get("currency") or "").strip().upper()
    return f"{broker_id}:{currency}" if broker_id and currency else ""


def _read(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _write(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False),
        encoding="utf-8",
    )
    temporary.replace(path)


def load_account_risk_budget(path: Path, *, account_scopes: dict[str, str] | None = None) -> dict[str, Any]:
    payload = _read(path)
    budgets = (
        payload.get("budgets")
        if isinstance(payload.get("budgets"), dict)
        else {}
    )
    return {
        "schema_version": SCHEMA_VERSION,
        "updated_at": str(payload.get("updated_at") or ""),
        "budgets": _visible_budgets(budgets, account_scopes),
        "error": "",
    }


def _visible_budgets(budgets, account_scopes):
    if account_scopes is None:
        return {str(key): dict(value) for key, value in budgets.items() if isinstance(value, dict)}
    return {_account_key(value): {name: number for name, number in value.items() if name != "account_scope"}
            for value in budgets.values() if isinstance(value, dict)
            and value.get("broker_id") in account_scopes
            and value.get("account_scope") == account_scopes[value["broker_id"]]}


def update_account_risk_budget(
    path: Path,
    accounts: list[dict[str, Any]],
    *,
    now: datetime | None = None,
    account_scopes: dict[str, str] | None = None,
    unavailable_brokers: set[str] | None = None,
) -> dict[str, Any]:
    """Persist a restart-safe equity baseline for each broker/currency.

    The baseline rolls at the computer's local calendar day because the Live
    Trader operator and its daily loss setting use that same local day. A
    broker deposit/withdrawal is intentionally not guessed from account
    snapshots; an operator should reset the budget explicitly after a
    confirmed cash movement.
    """

    observed_at = now or datetime.now().astimezone()
    if observed_at.tzinfo is None:
        observed_at = observed_at.astimezone()
    day = observed_at.date().isoformat()
    current = load_account_risk_budget(path)
    budgets = dict(current["budgets"])

    # A failed observation revokes spendability, not the daily loss history.
    # Preserve the baseline through restart until a valid observation replaces it.
    unavailable = unavailable_brokers or set()
    for previous in budgets.values():
        broker = previous.get("broker_id")
        if broker in unavailable and (account_scopes is None or
                                      previous.get("account_scope") == account_scopes.get(broker)):
            previous["observation_invalid"] = True
    counts = Counter(_account_key(row) for row in accounts if isinstance(row, dict))
    for row in accounts:
        if not isinstance(row, dict):
            continue
        key = _account_key(row)
        scope = account_scopes.get(str(row.get("broker_id") or "").strip().lower()) if account_scopes is not None else None
        # Legacy cash-only feeds omit the field. Explicit null is an incomplete valuation.
        equity = _number(row.get("broker_equity", row.get("broker_cash")))
        available = _number(row.get("available_cash", row.get("broker_cash")))
        if not key or (account_scopes is not None and not scope):
            continue
        ambiguous = counts[key] != 1
        if scope:
            key = f"{key}:{scope}"
        previous = budgets.get(key) if isinstance(budgets.get(key), dict) else {}
        if (ambiguous or str(row["broker_id"]).strip().lower() in unavailable or equity is None or equity < 0
                or available is None or row.get("valuation_complete", True) is not True
                or row.get("valuation_basis") in ("buying_power_only", "cash_only", "unavailable")):
            if previous:
                previous["observation_invalid"] = True
            continue
        starting_equity = _number(previous.get("starting_equity"))
        same_day = (
            str(previous.get("day") or "") == day
            and starting_equity is not None
        )
        if not same_day:
            starting_equity = equity
        # Decimal prices at a loss limit (e.g. 100 -> 99.9) must trip it exactly.
        with localcontext() as ctx:
            ctx.prec = 50
            start = Decimal(str(starting_equity))
            change = Decimal(str(equity)) - start
            pnl = float(change)
            pnl_pct = float(change * 100 / start) if start > 0 else 0.0
        previous_minimum = (
            _number(previous.get("minimum_daily_pnl_pct"))
            if same_day
            else None
        )
        budgets[key] = {
            "broker_id": str(row.get("broker_id") or "").strip().lower(),
            "currency": str(row.get("currency") or "").strip().upper(),
            **({"account_scope": scope} if scope else {}),
            "day": day,
            "starting_equity": starting_equity,
            "current_equity": equity,
            "available_cash": available,
            "daily_pnl": pnl,
            "daily_pnl_pct": pnl_pct,
            "minimum_daily_pnl_pct": (
                min(previous_minimum, pnl_pct)
                if previous_minimum is not None
                else pnl_pct
            ),
            "observed_at": observed_at.isoformat(timespec="seconds"),
            "observed_epoch": observed_at.timestamp(),
        }

    document = {
        "schema_version": SCHEMA_VERSION,
        "updated_at": observed_at.isoformat(timespec="seconds"),
        "budgets": budgets,
    }
    _write(path, document)
    return {**document, "budgets": _visible_budgets(budgets, account_scopes), "error": ""}


def broker_account_risk(
    snapshot: dict[str, Any],
    broker_id: str,
    *,
    currency: str = "",
    now_epoch: float | None = None,
    maximum_age_seconds: float = 120.0,
) -> dict[str, Any]:
    budgets = (
        snapshot.get("budgets")
        if isinstance(snapshot.get("budgets"), dict)
        else {}
    )
    normalized_broker = str(broker_id or "").strip().lower()
    normalized_currency = str(currency or "").strip().upper()
    candidates = [
        dict(value)
        for value in budgets.values()
        if isinstance(value, dict)
        and str(value.get("broker_id") or "").strip().lower()
        == normalized_broker
        and (
            not normalized_currency
            or str(value.get("currency") or "").strip().upper()
            == normalized_currency
        )
    ]
    if not candidates:
        return {
            "known": False,
            "fresh": False,
            "reason": "account-risk-budget-missing",
        }
    if len(candidates) != 1:
        return {"known": False, "fresh": False, "reason": "account-risk-budget-ambiguous"}
    selected = candidates[0]
    if selected.get("observation_invalid") or snapshot.get("error"):
        return {"known": False, "fresh": False, "reason": "account-risk-observation-invalid"}
    observed_epoch = _number(selected.get("observed_epoch"))
    current_epoch = (
        float(now_epoch)
        if now_epoch is not None
        else datetime.now().astimezone().timestamp()
    )
    age_seconds = (
        current_epoch - observed_epoch
        if observed_epoch is not None and observed_epoch <= current_epoch
        else float("inf")
    )
    return {
        **selected,
        "known": True,
        "fresh": age_seconds <= maximum_age_seconds,
        "age_seconds": age_seconds,
        "reason": (
            "ok"
            if age_seconds <= maximum_age_seconds
            else "account-risk-budget-stale"
        ),
    }
