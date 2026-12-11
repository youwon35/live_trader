"""Store a verified, masked account label for the connection settings card."""

import hashlib
import json
import re
import time
from collections.abc import Mapping
from math import isfinite
from threading import Lock

from .account_profiles import account_observation_scopes
from .env_loader import live_secret_name
from .status_observation import broker_account_observation

_DISPLAY_KEY = live_secret_name("TOSS_ACCOUNT_DISPLAY")
_MASKED = re.compile(r"••••[0-9]{4}")
_GENERIC_ACCOUNT_LABEL = "토스증권 종합매매 계좌"
_ROUTES = (("KRW", "KR"), ("USD", "US"))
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


def toss_observed_account_label(row: Mapping[str, object]) -> str | None:
    label = row.get("account")
    if isinstance(label, str) and label.startswith("토스증권 ") and _MASKED.fullmatch(label.removeprefix("토스증권 ")):
        return label
    return None


def toss_scoped_display_positions(position_rows, broker_positions, display_accounts):
    """Attach the verified account and instrument name to matching display rows."""
    verified_accounts = {(row["currency"], row["account"]) for row in display_accounts
                         if row["account_identity_verified"]
                         and (toss_observed_account_label(row) or row["account"] == _GENERIC_ACCOUNT_LABEL)}
    observed = {}
    for row in broker_positions or []:
        if isinstance(row, Mapping) and row.get("broker_id") == "toss":
            observed.setdefault((row.get("symbol"), row.get("currency")), []).append(row)
    result = []
    for row in position_rows:
        result.append(row)
        if row.get("broker_id") != "toss":
            continue
        candidates = observed.get((row.get("symbol"), row.get("currency")), ())
        if len(candidates) != 1:
            continue
        holding = candidates[0]
        account = holding.get("account")
        if (not isinstance(account, str)
                or (row.get("currency"), account) not in verified_accounts
                or row.get("account") not in (None, "", account)
                or any(row[key] != holding.get(source) for key, source in (
                    ("broker_qty_value", "broker_qty"),
                    ("broker_value", "broker_value"),
                ) if key in row)):
            continue
        name = holding.get("name")
        display = {**row, "account": account}
        if isinstance(name, str) and name.strip():
            display["name"] = name.strip()
        result[-1] = display
    return result


def toss_allocation_accounts(cache, settings, *, maximum_age_seconds):
    """Expose account observations independently of settled-cash reconciliation."""
    key_names = ("TOSS_CLIENT_ID", "TOSS_CLIENT_SECRET")
    configured = bool(_connection(settings))
    selected = bool(str(settings.get("TOSS_ACCOUNT_SEQ") or "").strip())
    accounts = [row for row in (cache.get("accounts") or []) if isinstance(row, Mapping)
                and row.get("broker_id") == "toss"]
    if not accounts and not selected and not any(settings.get(key) for key in key_names):
        return []

    expected_scope = account_observation_scopes(settings)["toss"]
    fingerprints = [row.get("accountFingerprint") for row in accounts]
    same_account = (bool(fingerprints) and all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)
                                               for value in fingerprints) and len(set(fingerprints)) == 1)
    matching_scope = all(row.get("_account_observation_scope") == expected_scope for row in accounts)
    current_cache = {} if accounts and not (same_account and matching_scope) else cache
    observation = broker_account_observation(current_cache, "toss", maximum_age_seconds=maximum_age_seconds)
    lookup = observation["lookup_status"]
    positions_observed = "toss" in (cache.get("successful_position_brokers") or [])
    rows = []
    for currency, market in _ROUTES:
        candidates = [row for row in accounts if row.get("currency") == currency]
        row = candidates[0] if len(candidates) == 1 and configured and selected and same_account and matching_scope else {}
        verified = bool(row)
        label = (toss_observed_account_label(row) or _GENERIC_ACCOUNT_LABEL) if verified else "계좌 미확인"
        available = row.get("buying_power") if lookup == "success" else None
        if type(available) not in (float, int) or not isfinite(available) or available < 0:
            available = None
        holdings_observed = bool(verified and positions_observed and lookup == "success")
        if not configured:
            detail = "설정·진단의 토스증권에서 Client ID와 Client Secret 저장 여부를 확인해 주세요."
        elif not selected:
            detail = "설정·진단의 토스증권에서 사용할 종합매매 계좌를 선택해 주세요."
        elif lookup == "error":
            detail = "토스증권 계좌 조회에 실패했습니다. 계좌 새로고침으로 다시 조회해 주세요."
        elif not verified:
            detail = "저장된 계좌의 관측 결과가 없습니다. 계좌 새로고침으로 확인해 주세요."
        elif lookup == "stale":
            detail = "마지막 계좌 조회가 만료됐습니다. 계좌 새로고침으로 다시 확인해 주세요."
        elif not holdings_observed:
            detail = "토스증권의 최신 보유 주식 조회를 확인하지 못했습니다."
        elif available is None:
            detail = "보유 주식을 조회했습니다. 이 통화의 매수 가능 금액은 조회하지 못했습니다."
        else:
            detail = "계좌와 보유 주식을 조회했습니다. 토스 API에서 이 통화의 예수금을 확인할 수 없습니다."
        rows.append({
            **observation,
            "broker_id": "toss", "broker_name": "토스증권", "account": label,
            "currency": currency, "market_country": market, "account_identity_verified": verified,
            "toss_holdings_observed": holdings_observed, "broker_available_cash_value": available,
            "broker_cash": "미확인", "broker_cash_value": None, "broker_equity": "미확인", "broker_equity_value": None,
            "valuation_basis": "buying_power_only", "status": "api_required", "status_label": "총평가 미확인",
            "detail": detail,
        })
    return rows
