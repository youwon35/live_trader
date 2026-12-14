"""Read-only comparison of cached broker observations and ledger balances.

A match concerns the measured amount within its recorded scope. It is never
account authentication, an execution permission or a ledger adjustment.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import re

from .status_observation import BROKER_IDS


_PUBLIC_CURRENCIES = {"KRW", "USD", "USDT", "USDC", "FDUSD", "BUSD", "TUSD", "BTC", "ETH", "BNB"}
_SIDES = {"LONG", "SHORT", "BOTH"}


def _text(value):
    return value.strip() if isinstance(value, str) else ""


def _stamp(value):
    # The desktop stores local wall time to the second. REST polls also use UTC.
    text = _text(value)
    if len(text) < 19 or text[10] not in {" ", "T"}:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (ValueError, OSError, OverflowError):
        return None


def _number(value):
    if type(value) not in (int, float, str, Decimal):
        return None
    try:
        text = str(value).strip()
        if len(text) > 64 or not re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]+)?", text):
            return None
        number = Decimal(text)
        # Bound fixed-point output and keep subtraction exact even with exponents.
        if number.adjusted() <= 36 and number.as_tuple().exponent >= -36:
            return number
    except (InvalidOperation, ValueError):
        pass
    return None


def _display(number):
    if number is None:
        return None
    if not number:
        return "0"
    digits = format(number, "f")
    return digits.rstrip("0").rstrip(".") if "." in digits else digits


def _digest(fields):
    return hashlib.sha256(json.dumps(fields, separators=(",", ":")).encode()).hexdigest()


def _valid_hash(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def _restart(previous, current):
    def review(reason):
        return {"status": "review", "issue": reason, "count": 0}

    if current is None:
        return review("동일 계좌의 최신 현금과 보유 수량을 함께 확인해야 합니다.")
    if not isinstance(previous, dict):
        return review("이전 실행에서 저장한 비교 기준이 없습니다.")
    before = _stamp(previous.get("observed_at"))
    if (not _valid_hash(previous.get("values")) or not before
            or type(previous.get("count")) is not int or previous["count"] < 1):
        return review("이전 실행의 잔고 기준을 확인할 수 없습니다.")
    if previous.get("scope") != current["scope"]:
        return review("이전 실행과 계좌 또는 통화 범위가 다릅니다.")
    if before >= _stamp(current["observed_at"]):
        return review("이전 실행보다 나중에 조회한 잔고가 필요합니다.")
    changed = previous["values"] != current["values"] or previous["count"] != current["count"]
    return {"status": "mismatch" if changed else "match", "count": current["count"],
            "issue": "이전 실행과 현금 또는 보유 수량이 다릅니다. 거래·입출금 내역을 확인하세요." if changed else None}


def _observation(cache, broker, section, now, age_limit):
    records = cache.get(section + "_observations")
    info = records.get(broker) if isinstance(records, dict) else None
    observed = _stamp(info.get("observedAt")) if isinstance(info, dict) else None
    successful = cache.get("successful_" + section + "_brokers")
    if (not observed or not isinstance(successful, list) or broker not in successful
            or not 0 <= (now - observed).total_seconds() <= age_limit):
        return None
    if any(_stamp(info[field]) != observed for field in ("lastSuccessAt", "lastAttemptAt") if field in info):
        return None
    errors = cache.get("errors")
    if not isinstance(errors, list):
        return None
    for error in errors:
        if not isinstance(error, dict) or not _text(error.get("broker_id")):
            return None
        if error["broker_id"] == broker:
            if section == "account" and error.get("scope") in ("position", "positions"):
                continue
            return None
    return observed


def _group(rows, broker, kind):
    """Keep duplicates so an ambiguous key never silently picks the last row."""
    grouped = defaultdict(list)
    if not isinstance(rows, (tuple, list)):
        return grouped, True
    invalid = False
    for row in rows:
        if not isinstance(row, dict) or not _text(row.get("broker_id")):
            invalid = True
            continue
        if row["broker_id"] != broker:
            if _text(row["broker_id"]).lower() == broker:
                invalid = True
            continue
        currency = _text(row.get("currency")).upper()
        identity = _text(row.get("account" if kind == "cash" else "symbol"))
        side = ""
        if kind == "position":
            sides = {_text(row[key]).upper() for key in ("position_side", "positionSide") if key in row}
            if broker == "binance-futures":
                side = next(iter(sides)) if len(sides) == 1 and sides <= _SIDES else "?"
            elif not sides <= {"", "LONG"}:
                side = "?"
            # Some spot tokens are outside the printable currency list. They
            # are compared internally by asset but never copied into the report.
            if currency not in _PUBLIC_CURRENCIES and not (
                broker == "binance" and identity == currency and re.fullmatch("[A-Z0-9]{1,24}", currency)
            ):
                currency = ""
        grouped[(identity, currency, side)].append(row)
    return grouped, invalid


def _compare(kind, key, observed, actual, ledger, issue):
    identity, currency, side = key
    broker_value = program_value = delta = None
    if not issue and (not identity or identity == "-" or side == "?" or not currency
                      or (kind == "cash" and currency not in _PUBLIC_CURRENCIES)):
        issue = "계좌·통화 또는 보유 종목과 방향을 확인할 수 없습니다."
    if not issue and (len(actual) > 1 or len(ledger) > 1):
        issue = "같은 범위의 잔고 행이 중복되어 비교를 보류했습니다."
    if not issue and (not actual or not ledger):
        issue = "같은 범위의 증권사 조회와 원장 자료가 모두 필요합니다."
    if not issue:
        source, expected = actual[0], ledger[0]
        stamp = _stamp(expected.get("updated_at"))
        # Ledger writes are second-granular. A poll earlier in the same
        # second may be the exact snapshot copied into that ledger.
        if not stamp or stamp >= observed.replace(microsecond=0):
            issue = "원장 갱신 이후에 조회한 별도 잔고 자료가 필요합니다."
        elif kind == "cash" and source.get("valuation_basis") == "buying_power_only":
            issue = "주문 가능 금액으로 예수금을 대체할 수 없습니다."
        else:
            broker_value = _number(source.get("broker_cash" if kind == "cash" else "broker_qty"))
            program_value = _number(expected.get("cash" if kind == "cash" else "quantity"))
            if broker_value is None or program_value is None:
                issue = "금액 또는 수량을 확인할 수 없습니다."
            elif kind == "position" and any(
                n > 0 if side == "SHORT" else n < 0 and side != "BOTH"
                for n in (broker_value, program_value)
            ):
                issue = "보유 방향과 수량의 부호가 다릅니다."
            else:
                with localcontext() as context:
                    context.prec = 76
                    delta = program_value - broker_value
    status = "review" if issue else "mismatch" if delta else "match"
    if status == "mismatch":
        issue = "원장과 조회한 현금이 다릅니다." if kind == "cash" else "원장과 조회한 보유 수량이 다릅니다."
    return {"kind": kind, "status": status, "issue": issue,
            "currency": currency if currency in _PUBLIC_CURRENCIES else None,
            "position_side": side if side in _SIDES else None, "delta": _display(delta),
            "broker_value": _display(broker_value), "program_value": _display(program_value)}


def build_balance_diagnostics(broker_id, broker_reconciliation, cash_rows, position_rows, *,
                              previous=None, now=None, maximum_age_seconds=60):
    """Return anonymous rows, a cross-process check and a private baseline.

    Only pass a baseline from another process as previous. Never include the
    returned baseline in a shared report. Delta is ledger minus observation.
    """
    cache = broker_reconciliation if isinstance(broker_reconciliation, dict) and broker_id in BROKER_IDS else {}
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    account_at = _observation(cache, broker_id, "account", now, maximum_age_seconds)
    position_at = _observation(cache, broker_id, "position", now, maximum_age_seconds)
    rows, values = [], []
    cash_keys = []
    account = None
    for kind, name, local in (("cash", "accounts", cash_rows), ("position", "positions", position_rows)):
        actual, bad_actual = _group(cache.get(name), broker_id, kind)
        ledger, bad_ledger = _group(local, broker_id, kind)
        keys = sorted(actual.keys() | ledger.keys())
        issue = None
        if bad_actual or bad_ledger or account_at is None:
            issue = "현재 계좌의 최신 조회 결과와 원장을 확인할 수 없습니다."
        elif kind == "position" and (not account or position_at != account_at):
            issue = "동일 계좌에서 현금과 보유 수량을 함께 조회한 자료가 필요합니다."
        if kind == "cash":
            cash_keys = keys
            identities = {k[0] for k in keys}
            if (not issue and len(identities) == 1 and "-" not in identities and actual.keys() == ledger.keys()
                    and all(len(actual[k]) == len(ledger[k]) == 1 for k in keys)):
                account = next(iter(identities))
        if not keys and (issue or kind == "cash"):
            keys = [("", "", "")]
        for key in keys:
            reason = issue
            if kind == "position" and any(
                "account" in item and _text(item["account"]) != account for item in actual[key] + ledger[key]
            ):
                reason = "보유 종목의 계좌가 현금 조회 계좌와 다릅니다."
            row = _compare(kind, key, account_at, actual[key], ledger[key], reason)
            rows.append({"reference": f"B{len(rows) + 1:03d}", **row})
            values.append((kind, key, row["broker_value"], row["program_value"]))

    scopes = cache.get("account_review_scopes")
    scope = scopes.get(broker_id) if isinstance(scopes, dict) else None
    baseline = None
    if (account and _valid_hash(scope) and account_at and account_at == position_at
            and all(row["status"] != "review" for row in rows)):
        baseline = {"scope": _digest([broker_id, scope, cash_keys]), "values": _digest(values),
                    "count": len(rows), "observed_at": account_at.isoformat()}
    return {"rows": rows, "restart": _restart(previous, baseline), "baseline": baseline}
