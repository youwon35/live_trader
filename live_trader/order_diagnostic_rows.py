"""Compare persisted dispatches with recorded broker events without changing either.

The dispatch journal contains a local projection, not an independent broker fill.
An unlinked event, a truncated history, or a defaulted fee cannot prove a match.
Only whitelisted classifications and decimal amounts leave this module.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation, localcontext
import re
from typing import Any

from .kis_order_identity import kis_order_key
from .status_observation import BROKER_IDS

_Row = dict[str, Any]
_TERMINAL = {"filled", "canceled", "rejected", "expired"}
_FILL = {"filled", "partially_filled"}
_STATES = _TERMINAL | _FILL | {"acknowledged", "dispatch_pending", "cancel_pending", "unknown_cancel_result"}
_ALIASES = {
    "accepted": "acknowledged", "new": "acknowledged", "open": "acknowledged",
    "partial": "partially_filled", "partially-filled": "partially_filled",
    "done": "filled", "executed": "filled", "cancelled": "canceled", "broker_rejected": "rejected",
}
_CURRENCIES = {"KRW", "USD", "USDT", "USDC", "FDUSD", "BUSD", "TUSD", "BTC", "ETH", "BNB", "BASE"}
_DUPLICATE = "같은 주문 식별자가 여러 원장 행에 있습니다."
_AMBIGUOUS = "주문의 계좌 또는 식별 근거가 서로 다릅니다."
_MISSING = "주문과 연결되는 증권사 기록을 확인할 수 없습니다."


def _text(value: object) -> str:
    return str(value).strip() if type(value) in (str, int) else ""


def _id(value: object) -> str:
    value = _text(value)
    return "" if value in {"-", "0"} else value


def _dict(value: object) -> _Row:
    return value if isinstance(value, dict) else {}


def _number(value: object) -> Decimal | None:
    if type(value) not in (int, float, str, Decimal):
        return None
    source = str(value).strip()
    if not source or len(source) > 80:
        return None
    if re.fullmatch(r"[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?", source):
        source = source.replace(",", "")
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", source):
        return None
    try:
        amount = Decimal(source)
    except InvalidOperation:
        return None
    if not amount.is_finite() or amount < 0 or abs(amount.as_tuple().exponent) > 36 or amount.adjusted() > 30:
        return None
    return amount


def _decimal_text(value: Decimal | None) -> str | None:
    if value is None:
        return None
    if not value:
        return "0"
    s = format(value, "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def _state(row: _Row) -> str:
    name = _text(row.get("state") or row.get("status")).lower()
    return _ALIASES.get(name, name if name in _STATES else "unknown")


def _currency(value: object) -> str | None:
    label = _text(value).upper()
    return label if label in _CURRENCIES else None


def _quote(broker: str, symbol: str, request: _Row, order: _Row) -> str | None:
    for field in ("quote_currency", "currency"):
        if field in request or field in order:
            return _currency(request.get(field, order.get(field)))
    if broker == "upbit":
        return _currency(symbol.partition("-")[0]) if "-" in symbol else None
    if broker in {"binance", "binance-futures"}:
        return next((unit for unit in ("USDT", "USDC", "FDUSD", "BUSD", "TUSD", "BTC", "ETH", "BNB")
                     if symbol.endswith(unit) and len(symbol) > len(unit)), None)
    if broker in {"kis", "toss"}:
        if re.fullmatch(r"[0-9]{6}(?:\.K[QS])?", symbol):
            return "KRW"
        if _text(request.get("exchange")).upper() in {"NASD", "NYSE", "AMEX", "NASDAQ"}:
            return "USD"
    return None


def _identity(row: _Row) -> tuple[str, str, str, str]:
    request = _dict(row.get("broker_request"))
    broker = _text(row.get("broker_id") or request.get("broker_id")).lower()
    side = _text(row.get("side") or request.get("side")).upper()
    symbol = _text(request.get("market") or request.get("symbol") or row.get("symbol")).upper()
    if broker in {"binance", "binance-futures"}:
        if broker == "binance-futures":
            symbol = symbol.removesuffix(".PERP")
        symbol = re.sub(r"[-_/]", "", symbol)
    number = _id(row.get("broker_order_id"))
    if broker == "kis":
        number = kis_order_key(row) if row.get("broker_order_identity_verified") is not False else ""
    return broker if broker in BROKER_IDS else "unknown", symbol, side if side in {"BUY", "SELL"} else "unknown", number


def _event(row: _Row) -> _Row:
    # execution_event_rows.raw is the complete persisted event. Its own raw
    # holds the adapter contract. Keep the indexed broker identity authoritative.
    saved = _dict(row.get("raw"))
    wire = _dict(saved.get("raw"))
    event = {**wire, **saved, **row}
    for field in ("event_id", "broker_id", "broker_order_id", "symbol", "side", "broker_order_key",
                  "account", "account_id", "account_fingerprint", "trace_id"):
        if len({_id(layer.get(field)) for layer in (row, saved, wire)} - {""}) > 1:
            event["_conflict"] = True
    return event


def _compatible(order: _Row, event: _Row) -> bool:
    if event.get("_conflict"):
        return False
    # Some legacy local rows have only HH:MM:SS. Never attach today's date
    # to them. Compare epochs only when both rows actually carry one.
    try:
        created = datetime.fromisoformat(_text(order.get("created_at")))
        observed = datetime.fromisoformat(_text(event.get("occurred_at")))
        if observed < created:
            return False
    except (ValueError, TypeError, OverflowError):
        pass
    request = _dict(order.get("broker_request"))
    for key in ("broker_id", "symbol", "side"):
        left, right = _id(order.get(key)), _id(request.get(key))
        if left and right and left.upper() != right.upper():
            return False
    for key in ("account", "account_id", "account_fingerprint", "trace_id"):
        left, right = _id(order.get(key) or request.get(key)), _id(event.get(key))
        if key == "account_fingerprint":
            left = left or _id(_dict(order.get("metadata")).get("native_account_fingerprint"))
        if left and right and left != right:
            return False
    client = _id(event.get("order_id"))
    aliases = {_id(order.get(k)) for k in ("order_id", "oms_order_id", "idempotency_key")}
    aliases.add(_id(request.get("identifier")))
    return not client or not aliases - {""} or client in aliases


def _request_values(broker: str, side: str, order: _Row, request: _Row):
    kind = _text(request.get("order_type")).upper()
    price = _number(request.get("price"))
    # Some buys submit quote currency, even if the strategy recorded a size.
    budget = side == "BUY" and ((broker == "upbit" and kind == "PRICE")
                                or (broker == "binance" and kind == "MARKET"))
    quantity = None if budget else _number(request.get("quantity", request.get("qty", order.get("qty", order.get("quantity")))))
    limit = price if kind in {"LIMIT", "00"} else None
    if budget and broker == "upbit":
        amount = price
    elif budget and broker == "binance":
        amount = _number(request.get("shared_cash_quote_amount",
                                     request.get("native_spot_quote_amount", request.get("notional"))))
    elif limit and quantity:
        amount = limit * quantity
    else:
        amount = _number(request.get("notional", order.get("notional")))
    return quantity or None, amount or None, budget, limit


def _trade_id(event: _Row) -> str:
    if _state(event) not in _FILL or _number(event.get("quantity")) in (None, 0):
        return ""
    explicit = _id(event.get("trade_id") or event.get("tradeId") or event.get("trade_uuid"))
    if explicit:
        return explicit
    # Binance event IDs include status and quantity. A replay of the same
    # execution under a revised order status still represents just one fill.
    if event.get("raw_type") in ("binance_execution_report", "binance_futures_order_trade_update"):
        fields = _id(event.get("event_id")).split(":")
        if len(fields) >= 5 and fields[2].isdigit():
            return fields[2]
    return ""


def _fill_totals(events: list[_Row], broker: str, currency: str | None, issues: list[str], *,
                 ignore_fees: bool = False):
    """Use a cumulative watermark once. Never add it to the same trades."""
    deltas = []
    watermarks = {}
    fee_units = set()
    cumulative_fees = defaultdict(set)
    fee_increases = defaultdict(dict)
    invalid = False
    for event in events:
        if event.get("reconciliation_warning") or event.get("financial_projection_proven") is False:
            issues.append("체결 기록에 추가 대조가 필요합니다.")
        applied = event.get("applied_quantity_mode") == "incremental"
        cumulative = event.get("quantity_mode") == "cumulative"
        qty = _number(event.get("quantity"))
        price = _number(event.get("price"))
        watermark = _number(event.get("cumulative_quantity"))
        if event.get("cumulative_quantity") is not None and watermark is None:
            invalid = True
            continue
        if cumulative and watermark is None and not applied:
            watermark = qty
        if watermark is not None:
            average = _number(event.get("cumulative_average_price"))
            if average:
                if watermark in watermarks and watermarks[watermark] not in (None, average):
                    issues.append("같은 누적 수량에 체결 단가가 서로 다릅니다.")
                watermarks[watermark] = average
            else:
                watermarks.setdefault(watermark, None)
        # Upbit may confirm the paid fee only on a zero-delta cancellation.
        cancel_fee = (broker == "upbit" and applied and cumulative and _state(event) == "canceled"
                      and qty == 0 and watermark and not event.get("reconciliation_warning"))
        if _state(event) not in _FILL and not cancel_fee:
            if qty:
                issues.append("체결 외 상태에 양수 수량이 있어 체결 합계에서 제외했습니다.")
            continue
        if qty is None or (not qty and not watermark) or (cumulative and watermark is None):
            invalid = True
            continue
        unit = _currency(event.get("fee_currency") or event.get("commissionAsset"))
        if broker == "upbit" and "fee_currency" not in event and "commissionAsset" not in event:
            unit = currency
        observed = (event.get("actual_fee_observed", True) is True and event.get("fee_mode") != "unavailable"
                    and event.get("cost_status") != "UNKNOWN")
        if observed:
            paid = _number(event.get("cumulative_fee"))
            if paid is not None and watermark is not None:
                cumulative_fees[watermark].add(paid)
                fee_units.add(unit)
                increase = _number(event.get("fee"))
                if (broker == "upbit" and applied and qty == 0 and event.get("fee_mode") == "cumulative"
                        and increase and event.get("actual_fee_observed") is True):
                    fee_increases[watermark][paid] = increase
        if not qty or (cumulative and not applied):
            continue
        if cumulative and broker == "upbit" and not _number(event.get("cumulative_average_price")):
            # On a PRICE order the fallback price may be the entire KRW budget.
            price = None
        fee = _number(event.get("fee")) if observed and (event.get("fee_mode") != "cumulative" or applied) else None
        if fee == 0 and event.get("actual_fee_observed") is not True and event.get("raw_type"):
            # Earlier stream parsers defaulted a missing fee to zero.
            fee = None
        if fee is not None:
            fee_units.add(unit)
        deltas.append((qty, price, fee))
    if invalid:
        issues.append("체결 수량이 유효하지 않습니다.")
        return None, None, None, None
    summed = sum((q for q, _, _ in deltas), Decimal(0))
    total = max(watermarks, default=summed)
    if total < summed and not _close(total, summed):
        issues.append("누적 수량보다 개별 체결 합계가 큽니다.")
        return None, None, None, None
    if not total:
        # A cancel or acknowledgement alone does not establish zero fills.
        return (total if watermarks else None), None, None, None
    complete = _close(summed, total)
    amount = fee = None
    if watermarks.get(total):
        amount = total * watermarks[total]
    elif complete and all(p for _, p, _ in deltas):
        amount = sum(q * p for q, p, _ in deltas)
    if ignore_fees:
        return total, amount, None, None
    if len(fee_units) == 1 and None not in fee_units:
        if len(cumulative_fees[total]) == 1:
            fee = next(iter(cumulative_fees[total]))
        elif cumulative_fees[total]:
            # Require each change to be backed by the exact delta applied to
            # the ledger. A conflicting raw report alone cannot settle costs.
            amounts = sorted(cumulative_fees[total])
            if all(current in fee_increases[total] and _close(previous + fee_increases[total][current], current)
                   for previous, current in zip(amounts, amounts[1:])):
                fee = amounts[-1]
            else:
                issues.append("같은 누적 체결 수량의 수수료 기록이 서로 다릅니다.")
        elif complete and all(f is not None for _, _, f in deltas):
            fee = sum(f for _, _, f in deltas)
    elif fee_units:
        issues.append("실제 수수료 통화가 없거나 서로 다릅니다.")
    return total, amount, fee, next(iter(fee_units)) if fee is not None else None


def _close(left: Decimal, right: Decimal) -> bool:
    # Legacy SQLite projections are REAL. Ignore only representation noise.
    return abs(left - right) <= max(left, right) * Decimal("1e-12")


def _diagnose(order: _Row, events: list[_Row], reference: str, issues: list[str],
              fee_rate: Decimal | None, *, ignore_fees: bool = False) -> _Row:
    broker, symbol, side, _ = _identity(order or (events[0] if events else {}))
    request = _dict(order.get("broker_request"))
    currency = _quote(broker, symbol, request, order)
    requested, amount, budget, limit = _request_values(broker, side, order, request)
    expected = _number(request.get("expected_fee", order.get("expected_fee")))
    expected_unit = _currency(request.get("expected_fee_currency", order.get("expected_fee_currency", currency)))
    local = _state(order) if order else "missing"
    states = {_state(event) for event in events}
    # A coalesced Upbit cancellation is stored as a partial fill to account
    # for its positive delta, with the terminal state retained separately.
    if broker == "upbit":
        states.update(e["reported_state"] for e in events
                      if _state(e) == "partially_filled" and e.get("reported_state") in ("canceled", "expired")
                      and e.get("applied_quantity_mode") == "incremental" and e.get("quantity_mode") == "cumulative"
                      and not e.get("reconciliation_warning"))
    terminal = states & _TERMINAL
    conflicts = []
    if len(terminal) > 1:
        conflicts.append("최종 체결·취소 기록이 서로 다릅니다.")
        reported = "unknown"
    elif terminal:
        reported = next(iter(terminal))
    elif "partially_filled" in states:
        reported = "partially_filled"
    else:
        reported = "acknowledged" if "acknowledged" in states else "unknown" if states else "missing"
    if not events:
        issues.append(_MISSING)
    if "unknown" in states or order.get("reconciliation_warning"):
        issues.append("주문 상태를 확정할 근거가 부족합니다.")
    last = _id(order.get("last_execution_event_id"))
    if last and last not in {_id(e.get("event_id")) for e in events}:
        issues.append("원장의 마지막 체결 기록이 조회 범위에 없습니다.")
    if order and local in _TERMINAL and reported in _TERMINAL and reported != local:
        conflicts.append("원장과 증권사의 최종 상태가 다릅니다.")
    elif order and (reported != local or reported not in _TERMINAL):
        issues.append("주문의 최종 상태를 대조해야 합니다.")
    cancel = "none"
    if reported == "canceled":
        cancel = "confirmed"
    elif local in {"cancel_pending", "unknown_cancel_result", "canceled"} or order.get("cancel_request_id"):
        cancel = ("filled" if reported == "filled" else
                  "pending" if local == "cancel_pending" else "unknown")
        if cancel in {"pending", "unknown"}:
            issues.append("취소 접수 후 최종 취소가 확인되지 않았습니다.")

    filled, cost, actual, unit = _fill_totals(events, broker, currency, issues, ignore_fees=ignore_fees)
    use_input = bool(not ignore_fees and order and fee_rate is not None and expected is None
                     and currency and cost and unit in (None, currency))
    if use_input:
        expected, expected_unit = cost * fee_rate, currency
    remaining = None
    if order:
        if not currency or not amount or (not budget and not requested):
            issues.append("주문 수량·금액 또는 통화를 확인할 수 없습니다.")
        if filled is not None:
            recorded = _number(order.get("filled_quantity"))
            if recorded is None:
                issues.append("원장에 누적 체결 수량이 없습니다.")
            elif not _close(filled, recorded):
                conflicts.append("원장과 증권사 체결 수량이 다릅니다.")
            if requested:
                if _close(requested, filled):
                    remaining = Decimal(0)
                else:
                    if requested > filled:
                        remaining = requested - filled
                    if requested < filled or reported == "filled":
                        conflicts.append("주문 수량과 최종 체결 수량이 맞지 않습니다.")
        elif reported in _FILL or reported == "canceled":
            issues.append("누적 체결 수량을 확인할 수 없습니다.")
        if filled:
            if not cost:
                issues.append("실제 체결 금액을 확인할 수 없습니다.")
            elif budget and amount and cost > amount and not _close(cost, amount):
                conflicts.append("체결 금액이 요청 예산을 넘었습니다.")
            elif limit and not _close(cost, limit * filled) and (
                    (side == "BUY" and cost > limit * filled) or (side == "SELL" and cost < limit * filled)):
                conflicts.append("체결 평균 단가가 지정가 조건을 벗어났습니다.")
            local_average = _number(order.get("average_fill_price"))
            if cost and local_average and not _close(cost, local_average * filled):
                conflicts.append("원장과 증권사 체결 평균 단가가 다릅니다.")
        if filled and not ignore_fees:
            if expected is None or actual is None:
                issues.append("예상 또는 실제 수수료를 확인할 수 없습니다.")
            elif expected_unit != unit:
                issues.append("수수료 통화가 달라 금액을 비교할 수 없습니다.")
            elif use_input and not _close(actual, expected):
                issues.append("입력한 수수료율의 예상액과 실제 수수료가 다릅니다.")
            elif reported == "filled" and not _close(actual, expected):
                conflicts.append("예상 수수료와 실제 수수료가 다릅니다.")
    return {
        "reference": reference, "broker_id": broker, "side": side, "currency": currency,
        "local_state": local, "broker_state": reported, "cancel_status": cancel,
        "requested_quantity": _decimal_text(requested), "filled_quantity": _decimal_text(filled),
        "remaining_quantity": _decimal_text(remaining), "requested_amount": _decimal_text(amount),
        "filled_amount": _decimal_text(cost), "expected_fee": _decimal_text(expected),
        "expected_fee_currency": expected_unit if expected is not None else None,
        **({"fee_basis": "input"} if use_input else {}),
        "actual_fee": _decimal_text(actual), "fee_currency": unit,
        "status": "mismatch" if conflicts else "review" if issues else "match",
        "issues": list(dict.fromkeys(conflicts + issues)),
    }


def build_order_diagnostic_rows(orders: list[_Row], events: list[_Row], *, fee_percent: str | None = None) -> list[_Row]:
    """Return report-local aliases. Never project broker IDs, payloads or free text."""
    if fee_percent is not None and (
        not isinstance(fee_percent, str)
        or not re.fullmatch(r"[0-9]{1,3}(?:\.[0-9]{1,8})?", fee_percent)
        or Decimal(fee_percent) > 100
    ):
        raise ValueError("수수료율은 0~100% 사이의 소수점 8자리 이하 숫자로 입력하세요.")
    rows = [_dict(item) for item in orders if _dict(item).get("dry_run") is not True]
    identities = [_identity(row) for row in rows]
    by_key = defaultdict(list)
    by_client = Counter()
    for i, key in enumerate(identities):
        broker, symbol, side, number = key
        if broker != "unknown" and symbol and side != "unknown" and number:
            by_key[key].append(i)
        client = _id(rows[i].get("idempotency_key"))
        if client:
            by_client[(broker, client)] += 1

    problems, linked, unlinked = defaultdict(list), defaultdict(list), []
    seen = {}
    seen_trades = set()
    for item in events:
        event = _event(_dict(item))
        if event.get("state") in ("account_snapshot", "position_snapshot"):
            continue
        key = _identity(event)
        matches = by_key.get(key, ())
        identifier = _id(event.get("event_id"))
        trade = _trade_id(event)
        if not identifier or identifier in seen:
            message = "체결 기록의 식별자가 중복되거나 없습니다."
            if identifier in seen:
                problems[seen[identifier]].append(message)
        elif len(matches) > 1:
            message = _DUPLICATE
        elif not matches:
            message = "증권사 기록과 연결되는 주문을 조회 범위에서 찾지 못했습니다."
        elif not _compatible(rows[matches[0]], event):
            message = _AMBIGUOUS
        elif trade and (key, trade) in seen_trades:
            message = "같은 체결 번호가 반복되어 한 번만 계산했습니다."
        else:
            linked[matches[0]].append(event)
            seen[identifier] = matches[0]
            if trade:
                seen_trades.add((key, trade))
            continue
        if not matches:
            unlinked.append((event, message))
        for i in matches:
            problems[i].append(message)

    result = []
    with localcontext() as ctx:
        ctx.prec = 150
        fee_rate = Decimal(fee_percent) / 100 if fee_percent is not None else None
        for i, row in enumerate(rows):
            key = identities[i]
            if len(by_key[key]) > 1 or by_client[key[0], _id(row.get("idempotency_key"))] > 1:
                problems[i].append(_DUPLICATE)
            result.append(_diagnose(row, linked[i], f"O{i + 1:04d}", problems[i], fee_rate))
        for i, (event, reason) in enumerate(unlinked):
            result.append(_diagnose({}, [event], f"E{i + 1:04d}", [reason], None))
    return result
