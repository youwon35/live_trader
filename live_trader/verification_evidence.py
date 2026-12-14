"""Per-dispatch evidence for an existing local comparison. No execution authority or I/O."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import timezone
from decimal import Decimal, localcontext
from hashlib import sha256
import json

from .balance_diagnostics import _observation, _stamp
from .order_diagnostic_rows import (
    _close, _compatible, _diagnose, _dict, _event, _id, _identity, _number, _state, _text, _trade_id,
)
from .readiness_orders import _simulated
from .status_observation import BROKER_IDS


def _metric(status, label, detail):
    return {"status": status, "label": label, "detail": detail}


def _order_key(broker, order):
    # Local dispatch and idempotency keys are mandatory even before ACK. Never
    # include the mutable ticket, report alias, or *current* account settings.
    local, client = _id(order.get("order_id")), _id(order.get("idempotency_key"))
    if not local or not client:
        raise ValueError("missing dispatch identity")
    scope = [_id(source.get(key))
             for source in (order, _dict(order.get("broker_request")), _dict(order.get("metadata")),
                            _dict(order.get("canary_scope")))
             for key in ("account", "account_id", "account_fingerprint", "native_account_fingerprint",
                         "accountFingerprint")]
    return sha256(json.dumps([broker, local, client, scope], separators=(",", ":")).encode()).hexdigest()


def _kind(order):
    purpose = _text(order.get("execution_purpose") or order.get("executionPurpose")).upper()
    if purpose == "FUNCTIONAL_TEST" or order.get("functional_test"):
        return "functional"
    if (not purpose and order.get("promotion_eligible", True) is True
            and order.get("promotionEligible", True) is True and _live(order)):
        return "ordinary"
    return "unclassified"


def _live(order):
    return (order.get("dry_run") is False and order.get("simulated", False) is False
            and _text(order.get("mode")).upper() in ("SMALL_LIVE", "FULL_LIVE"))


def _reliable_event(order, event, created, now):
    saved = _dict(event.get("raw"))
    if ("state" in saved or "status" in saved) and _state(saved) != _state(event):
        return False
    for field in ("quantity", "price"):
        if field in saved:
            value, stored = _number(event.get(field)), _number(saved[field])
            if value is None or stored is None or not _close(value, stored):
                return False
    for layer in (event, saved, _dict(saved.get("raw"))):
        if (_simulated(layer) or layer.get("dry_run", False) is not False
                or layer.get("simulated", False) is not False or layer.get("financial_projection_proven") is False
                or layer.get("reconciliation_warning")):
            return False
    at = _stamp(event.get("occurred_at"))
    # The ledger can supply an insertion time when the adapter omitted the
    # original event timestamp. It is not evidence of when this order filled.
    return (at is not None and at == _stamp(saved.get("occurred_at"))
            and at <= now and (created is None or at >= created)
            and _compatible(order, event) and bool(_id(event.get("event_id"))))


def _kis_confirmed(report, row, order, linked):
    # A complete domestic read can append a row-specific conflict after the
    # initial match. Do not discard this evidence when separating fee checks.
    if report["warnings"]:
        return False
    rate = report.get("fee_percent")
    with localcontext() as ctx:
        ctx.prec = 150
        initial = _diagnose(order, linked, row["reference"], [], Decimal(rate) / 100 if rate is not None else None)
    return initial == row


def _acceptance(order, row, trusted):
    state = row["broker_state"]
    if state == "rejected" or row["local_state"] == "rejected":
        return _metric("blocked", "거절 기록", "거절 기록이 있습니다. 주문·체결에서 최종 상태를 대조하세요.")
    if trusted and state in ("acknowledged", "partially_filled", "filled", "canceled"):
        return _metric("verified", "접수 확인", "주문과 연결된 증권사 접수 또는 후속 처리 기록이 있습니다.")
    if _id(order.get("broker_order_id")):
        return _metric("attention", "접수 대조", "주문번호가 있지만 연결된 증권사 기록을 확정할 수 없습니다.")
    return _metric("unknown", "접수 미확인", "증권사 주문번호와 연결된 접수 기록이 필요합니다.")


def _fill(row, trusted, order, linked):
    state = row["broker_state"]
    quantity = _number(row.get("filled_quantity"))
    if not trusted:
        return _metric("unknown", "체결 미확인", "실거래 구분과 주문·체결 식별 정보, 조회 범위 또는 시각을 확인하세요.")
    if state == "partially_filled" or (state == "canceled" and quantity):
        return _metric("attention", "부분 체결", "부분 체결 기록이 있습니다. 남은 수량과 취소 결과를 별도로 확인하세요.")
    if state == "canceled":
        return _metric("attention", "취소 기록", "취소 기록만으로 체결 여부나 수량을 확정할 수 없습니다.")
    if state != "filled":
        return _metric("unknown", "체결 미확인", "주문과 연결된 최종 체결 기록이 없습니다.")
    # Reuse the exact same quantity, price, cancellation and watermark
    # checks as the report. Fee-only exceptions belong to their own stage.
    with localcontext() as ctx:
        ctx.prec = 150
        checked = _diagnose(order, linked, row["reference"], [], None, ignore_fees=True)
    if (row["local_state"] == "filled" and quantity and _number(row.get("filled_amount"))
            and checked["status"] == "match"):
        return _metric("verified", "체결 확인", "원장과 증권사의 최종 체결 수량과 금액을 대조했습니다.")
    return _metric("attention", "체결 대조", "체결 기록이 있지만 수량·금액 등의 대조가 끝나지 않았습니다.")


def _fee(row, trusted, fill):
    paid, expected = _number(row.get("actual_fee")), _number(row.get("expected_fee"))
    if not trusted or paid is None or not row.get("fee_currency"):
        return _metric("unknown", "비용 미확인", "실제 수수료와 통화를 확인할 수 없습니다. 미확인은 0원이 아닙니다.")
    if row.get("fee_basis") == "input":
        return _metric("attention", "입력률 비교", "직접 입력한 수수료율은 주문 당시의 독립된 예상액이 아닙니다.")
    if expected is None or row.get("expected_fee_currency") != row["fee_currency"] or row["broker_state"] != "filled":
        return _metric("attention", "대조 필요", "최종 체결과 같은 통화의 예상 수수료가 필요합니다.")
    if not _close(paid, expected):
        return _metric("attention", "차이 발견", "기록된 실제 수수료와 같은 통화의 예상 수수료가 다릅니다.")
    if fill["status"] != "verified":
        return _metric("attention", "대조 필요", "최종 체결 대조가 끝난 뒤 수수료를 확인하세요.")
    return _metric("verified", "일치", "기록된 실제 수수료와 같은 통화의 예상액이 일치합니다.")


def _balance(broker, order, row, cache, report, fill_at, now):
    unknown = _metric("unknown", "잔고 미확인", "체결 이후 같은 계좌·통화의 별도 잔고 조회와 원장 대조가 필요합니다.")
    if not fill_at or not row.get("currency"):
        return unknown
    observed = _observation(cache, broker, "account", now, 60)
    if not observed or observed <= fill_at:
        return unknown
    accounts = [a for a in cache.get("accounts") or [] if isinstance(a, dict)
                and a.get("broker_id") == broker and a.get("currency") == row["currency"]]
    balances = [b for b in report["balance_rows"] if b["kind"] == "cash" and b["currency"] == row["currency"]]
    if len(accounts) != 1 or len(balances) != 1 or balances[0]["status"] == "review":
        return unknown
    account = _id(order.get("account") or _dict(order.get("broker_request")).get("account"))
    if not account or _id(accounts[0].get("account")) != account:
        return unknown
    if balances[0]["status"] == "mismatch":
        return _metric("attention", "잔고 차이", "체결 후 조회한 현금과 원장이 다릅니다. 다른 거래의 영향도 확인하세요.")
    # The present ledger has no per-order debit/credit link. Even a matched
    # post-fill observation cannot prove which transaction changed the balance.
    return _metric("attention", "잔고 대조", "체결 후 현금과 원장이 일치합니다. 이 주문의 개별 입출금 반영은 미확인입니다.")


def _sale(side, fill):
    if side != "sell":
        return _metric("unknown", "연결 미확인", "이 주문과 특정 매도 주문의 연결 근거가 없습니다. 매도 이력을 별도로 확인하세요.")
    if fill["status"] == "verified":
        return _metric("verified", "매도 체결", "이 매도 주문의 체결만 확인했습니다. 특정 매수분의 청산 여부는 미확인입니다.")
    return _metric(fill["status"], "매도 미확인", "이 매도 주문의 최종 체결 대조가 필요합니다.")


def build_verification_evidence(broker, data, cache, report, now):
    """Return checkpoints for storage. Internal order_key must never leave the store."""
    if broker not in BROKER_IDS or report.get("broker_id") != broker:
        raise ValueError("broker mismatch")
    now = now.astimezone(timezone.utc)
    # Keep exactly the same index as _build_report. Unlinked E aliases cannot
    # provide an order history; skipped simulated rows must not shift O aliases.
    orders = [order for order in data["orders"] if order.get("dry_run") is not True]
    counts = Counter(_identity(order) for order in orders)
    clients = Counter(_id(order.get("idempotency_key")) for order in orders)
    events, event_ids = defaultdict(list), Counter()
    for raw in data["events"]:
        event = _event(raw)
        if event.get("state") in ("account_snapshot", "position_snapshot"):
            continue
        events[_identity(event)].append(event)
        event_ids[_id(event.get("event_id"))] += 1

    checkpoints = []
    for index, order in enumerate(orders):
        if _simulated(order):
            continue
        key = _identity(order)
        provider, symbol, direction, ticket = key
        row = report["order_rows"][index]
        reference = f"O{index + 1:04d}"
        if (row["reference"] != reference or provider != broker or row["broker_id"] != broker
                or row["side"] != direction):
            raise ValueError("report order mismatch")
        kind = _kind(order)
        created = _stamp(order.get("created_at_utc") or order.get("created_at"))
        linked = events[key]
        trades = [trade for event in linked if (trade := _trade_id(event))]
        trusted = bool(kind != "unclassified" and _live(order) and (created is None or created <= now)
                   and not data["truncated"] & {"orders", "events"} and not order.get("reconciliation_warning")
                   and ticket and symbol and direction in ("BUY", "SELL") and counts[key] == 1
                   and clients[_id(order.get("idempotency_key"))] == 1 and linked
                   and len(trades) == len(set(trades))
                   and all(event_ids[_id(e.get("event_id"))] == 1 and _reliable_event(order, e, created, now)
                           for e in linked)
                   and (broker != "kis" or _kis_confirmed(report, row, order, linked)))
        fill = _fill(row, trusted, order, linked)
        fill_at = max((_stamp(e["occurred_at"]) for e in linked if _state(e) == "filled"),
                      default=None) if trusted and _number(row.get("filled_quantity")) else None
        side = direction.lower()
        checkpoints.append({
            "order_key": _order_key(broker, order), "reference": reference,
            "ordered_at": created.isoformat() if created and created <= now else None,
            "kind": kind, "side": side,
            "acceptance": _acceptance(order, row, trusted), "fill": fill,
            "balance": _balance(broker, order, row, cache, report, fill_at, now),
            "fee": _fee(row, trusted, fill), "sale": _sale(side, fill),
            "settlement": _metric("unknown", "정산 미확인", "체결·잔고 대조와 별도로 이 주문에 연결된 최종 정산 증빙이 필요합니다."),
        })
    return checkpoints
