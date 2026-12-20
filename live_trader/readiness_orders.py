"""Read-only broker diagnostics. No runtime import, account read, report save or trading decision."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import sqlite3

from .kis_order_identity import kis_order_key
from .order_diagnostic_rows import _close, build_order_diagnostic_rows
from .status_observation import BROKER_IDS, DEFAULT_OBSERVATION_MAX_AGE_SECONDS, observation_age_seconds


# Keep the durable state taxonomy in sync with state._TERMINAL_ORDER_STATES.
# A local queue flag cannot establish that an uncertain dispatch was canceled.
_CLOSED = ("dry_run", "filled", "canceled", "cancelled", "expired", "retry_exhausted",
           "adapter_blocked", "risk_blocked", "broker_rejected", "rejected", "failed")
_ORDER_LIMIT, _EVENT_LIMIT = 200, 500
_BAD_INPUT = (ValueError, TypeError, LookupError, ArithmeticError, AttributeError, RecursionError)


def _metric(status, label, detail, observed=None):
    result = {"status": status, "label": label, "detail": detail}
    if observed is not None:
        result["observed_at"] = observed.isoformat()
    return result


def _name(value):
    return value.strip().lower() if isinstance(value, str) else ""


def _simulated(row):
    return (row.get("dry_run") is True or row.get("simulated") is True or _name(row.get("state")) == "dry_run"
            or _name(row.get("mode")) in {"dry_run", "paper", "simulation", "simulated", "shadow", "backtest"}
            or _name(row.get("queue_state")) == "simulated"
            or _name(row.get("order_id")).startswith("live-dry-"))


def _read(ledger):
    """Read each broker's recent history and every older nonterminal order."""
    result = {broker: ([], []) for broker in BROKER_IDS}
    uri = ledger.path.resolve().as_uri() + "?mode=ro"
    placeholders = ",".join("?" for _ in _CLOSED)
    with closing(sqlite3.connect(uri, timeout=0.2, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        recent = set()
        for broker, (orders, events) in result.items():
            orders.extend(db.execute("""
                SELECT rowid AS rid, * FROM order_dispatch_journal WHERE broker_id = ?
                ORDER BY updated_at DESC, rowid DESC LIMIT ?
            """, (broker, _ORDER_LIMIT + 1)))
            recent.update(row["rid"] for row in orders)
            events.extend(db.execute("""
                SELECT * FROM execution_events WHERE broker_id = ?
                ORDER BY occurred_at DESC, rowid DESC LIMIT ?
            """, (broker, _EVENT_LIMIT + 1)))
        # Scan the compact state index once, reading JSON only for orders
        # that remain unresolved. The extra recent row marks truncation.
        for row in db.execute(f"""
            SELECT rowid AS rid, * FROM order_dispatch_journal WHERE rowid IN (
                SELECT rowid FROM order_dispatch_journal
                WHERE lower(trim(state)) NOT IN ({placeholders})
            ) ORDER BY updated_at DESC, rowid DESC
        """, _CLOSED):
            if row["rid"] not in recent and row["broker_id"] in result:
                result[row["broker_id"]][0].append(row)
    return result


def _unpack(dispatches, event_rows, pending):
    history, events = [], []
    inconsistent = False
    for rank, row in enumerate(dispatches, start=1):
        try:
            order = json.loads(row["order_json"])
        except _BAD_INPUT:
            order = None
        if not isinstance(order, dict) or not row["order_id"] or any(
            key in order and str(order[key] or "") != row[key]
            for key in ("broker_id", "order_id", "idempotency_key", "broker_order_id", "state")
        ):
            # Keep counting unknown dispatches, even if a separate row is corrupt.
            inconsistent = True
            if _name(row["state"]) not in _CLOSED:
                pending[row["order_id"]] = {}
            continue
        if _simulated(order):
            continue
        order.update({key: row[key] for key in ("broker_id", "order_id", "idempotency_key",
                                                "broker_order_id", "state", "created_at")})
        if _name(order["state"]) not in _CLOSED:
            pending[order["order_id"]] = order
        if rank <= _ORDER_LIMIT:
            history.append(order)
    if inconsistent:
        raise ValueError("Inconsistent order record")
    for row in event_rows[:_EVENT_LIMIT]:
        event = dict(row)
        saved = json.loads(event.pop("raw_json"))
        if not isinstance(saved, dict):
            raise ValueError("Invalid execution record")
        if _simulated(saved) or (isinstance(saved.get("raw"), dict) and _simulated(saved["raw"])):
            continue
        events.append({**event, "raw": saved})
    return history, events


def _kis_pending(truth, pending, now):
    """Only a recent complete domestic read can add official orders to the local set."""
    if not truth:
        return 0, ""
    age = observation_age_seconds(truth.get("observedAt"), now)
    if (truth.get("complete") is not True or truth.get("fresh") is not True or truth.get("lastError")
            or age is None or age > 45 or not isinstance(truth.get("orders"), list)):
        return 0, "국내 주문 조회가 오래됐거나 불완전합니다."
    seen = set()
    local_keys = {kis_order_key(row) for row in pending.values()}
    ambiguous = bool(truth.get("ambiguousBrokerOrderIds"))
    additional = 0
    for item in truth["orders"]:
        key = kis_order_key(item)
        if not key or key in seen:
            ambiguous = True
            continue
        seen.add(key)
        if _name(item.get("state")) not in _CLOSED and key not in local_keys:
            additional += 1
    return additional, "국내 주문 식별 정보가 없거나 중복됩니다." if ambiguous else ""


def _pending_metric(pending, history, note, extra=0):
    count = len(pending) + extra
    if count:
        return _metric("attention", f"미해결 {count}건",
                       f"프로그램 미해결 {len(pending)}건. "
                       + (f"국내 조회에만 남은 주문 {extra}건. " if extra else "")
                       + note + "주문·체결에서 접수, 부분 체결, 취소 결과를 대조하세요.")
    if note:
        return _metric("unknown", "추가 확인", note)
    if not history:
        return _metric("unknown", "기록 없음", "대조할 프로그램 주문이 없습니다. 증권사 미체결 여부는 미확인입니다.")
    return _metric("verified", "원장 미결 0건", "프로그램 원장과 메모리의 미해결 주문은 0건입니다. 증권사 전체 미체결을 보장하지 않습니다.")


def _fill_stamp(events, now):
    times = []
    for event in events:
        if _name(event.get("state")) not in {"filled", "partial", "partially_filled", "done", "executed"}:
            continue
        value = event["raw"].get("occurred_at")
        if not isinstance(value, str) or len(value) < 19 or observation_age_seconds(value, now) is None:
            return None
        times.append(datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc))
    return max(times, default=None)


def _history_metrics(history, events, now, note):
    rows = build_order_diagnostic_rows(history, events)
    # A live functional test may still leave risk, but it is not normal trading history.
    if any(_name(row.get("execution_purpose") or row.get("executionPurpose")) == "functional_test"
           or row.get("promotion_eligible") is False or row.get("promotionEligible") is False
           or ("dry_run" in row and type(row["dry_run"]) is not bool) for row in history):
        note += "기능 시험 또는 용도가 불분명한 주문이 포함돼 있습니다."
    fills = [row for row in rows if row["local_state"] != "missing" and row["filled_quantity"] not in (None, "0")]
    paid = [row for row in fills if row["actual_fee"] is not None and row["fee_currency"]]
    compared = [row for row in paid if row["expected_fee"] is not None
                and row["expected_fee_currency"] == row["fee_currency"]]
    # Apply the same tolerance for SQLite REAL roundoff as the detailed report.
    different = sum(not _close(Decimal(r["expected_fee"]), Decimal(r["actual_fee"])) for r in compared)
    observed = _fill_stamp(events, now)
    issues = sum(row["status"] != "match" for row in rows)
    if fills and (observed is None or (now - observed).total_seconds() > DEFAULT_OBSERVATION_MAX_AGE_SECONDS):
        note += "최근 체결 시각이 불분명하거나 60초가 지났습니다."
    if issues:
        note += f"주문 대조 필요 {issues}건."
    if not fills:
        return {
            "fills": _metric("attention" if note else "unknown", "체결 미확인",
                             "저장된 주문과 연결된 체결을 확인할 수 없습니다. " + note),
            "fees": _metric("unknown", "자료 없음", "저장된 체결과 연결된 실제 수수료가 없습니다."),
        }
    fee_note = f"기록상 실제 수수료 {len(paid)}건, 동일 통화 예상액 대조 {len(compared)}건, 차이 {different}건. "
    fee_status = "unknown" if not paid else "attention" if note or different or len(compared) < len(fills) else "verified"
    fee_label = f"차이 {different}건" if different else f"대조 {len(compared)}건" if compared else "대조 미확인"
    return {
        "fills": _metric("attention" if note else "verified", f"기록 {len(fills)}건",
                         f"저장된 체결이 연결된 주문 {len(fills)}건. 현재 계좌의 전체 체결 내역은 아닙니다. " + note,
                         observed),
        "fees": _metric(fee_status, fee_label, fee_note + (note if paid else "실제 수수료 미확인은 0원을 뜻하지 않습니다."),
                        observed if len(paid) == len(fills) else None),
    }


def build_readiness_orders(ledger, *, active_orders=(), kis_truth=None, now=None):
    """Only aggregate counts and timestamps leave this read-only evidence boundary."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        data = _read(ledger)
    except (OSError, sqlite3.Error, *_BAD_INPUT):
        data = {}
    result = {}
    active_orders = active_orders if isinstance(active_orders, (tuple, list)) else ()
    for broker in BROKER_IDS:
        pending = {}
        for i, row in enumerate(active_orders):
            if (not isinstance(row, dict) or _name(row.get("broker_id")) != broker
                    or _simulated(row) or _name(row.get("state")) in _CLOSED):
                continue
            identifier = row.get("order_id")
            pending[identifier if isinstance(identifier, str) and identifier.strip() else i] = row
        try:
            dispatches, event_rows = data[broker]
            history, events = _unpack(dispatches, event_rows, pending)
            extra, note = _kis_pending(kis_truth, pending, now) if broker == "kis" else (0, "")
            unresolved = _pending_metric(pending, history, note, extra)
            if len(dispatches) > _ORDER_LIMIT or len(event_rows) > _EVENT_LIMIT:
                note += "최근 주문 200건·이벤트 500건만 대조했습니다."
            result[broker] = {"unresolved": unresolved, **_history_metrics(history, events, now, note)}
        except _BAD_INPUT:
            detail = "주문 원장을 읽거나 저장된 근거를 대조할 수 없습니다."
            extra = 0
            if broker == "kis":
                try:
                    extra, note = _kis_pending(kis_truth, pending, now)
                    detail += " " + note
                except _BAD_INPUT:
                    detail += " 국내 주문 조회도 확인할 수 없습니다."
            result[broker] = {"unresolved": _pending_metric(pending, [], detail, extra),
                              "fills": _metric("unknown", "체결 미확인", detail),
                              "fees": _metric("unknown", "대조 미확인", detail)}
    return result
