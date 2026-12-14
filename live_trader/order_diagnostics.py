"""Local order diagnostics. This module cannot acquire trading authority or contact a broker."""
from __future__ import annotations

import copy
import hashlib
import json
import logging
import re
import sqlite3
import threading
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

from .balance_diagnostics import build_balance_diagnostics
from .kis_order_identity import kis_order_key
from .order_diagnostic_rows import build_order_diagnostic_rows
from .status_observation import BROKER_IDS, observation_age_seconds
from .verification_history import append_changes


BROKERS = frozenset(BROKER_IDS)
HISTORY_LIMIT = 20
LOG = logging.getLogger(__name__)


def _check_kis_snapshot(orders, rows, truth, now, warnings):
    """Some ambiguous KIS orders are deliberately withheld from the event feed."""
    age = observation_age_seconds(truth.get("observedAt"), now)
    current = truth.get("orders")
    if (truth.get("complete") is not True or truth.get("fresh") is not True
            or truth.get("lastError") or age is None or age > 60 or not isinstance(current, list)):
        warnings.append("최근 한국투자증권 국내 주문 조회가 없어 원장과 전체 주문 목록을 비교할 수 없습니다.")
        return
    keys = [kis_order_key(item) for item in current]
    if truth.get("ambiguousBrokerOrderIds") or not all(keys) or len(set(keys)) != len(keys):
        warnings.append("주문번호가 중복되거나 식별 근거가 부족해 일부 국내 주문의 연결을 보류했습니다.")
    known = {kis_order_key(order) for order in orders}
    extra = len(set(keys) - known - {""})
    if extra:
        warnings.append(f"최근 국내 조회 중 프로그램 주문과 연결되지 않은 기록이 {extra}건 있습니다. 다른 경로의 주문도 확인하세요.")
    by_key = {key: item for key, item in zip(keys, current) if key}
    for order, row in zip(orders, rows):
        key = kis_order_key(order)
        if not key or row["currency"] != "KRW":
            continue
        item = by_key.get(key)
        if item is None:
            issue = "최근 국내 주문 조회 범위에서 확인되지 않습니다. 조회 기간과 주문일을 확인하세요."
        elif item.get("state") == "accepted" and row["broker_state"] == "acknowledged":
            continue
        elif item.get("state") != row["broker_state"]:
            issue = "저장된 체결 기록과 최신 국내 주문 조회의 상태가 다릅니다."
        else:
            continue
        row["issues"].append(issue)
        if row["status"] == "match":
            row["status"] = "review"


def _build_report(broker, data, cache, execution, previous, now, source, fee_percent):
    # No raw rows, account identifiers, error messages, lookup keys or restart
    # fingerprints belong in the public payload.
    orders = [order for order in data["orders"] if order.get("dry_run") is not True]
    rows = build_order_diagnostic_rows(orders, data["events"], fee_percent=fee_percent)
    warnings = []
    if data["truncated"] & {"orders", "events"}:
        warnings.append("최근 주문 200건·체결 이벤트 500건 범위입니다. 누락이나 중복 표시는 더 오래된 원장과 대조하세요.")
        for row in rows:
            row["status"] = "review"
            row["issues"].append("조회 범위 밖에 관련 기록이 있을 수 있습니다.")
    if not orders:
        warnings.append("비교할 프로그램 주문 기록이 없습니다.")
    if not data["events"]:
        warnings.append("저장된 증권사 주문·체결 이벤트가 없습니다. 미체결로 단정할 수 없습니다.")
    if broker == "kis":
        _check_kis_snapshot(orders, rows, execution.get("kis_truth", {}), now, warnings)
    observation = (execution.get("broker_observations") or {}).get(broker, {})
    coverage = (execution.get("read_coverage") or {}).get(broker, {})
    age = observation_age_seconds(observation.get("observedAt"), now)
    if (broker != "kis" or coverage.get("coverage") != "COMPLETE_ORDER_EXECUTION_READ"
            or coverage.get("status") != "success" or observation.get("status") != "success"
            or observation.get("executionReadScope") != "KIS_DOMESTIC_ONLY"
            or age is None or age > 60 or any(row.get("currency") != "KRW" for row in rows)):
        warnings.append("저장된 기록만 비교했습니다. 증권사 전체 주문·체결이나 누락 여부를 확정할 수 없습니다.")
    balances = build_balance_diagnostics(
        broker, cache, data["cash"], data["positions"], previous=previous, now=now,
    )
    if data["truncated"] & {"cash", "positions"}:
        warnings.append("잔고 비교 범위를 초과했습니다. 재시작 비교 기준으로 사용하지 않습니다.")
        balances["baseline"] = None
        balances["restart"] = {"status": "review", "issue": "잔고 자료가 일부만 포함됐습니다.", "count": 0}
        for row in balances["rows"]:
            row.update(status="review", issue="잔고 자료가 일부만 포함됐습니다.")
    statuses = {item["status"] for item in [*rows, *balances["rows"], balances["restart"]]}
    status = "mismatch" if "mismatch" in statuses else "review" if warnings or "review" in statuses else "match"
    report = {
        "version": 1, "broker_id": broker, "created_at": now.isoformat(), "source": source,
        "status": status, "warnings": warnings, "fee_percent": fee_percent,
        "order_rows": rows, "balance_rows": balances["rows"], "restart": balances["restart"],
    }
    return report, balances["baseline"]


def _encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


class DiagnosticReports:
    """A bounded local history, separate from the trading ledger and its decisions."""

    def __init__(self, ledger, state, observation_lock):
        self.ledger = ledger
        self.path = ledger.path.with_name(ledger.path.name + ".diagnostics.sqlite3")
        self.state = state
        self.observation_lock = observation_lock
        self.session = uuid4().hex
        self._writing = threading.Lock()
        self._queue_lock = threading.Lock()
        self._pending = {}
        self._completed = {}
        self._followup = {}
        self._worker = None

    def _read_inputs(self, broker, revision):
        # No database work while the trading application holds the observation lock.
        with self.observation_lock:
            current = self.state.get("account_configuration_revision")
            if revision is not None and current != revision:
                raise ValueError("account changed")
            cache = copy.deepcopy(self.state.get("broker_reconciliation", {}))
            execution = self.state.get("execution_events")
            context = {name: copy.deepcopy((execution or {}).get(name, {}))
                       for name in ("broker_observations", "read_coverage")}
            if broker == "kis":
                context["kis_truth"] = copy.deepcopy(self.state.get("broker_order_truth", {}).get("kis", {}))
        data = self.ledger.diagnostic_rows(broker)
        with self.observation_lock:
            if (current != self.state.get("account_configuration_revision")
                    or cache != self.state.get("broker_reconciliation", {})
                    or execution is not self.state.get("execution_events")
                    or (broker == "kis" and context["kis_truth"] !=
                        self.state.get("broker_order_truth", {}).get("kis", {}))):
                raise ValueError("observation changed")
        return data, cache, context

    def _save(self, broker, fee_percent=None, *, automatic=False, revision=None):
        with self._writing:
            if revision is None:
                with self.observation_lock:
                    revision = self.state.get("account_configuration_revision")
            data, cache, execution = self._read_inputs(broker, revision)
            with closing(sqlite3.connect(self.path, timeout=1)) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("""CREATE TABLE IF NOT EXISTS reports (
                    seq INTEGER PRIMARY KEY, report_id TEXT NOT NULL UNIQUE,
                    broker TEXT NOT NULL, created_at TEXT NOT NULL, source TEXT NOT NULL,
                    status TEXT NOT NULL, body TEXT NOT NULL, checksum TEXT NOT NULL)""")
                conn.execute("""CREATE TABLE IF NOT EXISTS baselines (
                    broker TEXT NOT NULL, session TEXT NOT NULL, payload TEXT NOT NULL,
                    UNIQUE(broker, session))""")
                prior = conn.execute(
                    "SELECT payload FROM baselines WHERE broker=? AND session<>? ORDER BY rowid DESC LIMIT 1",
                    (broker, self.session),
                ).fetchone()
                now = datetime.now(timezone.utc)
                report, baseline = _build_report(
                    broker, data, cache, execution, json.loads(prior[0]) if prior else None,
                    now, "automatic" if automatic else "manual", fee_percent,
                )
                append_changes(conn, broker, data, cache, report, now)
                body = _encode(report)
                report_id = uuid4().hex
                conn.execute("""INSERT INTO reports(report_id,broker,created_at,source,status,body,checksum)
                                VALUES(?,?,?,?,?,?,?)""",
                             (report_id, broker, report["created_at"], report["source"],
                              report["status"], body, _digest(body)))
                conn.execute("""DELETE FROM reports WHERE broker=? AND seq NOT IN
                                (SELECT seq FROM reports WHERE broker=? ORDER BY seq DESC LIMIT ?)""",
                             (broker, broker, HISTORY_LIMIT))
                if baseline is not None:
                    # Retain one valid snapshot per session, never compare two saves
                    # in the same process as if a restart had happened.
                    conn.execute("INSERT OR REPLACE INTO baselines VALUES(?,?,?)",
                                 (broker, self.session, _encode(baseline)))
                    conn.execute("""DELETE FROM baselines WHERE broker=? AND rowid NOT IN
                                    (SELECT rowid FROM baselines WHERE broker=? ORDER BY rowid DESC LIMIT 2)""",
                                 (broker, broker))
                with self.observation_lock:
                    if revision != self.state.get("account_configuration_revision"):
                        raise ValueError("account changed")
            return report_id

    def _history(self, broker, report_id):
        result = {"ok": True, "history": [], "report": None, "report_id": None}
        if self.path.exists():
            uri = self.path.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=1)) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute("BEGIN")
                meta = conn.execute("""SELECT report_id,created_at,status,source FROM reports
                                        WHERE broker=? ORDER BY seq DESC LIMIT ?""", (broker, HISTORY_LIMIT))
                result["history"] = [dict(item) for item in meta]
                if result["history"]:
                    selected = report_id or result["history"][0]["report_id"]
                    row = conn.execute("SELECT * FROM reports WHERE broker=? AND report_id=?",
                                       (broker, selected)).fetchone()
                    if row and _digest(row["body"]) == row["checksum"]:
                        report = json.loads(row["body"])
                        if (report["version"] == 1 and report["broker_id"] == broker
                                and all(report[k] == row[k] for k in ("created_at", "status", "source"))):
                            result.update(report_id=selected, report=report)
                            return result
                    raise ValueError("unavailable report")
        if report_id is not None:
            raise ValueError("missing report")
        return result

    def request(self, payload, *, create=False):
        allowed = {"broker_id", "fee_percent" if create else "report_id"}
        invalid = {"ok": False, "reason": "거래처와 대조 조건을 다시 확인하세요."}
        if not isinstance(payload, dict) or set(payload) - allowed:
            return invalid
        broker = payload.get("broker_id")
        if not isinstance(broker, str) or broker not in BROKERS:
            return invalid
        if "report_id" in payload and not (
            isinstance(payload["report_id"], str) and re.fullmatch(r"[a-f0-9]{32}", payload["report_id"])
        ):
            return invalid
        fee = payload.get("fee_percent")
        if "fee_percent" in payload and not (
            isinstance(fee, str) and re.fullmatch(r"[0-9]{1,3}(?:\.[0-9]{1,8})?", fee) and Decimal(fee) <= 100
        ):
            return invalid
        try:
            report_id = self._save(broker, fee) if create else payload.get("report_id")
            return self._history(broker, report_id)
        except (OSError, sqlite3.Error, ValueError, TypeError, ArithmeticError, LookupError, AttributeError):
            return {"ok": False, "reason": "보고서를 확인할 수 없습니다. 원장과 저장 공간을 확인한 뒤 새로고침하세요."}

    def schedule(self, new_events, snapshots, revision, *, dispatch_broker=None):
        """Coalesce repeated polls. No network, ledger reads or joins on the polling thread."""
        changed = {event.get("broker_id") for event in new_events} & BROKERS
        if dispatch_broker in BROKERS:
            changed.add(dispatch_broker)
        with self._queue_lock:
            for broker in (snapshots & BROKERS) | changed:
                # A fill and the balance reflecting it can arrive in separate polls.
                # Observe the next complete snapshot once, even after an earlier baseline.
                followup = broker in snapshots and self._followup.get(broker) == revision
                if broker in changed:
                    self._followup[broker] = revision
                elif followup:
                    self._followup.pop(broker, None)
                if broker in changed or followup or self._completed.get(broker) != revision:
                    pending = self._pending.get(broker)
                    snapshot = broker in snapshots or pending == (revision, True)
                    self._pending[broker] = revision, snapshot
            if self._pending and self._worker is None:
                thread = threading.Thread(target=self._drain, name="live-diagnostics", daemon=True)
                thread.start()
                self._worker = thread

    def _drain(self):
        while True:
            with self._queue_lock:
                if not self._pending:
                    self._worker = None
                    return
                broker = next(iter(self._pending))
                revision, snapshot = self._pending.pop(broker)
            try:
                self._save(broker, automatic=True, revision=revision)
                if snapshot:
                    with self._queue_lock:
                        self._completed[broker] = revision
            except Exception:
                # Diagnostic failures cannot change the order or authorization path.
                LOG.warning("Automatic order diagnostic unavailable for %s", broker)
