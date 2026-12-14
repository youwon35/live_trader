"""Append changed, anonymous checkpoints to the local diagnostic DB. No broker access."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime
from hashlib import sha256
import json
import re
import sqlite3
from uuid import uuid4

from .status_observation import BROKER_IDS
from .verification_evidence import build_verification_evidence

KEEP = 1000
PAGE_SIZE = 20
STAGES = ("acceptance", "fill", "balance", "fee", "sale", "settlement")
_STATUSES = {"unknown", "attention", "blocked", "verified"}
_MAX_SEQ = 2**53 - 1


def _require(condition):
    if not condition:
        raise ValueError("invalid verification history")


def _time(value):
    return (isinstance(value, str) and len(value) <= 40 and "T" in value
            and datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is not None)


def _check(data):
    # An allowlist keeps account identifiers and broker payloads out of the public history.
    _require(set(data) == {"reference", "kind", "side", "ordered_at", *STAGES})
    _require(re.fullmatch(r"O[0-9]{4}", data["reference"]))
    _require(data["ordered_at"] is None or _time(data["ordered_at"]))
    _require(data["kind"] in ("ordinary", "functional", "unclassified"))
    _require(data["side"] in ("buy", "sell", "unknown"))
    for key in STAGES:
        item = data[key]
        _require(set(item) == {"status", "label", "detail"} and item["status"] in _STATUSES)
        for field, limit in (("label", 40), ("detail", 500)):
            _require(isinstance(item[field], str) and item[field].strip() and len(item[field]) <= limit)
        if item["status"] == "verified":
            _require(key not in ("settlement", "balance") and (key != "sale" or data["side"] == "sell"))


def _digest(*items):
    return sha256(json.dumps(items, ensure_ascii=False, sort_keys=True, allow_nan=False).encode()).hexdigest()


def _decode(stored):
    seq, broker, key, alias, at, source, body, checksum = stored
    _require(_digest(broker, key, alias, at, source, body) == checksum)
    _require(broker in BROKER_IDS and re.fullmatch("[0-9a-f]{12}", alias) and re.fullmatch("[0-9a-f]{64}", key))
    _require(0 < seq <= _MAX_SEQ and source in ("automatic", "manual") and _time(at))
    record = json.loads(body)
    _check(record)
    return record


def append_changes(conn, broker, data, cache, report, now):
    """Use the report's transaction and timestamp. A report-local O number can move between saves."""
    rows = build_verification_evidence(broker, data, cache, report, now)
    if not rows:
        return
    conn.execute("""CREATE TABLE IF NOT EXISTS verification_changes (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, broker TEXT NOT NULL, order_key TEXT NOT NULL,
        order_ref TEXT NOT NULL, created_at TEXT NOT NULL, source TEXT NOT NULL,
        body TEXT NOT NULL, checksum TEXT NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS verification_recent ON verification_changes(broker, seq)")
    conn.execute("CREATE INDEX IF NOT EXISTS verification_order ON verification_changes(broker, order_key, seq)")
    conn.execute("CREATE INDEX IF NOT EXISTS verification_ref ON verification_changes(broker, order_ref, seq)")
    at, source = report["created_at"], report["source"]
    seen = set()
    # The diagnostic query returns the most recently updated order first.
    for row in reversed(rows):
        record = row.copy()
        key = record.pop("order_key")
        _require(re.fullmatch("[0-9a-f]{64}", key) and key not in seen)
        seen.add(key)
        _check(record)
        prior = conn.execute("""SELECT * FROM verification_changes
                                WHERE broker=? AND order_key=? ORDER BY seq DESC LIMIT 1""",
                             (broker, key)).fetchone()
        if prior:
            old = _decode(prior)
            if all(record[field] == old[field] for field in record if field != "reference"):
                continue
            alias = prior[3]
        else:
            alias = uuid4().hex[:12]
            _require(not conn.execute("SELECT 1 FROM verification_changes WHERE broker=? AND order_ref=?",
                                      (broker, alias)).fetchone())
        body = json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        conn.execute("""INSERT INTO verification_changes
                        (broker,order_key,order_ref,created_at,source,body,checksum) VALUES(?,?,?,?,?,?,?)""",
                     (broker, key, alias, at, source, body, _digest(broker, key, alias, at, source, body)))
    conn.execute("""DELETE FROM verification_changes WHERE broker=? AND seq <
                    (SELECT seq FROM verification_changes WHERE broker=? ORDER BY seq DESC LIMIT 1 OFFSET ?)""",
                 (broker, broker, KEEP - 1))


def parameters(query):
    _require(set(query) <= {"broker_id", "before", "order_ref"} and all(len(v) == 1 for v in query.values()))
    broker = query.get("broker_id", [None])[0]
    before = query.get("before", [None])[0]
    ref = query.get("order_ref", [None])[0]
    _require(broker in BROKER_IDS)
    _require(before is None or (re.fullmatch("[1-9][0-9]{0,15}", before) and int(before) <= _MAX_SEQ))
    _require(ref is None or re.fullmatch("[0-9a-f]{12}", ref))
    return broker, int(before) if before is not None else None, ref


def read_page(reports, broker, before=None, ref=None):
    """Read-only, broker-scoped keyset pagination. Opening the panel cannot create a database."""
    _require(broker in BROKER_IDS)
    with reports.observation_lock:
        revision = reports.state["account_configuration_revision"]
    page = {"version": 1, "ok": True, "broker_id": broker, "account_revision": revision,
            "authority_granted": False, "observation_only": True, "next_before": None, "entries": []}
    if reports.path.exists():
        uri = reports.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as conn:
            conn.execute("BEGIN")
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='verification_changes'").fetchone():
                sql = "SELECT * FROM verification_changes WHERE broker=?"
                args = [broker]
                if ref is not None:
                    sql += " AND order_ref=?"
                    args.append(ref)
                if before is not None:
                    sql += " AND seq<?"
                    args.append(before)
                records = conn.execute(sql + " ORDER BY seq DESC LIMIT ?", (*args, PAGE_SIZE + 1)).fetchall()
                for row in records[:PAGE_SIZE]:
                    record = _decode(row)
                    page["entries"].append(dict(record, seq=row[0], order_ref=row[3], created_at=row[4], source=row[5]))
                if len(records) > PAGE_SIZE:
                    page["next_before"] = page["entries"][-1]["seq"]
    with reports.observation_lock:
        _require(revision == reports.state["account_configuration_revision"])
    return page
