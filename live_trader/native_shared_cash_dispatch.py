"""Persist a shared-cash dispatch sequence and wait for actual sale settlement.

This journal owns round sequencing only. The callbacks use the existing order
coordinator for ownership, intent identity, transport and reconciliation.
"""

from collections.abc import Mapping
from contextlib import closing
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sqlite3

from trading_runtime.artifact_governance import stable_sha256
from trading_runtime.portfolio_rebalance import SharedCashPolicy

from .native_shared_cash_rebalance import (
    _MAX_OBSERVATION_AGE,
    _time,
    ObservedSharedCashRebalance,
    SharedCashRebalancePlan,
)
from .native_spot_quantity import decimal_value
from .native_order_ticket import SharedCashFeeCurrencyError


_TERMINAL = {"FILLED", "CANCELED", "EXPIRED", "REJECTED"}
_SAFE_RECEIPT_FIELDS = ("clientOrderId", "brokerOrderId", "commandId", "intentId", "status")
_SCHEMA = """
CREATE TABLE IF NOT EXISTS shared_cash_rounds (
    round_id TEXT PRIMARY KEY,
    deployment_id TEXT NOT NULL,
    opening TEXT NOT NULL,
    account TEXT NOT NULL,
    capital_scope TEXT NOT NULL,
    state TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    document TEXT NOT NULL,
    UNIQUE (deployment_id, opening)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_shared_cash_round
    ON shared_cash_rounds(deployment_id) WHERE state = 'ACTIVE';
CREATE UNIQUE INDEX IF NOT EXISTS one_active_shared_cash_capital_scope
    ON shared_cash_rounds(account, capital_scope) WHERE state = 'ACTIVE';
CREATE TABLE IF NOT EXISTS shared_cash_display_observations (
    round_id TEXT PRIMARY KEY,
    round_revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    content_hash TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class SharedCashNoAttempt:
    """Proof returned only at a sender guard that has not called defer."""

    round_id: str
    intent_key: str
    authority_epoch: str


def _clock(now):
    value = now() if callable(now) else now
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("공유 현금 재조정에는 시간대가 있는 시계가 필요합니다.")
    return value.astimezone(timezone.utc)


def _fresh(opening, now):
    return 0 <= (now - opening).total_seconds() <= _MAX_OBSERVATION_AGE


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _settlement_view(projection, owned_cash):
    return {
        "ownedCash": format(owned_cash, "f"),
        "quoteCurrency": projection["quoteCurrency"],
        "asOf": _time(projection["asOf"]).isoformat(),
    }


def _encode_plan(plan):
    observation = plan.observation
    return {
        "observation": {
            "opening": _clock(observation.opening).isoformat(),
            "deployment_id": observation.deployment_id,
            "portfolio_hash": observation.portfolio_hash,
            "reason": observation.reason,
            "policy": asdict(observation.policy),
            "contracts": observation.contracts,
            "prices": {key: str(price) for key, price in observation.prices.items()},
            "desired": observation.desired,
            "evidence": observation.evidence,
            "boundary_receipts": observation.boundary_receipts,
        },
        "positions": {key: str(quantity) for key, quantity in plan.positions.items()},
        "cash": str(plan.cash),
        "equity": plan.equity,
        "targets": plan.targets,
        "reductions": plan.reductions,
        "capital_scope": plan.capital_scope,
        "account": plan.account,
    }


def _decode_plan(stored):
    document = dict(stored)
    observation = dict(document.pop("observation"))
    observation["opening"] = _time(observation["opening"])
    observation["policy"] = SharedCashPolicy(**observation["policy"])
    observation["prices"] = {key: Decimal(price) for key, price in observation["prices"].items()}
    document["positions"] = {key: Decimal(quantity) for key, quantity in document["positions"].items()}
    document["cash"] = Decimal(document["cash"])
    return SharedCashRebalancePlan(observation=ObservedSharedCashRebalance(**observation), **document)


def _round_id(plan):
    observation = plan.observation
    return stable_sha256({
        "deploymentId": observation.deployment_id,
        "portfolioHash": observation.portfolio_hash,
        "opening": _clock(observation.opening).isoformat(),
        "capitalScopeHash": plan.capital_scope,
        "accountFingerprint": plan.account,
        "evidence": observation.evidence,
    })


def _leg(plan, round_id, key, side, quantity_result):
    observation = plan.observation
    return {
        "roundId": round_id,
        # Binance spot client identifiers are limited to 36 characters.
        "intentKey": "sc-" + stable_sha256([round_id, key, side])[:32],
        "memberId": key,
        "side": side,
        "opening": _clock(observation.opening).isoformat(),
        "deploymentId": observation.deployment_id,
        "portfolioHash": observation.portfolio_hash,
        "accountFingerprint": plan.account,
        "capitalScopeHash": plan.capital_scope,
        "reason": observation.reason,
        "referencePrice": str(observation.prices[key]),
        **{field: observation.evidence[key][field]
           for field in ("evaluationKey", "boundaryHash", "sourceArtifactHash")},
        "contract": observation.contracts[key],
        "boundary": observation.boundary_receipts.get(key, {}),
        "sizing": quantity_result,
        **{field: str(quantity_result[field]) for field in ("quantity", "fillPrice", "notional", "fee", "totalSpend")},
    }


def _terminal_proof(leg, proof, claimed_at, now):
    if not isinstance(proof, Mapping) or proof.get("status") not in _TERMINAL:
        return None
    if proof.get("reconciled") is not True or any(
        proof.get(field) != leg[field] for field in ("intentKey", "evaluationKey", "accountFingerprint", "capitalScopeHash")
    ):
        return None
    observed_at = _time(proof.get("observedAt"))
    if not (claimed_at <= observed_at <= now):
        return None
    filled = decimal_value(proof.get("filledQuantity"), "terminal fill quantity")
    status = proof["status"]
    if status == "FILLED" and filled == 0 or status == "REJECTED" and filled:
        return None
    saved = {
        **{field: leg[field] for field in ("intentKey", "evaluationKey", "accountFingerprint", "capitalScopeHash")},
        "status": status, "filledQuantity": str(filled), "observedAt": observed_at.isoformat(), "reconciled": True,
    }
    if "clientOrderId" in proof:
        client, broker, settled_through = (proof.get(key) for key in (
            "clientOrderId", "brokerOrderId", "settledThroughMilliseconds",
        ))
        if (client != leg["intentKey"] or not isinstance(broker, str) or not broker
                or type(settled_through) is not int or settled_through <= 0):
            return None
        saved.update(clientOrderId=client, brokerOrderId=broker, settledThroughMilliseconds=settled_through)
        last_trade = proof.get("lastTradeMilliseconds")
        if type(last_trade) is int and 0 < last_trade <= settled_through:
            saved["lastTradeMilliseconds"] = last_trade
        if "baseFeeQuantity" in proof:
            try:
                base_fee = decimal_value(proof["baseFeeQuantity"], "terminal base fee")
                if base_fee <= filled and (leg["side"] == "BUY" or base_fee == 0):
                    saved["baseFeeQuantity"] = str(base_fee)
            except ValueError:
                pass
    if leg["side"] == "SELL":
        quantity = decimal_value(leg["quantity"], "claimed sale quantity", positive=True)
        proceeds = decimal_value(proof.get("netProceeds"), "terminal net sale proceeds")
        if filled > quantity or status == "FILLED" and filled != quantity or bool(filled) != bool(proceeds):
            return None
        saved["netProceeds"] = str(proceeds)
    else:
        debit = decimal_value(proof.get("quoteDebit"), "terminal purchase debit")
        authorized = decimal_value(leg["totalSpend"], "claimed purchase quote cap", positive=True)
        if debit > authorized or bool(debit) != bool(filled):
            return None
        saved["quoteDebit"] = str(debit)
        if "clientOrderId" in saved and "orderedQuote" in proof:
            try:
                ordered_quote = decimal_value(proof["orderedQuote"], "verified original purchase quote amount", positive=True)
                if ordered_quote <= authorized:
                    saved["orderedQuote"] = str(ordered_quote)
            except ValueError:
                pass
    return saved


class SharedCashDispatchJournal:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as database, database:
            database.executescript(_SCHEMA)

    def _connect(self):
        database = sqlite3.connect(self.path, timeout=5)
        database.row_factory = sqlite3.Row
        return database

    def _round(self, deployment_id, *, active_only=False):
        active = " AND state = 'ACTIVE'" if active_only else ""
        with closing(self._connect()) as database:
            return database.execute(
                "SELECT * FROM shared_cash_rounds WHERE deployment_id = ?"
                + active + " ORDER BY opening DESC LIMIT 1",
                (deployment_id,),
            ).fetchone()

    def display_round(self, deployment_id):
        row = self._round(deployment_id)
        if row is None:
            return None
        document = json.loads(row["document"])
        plan = _decode_plan(document["plan"])
        if (_round_id(plan), plan.observation.deployment_id, plan.account, plan.capital_scope) != (
                row["round_id"], deployment_id, row["account"], row["capital_scope"]):
            raise ValueError("공유 현금 표시 원장의 범위가 일치하지 않습니다.")
        checkpoint = document.get("displaySettlement")
        if checkpoint is None:
            # Older completed journals reached these states through settled
            # cash verification. The display reader still checks every fill.
            settled = {} if row["state"] in {"COMPLETE", "STOPPED", "EXPIRED", "CONFLICT"} else None
        else:
            settled = checkpoint if isinstance(checkpoint, Mapping) and checkpoint.get("roundRevision") == row["revision"] else None
        return row, plan, document["legs"], settled

    def read_display_observation(self, row):
        with closing(self._connect()) as database:
            saved = database.execute(
                "SELECT payload, content_hash FROM shared_cash_display_observations WHERE round_id = ? AND round_revision = ?",
                (row["round_id"], row["revision"]),
            ).fetchone()
        if saved is not None:
            payload = json.loads(saved["payload"])
            if stable_sha256(payload) == saved["content_hash"]:
                return payload
        return None

    def save_display_observation(self, row, payload):
        # Display evidence never changes a dispatch revision or grants authority.
        with closing(self._connect()) as database, database:
            cursor = database.execute(
                """INSERT INTO shared_cash_display_observations
                       (round_id, round_revision, payload, content_hash)
                   SELECT round_id, revision, ?, ? FROM shared_cash_rounds
                   WHERE round_id = ? AND revision = ? AND NOT EXISTS (
                       SELECT 1 FROM shared_cash_rounds WHERE deployment_id = ? AND opening > ?
                   )
                   ON CONFLICT(round_id) DO UPDATE SET
                       round_revision = excluded.round_revision, payload = excluded.payload,
                       content_hash = excluded.content_hash
                   WHERE shared_cash_display_observations.round_revision < excluded.round_revision""",
                (_json(payload), stable_sha256(payload), row["round_id"], row["revision"], row["deployment_id"], row["opening"]),
            )
            return cursor.rowcount == 1

    def _insert(self, plan):
        identifier = _round_id(plan)
        document = {
            "plan": _encode_plan(plan),
            "phase": "SELL",
            "legs": [{"leg": _leg(plan, identifier, key, "SELL", item), "state": "READY"}
                     for key, item in plan.reductions.items()],
        }
        opening = _clock(plan.observation.opening).isoformat()
        with closing(self._connect()) as database, database:
            database.execute(
                """INSERT OR IGNORE INTO shared_cash_rounds
                   (round_id, deployment_id, opening, account, capital_scope, state, document)
                   SELECT ?, ?, ?, ?, ?, 'ACTIVE', ?
                   WHERE NOT EXISTS (
                       SELECT 1 FROM shared_cash_rounds WHERE deployment_id = ? AND opening >= ?
                   )""",
                (identifier, plan.observation.deployment_id, opening, plan.account, plan.capital_scope, _json(document),
                 plan.observation.deployment_id, opening),
            )

    def _save(self, row, document, *, state="ACTIVE"):
        with closing(self._connect()) as database, database:
            cursor = database.execute(
                """UPDATE shared_cash_rounds
                   SET state = ?, revision = revision + 1, document = ?
                   WHERE round_id = ? AND revision = ? AND state = 'ACTIVE'""",
                (state, _json(document), row["round_id"], row["revision"]),
            )
            return cursor.rowcount == 1

    def _result(self, status, row=None, **details):
        return {
            "ok": status not in {"BLOCKED", "RECONCILIATION_REQUIRED", "CAPITAL_SCOPE_BUSY", "CONFLICT"},
            "status": status,
            **({"roundId": row["round_id"], "opening": row["opening"]} if row is not None else {}),
            **details,
        }

    def advance(
        self, observation, *, deployment_id, now, project, lookup, submit,
        prepare=lambda leg: True, eligible=lambda: True, authority_epoch="",
    ):
        """Advance the current round, initiating at most one broker-side attempt."""
        if not isinstance(deployment_id, str) or not deployment_id:
            return self._result("BLOCKED", reason="공유 현금 재조정 배포 ID가 필요합니다.")
        try:
            return self._advance(observation, deployment_id, now, project, lookup, submit, prepare, eligible,
                                 authority_epoch)
        except (ValueError, ArithmeticError, KeyError, RuntimeError, TypeError, OSError, sqlite3.Error):
            # The last committed claim is preserved even when an adapter or
            # local database fails. A later callback can only reconcile it.
            return self._result("RECONCILIATION_REQUIRED", reason="공유 현금 원장과 주문 증빙을 다시 확인해야 합니다.")

    def _advance(self, observation, deployment_id, now, project, lookup, submit, prepare, eligible, authority_epoch):
        row = self._round(deployment_id, active_only=True)
        if row is None:
            previous = self._round(deployment_id)
            if observation is None:
                return self._result(previous["state"], previous) if previous is not None else self._result("WAITING_OPEN")
            if observation.deployment_id != deployment_id:
                return self._result("BLOCKED", reason="공유 현금 재조정 시가와 배포 ID가 일치하지 않습니다.")
            if previous is not None and observation.opening <= _time(previous["opening"]):
                return self._result(previous["state"], previous)
            if not _fresh(observation.opening, _clock(now)) or eligible() is not True:
                return self._result("BLOCKED", reason="공유 현금 재조정의 시가 또는 주문 허가가 유효하지 않습니다.")
            if not observation.contracts or any(not contract for contract in observation.contracts.values()):
                return self._result("BLOCKED", reason="공유 현금 실주문에는 봉인된 거래소 수량 계약이 필요합니다.")
            try:
                projection = project(observation, {})
                plan = observation.plan(projection, now=_clock(now))
            except (ValueError, KeyError, TypeError):
                return self._result("WAITING_SETTLED_CASH")
            self._insert(plan)
            row = self._round(deployment_id, active_only=True)
            if row is None:
                previous = self._round(deployment_id)
                if previous is not None and observation.opening <= _time(previous["opening"]):
                    return self._result("ROUND_ALREADY_ADVANCED", previous)
                return self._result("CAPITAL_SCOPE_BUSY", reason="같은 소유 자금 범위의 앞선 재조정이 진행 중입니다.")

        document = json.loads(row["document"])
        plan = _decode_plan(document["plan"])
        if _round_id(plan) != row["round_id"]:
            return self._result("RECONCILIATION_REQUIRED", row, reason="공유 현금 재조정 원장 식별자가 일치하지 않습니다.")
        legs = document["legs"]
        claimed = next((item for item in legs if item["state"] == "CLAIMED"), None)
        if claimed is not None:
            leg = claimed["leg"]
            receipt = lookup(plan.observation, deepcopy({
                **leg, "claimedAt": claimed["claimedAt"], "dispatchReceipt": claimed.get("dispatchReceipt", {}),
            }))
            proof = _terminal_proof(leg, receipt, _time(claimed["claimedAt"]), _clock(now))
            if proof is None:
                return self._result(
                    "EXPIRED_PENDING_RECONCILIATION" if not _fresh(plan.observation.opening, _clock(now))
                    else "WAITING_SALE_TERMINAL" if leg["side"] == "SELL" else "WAITING_ORDER_TERMINAL",
                    row, intentKey=leg["intentKey"],
                )
            claimed.update(state="TERMINAL", proof=proof)
            if not self._save(row, document):
                return self._result("ROUND_ALREADY_ADVANCED", row)
            row = self._round(deployment_id, active_only=True)
            if row is None:
                return self._result("ROUND_ALREADY_ADVANCED", self._round(deployment_id))
            # Reload after reconciliation: another worker may have already
            # claimed the next exact leg while this worker was reading proof.
            if row["document"] != _json(document):
                return self._result("ROUND_ALREADY_ADVANCED", row)

        sales = {item["leg"]["memberId"]: item["proof"] for item in legs if (
            item["leg"]["side"] == "SELL" and item["state"] == "TERMINAL"
        )}
        if any(item["state"] == "NO_ATTEMPT" for item in legs):
            return self._finish_settled(row, document, "STOPPED", plan, sales, project, now)
        if not _fresh(plan.observation.opening, _clock(now)):
            return self._finish_settled(row, document, "EXPIRED", plan, sales, project, now)
        if eligible() is not True:
            return self._finish_settled(row, document, "STOPPED", plan, sales, project, now)
        if (observation is not None and observation.opening == plan.observation.opening
                and observation != plan.observation):
            return self._finish_settled(row, document, "CONFLICT", plan, sales, project, now)

        ready = next((item for item in legs if item["state"] == "READY"), None)
        if ready is not None:
            try:
                if not self._verify_leg_projection(plan, ready["leg"], legs, sales, project, now):
                    return self._result("WAITING_SETTLED_CASH", row)
            except (ValueError, KeyError, TypeError):
                return self._result("WAITING_SETTLED_CASH", row)
            try:
                if prepare(deepcopy(ready["leg"])) is not True:
                    return self._result("WAITING_PREFLIGHT", row)
            except SharedCashFeeCurrencyError as error:
                return self._result("WAITING_PREFLIGHT", row, reason=str(error))
            except (ValueError, KeyError, TypeError):
                return self._result("WAITING_PREFLIGHT", row)
            if not _fresh(plan.observation.opening, _clock(now)):
                return self._finish_settled(row, document, "EXPIRED", plan, sales, project, now)
            if eligible() is not True:
                return self._finish_settled(row, document, "STOPPED", plan, sales, project, now)

            def finish_stopped(claimed_row):
                return self._finish_settled(claimed_row, document, "STOPPED", plan, sales, project, now)

            return self._submit_ready(row, document, ready, now, submit, eligible, authority_epoch, finish_stopped)
        if document["phase"] == "BUY":
            return self._finish_settled(row, document, "COMPLETE", plan, sales, project, now)

        if sales and not any(Decimal(proof["filledQuantity"]) > 0 for proof in sales.values()):
            return self._finish_settled(row, document, "NO_SETTLED_SALE", plan, sales, project, now)
        try:
            fresh = self._settled_projection(plan, legs, sales, project)
            purchases = plan.increases(fresh, terminal_reductions=sales, now=_clock(now))
            settlement = _settlement_view(fresh, self._expected_cash(plan, legs, sales))
        except (ValueError, KeyError, TypeError):
            return self._result("WAITING_SETTLED_CASH", row)

        if not purchases:
            return self._finish(row, document, "COMPLETE", settlement=settlement)
        for key, result in purchases.items():
            legs.append({"leg": _leg(plan, row["round_id"], key, "BUY", result), "state": "READY"})
        document["phase"] = "BUY"
        document["displaySettlement"] = {**settlement, "roundRevision": row["revision"] + 1}
        if not self._save(row, document):
            return self._result("ROUND_ALREADY_ADVANCED", row)
        return self._result("PURCHASES_STAGED", row, count=len(purchases), settlement=settlement)

    @staticmethod
    def _settled_projection(plan, legs, sales, project):
        observed_at = max(
            (_time(item["proof"]["observedAt"]) for item in legs if item["state"] == "TERMINAL"),
            default=plan.observation.opening,
        )
        fresh = project(plan.observation, sales)
        if not isinstance(fresh, Mapping) or _time(fresh.get("asOf")) < observed_at:
            raise ValueError("정산 가용 현금 관측이 종결 체결 증빙보다 오래됐습니다.")
        if (fresh.get("capitalScopeHash"), fresh.get("accountFingerprint")) != (plan.capital_scope, plan.account):
            raise ValueError("정산 가용 현금의 계좌 또는 자금 범위가 변경됐습니다.")
        return fresh

    def _verify_leg_projection(self, plan, leg, legs, sales, project, now):
        fresh = self._settled_projection(plan, legs, sales, project)
        positions, current_cash = plan.observation._projection(fresh, _clock(now))
        if current_cash != self._expected_cash(plan, legs, sales):
            return False
        with localcontext() as precision:
            precision.prec = 2048
            if leg["side"] == "BUY":
                floor = Decimal(str(plan.equity)) * Decimal(str(plan.observation.policy.minimum_cash_weight))
                member = leg["memberId"]
                return (positions[member] == plan.positions[member]
                        and current_cash - floor >= Decimal(leg["totalSpend"]))
            return all(
                positions[key] == before - Decimal(sales.get(key, {}).get("filledQuantity", "0"))
                for key, before in plan.positions.items()
            ) and positions[leg["memberId"]] >= Decimal(leg["quantity"])

    @staticmethod
    def _expected_cash(plan, legs, sales):
        with localcontext() as precision:
            precision.prec = 2048
            credits = sum(Decimal(receipt["netProceeds"]) for receipt in sales.values())
            debits = sum(
                Decimal(item["proof"]["quoteDebit"]) for item in legs
                if item["state"] == "TERMINAL" and item["leg"]["side"] == "BUY"
            )
            return plan.cash + credits - debits

    def _finish_settled(self, row, document, state, plan, sales, project, now):
        legs = document["legs"]
        if any(item["state"] == "TERMINAL" for item in legs):
            try:
                fresh = self._settled_projection(plan, legs, sales, project)
                owned = decimal_value(fresh.get("ownedCash"), "settled owned cash")
                available = decimal_value(fresh.get("availableCash"), "settled available cash")
                if (not _fresh(_time(fresh["asOf"]), _clock(now))
                        or fresh.get("deploymentId") != plan.observation.deployment_id
                        or fresh.get("portfolioHash") != plan.observation.portfolio_hash
                        or fresh.get("quoteCurrency") != plan.observation.policy.base_currency
                        or fresh.get("equityScope") != "OWNED_DEPLOYMENT_ONLY"
                        or fresh.get("accountKnown") is not True or fresh.get("accountFresh") is not True
                        or fresh.get("reconciliationRequired") is not False
                        or owned != self._expected_cash(plan, legs, sales) or available < owned):
                    return self._result("WAITING_SETTLED_CASH", row)
            except (ValueError, KeyError, TypeError):
                return self._result("WAITING_SETTLED_CASH", row)
            return self._finish(row, document, state, settlement=_settlement_view(fresh, owned))
        return self._finish(row, document, state)

    def _finish(self, row, document, state, **details):
        if "settlement" in details:
            document["displaySettlement"] = {**details["settlement"], "roundRevision": row["revision"] + 1}
        if not self._save(row, document, state=state):
            return self._result("ROUND_ALREADY_ADVANCED", row)
        return self._result(state, row, **details)

    def _record_no_attempt(self, row, document, item, proof, now, finish_stopped):
        claimed_row = self._round(row["deployment_id"], active_only=True)
        if claimed_row is None or claimed_row["document"] != _json(document):
            return self._result("ROUND_ALREADY_ADVANCED", row)
        item.update(state="NO_ATTEMPT", noAttempt={
            "status": "NO_ATTEMPT", "roundId": proof.round_id, "intentKey": proof.intent_key,
            "authorityEpoch": proof.authority_epoch, "observedAt": _clock(now).isoformat(),
        })
        # Previous legs with actual broker results still need exact settlement.
        # Persist the negative proof before re-reading funds, so a failed read
        # does not turn the known unsent leg back into an ambiguous claim.
        has_terminal = any(leg["state"] == "TERMINAL" for leg in document["legs"])
        if not has_terminal:
            return self._finish(claimed_row, document, "STOPPED")
        if not self._save(claimed_row, document):
            return self._result("ROUND_ALREADY_ADVANCED", row)
        settled_row = self._round(row["deployment_id"], active_only=True)
        if settled_row is None or settled_row["document"] != _json(document):
            return self._result("ROUND_ALREADY_ADVANCED", row)
        return finish_stopped(settled_row)

    def _submit_ready(self, row, document, item, now, submit, eligible, authority_epoch, finish_stopped):
        leg = item["leg"]
        item["state"] = "CLAIMED"
        item["claimedAt"] = _clock(now).isoformat()
        item["dispatchEpoch"] = authority_epoch
        if not self._save(row, document):
            return self._result("ROUND_ALREADY_ADVANCED", row)

        # Commit-before-submit is deliberate. If the process fails before
        # registering with OrderCoordinator, absence of a receipt is treated
        # as ambiguous and cannot turn back into a transport attempt.
        no_attempt = SharedCashNoAttempt(row["round_id"], leg["intentKey"], item["dispatchEpoch"])
        if eligible() is not True or not _fresh(_time(leg["opening"]), _clock(now)):
            return self._record_no_attempt(row, document, item, no_attempt, now, finish_stopped)
        try:
            receipt = submit(deepcopy(leg))
        except Exception:
            return self._result("RECONCILIATION_REQUIRED", row, intentKey=leg["intentKey"])
        if authority_epoch and isinstance(receipt, SharedCashNoAttempt) and receipt == no_attempt:
            return self._record_no_attempt(row, document, item, receipt, now, finish_stopped)
        if isinstance(receipt, Mapping):
            claimed_row = self._round(row["deployment_id"], active_only=True)
            if claimed_row is not None and claimed_row["document"] == _json(document):
                diagnostic = {name: receipt[name] for name in _SAFE_RECEIPT_FIELDS
                              if isinstance(receipt.get(name), str) and len(receipt[name]) <= 256}
                if diagnostic:
                    item["dispatchReceipt"] = diagnostic
                    self._save(claimed_row, document)
        return self._result("WAITING_SALE_TERMINAL" if leg["side"] == "SELL" else "WAITING_ORDER_TERMINAL",
                            row, intentKey=leg["intentKey"])
