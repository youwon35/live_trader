"""Display evidence from the durable Binance shared-cash journal."""

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import re
from threading import Lock, Thread

from .native_shared_cash_rebalance import _time
from .native_spot_quantity import decimal_value


_MAX_MARK_AGE = timedelta(seconds=15)
_RETRY_DELAY = timedelta(seconds=5)
_DENOMINATOR = "DEPLOYMENT_NAV"


def _plain(value):
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _percentage(value, equity):
    with localcontext() as precision:
        precision.prec = 80
        weight = (value * 100 / equity).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN)
    return _plain(weight)


def _weight(percent, as_of):
    return {"weight": percent, "basis": "NOTIONAL", "denominator": _DENOMINATOR, "asOf": as_of}


def _settled_owned(plan, legs, projection, now):
    observation = plan.observation
    expected_scope = {
        "deploymentId": observation.deployment_id,
        "portfolioHash": observation.portfolio_hash,
        "quoteCurrency": "USDT",
        "capitalScopeHash": plan.capital_scope,
        "accountFingerprint": plan.account,
        "equityScope": "OWNED_DEPLOYMENT_ONLY",
    }
    if (any(projection.get(key) != value for key, value in expected_scope.items())
            or projection.get("accountKnown") is not True or projection.get("accountFresh") is not True
            or projection.get("reconciliationRequired") is not False
            or any(item["state"] == "CLAIMED" for item in legs)):
        return None
    as_of = _time(projection.get("asOf"))
    if not timedelta(0) <= now - as_of <= _MAX_MARK_AGE:
        return None
    observed = projection.get("ownedPositions")
    update_time = projection.get("accountUpdateMilliseconds")
    if (not isinstance(observed, Mapping) or observed.keys() != plan.positions.keys()
            or type(update_time) is not int or update_time <= 0):
        return None
    positions = dict(plan.positions)
    cash = plan.cash
    positive_fill = False
    with localcontext() as precision:
        precision.prec = 2048
        for item in legs:
            if item["state"] != "TERMINAL":
                continue
            leg, proof = item["leg"], item["proof"]
            quantity = decimal_value(proof["filledQuantity"], "owned order fill")
            if _time(proof["observedAt"]) >= as_of:
                return None
            if quantity:
                last_trade = proof.get("lastTradeMilliseconds")
                if (proof.get("clientOrderId") != leg["intentKey"] or not proof.get("brokerOrderId")
                        or type(last_trade) is not int or not 0 < last_trade <= update_time):
                    return None
                positive_fill = True
            member = leg["memberId"]
            if leg["side"] == "SELL":
                positions[member] -= quantity
                cash += decimal_value(proof["netProceeds"], "actual quote credit")
            else:
                if quantity:
                    base_fee = decimal_value(proof.get("baseFeeQuantity"), "actual base fee")
                    if base_fee > quantity:
                        return None
                    positions[member] += quantity - base_fee
                cash -= decimal_value(proof["quoteDebit"], "actual quote debit")
        if (not positive_fill or cash < 0 or cash != decimal_value(projection.get("ownedCash"), "owned cash")
                or cash > decimal_value(projection.get("availableCash"), "observed cash")
                or any(amount < 0 or amount != decimal_value(observed[member], "owned position")
                       for member, amount in positions.items())):
            return None
    return positions, cash, as_of


def _current_weights(plan, settled, read_marks, now, *, checkpoint_at=None):
    positions, cash, account_at = settled
    after = checkpoint_at or account_at
    if after > account_at:
        return None
    contracts = plan.observation.contracts
    held = {member: contracts[member]["symbol"] for member, quantity in positions.items() if quantity}
    marks = read_marks(tuple(held.values()), after=after) if held else {}
    completed = now()
    if (not isinstance(marks, Mapping) or marks.keys() != set(held.values())
            or not timedelta(0) <= completed - account_at <= _MAX_MARK_AGE):
        return None
    timestamps = []
    with localcontext() as precision:
        precision.prec = 2048
        notionals = dict.fromkeys(positions, Decimal(0))
        for member, symbol in held.items():
            mark = marks[symbol]
            stamped = _time(mark["asOf"])
            if not after < stamped <= completed or completed - stamped > _MAX_MARK_AGE:
                return None
            timestamps.append(stamped)
            notionals[member] = positions[member] * decimal_value(mark["price"], "fresh spot mark", positive=True)
        equity = cash + sum(notionals.values())
    if equity <= 0:
        return None
    return {
        "asOf": (min(timestamps) if timestamps else account_at).isoformat(),
        "weights": {member: _percentage(value, equity) for member, value in notionals.items()},
    }


def _sections(row, plan, legs, actual):
    opening = plan.observation.opening.isoformat()
    identity = {"decisionId": row["round_id"], "planId": row["round_id"]}
    by_member = {}
    for item in legs:
        by_member[item["leg"]["memberId"]] = item
    rows = []
    for member, contract in plan.observation.contracts.items():
        item = by_member.get(member)
        report = {
            "venue": "BINANCE_SPOT", "symbol": contract["symbol"], "positionSide": "LONG",
            "holdingSource": "APP_OWNED",
            "desired": _weight(_percentage(Decimal(str(plan.targets[member])), Decimal(str(plan.equity))), opening),
        }
        if item is not None:
            leg = item["leg"]
            report["action"] = leg["side"]
            if item["state"] == "CLAIMED":
                report.update(decisionOrderStatus="UNKNOWN", decisionOrderAsOf=item["claimedAt"])
            elif item["state"] == "TERMINAL":
                proof = item["proof"]
                quantity = decimal_value(proof["filledQuantity"], "reported fill")
                report.update(decisionOrderStatus=proof["status"], decisionOrderAsOf=proof["observedAt"],
                              decisionFilledQuantity=_plain(quantity))
                unit = contract.get("baseCurrency")
                if isinstance(unit, str) and re.fullmatch(r"[A-Z0-9]{1,16}", unit):
                    report["decisionQuantityUnit"] = unit
                if proof.get("clientOrderId") == leg["intentKey"]:
                    if leg["side"] == "SELL":
                        report["decisionOrderedQuantity"] = _plain(decimal_value(leg["quantity"], "exact submitted base quantity"))
                    elif "orderedQuote" in proof and contract.get("quoteCurrency") == "USDT":
                        amount = _plain(decimal_value(proof["orderedQuote"], "exact submitted quote amount", positive=True))
                        report.update(decisionOrderedQuoteAmount=amount, decisionQuoteCurrency="USDT")
                if quantity and actual and _time(actual["asOf"]) > _time(proof["observedAt"]):
                    report["postOrderActual"] = _weight(actual["weights"][member], actual["asOf"])
        rows.append(report)
    allocations_at = max([opening, *(item.get("decisionOrderAsOf", opening) for item in rows),
                          *([actual["asOf"]] if actual else [])], key=_time)
    pending = any(item["state"] == "CLAIMED" for item in legs)
    filled = any(decimal_value(item.get("decisionFilledQuantity", "0"), "reported fill") > 0 for item in rows)
    if pending:
        reason = "SHARED_CASH_ORDER_RECONCILIATION_PENDING"
    elif actual:
        reason = "SHARED_CASH_SETTLEMENT_OBSERVED"
    elif filled:
        reason = "SHARED_CASH_POST_FILL_VALUATION_UNVERIFIED"
    else:
        reason = "SHARED_CASH_DECISION_RECORDED"
    return {
        "latestDecision": {
            **identity, "status": "BLOCKED" if row["state"] in {"EXPIRED", "STOPPED", "CONFLICT"} else "PLAN_READY",
            "recordedAt": opening, "reasonCode": reason,
        },
        "allocation": {**identity, "status": "AVAILABLE", "asOf": allocations_at, "rows": rows},
    }


class SharedCashDecisionReporter:
    def __init__(self, scope, read_marks, publish, *, read_projection=None, clock=None):
        self._scope = scope
        self._read_marks = read_marks
        self._publish = publish
        self._read_projection = read_projection
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._lock = Lock()
        self._pending = None
        self._worker = None
        self._last_published = None
        self._valuation_retry = None
        self._publication_retry = None

    def retry_due(self):
        with self._lock:
            now = self._clock()
            return self._worker is None and any(
                retry is not None and now >= retry[1]
                for retry in (self._valuation_retry, self._publication_retry)
            )

    def offer(self, journal, deployment_id, projection=None):
        # Quote and display I/O must not consume the next dispatch deadline.
        with self._lock:
            if projection or self._pending is None:
                self._pending = (journal, deployment_id, projection)
            if self._worker is None:
                self._worker = Thread(target=self._drain, name="live-shared-cash-report", daemon=True)
                self._worker.start()

    def _drain(self):
        while True:
            with self._lock:
                request = self._pending
                self._pending = None
                if request is None:
                    self._worker = None
                    return
            try:
                self.refresh(*request)
            except Exception:
                # The compatibility report is display only. Later reads can retry.
                pass

    def _matching_scope(self, deployment_id, plan):
        try:
            scope = self._scope()
        except ValueError:
            return None  # The current reviewed scope may have been invalidated.
        keys = ("deploymentId", "accountFingerprint", "scopeHash", "quoteCurrency")
        if isinstance(scope, Mapping) and tuple(scope.get(key) for key in keys) == (
                deployment_id, plan.account, plan.capital_scope, "USDT"):
            return scope
        return None

    def refresh(self, journal, deployment_id, projection=None):
        found = journal.display_round(deployment_id)
        if found is None:
            self._valuation_retry = self._publication_retry = None
            return
        row, plan, legs, settled_checkpoint = found
        version = (row["round_id"], row["revision"])
        actual = journal.read_display_observation(row)
        can_retry = (actual is None and self._read_projection is not None and settled_checkpoint is not None
                     and not any(item["state"] == "CLAIMED" for item in legs)
                     and any(item["state"] == "TERMINAL" and item["proof"].get("lastTradeMilliseconds")
                             and decimal_value(item["proof"]["filledQuantity"], "order fill") > 0 for item in legs))
        if not can_retry:
            self._valuation_retry = None
        if not (projection or can_retry) and self._last_published == (version, actual is not None):
            return
        scope = self._matching_scope(deployment_id, plan)
        if scope is None:
            self._valuation_retry = self._publication_retry = None
            return
        retry = self._valuation_retry
        due = can_retry and (retry is None or retry[0] != version or self._clock() >= retry[1])
        if actual is None and (projection or due):
            self._valuation_retry = (version, self._clock() + _RETRY_DELAY) if can_retry else None
            try:
                checkpoint_at = None
                if not projection:
                    projection = self._read_projection(plan.observation)
                    if settled_checkpoint.get("asOf"):
                        checkpoint_at = _time(settled_checkpoint["asOf"])
                settled = _settled_owned(plan, legs, projection, self._clock())
                captured = _current_weights(
                    plan, settled, self._read_marks, self._clock, checkpoint_at=checkpoint_at,
                ) if settled else None
                if captured and self._matching_scope(deployment_id, plan) == scope:
                    if journal.save_display_observation(row, captured):
                        actual = captured
                    else:
                        actual = journal.read_display_observation(row)
            except (ArithmeticError, KeyError, OSError, RuntimeError, TypeError, ValueError):
                pass  # Continue publishing the durable order status without an unproven weight.
        candidate = (version, actual is not None)
        if actual is not None:
            self._valuation_retry = None
        retry = self._publication_retry
        if candidate == self._last_published or (retry and retry[0] == candidate and self._clock() < retry[1]):
            return
        latest = journal.display_round(deployment_id)
        if latest is None or (latest[0]["round_id"], latest[0]["revision"]) != version:
            self._publication_retry = None
            return
        sections = _sections(row, plan, legs, actual)
        if self._matching_scope(deployment_id, plan) != scope:
            self._valuation_retry = self._publication_retry = None
            return
        written = False
        try:
            written = self._publish(scope, sections, round_revision=version[1])
        finally:
            if written:
                self._last_published = candidate
                self._publication_retry = None
            else:
                # Reload the latest journal observation on each retry. The stored weight
                # must not trigger another quote, settlement read, or dispatch attempt.
                self._publication_retry = (candidate, self._clock() + _RETRY_DELAY)
