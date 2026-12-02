"""Observe synchronized native opens and plan shared-cash reductions and purchases."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import math

from trading_runtime.execution_quantity import size_spot_buy, size_spot_sell
from trading_runtime.market_data import timeframe_seconds
from trading_runtime.portfolio_rebalance import (
    SHARED_CASH_MODEL,
    SharedCashPolicy,
    portfolio_target_notionals,
    rebalance_buy_budget,
    rebalance_delta,
    shared_cash_policy,
)

from .native_open_boundary import decision_payload
from .native_spot_quantity import decimal_value, sizing_from_artifact


_NATIVE_ATTESTATION = {"binance": "BINANCE_WEBSOCKET", "upbit": "UPBIT_WEBSOCKET"}
_MAX_OBSERVATION_AGE = 30


def live_shared_cash_execution_blocker(policy, specs=(), *, complete=True):
    try:
        supported = shared_cash_policy(policy)
    except ValueError as error:
        return str(error)
    if supported is None:
        return ""
    declared = policy["sharedCash"]
    hashes = declared.get("quantityContractHashes")
    if declared.get("quantityModel") != "native-spot-quantity-v1" or not isinstance(hashes, dict):
        return "공유 현금 실주문에는 Backtester가 봉인한 Binance 현물 수량 계약이 필요합니다."
    if supported.base_currency != "USDT":
        return "공유 현금 실주문은 USDT로 결제하는 Binance 현물만 지원합니다."
    if not specs:
        return "공유 현금 실주문의 실제 구성 전략을 확인하지 못했습니다."
    try:
        if complete:
            NativeSharedCashMonitor(specs, "")
            if set(hashes) != {spec.strategy_instance_id for spec in specs}:
                raise ValueError("공유 현금 수량 계약의 인스턴스 구성이 변경됐습니다.")
        for spec in specs:
            sizing = sizing_from_artifact(spec.artifact) or {}
            contract = sizing.get("quantityContract") or {}
            if (spec.provider != "binance" or spec.broker_id != "binance"
                    or spec.timeframe != supported.timeframe
                    or contract.get("schemaVersion") != "native-spot-quantity-v1"
                    or contract.get("provider") != "binance"
                    or contract.get("symbol") != spec.symbol
                    or contract.get("quoteCurrency") != supported.base_currency
                    or hashes.get(spec.strategy_instance_id) != contract.get("contractHash")
                    or spec.artifact.get("portfolioExecutionPolicy") != policy):
                raise ValueError("공유 현금 실주문은 원본 수량 계약이 일치하는 Binance 현물만 지원합니다.")
    except (KeyError, TypeError, ValueError) as error:
        return str(error)
    return ""


def _time(value):
    if not isinstance(value, str) or not value:
        raise ValueError("공유 현금 관측 시각이 필요합니다.")
    # Native events carry offsets. Do not accept a local-time wall clock string
    # in a cross-symbol UTC cohort.
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        raise ValueError("공유 현금 관측 시각의 시간대가 필요합니다.")
    return timestamp.astimezone(timezone.utc)


def _stream(event):
    return event.provider, event.instrument_id, event.symbol, event.timeframe


@dataclass
class _BoundaryGroup:
    decisions: dict = field(default_factory=dict)
    openings: dict = field(default_factory=dict)
    invalid: bool = False


@dataclass(frozen=True)
class ObservedSharedCashRebalance:
    opening: datetime
    deployment_id: str
    portfolio_hash: str
    reason: str
    policy: SharedCashPolicy
    contracts: dict
    prices: dict
    desired: dict
    evidence: dict
    boundary_receipts: dict = field(default_factory=dict)

    def _projection(self, value, now):
        if not isinstance(value, Mapping):
            raise ValueError("공유 현금 배포의 보유 원장과 가용 현금을 확인하지 못했습니다.")
        expected = {
            "deploymentId": self.deployment_id,
            "portfolioHash": self.portfolio_hash,
            "quoteCurrency": self.policy.base_currency,
            "equityScope": "OWNED_DEPLOYMENT_ONLY",
            "accountKnown": True,
            "accountFresh": True,
            "reconciliationRequired": False,
        }
        if not self.deployment_id or any(value.get(key) != item for key, item in expected.items()):
            raise ValueError("공유 현금 배포의 원장 범위 또는 종결 체결 대조가 필요합니다.")
        if (value["accountKnown"] is not True or value["accountFresh"] is not True
                or value["reconciliationRequired"] is not False):
            raise ValueError("공유 현금 원장 대조 증빙 형식이 올바르지 않습니다.")
        owned = value.get("ownedPositions")
        if not isinstance(owned, Mapping) or owned.keys() != self.prices.keys():
            raise ValueError("공유 현금 보유 원장의 인스턴스가 일치하지 않습니다.")
        as_of = _time(value.get("asOf"))
        if not (self.opening <= as_of <= now
                and 0 <= (now - self.opening).total_seconds() <= _MAX_OBSERVATION_AGE):
            raise ValueError("공유 현금 보유 원장의 관측 시각이 현재 시가와 일치하지 않습니다.")
        for name in ("capitalScopeHash", "accountFingerprint"):
            identifier = value.get(name)
            if (not isinstance(identifier, str) or len(identifier) != 64
                    or any(character not in "0123456789abcdef" for character in identifier)):
                raise ValueError("공유 현금 보유 원장의 계좌 또는 자금 범위 식별자가 필요합니다.")
        positions = {key: decimal_value(quantity, "owned quantity") for key, quantity in owned.items()}
        owned_cash = decimal_value(value.get("ownedCash"), "owned cash")
        available = decimal_value(value.get("availableCash"), "available cash")
        if available < owned_cash:
            raise ValueError("공유 현금 배포의 소유 현금과 계좌 가용 현금 대조가 필요합니다.")
        return positions, owned_cash

    def plan(self, projection, *, now):
        """Model sale quantities from a fresh owned projection without assuming fills."""
        positions, owned_cash = self._projection(projection, now)
        with localcontext() as precision:
            precision.prec = 2048
            current = {key: float(positions[key] * self.prices[key]) for key in positions}
            equity = float(owned_cash + sum(positions[key] * self.prices[key] for key in positions))
        if not math.isfinite(equity) or equity <= 0:
            raise ValueError("공유 현금 배포 평가액이 양수여야 합니다.")
        exposures = {
            key: self.policy.position_fractions[key] if self.desired.get(key, positions[key] > 0) else 0.0
            for key in self.prices
        }
        targets = portfolio_target_notionals(equity, self.policy.weights, exposures)
        reductions = {}
        for key, target in targets.items():
            delta = rebalance_delta(target, current[key], equity)
            if delta < 0:
                result = self._sizing(key, "SELL", positions[key], -delta)
                if result["status"] == "READY":
                    reductions[key] = result
        return SharedCashRebalancePlan(
            observation=self, positions=positions, cash=owned_cash, equity=equity, targets=targets, reductions=reductions,
            capital_scope=projection["capitalScopeHash"], account=projection["accountFingerprint"],
        )

    def _sizing(self, key, side, position, budget):
        contract = self.contracts[key]
        if contract is None:
            return _fractional_projection(self.prices[key], side, position, budget, self.policy)
        costs = {"price": self.prices[key], "fee_rate": self.policy.fee_rate, "slippage_rate": self.policy.slippage_rate}
        if side == "SELL":
            return size_spot_sell(contract, position_quantity=position, max_notional=budget, **costs)
        return size_spot_buy(contract, spend_capital=budget, **costs)


def _fractional_projection(open_price, side, position, budget, policy):
    """Model the Backtester/Paper fractional path with its cash round-down."""
    budget = float(budget)
    fee_rate = policy.fee_rate
    slip = policy.slippage_rate
    if side == "SELL":
        price = float(open_price) * (1 - slip)
        quantity = min(float(position), budget / price)
    else:
        price = float(open_price) * (1 + slip)
        quantity = budget / (1 + fee_rate) / price
        if quantity * price + quantity * price * fee_rate > budget:
            quantity = math.nextafter(quantity, 0)
    notional = quantity * price
    fee = notional * fee_rate
    total = notional + fee
    if not math.isfinite(total) or side == "BUY" and total > budget:
        raise ValueError("공유 현금 분수 수량 모형의 예산 정밀도를 확인할 수 없습니다.")
    return {"status": "READY" if quantity > 0 else "BLOCKED", "quantity": str(quantity), "fillPrice": str(price),
            "notional": str(notional), "fee": str(fee), "totalSpend": str(total),
            "netProceeds": str(notional - fee), "quantityModel": "FRACTIONAL_RESEARCH_PROJECTION",
            "orderAuthorityGranted": False}


@dataclass(frozen=True)
class SharedCashRebalancePlan:
    observation: ObservedSharedCashRebalance
    positions: dict
    cash: Decimal
    equity: float
    targets: dict
    reductions: dict
    capital_scope: str
    account: str

    def increases(self, projection, *, terminal_reductions, now):
        """Use spendable cash only after every proposed sale reaches terminal state."""
        positions, cash = self.observation._projection(projection, now)
        if (projection["capitalScopeHash"], projection["accountFingerprint"]) != (self.capital_scope, self.account):
            raise ValueError("공유 현금 재조정 중 배포의 계좌 또는 자금 범위가 변경됐습니다.")
        if not isinstance(terminal_reductions, Mapping) or terminal_reductions.keys() != self.reductions.keys():
            raise ValueError("공유 현금 매수 계산 전에 매도 주문의 종결 확인이 필요합니다.")
        increases = {}
        with localcontext() as precision:
            precision.prec = 2048
            settled_cash = self.cash
            for key, before in self.positions.items():
                reduction = terminal_reductions.get(key)
                if key not in self.reductions:
                    if before != positions[key]:
                        raise ValueError("공유 현금 재조정 범위 밖의 보유 변경을 대조해야 합니다.")
                    continue
                if not isinstance(reduction, Mapping) or reduction.get("status") not in {"FILLED", "CANCELED", "EXPIRED", "REJECTED"}:
                    raise ValueError("공유 현금 매수 계산 전에 매도 주문의 종결 확인이 필요합니다.")
                if reduction.get("evaluationKey") != self.observation.evidence[key]["evaluationKey"]:
                    raise ValueError("공유 현금 종결 체결의 평가 식별자가 일치하지 않습니다.")
                fill_quantity = decimal_value(reduction.get("filledQuantity"), "terminal sold quantity")
                submitted_quantity = decimal_value(self.reductions[key]["quantity"], "proposed sold quantity")
                if (fill_quantity > submitted_quantity
                        or reduction["status"] == "FILLED" and fill_quantity != submitted_quantity
                        or reduction["status"] == "REJECTED" and fill_quantity != 0
                        or before - positions[key] != fill_quantity):
                    raise ValueError("공유 현금 종결 체결 수량과 소유 원장의 수량이 일치하지 않습니다.")
                proceeds = decimal_value(reduction.get("netProceeds"), "settled sale quote credit")
                if (fill_quantity == 0) != (proceeds == 0):
                    raise ValueError("공유 현금의 매도 체결 수량과 정산 금액이 일치하지 않습니다.")
                settled_cash += proceeds
            if settled_cash != cash:
                raise ValueError("공유 현금 종결 체결 정산액과 배포 소유 현금이 일치하지 않습니다.")
            for key, target in self.targets.items():
                if key in self.reductions:
                    continue
                amount = rebalance_delta(target, float(positions[key] * self.observation.prices[key]), self.equity)
                budget = rebalance_buy_budget(amount, float(cash), self.equity, self.observation.policy.minimum_cash_weight)
                if budget <= 0:
                    continue
                # Float targets match the shared calculator. Preserve the exact
                # remaining Decimal cash when the float projection rounds up.
                available = max(Decimal(0), cash - Decimal(str(self.equity)) * Decimal(str(self.observation.policy.minimum_cash_weight)))
                result = self.observation._sizing(key, "BUY", positions[key], min(available, Decimal(str(budget))))
                if result["status"] == "READY":
                    increases[key] = result
                    cash -= decimal_value(result["totalSpend"], "modeled quote debit")
        return increases


class NativeSharedCashMonitor:
    """Join per-stream native events without authorizing or performing any orders."""

    def __init__(self, specs, deployment_id):
        self.deployment_id = deployment_id
        self.members = {spec.strategy_instance_id: spec for spec in specs}
        self.by_stream = {_stream(spec): spec for spec in specs}
        policies = [spec.artifact.get("portfolioExecutionPolicy") or {} for spec in specs]
        if not policies or any(policy != policies[0] for policy in policies[1:]):
            raise ValueError("공유 현금 포트폴리오의 실행 규격이 일치하지 않습니다.")
        self.policy = shared_cash_policy(policies[0])
        if self.policy is None:
            raise ValueError("공유 현금 포트폴리오의 실행 규격이 필요합니다.")
        if (not 1 <= len(specs) <= 32 or len(self.members) != len(specs) or self.members.keys() != self.policy.weights.keys()
                or len(self.by_stream) != len(specs) or len({spec.symbol for spec in specs}) != len(specs)
                or len({(spec.portfolio_id, spec.portfolio_hash, spec.provider, spec.timeframe) for spec in specs}) != 1):
            raise ValueError("공유 현금 감시는 동시 시가를 관측할 수 있는 한 현물 시장의 서로 다른 종목만 지원합니다.")
        if specs[0].timeframe != self.policy.timeframe:
            raise ValueError("공유 현금 감시 봉 주기가 Backtester 실행 규격과 일치해야 합니다.")
        self.portfolio_hash = specs[0].portfolio_hash
        self.contracts = {}
        for spec in specs:
            sizing = sizing_from_artifact(spec.artifact)
            contract = (sizing or {}).get("quantityContract")
            if spec.provider not in _NATIVE_ATTESTATION or spec.broker_id != spec.provider:
                raise ValueError("공유 현금 감시는 Binance 또는 Upbit 현물 경로만 지원합니다.")
            if contract:
                if (contract.get("schemaVersion") != "native-spot-quantity-v1"
                        or contract.get("provider") != spec.provider or contract.get("symbol") != spec.symbol
                        or contract.get("quoteCurrency") != self.policy.base_currency):
                    raise ValueError("공유 현금 감시의 네이티브 수량 계약은 동일 결제 통화와 경로가 필요합니다.")
            else:
                currency = self.policy.base_currency
                matching_quote = (spec.symbol.endswith(currency) and len(spec.symbol) > len(currency)
                                  if spec.provider == "binance" else spec.symbol.startswith(currency + "-"))
                if not matching_quote:
                    raise ValueError("공유 현금 감시의 분수 수량 모형에는 동일 결제 통화가 필요합니다.")
            self.contracts[spec.strategy_instance_id] = contract
        native_models = sum(contract is not None for contract in self.contracts.values())
        if 0 < native_models < len(specs):
            raise ValueError("공유 현금 포트폴리오의 네이티브와 분수 수량 모형을 혼합할 수 없습니다.")
        self.quantity_model = "SEALED_NATIVE_SPOT" if native_models else "FRACTIONAL_RESEARCH_PROJECTION"
        self.groups = {}
        self.desired = {}
        self.last_opening = None
        self.latest_observation = None
        self.status = {"status": "WAITING_SYNCHRONIZED_OPEN", "orderAuthorityGranted": False}

    def stage(self, decision, *, now):
        spec = self.members.get(decision.strategy_instance_id)
        metadata = decision.metadata
        if (spec is None or spec.strategy_id != decision.strategy_id or _stream(spec) != _stream(decision.bar)
                or decision.signal not in {"BUY", "SELL", "HOLD"}
                or metadata.get("dataSafetyWarning") or metadata.get("restoreSafetyOnly")
                or metadata.get("unsupported") or metadata.get("unsupportedPlugin") or metadata.get("warmupBlocked")
                or decision.bar.source_provider != spec.provider or decision.bar.evidence_class):
            raise ValueError("공유 현금 재조정에 검증된 확정봉 평가가 필요합니다.")
        payload = decision_payload(decision, spec, self.deployment_id, portfolio_timing="NEXT_BAR_OPEN")
        opening = _time(payload["expectedStart"])
        if not 0 <= (now - opening).total_seconds() <= _MAX_OBSERVATION_AGE:
            raise ValueError("공유 현금 확정봉 평가와 다음 시가 사이의 허용 시간이 지났습니다.")
        if self.last_opening is not None and opening <= self.last_opening:
            return "ALREADY_OBSERVED"
        group = self._group(opening, now)
        if group.invalid:
            raise ValueError("공유 현금 확정봉 평가가 앞서 거절됐습니다.")
        identity = spec.strategy_instance_id
        prior = group.decisions.get(identity)
        if prior is not None and prior != payload:
            group.invalid = True
            raise ValueError("공유 현금의 동일 전략·시가 평가 결과가 변경됐습니다.")
        group.decisions[identity] = payload
        return self._try_finish(opening, group)["status"]

    def observe(self, boundary, *, now):
        spec = self.by_stream.get(_stream(boundary))
        opening = _time(boundary.start_time)
        age = (now - opening).total_seconds()
        if (spec is None or boundary.source_provider != boundary.provider
                or boundary.attestation != _NATIVE_ATTESTATION.get(boundary.provider)
                or boundary.recovery_only or not boundary.promotion_eligible
                or not 0 <= (_time(boundary.observed_time) - opening).total_seconds() <= _MAX_OBSERVATION_AGE
                or _time(boundary.observed_time) > now or not 0 <= age <= _MAX_OBSERVATION_AGE):
            return self._status("UNVERIFIED_OPEN")
        if self.last_opening is not None and opening <= self.last_opening:
            return self._status("ALREADY_OBSERVED")
        group = self._group(opening, now)
        if group.invalid:
            return self._status("UNVERIFIED_OPEN")
        identity = spec.strategy_instance_id
        prior = group.openings.get(identity)
        if prior is not None and prior.market_data_hash != boundary.market_data_hash:
            group.invalid = True
            raise ValueError("공유 현금의 동일 전략·시가 가격이 변경됐습니다.")
        group.openings[identity] = boundary
        return self._try_finish(opening, group)

    def _try_finish(self, opening, group):
        if group.openings.keys() - group.decisions.keys():
            return self._status("WAITING_VERIFIED_PREDECESSOR", observedMembers=len(group.openings))
        if group.openings.keys() != self.members.keys():
            return self._status("WAITING_SYNCHRONIZED_OPEN", observedMembers=len(group.openings))
        self.groups.pop(opening)
        signals = {key: decision["signal"] for key, decision in group.decisions.items()}
        periodic = self.last_opening is not None and opening.date() != self.last_opening.date()
        if (self.last_opening is not None
                and (opening - self.last_opening).total_seconds() != timeframe_seconds(self.policy.timeframe)):
            self.desired.clear()
        self.last_opening = opening
        changed = {key: signal == "BUY" for key, signal in signals.items()
                   if signal != "HOLD" and self.desired.get(key) != (signal == "BUY")}
        self.desired.update(changed)
        signaled = bool(changed)
        if not signaled and not periodic:
            return self._status("SYNCHRONIZED_NO_REBALANCE", opening=opening.isoformat())
        prices = {key: decimal_value(group.openings[key].open, "observed open", positive=True) for key in self.members}
        evidence = {
            key: {"evaluationKey": group.decisions[key]["evaluationKey"],
                  "sourceArtifactHash": group.decisions[key]["sourceArtifactHash"],
                  "boundaryHash": group.openings[key].market_data_hash}
            for key in prices
        }
        from trading_runtime.artifact_governance import stable_sha256

        boundary_receipts = {
            key: {**group.openings[key].to_dict(),
                  "closedBarEnd": group.decisions[key]["closedBarEnd"],
                  "closedBarHash": stable_sha256(group.decisions[key]["closedBar"]),
                  "evaluationKey": evidence[key]["evaluationKey"],
                  "sourceArtifactHash": evidence[key]["sourceArtifactHash"]}
            for key in prices
        }
        self.latest_observation = ObservedSharedCashRebalance(
            opening, self.deployment_id, self.portfolio_hash, "signal" if signaled else "daily",
            self.policy, self.contracts, prices, dict(self.desired), evidence, boundary_receipts,
        )
        return self._status(
            "SYNCHRONIZED_OBSERVATION", opening=opening.isoformat(), reason=self.latest_observation.reason,
            observedMembers=len(prices), memberSignals=signals, observedOpen={key: str(price) for key, price in prices.items()},
            targetWeights={key: (self.policy.weights[key] * self.policy.position_fractions[key]
                                 if self.desired[key] else 0.0) if key in self.desired else None for key in prices},
            targetSymbols={key: spec.symbol for key, spec in self.members.items()},
            quantityModel=self.quantity_model,
        )

    def _group(self, opening, now):
        for old in tuple(self.groups):
            if (now - old).total_seconds() > _MAX_OBSERVATION_AGE:
                del self.groups[old]
        return self.groups.setdefault(opening, _BoundaryGroup())

    def _status(self, status, **details):
        self.status = {"status": status, "orderAuthorityGranted": False, **details}
        return dict(self.status)


def is_shared_cash_portfolio(specs):
    for spec in specs:
        artifact = getattr(spec, "artifact", None)
        policy = artifact.get("portfolioExecutionPolicy") if isinstance(artifact, Mapping) else None
        if isinstance(policy, Mapping) and policy.get("model") == SHARED_CASH_MODEL:
            return True
    return False
