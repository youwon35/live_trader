from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, localcontext, ROUND_DOWN
from pathlib import Path
from contextlib import contextmanager
from dataclasses import replace
import math
import os
import sqlite3
import threading
import time
from typing import Any

from trading_runtime import (
    BuiltinBarSignalEvaluator,
    ContinuousRuntimeSupervisor,
    DurableRuntimeState,
    FeedSubscription,
    PortfolioRuntimeEngine,
    RuntimeStrategySpec,
    artifact_content_hash,
    feeds_for_specs,
    futures_execution_policy_from_artifact,
    infer_market_route,
    load_portfolio_runtime_path,
    required_warmup_bars,
)
from .order_management import OrderIntent
from .continuous_dispatch import ContinuousDispatcher, dispatch_authority_epoch
from .native_shared_cash_rebalance import (
    NativeSharedCashMonitor,
    is_shared_cash_portfolio,
    live_shared_cash_execution_blocker,
)
from .portfolio_execution import (
    LIVE_PORTFOLIO_PLAN_SCHEMA,
    ExecutionSyncReport,
    LivePortfolioLedger,
    SleeveTarget,
    SymbolNetPlan,
    build_symbol_net_plan,
    canonical_kis_symbol,
    validate_symbol_net_plan_metadata,
)


class LiveContinuousController:
    def __init__(self, root: Path, *, latency_diagnostics_enabled: bool | None = None) -> None:
        self.root = root
        self._latency_diagnostics_enabled = latency_diagnostics_enabled
        self._lock = threading.RLock()
        self.supervisor: ContinuousRuntimeSupervisor | None = None
        self.profile_id = ""
        self.mode = "MONITOR"
        self.portfolio_path = ""
        self.deployment_id = ""
        self.portfolio_id = ""
        self.requested_strategy_id = ""
        self.strategy_ids: tuple[str, ...] = ()
        self.allowed_symbols: tuple[str, ...] = ()
        self.execution_purpose = ""
        self.functional_test_context: dict[str, Any] = {}
        self.portfolio_instance_id = ""
        self.portfolio_ledger: LivePortfolioLedger | None = None
        self.portfolio_execution_scope_id = ""
        self.portfolio_execution_account_id = ""
        self.portfolio_execution_symbols: tuple[str, ...] = ()
        self._portfolio_sync_lock = threading.RLock()
        self._portfolio_last_sync_monotonic = 0.0
        self._deferred_dispatcher: ContinuousDispatcher | None = None
        self._dispatcher_setup_lock = threading.Lock()
        self._native_boundary_queue = None
        self.native_context_provider = None
        self._native_boundary_receipt = None
        self._native_runtime = None
        self._native_shared_cash_monitor = None
        self._native_shared_cash_driver = None
        self._native_shared_cash_issue = ""
        self._native_kis_marks = {}
        self.runtime_scope = None
        self._prepared_native_context = None
        self._native_start_token = None
        self.runtime_data_root = self.root / "logs"

    @contextmanager
    def _start_lock_context(self, prepared):
        with self._lock:
            if self._native_start_token is not None:
                raise ValueError('live-native-controller-start-already-preparing')
            token=None
            if prepared is not None:
                prepared.assert_current()
                token=object()
                self._native_start_token=token
                self._prepared_native_context=prepared
            try:
                yield
            finally:
                if token is not None and self._native_start_token is token:
                    self._native_start_token=None

    @contextmanager
    def _prepared_start_read_phase(self, prepared):
        """Drop the single start reservation lock for bounded private RO.

        The surrounding start context owns exactly one controller lock level.
        STOP can revoke the private preparation while this read is blocked;
        its result cannot be published after the final exact-object CAS fails.
        """
        from . import state
        token=self._native_start_token
        expected=(self.runtime_scope,self.supervisor)
        if token is None or self._prepared_native_context is not prepared:
            raise ValueError('live-native-controller-read-reservation-required')
        recursion=getattr(self._lock,'_recursion_count',None)
        if not callable(recursion) or recursion()!=1:
            raise ValueError('live-native-controller-read-single-lock-level-required')
        self._lock.release()
        try:
            state._assert_kis_native_start_outside_locks()
            prepared.assert_current()
            yield
        finally:
            self._lock.acquire()
        if (self._native_start_token is not token or self._prepared_native_context is not prepared
                or (self.runtime_scope,self.supervisor)!=expected):
            raise ValueError('live-native-controller-read-cas-changed')
        prepared.assert_current()

    def bind_runtime_scope(self, scope):
        from .runtime_scope import scope_directory, scope_from_mapping

        normalized = scope_from_mapping(scope)
        if self.supervisor is not None or self._deferred_dispatcher is not None:
            raise ValueError("runtime-scope-must-bind-before-use")
        if self.runtime_scope is not None and self.runtime_scope != normalized:
            raise ValueError("runtime-scope-cannot-be-retargeted")
        self.runtime_scope = normalized
        self.runtime_data_root = scope_directory(self.root, normalized)
        self.profile_id = normalized.profile_id
        self.deployment_id = normalized.deployment_id

    def _portfolio_scope_id(self, portfolio_id, portfolio_hash):
        scope = f"live:{portfolio_id}:{portfolio_hash}"
        return scope + ":" + self.runtime_scope.runtime_id if self.runtime_scope is not None else scope

    def start(
        self,
        profile_id: str,
        mode: str,
        portfolio_id: str = "",
        strategy_id: str = "",
        deployment_id: str = "",
        execution_purpose: str = "",
        functional_test_context: dict[str, Any] | None = None,
        *,
        prepared_native_context=None,
    ) -> dict[str, Any]:
        from . import state

        normalized_profile = "stock" if profile_id == "stock" else "crypto"
        normalized_mode = str(mode or "MONITOR").upper()
        requested_portfolio = str(portfolio_id or "").strip()
        requested_strategy = str(strategy_id or "").strip()
        requested_deployment = str(deployment_id or "").strip()
        if self.runtime_scope is not None:
            if normalized_profile != self.runtime_scope.profile_id or (requested_deployment and requested_deployment != self.runtime_scope.deployment_id):
                return {"ok": False, "reason": "runtime-scope-start-identity-mismatch"}
            requested_deployment = self.runtime_scope.deployment_id
        normalized_purpose = str(execution_purpose or "").strip().upper()
        functional_context = (
            dict(functional_test_context)
            if isinstance(functional_test_context, dict)
            else {}
        )
        if normalized_mode not in {"MONITOR", "SMALL_LIVE", "FULL_LIVE"}:
            return {"ok": False, "reason": f"지원하지 않는 runtime mode입니다: {normalized_mode}", "snapshot": state.snapshot()}
        dispatch_status = self._dispatch_status(normalized_profile)
        if normalized_mode != "MONITOR" and dispatch_status.get("reconciliationRequired"):
            state.STATE["new_entries_blocked"] = True
            return {
                "ok": False,
                "reason": "continuous-dispatch-reconciliation-required: 이전 주문 전송 결과를 대조한 뒤 다시 시작하세요.",
                "dispatch": dispatch_status,
                "snapshot": state.snapshot(),
            }
        if normalized_purpose not in {"", state.FUNCTIONAL_TEST_EXECUTION_PURPOSE}:
            return {
                "ok": False,
                "reason": f"지원하지 않는 execution purpose입니다: {normalized_purpose}",
                "snapshot": state.snapshot(),
            }
        if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE and (
            normalized_profile != "stock" or normalized_mode != "SMALL_LIVE"
        ):
            return {
                "ok": False,
                "reason": "FUNCTIONAL_TEST는 KIS 주식 SMALL_LIVE 전송 모드만 허용합니다.",
                "snapshot": state.snapshot(),
            }
        functional_start_authorization: dict[str, Any] = {}
        if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
            functional_allowed, functional_reason, functional_start_authorization = (
                state.functional_test_runtime_start_allowed(
                    str(functional_context.get("functional_test_session_id") or ""),
                    portfolio_id=requested_portfolio,
                    strategy_id=requested_strategy,
                )
            )
            if not functional_allowed:
                return {
                    "ok": False,
                    "reason": functional_reason,
                    "snapshot": state.snapshot(),
                }
        with self._start_lock_context(prepared_native_context):
            if self._prepared_native_context is not None and self.supervisor is not None and self.supervisor.phase == 'PREPARED':
                return {"ok":False,"reason":"live-native-prepared-runtime-must-finalize-or-stop","snapshot":state.snapshot()}
            if self.supervisor and self.supervisor.running:
                if prepared_native_context is not None:
                    return {"ok":False,"reason":"live-native-prepared-start-requires-new-runtime","snapshot":state.snapshot()}
                raw_supervisor_phase = self.supervisor.snapshot().get("phase")
                supervisor_phase = (
                    raw_supervisor_phase.upper()
                    if isinstance(raw_supervisor_phase, str)
                    else ""
                )
                if supervisor_phase and supervisor_phase not in {
                    "STARTING",
                    "RUNNING",
                    "DEGRADED",
                }:
                    return {
                        "ok": False,
                        "reason": (
                            "기존 runtime thread가 "
                            f"{supervisor_phase or 'UNKNOWN'} 상태로 아직 "
                            "종료되지 않아 새 시작/전환을 차단했습니다."
                        ),
                        "runtime": self.snapshot(),
                        "snapshot": state.snapshot(),
                    }
                context_blocker = self._running_context_blocker(
                    portfolio_id=requested_portfolio,
                    strategy_id=requested_strategy,
                    deployment_id=requested_deployment,
                    execution_purpose=normalized_purpose,
                )
                if context_blocker:
                    return {
                        "ok": False,
                        "reason": context_blocker,
                        "runtime": self.snapshot(),
                        "snapshot": state.snapshot(),
                    }
                specs = tuple(self.supervisor.engine.specs)
                if is_shared_cash_portfolio(specs) and normalized_mode not in {self.mode, "MONITOR"}:
                    return {"ok": False, "reason": "공유 현금 포트폴리오의 주문 모드를 변경하려면 현재 런타임을 정지한 뒤 다시 시작하세요.",
                            "runtime": self.snapshot(), "snapshot": state.snapshot()}
                broker_context_blocker = self._single_broker_context_blocker(specs)
                if broker_context_blocker:
                    return {
                        "ok": False,
                        "reason": broker_context_blocker,
                        "runtime": self.snapshot(),
                        "snapshot": state.snapshot(),
                    }
                if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
                    functional_blocker = self._functional_test_spec_blocker(
                        specs,
                        functional_context,
                    )
                    if functional_blocker:
                        return {
                            "ok": False,
                            "reason": functional_blocker,
                            "runtime": self.snapshot(),
                            "snapshot": state.snapshot(),
                        }
                if (
                    normalized_mode != "MONITOR"
                    and normalized_purpose
                    != state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    and not all(
                        self._spec_mode_allowed(spec, normalized_mode, requested_deployment)
                        for spec in specs
                    )
                ):
                    return {
                        "ok": False,
                        "reason": f"실행 중인 Artifact가 {normalized_mode} 권한을 통과하지 못했습니다.",
                        "runtime": self.snapshot(),
                        "snapshot": state.snapshot(),
                    }
                if (
                    normalized_mode != "MONITOR"
                    and normalized_purpose
                    != state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                ):
                    binding_blocker = self._paper_final_binding_blocker(specs, requested_deployment)
                    if binding_blocker:
                        return {
                            "ok": False,
                            "reason": binding_blocker,
                            "runtime": self.snapshot(),
                            "snapshot": state.snapshot(),
                        }
                with state.RUNTIME_MODE_LOCK:
                    restore_context = (
                        self._restore_context_assessment(
                            specs,
                            self.supervisor.engine,
                        )
                        if normalized_mode != "MONITOR"
                        else None
                    )
                    portfolio_reconciliation_blocker = (
                        self._portfolio_reconciliation_blocker(specs)
                        if normalized_mode != "MONITOR"
                        else ""
                    )
                    if portfolio_reconciliation_blocker:
                        return {
                            "ok": False,
                            "reason": portfolio_reconciliation_blocker,
                            "runtime": self.snapshot(),
                            "snapshot": state.snapshot(),
                        }
                    restore_blocker = self.supervisor.engine.transition_mode(
                        normalized_mode,  # type: ignore[arg-type]
                        restore_context=restore_context,
                    )
                    if restore_blocker:
                        return {
                            "ok": False,
                            "reason": restore_blocker,
                            "runtime": self.snapshot(),
                            "snapshot": state.snapshot(),
                        }
                    previous_mode = self.mode
                    if normalized_mode == "MONITOR" and self._native_shared_cash_driver is not None:
                        self._native_shared_cash_driver.stop()
                    self.mode = normalized_mode
                    self.execution_purpose = normalized_purpose
                    self.functional_test_context = (
                        functional_context
                        if normalized_purpose
                        == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                        else {}
                    )
                state.append_audit(
                    "info" if normalized_mode == "MONITOR" else "warn",
                    "Continuous Runtime",
                    f"{normalized_profile} runtime {previous_mode} → {normalized_mode} 무중단 전환",
                )
                return {"ok": True, "reason": "continuous runtime mode transitioned", "runtime": self.snapshot(), "snapshot": state.snapshot()}
            functional_scope = (
                functional_start_authorization.get("scope")
                if isinstance(
                    functional_start_authorization.get("scope"), dict
                )
                else {}
            )
            if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
                portfolio = (
                    dict(functional_scope.get("portfolio"))
                    if requested_portfolio
                    and isinstance(functional_scope.get("portfolio"), dict)
                    else None
                )
            else:
                portfolio = (
                    self._select_runtime_portfolio(
                        normalized_profile,
                        requested_portfolio,
                        normalized_mode,
                    )
                    if requested_portfolio or not requested_strategy
                    else None
                )
            loaded = None
            if portfolio is not None:
                source_path = str(portfolio.get("source_path") or "")
                if not source_path or not Path(source_path).exists():
                    return {"ok": False, "reason": "Portfolio Artifact 원본 경로가 없습니다.", "snapshot": state.snapshot()}
                if prepared_native_context is not None:
                    from .kis_prepared_native_feed import LivePreparedKisFeed
                    if (not isinstance(prepared_native_context,LivePreparedKisFeed)
                            or Path(source_path).resolve()!=prepared_native_context.portfolio_path
                            or self.runtime_scope is None):
                        raise ValueError("live-native-prepared-canonical-loader-required")
                    prepared_native_context.assert_current()
                    loaded = load_portfolio_runtime_path(source_path,artifact_root=prepared_native_context.artifact_root)
                else:
                    loaded = load_portfolio_runtime_path(source_path)
                if normalized_mode != "MONITOR":
                    policy = loaded.payload.get("executionPolicy") or {}
                    if is_shared_cash_portfolio(loaded.specs):
                        path = Path(source_path).resolve()
                        roots = {Path(root).resolve() for root in state.strategy_artifact_dirs()
                                 if path.parent == Path(root).resolve() / "portfolios"}
                        if len(roots) != 1:
                            return {"ok": False, "reason": "공유 현금 포트폴리오의 전략 원본 폴더를 확인하지 못했습니다.", "snapshot": state.snapshot()}
                        try:
                            loaded = load_portfolio_runtime_path(path, artifact_root=next(iter(roots)))
                        except (OSError, ValueError) as error:
                            return {"ok": False, "reason": str(error), "snapshot": state.snapshot()}
                    policy_blocker = live_shared_cash_execution_blocker(policy, loaded.specs)
                    if policy_blocker:
                        return {"ok": False, "reason": policy_blocker, "snapshot": state.snapshot()}
                if requested_portfolio and loaded.portfolio_id != requested_portfolio:
                    return {
                        "ok": False,
                        "reason": (
                            "요청 Portfolio ID와 로드된 Artifact ID가 일치하지 않습니다: "
                            f"{requested_portfolio} != {loaded.portfolio_id}"
                        ),
                        "snapshot": state.snapshot(),
                    }
                portfolio_broker_blocker = self._single_broker_context_blocker(
                    tuple(loaded.specs)
                )
                if portfolio_broker_blocker:
                    return {
                        "ok": False,
                        "reason": portfolio_broker_blocker,
                        "snapshot": state.snapshot(),
                    }
                specs = tuple(spec for spec in loaded.specs if self._matches_profile(spec, normalized_profile))
                loaded_strategy_ids = {
                    str(spec.strategy_id or "").strip() for spec in specs
                }
                if requested_strategy and requested_strategy not in loaded_strategy_ids:
                    return {
                        "ok": False,
                        "reason": (
                            f"요청 Strategy({requested_strategy})가 선택 Portfolio "
                            f"Artifact({loaded.portfolio_id}) 구성에 없습니다."
                        ),
                        "snapshot": state.snapshot(),
                    }
                runtime_id = loaded.portfolio_id
                runtime_hash = loaded.portfolio_hash
                runtime_permissions = loaded.payload.get("permissions") if isinstance(loaded.payload.get("permissions"), dict) else {}
            else:
                if requested_portfolio:
                    return {
                        "ok": False,
                        "reason": f"요청한 Portfolio Artifact({requested_portfolio})가 없거나 현재 구성 전략 상태로는 실행할 수 없습니다.",
                        "snapshot": state.snapshot(),
                    }
                standalone = (
                    dict(functional_scope.get("leadStrategy"))
                    if normalized_purpose
                    == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    and isinstance(functional_scope.get("leadStrategy"), dict)
                    else self._select_standalone_strategy(
                        normalized_profile,
                        normalized_mode,
                        requested_strategy,
                        requested_deployment,
                    )
                )
                if standalone is None:
                    return {"ok": False, "reason": f"{normalized_profile}용 Portfolio/Strategy Artifact를 찾을 수 없습니다.", "snapshot": state.snapshot()}
                source_path = str(standalone.get("source_path") or "")
                try:
                    specs = (self._standalone_spec(standalone),)
                except ValueError as exc:
                    return {"ok": False, "reason": str(exc), "snapshot": state.snapshot()}
                runtime_id = specs[0].portfolio_id
                runtime_hash = specs[0].portfolio_hash
                runtime_permissions = dict(standalone.get("permissions") or {})
            if not specs:
                return {"ok": False, "reason": f"선택 Artifact에 {normalized_profile} Strategy Instance가 없습니다.", "snapshot": state.snapshot()}
            if (loaded is None and normalized_mode != 'MONITOR' and normalized_purpose == ''
                    and any(spec.broker_id == 'kis' for spec in specs)):
                return {'ok':False,'reason':'국내주식은 포트폴리오에 전략을 담아 시작해 주세요. 기존 단일 종목 포트폴리오도 사용할 수 있습니다.',
                    'reasonCode':'KIS_NATIVE_SEALED_PORTFOLIO_REQUIRED','runtimeStarted':False,'snapshot':state.snapshot()}
            broker_context_blocker = self._single_broker_context_blocker(specs)
            if broker_context_blocker:
                return {
                    "ok": False,
                    "reason": broker_context_blocker,
                    "snapshot": state.snapshot(),
                }
            if self.runtime_scope is not None and any(spec.broker_id != self.runtime_scope.broker_id for spec in specs):
                return {"ok": False, "reason": "runtime-scope-source-broker-mismatch", "snapshot": state.snapshot()}
            shared_cash_live = normalized_mode != "MONITOR" and is_shared_cash_portfolio(specs)
            if shared_cash_live:
                from .native_spot_quantity import sizing_from_artifact
                currency = sizing_from_artifact(specs[0].artifact)["quantityContract"]["quoteCurrency"]
                if (normalized_purpose or self.runtime_scope is None
                        or self.runtime_scope.deployment_id != requested_deployment
                        or self.runtime_scope.capital_currency != currency):
                    return {"ok": False, "reason": "공유 현금 주문에는 동일한 통화의 검토된 Binance 배포와 계좌 범위가 필요합니다.", "snapshot": state.snapshot()}
            if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
                functional_blocker = self._functional_test_spec_blocker(
                    specs,
                    (
                        functional_scope.get("binding")
                        if isinstance(functional_scope.get("binding"), dict)
                        else functional_context
                    ),
                )
                if functional_blocker:
                    return {
                        "ok": False,
                        "reason": functional_blocker,
                        "snapshot": state.snapshot(),
                    }
            if (
                normalized_mode != "MONITOR"
                and normalized_purpose
                != state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
            ):
                allowed = runtime_permissions.get("live_eligible") is True or runtime_permissions.get("live_allowed") is True
                if normalized_mode == "SMALL_LIVE":
                    allowed = allowed or runtime_permissions.get("live_small_eligible") is True or runtime_permissions.get("live_small_allowed") is True
                if not allowed:
                    allowed = all(self._direct_binding_for_spec(spec, requested_deployment) for spec in specs)
                if not allowed:
                    return {"ok": False, "reason": f"{runtime_id}는 {normalized_mode} 권한을 통과하지 못했습니다. MONITOR만 가능합니다.", "snapshot": state.snapshot()}
                binding_blocker = self._paper_final_binding_blocker(specs, requested_deployment)
                if binding_blocker:
                    return {
                        "ok": False,
                        "reason": binding_blocker,
                        "snapshot": state.snapshot(),
                    }
            lineage_blocker = self._loaded_portfolio_lineage_blocker(
                loaded,
                specs,
                require_complete=normalized_mode != "MONITOR",
            )
            if lineage_blocker:
                return {
                    "ok": False,
                    "reason": lineage_blocker,
                    "snapshot": state.snapshot(),
                }
            portfolio_execution_blocker = self._configure_portfolio_execution(
                specs,
                portfolio_id=runtime_id,
                portfolio_hash=runtime_hash,
                require_account=normalized_mode != "MONITOR",
            )
            if portfolio_execution_blocker:
                return {
                    "ok": False,
                    "reason": portfolio_execution_blocker,
                    "snapshot": state.snapshot(),
                }
            native_prepared_required = (normalized_mode != "MONITOR"
                and normalized_purpose == "" and self._native_equity_specs(specs))
            if native_prepared_required:
                from .kis_prepared_native_feed import LivePreparedKisFeed
                from .kis_native_initialization import LiveKisNativeInitializedEngine,validate_live_initialization
                if not isinstance(prepared_native_context,LivePreparedKisFeed) or self.runtime_scope is None:
                    return {"ok":False,"reason":"live-kis-native-public-preparation-required","snapshot":state.snapshot()}
                prepared_native_context.assert_current()
                with prepared_native_context.initialization_scope():
                    validate_live_initialization(prepared_native_context.receipt,
                        context=prepared_native_context.receipt['context'],runtime_scope=self.runtime_scope,
                        deployment_manifest_hash=prepared_native_context.receipt['deploymentManifestHash'],specs=specs)
            elif prepared_native_context is not None:
                return {"ok":False,"reason":"live-native-preparation-route-mismatch","snapshot":state.snapshot()}
            if normalized_mode != "MONITOR" and self._native_capital_specs(specs):
                try:
                    if native_prepared_required:
                        with self._prepared_start_read_phase(prepared_native_context):
                            staged=self._ensure_native_runtime(specs, requested_deployment,publish=False)
                        # Publish the staged data reader only after the exact
                        # reservation/generation/revocation CAS reacquires us.
                        if staged is not None:
                            staged_native,initialization_fact=staged
                            if initialization_fact is not None:
                                staged_native.commit_manual_start_initialization(initialization_fact,
                                    preparation_guard=prepared_native_context.assert_current)
                            # A local transaction may have linearized just
                            # before STOP. Keep its append-only fact, but never
                            # publish the cancelled reader/engine generation.
                            prepared_native_context.assert_current()
                            self._native_runtime=staged_native
                            self.native_context_provider=staged_native.context
                    else:
                        self._ensure_native_runtime(specs, requested_deployment)
                except (ValueError, TypeError, KeyError, OSError, ArithmeticError, RuntimeError) as error:
                    return {"ok": False, "reason": str(error), "snapshot": state.snapshot()}
            from .runtime_latency_optin import runtime_latency_options
            latency_observer, latency_path = runtime_latency_options(
                self.root, normalized_profile, runtime_hash,
                enabled=self._latency_diagnostics_enabled,
            )
            latency_kwargs = (
                {"latency_diagnostics": latency_observer}
                if latency_observer is not None else {}
            )
            engine_type = LiveKisNativeInitializedEngine if native_prepared_required else PortfolioRuntimeEngine
            engine = engine_type(
                specs,
                mode="MONITOR",
                evaluator=BuiltinBarSignalEvaluator(
                    self._runtime_position_quantity
                ),
                cycle_handler=self._handle_cycle,
                open_boundary_handler=self._handle_native_open_boundary,
                state_store=DurableRuntimeState(self.runtime_data_root / f"continuous_{normalized_profile}_{runtime_hash[:16]}_engine.json"),
                **latency_kwargs,
            )
            prepared_warmup = None
            if native_prepared_required:
                # Public REST/socket I/O already completed outside state/route/
                # controller locks. Only verified local data seeds MONITOR.
                with prepared_native_context.initialization_scope():
                    prepared_warmup = engine.seed_live_initialization(prepared_native_context.receipt,
                        context=prepared_native_context.receipt['context'],runtime_scope=self.runtime_scope,
                        deployment_manifest_hash=prepared_native_context.receipt['deploymentManifestHash'])
            if native_prepared_required:
                with self._prepared_start_read_phase(prepared_native_context):
                    restore_context=self._restore_context_assessment(specs,engine)
                    portfolio_restore_blocker=self._portfolio_reconciliation_blocker(specs,deployment_id=requested_deployment)
            with state.RUNTIME_MODE_LOCK:
                restore_context = restore_context if native_prepared_required else (
                    self._restore_context_assessment(specs, engine)
                    if normalized_mode != "MONITOR"
                    else None
                )
                portfolio_restore_blocker = portfolio_restore_blocker if native_prepared_required else (
                    self._portfolio_reconciliation_blocker(
                        specs, deployment_id=requested_deployment
                    )
                    if normalized_mode != "MONITOR"
                    else ""
                )
                restore_blocker = portfolio_restore_blocker or (
                    engine.transition_mode(
                        normalized_mode,  # type: ignore[arg-type]
                        restore_context=restore_context,
                    )
                )
            if restore_blocker:
                return {
                    "ok": False,
                    "reason": restore_blocker,
                    "runtime": {
                        **engine.snapshot(),
                        "profileId": normalized_profile,
                        "mode": "MONITOR",
                        "portfolioPath": source_path,
                    },
                    "snapshot": state.snapshot(),
                }
            self.profile_id = normalized_profile
            self.mode = normalized_mode
            self.portfolio_path = source_path
            self.deployment_id = requested_deployment
            self.portfolio_id = runtime_id if loaded is not None else ""
            self._configure_native_shared_cash_monitor(specs)
            if shared_cash_live and self._native_shared_cash_monitor is None:
                return {"ok": False, "reason": self._native_shared_cash_issue, "snapshot": state.snapshot()}
            self.requested_strategy_id = requested_strategy or (
                specs[0].strategy_id if len(specs) == 1 else ""
            )
            self.strategy_ids = tuple(
                sorted({str(spec.strategy_id or "").strip() for spec in specs})
            )
            self.allowed_symbols = tuple(
                sorted({str(spec.symbol or "").strip().upper() for spec in specs})
            )
            self.execution_purpose = normalized_purpose
            self.functional_test_context = (
                functional_context
                if normalized_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                else {}
            )
            self.portfolio_instance_id = (
                (
                    f"functional-portfolio:"
                    f"{str(((loaded.payload.get('artifact_reference') or {}).get('artifactId') if isinstance(loaded.payload.get('artifact_reference'), dict) else '') or runtime_id).strip()}:"
                    f"{str(((loaded.payload.get('artifact_reference') or {}).get('artifactHash') if isinstance(loaded.payload.get('artifact_reference'), dict) else '') or runtime_hash).strip().lower()[:12]}"
                    if normalized_purpose
                    == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    else str(
                        loaded.payload.get("portfolioInstanceId")
                        or loaded.payload.get("portfolio_instance_id")
                        or f"portfolio:{runtime_id}"
                    ).strip()
                )
                if loaded is not None
                else ""
            )
            feeds = prepared_native_context.feeds if native_prepared_required else feeds_for_specs(
                specs,
                prefer_kis=True,
                kis_demo=False,
                kis_app_key=os.getenv("KIS_APP_KEY", ""),
                kis_app_secret=os.getenv("KIS_APP_SECRET", ""),
                kis_account_id=(
                    f"{os.getenv('KIS_ACCOUNT_NO', '').strip()}-"
                    f"{os.getenv('KIS_ACCOUNT_PRODUCT_CODE', '').strip()}"
                ),
                kis_websocket_owner_id=(
                    "live_trader:"
                    + (
                        str(
                            functional_context.get(
                                "functional_test_session_id"
                            )
                            or ""
                        ).strip()
                        if normalized_purpose
                        == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                        else (
                            f"{normalized_profile}:{requested_deployment or requested_portfolio or requested_strategy or os.getpid()}"
                        )
                    )
                ),
                kis_private_tr_key=(
                    os.getenv("KIS_HTS_ID", "").strip()
                    if normalized_purpose
                    == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    else ""
                ),
                kis_private_execution_sink=(
                    state.ingest_functional_test_kis_private_execution
                    if normalized_purpose
                    == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    else None
                ),
                **latency_kwargs,
            )
            # Passive public archive is never attached to sealed native feeds.
            if not native_prepared_required:
                from trading_runtime.observed_candle_archive import ArchivingClosedBarFeed, PROVIDERS as ARCHIVE_PROVIDERS
                feeds = [ArchivingClosedBarFeed(feed) if feed.provider_id in ARCHIVE_PROVIDERS else feed for feed in feeds]
            from trading_runtime.market_data_hub import set_history_consumer
            for feed in (() if native_prepared_required else feeds):
                set_history_consumer(feed, "live_trader")
                from .live_stock_profile_history import has_explicit_stock_profiles
                if not has_explicit_stock_profiles(feed):feed.connect()
            warmup: dict[str, int] = prepared_warmup or {}
            for spec in (() if native_prepared_required else specs):
                from .live_stock_profile_history import seed_profile_history
                warmup[spec.strategy_instance_id] = seed_profile_history(feeds,spec,engine,required_warmup_bars(spec))
            for feed in (() if native_prepared_required else feeds):
                feed.disconnect()
            if not native_prepared_required:
                from .live_stock_profile_history import configure_profile_bridges
                configure_profile_bridges(feeds,specs,engine)
            self.supervisor = ContinuousRuntimeSupervisor(
                engine=engine,
                feeds=feeds,
                status_store=DurableRuntimeState(self.runtime_data_root / f"continuous_{normalized_profile}_status.json"),
                poll_seconds=2.0,
                heartbeat_seconds=5.0,
                operation_lock=self._dispatcher(),
                **({'prepared_feed_handoff':prepared_native_context} if native_prepared_required else {}),
                **latency_kwargs,
                **({"latency_diagnostics_path": latency_path} if latency_observer is not None else {}),
            )
            if shared_cash_live:
                self._configure_native_shared_cash_driver()
            if native_prepared_required:
                self._prepared_native_context=prepared_native_context
                self.supervisor.phase='PREPARED'
            else:
                self.supervisor.start()
                if shared_cash_live:
                    self._native_shared_cash_driver.start()
            source_kind = "Portfolio" if loaded is not None else "Standalone Strategy"
            state.append_audit("info", "Continuous Runtime", f"{runtime_id} · {source_kind} · {normalized_profile} · {normalized_mode} 시작, {len(specs)}개 전략")
            return {"ok": True, "reason": "continuous runtime prepared; exact state start finalization required" if native_prepared_required else "continuous runtime started",
                **({'preparedRuntimeReady':True,'runtimeStarted':False} if native_prepared_required else {}),
                "warmup": warmup, "runtime": self.snapshot(), "snapshot": state.snapshot()}

    def activate_prepared_native_runtime(self, prepared_native_context):
        """State invokes once, after its exact manual-start CAS finalizes."""
        with self._lock:
            if (self._prepared_native_context is not prepared_native_context or self.supervisor is None
                    or self.supervisor.phase!='PREPARED' or self.supervisor.running):
                raise ValueError('live-native-exact-pending-controller-required')
            prepared_native_context.assert_activation_claimable()
            supervisor=self.supervisor
            # Reserve the one-shot transition, then release controller/control
            # locks before starting a thread that may immediately poll feeds.
            supervisor.phase='ACTIVATING'
        # STOP may race this handoff. Its event-only revoke is checked here and
        # again by claim_for_supervisor before the worker can poll any socket.
        prepared_native_context.assert_activation_claimable()
        supervisor.start()
        return {'ok':True,'runtimeStarted':True,'runtime':self.snapshot()}

    def stop(self) -> dict[str, Any]:
        from . import state

        with self._lock:
            if self._prepared_native_context is not None:
                self._prepared_native_context.revoke('controller-stop')
            if self._native_shared_cash_driver is not None:
                self._native_shared_cash_driver.stop()
            if self.supervisor is None:
                self.mode = "MONITOR"
                return {"ok": True, "reason": "continuous runtime already stopped", "runtime": self.snapshot(), "snapshot": state.snapshot()}
            supervisor = self.supervisor
            # A due-bar cycle and a mode transition share this lock, so the
            # worker observes one complete mode.  Release it before stop()
            # joins: the worker may currently be waiting to flush a due bar.
            with state.RUNTIME_MODE_LOCK:
                transition_blocker = supervisor.engine.transition_mode(
                    "MONITOR"
                )
                self.mode = "MONITOR"
        result = supervisor.stop()
        phase = str(result.get("phase") or "").upper()
        running = bool(result.get("running"))
        last_error = str(result.get("lastError") or "").strip()
        stopped = not transition_blocker and phase == "STOPPED" and not running
        if transition_blocker:
            reason = f"MONITOR 전환 실패: {transition_blocker}"
        elif phase == "FAILED" or running:
            reason = last_error or "continuous runtime stop failed"
        elif not stopped:
            reason = (
                f"continuous runtime stop 상태가 확정되지 않았습니다: "
                f"{phase or 'UNKNOWN'}"
            )
        else:
            reason = "continuous runtime stopped"
        with self._lock:
            state.append_audit(
                "info" if stopped else "danger",
                "Continuous Runtime",
                (
                    f"{self.profile_id or '-'} runtime 정지"
                    if stopped
                    else f"{self.profile_id or '-'} runtime 정지 실패: {reason}"
                ),
            )
            return {
                "ok": stopped,
                "reason": reason,
                "runtime": result,
                "snapshot": state.snapshot(),
            }

    def snapshot(self) -> dict[str, Any]:
        base = self.supervisor.snapshot() if self.supervisor is not None else {
            "schemaVersion": "continuous-runtime-supervisor-v1", "phase": "STOPPED", "running": False,
            "startedAt": "", "stoppedAt": "", "lastHeartbeat": "", "lastDataAt": "", "lastError": "",
            "reconnectCount": 0, "feedErrors": {}, "feeds": [], "engine": {},
        }
        shared_cash = None
        if self._native_shared_cash_monitor is not None:
            shared_cash = dict(self._native_shared_cash_monitor.status)
        elif self._native_shared_cash_issue:
            shared_cash = {"status": "BLOCKED", "reason": self._native_shared_cash_issue, "orderAuthorityGranted": False}
        return {
            **base,
            "profileId": self.profile_id,
            **(self.runtime_scope.to_dict() if self.runtime_scope is not None else {}),
            "mode": self.mode,
            "dispatch": self._dispatch_status(),
            "portfolioPath": self.portfolio_path,
            "deploymentId": self.deployment_id,
            "portfolioId": self.portfolio_id,
            "requestedStrategyId": self.requested_strategy_id,
            "strategyIds": list(self.strategy_ids),
            "allowedSymbols": list(self.allowed_symbols),
            "executionPurpose": self.execution_purpose,
            **({"sharedCashRebalance": shared_cash} if shared_cash is not None else {}),
            **({"sharedCashExecution": dict(self._native_shared_cash_driver.status)}
                if self._native_shared_cash_driver is not None else {}),
            "promotionEligible": (
                False
                if self.execution_purpose == "FUNCTIONAL_TEST"
                else None
            ),
        }

    def _running_context_blocker(
        self,
        *,
        portfolio_id: str,
        strategy_id: str,
        deployment_id: str,
        execution_purpose: str,
    ) -> str:
        """Refuse a mode transition when it targets another deployment."""

        explicit = bool(
            portfolio_id
            or strategy_id
            or deployment_id
            or execution_purpose
            or self.execution_purpose
        )
        if not explicit:
            return ""
        mismatches: list[str] = []
        if portfolio_id != self.portfolio_id:
            mismatches.append(
                f"portfolio={portfolio_id or 'standalone'} (running={self.portfolio_id or 'standalone'})"
            )
        if deployment_id and deployment_id != self.deployment_id:
            mismatches.append(
                f"deployment={deployment_id} (running={self.deployment_id or '-'})"
            )
        if strategy_id:
            if self.requested_strategy_id:
                if strategy_id != self.requested_strategy_id:
                    mismatches.append(
                        f"strategy={strategy_id} (running={self.requested_strategy_id})"
                    )
            elif strategy_id not in self.strategy_ids:
                mismatches.append(
                    f"strategy={strategy_id} (running={','.join(self.strategy_ids) or '-'})"
                )
        if execution_purpose != self.execution_purpose:
            mismatches.append(
                "executionPurpose="
                f"{execution_purpose or 'STANDARD'} "
                f"(running={self.execution_purpose or 'STANDARD'})"
            )
        return (
            "실행 중인 runtime과 요청한 Deployment 컨텍스트가 일치하지 않아 전환을 차단했습니다: "
            + "; ".join(mismatches)
            if mismatches
            else ""
        )

    @staticmethod
    def _functional_test_spec_blocker(
        specs: tuple[Any, ...],
        route_binding: dict[str, Any] | None = None,
    ) -> str:
        binding = route_binding if isinstance(route_binding, dict) else {}
        market_group = str(binding.get("marketGroup") or "").strip().upper()
        if market_group == "US_STOCK":
            symbol_routes = binding.get("symbolRoutes")
            exact_route = (
                str(binding.get("executionRoute") or "")
                == "KIS_US_LIVE_CONTINUOUS"
                and str(binding.get("settlementCurrency") or "") == "USD"
                and list(binding.get("exchanges") or []) == ["NYSE"]
                and symbol_routes == [{"symbol": "F", "exchange": "NYSE"}]
                and len(str(binding.get("routeScopeHash") or "")) == 64
            )
            if not exact_route:
                return "US FUNCTIONAL_TEST exact F/NYSE/USD route binding이 필요합니다."
            if binding.get("portfolioRequired") is True or len(specs) != 1:
                return "US FUNCTIONAL_TEST는 F 단일 Strategy만 허용합니다."
            spec = specs[0]
            artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
            parameters = (
                spec.parameters if isinstance(spec.parameters, dict) else {}
            )
            trader_contract = (
                artifact.get("traderContract")
                if isinstance(artifact.get("traderContract"), dict)
                else artifact.get("trader_contract")
                if isinstance(artifact.get("trader_contract"), dict)
                else {}
            )
            raw_exchange = str(
                artifact.get("exchange")
                or artifact.get("exchangeCode")
                or trader_contract.get("exchange")
                or parameters.get("exchange")
                or ""
            ).strip().upper()
            exchange = {
                "NYS": "NYSE",
                "NAS": "NASD",
                "AMS": "AMEX",
            }.get(raw_exchange, raw_exchange)
            raw_symbol = str(spec.symbol or "").strip().upper()
            symbol = raw_symbol.removeprefix("NYSE:")
            if str(spec.broker_id or "").strip().lower() != "kis":
                return "US FUNCTIONAL_TEST는 KIS broker route만 허용합니다."
            if symbol != "F" or exchange != "NYSE":
                return "US FUNCTIONAL_TEST runtime은 exact F/NYSE만 허용합니다."
            if str(spec.timeframe or "").strip().lower() != "5m":
                return "US FUNCTIONAL_TEST runtime은 exact 5m Strategy만 허용합니다."
            return ""
        for spec in specs:
            broker_id = str(spec.broker_id or "").strip().lower()
            symbol = str(spec.symbol or "").strip().upper()
            local_code = symbol.removesuffix(".KS").removesuffix(".KQ")
            if broker_id != "kis":
                return "FUNCTIONAL_TEST는 KIS broker route만 허용합니다."
            if not (
                local_code.isdigit() and len(local_code) == 6
            ):
                return (
                    "첫 FUNCTIONAL_TEST는 국내주식·ETF 6자리 종목만 "
                    f"허용합니다: {symbol or '-'}"
                )
        return ""

    @staticmethod
    def _single_broker_context_blocker(specs: tuple[Any, ...]) -> str:
        broker_ids = {
            str(spec.broker_id or "").strip().lower() for spec in specs
        }
        if "" in broker_ids or len(broker_ids) != 1:
            routes = ", ".join(sorted(item or "unresolved" for item in broker_ids))
            return (
                "현재 Preflight는 단일 Broker 계좌만 봉인하므로 cross-broker "
                f"Portfolio runtime을 차단했습니다: {routes or 'unresolved'}"
            )
        return ""

    @classmethod
    def _portfolio_execution_spec_blocker(
        cls, specs: tuple[Any, ...]
    ) -> str:
        """Limit the first durable sleeve ledger to KIS domestic cash longs."""

        if len(specs) <= 1:
            return ""
        portfolio_ids = {str(spec.portfolio_id or "").strip() for spec in specs}
        portfolio_hashes = {
            str(spec.portfolio_hash or "").strip().lower() for spec in specs
        }
        sleeve_ids = [
            str(spec.strategy_instance_id or "").strip() for spec in specs
        ]
        if "" in portfolio_ids or len(portfolio_ids) != 1:
            return "multi-sleeve runtime의 Portfolio ID가 하나로 고정되지 않았습니다."
        if "" in portfolio_hashes or len(portfolio_hashes) != 1:
            return "multi-sleeve runtime의 Portfolio hash가 하나로 고정되지 않았습니다."
        if any(not item for item in sleeve_ids) or len(set(sleeve_ids)) != len(
            sleeve_ids
        ):
            return "multi-sleeve runtime의 Strategy Instance ID가 비었거나 중복되었습니다."
        for spec in specs:
            if str(spec.broker_id or "").strip().lower() != "kis":
                return (
                    "다중 Sleeve 실주문은 현재 KIS 국내주식 단일 계좌만 "
                    "지원합니다."
                )
            if cls._position_direction(spec) != "long":
                return "KIS 다중 Sleeve 원장은 현물 long-only 전략만 지원합니다."
            try:
                canonical_kis_symbol(spec.symbol)
            except ValueError as exc:
                return str(exc)
        return ""

    @staticmethod
    def _loaded_portfolio_lineage_blocker(
        loaded: Any,
        selected_specs: tuple[Any, ...],
        *,
        require_complete: bool,
    ) -> str:
        """Bind every runtime sleeve to the exact sealed Portfolio member."""

        if loaded is None:
            return ""
        payload = loaded.payload if isinstance(loaded.payload, dict) else {}
        raw_instances = payload.get("strategyInstances")
        if not isinstance(raw_instances, list) or not raw_instances:
            return "Portfolio Artifact의 strategyInstances가 비어 있습니다."
        expected: dict[str, tuple[str, str, str]] = {}
        for index, raw in enumerate(raw_instances):
            if not isinstance(raw, dict):
                return "Portfolio Artifact의 sleeve 형식이 올바르지 않습니다."
            instance_id = str(
                raw.get("instanceId")
                or raw.get("templateInstanceId")
                or f"instance-{index + 1}"
            ).strip()
            strategy_id = str(
                raw.get("strategyId")
                or raw.get("sourceStrategyId")
                or instance_id
            ).strip()
            artifact_hash = str(raw.get("sourceArtifactHash") or "").strip().lower()
            source_instance_hash = str(
                raw.get("sourceInstanceHash") or ""
            ).strip().lower()
            if (
                not instance_id
                or not strategy_id
                or not artifact_hash
                or not source_instance_hash
            ):
                return (
                    "Portfolio sleeve의 sourceStrategyId/sourceArtifactHash/"
                    "instanceId/sourceInstanceHash가 완전하지 않습니다."
                )
            if instance_id in expected:
                return f"Portfolio sleeve instance가 중복되었습니다: {instance_id}"
            expected[instance_id] = (
                strategy_id,
                artifact_hash,
                source_instance_hash,
            )
        actual: dict[str, Any] = {}
        for spec in selected_specs:
            instance_id = str(spec.strategy_instance_id or "").strip()
            if instance_id in actual:
                return f"로드된 runtime sleeve가 중복되었습니다: {instance_id}"
            actual[instance_id] = spec
        if require_complete and set(actual) != set(expected):
            missing = sorted(set(expected) - set(actual))
            extra = sorted(set(actual) - set(expected))
            return (
                "Portfolio permit은 모든 sleeve를 함께 봉인해야 합니다: "
                f"missing={','.join(missing) or '-'}, extra={','.join(extra) or '-'}"
            )
        for instance_id, spec in actual.items():
            lineage = expected.get(instance_id)
            if lineage is None:
                return f"로드된 sleeve가 Portfolio payload에 없습니다: {instance_id}"
            strategy_id, artifact_hash, source_instance_hash = lineage
            spec_artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
            if str(spec.strategy_id or "").strip() != strategy_id:
                return f"Portfolio sleeve strategy ID 불일치: {instance_id}"
            if str(spec.artifact_hash or "").strip().lower() != artifact_hash:
                return f"Portfolio sleeve strategy artifact hash 불일치: {instance_id}"
            if str(spec_artifact.get("sourceStrategyId") or spec_artifact.get("strategyId") or "").strip() != strategy_id:
                return f"로드된 sleeve sourceStrategyId 불일치: {instance_id}"
            if str(spec_artifact.get("sourceArtifactHash") or "").strip().lower() != artifact_hash:
                return f"로드된 sleeve sourceArtifactHash 불일치: {instance_id}"
            if str(spec_artifact.get("sourceInstanceHash") or "").strip().lower() != source_instance_hash:
                return f"로드된 sleeve sourceInstanceHash 불일치: {instance_id}"
        return ""

    def _configure_portfolio_execution(
        self,
        specs: tuple[Any, ...],
        *,
        portfolio_id: str,
        portfolio_hash: str,
        require_account: bool,
    ) -> str:
        from . import state

        if self._native_capital_specs(specs):
            self.portfolio_ledger = None
            self.portfolio_execution_scope_id = ""
            self.portfolio_execution_account_id = ""
            self.portfolio_execution_symbols = ()
            return ""
        if len(specs) <= 1:
            self.portfolio_ledger = None
            self.portfolio_execution_scope_id = ""
            self.portfolio_execution_account_id = ""
            self.portfolio_execution_symbols = ()
            return ""
        blocker = self._portfolio_execution_spec_blocker(specs)
        if blocker:
            self.portfolio_ledger = None
            return blocker if require_account else ""
        account_id = str(state.kis_functional_test_account_id() or "").strip()
        if not account_id:
            self.portfolio_ledger = None
            self.portfolio_execution_scope_id = ""
            self.portfolio_execution_account_id = ""
            self.portfolio_execution_symbols = ()
            return (
                "KIS 다중 Sleeve 실주문 원장을 계좌에 봉인할 수 없습니다. "
                "KIS_ACCOUNT_NO와 KIS_ACCOUNT_PRODUCT_CODE를 확인하세요."
                if require_account
                else ""
            )
        normalized_portfolio = str(portfolio_id or "").strip()
        normalized_hash = str(portfolio_hash or "").strip().lower()
        if not normalized_portfolio or not normalized_hash:
            return "KIS 다중 Sleeve 원장에 필요한 Portfolio identity가 없습니다."
        scope_id = self._portfolio_scope_id(normalized_portfolio, normalized_hash)
        try:
            ledger = LivePortfolioLedger(
                self.runtime_data_root / "live_portfolio_sleeves.sqlite3"
            )
            ledger.register_scope(
                scope_id=scope_id,
                portfolio_id=normalized_portfolio,
                portfolio_hash=normalized_hash,
                account_id=account_id,
            )
        except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self.portfolio_ledger = None
            return (
                "KIS 다중 Sleeve 원장을 열거나 계좌에 봉인하지 못했습니다: "
                f"{type(exc).__name__}: {str(exc)[:240]}"
            )
        self.portfolio_ledger = ledger
        self.portfolio_execution_scope_id = scope_id
        self.portfolio_execution_account_id = account_id
        self.portfolio_execution_symbols = tuple(
            sorted({canonical_kis_symbol(spec.symbol) for spec in specs})
        )
        self._portfolio_last_sync_monotonic = 0.0
        return ""

    @staticmethod
    def _normalize_kis_broker_holdings(
        rows: Any,
        *,
        require_kis_only: bool = False,
    ) -> dict[str, Decimal]:
        if not isinstance(rows, list):
            raise ValueError(
                "KIS 전체 잔고 응답이 목록이 아니어서 전용 계좌 대조를 "
                "차단했습니다."
            )
        result: dict[str, Decimal] = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError(
                    "KIS 전체 잔고에 잘못된 행이 있어 전용 계좌 대조를 "
                    "차단했습니다."
                )
            broker_id = str(row.get("broker_id") or "").strip().lower()
            if not broker_id:
                raise ValueError(
                    "전체 잔고 행의 broker_id가 없어 KIS 전용 계좌 대조를 "
                    "차단했습니다."
                )
            if broker_id != "kis":
                if require_kis_only:
                    raise ValueError(
                        "KIS 직접 잔고 조회에 다른 broker 행이 섞여 있어 "
                        "전용 계좌 대조를 차단했습니다."
                    )
                continue
            try:
                raw_quantity = row.get("quantity")
                if raw_quantity in {None, ""}:
                    raw_quantity = row.get("qty")
                if raw_quantity in {None, ""}:
                    raw_quantity = row.get("broker_qty")
                if raw_quantity in {None, ""}:
                    raise ValueError("KIS position quantity is missing")
                quantity = Decimal(str(raw_quantity))
                if not quantity.is_finite():
                    raise ValueError("non-finite KIS position")
            except (ArithmeticError, TypeError, ValueError) as exc:
                raise ValueError(
                    "KIS 전체 잔고의 수량을 검증할 수 없어 전용 계좌 대조를 "
                    f"차단했습니다: {str(exc)[:160]}"
                ) from exc
            if quantity == 0:
                continue
            if quantity < 0 or quantity != quantity.to_integral_value():
                raise ValueError(
                    "KIS 국내 현물 전용 계좌에 음수 또는 소수 보유수량이 있어 "
                    "Sleeve 귀속을 증명할 수 없습니다."
                )
            try:
                symbol = canonical_kis_symbol(
                    row.get("symbol") or row.get("instrument_id")
                )
            except ValueError as exc:
                raise ValueError(
                    "KIS 다중 Sleeve 전용 계좌에 해외/미지원 보유종목이 있어 "
                    f"실주문을 차단했습니다: {str(exc)[:160]}"
                ) from exc
            # Broker rows are account-level observations. Only the strategy ledger
            # may aggregate independent sleeve quantities.
            if symbol in result:
                raise ValueError(
                    f"KIS 전체 잔고에 같은 종목({symbol})이 중복되어 보유 수량을 확인할 수 없습니다."
                )
            result[symbol] = quantity
        return result

    @classmethod
    def _kis_broker_holdings(cls) -> dict[str, Decimal]:
        from . import state

        rows = state.STATE.get("broker_reconciliation", {}).get("positions", [])
        return cls._normalize_kis_broker_holdings(rows)

    def _sync_portfolio_execution(
        self, *, force: bool = False
    ) -> ExecutionSyncReport:
        from . import state

        ledger = self.portfolio_ledger
        scope_id = self.portfolio_execution_scope_id
        if ledger is None or not scope_id:
            return ExecutionSyncReport(0, 0, 0)
        with self._portfolio_sync_lock:
            now = time.monotonic()
            if not force and now - self._portfolio_last_sync_monotonic < 0.25:
                return ExecutionSyncReport(0, 0, 0)
            dispatch_rows = state.PROGRAM_LEDGER.order_dispatch_rows(1_000_000)
            ledger.recover_accepted_orders(scope_id, dispatch_rows)
            execution_rows = state.PROGRAM_LEDGER.kis_portfolio_execution_rows(ledger.account_fingerprint(scope_id))
            report = ledger.apply_execution_events(scope_id, execution_rows)
            self._portfolio_last_sync_monotonic = now
            return report

    def _runtime_position_quantity(self, spec: Any) -> float:
        from . import state

        if self._native_runtime is not None:
            if self._native_shared_cash_monitor is not None:
                # The shared-cash driver alone reconciles broker orders.
                # Evaluating a close while holding the market-data lock reads
                # the verified owned ledger without entering a broker call.
                native = self._native_runtime
                projection = native.store.project(native.scope(), {})
                return float(Decimal(projection["ownedPositions"][spec.strategy_instance_id]))
            return self._native_owned_position(spec)
        if self.portfolio_ledger is not None and self.portfolio_execution_scope_id:
            self._sync_portfolio_execution()
            return float(
                self.portfolio_ledger.sleeve_quantity(
                    self.portfolio_execution_scope_id,
                    str(spec.strategy_instance_id or ""),
                    str(spec.symbol or ""),
                )
            )
        return state.broker_position_quantity(
            spec.symbol,
            spec.broker_id,
            "SHORT" if self._position_direction(spec) == "short" else "LONG",
        )

    def _portfolio_reconciliation_blocker(
        self, specs: tuple[Any, ...], *, deployment_id: str | None = None
    ) -> str:
        """Fail closed before live whenever sleeve ownership is not exact."""

        if self._native_capital_specs(specs):
            try:
                # A first start has not published self.deployment_id yet.
                # Reconcile the requested identity without changing active state
                # until the engine's restore and mode transition both succeed.
                self._ensure_native_runtime(
                    specs,
                    self.deployment_id if deployment_id is None else deployment_id,
                )
                return ""
            except (ValueError, TypeError, KeyError, OSError) as error:
                return str(error)
        if len(specs) <= 1:
            return ""
        blocker = self._portfolio_execution_spec_blocker(specs)
        if blocker:
            return blocker
        if self.portfolio_ledger is None or not self.portfolio_execution_scope_id:
            blocker = self._configure_portfolio_execution(
                specs,
                portfolio_id=str(specs[0].portfolio_id or ""),
                portfolio_hash=str(specs[0].portfolio_hash or ""),
                require_account=True,
            )
            if blocker:
                return blocker
        assert self.portfolio_ledger is not None
        try:
            self._sync_portfolio_execution(force=True)
            reconciliation = self.portfolio_ledger.reconcile_restart(
                scope_id=self.portfolio_execution_scope_id,
                broker_holdings=self._kis_broker_holdings(),
                managed_symbols=self.portfolio_execution_symbols,
                persist=True,
            )
        except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
            return (
                "KIS 다중 Sleeve 재시작 대조를 완료하지 못했습니다: "
                f"{type(exc).__name__}: {str(exc)[:240]}"
            )
        if reconciliation.unverified_attributions:
            return "KIS 다중 Sleeve에 귀속 미확정 이력이 있어 주문을 보류합니다."
        if reconciliation.mismatches:
            detail = ", ".join(
                (
                    f"{item['symbol']} ledger={item['ledgerQuantity']} "
                    f"broker={item['brokerQuantity']}"
                )
                for item in reconciliation.mismatches[:5]
            )
            return f"KIS Sleeve 합계와 실제 계좌 보유량이 달라 실주문을 차단했습니다: {detail}"
        if reconciliation.pending_orders:
            return (
                "KIS 다중 Sleeve의 미종결 broker 주문을 먼저 체결·취소 대조해야 합니다: "
                + ", ".join(reconciliation.pending_orders[:5])
            )
        if reconciliation.external_holdings:
            detail = ", ".join(
                f"{symbol}={quantity}"
                for symbol, quantity in sorted(
                    reconciliation.external_holdings.items()
                )[:5]
            )
            return (
                "KIS 다중 Sleeve는 전용 계좌 정책을 사용합니다. Portfolio 밖의 "
                f"보유종목을 다른 계좌로 분리해야 합니다: {detail}"
            )
        return ""

    def validate_portfolio_execution_dispatch(
        self, intent: OrderIntent
    ) -> tuple[bool, str, dict[str, Any]]:
        """Re-read complete KIS truth immediately before the broker POST."""

        from . import state

        metadata = intent.metadata if isinstance(intent.metadata, dict) else {}
        raw_plan = metadata.get("portfolio_execution")
        report: dict[str, Any] = {
            "schemaVersion": "live-portfolio-pre-post-validation-v1",
            "scopeId": self.portfolio_execution_scope_id,
            "allowed": False,
            "reason": "portfolio-execution-validation-incomplete",
        }
        try:
            plan = validate_symbol_net_plan_metadata(raw_plan)
            if self.portfolio_ledger is None:
                raise ValueError("portfolio sleeve ledger is not configured")
            if plan.scope_id != self.portfolio_execution_scope_id:
                raise ValueError("portfolio execution scope does not match runtime")
            if plan.portfolio_id != self.portfolio_id:
                raise ValueError("portfolio execution artifact id does not match runtime")
            if plan.side != str(intent.side or "").strip().upper():
                raise ValueError("portfolio execution side does not match intent")
            if plan.quantity != Decimal(str(intent.quantity)):
                raise ValueError("portfolio execution quantity does not match intent")
            if plan.symbol != canonical_kis_symbol(intent.symbol):
                raise ValueError("portfolio execution symbol does not match intent")
            specs = tuple(self.supervisor.engine.specs) if self.supervisor else ()
            symbol_specs = tuple(
                spec
                for spec in specs
                if canonical_kis_symbol(spec.symbol) == plan.symbol
            )
            expected_sleeves = {
                str(spec.strategy_instance_id or "") for spec in symbol_specs
            }
            plan_sleeves = {item.sleeve_id for item in plan.deltas}
            if not expected_sleeves or plan_sleeves != expected_sleeves:
                raise ValueError(
                    "portfolio execution does not bind every runtime sleeve for symbol"
                )
            if any(
                str(spec.portfolio_hash or "").strip().lower()
                != plan.portfolio_hash
                or str(spec.portfolio_id or "").strip() != plan.portfolio_id
                for spec in symbol_specs
            ):
                raise ValueError("portfolio execution lineage does not match runtime")

            # Consume all already-durable ACK/fill/cost evidence first.  The
            # current dispatch row has no broker order id yet and is ignored.
            self._sync_portfolio_execution(force=True)
            pending = self.portfolio_ledger.pending_orders(plan.scope_id)
            if pending:
                raise ValueError(
                    "portfolio has unresolved broker orders: "
                    + ",".join(pending[:5])
                )
            fresh_positions = state.LiveBrokerRouter().list_positions("kis")
            fresh_holdings = self._normalize_kis_broker_holdings(
                fresh_positions,
                require_kis_only=True,
            )
            reconciliation = self.portfolio_ledger.reconcile_restart(
                scope_id=plan.scope_id,
                broker_holdings=fresh_holdings,
                managed_symbols=self.portfolio_execution_symbols,
                persist=False,
            )
            if not reconciliation.ready:
                if reconciliation.external_holdings:
                    raise ValueError("dedicated KIS account has external holdings")
                if reconciliation.mismatches:
                    raise ValueError("fresh KIS holdings do not match sleeve ledger")
                if reconciliation.unverified_attributions:
                    raise ValueError("KIS portfolio execution attribution is unverified")
                raise ValueError("portfolio reconciliation is not ready")
            sleeve_holdings = self.portfolio_ledger.sleeve_holdings(plan.scope_id)
            for delta in plan.deltas:
                latest = sleeve_holdings.get(delta.sleeve_id, {}).get(
                    plan.symbol, Decimal("0")
                )
                if latest != delta.current_quantity:
                    raise ValueError(
                        "portfolio plan base sleeve position changed before POST: "
                        f"{delta.sleeve_id} {delta.current_quantity}->{latest}"
                    )
            if plan.side == "SELL" and fresh_holdings.get(
                plan.symbol, Decimal("0")
            ) < plan.quantity:
                raise ValueError("fresh KIS holding is insufficient for portfolio sell")
        except (
            OSError,
            sqlite3.Error,
            ArithmeticError,
            TypeError,
            ValueError,
            RuntimeError,
        ) as exc:
            reason = f"portfolio-pre-post-validation-blocked:{type(exc).__name__}:{str(exc)[:240]}"
            report.update({"allowed": False, "reason": reason})
            return False, reason, report
        report.update(
            {
                "allowed": True,
                "reason": "portfolio-pre-post-validation-passed",
                "planId": plan.plan_id,
                "symbol": plan.symbol,
                "side": plan.side,
                "quantity": str(plan.quantity),
                "brokerHolding": str(
                    fresh_holdings.get(plan.symbol, Decimal("0"))
                ),
                "sleeveCount": len(plan.deltas),
            }
        )
        return True, str(report["reason"]), report

    def _select_portfolio(
        self,
        profile_id: str,
        portfolio_id: str,
        mode: str = "MONITOR",
    ) -> dict[str, Any] | None:
        candidates = self._portfolio_candidates(
            profile_id,
            portfolio_id,
            mode,
        )
        return candidates[0] if candidates else None

    def _select_runtime_portfolio(
        self,
        profile_id: str,
        portfolio_id: str,
        mode: str = "MONITOR",
    ) -> dict[str, Any] | None:
        """Choose the newest loadable artifact for an automatic start.

        An explicit ID remains fail-closed so the caller sees its integrity
        error. Automatic MONITOR startup can skip legacy portfolio locks and
        fall back to another trusted portfolio or a verified standalone
        strategy.
        """

        candidates = self._portfolio_candidates(
            profile_id,
            portfolio_id,
            mode,
        )
        if portfolio_id:
            return candidates[0] if candidates else None
        for candidate in candidates:
            source_path = str(candidate.get("source_path") or "")
            if not source_path or not Path(source_path).is_file():
                continue
            try:
                load_portfolio_runtime_path(source_path)
            except (OSError, ValueError):
                continue
            return candidate
        return None

    def _portfolio_candidates(
        self,
        profile_id: str,
        portfolio_id: str,
        mode: str = "MONITOR",
    ) -> list[dict[str, Any]]:
        from . import state

        strategy_rows = state.strategy_rows([])
        strategies_by_id: dict[str, list[dict[str, Any]]] = {}
        for strategy in strategy_rows:
            strategy_id = str(strategy.get("strategy_id") or "")
            if strategy_id:
                strategies_by_id.setdefault(strategy_id, []).append(strategy)

        candidates: list[dict[str, Any]] = []
        for portfolio in state.portfolio_rows():
            if portfolio_id and str(portfolio.get("id") or "") != portfolio_id:
                continue
            instances = portfolio.get("strategy_instances") if isinstance(portfolio.get("strategy_instances"), list) else []
            profile_matches = []
            for instance in instances:
                if not isinstance(instance, dict):
                    continue
                source_id = str(instance.get("sourceStrategyId") or instance.get("strategyId") or "")
                source_hash = str(instance.get("sourceArtifactHash") or "")
                sources = [row for row in strategies_by_id.get(source_id, []) if not source_hash or str(row.get("artifact_hash") or "") in {"", source_hash}]
                source = sources[0] if len(sources) == 1 else {}
                profile_matches.append(self._symbol_matches_profile(
                    str(instance.get("symbol") or instance.get("qualifiedSymbol") or ""),
                    profile_id,
                    broker_id=instance.get("broker_id") or instance.get("brokerId") or source.get("broker_id") or source.get("brokerId") or "",
                    provider=instance.get("provider") or source.get("provider") or "",
                    market_type=instance.get("market_type") or instance.get("marketType") or source.get("market_type") or source.get("marketType") or "",
                ))
            if (
                any(profile_matches)
                and self._portfolio_components_eligible(portfolio, strategies_by_id, mode)
            ):
                candidates.append(portfolio)
        # contracts.load_portfolio_artifacts() returns newest artifacts first.
        return candidates

    @staticmethod
    def _portfolio_components_eligible(
        portfolio: dict[str, Any],
        strategies_by_id: dict[str, list[dict[str, Any]]],
        mode: str,
    ) -> bool:
        from . import state

        portfolio_lifecycle = state.normalize_lifecycle_status(portfolio.get("lifecycle_status"))
        if portfolio_lifecycle in {"paused", "retired"}:
            return False
        from .direct_strategy import normalized_ready
        reference = state.verified_portfolio_artifact_reference(portfolio)
        direct_rows = [row for rows in strategies_by_id.values() for row in rows if normalized_ready(row)
            and row["direct_execution"]["binding"].get("portfolioArtifact") == reference]
        if len(direct_rows) == 1:
            return direct_rows[0].get("live_eligible" if mode == "FULL_LIVE" else "live_small_eligible") is True
        instances = portfolio.get("strategy_instances") if isinstance(portfolio.get("strategy_instances"), list) else []
        if not instances:
            return False
        for instance in instances:
            if not isinstance(instance, dict):
                return False
            strategy_id = str(instance.get("sourceStrategyId") or instance.get("strategyId") or "")
            source_hash = str(instance.get("sourceArtifactHash") or "")
            matches = strategies_by_id.get(strategy_id, [])
            if source_hash:
                matches = [
                    strategy
                    for strategy in matches
                    if str(strategy.get("artifact_hash") or "") in {"", source_hash}
                ]
            strategy = matches[0] if matches else None
            if strategy is None:
                return False
            lifecycle = state.normalize_lifecycle_status(strategy.get("lifecycle_status"))
            if lifecycle in {"paused", "retired"} or state.lifecycle_rank(lifecycle) < state.lifecycle_rank("backtested"):
                return False
            if strategy.get("backtester_verified") is not True and not (strategy.get("direct_execution") or {}).get("ready"):
                return False
            if mode == "SMALL_LIVE" and strategy.get("live_small_eligible") is not True:
                return False
            if mode == "FULL_LIVE" and strategy.get("live_eligible") is not True:
                return False
        return True

    def _select_standalone_strategy(
        self,
        profile_id: str,
        mode: str,
        strategy_id: str = "",
        deployment_id: str = "",
    ) -> dict[str, Any] | None:
        from . import state

        requested_strategy = str(strategy_id or "").strip()
        requested_deployment = str(deployment_id or "").strip()
        for strategy in state.strategy_rows():
            if requested_strategy and str(strategy.get("strategy_id") or "") != requested_strategy:
                continue
            if requested_deployment and str(strategy.get("deployment_id") or "") != requested_deployment:
                continue
            lifecycle = state.normalize_lifecycle_status(
                strategy.get("lifecycle_status")
            )
            if mode == "MONITOR":
                if (
                    lifecycle in {"paused", "retired"}
                    or state.lifecycle_rank(lifecycle)
                    < state.lifecycle_rank("backtested")
                    or (strategy.get("backtester_verified") is not True and not (strategy.get("direct_execution") or {}).get("ready"))
                ):
                    continue
            else:
                required = (
                    "live_eligible"
                    if mode == "FULL_LIVE"
                    else "live_small_eligible"
                )
                if strategy.get(required) is not True:
                    continue
            symbol = str(strategy.get("symbol") or "")
            if self._symbol_matches_profile(
                symbol, profile_id,
                broker_id=strategy.get("broker_id") or strategy.get("brokerId") or "",
                provider=strategy.get("provider") or "",
                market_type=strategy.get("market_type") or strategy.get("marketType") or "",
            ):
                return strategy
        return None

    @staticmethod
    def _standalone_spec(strategy: dict[str, Any]) -> RuntimeStrategySpec:
        from trading_runtime.strategy_source_binding import closed_bar_strategy_blocker

        plugin = str(strategy.get("plugin") or strategy.get("pluginId") or "").strip()
        parameters = dict(strategy.get("parameters") or {})
        blocker = closed_bar_strategy_blocker(plugin, parameters)
        if blocker:
            raise ValueError(blocker)
        symbol = str(strategy.get("symbol") or "").strip().upper()
        market_type = str(
            strategy.get("market_type")
            or strategy.get("marketType")
            or ""
        ).strip().lower()
        provider, broker_id, instrument_id = infer_market_route(
            symbol,
            market_type,
        )
        provider = str(strategy.get("provider") or provider).strip().lower()
        broker_id = str(strategy.get("broker_id") or broker_id).strip().lower()
        declared_instrument = str(strategy.get("instrument_id") or strategy.get("instrumentId") or "").strip()
        if provider == "toss" or broker_id == "toss":
            if provider != broker_id:
                raise ValueError("TOSS_EXACT_SOURCE_ROUTE_REQUIRED")
            # Preserve the reviewed source identity; do not inherit the legacy
            # Yahoo/KIS .KS inference when Toss was explicitly selected.
            if not declared_instrument:
                raise ValueError("TOSS_EXPLICIT_INSTRUMENT_ID_REQUIRED")
        instrument_id = declared_instrument or instrument_id
        strategy_id = str(strategy.get("strategy_id") or strategy.get("id") or "").strip()
        instance_id = str(
            strategy.get("strategy_instance_id")
            or strategy.get("instance_id")
            or f"standalone:{strategy_id}"
        )
        artifact_hash = str(
            ((strategy.get("artifact_reference") or {}).get("artifactHash") if (strategy.get("direct_execution") or {}).get("ready") else "")
            or strategy.get("artifact_hash")
            or ((strategy.get("artifactLock") or {}).get("artifactHash") if isinstance(strategy.get("artifactLock"), dict) else "")
            or artifact_content_hash(strategy)
        )
        return RuntimeStrategySpec(
            portfolio_id=f"standalone:{strategy_id}",
            portfolio_hash=artifact_hash,
            strategy_instance_id=instance_id,
            strategy_id=strategy_id,
            artifact_hash=artifact_hash,
            plugin_id=plugin,
            instrument_id=instrument_id,
            symbol=symbol,
            timeframe=str(strategy.get("timeframe") or "1d").strip().lower(),
            provider=provider,
            broker_id=broker_id,
            target_weight=max(0.0, float(strategy.get("parameters", {}).get("positionSize", 100.0))) / 100.0,
            parameters=parameters,
            artifact={**strategy, "standalone": True},
        )

    @staticmethod
    def _symbol_matches_profile(symbol: str, profile_id: str, **route: str) -> bool:
        from .market_routes import market_profile

        return profile_id in {"stock", "crypto"} and market_profile(symbol, **route) == profile_id

    def _matches_profile(self, spec: Any, profile_id: str) -> bool:
        return self._symbol_matches_profile(
            spec.symbol, profile_id,
            broker_id=getattr(spec, "broker_id", ""),
            provider=getattr(spec, "provider", ""),
        )

    @staticmethod
    def _direct_binding_for_spec(spec: Any, deployment_id: str = "") -> dict:
        from . import state
        from .direct_strategy import binding_covers_spec
        rows = [row for row in state.strategy_rows(state.portfolio_rows()) if binding_covers_spec(row, spec) and (not deployment_id or row.get("deployment_id") == deployment_id)]
        return rows[0] if len(rows) == 1 else {}

    @staticmethod
    def _spec_mode_allowed(spec: Any, mode: str, deployment_id: str = "") -> bool:
        if mode == "MONITOR":
            return True
        from .native_shared_cash_rebalance import live_shared_cash_execution_blocker

        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        if live_shared_cash_execution_blocker(artifact.get("portfolioExecutionPolicy") or {}, (spec,), complete=False):
            return False
        market_type = str(
            artifact.get("market_type")
            or artifact.get("marketType")
            or ""
        ).strip().lower()
        if market_type in {"future", "futures", "perpetual"}:
            policy = futures_execution_policy_from_artifact(artifact)
            if policy.get("valid") is not True:
                return False
        direct = LiveContinuousController._direct_binding_for_spec(spec, deployment_id)
        if direct:
            return direct.get("live_eligible" if mode == "FULL_LIVE" else "live_small_eligible") is True
        permissions = artifact.get("portfolioPermissions") if isinstance(artifact.get("portfolioPermissions"), dict) else {}
        if not permissions:
            permissions = artifact.get("permissions") if isinstance(artifact.get("permissions"), dict) else {}
        if mode == "FULL_LIVE":
            return permissions.get("live_eligible") is True or permissions.get("live_allowed") is True
        return (
            permissions.get("live_small_eligible") is True
            or permissions.get("live_small_allowed") is True
            or permissions.get("live_eligible") is True
            or permissions.get("live_allowed") is True
        )

    @staticmethod
    def _paper_final_binding_blocker(specs: tuple[Any, ...], deployment_id: str = "") -> str:
        """Re-read the pinned qualification before start or hot transition."""

        from . import state

        rows = state.strategy_rows(state.portfolio_rows())
        from .direct_strategy import binding_covers_spec
        for spec in specs:
            direct = [row for row in rows if binding_covers_spec(row, spec) and (not deployment_id or row.get("deployment_id") == deployment_id)]
            if len(direct) == 1:
                continue
            if len(direct) > 1:
                return "direct-binding-ambiguous:" + str(spec.strategy_id)
            if deployment_id:
                blocked_direct = next((item.get("direct_execution") for item in rows
                    if item.get("deployment_id") == deployment_id
                    and (item.get("direct_execution") or {}).get("required")), None)
                if blocked_direct:
                    issues = blocked_direct.get("issues") or ["현재 배포에 동결된 전략 인스턴스가 다릅니다."]
                    return "direct-binding-invalid:" + ", ".join(map(str, issues))
            strategy_id = str(spec.strategy_id or "").strip()
            instance_id = str(spec.strategy_instance_id or "").strip()
            portfolio_id = str(spec.portfolio_id or "").strip()
            standalone = bool(
                isinstance(spec.artifact, dict)
                and spec.artifact.get("standalone") is True
            )
            candidate = next(
                (
                    item
                    for item in rows
                    if str(item.get("strategy_id") or "") == strategy_id
                    and (
                        standalone
                        or str(
                            (item.get("portfolio_gate") or {}).get("portfolioId")
                            if isinstance(item.get("portfolio_gate"), dict)
                            else ""
                        )
                        == portfolio_id
                    )
                ),
                None,
            )
            if candidate is None:
                return (
                    "exact-paper-final-binding-current-strategy-missing:"
                    + strategy_id
                )
            gate = state.paper_live_qualification_gate_for_strategy(candidate)
            if gate.get("required") is not True or gate.get("ready") is not True:
                return (
                    "exact-paper-final-binding-invalid:"
                    + strategy_id
                    + ":"
                    + ",".join(str(item) for item in gate.get("issues") or [])
                )
            if str(gate.get("strategyInstanceId") or "") != instance_id:
                return "exact-paper-final-binding-instance-mismatch:" + strategy_id
            if not standalone and str(gate.get("portfolioArtifactId") or "") != portfolio_id:
                return "exact-paper-final-binding-portfolio-mismatch:" + strategy_id
            if not standalone:
                current_portfolio_gate = (
                    candidate.get("portfolio_gate")
                    if isinstance(candidate.get("portfolio_gate"), dict)
                    else {}
                )
                expected_portfolio_hash = str(
                    gate.get("portfolioArtifactHash") or ""
                ).strip().lower()
                current_portfolio_hash = str(
                    current_portfolio_gate.get("portfolioArtifactHash") or ""
                ).strip().lower()
                if (
                    not expected_portfolio_hash
                    or not current_portfolio_hash
                    or expected_portfolio_hash != current_portfolio_hash
                ):
                    return (
                        "exact-paper-final-binding-portfolio-hash-mismatch:"
                        + strategy_id
                    )
        return ""

    @staticmethod
    def _state_context_reconciled(specs: tuple[Any, ...]) -> bool:
        """Legacy cache-only probe retained for diagnostics, never unlocking live."""

        from . import state

        broker_ids = {
            str(spec.broker_id or "").strip().lower()
            for spec in specs
            if str(spec.broker_id or "").strip()
        }
        if not broker_ids:
            return False
        successful = state.successful_position_brokers()
        if not broker_ids.issubset(successful):
            return False
        for broker_id in broker_ids:
            summary = state.reconciliation_summary_for_broker(broker_id)
            if (
                state.reconciliation_blocker_count(summary) > 0
                or int(summary.get("capability_gap_count") or 0) > 0
            ):
                return False
        return True

    @staticmethod
    def _restore_context_assessment(
        specs: tuple[Any, ...],
        engine: PortfolioRuntimeEngine,
    ) -> dict[str, Any]:
        from . import state

        export_state = getattr(engine.evaluator, "export_state", None)
        evaluator_state = (
            export_state(engine.specs)
            if callable(export_state)
            else {}
        )
        return state.forced_restore_context_assessment(
            specs,
            portfolio_id=engine.portfolio_id,
            portfolio_hash=engine.portfolio_hash,
            strategy_identity_hash=engine.strategy_identity_hash,
            checkpoint_seal=engine.restore_context_seal,
            evaluator_state=evaluator_state,
            **({'live_native_initialization_hash':engine.live_native_initialization['contentHash']}
                if getattr(engine,'live_native_initialization',None) is not None else {}),
        )

    def _dispatcher(self, profile_id: str = "") -> ContinuousDispatcher:
        from . import state

        with self._dispatcher_setup_lock:
            if self._deferred_dispatcher is None:
                profile = "stock" if (profile_id or self.profile_id) == "stock" else "crypto"
                self._deferred_dispatcher = ContinuousDispatcher(
                    self.runtime_data_root / f"continuous_{profile}_intents.sqlite3",
                    state.RUNTIME_MODE_LOCK,
                    self._submit_deferred_intent,
                    self._deferred_dispatch_failed,
                )
            return self._deferred_dispatcher

    def _dispatch_status(self, profile_id: str = "") -> dict[str, Any]:
        try:
            journal = self._dispatcher(profile_id).journal
            return {
                "reconciliationRequired": journal.reconciliation_required(),
                "recent": journal.rows(),
                "restartReplayEnabled": False,
            }
        except (OSError, sqlite3.Error, ValueError) as error:
            return {
                "reconciliationRequired": True,
                "reason": "continuous-intent-journal-unavailable:" + type(error).__name__,
                "recent": [], "restartReplayEnabled": False,
            }

    def reconcile_deferred_dispatches(self, dispatch_rows: list[dict[str, Any]]) -> dict[str, Any]:
        rows = []
        scoped_rows = []
        for row in dispatch_rows:
            payload = row.get("portfolio_execution")
            if not isinstance(payload, dict):
                rows.append(row)
                continue
            plan = validate_symbol_net_plan_metadata(payload)
            if (
                row.get("state") in {"risk_blocked", "adapter_blocked", "rejected"}
                and str(row.get("broker_order_id") or "").strip() in {"", "-"}
            ):
                # A proven no-order outcome needs no sleeve ACK mapping. The
                # journal still verifies the exact immutable intent/seal below.
                rows.append(row)
                continue
            if self.portfolio_ledger is None:
                continue
            exact_scope = self._portfolio_scope_id(plan.portfolio_id, plan.portfolio_hash)
            if (
                plan.scope_id == self.portfolio_execution_scope_id == exact_scope
                and plan.portfolio_id == self.portfolio_id
                and str(row.get("broker_order_id") or "").strip() not in {"", "-"}
            ):
                scoped_rows.append(row)
        if scoped_rows and self.portfolio_ledger is not None:
            # Recover only the exact current portfolio/hash. An unrelated
            # loaded ledger cannot discharge a previous portfolio's uncertainty.
            self.portfolio_ledger.recover_accepted_orders(
                self.portfolio_execution_scope_id, scoped_rows,
            )
            self.portfolio_ledger.verify_hash_chain(self.portfolio_execution_scope_id)
            rows.extend(scoped_rows)
        count = self._dispatcher().journal.reconcile(rows)
        return {"resolved": count, **self._dispatch_status()}

    @staticmethod
    def _deferred_dispatch_failed(error: Exception) -> None:
        from . import state

        state.STATE["new_entries_blocked"] = True
        state.append_audit(
            "danger", "Continuous Runtime",
            "주문 대기열 또는 완료 기록을 확인하지 못해 신규 주문을 차단했습니다: "
            + type(error).__name__,
        )

    @staticmethod
    def _submit_deferred_intent(intent: OrderIntent) -> dict[str, Any]:
        from . import state

        integrity_allowed, integrity_reason = state.runtime_market_integrity_dispatch_allowed(intent)
        if not integrity_allowed:
            return {"ok": False, "reason": integrity_reason, "orderSubmitted": False}
        if str((intent.metadata or {}).get("broker_id") or "").lower() == "kis":
            refreshed = state.refresh_kis_scoped_runtime_preflight(intent)
            if refreshed.get("ok") is not True:
                return {"ok": False, "reason": refreshed.get("reason") or "KIS_PREFLIGHT_RENEWAL_BLOCKED",
                        "orderSubmitted": False, "kisOperationalPreflight": refreshed}
        if "native_open_boundary" in intent.metadata:
            from .native_order_ticket import validate_native_ticket
            try:
                validate_native_ticket(intent)
            except (ValueError, TypeError, KeyError, ArithmeticError) as error:
                return {"ok": False, "reason": str(error), "orderSubmitted": False}
        return state.submit_order_intent(
            state.snapshot(), intent, dry_run=False,
            audit_event="Continuous Runtime Deferred",
        )

    def _submit_cycle_intent(
        self, intent: OrderIntent, *, audit_event: str,
        portfolio_ledger: LivePortfolioLedger | None = None,
    ) -> dict[str, Any]:
        from . import state

        if bool(state.STATE["dry_run"]):
            return state.submit_order_intent(
                state.snapshot(), intent, dry_run=True, audit_event=audit_event,
            )

        def record_portfolio_ack(sealed: OrderIntent, result: dict[str, Any]) -> None:
            order = result.get("order") if isinstance(result.get("order"), dict) else {}
            broker_order_id = str(order.get("broker_order_id") or "").strip()
            if portfolio_ledger is None or result.get("ok") is not True or broker_order_id in {"", "-"}:
                return
            plan = validate_symbol_net_plan_metadata(sealed.metadata["portfolio_execution"])
            # Use the exact ledger captured with the immutable plan, even when
            # STOP or a new controller generation has since replaced the UI context.
            portfolio_ledger.record_accepted_order(
                plan, broker_order_id=broker_order_id,
                local_order_id=str(order.get("order_id") or ""), occurred_at="",
                order_identity=order,
            )

        return self._dispatcher().defer(
            intent, record_portfolio_ack if portfolio_ledger is not None else None,
        )

    def _handle_cycle(self, cycle: Any) -> dict[str, Any]:
        # Nested entry under the supervisor does not dispatch: the outer
        # boundary waits for the engine checkpoint, then releases RUNTIME.
        # Direct dry-run/unit calls retain the same protection.
        with self._dispatcher() as dispatcher:
            result = self._handle_cycle_locked(cycle)
            def reflect_outcomes(outcomes: dict[str, Any]) -> None:
                for row in result.get("results", []):
                    outcome = outcomes.get(row.get("commandId"))
                    if not isinstance(outcome, dict):
                        continue
                    row.update({"ok": outcome.get("ok") is True, "action": outcome.get("reason"), "reason": outcome.get("reason")})
                    if "brokerOrderId" in row:
                        row["brokerOrderId"] = str((outcome.get("order") or {}).get("broker_order_id") or "")
            dispatcher.observe(reflect_outcomes)
        return result

    def _handle_cycle_locked(self, cycle: Any) -> dict[str, Any]:
        specs = tuple(self.supervisor.engine.specs) if self.supervisor else ()
        if is_shared_cash_portfolio(specs):
            return self._observe_shared_cash_cycle(cycle, specs)
        from . import state

        if self._native_specs(specs) and self.mode != "MONITOR":
            if self._native_boundary_receipt is None:
                return self._stage_native_cycle(cycle, specs)
        elif len(specs) > 1:
            return self._handle_portfolio_cycle_locked(cycle, specs)
        results: list[dict[str, Any]] = []
        for decision in cycle.decisions:
            state.STATE["strategy_runner"].update({
                "last_run": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "last_profile": self.profile_id,
                "last_strategy": decision.strategy_id,
                "last_signal": decision.signal,
                "last_action": decision.reason,
            })
            if decision.signal == "HOLD" or self.mode == "MONITOR":
                state.append_audit("info", "Continuous Runtime", f"{decision.strategy_id} {decision.signal}: {decision.reason}")
                results.append({"strategyId": decision.strategy_id, "signal": decision.signal, "action": "MONITOR", "reason": decision.reason})
                continue
            spec = next(
                (
                    item
                    for item in self.supervisor.engine.specs  # type: ignore[union-attr]
                    if item.strategy_instance_id == decision.strategy_instance_id
                ),
                None,
            )
            context_blocker = self._decision_context_blocker(decision, spec)
            if context_blocker:
                state.append_audit(
                    "danger",
                    "Continuous Runtime",
                    context_blocker,
                )
                results.append(
                    {
                        "strategyId": str(decision.strategy_id or ""),
                        "signal": decision.signal,
                        "action": "BLOCKED",
                        "reason": context_blocker,
                        "ok": False,
                    }
                )
                continue
            position_direction = self._position_direction(spec)
            # A legacy account-wide balance includes discretionary positions.
            # Only a native boundary supplies the strategy's own exit quantity.
            if (self.mode in {"SMALL_LIVE", "FULL_LIVE"} and state.STATE.get("dry_run") is not True
                    and self.execution_purpose != state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
                    and self._native_boundary_receipt is None
                    and spec.broker_id in {"binance", "upbit", "kis"}
                    and decision.signal == "SELL" and position_direction == "long"):
                reason = "operational-owned-sale-quantity-unverified"
                state.append_audit("warn", "Continuous Runtime", reason)
                results.append({"strategyId": decision.strategy_id, "signal": decision.signal,
                                "action": "BLOCKED", "ok": False, "reason": reason})
                continue
            current_position_quantity = (self._native_owned_position(spec) if self._native_boundary_receipt is not None else state.broker_position_quantity(
                spec.symbol, spec.broker_id, "SHORT" if position_direction == "short" else "LONG"
            ))
            is_short_entry = (
                position_direction == "short"
                and decision.signal == "SELL"
                and current_position_quantity >= 0
            )
            is_short_cover = (
                position_direction == "short"
                and decision.signal == "BUY"
                and current_position_quantity < 0
            )
            is_long_exit = (
                position_direction == "long"
                and decision.signal == "SELL"
                and current_position_quantity > 0
            )
            from .native_spot_quantity import sizing_from_artifact
            native_quantity = None
            try:
                native_sizing = sizing_from_artifact(spec.artifact) if position_direction == "long" and (self._market_type(spec) == "spot" or self._native_equity_specs((spec,))) else None
            except (ValueError, TypeError, KeyError) as error:
                native_sizing = {"invalid": str(error)}
            if native_sizing is not None:
                native_quantity = self._native_quantity_result(spec, decision.signal, decision.bar.close, current_position_quantity, specs)
                if native_quantity.get("status") != "READY":
                    reason = "; ".join(native_quantity.get("reasons") or ["native quantity is not verified"])
                    state.append_audit("warn", "Continuous Runtime", reason)
                    results.append({"strategyId": decision.strategy_id, "signal": decision.signal, "action": "BLOCKED", "ok": False, "reason": reason, "nativeQuantityStatus": "BLOCKED"})
                    continue
                quantity = native_quantity["quantityForSubmission"]
            else:
                quantity = (
                    abs(current_position_quantity)
                    if is_short_cover or is_long_exit
                    else self._order_quantity(spec, decision.bar.close)
                )
            market_type = self._market_type(spec)
            futures_policy = self._futures_execution_policy(spec)
            functional_test = (
                self.execution_purpose
                == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
            )
            functional_permit_binding: dict[str, Any] = {}
            if functional_test:
                try:
                    functional_permit_binding = (
                        state.functional_test_active_permit_binding()
                    )
                except Exception:
                    # The actual order edge reports the strict parser error;
                    # this cycle must not infer a portfolio-only scope when
                    # the active pointer is missing or malformed.
                    functional_permit_binding = {}
            functional_portfolio_only = bool(
                functional_permit_binding.get("portfolioRequired") is True
                and not any(
                    str(functional_permit_binding.get(key) or "").strip()
                    for key in (
                        "strategyArtifactId",
                        "strategyArtifactHash",
                        "strategyInstanceId",
                    )
                )
            )
            standalone = bool(
                isinstance(spec.artifact, dict)
                and spec.artifact.get("standalone") is True
            )
            strategy_reference = (
                spec.artifact.get("artifact_reference")
                if isinstance(spec.artifact, dict)
                and isinstance(spec.artifact.get("artifact_reference"), dict)
                else {}
            )
            functional_metadata: dict[str, Any] = {}
            if functional_test:
                functional_metadata = {
                    **self.functional_test_context,
                    "execution_purpose": state.FUNCTIONAL_TEST_EXECUTION_PURPOSE,
                    "functional_test_environment": state.FUNCTIONAL_TEST_ENVIRONMENT,
                    "environment": state.FUNCTIONAL_TEST_ENVIRONMENT,
                    "functional_test_portfolio_only": functional_portfolio_only,
                    "functional_test_strategy_artifact_id": (
                        ""
                        if functional_portfolio_only
                        else str(
                            strategy_reference.get("artifactId")
                            or spec.strategy_id
                        )
                    ),
                    "functional_test_strategy_artifact_hash": (
                        ""
                        if functional_portfolio_only
                        else str(
                            strategy_reference.get("artifactHash")
                            or spec.artifact_hash
                        ).lower()
                    ),
                    "functional_test_strategy_instance_id": (
                        ""
                        if functional_portfolio_only
                        else spec.strategy_instance_id
                    ),
                    "portfolio_artifact_id": "" if standalone else spec.portfolio_id,
                    "portfolio_artifact_hash": "" if standalone else spec.portfolio_hash,
                    "portfolio_instance_id": "" if standalone else self.portfolio_instance_id,
                    "account_id": state.kis_functional_test_account_id(),
                    "promotion_eligible": False,
                    "use_as_promotion_evidence": False,
                    "full_live_requested": False,
                }
            if spec.broker_id=='kis' and (spec.parameters or {}).get('stockSessionProfile') is not None:
                from trading_runtime.stock_session_profile import profile_for_spec,profile_hash,session_phase
                from trading_runtime.realtime_feeds import _runtime_spec_kis_exchange
                selected_profile=profile_for_spec(spec)
                functional_metadata.update({'stockSessionProfile':selected_profile,
                    'stockSessionProfileHash':profile_hash(selected_profile),'sessionPhase':session_phase(decision.bar.session),
                    'exchange':'KRX' if selected_profile['market']=='KR' else _runtime_spec_kis_exchange(spec)})
            intent = OrderIntent(
                strategy_id=decision.strategy_id,
                asset=state.asset_from_symbol(spec.symbol, broker_id=spec.broker_id, provider=spec.provider),
                symbol=spec.symbol,
                side=decision.signal,
                quantity=quantity,
                reference_price=float(native_quantity["modelResult"]["fillPrice"]) if native_quantity is not None else decision.bar.close,
                mode=self.mode,  # type: ignore[arg-type]
                reason=decision.reason,
                metadata={
                    **functional_metadata,
                    **({"native_quantity_model": native_quantity["modelResult"], "native_quantity_status": native_quantity["status"], "native_preflight": native_quantity.get("preflightBinding"), "native_account_fingerprint": (native_quantity.get("preflightBinding") or {}).get("accountFingerprint")} if native_quantity is not None else {}),
                    "broker_id": spec.broker_id,
                    "portfolio_id": "" if spec.artifact.get("standalone") else spec.portfolio_id,
                    "portfolio_hash": spec.portfolio_hash,
                    "deployment_id": self.deployment_id,
                    "runtime_scope_id": self.runtime_scope.runtime_id if self.runtime_scope is not None else "",
                    "runtimeScopeId": self.runtime_scope.runtime_id if self.runtime_scope is not None else "",
                    "runtime_strategy_ids": list(self.strategy_ids),
                    "runtime_allowed_symbols": list(self.allowed_symbols),
                    "strategy_instance_id": spec.strategy_instance_id,
                    "instrument_id": spec.instrument_id,
                    "target_revision": max(1, int(datetime.fromisoformat(decision.bar.end_time.replace("Z", "+00:00")).timestamp())),
                    "order_purpose": "SIGNAL",
                    "expected_alpha_bps": self._numeric_parameter(spec, "expectedAlphaBps", 0.0),
                    "expected_cost_bps": self._numeric_parameter(spec, "expectedCostBps", 5.0),
                    "position_direction": position_direction,
                    "market_type": market_type,
                    "short_entries_requested": (
                        is_short_entry
                        and self._artifact_short_requested(spec)
                    ),
                    "broker_short_adapter_verified": (
                        spec.broker_id == "binance-futures"
                        and market_type in {
                            "future",
                            "futures",
                            "perpetual",
                        }
                    ),
                    "risk_reducing": is_short_cover or is_long_exit,
                    "max_leverage": futures_policy["max_leverage"],
                    "required_margin_type": futures_policy[
                        "required_margin_type"
                    ],
                    "futures_execution_policy": futures_policy["canonical"],
                    "futures_policy_valid": futures_policy["valid"],
                    "futures_policy_blockers": futures_policy["blockers"],
                    "per_trade_risk_pct": futures_policy[
                        "per_trade_risk_pct"
                    ],
                    "max_notional_pct": futures_policy[
                        "max_notional_pct"
                    ],
                    "runtime_evaluation_key": decision.evaluation_key,
                    "confirmed_bar_end": decision.bar.end_time,
                    "order_type": "00" if self._native_equity_specs((spec,)) else self._order_type_for_broker(
                        spec.broker_id,
                        decision.signal,
                        spec.symbol,
                        functional_test=functional_test,
                    ),
                    **({"exchange": native_quantity["modelResult"]["exchange"], "quote_currency": native_quantity["modelResult"]["currency"]} if native_quantity is not None and self._native_equity_specs((spec,)) else {}),
                    **(self._toss_market_metadata(spec) if spec.broker_id == "toss" else {}),
                    "execution_timing": "next-open-boundary",
                    "decision_price_role": "PROTECTIVE_LIMIT_AT_EXACT_OPEN" if self._native_equity_specs((spec,)) else "SOURCE_SLIPPAGE_ADJUSTED_EXACT_OPEN" if self._native_boundary_receipt is not None else "reference-and-sizing-only",
                    **({"native_open_boundary": self._native_boundary_receipt, "source_artifact_hash": spec.artifact_hash} if self._native_boundary_receipt is not None else {}),
                },
            )
            intent = self._with_observed_position(
                intent,
                current_position_quantity,
                native_equity=(
                    native_quantity["modelResult"]["deploymentEquity"]
                    if native_quantity is not None else None
                ),
            )
            result = self._submit_cycle_intent(
                intent, audit_event="Continuous Runtime",
            )
            results.append({"strategyId": decision.strategy_id, "signal": decision.signal, "action": result.get("reason"), "ok": result.get("ok"), "commandId": result.get("commandId")})
        return {"mode": self.mode, "profileId": self.profile_id, "results": results}

    @staticmethod
    def _with_observed_position(
        intent: OrderIntent, held_quantity: float | Decimal, *, native_equity: Any = None,
    ) -> OrderIntent:
        from . import state

        metadata = dict(intent.metadata)
        if native_equity is None:
            if intent.asset == "us-stock" and metadata.get("broker_id") == "kis" and not metadata.get("quote_currency"):
                metadata["quote_currency"] = "USD"
            account = state.account_risk_for_intent(replace(intent, metadata=metadata))
            if account.get("known") is True and account.get("fresh") is True:
                native_equity = account.get("current_equity")
            elif state.STATE["dry_run"]:
                # A dry run can model unobserved equity; the live gate never does.
                native_equity = state.STATE["risk_settings"]["strategy_capital_limit_krw"]
        equity = state.safe_float(native_equity, float("nan"))
        held = float(held_quantity)
        weight = held * intent.reference_price / equity if math.isfinite(equity) and equity > 0 else float("nan")
        metadata.update(
            current_weight=weight if math.isfinite(weight) else None,
            portfolio_equity=equity if math.isfinite(equity) and equity > 0 else None,
            observed_position_quantity=held if math.isfinite(held) else None,
        )
        return replace(intent, metadata=metadata)

    def _portfolio_functional_metadata(self, spec: Any) -> dict[str, Any]:
        from . import state

        if self.execution_purpose != state.FUNCTIONAL_TEST_EXECUTION_PURPOSE:
            return {}
        try:
            permit_binding = state.functional_test_active_permit_binding()
        except Exception:
            permit_binding = {}
        portfolio_only = bool(
            permit_binding.get("portfolioRequired") is True
            and not any(
                str(permit_binding.get(key) or "").strip()
                for key in (
                    "strategyArtifactId",
                    "strategyArtifactHash",
                    "strategyInstanceId",
                )
            )
        )
        reference = (
            spec.artifact.get("artifact_reference")
            if isinstance(spec.artifact, dict)
            and isinstance(spec.artifact.get("artifact_reference"), dict)
            else {}
        )
        return {
            **self.functional_test_context,
            "execution_purpose": state.FUNCTIONAL_TEST_EXECUTION_PURPOSE,
            "functional_test_environment": state.FUNCTIONAL_TEST_ENVIRONMENT,
            "environment": state.FUNCTIONAL_TEST_ENVIRONMENT,
            "functional_test_portfolio_only": portfolio_only,
            "functional_test_strategy_artifact_id": (
                ""
                if portfolio_only
                else str(reference.get("artifactId") or spec.strategy_id)
            ),
            "functional_test_strategy_artifact_hash": (
                ""
                if portfolio_only
                else str(
                    reference.get("artifactHash") or spec.artifact_hash
                ).lower()
            ),
            "functional_test_strategy_instance_id": (
                "" if portfolio_only else spec.strategy_instance_id
            ),
            "portfolio_artifact_id": spec.portfolio_id,
            "portfolio_artifact_hash": spec.portfolio_hash,
            "portfolio_instance_id": self.portfolio_instance_id,
            "account_id": state.kis_functional_test_account_id(),
            "promotion_eligible": False,
            "use_as_promotion_evidence": False,
            "full_live_requested": False,
        }

    def _portfolio_order_intent(
        self,
        plan: SymbolNetPlan,
        decision: Any,
        spec: Any,
        contributing_specs: tuple[Any, ...],
        current_quantity: Decimal,
    ) -> OrderIntent:
        from . import state

        functional_test = (
            self.execution_purpose == state.FUNCTIONAL_TEST_EXECUTION_PURPOSE
        )
        futures_policy = self._futures_execution_policy(spec)
        confirmed_bar_end = str(decision.bar.end_time)
        target_revision = max(
            1,
            int(
                datetime.fromisoformat(
                    confirmed_bar_end.replace("Z", "+00:00")
                ).timestamp()
            ),
        )
        instance_ids = tuple(
            sorted(
                {
                    item.sleeve_id
                    for item in plan.deltas
                    if item.signed_quantity != 0
                }
            )
        )
        contributing_ids = tuple(
            sorted(
                {
                    str(item.strategy_id or "")
                    for item in contributing_specs
                    if str(item.strategy_id or "")
                }
            )
        )
        sleeve_targets = {
            item.sleeve_id: float(item.target_quantity) for item in plan.deltas
        }
        intent = OrderIntent(
            strategy_id=str(decision.strategy_id),
            asset=state.asset_from_symbol(spec.symbol, broker_id=spec.broker_id, provider=spec.provider),
            symbol=spec.symbol,
            side=plan.side,
            quantity=float(plan.quantity),
            reference_price=float(decision.bar.close),
            mode=self.mode,  # type: ignore[arg-type]
            reason=(
                f"portfolio net {plan.side}: {len(plan.allocations)} sleeve allocations"
            ),
            metadata={
                **self._portfolio_functional_metadata(spec),
                "broker_id": "kis",
                "portfolio_id": spec.portfolio_id,
                "portfolio_hash": spec.portfolio_hash,
                "deployment_id": self.deployment_id,
                    "runtime_scope_id": self.runtime_scope.runtime_id if self.runtime_scope is not None else "",
                    "runtimeScopeId": self.runtime_scope.runtime_id if self.runtime_scope is not None else "",
                "runtime_strategy_ids": list(self.strategy_ids),
                "runtime_allowed_symbols": list(self.allowed_symbols),
                "strategy_instance_id": spec.strategy_instance_id,
                "strategy_instance_ids": list(instance_ids),
                "contributing_strategy_ids": list(contributing_ids),
                "sleeve_targets": sleeve_targets,
                "multi_strategy": True,
                "instrument_id": spec.instrument_id,
                "target_revision": target_revision,
                "order_purpose": "PORTFOLIO_NET",
                "expected_alpha_bps": self._numeric_parameter(
                    spec, "expectedAlphaBps", 0.0
                ),
                "expected_cost_bps": self._numeric_parameter(
                    spec, "expectedCostBps", 5.0
                ),
                "position_direction": "long",
                "market_type": "spot",
                "short_entries_requested": False,
                "broker_short_adapter_verified": False,
                "risk_reducing": plan.side == "SELL",
                "max_leverage": futures_policy["max_leverage"],
                "required_margin_type": futures_policy[
                    "required_margin_type"
                ],
                "futures_execution_policy": futures_policy["canonical"],
                "futures_policy_valid": futures_policy["valid"],
                "futures_policy_blockers": futures_policy["blockers"],
                "per_trade_risk_pct": futures_policy["per_trade_risk_pct"],
                "max_notional_pct": futures_policy["max_notional_pct"],
                "runtime_evaluation_key": plan.plan_id,
                "confirmed_bar_end": confirmed_bar_end,
                "order_type": self._order_type_for_broker(
                    "kis",
                    plan.side,
                    spec.symbol,
                    functional_test=functional_test,
                ),
                "execution_timing": "next-open-boundary",
                "decision_price_role": "reference-and-sizing-only",
                "portfolio_execution": plan.metadata(),
            },
        )
        return self._with_observed_position(intent, current_quantity)

    @staticmethod
    def _portfolio_result(
        decision: Any,
        *,
        action: str,
        ok: bool,
        reason: str,
        plan_id: str = "",
        broker_order_id: str = "",
    ) -> dict[str, Any]:
        return {
            "strategyId": str(decision.strategy_id or ""),
            "strategyInstanceId": str(decision.strategy_instance_id or ""),
            "signal": str(decision.signal or ""),
            "action": action,
            "ok": ok,
            "reason": reason,
            "planId": plan_id,
            "brokerOrderId": broker_order_id,
        }

    def _handle_portfolio_cycle_locked(
        self, cycle: Any, specs: tuple[Any, ...]
    ) -> dict[str, Any]:
        from . import state

        decisions = tuple(cycle.decisions)
        results: list[dict[str, Any]] = []
        for decision in decisions:
            state.STATE["strategy_runner"].update({
                "last_run": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "last_profile": self.profile_id,
                "last_strategy": decision.strategy_id,
                "last_signal": decision.signal,
                "last_action": decision.reason,
            })
        if self.mode == "MONITOR":
            for decision in decisions:
                state.append_audit(
                    "info",
                    "Continuous Runtime",
                    f"{decision.strategy_id} {decision.signal}: {decision.reason}",
                )
                results.append(
                    self._portfolio_result(
                        decision,
                        action="MONITOR",
                        ok=True,
                        reason=str(decision.reason),
                    )
                )
            return {
                "mode": self.mode,
                "profileId": self.profile_id,
                "portfolioExecution": "MONITOR",
                "results": results,
            }

        if self.portfolio_ledger is None or not self.portfolio_execution_scope_id:
            reason = (
                "다중 Sleeve 실주문 원장이 계좌에 봉인되지 않아 주문을 차단했습니다."
            )
            state.append_audit("danger", "Continuous Runtime", reason)
            return {
                "mode": self.mode,
                "profileId": self.profile_id,
                "portfolioExecution": "BLOCKED",
                "results": [
                    self._portfolio_result(
                        decision, action="BLOCKED", ok=False, reason=reason
                    )
                    for decision in decisions
                ],
            }
        ledger = self.portfolio_ledger
        try:
            sync_report = self._sync_portfolio_execution(force=True)
            pending_orders = ledger.pending_orders(
                self.portfolio_execution_scope_id
            )
            reconciliation = ledger.reconcile_restart(
                scope_id=self.portfolio_execution_scope_id,
                broker_holdings=self._kis_broker_holdings(),
                managed_symbols=self.portfolio_execution_symbols,
                persist=False,
            )
        except (OSError, sqlite3.Error, TypeError, ValueError, RuntimeError) as exc:
            reason = (
                "다중 Sleeve 체결 원장을 동기화하지 못해 신규 주문을 차단했습니다: "
                f"{type(exc).__name__}: {str(exc)[:240]}"
            )
            state.STATE["new_entries_blocked"] = True
            state.append_audit("danger", "Continuous Runtime", reason)
            return {
                "mode": self.mode,
                "profileId": self.profile_id,
                "portfolioExecution": "BLOCKED",
                "results": [
                    self._portfolio_result(
                        decision, action="BLOCKED", ok=False, reason=reason
                    )
                    for decision in decisions
                ],
            }
        if pending_orders or not reconciliation.ready:
            if reconciliation.unverified_attributions:
                reason = "KIS 다중 Sleeve에 귀속 미확정 이력이 있어 주문을 보류합니다."
            elif pending_orders:
                reason = "기존 KIS 순주문의 체결·취소 대조가 끝나지 않았습니다: " + ", ".join(pending_orders[:5])
            elif reconciliation.external_holdings:
                reason = "KIS 다중 Sleeve 전용 계좌에 Portfolio 밖 보유종목이 있어 신규 주문을 차단했습니다."
            else:
                reason = "KIS 실제 보유량과 Sleeve 합계가 달라 신규 주문을 차단했습니다."
            state.append_audit("warn", "Continuous Runtime", reason)
            return {
                "mode": self.mode,
                "profileId": self.profile_id,
                "unverifiedAttributions": list(reconciliation.unverified_attributions),
                "portfolioExecution": "WAIT_RECONCILIATION",
                "results": [
                    self._portfolio_result(
                        decision,
                        action=("MONITOR" if decision.signal == "HOLD" else "BLOCKED"),
                        ok=decision.signal == "HOLD",
                        reason=reason,
                    )
                    for decision in decisions
                ],
            }

        specs_by_instance = {
            str(spec.strategy_instance_id or ""): spec for spec in specs
        }
        decisions_by_symbol: dict[str, list[Any]] = {}
        instance_counts: dict[str, int] = {}
        for item in decisions:
            instance_id = str(item.strategy_instance_id or "")
            instance_counts[instance_id] = instance_counts.get(instance_id, 0) + 1
        for decision in decisions:
            instance_id = str(decision.strategy_instance_id or "")
            spec = specs_by_instance.get(instance_id)
            blocker = self._decision_context_blocker(decision, spec)
            if instance_counts.get(instance_id, 0) > 1:
                blocker = f"동일 cycle에 Strategy Instance {instance_id} 결정이 중복되었습니다."
            if blocker:
                state.append_audit("danger", "Continuous Runtime", blocker)
                results.append(
                    self._portfolio_result(
                        decision, action="BLOCKED", ok=False, reason=blocker
                    )
                )
                continue
            if decision.signal == "HOLD":
                results.append(
                    self._portfolio_result(
                        decision,
                        action="MONITOR",
                        ok=True,
                        reason=str(decision.reason),
                    )
                )
                continue
            symbol = canonical_kis_symbol(spec.symbol)
            decisions_by_symbol.setdefault(symbol, []).append(decision)

        holdings = self._kis_broker_holdings()
        sleeve_holdings = ledger.sleeve_holdings(
            self.portfolio_execution_scope_id
        )
        for symbol in sorted(decisions_by_symbol):
            active_decisions = decisions_by_symbol[symbol]
            active_instances = {
                str(item.strategy_instance_id or "") for item in active_decisions
            }
            symbol_specs = tuple(
                sorted(
                    (
                        spec
                        for spec in specs
                        if canonical_kis_symbol(spec.symbol) == symbol
                    ),
                    key=lambda item: str(item.strategy_instance_id or ""),
                )
            )
            decision_by_instance = {
                str(item.strategy_instance_id or ""): item
                for item in active_decisions
            }
            reference_prices = [float(item.bar.close) for item in active_decisions]
            if any(price <= 0 for price in reference_prices) or (
                max(reference_prices) - min(reference_prices)
                > max(reference_prices) * 1e-9
            ):
                reason = (
                    f"{symbol} Sleeve 결정 가격이 서로 달라 하나의 KIS 주문 가격으로 "
                    "봉인할 수 없습니다."
                )
                for decision in active_decisions:
                    results.append(
                        self._portfolio_result(
                            decision, action="BLOCKED", ok=False, reason=reason
                        )
                    )
                continue
            targets: list[SleeveTarget] = []
            current_positions: dict[tuple[str, str], Decimal] = {}
            for spec in symbol_specs:
                sleeve_id = str(spec.strategy_instance_id or "")
                current = sleeve_holdings.get(sleeve_id, {}).get(
                    symbol, Decimal("0")
                )
                current_positions[(sleeve_id, symbol)] = current
                decision = decision_by_instance.get(sleeve_id)
                if decision is None:
                    target = current
                    intent_id = f"carry:{sleeve_id}:{symbol}"
                elif decision.signal == "BUY":
                    quantity = Decimal(
                        str(self._order_quantity(spec, float(decision.bar.close)))
                    )
                    if quantity != quantity.to_integral_value() or quantity <= 0:
                        reason = (
                            f"{sleeve_id}/{symbol} KIS 주문 수량은 1주 이상의 "
                            "정수여야 합니다."
                        )
                        results.append(
                            self._portfolio_result(
                                decision,
                                action="BLOCKED",
                                ok=False,
                                reason=reason,
                            )
                        )
                        target = current
                        active_instances.discard(sleeve_id)
                    else:
                        target = current + quantity
                    intent_id = str(
                        decision.evaluation_key
                        or f"{sleeve_id}:{decision.bar.end_time}:BUY"
                    )
                else:
                    target = Decimal("0")
                    intent_id = str(
                        decision.evaluation_key
                        or f"{sleeve_id}:{decision.bar.end_time}:SELL"
                    )
                targets.append(
                    SleeveTarget(
                        intent_id=intent_id,
                        sleeve_id=sleeve_id,
                        symbol=symbol,
                        target_quantity=target,
                    )
                )
            active_decisions = [
                item
                for item in active_decisions
                if str(item.strategy_instance_id or "") in active_instances
            ]
            if not active_decisions:
                continue
            try:
                plan = build_symbol_net_plan(
                    scope_id=self.portfolio_execution_scope_id,
                    portfolio_id=str(symbol_specs[0].portfolio_id or ""),
                    portfolio_hash=str(symbol_specs[0].portfolio_hash or ""),
                    targets=targets,
                    current_positions=current_positions,
                    broker_quantity=holdings.get(symbol, Decimal("0")),
                    reference_price=reference_prices[0],
                )
            except (TypeError, ValueError) as exc:
                reason = f"{symbol} Sleeve 순주문 계획을 만들지 못했습니다: {exc}"
                for decision in active_decisions:
                    results.append(
                        self._portfolio_result(
                            decision, action="BLOCKED", ok=False, reason=reason
                        )
                    )
                continue
            if not plan.allocations and not plan.internal_allocations:
                for decision in active_decisions:
                    results.append(
                        self._portfolio_result(
                            decision,
                            action="NO_CHANGE",
                            ok=True,
                            reason="Sleeve 목표와 현재 보유량이 같습니다.",
                            plan_id=plan.plan_id,
                        )
                    )
                continue
            lead_allocations = (
                plan.allocations
                if plan.allocations
                else plan.internal_allocations
            )
            lead_candidates = [
                allocation.sleeve_id
                for allocation in lead_allocations
                if (
                    allocation.signed_quantity > 0
                    if plan.side == "BUY"
                    else allocation.signed_quantity < 0
                )
                and allocation.sleeve_id in active_instances
            ]
            lead_instance = sorted(lead_candidates or active_instances)[0]
            lead_decision = decision_by_instance[lead_instance]
            lead_spec = specs_by_instance[lead_instance]
            if plan.internal_only:
                try:
                    ledger.record_internal_cross(
                        plan,
                        price=lead_decision.bar.close,
                        occurred_at=lead_decision.bar.end_time,
                    )
                except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
                    reason = (
                        "Sleeve 내부 상계를 원장에 기록하지 못해 차단했습니다: "
                        f"{type(exc).__name__}: {str(exc)[:240]}"
                    )
                    state.STATE["new_entries_blocked"] = True
                    for decision in active_decisions:
                        results.append(
                            self._portfolio_result(
                                decision,
                                action="BLOCKED",
                                ok=False,
                                reason=reason,
                                plan_id=plan.plan_id,
                            )
                        )
                    continue
                for decision in active_decisions:
                    results.append(
                        self._portfolio_result(
                            decision,
                            action="INTERNAL_CROSS",
                            ok=True,
                            reason="동일 종목 Sleeve 간 수량을 내부 상계했습니다.",
                            plan_id=plan.plan_id,
                        )
                    )
                continue
            contributing_specs = tuple(
                specs_by_instance[item.sleeve_id]
                for item in plan.deltas
                if item.signed_quantity != 0
            )
            intent = self._portfolio_order_intent(
                plan,
                lead_decision,
                lead_spec,
                contributing_specs,
                sum(current_positions.values(), Decimal("0")),
            )
            result = self._submit_cycle_intent(
                intent, audit_event="Continuous Runtime Portfolio Net",
                portfolio_ledger=ledger,
            )
            order = result.get("order") if isinstance(result.get("order"), dict) else {}
            broker_order_id = str(order.get("broker_order_id") or "").strip()
            accepted = (
                result.get("ok") is True
                and not bool(state.STATE["dry_run"])
                and broker_order_id not in {"", "-"}
            )
            if accepted:
                try:
                    ledger.record_accepted_order(
                        plan,
                        broker_order_id=broker_order_id,
                        local_order_id=str(order.get("order_id") or ""),
                        # State display timestamps are historically local and
                        # timezone-naive.  The sleeve hash chain stamps this
                        # ACK checkpoint with its own canonical UTC clock.
                        occurred_at="",
                        order_identity=order,
                    )
                except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
                    state.STATE["new_entries_blocked"] = True
                    result = {
                        **result,
                        "ok": False,
                        "reason": (
                            "broker ACK 이후 Sleeve 원장 checkpoint에 실패했습니다; "
                            "재시작 대조 전 신규 주문을 차단합니다: "
                            f"{type(exc).__name__}: {str(exc)[:200]}"
                        ),
                    }
                    state.append_audit(
                        "danger",
                        "Continuous Runtime Portfolio Net",
                        str(result["reason"]),
                    )
            for decision in active_decisions:
                results.append(
                    self._portfolio_result(
                        decision,
                        action=str(result.get("reason") or "ORDER"),
                        ok=result.get("ok") is True,
                        reason=str(result.get("reason") or ""),
                        plan_id=plan.plan_id,
                        broker_order_id=broker_order_id,
                    )
                )
                results[-1]["commandId"] = result.get("commandId")
        state.STATE["strategy_runner"].update({
            "last_strategy": f"{len(specs)} sleeves",
            "last_signal": "NET",
            "last_action": (
                f"{len(decisions_by_symbol)} symbols · "
                f"{sum(1 for item in results if item.get('brokerOrderId'))} broker orders"
            ),
        })
        return {
            "mode": self.mode,
            "profileId": self.profile_id,
            "portfolioExecution": {
                "schemaVersion": LIVE_PORTFOLIO_PLAN_SCHEMA,
                "scopeId": self.portfolio_execution_scope_id,
                "syncedFills": sync_report.applied_fills,
                "unverifiedAttributions": list(sync_report.unverified_attributions),
                "syncedStatuses": sync_report.applied_statuses,
            },
            "results": results,
        }

    def _decision_context_blocker(self, decision: Any, spec: Any | None) -> str:
        if spec is None:
            return (
                "평가 결과의 Strategy Instance가 현재 runtime 구성에 없어 주문 생성을 차단했습니다: "
                f"{getattr(decision, 'strategy_instance_id', '') or '-'}"
            )
        decision_strategy = str(getattr(decision, "strategy_id", "") or "").strip()
        spec_strategy = str(spec.strategy_id or "").strip()
        if decision_strategy != spec_strategy:
            return (
                "평가 결과 Strategy와 runtime spec이 일치하지 않아 주문 생성을 차단했습니다: "
                f"{decision_strategy or '-'} != {spec_strategy or '-'}"
            )
        symbol = str(spec.symbol or "").strip().upper()
        if self.strategy_ids and spec_strategy not in self.strategy_ids:
            return f"Strategy {spec_strategy}가 승인된 runtime 전략 목록에 없습니다."
        if self.allowed_symbols and symbol not in self.allowed_symbols:
            return f"Symbol {symbol}이 승인된 runtime 상품 목록에 없습니다."
        if self.portfolio_id:
            if spec.artifact.get("standalone") is True or str(spec.portfolio_id or "") != self.portfolio_id:
                return (
                    "평가 결과의 Portfolio가 승인된 runtime Portfolio와 일치하지 않아 주문 생성을 차단했습니다."
                )
        elif self.requested_strategy_id and spec_strategy != self.requested_strategy_id:
            return (
                f"Standalone runtime은 요청 Strategy {self.requested_strategy_id} 외 주문을 생성할 수 없습니다."
            )
        return ""

    @staticmethod
    def _custom_definition(spec: Any) -> dict[str, Any]:
        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        settings = artifact.get("settings") if isinstance(artifact.get("settings"), dict) else {}
        for candidate in (
            spec.parameters.get("customStrategyDefinition"),
            spec.parameters.get("custom_strategy_definition"),
            artifact.get("customStrategyDefinition"),
            artifact.get("custom_strategy_definition"),
            settings.get("customStrategyDefinition"),
        ):
            if isinstance(candidate, dict):
                return candidate
        return {}

    @classmethod
    def _position_direction(cls, spec: Any) -> str:
        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        definition = cls._custom_definition(spec)
        value = (
            definition.get("positionDirection")
            or artifact.get("position_direction")
            or artifact.get("positionDirection")
            or "long"
        )
        return "short" if str(value).strip().lower() == "short" else "long"

    @staticmethod
    def _market_type(spec: Any) -> str:
        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        return str(
            artifact.get("market_type")
            or artifact.get("marketType")
            or "spot"
        ).strip().lower()

    @classmethod
    def _artifact_short_requested(cls, spec: Any) -> bool:
        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        execution_policy = (
            artifact.get("executionPolicy")
            if isinstance(artifact.get("executionPolicy"), dict)
            else {}
        )
        return bool(
            cls._position_direction(spec) == "short"
            or artifact.get("allow_short_requested") is True
            or artifact.get("allowShort") is True
            or execution_policy.get("allowShort") is True
        )

    @classmethod
    def _futures_execution_policy(
        cls,
        spec: Any,
    ) -> dict[str, object]:
        artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
        policy = futures_execution_policy_from_artifact(artifact)
        return {
            "schema_version": policy.get("schemaVersion"),
            "valid": policy.get("valid") is True,
            "blockers": list(policy.get("blockers") or []),
            "max_leverage": float(policy.get("maxLeverageMultiplier") or 1.0),
            "required_margin_type": str(policy.get("marginMode") or "ISOLATED"),
            "per_trade_risk_pct": float(policy.get("perTradeRiskPercent") or 0.5),
            "max_notional_pct": float(policy.get("maxNotionalPercent") or 10.0),
            "canonical": policy,
        }

    @staticmethod
    def _native_spot_specs(specs):
        from .native_spot_quantity import sizing_from_artifact
        return LiveContinuousController._native_specs(specs) and all(sizing_from_artifact(spec.artifact)["quantityContract"]["schemaVersion"] == "native-spot-quantity-v1" for spec in specs)

    @staticmethod
    def _native_equity_specs(specs):
        from .native_spot_quantity import sizing_from_artifact
        return LiveContinuousController._native_specs(specs) and all(
            spec.broker_id == spec.provider == "kis"
            and sizing_from_artifact(spec.artifact)["quantityContract"]["schemaVersion"] == "native-equity-quantity-v1"
            for spec in specs
        )

    @staticmethod
    def _native_capital_specs(specs):
        return LiveContinuousController._native_spot_specs(specs) or LiveContinuousController._native_equity_specs(specs)

    def _ensure_native_runtime(self, specs, deployment_id, *, publish=True):
        from .native_spot_runtime import NativeSpotRuntime

        runtime_type = NativeSpotRuntime
        if self._native_equity_specs(specs):
            from .kis_equity_runtime import NativeEquityRuntime
            runtime_type = NativeEquityRuntime
        runtime = self._native_runtime
        if runtime is not None and runtime.deployment_id != deployment_id:
            supervisor = self.supervisor
            status = supervisor.snapshot() if supervisor is not None else {}
            if (
                supervisor is None
                or supervisor.running
                or status.get("running") is not False
                or status.get("phase") != "STOPPED"
            ):
                raise ValueError("NATIVE_CAPITAL_ACTIVE_DEPLOYMENT_CHANGED")
            if self._dispatch_status().get("reconciliationRequired") is not False:
                raise ValueError("NATIVE_CAPITAL_PREVIOUS_DISPATCH_UNRESOLVED")
            # Stopping does not release principal or prove order finality. Check
            # every prior owned order before selecting another reviewed scope.
            runtime.sync_owned_fills(runtime.scope())
            runtime = None
        if runtime is None:
            candidate = runtime_type(self.root, deployment_id, specs)
            if self._native_equity_specs(specs):
                from . import state
                candidate.reconciliation_reporter = state.PORTFOLIO_MANAGEMENT_READS.publish_kis_reconciliation
                candidate.mark_provider = self._native_equity_mark
            # The append-only store retains all previous account reservations.
            # Publish only after the new reviewed scope and capital pass.
            if not publish:
                return candidate,candidate.observe_manual_start_initialization()
            if runtime_type is NativeSpotRuntime and self.runtime_scope is not None and self.runtime_scope.broker_id == "binance":
                from . import state
                session_id = (state.STATE.get("active_runtime_session_ids") or {}).get(self.runtime_scope.runtime_id)
                session = state.OPERATIONAL_GOVERNANCE.get_runtime_session(session_id) if session_id else None
                approval = (session.metadata or {}).get("capitalApproval") if session is not None else None
                if (not isinstance(approval, dict) or session.deployment_id != deployment_id
                        or session.lifecycle not in {"STARTING", "RUNNING"}
                        or approval.get("executionOwnerId") != "live-runtime:" + session_id
                        or approval.get("unitScale") != 8 or type(approval.get("executionPrincipalUnits")) is not int):
                    raise ValueError("LIVE_CAPITAL_APPROVED_RUNTIME_REQUIRED")
                candidate.initialize_at_reviewed_manual_start(
                    approved_principal=Decimal(approval["executionPrincipalUnits"]).scaleb(-approval["unitScale"]),
                )
            else:
                candidate.initialize_at_reviewed_manual_start()
            if publish:
                self._native_runtime = candidate
                self.native_context_provider = candidate.context
            return candidate
        else:
            runtime.scope()
        return runtime if publish else (runtime,None)

    @staticmethod
    def _native_specs(specs):
        from .native_spot_quantity import sizing_from_artifact
        try:
            return bool(specs) and all(sizing_from_artifact(spec.artifact) is not None and LiveContinuousController._position_direction(spec) == "long" for spec in specs)
        except (ValueError, TypeError, KeyError):
            return False

    def _boundary_queue(self):
        from .native_open_boundary import NativeBoundaryQueue
        if self._native_boundary_queue is None:
            self._native_boundary_queue = NativeBoundaryQueue(self.runtime_data_root / "native_next_open_intents.sqlite3")
        return self._native_boundary_queue

    def _configure_native_shared_cash_monitor(self, specs):
        if self._native_shared_cash_driver is not None:
            self._native_shared_cash_driver.stop()
            self._native_shared_cash_driver = None
        self._native_shared_cash_issue = ""
        self._native_shared_cash_monitor = None
        if not is_shared_cash_portfolio(specs):
            return
        try:
            if any(self._market_type(spec) != "spot" or self._artifact_short_requested(spec) for spec in specs):
                raise ValueError("공유 현금 감시는 현물 Long 전용 전략에 한해 지원합니다.")
            self._native_shared_cash_monitor = NativeSharedCashMonitor(specs, self.deployment_id)
        except (KeyError, TypeError, ValueError) as error:
            self._native_shared_cash_issue = str(error)

    def _configure_native_shared_cash_driver(self):
        from . import state
        from .native_shared_cash_dispatch import SharedCashNoAttempt
        from .native_shared_cash_reporting import SharedCashDecisionReporter
        from .native_shared_cash_runtime import SharedCashRuntimeDriver

        native = self._native_runtime
        monitor = self._native_shared_cash_monitor
        supervisor = self.supervisor
        scope = self.runtime_scope

        def live():
            return (self._native_shared_cash_driver is driver and self.supervisor is supervisor
                    and supervisor.running and supervisor.phase == "RUNNING"
                    and self.mode in {"SMALL_LIVE", "FULL_LIVE"}
                    and not state.STATE["dry_run"])

        def lookup(observation, leg):
            spec = monitor.members[leg["memberId"]]
            receipt = native.shared_cash_terminal_order(
                observation, spec.strategy_instance_id, leg, idempotency_key=leg["intentKey"],
            )
            if receipt is not None:
                return receipt
            observed_at = self._dispatcher().journal.proven_never_dispatched(
                strategy=spec.strategy_id, symbol=spec.symbol, side=leg["side"],
                metadata={
                    "broker_id": spec.broker_id, "portfolio_id": spec.portfolio_id, "portfolio_hash": spec.portfolio_hash,
                    "runtime_evaluation_key": leg["evaluationKey"], "deployment_id": leg["deploymentId"],
                    "shared_cash_round_id": leg["roundId"], "shared_cash_intent_key": leg["intentKey"],
                    "native_account_fingerprint": leg["accountFingerprint"],
                    "native_deployment_scope_hash": leg["capitalScopeHash"],
                },
            )
            if observed_at is None:
                return None
            return {
                **{key: leg[key] for key in ("intentKey", "evaluationKey", "accountFingerprint", "capitalScopeHash")},
                "status": "REJECTED", "filledQuantity": "0", "quoteDebit": "0", "netProceeds": "0",
                "observedAt": observed_at, "reconciled": True,
            }

        def prepare(observation, leg, projection):
            return self._shared_cash_order_intent(
                monitor.members[leg["memberId"]], observation, leg, projection, scope,
            )

        def submit(intent, epoch):
            dispatcher = self._dispatcher()
            outcomes = {}
            with dispatcher:
                if not live() or epoch != dispatch_authority_epoch() or intent.mode != self.mode:
                    return SharedCashNoAttempt(
                        intent.metadata["shared_cash_round_id"], intent.metadata["shared_cash_intent_key"], epoch,
                    )
                queued = dispatcher.defer(intent, expected_epoch=epoch)
                dispatcher.observe(outcomes.update)
            return outcomes.get(queued.get("commandId"), queued)

        def publish(owned_scope, sections, *, round_revision):
            if self._native_shared_cash_driver is not driver or self.supervisor is not supervisor:
                return False
            return state.PORTFOLIO_MANAGEMENT_READS.publish_shared_cash_decision(
                owned_scope, sections, round_revision=round_revision,
            )

        read_marks = getattr(native, "shared_cash_display_marks", None)
        reporter = SharedCashDecisionReporter(
            native.scope, read_marks, publish, read_projection=native.shared_cash_display_projection,
        ) if callable(read_marks) else None
        driver = SharedCashRuntimeDriver(
            self.runtime_data_root / "native_shared_cash_rebalances.sqlite3", self.deployment_id,
            project=native.shared_cash_projection, lookup=lookup, prepare=prepare, submit=submit, live=live, reporter=reporter,
        )
        self._native_shared_cash_driver = driver

    def _shared_cash_order_intent(self, spec, observation, leg, projection, scope):
        from . import state
        from .native_order_ticket import validate_native_ticket
        from .native_spot_quantity import decimal_value, live_quantity

        instance, side = spec.strategy_instance_id, leg["side"]
        context = dict(projection["memberContexts"][instance][side])
        boundary = leg["boundary"]
        if (scope.account_fingerprint != leg["accountFingerprint"]
                or context.get("capitalScopeHash") != leg["capitalScopeHash"]
                or context.get("accountFingerprint") != leg["accountFingerprint"]
                or boundary.get("evaluationKey") != leg["evaluationKey"]
                or boundary.get("sourceArtifactHash") != spec.artifact_hash):
            raise ValueError("SHARED_CASH_PREFLIGHT_SCOPE_CHANGED")
        held = decimal_value(projection["ownedPositions"][instance], "owned quantity")
        quantity = decimal_value(leg["quantity"], "planned quantity", positive=True)
        maximum_spend = decimal_value(leg["totalSpend"], "planned spend")
        if side == "SELL" and quantity > held:
            raise ValueError("SHARED_CASH_REDUCTION_EXCEEDS_OWNED_POSITION")
        if side == "BUY":
            context["availableCash"] = str(min(
                decimal_value(context["availableCash"], "available cash"), maximum_spend,
            ))
        sized = live_quantity(
            spec, side=side, price=leg["referencePrice"], allocation_weight=observation.policy.weights[instance],
            identity={"deploymentId": self.deployment_id}, context=context,
            position_quantity=quantity if side == "SELL" else held,
        )
        if not sized or sized["status"] != "READY":
            raise ValueError("SHARED_CASH_PREFLIGHT_QUANTITY_UNVERIFIED")
        model = sized["modelResult"]
        executable = decimal_value(model["quantity"], "executable quantity")
        if ((side == "SELL" and executable != quantity)
                or (side == "BUY" and (executable > quantity
                    or decimal_value(model["totalSpend"], "executable spend") > maximum_spend))):
            raise ValueError("SHARED_CASH_PREFLIGHT_EXCEEDS_DURABLE_PLAN")
        marker = {"roundId": leg["roundId"], "intentKey": leg["intentKey"]}
        if side == "BUY":
            marker["quoteBudget"] = str(maximum_spend)
        metadata = {
            "broker_id": spec.broker_id, "market_type": "spot", "order_type": "MARKET",
            "quote_currency": observation.policy.base_currency,
            "portfolio_id": spec.portfolio_id, "portfolio_hash": spec.portfolio_hash,
            "deployment_id": self.deployment_id, "runtime_scope_id": scope.runtime_id,
            "runtimeScopeId": scope.runtime_id, "runtime_strategy_ids": list(self.strategy_ids),
            "runtime_allowed_symbols": list(self.allowed_symbols), "strategy_instance_id": instance,
            "instrument_id": spec.instrument_id, "source_artifact_hash": spec.artifact_hash,
            "target_revision": int(observation.opening.timestamp()), "order_purpose": "SIGNAL",
            "position_direction": "long", "risk_reducing": side == "SELL",
            "expected_alpha_bps": self._numeric_parameter(spec, "expectedAlphaBps", 0),
            "expected_cost_bps": self._numeric_parameter(spec, "expectedCostBps", 5),
            "runtime_evaluation_key": leg["evaluationKey"], "confirmed_bar_end": boundary["closedBarEnd"],
            "execution_timing": "next-open-boundary", "decision_price_role": "SOURCE_SLIPPAGE_ADJUSTED_EXACT_OPEN",
            "native_open_boundary": boundary, "native_quantity_model": model, "native_quantity_status": sized["status"],
            "native_preflight": sized["preflightBinding"], "native_account_fingerprint": leg["accountFingerprint"],
            "native_deployment_scope_hash": leg["capitalScopeHash"], "shared_cash_rebalance": marker,
            "shared_cash_round_id": leg["roundId"], "shared_cash_intent_key": leg["intentKey"],
        }
        intent = OrderIntent(
            strategy_id=spec.strategy_id, asset=state.asset_from_symbol(spec.symbol, broker_id=spec.broker_id, provider=spec.provider),
            symbol=spec.symbol, side=side, quantity=sized["quantityForSubmission"],
            reference_price=float(model["fillPrice"]), mode=self.mode, reason="shared-cash-" + leg["reason"],
            metadata=metadata,
        )
        intent = self._with_observed_position(intent, held, native_equity=context["deploymentEquity"])
        validate_native_ticket(intent)
        allowed, reason = state.runtime_market_integrity_dispatch_allowed(intent)
        if not allowed:
            raise ValueError(reason)
        return intent

    def _publish_shared_cash_observation(self, monitor, previous):
        driver = self._native_shared_cash_driver
        observation = monitor.latest_observation
        if driver is not None and observation is not None and observation is not previous:
            epoch = dispatch_authority_epoch()
            self._dispatcher().after_checkpoint(lambda: driver.offer(observation, epoch))

    def _observe_shared_cash_cycle(self, cycle, specs):
        monitor = self._native_shared_cash_monitor
        if self.mode == "MONITOR":
            result = self._handle_portfolio_cycle_locked(cycle, specs)
        else:
            active = monitor is not None and self._native_shared_cash_driver is not None
            result = {"mode": self.mode, "profileId": self.profile_id, "results": [
                self._portfolio_result(decision, action="WAITING_SHARED_CASH" if active else "BLOCKED",
                                       ok=active, reason="공유 현금 재조정의 동기화된 시가와 체결을 확인합니다." if active
                                       else self._native_shared_cash_issue or "공유 현금 주문 경로가 준비되지 않았습니다.")
                for decision in cycle.decisions
            ]}
        if monitor is None:
            return result
        previous = monitor.latest_observation
        now = datetime.now(timezone.utc)
        for row, decision in zip(result["results"], cycle.decisions):
            try:
                instance = decision.strategy_instance_id
                spec = monitor.members.get(instance)
                blocker = self._decision_context_blocker(decision, spec)
                if blocker:
                    raise ValueError(blocker)
                if spec is None or len(self.supervisor.engine.histories.get(instance, ())) < required_warmup_bars(spec):
                    raise ValueError("공유 현금 감시에 전략 준비용 확정봉이 더 필요합니다.")
                row["sharedCashRebalance"] = monitor.stage(decision, now=now)
            except (KeyError, TypeError, ValueError) as error:
                row["sharedCashRebalance"] = "UNVERIFIED_CLOSE"
                row["sharedCashReason"] = str(error)
        self._publish_shared_cash_observation(monitor, previous)
        return result

    def _stage_native_cycle(self, cycle, specs):
        from . import state
        results = []
        counts = [str(d.strategy_instance_id) for d in cycle.decisions]
        for decision in cycle.decisions:
            spec = next((s for s in specs if s.strategy_instance_id == decision.strategy_instance_id), None)
            blocker = self._decision_context_blocker(decision, spec)
            if counts.count(str(decision.strategy_instance_id)) != 1:
                blocker = "NATIVE_CYCLE_DUPLICATE_INSTANCE"
            if blocker:
                results.append({"strategyId": decision.strategy_id, "action": "BLOCKED", "ok": False, "reason": blocker})
            elif decision.signal == "HOLD":
                results.append({"strategyId": decision.strategy_id, "action": "MONITOR", "ok": True})
            else:
                try:
                    row = self._boundary_queue().stage(decision, spec, self.deployment_id)
                except (ValueError, OSError, sqlite3.Error) as error:
                    row = {"action": "BLOCKED", "ok": False, "reason": str(error)}
                results.append({"strategyId": decision.strategy_id, **row})
        return {"mode": self.mode, "profileId": self.profile_id, "results": results}

    def _native_owned_position(self, spec):
        from . import state
        contexts = state.STATE.get("native_spot_quantity_contexts") or {}
        context = contexts.get(spec.strategy_instance_id) or {}
        if callable(self.native_context_provider):
            context = self.native_context_provider(spec, "POSITION", None, tuple(self.supervisor.engine.specs), self._native_boundary_receipt)
        if context.get("equityScope") != "OWNED_DEPLOYMENT_ONLY":
            return 0.0  # live_quantity will block the missing exact owned scope
        return float(Decimal(str((context.get("ownedPositions") or {}).get(spec.strategy_instance_id, 0))))

    @staticmethod
    def _native_equity_mark_key(spec):
        from trading_runtime.stock_session_profile import profile_for_spec, profile_hash

        profile = profile_for_spec(spec)
        return spec.instrument_id, spec.symbol, spec.timeframe, profile_hash(profile)

    def _native_equity_mark(self, spec):
        """Use fresh observed WS prints; REST/warmup histories cannot attest a mark."""
        from trading_runtime.realtime_feeds import KisWebSocketClosedBarFeed, CompositeClosedBarFeed
        from trading_runtime.stock_session_profile import bar_matches_profile
        from .native_spot_quantity import decimal_value

        current = datetime.now(timezone.utc)
        candidates = []
        cached = self._native_kis_marks.get(self._native_equity_mark_key(spec))
        if cached is not None:
            observed = datetime.fromisoformat(cached["observedAt"].replace("Z", "+00:00"))
            started = datetime.fromisoformat(cached["providerWindowStart"].replace("Z", "+00:00"))
            if 0 <= (current - observed).total_seconds() <= 15 and 0 <= (current - started).total_seconds() <= 15:
                candidates.append(cached)
        pending = list(getattr(self.supervisor, "feeds", ())) if self.supervisor is not None else []
        while pending:
            feed = pending.pop()
            if isinstance(feed, CompositeClosedBarFeed):
                pending.extend(feed.feeds)
                continue
            if not isinstance(feed, KisWebSocketClosedBarFeed) or feed.demo or not feed._websocket_owner_active or feed._connected_at <= 0:
                continue
            for bar in tuple(feed._active.values()):
                if (bar.provider != "kis" or bar.source_provider != "kis" or bar.symbol != spec.symbol
                    or bar.instrument_id != spec.instrument_id or bar.timeframe != spec.timeframe
                    or bar.evidence_class or bar.event_count <= 0 or not bar.source_sequence.startswith("kis:")):
                    continue
                if not bar_matches_profile(spec,bar):continue
                observed = datetime.fromisoformat(bar.received_time.replace("Z", "+00:00"))
                started = datetime.fromisoformat(bar.start_time.replace("Z", "+00:00"))
                # A recent receipt of an old provider bucket is not a fresh print.
                if not (0 <= (current - observed).total_seconds() <= 15 and 0 <= (current - started).total_seconds() <= 15):
                    continue
                candidates.append({"provider": "kis", "symbol": spec.symbol,
                                   "attestation": "KIS_WEBSOCKET", "observedAt": bar.received_time,
                                   "providerWindowStart": bar.start_time,
                                   "price": str(decimal_value(bar.close, "fresh WS mark", positive=True))})
        if not candidates:
            raise ValueError("KIS_V2_OTHER_HELD_MEMBER_FRESH_MARK_REQUIRED")
        return max(candidates, key=lambda row: datetime.fromisoformat(row["observedAt"].replace("Z", "+00:00")))

    def _handle_native_open_boundary(self, boundary):
        from types import SimpleNamespace
        from trading_runtime.stock_session_profile import bar_matches_profile

        if (self.supervisor is not None and boundary.provider == boundary.source_provider == "kis"
            and boundary.attestation == "KIS_WEBSOCKET" and boundary.promotion_eligible and not boundary.recovery_only):
            mark = {"provider": "kis", "symbol": boundary.symbol, "attestation": "KIS_WEBSOCKET",
                    "observedAt": boundary.observed_time, "providerWindowStart": boundary.start_time, "price": str(boundary.open),
                    "sessionProfileHash": boundary.session_profile_hash, "session": boundary.session,
                    "sourceVenue": boundary.source_venue}
            for spec in self.supervisor.engine.specs:
                if (spec.instrument_id != boundary.instrument_id or spec.symbol != boundary.symbol
                    or spec.timeframe != boundary.timeframe or spec.broker_id != "kis"
                    or not bar_matches_profile(spec, boundary)):
                    continue
                key = self._native_equity_mark_key(spec)
                previous = self._native_kis_marks.get(key)
                if previous is None or datetime.fromisoformat(mark["observedAt"].replace("Z", "+00:00")) >= datetime.fromisoformat(previous["observedAt"].replace("Z", "+00:00")):
                    self._native_kis_marks[key] = mark
        if self.supervisor is None:
            return {"ok": True, "action": "MONITOR", "orderAuthorityGranted": False}
        specs = tuple(self.supervisor.engine.specs)
        if is_shared_cash_portfolio(specs):
            with self._dispatcher():
                monitor = self._native_shared_cash_monitor
                if monitor is None or (self.mode != "MONITOR" and self._native_shared_cash_driver is None):
                    return {"ok": True, "action": "SHARED_CASH_DISPATCH_BLOCKED", "orderAuthorityGranted": False}
                previous = monitor.latest_observation
                try:
                    observed = monitor.observe(boundary, now=datetime.now(timezone.utc))
                except (KeyError, TypeError, ValueError) as error:
                    observed = {"status": "UNVERIFIED_OPEN", "reason": str(error), "orderAuthorityGranted": False}
                self._publish_shared_cash_observation(monitor, previous)
                return {"ok": True, "action": "SHARED_CASH_OBSERVATION", "sharedCashRebalance": observed,
                        "orderAuthorityGranted": False}
        if self.mode == "MONITOR":
            return {"ok": True, "action": "MONITOR", "orderAuthorityGranted": False}
        if not self._native_specs(specs):
            return {"ok": True, "action": "LEGACY_BOUNDARY_NOT_CONSUMED"}
        def prepare(payload, spec, exact):
            # Preserve the closed signal identity/end. Only the sizing reference
            # becomes the separately attested opening price.
            self._native_boundary_receipt = {**exact.to_dict(), "closedBarHash": stable_sha256(payload["closedBar"]), "evaluationKey": payload["evaluationKey"], "sourceArtifactHash": spec.artifact_hash}
            decision = SimpleNamespace(strategy_id=spec.strategy_id, strategy_instance_id=spec.strategy_instance_id, signal=payload["signal"], reason=payload["reason"], evaluation_key=payload["evaluationKey"], bar=SimpleNamespace(end_time=payload["closedBarEnd"], close=exact.open))
            try:
                result = self._handle_cycle_locked(SimpleNamespace(decisions=(decision,)))
                rows = result.get("results") or []
                return rows[0] if len(rows) == 1 else {"ok": False, "reason": "NATIVE_BOUNDARY_PREPARE_NO_RESULT"}
            finally:
                self._native_boundary_receipt = None
        from trading_runtime.artifact_governance import stable_sha256
        with self._dispatcher():
            return self._boundary_queue().release(boundary, specs, self.deployment_id, prepare)

    def _native_quantity_result(self, spec: Any, side: str, price: float, current_position_quantity: float, specs: tuple[Any, ...]) -> dict[str, Any]:
        from . import state
        from .native_spot_quantity import decimal_value, live_quantity
        quantity_consumer = live_quantity
        if self._native_equity_specs((spec,)):
            from .kis_equity_execution import live_equity_quantity
            quantity_consumer = live_equity_quantity
        contexts = state.STATE.get("native_spot_quantity_contexts") or {}
        context = contexts.get(spec.strategy_instance_id) if isinstance(contexts, dict) else None
        if callable(self.native_context_provider):
            context = self.native_context_provider(spec, side, price, specs, self._native_boundary_receipt)
        if isinstance(context, dict) and "nativeMarketObservation" not in context and not self._native_equity_specs((spec,)):
            context = dict(context)
            probe = OrderIntent(strategy_id=spec.strategy_id, asset=state.asset_from_symbol(spec.symbol, broker_id=spec.broker_id, provider=spec.provider), symbol=spec.symbol, side=side, quantity=1, reference_price=float(price), mode=self.mode, reason="native quantity preflight scope only", metadata={"broker_id": spec.broker_id, "quote_currency": context.get("quoteCurrency")})
            account = state.account_risk_for_intent(probe)
            context.update(accountKnown=account.get("known") is True, accountFresh=account.get("fresh") is True, availableCash=account.get("available_cash"))
        try:
            if spec.artifact.get("standalone") is True:
                allocation = 1
            else:
                with localcontext() as precision:
                    precision.prec = 2048
                    weights = [decimal_value(item.target_weight, "canonical target weight", positive=True) for item in specs]
                    total_weight = sum(weights)
                    target_weight = decimal_value(spec.target_weight, "canonical target weight", positive=True)
                # A recurring ratio (three equal sleeves => 1/3) must not
                # become a 2048-digit input to the bounded decimal consumer.
                # Sum exactly first; round only the positive ratio downward,
                # so a rounded denominator can never overallocate capital.
                with localcontext() as precision:
                    precision.prec = 128
                    precision.rounding = ROUND_DOWN
                    allocation = target_weight / total_weight
            result = quantity_consumer(spec, side=side, price=price, allocation_weight=allocation, identity={"deploymentId": self.deployment_id}, context=context, position_quantity=current_position_quantity)
            return result or {"status": "BLOCKED", "quantityForSubmission": None, "reasons": ["native quantity contract missing"]}
        except (ValueError, TypeError, KeyError, ArithmeticError) as error:
            return {"status": "BLOCKED", "quantityForSubmission": None, "reasons": [str(error)]}

    @staticmethod
    def _toss_market_metadata(spec):
        from .toss_adapter import strategy_market_metadata
        return strategy_market_metadata(spec)

    @staticmethod
    def _order_quantity(spec: Any, price: float) -> float:
        from .native_spot_quantity import sizing_from_artifact
        if LiveContinuousController._native_specs((spec,)):
            raise ValueError("native quantity requires exact owned deployment equity, current cash/rules and canonical allocation")
        if spec.broker_id == "toss":
            raise ValueError("TOSS_REVIEWED_EQUITY_QUANTITY_CONTRACT_REQUIRED")
        override = spec.parameters.get("liveOrderQuantity")
        if override not in (None, ""):
            try:
                return max(0.0, float(override))
            except (TypeError, ValueError):
                pass
        if spec.broker_id == "binance-futures":
            artifact = spec.artifact if isinstance(spec.artifact, dict) else {}
            execution_sizing = (
                artifact.get("executionSizing")
                if isinstance(artifact.get("executionSizing"), dict)
                else artifact.get("execution_sizing")
                if isinstance(artifact.get("execution_sizing"), dict)
                else {}
            )
            raw_fixed_quantity = (
                execution_sizing.get("paperOrderQuantity")
                or spec.parameters.get("paperOrderQuantity")
            )
            try:
                fixed_quantity = max(0.0, float(raw_fixed_quantity or 0.0))
            except (TypeError, ValueError):
                fixed_quantity = 0.0
            try:
                notional_cap = max(
                    0.0,
                    float(spec.parameters.get("liveOrderNotionalUsdt", 100.0)),
                )
            except (TypeError, ValueError):
                notional_cap = 100.0
            capped_quantity = notional_cap / max(price, 1e-12)
            return min(fixed_quantity, capped_quantity) if fixed_quantity > 0 else capped_quantity
        if spec.broker_id in {"binance", "binance-futures"}:
            try:
                notional = float(spec.parameters.get("liveOrderNotionalUsdt", 5.5))
            except (TypeError, ValueError):
                notional = 5.5
            return max(0.0, notional / max(price, 1e-12))
        if spec.broker_id == "upbit":
            return max(0.0, 5000.0 / max(price, 1e-12))
        return 1.0

    @staticmethod
    def _numeric_parameter(spec: Any, key: str, default: float) -> float:
        try:
            return float(spec.parameters.get(key, default))
        except (TypeError, ValueError):
            return float(default)

    @staticmethod
    def _order_type_for_broker(
        broker_id: str,
        side: str = "BUY",
        symbol: str = "",
        *,
        functional_test: bool = False,
    ) -> str:
        normalized = str(broker_id or "").strip().lower()
        normalized_side = str(side or "BUY").strip().upper()
        if normalized in {"binance", "binance-futures"}:
            return "MARKET"
        if normalized == "kis":
            text = str(symbol or "").strip().upper()
            local_code = text.removesuffix(".KS").removesuffix(".KQ")
            if functional_test:
                # SMALL_LIVE's safety profile forbids market orders. The
                # confirmed bar price remains a priced KIS limit order and is
                # rechecked against the exact permit immediately before POST.
                return "00"
            # Domestic cash equities support ordinary market orders as
            # ORD_DVSN=01 / ORD_UNPR=0.  Overseas KIS remains a priced limit
            # route and is separately blocked unless a fresh quote lifecycle
            # is attested.
            return "01" if local_code.isdigit() and len(local_code) == 6 else "00"
        if normalized == "upbit":
            # Upbit native market buy spends quote notional (`price`), while
            # native market sell submits base quantity (`market`).
            return "price" if normalized_side == "BUY" else "market"
        return "LIMIT"


class LiveContinuousRuntimeManager:
    """Independent account/deployment owners; profiles are UI aggregates only."""

    def __init__(self, root: Path, *, scope_resolver=None, controller_factory=None, account_feed_coordinator=None, account_writer_lease_root: Path | None = None) -> None:
        from .runtime_scope import load_scopes

        self.root = Path(root)
        self._lock = threading.RLock()
        self._control_lock = threading.RLock()
        self._scope_resolver = scope_resolver
        self._account_feed_coordinator = account_feed_coordinator
        self._account_writer_lease_root = account_writer_lease_root
        self._controller_factory = controller_factory or LiveContinuousController
        self.controllers = {key: self._controller_factory(self.root) for key in ("stock", "crypto")}
        for key, controller in self.controllers.items():
            controller.profile_id = key
        self.runtimes = {}
        self.runtime_scopes = {}
        self._writer_leases = {}
        self._cleanup_writer_pins = set()
        self._native_start_inflight = {}
        self._scope_loading_error = ""
        try:
            for scope in load_scopes(self.root):
                self._register_scope(scope)
        except (OSError, ValueError, TypeError) as error:
            self._scope_loading_error = "runtime-scope-history-unavailable:" + type(error).__name__

    def _register_scope(self, scope):
        current = self.runtime_scopes.get(scope.runtime_id)
        if current is not None:
            if current != scope:
                raise ValueError("runtime-scope-current-binding-changed")
            return self.runtimes[scope.runtime_id]
        controller = self._controller_factory(self.root)
        controller.bind_runtime_scope(scope)
        self.runtime_scopes[scope.runtime_id] = scope
        self.runtimes[scope.runtime_id] = controller
        return controller

    def resolve_scope(self, profile_id: str, mode: str, portfolio_id: str = "", strategy_id: str = "", deployment_id: str = "", execution_purpose: str = "", functional_test_context=None):
        from .runtime_scope import scope_from_mapping

        if profile_id not in {"stock", "crypto"}:
            raise ValueError("runtime-profile-unknown")
        if str(mode).upper() not in {"MONITOR", "SMALL_LIVE", "FULL_LIVE"}:
            raise ValueError("runtime-mode-unknown")
        resolver = self._scope_resolver
        if resolver is None:
            from . import state
            resolver = getattr(state, "resolve_continuous_runtime_scope", None)
        if not callable(resolver):
            if str(mode).upper() == "MONITOR" and not deployment_id:
                return None
            raise ValueError("trusted-runtime-scope-resolver-unavailable")
        value = resolver(profile_id=profile_id, mode=str(mode).upper(), portfolio_id=portfolio_id,
                         strategy_id=strategy_id, deployment_id=deployment_id,
                         execution_purpose=execution_purpose,
                         functional_test_context=functional_test_context)
        if value is None:
            if str(mode).upper() == "MONITOR" and not deployment_id:
                return None
            raise ValueError("exact-runtime-deployment-account-scope-required")
        scope = scope_from_mapping(value)
        if scope.profile_id != profile_id or (deployment_id and scope.deployment_id != deployment_id):
            raise ValueError("resolved-runtime-scope-request-mismatch")
        return scope

    def runtime_for(self, runtime_id: str = "", *, deployment_id: str = "", profile_id: str = ""):
        with self._lock:
            matches = [controller for key, controller in self.runtimes.items()
                       if (not runtime_id or key == runtime_id)
                       and (not deployment_id or self.runtime_scopes[key].deployment_id == deployment_id)
                       and (not profile_id or self.runtime_scopes[key].profile_id == profile_id)]
            return matches[0] if (runtime_id or deployment_id or profile_id) and len(matches) == 1 else None

    @staticmethod
    def _running(controller):
        return controller.supervisor is not None and bool(controller.supervisor.running)

    def _account_start_blocker(self, scope, mode, *, check_native_history=True):
        if any(self.runtime_scopes[key].account_key == scope.account_key
                for key in self._native_start_inflight if key in self.runtime_scopes):
            return 'runtime-account-native-start-read-inflight'
        if any(self.runtime_scopes[key].account_key == scope.account_key
                for key in self._cleanup_writer_pins if key in self.runtime_scopes):
            return "runtime-account-owned-stop-cleanup-reconciliation-required"
        if self._running(self.controllers[scope.profile_id]):
            return "unbound-profile-monitor-must-stop-before-account-runtime"
        for key, other in self.runtime_scopes.items():
            if other.account_key != scope.account_key or key == scope.runtime_id:
                continue
            controller = self.runtimes[key]
            if (getattr(controller,'_prepared_native_context',None) is not None
                    and controller.supervisor is not None and controller.supervisor.phase=='PREPARED'):
                return 'runtime-account-native-prepared-start-pending'
            if self._running(controller):
                separate_kis_currency = (
                    scope.broker_id == other.broker_id == "kis"
                    and scope.capital_currency in {"KRW", "USD"}
                    and other.capital_currency in {"KRW", "USD"}
                    and scope.capital_currency != other.capital_currency
                )
                if not separate_kis_currency:
                    return "runtime-account-already-running-another-deployment"
                coordinator = self._account_feed_coordinator
                if coordinator is None or coordinator.can_share(scope, other) is not True:
                    return "kis-account-shared-market-feed-owner-unavailable"
            if mode != "MONITOR":
                if controller._dispatch_status().get("reconciliationRequired") is not False:
                    return "runtime-account-prior-dispatch-reconciliation-required"
                native = controller._native_runtime
                if native is not None and check_native_history:
                    native.sync_owned_fills(native.scope())
        if mode != "MONITOR" and self.controllers[scope.profile_id]._dispatch_status().get("reconciliationRequired") is not False:
            return "legacy-profile-dispatch-reconciliation-required"
        return ""

    def start(self, profile_id: str, mode: str, portfolio_id: str = "", strategy_id: str = "", deployment_id: str = "", execution_purpose: str = "", functional_test_context=None, *, prepared_native_context=None) -> dict[str, Any]:
        from .runtime_scope import AccountWriterLease, save_scope

        if prepared_native_context is not None:
            return self._start_prepared_native(profile_id,mode,portfolio_id,strategy_id,deployment_id,
                execution_purpose,functional_test_context,prepared_native_context)
        normalized_mode = str(mode).upper()
        with self._control_lock, self._lock:
            if self._scope_loading_error:
                return {"ok": False, "reason": self._scope_loading_error}
            try:
                scope = self.resolve_scope(profile_id, normalized_mode, portfolio_id, strategy_id, deployment_id, execution_purpose, functional_test_context)
                if scope is None:
                    if any(self._running(c) for key, c in self.runtimes.items() if self.runtime_scopes[key].profile_id == profile_id):
                        raise ValueError("account-runtime-must-stop-before-unbound-profile-monitor")
                    return self.controllers[profile_id].start(profile_id, normalized_mode, portfolio_id, strategy_id, deployment_id, execution_purpose, functional_test_context,
                        **({'prepared_native_context':prepared_native_context} if prepared_native_context is not None else {}))
                blocker = self._account_start_blocker(scope, normalized_mode)
                if blocker:
                    raise ValueError(blocker)
                save_scope(self.root, scope)
                controller = self._register_scope(scope)
                lease = self._writer_leases.get(scope.runtime_id)
                newly_acquired = False
                if normalized_mode != "MONITOR" and lease is None:
                    lease = next((held for key, held in self._writer_leases.items()
                                  if self.runtime_scopes[key].account_key == scope.account_key), None)
                    if lease is None:
                        lease = AccountWriterLease(self.root, scope, lease_root=self._account_writer_lease_root)
                        lease.acquire()
                    self._writer_leases[scope.runtime_id] = lease
                    newly_acquired = True
                try:
                    result = controller.start(profile_id, normalized_mode, portfolio_id, strategy_id, scope.deployment_id, execution_purpose, functional_test_context,
                        **({'prepared_native_context':prepared_native_context} if prepared_native_context is not None else {}))
                except Exception:
                    if newly_acquired and not self._running(controller):
                        self._drop_writer_reference(scope.runtime_id)
                    raise
                if result.get("ok") is not True and newly_acquired and not self._running(controller):
                    self._drop_writer_reference(scope.runtime_id)
                return {**result, "runtimeId": scope.runtime_id, "runtimeScopeId": scope.runtime_id, "scope": scope.to_dict()}
            except (OSError, ValueError, TypeError, RuntimeError) as error:
                return {"ok": False, "reason": str(error), "runtimeStarted": False, "brokerSubmissionPerformed": False}

    def _start_prepared_native(self, profile_id, mode, portfolio_id, strategy_id, deployment_id,
            execution_purpose, functional_test_context, prepared):
        """Reserve the exact writer, release all manager locks for private RO."""
        from .runtime_scope import AccountWriterLease,save_scope
        scope=controller=lease=None
        newly_acquired=False
        result={'ok':False,'runtimeStarted':False,'brokerSubmissionPerformed':False}
        try:
            with self._control_lock,self._lock:
                if self._scope_loading_error:
                    raise ValueError(self._scope_loading_error)
                scope=self.resolve_scope(profile_id,str(mode).upper(),portfolio_id,strategy_id,deployment_id,
                    execution_purpose,functional_test_context)
                if scope is None or scope.broker_id!='kis' or scope.capital_currency!='KRW':
                    raise ValueError('live-native-exact-kis-krw-runtime-required')
                prepared.assert_current()
                blocker=self._account_start_blocker(scope,str(mode).upper(),check_native_history=False)
                if blocker:
                    raise ValueError(blocker)
                save_scope(self.root,scope)
                controller=self._register_scope(scope)
                lease=self._writer_leases.get(scope.runtime_id)
                if lease is None:
                    lease=next((held for key,held in self._writer_leases.items()
                        if self.runtime_scopes[key].account_key==scope.account_key),None)
                    if lease is None:
                        lease=AccountWriterLease(self.root,scope,lease_root=self._account_writer_lease_root)
                        lease.acquire()
                    self._writer_leases[scope.runtime_id]=lease
                    newly_acquired=True
                self._native_start_inflight[scope.runtime_id]=prepared
                prior_histories=tuple((key,self.runtimes[key]._native_runtime) for key,other in self.runtime_scopes.items()
                    if key!=scope.runtime_id and other.account_key==scope.account_key
                    and self.runtimes[key]._native_runtime is not None)
            # No shared manager/control/controller/engine/authority lock is
            # held while a prior terminal history or this start reads brokers.
            for _key,native in prior_histories:
                prepared.assert_current()
                native.sync_owned_fills(native.scope())
            result=controller.start(profile_id,str(mode).upper(),portfolio_id,strategy_id,scope.deployment_id,
                execution_purpose,functional_test_context,prepared_native_context=prepared)
        except (OSError,ValueError,TypeError,RuntimeError) as error:
            result={'ok':False,'reason':str(error),'runtimeStarted':False,'brokerSubmissionPerformed':False}
        finally:
            if scope is not None:
                with self._control_lock,self._lock:
                    captured=self._native_start_inflight.get(scope.runtime_id)
                    if captured is prepared:
                        try:
                            if (self.runtimes.get(scope.runtime_id) is not controller
                                    or self.runtime_scopes.get(scope.runtime_id)!=scope
                                    or self._writer_leases.get(scope.runtime_id) is not lease or not lease.held):
                                raise ValueError('live-native-manager-private-read-cas-changed')
                            prepared.assert_current()
                        except (OSError,ValueError,TypeError,RuntimeError) as error:
                            result={'ok':False,'reason':str(error),'runtimeStarted':False,'brokerSubmissionPerformed':False}
                            prepared.revoke('MANAGER_START_CAS_FAILED')
                        self._native_start_inflight.pop(scope.runtime_id,None)
                        if (result.get('ok') is not True and newly_acquired and not self._running(controller)
                                and scope.runtime_id not in self._cleanup_writer_pins):
                            self._drop_writer_reference(scope.runtime_id)
        if scope is not None:
            result={**result,'runtimeId':scope.runtime_id,'runtimeScopeId':scope.runtime_id,'scope':scope.to_dict()}
        return result

    def activate_prepared_native_runtime(self, runtime_id, prepared_native_context):
        with self._control_lock:
            with self._lock:
                controller=self.runtimes.get(runtime_id)
                scope=self.runtime_scopes.get(runtime_id)
                lease=self._writer_leases.get(runtime_id)
                if controller is None or scope is None or lease is None or lease.held is not True:
                    raise ValueError('live-native-current-account-writer-required')
        return controller.activate_prepared_native_runtime(prepared_native_context)

    def reconcile_deferred_dispatches(self, dispatch_rows):
        with self._lock:
            results = {}
            for key, controller in {**self.controllers, **self.runtimes}.items():
                try:
                    results[key] = controller.reconcile_deferred_dispatches(dispatch_rows)
                except (OSError, sqlite3.Error, ValueError, RuntimeError) as error:
                    results[key] = {"reconciliationRequired": True, "reason": type(error).__name__}
            return {"reconciliationRequired": bool(self._scope_loading_error) or any(row.get("reconciliationRequired") for row in results.values()), "runtimes": {key: row for key, row in results.items() if key in self.runtimes}, "profiles": results}

    def validate_portfolio_execution_dispatch(self, intent):
        metadata = intent.metadata if isinstance(intent.metadata, dict) else {}
        payload = metadata.get("portfolio_execution")
        scope_id = str(payload.get("scopeId") or "").strip() if isinstance(payload, dict) else ""
        matches = [controller for controller in {**self.controllers, **self.runtimes}.values()
                   if scope_id and controller.portfolio_execution_scope_id == scope_id and controller.portfolio_ledger is not None]
        if len(matches) != 1:
            reason = "portfolio-pre-post-validation-blocked:" + ("scope-missing" if not scope_id else f"runtime-scope-match-count:{len(matches)}")
            return False, reason, {"schemaVersion": "live-portfolio-pre-post-validation-v1", "scopeId": scope_id, "allowed": False, "reason": reason}
        return matches[0].validate_portfolio_execution_dispatch(intent)

    def _drop_writer_reference(self, key):
        lease = self._writer_leases.pop(key, None)
        if lease is not None and not any(held is lease for held in self._writer_leases.values()):
            lease.release()

    def _release_stopped_lease(self, key, result):
        if key in self._native_start_inflight:
            result['writerLeaseRetained']=True
            result['nativeStartReadInFlight']=True
            return
        if key in self._cleanup_writer_pins:
            result["writerLeaseRetained"] = True
            return
        snapshot = result.get("runtime") or {}
        if result.get("ok") is True and snapshot.get("phase") == "STOPPED" and snapshot.get("running") is False:
            controller = self.runtimes.get(key)
            if controller is not None and controller._dispatch_status().get("reconciliationRequired") is not False:
                result["writerLeaseRetained"] = True
                return
            self._drop_writer_reference(key)

    def retain_cleanup_writer(self, runtime_id):
        with self._lock:
            lease = self._writer_leases.get(runtime_id)
            if runtime_id not in self.runtime_scopes or lease is None or lease.held is not True:
                raise ValueError("cleanup-current-account-writer-lease-required")
            self._cleanup_writer_pins.add(runtime_id)

    def complete_cleanup_writer(self, runtime_id):
        with self._lock:
            controller = self.runtimes.get(runtime_id)
            if controller is None or self._running(controller):
                raise ValueError("cleanup-worker-must-be-stopped-before-releasing-writer")
            self._cleanup_writer_pins.discard(runtime_id)
            # Exact broker terminal reconciliation, rather than the journal's
            # pending ACK, was independently proved by the state-owned caller.
            self._drop_writer_reference(runtime_id)

    def stop(self, profile_id: str = "", *, runtime_id: str = "", deployment_id: str = ""):
        # Worker completion may snapshot the manager. Do not hold _lock while
        # joining a worker; only the independent control lock serializes owners.
        with self._control_lock:
            with self._lock:
                if profile_id and profile_id not in {"stock", "crypto"}:
                    return {"ok": False, "reason": "runtime-profile-unknown"}
                exact = bool(runtime_id or deployment_id)
                targets = [(key, controller) for key, controller in self.runtimes.items()
                           if (not runtime_id or key == runtime_id)
                           and (not deployment_id or self.runtime_scopes[key].deployment_id == deployment_id)
                           and (not profile_id or self.runtime_scopes[key].profile_id == profile_id)]
                if exact and len(targets) != 1:
                    return {"ok": False, "reason": "exact-runtime-stop-target-unavailable-or-ambiguous", "runtimeStopped": False}
                if not exact:
                    if profile_id and len(targets) > 1:
                        return {"ok": False, "reason": "runtime-profile-stop-ambiguous-select-runtime", "runtimeStopped": False}
                    targets.extend((key, c) for key, c in self.controllers.items() if not profile_id or key == profile_id)
            results = {}
            for key, controller in targets:
                try:
                    results[key] = controller.stop()
                except Exception as error:
                    results[key] = {"ok": False, "reason": type(error).__name__}
                with self._lock:
                    self._release_stopped_lease(key, results[key])
            if exact:
                key = targets[0][0]
                return {**results[key], "runtimeId": key, "runtimeScopeId": key}
            if profile_id and not any(key in self.runtimes for key in results):
                return results[profile_id]
            failed = [key for key, row in results.items() if row.get("ok") is not True]
            return {"ok": not failed, "reason": "all selected continuous runtimes stopped" if not failed else "continuous runtime stop failed: " + ", ".join(failed), "results": results, "runtime": self.snapshot()}

    def transition_running(self, mode):
        normalized = str(mode).upper()
        if normalized not in {"MONITOR", "SMALL_LIVE", "FULL_LIVE"}:
            return {"ok": False, "reason": "runtime-mode-unknown"}
        with self._control_lock:
            with self._lock:
                running = [(key, c) for key, c in {**self.controllers, **self.runtimes}.items() if self._running(c)]
            previous = {key: c.mode for key, c in running}
            results, transitioned = {}, []
            for key, controller in running:
                profile = self.runtime_scopes[key].profile_id if key in self.runtime_scopes else key
                args = (profile, normalized, controller.portfolio_id, controller.requested_strategy_id, controller.deployment_id, controller.execution_purpose, controller.functional_test_context)
                try:
                    result = controller.start(*args) if normalized == "MONITOR" else self.start(*args)
                except Exception as error:
                    result = {"ok": False, "reason": type(error).__name__}
                result = {**result, "profileId": profile, "runtimeId": key}
                results[key] = result
                if result.get("ok"):
                    transitioned.append((key, controller))
                    continue
                if normalized == "MONITOR":
                    # Safety tightening never restores another runtime to LIVE.
                    try:
                        results[key]["stopFallback"] = controller.stop()
                        self._release_stopped_lease(key, results[key]["stopFallback"])
                    except Exception as error:
                        results[key]["stopFallback"] = {"ok": False, "reason": type(error).__name__}
                    continue
                rank = {"MONITOR": 0, "SMALL_LIVE": 1, "FULL_LIVE": 2}
                for rollback_key, rollback in reversed(transitioned):
                    # Roll back upgrades only; never undo a safety reduction.
                    if rank[previous[rollback_key]] >= rank[normalized]:
                        continue
                    rollback_profile = self.runtime_scopes[rollback_key].profile_id if rollback_key in self.runtime_scopes else rollback_key
                    try:
                        restored = rollback.start(rollback_profile, previous[rollback_key], rollback.portfolio_id, rollback.requested_strategy_id, rollback.deployment_id, rollback.execution_purpose, rollback.functional_test_context)
                    except Exception as error:
                        restored = {"ok": False, "reason": type(error).__name__}
                    results[rollback_key]["rollback"] = restored
                break
            failed = [key for key, row in results.items() if row.get("ok") is not True]
            profile_results = {profile: {key: row for key, row in results.items() if row.get("profileId") == profile} for profile in ("stock", "crypto")}
            return {"ok": not failed, "reason": "running continuous runtimes transitioned" if not failed else str(results[failed[0]].get("reason") or "runtime mode transition failed"), "results": results, "profileResults": profile_results, "runtime": self.snapshot()}

    def snapshot(self):
        with self._lock:
            runtimes = {key: {**controller.snapshot(), **self.runtime_scopes[key].to_dict()} for key, controller in self.runtimes.items()}
            profiles = {}
            for profile in ("stock", "crypto"):
                members = {key: row for key, row in runtimes.items() if self.runtime_scopes[key].profile_id == profile}
                active = {key: row for key, row in members.items() if row.get("running")}
                candidates = active or members
                legacy = self.controllers[profile].snapshot()
                if len(candidates) == 1:
                    projected = dict(next(iter(candidates.values())))
                elif not candidates:
                    projected = dict(legacy)
                else:
                    projected = {"profileId": profile, "running": bool(active), "phase": "RUNNING" if active else "STOPPED", "mode": "MIXED", "ambiguous": True}
                statuses = [row.get("dispatch") or {} for row in members.values()] + [legacy.get("dispatch") or {}]
                projected.update(runtimeIds=list(members), activeRuntimeIds=list(active), runtimeCount=len(members), ambiguous=len(candidates) > 1,
                                 dispatch={"reconciliationRequired": bool(self._scope_loading_error) or any(row.get("reconciliationRequired") is not False for row in statuses), "restartReplayEnabled": False})
                profiles[profile] = projected
            running_profiles = [key for key, value in profiles.items() if value.get("running")]
            return {"schemaVersion": "account-scoped-continuous-runtime-v2", "running": bool(running_profiles), "runningProfiles": running_profiles, "runningRuntimeIds": [key for key, row in runtimes.items() if row.get("running")], "runtimes": runtimes, "profiles": profiles, "scopeHistoryError": self._scope_loading_error}


def validate_portfolio_execution_dispatch(
    intent: OrderIntent,
) -> tuple[bool, str, dict[str, Any]]:
    """Validate a multi-sleeve KIS plan at the final broker POST edge.

    The state layer imports this function lazily so the callback can reuse the
    active runtime/ledger without introducing an import cycle during startup.
    """

    from . import state

    return state.LIVE_CONTINUOUS_CONTROLLER.validate_portfolio_execution_dispatch(
        intent
    )
