from __future__ import annotations

from .futures_leverage_limits import MAX_SAFE_LEVERAGE_INTEGER, leverage_integer

import hashlib
import json
import math
import os
import re
import secrets
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Literal, Mapping
from zoneinfo import ZoneInfo

from trading_runtime import compare_futures_policy_to_broker
from trading_runtime.order_coordination import CoordinationError

from .live_adapters import (
    BINANCE_FUTURES_TEST_ORDER_ENDPOINT,
    KIS_DOMESTIC_CANCEL_ENDPOINT,
    KIS_DOMESTIC_ORDER_ENDPOINT,
    KIS_LIVE_BASE_URL,
    build_binance_account_request,
    build_binance_cancel_order_request,
    build_binance_futures_account_request,
    build_binance_futures_account_config_request,
    build_binance_futures_cancel_order_request,
    build_binance_futures_commission_rate_request,
    build_binance_futures_leverage_bracket_request,
    build_binance_futures_leverage_change_request,
    build_binance_futures_margin_type_change_request,
    build_binance_futures_open_orders_request,
    build_binance_futures_order_status_request,
    build_binance_futures_order_request,
    build_binance_futures_position_mode_request,
    build_binance_futures_premium_index_request,
    build_binance_futures_positions_request,
    build_binance_futures_symbol_config_request,
    build_binance_spot_order_request,
    build_kis_cancel_order_request,
    build_kis_domestic_balance_request,
    build_kis_domestic_execution_request,
    build_kis_live_order_request,
    build_kis_overseas_balance_request,
    build_kis_overseas_working_orders_request,
    build_kis_us_live_quote_request,
    build_upbit_accounts_request,
    build_upbit_cancel_order_request,
    build_upbit_order_chance_request,
    build_upbit_order_detail_request,
    build_upbit_order_request,
    issue_kis_access_token,
    http_json,
    kis_prepared_payload_hash,
    normalize_binance_futures_intent,
    normalize_binance_spot_intent,
    refresh_binance_time_offset,
    send_prepared_request,
)
from .binance_order_authority import (
    BinanceOrderAuthorityError,
    ordinary_binance_final_mutation_boundary,
)
from .upbit_order_authority import (
    UpbitOrderAuthorityError,
    ordinary_upbit_final_mutation_boundary,
)
from .portfolio_management import PRIVATE_BINDING_KEY, PRIVATE_KIS_WALLET_KEY, binance_account_observation
from .settled_cash_dispatch import OFFICIAL_CASH_PROOF
from .kis_order_authority import (
    KisOrderAuthorityError,
    kill_ordinary_kis_cancel_boundary,
    kis_authenticated_mutation_preflight,
    kis_order_authority_binding,
    kis_read_diagnostic_boundary,
    ordinary_kis_final_mutation_boundary,
    has_scoped_kis_dispatch_context,
    scoped_kis_authenticated_mutation_preflight,
    scoped_kis_final_mutation_boundary,
)

BrokerStatus = Literal["connected", "missing_credentials", "adapter_required", "disabled"]
CheckStatus = Literal["pass", "warn", "fail"]


def build_kis_mutation_authority_intent(
    prepared: Any,
    *,
    operation: str,
    claim_id: str,
    owned_order_key: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Seal the exact domestic KIS body against the current state owner."""

    binding = kis_order_authority_binding()
    from .kis_domestic_functional_get_client import (
        _credential_configuration_hash,
        kis_domestic_functional_account_fingerprint,
    )

    body = prepared.body if isinstance(prepared.body, dict) else {}
    cano = str(body.get("CANO") or "").strip()
    product = str(body.get("ACNT_PRDT_CD") or "").strip()
    account = kis_domestic_functional_account_fingerprint(cano, product)
    base_url = str(prepared.url or "").removesuffix(str(prepared.endpoint or ""))
    configured_base_url = (
        os.getenv("KIS_BASE_URL", "").strip()
        or "https://openapi.koreainvestment.com:9443"
    ).rstrip("/")
    app_key = os.getenv("KIS_APP_KEY", "").strip()
    app_secret = os.getenv("KIS_APP_SECRET", "").strip()
    if (
        base_url != configured_base_url
        or configured_base_url
        != "https://openapi.koreainvestment.com:9443"
        or not app_key
        or not app_secret
        or str(prepared.headers.get("appkey") or "") != app_key
        or str(prepared.headers.get("appsecret") or "") != app_secret
        or not str(prepared.headers.get("authorization") or "").startswith(
            "Bearer "
        )
    ):
        raise KisOrderAuthorityError(
            "KIS prepared credential/origin binding is invalid"
        )
    credential = _credential_configuration_hash(
        app_key=app_key,
        app_secret=app_secret,
        account_fingerprint=account,
    )
    if (
        not secrets.compare_digest(account, str(binding["accountFingerprint"]))
        or not secrets.compare_digest(
            credential, str(binding["credentialConfigurationHash"])
        )
    ):
        raise KisOrderAuthorityError(
            "KIS prepared account/credential differs from durable authority"
        )
    owned = dict(owned_order_key or {})
    exact_owned = {
        "orderDate": str(owned.get("orderDate") or "").strip(),
        "organizationNo": str(owned.get("organizationNo") or "").strip(),
        "orderNo": str(owned.get("orderNo") or "").strip(),
    }
    return {
        "operation": str(operation or "").strip().upper(),
        "claimId": str(claim_id or "").strip(),
        "ownedOrderKey": exact_owned,
        "accountFingerprint": account,
        "credentialConfigurationHash": credential,
        "endpoint": str(prepared.endpoint),
        "payloadHash": kis_prepared_payload_hash(prepared),
    }


def send_binance_signed_request(
    builder: Callable[[], Any],
    *,
    futures: bool = False,
    retry_timestamp_error: bool = True,
    retry_authority_check: Callable[[], None] | None = None,
) -> dict[str, object]:
    from .short_live_order_authority import short_live_dispatch_present, validate_short_live_prepared_request
    prepared = builder()
    short_mutation = short_live_dispatch_present() and str(prepared.method).upper() in {"POST", "DELETE", "PUT"}
    validate_short_live_prepared_request(prepared, consume=short_mutation)
    response = send_prepared_request(prepared)
    payload = response.get("json") if isinstance(response.get("json"), dict) else {}
    if not short_mutation and retry_timestamp_error and payload.get("code") in (-1021, "-1021"):
        from trading_runtime.instrument_eligibility import InstrumentEligibilityError
        from trading_runtime.order_coordination import CoordinationError
        from .order_coordination import recheck_submission_halt

        mutation = str(prepared.method).upper() in {"POST", "PUT", "PATCH", "DELETE"}
        if mutation and (
            response.get("ok") is not False or response.get("statusCode") != 400
            or type(payload["code"]) is not int or response.get("outcomeAmbiguous")
            or response.get("redirectBlocked") or response.get("retryAllowed") is False
            or any(payload.get(key) is not None for key in ("orderId", "algoId", "status"))
        ):
            # A timestamp-looking body alone cannot rule out a prior fill.
            return response

        refresh_binance_time_offset(futures=futures)
        if retry_authority_check is not None:
            try:
                retry_authority_check()
            except CoordinationError:
                # The first request was definitively rejected. Keep that
                # outcome when the fresh authority disallows a second POST.
                return response
        try:
            retry_request = builder()
            if mutation:
                # Building the signed order may itself perform fresh reads.
                recheck_submission_halt()
        except (InstrumentEligibilityError, CoordinationError):
            # Evidence on the retry no longer permits a second POST. Keep
            # the broker's definite rejection of the first attempt.
            return response
        response = send_prepared_request(retry_request)
    return response


def send_binance_signed_mutation(
    builder: Callable[[], Any],
) -> dict[str, object]:
    """Send one Futures account-setting mutation without an automatic retry."""

    refresh_binance_time_offset(futures=True)
    return send_prepared_request(builder())


@dataclass(frozen=True)
class BrokerReadiness:
    broker_id: str
    name: str
    role: str
    status: BrokerStatus
    required_env: tuple[str, ...]
    missing_env: tuple[str, ...]
    live_order_adapter_ready: bool
    detail: str

    @property
    def order_ready(self) -> bool:
        return self.status == "connected" and self.live_order_adapter_ready

    def to_dict(self) -> dict[str, object]:
        return {
            "broker_id": self.broker_id,
            "name": self.name,
            "role": self.role,
            "status": self.status,
            "required_env": list(self.required_env),
            "missing_env": list(self.missing_env),
            "live_order_adapter_ready": self.live_order_adapter_ready,
            "order_ready": self.order_ready,
            "detail": self.detail,
        }


BROKER_SPECS = (
    {
        "broker_id": "toss", "name": "토스증권 Open API", "role": "국내·미국 현금 주식",
        "required_env": ("TOSS_CLIENT_ID", "TOSS_CLIENT_SECRET", "TOSS_ACCOUNT_SEQ"),
        "base_urls": ("https://openapi.tossinvest.com",), "docs": "토스증권 공식 Open API",
        "capabilities": (
            ("account_balance", "주문 가능 금액", True, "KRW·USD 주문 가능 금액과 보유 주식을 구분합니다. 총 예수금은 제공되지 않습니다."),
            ("positions", "보유 주식", True, "국내·미국 보유 주식을 원래 통화로 표시합니다."),
            ("place_order", "현금 지정가 주문", True, "정수 수량·명시한 시장·실행 동의·주문 소유권 조건에서 전송합니다."),
            ("cancel_order", "소유 주문 취소", True, "같은 실행이 소유한 원주문만 조회 후 취소합니다."),
            ("user_stream", "실시간 체결 스트림", False, "현재 주문 상태는 공식 REST 조회로 확인합니다."),
        ),
        "automation_group": "stock", "asset_scope": ("한국주식", "미국주식", "ETF"),
    },
    {
        "broker_id": "kis",
        "name": "한국투자증권 Open API",
        "role": "국내/미국 주식, ETF, 장내채권 실거래 후보",
        "required_env": ("KIS_APP_KEY", "KIS_APP_SECRET", "KIS_ACCOUNT_NO", "KIS_ACCOUNT_PRODUCT_CODE"),
        "base_urls": ("https://openapi.koreainvestment.com:9443",),
        "docs": "KIS Open API 실전/모의투자 REST",
        "capabilities": (
            ("auth_token", "접근 토큰 발급", True, "KIS OAuth token 발급 요청 구현됨"),
            ("account_balance", "계좌 잔고 조회", True, "국내·해외 주식 잔고 조회 요청 구현됨"),
            ("positions", "보유/체결 조회", True, "국내·해외 주식 보유 잔고 조회와 연속조회 구현됨"),
            (
                "domestic_order_truth",
                "국내 주문·체결 REST truth",
                True,
                "inquire-daily-ccld 전체 페이지에서 미체결·부분체결·체결·취소·거부를 공식 ODNO 기준으로 확정함",
            ),
            ("place_order", "현금 주문 전송", True, "국내/해외 주식 실계좌 주문 요청 생성 구현됨"),
            ("cancel_order", "주문 취소", True, "국내·해외 원주문번호로 미체결 잔량 전부를 취소 요청합니다. 가격·수량 정정은 지원하지 않습니다."),
        ),
        "automation_group": "stock",
        "asset_scope": ("한국주식", "미국주식", "금/오일 ETF", "ETF"),
    },
    {
        "broker_id": "binance",
        "name": "Binance API",
        "role": "코인 현물 실거래 후보",
        "required_env": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
        "base_urls": ("https://api.binance.com", "wss://stream.binance.com:9443"),
        "docs": "Binance Spot REST/User Data Stream",
        "capabilities": (
            ("account_balance", "계좌 잔고 조회", True, "signed account endpoint 조회 구현됨"),
            ("positions", "보유 자산 조회", True, "spot asset balance 대조 구현됨"),
            ("place_order", "현물 주문 전송", True, "POST /api/v3/order signed 요청 생성 구현됨"),
            ("cancel_order", "주문 취소", True, "orderId/clientOrderId signed 취소 요청 구현됨"),
            ("user_stream", "체결 스트림", True, "WebSocket API 서명 구독과 executionReport 수신 구현됨"),
        ),
        "automation_group": "crypto",
        "asset_scope": ("코인 현물",),
    },
    {
        "broker_id": "binance-futures",
        "name": "Binance USD-M Futures",
        "role": "USDⓈ-M 무기한 선물 LONG/SHORT 실거래",
        "required_env": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
        "base_urls": (
            "https://fapi.binance.com",
            "wss://fstream.binance.com",
        ),
        "docs": "Binance USDⓈ-M Futures REST/User Data Stream",
        "capabilities": (
            ("account_balance", "선물 계정 조회", True, "GET /fapi/v3/account signed 조회 구현됨"),
            ("positions", "부호 있는 선물 포지션", True, "GET /fapi/v3/positionRisk LONG/SHORT 대조 구현됨"),
            ("position_mode", "One-way/Hedge 모드", True, "주문 전 현재 모드를 읽어 positionSide를 결정함"),
            ("leverage_policy", "레버리지/증거금 검사", True, "계정 설정을 변경하지 않고 전략 한도와 불일치 시 차단함"),
            ("place_order", "선물 주문 전송", True, "POST /fapi/v1/order signed 요청 구현됨"),
            ("test_order", "매칭 없는 주문 검증", True, "POST /fapi/v1/order/test 구현됨"),
            ("cancel_order", "선물 주문 취소", True, "DELETE /fapi/v1/order 구현됨"),
            ("user_stream", "선물 체결 스트림", True, "ORDER_TRADE_UPDATE 정규화 경로 구현됨"),
        ),
        "automation_group": "crypto",
        "asset_scope": ("코인 USD-M 선물", "LONG", "SHORT"),
    },
    {
        "broker_id": "upbit",
        "name": "Upbit API",
        "role": "원화 마켓 코인 실거래 후보",
        "required_env": ("UPBIT_ACCESS_KEY", "UPBIT_SECRET_KEY"),
        "base_urls": ("https://api.upbit.com",),
        "docs": "Upbit REST API Orders",
        "capabilities": (
            ("account_balance", "계좌 잔고 조회", True, "전체 계좌 조회 API 연결 구현됨"),
            ("positions", "보유 자산 조회", True, "원화/코인 잔고 대조 구현됨"),
            ("place_order", "코인 주문 전송", True, "POST /v1/orders JWT 서명 요청 생성 구현됨"),
            ("cancel_order", "주문 취소", True, "uuid/identifier 기반 JWT 취소 요청 구현됨"),
        ),
        "automation_group": "crypto",
        "asset_scope": ("KRW 코인",),
    },
)


def now_text() -> str:
    return datetime.now().strftime("%H:%M:%S")


def now_datetime_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def real_orders_enabled() -> bool:
    return os.getenv("LIVE_TRADER_ENABLE_REAL_ORDERS", "").strip().lower() in {"1", "true", "yes", "on"}



def _reserved_short_order_authorized(broker_id: str, operation: str) -> bool:
    from .short_live_order_authority import check_short_live_authority
    exchange = {"kis": "KIS", "upbit": "UPBIT", "binance": "BINANCE", "binance-futures": "BINANCE"}.get(str(broker_id).lower())
    return bool(exchange and check_short_live_authority(exchange, operation=operation))


def mask_env_value(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        return ""
    if len(value) <= 6:
        return "*" * len(value)
    return f"{value[:3]}...{value[-3:]}"


def spec_by_id(broker_id: str) -> dict[str, object] | None:
    return next((spec for spec in BROKER_SPECS if spec["broker_id"] == broker_id), None)


def broker_order_adapter_implemented(spec: dict[str, object]) -> bool:
    """Return whether the broker's signed place-order capability exists.

    The real-order environment switch is a runtime lock, not evidence about
    whether adapter code has been implemented.  Keeping those concepts
    separate prevents Doctor from reporting a false "adapter missing" error
    merely because the operator has left the route disabled.
    """

    capabilities = spec.get("capabilities")
    if not isinstance(capabilities, tuple):
        return False
    return any(
        str(capability[0]) == "place_order" and capability[2] is True
        for capability in capabilities
        if isinstance(capability, tuple) and len(capability) >= 3
    )


def broker_readiness() -> list[BrokerReadiness]:
    rows: list[BrokerReadiness] = []
    adapter_enabled = real_orders_enabled()
    for spec in BROKER_SPECS:
        required = tuple(spec["required_env"])
        missing = tuple(name for name in required if not os.getenv(name, "").strip())
        adapter_implemented = broker_order_adapter_implemented(spec)
        if missing:
            status: BrokerStatus = "missing_credentials"
            detail = "실거래 API 키/계좌 환경 변수가 비어 있습니다."
        elif not adapter_implemented:
            status = "adapter_required"
            detail = "실주문 서명/전송 어댑터 구현이 필요합니다."
        else:
            status = "connected"
            detail = "인증정보와 주문 어댑터가 준비되었습니다. 실제 계좌 연결은 조회로 확인하며 주문은 실행 시작 확인과 운영 게이트를 통과해야 전송됩니다."
        rows.append(
            BrokerReadiness(
                broker_id=str(spec["broker_id"]),
                name=str(spec["name"]),
                role=str(spec["role"]),
                status=status,
                required_env=required,
                missing_env=missing,
                live_order_adapter_ready=adapter_implemented,
                detail=detail,
            )
        )
    return rows


def broker_diagnostics(broker_id: str | None = None) -> list[dict[str, Any]]:
    selected = [spec for spec in BROKER_SPECS if broker_id in {None, "", spec["broker_id"]}]
    rows: list[dict[str, Any]] = []
    adapter_enabled = real_orders_enabled()
    for spec in selected:
        required = tuple(spec["required_env"])
        adapter_implemented = broker_order_adapter_implemented(spec)
        env_rows = [
            {
                "name": name,
                "present": bool(os.getenv(name, "").strip()),
                "masked": mask_env_value(name),
                "secret": "SECRET" in name or "KEY" in name or name in {"KIS_ACCOUNT_NO", "KIS_HTS_ID", "TOSS_CLIENT_ID", "TOSS_ACCOUNT_SEQ"},
            }
            for name in required
        ]
        missing = [row["name"] for row in env_rows if not row["present"]]
        capabilities = [
            {
                "key": key,
                "label": label,
                "implemented": implemented,
                "status": "pass" if implemented else "fail",
                "detail": detail,
            }
            for key, label, implemented, detail in spec["capabilities"]
        ]
        steps = [
            {
                "key": "env",
                "label": "환경 변수",
                "status": "fail" if missing else "pass",
                "detail": f"{len(missing)}개 값이 비어 있습니다." if missing else "필수 환경 변수가 채워져 있습니다.",
            },
            {
                "key": "live_route",
                "label": "실거래 라우트",
                "status": "info",
                "detail": "별도 허용 스위치 없이 실행 시작 시 한 번 확인합니다. 준비 검사는 주문을 보내지 않습니다.",
            },
            {
                "key": "adapter_code",
                "label": "주문 어댑터",
                "status": "pass" if adapter_implemented else "fail",
                "detail": "서명된 주문 요청 생성·전송 어댑터가 구현되어 있습니다." if adapter_implemented else "실주문 서명/전송 어댑터 구현이 필요합니다.",
            },
            {
                "key": "network_probe",
                "label": "실계좌 Read-only Probe",
                "status": "info",
                "detail": "실제 연결 성공 여부는 Doctor의 계좌·포지션 새로고침/대조 evidence로 판정합니다. 주문 제출은 별도 canary와 lifecycle 게이트를 통과해야 합니다.",
            },
        ]
        fail_count = sum(1 for step in steps if step["status"] == "fail")
        warn_count = sum(1 for step in steps if step["status"] == "warn")
        status: BrokerStatus = (
            "missing_credentials"
            if missing
            else "adapter_required"
            if not adapter_implemented
            else "connected"
        )
        rows.append(
            {
                "broker_id": spec["broker_id"],
                "name": spec["name"],
                "role": spec["role"],
                "status": status,
                "checked_at": now_text(),
                "docs": spec["docs"],
                "base_urls": list(spec["base_urls"]),
                "automation_group": spec.get("automation_group", ""),
                "asset_scope": list(spec.get("asset_scope", ())),
                "env": env_rows,
                "steps": steps,
                "capabilities": capabilities,
                "fail_count": fail_count,
                "warn_count": warn_count,
                "next_actions": broker_next_actions(missing, adapter_enabled),
            }
        )
    return rows


def broker_next_actions(missing: list[str], adapter_enabled: bool) -> list[str]:
    actions: list[str] = []
    if missing:
        actions.append(f"환경 변수 입력 필요: {', '.join(missing)}")
    actions.append("실제 주문은 해당 실행의 시작 확인 후에만 허용됩니다.")
    actions.append("공식 API 샌드박스/소액 주문으로 별도 테스트 필요")
    actions.append("소액 Dry Run/Shadow 검증 후 Small Live 승인 필요")
    return actions


def broker_adapter_contract() -> list[dict[str, str]]:
    return [
        {"method": "health_check", "purpose": "키/권한/시각 동기화 점검", "status": "interface_ready"},
        {"method": "get_account_snapshot", "purpose": "현금/잔고/평가금액 조회", "status": "interface_ready"},
        {"method": "list_positions", "purpose": "브로커 포지션 대조", "status": "interface_ready"},
        {"method": "place_order", "purpose": "서명된 실주문 요청 생성/전송", "status": "interface_ready"},
        {"method": "cancel_order", "purpose": "주문 취소", "status": "interface_ready"},
        {"method": "stream_executions", "purpose": "체결/계좌 이벤트 스트림", "status": "interface_ready"},
        {
            "method": "poll_execution_events",
            "purpose": "공식 주문·체결 truth/계좌 이벤트 폴링",
            "status": "kis_domestic_order_truth_ready",
        },
    ]


class BrokerNotReadyError(RuntimeError):
    pass


class InstrumentOrderNotSent(BrokerNotReadyError):
    """Reviewed-instrument admission failed before the order callback."""


class PortfolioRiskOrderNotSent(BrokerNotReadyError):
    """Shared portfolio risk admission failed before the order callback."""


class OrderAuthorityNotSent(BrokerNotReadyError):
    """The coordinator declined final authority before the order callback."""


def numeric_value(value: object, default: float = 0.0) -> float:
    try:
        return float(str(value or "").replace(",", "").strip())
    except (TypeError, ValueError):
        return default


def _strict_finite_number(
    value: object,
    *,
    label: str,
    minimum: float | None = None,
    strictly_positive: bool = False,
) -> float:
    try:
        number = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        raise BrokerNotReadyError(
            f"Binance Futures {label} 값을 해석할 수 없습니다."
        )
    if not math.isfinite(number):
        raise BrokerNotReadyError(
            f"Binance Futures {label} 값이 유한수가 아닙니다."
        )
    if strictly_positive and number <= 0:
        raise BrokerNotReadyError(
            f"Binance Futures {label} 값은 0보다 커야 합니다."
        )
    if minimum is not None and number < minimum:
        raise BrokerNotReadyError(
            f"Binance Futures {label} 값은 {minimum} 이상이어야 합니다."
        )
    return number


def _existing_futures_position_notional(
    positions_payload: object,
    symbol: str,
) -> float:
    if not isinstance(positions_payload, list):
        raise BrokerNotReadyError(
            "Binance Futures position 응답 형식이 올바르지 않습니다."
        )
    total = 0.0
    for row in positions_payload:
        if not isinstance(row, dict):
            raise BrokerNotReadyError(
                "Binance Futures position 행 형식이 올바르지 않습니다."
            )
        if str(row.get("symbol") or "").strip().upper() != symbol:
            continue
        quantity = _strict_finite_number(
            row.get("positionAmt"),
            label=f"{symbol} positionAmt",
        )
        if abs(quantity) <= 1e-12:
            continue
        raw_notional = row.get("notional")
        if raw_notional not in (None, ""):
            position_notional = abs(
                _strict_finite_number(
                    raw_notional,
                    label=f"{symbol} position notional",
                )
            )
        else:
            mark_price = _strict_finite_number(
                row.get("markPrice"),
                label=f"{symbol} position markPrice",
                strictly_positive=True,
            )
            position_notional = abs(quantity) * mark_price
        if position_notional <= 0:
            raise BrokerNotReadyError(
                f"Binance Futures {symbol} 보유 포지션 명목금액이 "
                "0보다 커야 합니다."
            )
        total += position_notional
    return total


def _select_futures_maintenance_bracket(
    symbol_brackets: dict[str, object],
    *,
    combined_notional_usdt: float,
) -> dict[str, float]:
    raw_coef = symbol_brackets.get("notionalCoef")
    # Binance documents this field as optional and only returns it for an
    # account whose symbol brackets were adjusted.
    notional_coef = (
        1.0
        if raw_coef in (None, "")
        else _strict_finite_number(
            raw_coef,
            label="notionalCoef",
            strictly_positive=True,
        )
    )
    raw_brackets = symbol_brackets.get("brackets")
    if not isinstance(raw_brackets, list) or not raw_brackets:
        raise BrokerNotReadyError(
            "Binance Futures 유지증거금 bracket이 비어 있습니다."
        )

    brackets: list[dict[str, float]] = []
    for index, raw in enumerate(raw_brackets, start=1):
        if not isinstance(raw, dict):
            raise BrokerNotReadyError(
                f"Binance Futures bracket {index} 형식이 올바르지 않습니다."
            )
        required = (
            "notionalFloor",
            "notionalCap",
            "maintMarginRatio",
            "initialLeverage",
            "cum",
        )
        missing = [key for key in required if raw.get(key) in (None, "")]
        if missing:
            raise BrokerNotReadyError(
                f"Binance Futures bracket {index} 필수 필드 누락: "
                f"{', '.join(missing)}"
            )
        raw_floor = _strict_finite_number(
            raw.get("notionalFloor"),
            label=f"bracket {index} notionalFloor",
            minimum=0.0,
        )
        raw_cap = _strict_finite_number(
            raw.get("notionalCap"),
            label=f"bracket {index} notionalCap",
            strictly_positive=True,
        )
        if raw_cap <= raw_floor:
            raise BrokerNotReadyError(
                f"Binance Futures bracket {index} 범위가 올바르지 않습니다."
            )
        bracket = {
            "notional_floor": raw_floor * notional_coef,
            "notional_cap": raw_cap * notional_coef,
            "maintenance_margin_rate": _strict_finite_number(
                raw.get("maintMarginRatio"),
                label=f"bracket {index} maintMarginRatio",
                strictly_positive=True,
            ),
            "initial_leverage_limit": _strict_finite_number(
                raw.get("initialLeverage"),
                label=f"bracket {index} initialLeverage",
                strictly_positive=True,
            ),
            # cum is a notional-denominated continuity adjustment, so the
            # account-specific bracket multiplier must scale it as well.
            "maintenance_margin_cum": (
                _strict_finite_number(
                    raw.get("cum"),
                    label=f"bracket {index} cum",
                    minimum=0.0,
                )
                * notional_coef
            ),
        }
        brackets.append(bracket)

    brackets.sort(key=lambda item: item["notional_floor"])
    expected_floor = 0.0
    previous_maintenance_at_cap: float | None = None
    for index, bracket in enumerate(brackets, start=1):
        floor = bracket["notional_floor"]
        cap = bracket["notional_cap"]
        tolerance = max(1e-9, abs(expected_floor) * 1e-12)
        if abs(floor - expected_floor) > tolerance:
            raise BrokerNotReadyError(
                f"Binance Futures bracket {index} 범위가 연속적이지 않습니다."
            )
        maintenance_at_floor = (
            floor * bracket["maintenance_margin_rate"]
            - bracket["maintenance_margin_cum"]
        )
        if maintenance_at_floor < -1e-9:
            raise BrokerNotReadyError(
                f"Binance Futures bracket {index} cum 계산 결과가 "
                "음수입니다."
            )
        if previous_maintenance_at_cap is not None:
            continuity_tolerance = max(
                1e-8,
                abs(previous_maintenance_at_cap) * 1e-9,
            )
            if (
                abs(
                    maintenance_at_floor
                    - previous_maintenance_at_cap
                )
                > continuity_tolerance
            ):
                raise BrokerNotReadyError(
                    f"Binance Futures bracket {index} cum이 유지증거금 "
                    "연속성을 만족하지 않습니다."
                )
        previous_maintenance_at_cap = (
            cap * bracket["maintenance_margin_rate"]
            - bracket["maintenance_margin_cum"]
        )
        expected_floor = cap
    selected = next(
        (
            bracket
            for bracket in brackets
            if bracket["notional_floor"]
            <= combined_notional_usdt
            < bracket["notional_cap"]
        ),
        None,
    )
    if selected is None:
        raise BrokerNotReadyError(
            "Binance Futures 합산 명목금액이 제공된 유지증거금 bracket "
            "범위를 초과했습니다."
        )
    maintenance_margin = (
        combined_notional_usdt
        * selected["maintenance_margin_rate"]
        - selected["maintenance_margin_cum"]
    )
    if maintenance_margin < -1e-9:
        raise BrokerNotReadyError(
            "Binance Futures bracket cum 계산 결과가 음수입니다."
        )
    return {
        **selected,
        "notional_coef": notional_coef,
        "maintenance_margin_amount": max(0.0, maintenance_margin),
    }


def first_numeric(row: dict[str, object], *keys: str, default: float = 0.0) -> float:
    for key in keys:
        if key in row and row[key] not in (None, ""):
            return numeric_value(row[key], default)
    return default


def first_text(row: dict[str, object], *keys: str, default: str = "") -> str:
    for key in keys:
        value = row.get(key)
        if value not in (None, ""):
            return str(value)
    return default


def ensure_response_ok(broker_id: str, response: dict[str, object]) -> object:
    if bool(response.get("ok")):
        return response.get("json")
    preview = response.get("preview")
    if isinstance(preview, dict):
        reasons = preview.get("blocked_reasons")
        if isinstance(reasons, list) and reasons:
            raise BrokerNotReadyError(f"{broker_id} 조회 차단: {', '.join(str(item) for item in reasons)}")
    status = response.get("statusCode") or response.get("status") or "unknown"
    text = str(response.get("text") or "")[:240]
    if str(broker_id).lower() == "kis" and str(status) in {"401", "403"}:
        raise BrokerNotReadyError(f"{broker_id} 인증 실패 ({status}): {text}")
    raise BrokerNotReadyError(f"{broker_id} API 조회 실패 ({status}): {text}")


def ensure_kis_payload_ok(response: dict[str, object], *, scope: str) -> dict[str, object]:
    """Validate both HTTP and KIS' application-level result code."""

    payload = ensure_response_ok("kis", response)
    if not isinstance(payload, dict):
        raise BrokerNotReadyError(f"kis {scope} API 응답 형식이 올바르지 않습니다.")
    result_code = str(payload.get("rt_cd")).strip()
    if result_code == "0":
        return payload
    message_code = str(payload.get("msg_cd") or "").strip()
    message = str(payload.get("msg1") or "KIS 성공 응답(rt_cd=0)을 확인할 수 없습니다.").strip()
    auth_text = f"{message_code} {message}".lower()
    auth_error = any(
        token in auth_text
        for token in (
            "token",
            "oauth",
            "authorization",
            "인증",
            "접근토큰",
            "egw00121",
            "egw00122",
            "egw00123",
        )
    )
    error_kind = "인증 실패" if auth_error else "API 조회 실패"
    detail = f"{message_code}: {message}" if message_code else message
    raise BrokerNotReadyError(f"kis {scope} {error_kind}: {detail}")


def kis_symbol(pdno: str) -> str:
    text = pdno.strip().upper()
    if text.isdigit() and len(text) == 6:
        return f"{text}.KS"
    return text


def _kis_observed_amount(row: dict[str, object], *keys: str) -> float | None:
    """Keep absent and malformed balances distinct from an observed zero."""
    for key in keys:
        raw = row.get(key)
        if raw is None or raw == "":
            continue
        text = str(raw).strip()
        if not re.fullmatch(r"[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?", text):
            return None
        amount = float(text.replace(",", ""))
        return amount if math.isfinite(amount) else None
    return None


def _kis_position_quantity(
    row: dict[str, object],
    *keys: str,
    scope: str,
) -> Decimal:
    """Read a KIS position quantity without turning malformed rows into zero."""

    raw: object | None = None
    for key in keys:
        if key in row and row[key] not in (None, ""):
            raw = row[key]
            break
    if raw is None:
        raise BrokerNotReadyError(
            f"kis {scope} 잔고 응답에 보유수량이 없어 전체 스냅샷을 "
            "증명할 수 없습니다."
        )
    try:
        quantity = Decimal(str(raw).replace(",", "").strip())
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise BrokerNotReadyError(
            f"kis {scope} 잔고 응답의 보유수량 형식이 올바르지 않습니다."
        ) from exc
    if not quantity.is_finite() or quantity < 0 or not math.isfinite(float(quantity)):
        raise BrokerNotReadyError(
            f"kis {scope} 잔고 응답의 보유수량을 신뢰할 수 없습니다."
        )
    return quantity


def parse_kis_accounts(payload: object) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    output2 = data.get("output2")
    rows = output2 if isinstance(output2, list) else [output2] if isinstance(output2, dict) else []
    row = rows[0] if rows and isinstance(rows[0], dict) else {}
    cash = _kis_observed_amount(row, "dnca_tot_amt", "dnca_tot_amt2")
    equity = _kis_observed_amount(row, "tot_evlu_amt", "nass_amt")
    missing = [label for label, value in (("예수금", cash), ("총평가액", equity)) if value is None]
    return [
        {
            "broker_id": "kis",
            "broker_name": "한국투자증권 Open API",
            "account": "KIS 실계좌",
            "currency": "KRW",
            "broker_cash": cash,
            "broker_equity": equity,
            "valuation_complete": not missing,
            "valuation_basis": "broker_equity" if equity is not None else "cash_only" if cash is not None else "unavailable",
            "detail": ("KIS 국내 주식 잔고에서 " + "·".join(missing) + " 확인이 필요합니다."
                       if missing else "KIS 국내 주식 잔고 조회 결과입니다."),
        }
    ]


def parse_kis_positions(payload: object) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    output1 = data.get("output1")
    rows = output1 if isinstance(output1, list) else []
    positions: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise BrokerNotReadyError(
                "kis 국내주식 잔고 행 형식이 올바르지 않습니다."
            )
        quantity = _kis_position_quantity(
            row,
            "hldg_qty",
            "qty",
            scope="국내주식",
        )
        if quantity == 0:
            continue
        pdno = first_text(row, "pdno", "PDNO", "prdt_code", default="")
        if not pdno:
            raise BrokerNotReadyError(
                "kis 국내주식 잔고 응답에 종목코드가 없습니다."
            )
        value = _kis_observed_amount(row, "evlu_amt")
        positions.append(
            {
                "symbol": kis_symbol(pdno),
                "asset": "한국주식",
                "broker_id": "kis",
                "broker_name": "한국투자증권 Open API",
                "currency": "KRW",
                "broker_qty": float(quantity),
                "broker_value": value,
                "average_price": _kis_observed_amount(row, "pchs_avg_pric", "avg_pric"),
                "current_price": _kis_observed_amount(row, "prpr", "stck_prpr"),
                "valuation_basis": "market_value" if value is not None else "unavailable",
                "detail": first_text(row, "prdt_name", "prdt_name1", default="KIS 보유 종목"),
            }
        )
    return positions


def parse_kis_overseas_positions(payload: object) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    output1 = data.get("output1")
    rows = (
        output1
        if isinstance(output1, list)
        else [output1]
        if isinstance(output1, dict)
        else []
    )
    positions: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise BrokerNotReadyError(
                "kis 해외주식 잔고 행 형식이 올바르지 않습니다."
            )
        quantity = _kis_position_quantity(
            row,
            "ovrs_cblc_qty",
            scope="해외주식",
        )
        if quantity == 0:
            continue
        # The overseas endpoint's canonical field is ovrs_pdno.  Requiring it
        # prevents a domestic-balance payload from being misclassified.
        pdno = first_text(row, "ovrs_pdno", "OVRS_PDNO", default="").strip().upper()
        if not pdno:
            raise BrokerNotReadyError(
                "kis 해외주식 잔고 응답에 종목코드가 없습니다."
            )
        currency = first_text(row, "tr_crcy_cd", default="USD").strip().upper() or "USD"
        exchange = first_text(row, "ovrs_excg_cd", default="NASD").strip().upper() or "NASD"
        value = _kis_observed_amount(row, "ovrs_stck_evlu_amt", "frcr_evlu_amt2")
        positions.append(
            {
                "symbol": pdno,
                "asset": "미국주식",
                "broker_id": "kis",
                "broker_name": "한국투자증권 Open API",
                "currency": currency,
                "broker_qty": float(quantity),
                "broker_value": value,
                "average_price": _kis_observed_amount(row, "pchs_avg_pric", "avg_unpr3"),
                "current_price": _kis_observed_amount(row, "now_pric2", "last"),
                "valuation_basis": "market_value" if value is not None else "unavailable",
                "exchange": exchange,
                "detail": first_text(
                    row,
                    "ovrs_item_name",
                    "prdt_name",
                    default="KIS 해외주식 보유 종목",
                ),
            }
        )
    return positions


def fetch_kis_domestic_balance(
    access_token: str,
    *,
    max_pages: int = 20,
) -> dict[str, object]:
    """Fetch every KIS domestic balance continuation page or fail closed."""

    output1: list[dict[str, object]] = []
    output2: list[dict[str, object]] = []
    context_fk100 = ""
    context_nk100 = ""
    continuation = ""
    seen_keys: set[tuple[str, str]] = set()
    for _ in range(max(1, int(max_pages))):
        response = send_prepared_request(
            build_kis_domestic_balance_request(
                access_token=access_token,
                context_fk100=context_fk100,
                context_nk100=context_nk100,
                continuation=continuation,
            )
        )
        payload = ensure_kis_payload_ok(response, scope="국내주식 잔고")
        page_positions = payload.get("output1")
        if isinstance(page_positions, list):
            position_rows = page_positions
        elif isinstance(page_positions, dict):
            position_rows = [page_positions]
        else:
            raise BrokerNotReadyError(
                "kis 국내주식 잔고 API 조회 실패: output1 형식이 "
                "올바르지 않아 전체 스냅샷을 증명할 수 없습니다."
            )
        for item in position_rows:
            if not isinstance(item, dict):
                raise BrokerNotReadyError(
                    "kis 국내주식 잔고 API 조회 실패: 보유종목 행 형식이 "
                    "올바르지 않습니다."
                )
            quantity = _kis_position_quantity(
                item,
                "hldg_qty",
                "qty",
                scope="국내주식",
            )
            if quantity > 0 and not first_text(
                item,
                "pdno",
                "PDNO",
                "prdt_code",
                default="",
            ).strip():
                raise BrokerNotReadyError(
                    "kis 국내주식 잔고 API 조회 실패: 보유수량이 있는 행의 "
                    "종목코드가 누락되었습니다."
                )
            output1.append(dict(item))
        page_summary = payload.get("output2")
        for item in (
            page_summary
            if isinstance(page_summary, list)
            else [page_summary]
            if isinstance(page_summary, dict)
            else []
        ):
            if isinstance(item, dict):
                output2.append(dict(item))

        tr_cont = str(response.get("trCont") or "").strip().upper()
        if tr_cont not in {"M", "F"}:
            return {"rt_cd": "0", "output1": output1, "output2": output2}
        next_fk100 = str(
            payload.get("ctx_area_fk100")
            or payload.get("CTX_AREA_FK100")
            or ""
        ).strip()
        next_nk100 = str(
            payload.get("ctx_area_nk100")
            or payload.get("CTX_AREA_NK100")
            or ""
        ).strip()
        next_key = (next_fk100, next_nk100)
        # KIS may advance only one member of the opaque FK/NK pair.  At least
        # one key must be present; the exact pair must still advance.
        if not any(next_key) or next_key in seen_keys:
            raise BrokerNotReadyError(
                "kis 국내주식 잔고 API 조회 실패: 연속조회 키가 "
                "누락되었거나 반복되어 전체 스냅샷을 증명할 수 없습니다."
            )
        seen_keys.add(next_key)
        context_fk100 = next_fk100
        context_nk100 = next_nk100
        continuation = "N"
    raise BrokerNotReadyError(
        f"kis 국내주식 잔고 API 조회 실패: {max_pages}페이지 안에 "
        "연속조회가 끝나지 않았습니다."
    )


def fetch_kis_overseas_balance(
    access_token: str,
    *,
    exchange: str = "NASD",
    currency: str = "USD",
    max_pages: int = 10,
    include_statement_wallet: bool = False,
) -> dict[str, object]:
    """Fetch a complete read-only overseas balance snapshot.

    Absence can only be interpreted as a zero position after every KIS
    continuation page has been consumed.  Broken/repeated continuation keys
    fail closed instead of publishing a partial snapshot.
    """

    output1: list[dict[str, object]] = []
    output2: list[dict[str, object]] = []
    context_fk200 = ""
    context_nk200 = ""
    continuation = ""
    seen_keys: set[tuple[str, str]] = set()
    statement_scope = None
    if include_statement_wallet:
        from .account_profiles import account_observation_scopes
        from .live_adapters import split_kis_account

        statement_scope = account_observation_scopes()["kis"]
        cano, product = split_kis_account(os.getenv("KIS_ACCOUNT_NO", ""), os.getenv("KIS_ACCOUNT_PRODUCT_CODE", ""))
    statement_verified = include_statement_wallet and exchange == "NASD" and currency == "USD"
    for _ in range(max(1, int(max_pages))):
        request = build_kis_overseas_balance_request(
            access_token=access_token,
            exchange=exchange,
            currency=currency,
            context_fk200=context_fk200,
            context_nk200=context_nk200,
            continuation=continuation,
        )
        response = send_prepared_request(request)
        payload = ensure_kis_payload_ok(response, scope="해외주식 잔고")
        if statement_verified:
            statement_verified = (
                request.can_send and request.method == "GET"
                and request.url.partition("?")[0] == (
                    "https://openapi.koreainvestment.com:9443/uapi/overseas-stock/v1/trading/inquire-balance")
                and os.getenv("KIS_ENV", "").strip().lower() in {"", "real", "live"}
                and payload.get("rt_cd") == "0" and account_observation_scopes()["kis"] == statement_scope
            )
        page_positions = payload.get("output1")
        if isinstance(page_positions, list):
            position_rows = page_positions
        elif isinstance(page_positions, dict):
            position_rows = [page_positions]
        else:
            raise BrokerNotReadyError(
                "kis 해외주식 잔고 API 조회 실패: output1 형식이 "
                "올바르지 않아 전체 스냅샷을 증명할 수 없습니다."
            )
        for item in position_rows:
            if not isinstance(item, dict):
                raise BrokerNotReadyError(
                    "kis 해외주식 잔고 API 조회 실패: 보유종목 행 형식이 "
                    "올바르지 않습니다."
                )
            quantity = _kis_position_quantity(
                item,
                "ovrs_cblc_qty",
                scope="해외주식",
            )
            if quantity > 0 and not first_text(
                item,
                "ovrs_pdno",
                "OVRS_PDNO",
                default="",
            ).strip():
                raise BrokerNotReadyError(
                    "kis 해외주식 잔고 API 조회 실패: 보유수량이 있는 행의 "
                    "종목코드가 누락되었습니다."
                )
            output1.append(dict(item))
        page_summary = payload.get("output2")
        for item in (
            page_summary
            if isinstance(page_summary, list)
            else [page_summary]
            if isinstance(page_summary, dict)
            else []
        ):
            if isinstance(item, dict):
                output2.append(dict(item))

        tr_cont = str(response.get("trCont") or "").strip().upper()
        if tr_cont not in {"M", "F"}:
            result = {"rt_cd": "0", "output1": output1, "output2": output2}
            if statement_verified and tr_cont in {"", "D", "E"}:
                from trading_runtime.portfolio_account_ledger import kis_us_wallet

                wallet = kis_us_wallet(output1, account_number=cano, account_product=product,
                                       observed_at=datetime.now(timezone.utc))
                if wallet.get("accountKey"):
                    result[PRIVATE_KIS_WALLET_KEY] = wallet
            return result
        next_fk200 = str(payload.get("ctx_area_fk200") or payload.get("CTX_AREA_FK200") or "")
        next_nk200 = str(payload.get("ctx_area_nk200") or payload.get("CTX_AREA_NK200") or "")
        next_key = (next_fk200, next_nk200)
        if not any(next_key) or next_key in seen_keys:
            raise BrokerNotReadyError(
                "kis 해외주식 잔고 API 조회 실패: 연속조회 키가 없거나 반복되어 전체 스냅샷을 증명할 수 없습니다."
            )
        seen_keys.add(next_key)
        context_fk200, context_nk200, continuation = next_fk200, next_nk200, "N"
    raise BrokerNotReadyError(
        f"kis 해외주식 잔고 API 조회 실패: {max_pages}페이지 안에 연속조회가 끝나지 않았습니다."
    )


KIS_OVERSEAS_WORKING_ORDER_TRUTH_SCHEMA = (
    "kis-overseas-working-order-truth-v1"
)
KIS_US_LIVE_QUOTE_SCHEMA = "kis-us-live-quote-v1"
_KIS_NEW_YORK = ZoneInfo("America/New_York")


def _kis_us_quote_clock(
    clock: Callable[[], datetime] | None,
) -> datetime:
    current = clock() if clock is not None else datetime.now(timezone.utc)
    if not isinstance(current, datetime):
        raise BrokerNotReadyError(
            "kis 미국주식 quote 로컬 시계가 datetime을 반환하지 않았습니다."
        )
    if current.tzinfo is None or current.utcoffset() is None:
        raise BrokerNotReadyError(
            "kis 미국주식 quote 로컬 시계에 시간대가 없습니다."
        )
    return current


def _kis_us_quote_freshness_seconds(value: object) -> float:
    if isinstance(value, bool):
        raise BrokerNotReadyError(
            "kis 미국주식 quote freshness 시간이 올바르지 않습니다."
        )
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            "kis 미국주식 quote freshness 시간이 올바르지 않습니다."
        ) from exc
    if not parsed.is_finite() or parsed <= 0 or parsed > 5:
        raise BrokerNotReadyError(
            "kis 미국주식 quote freshness 시간은 0초 초과 5초 이하여야 합니다."
        )
    return float(parsed)


def _kis_us_quote_price(row: dict[str, object]) -> Decimal:
    raw = row.get("last") if "last" in row else row.get("LAST")
    try:
        price = Decimal(str(raw).replace(",", "").strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            "kis 미국주식 quote 현재가 형식이 올바르지 않습니다."
        ) from exc
    if not price.is_finite() or price <= 0:
        raise BrokerNotReadyError(
            "kis 미국주식 quote 현재가는 유한한 양수여야 합니다."
        )
    return price


def fetch_kis_us_live_quote(
    access_token: str,
    *,
    symbol: str = "F",
    exchange: str = "NYSE",
    freshness_seconds: float = 5.0,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, object]:
    """Fetch and verify the exact read-only ``F``/``NYSE`` quote.

    The official ``HHDFS00000300`` payload exposes ``rsym`` (D/R + the
    three-letter exchange + symbol) but no provider trade timestamp.  The
    returned freshness claim is therefore intentionally limited to the local
    HTTP observation: the response completed inside a maximum five-second
    window.  It never asserts that the provider's last trade itself is five
    seconds old.
    """

    normalized_symbol = str(symbol or "").strip().upper()
    normalized_exchange = str(exchange or "").strip().upper()
    if normalized_symbol != "F" or normalized_exchange != "NYSE":
        raise BrokerNotReadyError(
            "kis 미국주식 live quote는 exact F/NYSE 범위만 허용합니다."
        )
    freshness_limit = _kis_us_quote_freshness_seconds(freshness_seconds)
    started_at = _kis_us_quote_clock(clock)
    response = send_prepared_request(
        build_kis_us_live_quote_request(
            access_token=access_token,
            symbol=normalized_symbol,
            exchange=normalized_exchange,
        ),
        timeout_seconds=freshness_limit,
    )
    observed_at = _kis_us_quote_clock(clock)
    elapsed_seconds = (
        observed_at.astimezone(timezone.utc)
        - started_at.astimezone(timezone.utc)
    ).total_seconds()
    if elapsed_seconds < 0 or elapsed_seconds > freshness_limit:
        raise BrokerNotReadyError(
            "kis 미국주식 quote 로컬 HTTP 관측이 freshness 시간을 초과했습니다."
        )

    payload = ensure_kis_payload_ok(response, scope="미국주식 현재체결가")
    if str(payload.get("rt_cd") or "").strip() != "0":
        raise BrokerNotReadyError(
            "kis 미국주식 quote에 rt_cd=0 성공 증거가 없습니다."
        )
    row = payload.get("output")
    if not isinstance(row, dict) or not row:
        raise BrokerNotReadyError(
            "kis 미국주식 quote output 형식이 올바르지 않습니다."
        )

    response_identity = str(
        row.get("rsym") if "rsym" in row else row.get("RSYM") or ""
    ).strip().upper()
    expected_suffix = "NYSF"
    if (
        len(response_identity) != len(expected_suffix) + 1
        or response_identity[0] not in {"D", "R"}
        or response_identity[1:] != expected_suffix
    ):
        raise BrokerNotReadyError(
            "kis 미국주식 quote 응답 identity가 exact F/NYS가 아닙니다."
        )
    for key in ("symb", "SYMB"):
        if key in row and str(row.get(key) or "").strip().upper() != "F":
            raise BrokerNotReadyError(
                "kis 미국주식 quote 응답 종목코드가 F가 아닙니다."
            )
    for key in ("excd", "EXCD"):
        if key in row and str(row.get(key) or "").strip().upper() != "NYS":
            raise BrokerNotReadyError(
                "kis 미국주식 quote 응답 거래소코드가 NYS가 아닙니다."
            )

    price = _kis_us_quote_price(row)
    observed_utc = observed_at.astimezone(timezone.utc)
    started_utc = started_at.astimezone(timezone.utc)
    fresh_until = observed_utc + timedelta(seconds=freshness_limit)
    return {
        "schema_version": KIS_US_LIVE_QUOTE_SCHEMA,
        "broker_id": "kis",
        "market_group": "US_STOCK",
        "symbol": "F",
        "exchange": "NYSE",
        "quote_exchange": "NYS",
        "currency": "USD",
        "price": float(price),
        "price_text": format(price, "f"),
        "response_identity": response_identity,
        "identity_verified": True,
        "provider_feed_mode": (
            "delayed-indicator" if response_identity[0] == "D" else "realtime-indicator"
        ),
        "request_started_at": started_utc.isoformat().replace("+00:00", "Z"),
        "observed_at": observed_utc.isoformat().replace("+00:00", "Z"),
        "observed_at_new_york": observed_at.astimezone(_KIS_NEW_YORK).isoformat(),
        "round_trip_seconds": elapsed_seconds,
        "locally_fresh": True,
        "freshness_seconds": freshness_limit,
        "fresh_until": fresh_until.isoformat().replace("+00:00", "Z"),
        "freshness_basis": "local-http-response-observation",
        "provider_trade_timestamp_available": False,
        "source": "kis-overseas-price-rest/HHDFS00000300",
    }


def _kis_overseas_truth_now(now: datetime | None) -> datetime:
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None or current.utcoffset() is None:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth 기준시각에 시간대가 없습니다."
        )
    return current


def fetch_kis_overseas_working_order_truth(
    access_token: str,
    *,
    now: datetime | None = None,
    max_pages: int = 20,
) -> dict[str, object]:
    """Fetch every official live ``inquire-nccs`` US working-order page.

    ``TTTS3018R`` has no date filter: with ``OVRS_EXCG_CD=NASD`` its documented
    scope is all currently unfilled orders across NASDAQ, NYSE and AMEX. An
    empty result is authoritative only after ``rt_cd=0`` and every FK/NK200
    continuation page is consumed.
    """

    current = _kis_overseas_truth_now(now)
    if isinstance(max_pages, bool):
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth 최대 페이지 수가 올바르지 않습니다."
        )
    try:
        page_limit_value = Decimal(str(max_pages).strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth 최대 페이지 수가 올바르지 않습니다."
        ) from exc
    if (
        not page_limit_value.is_finite()
        or page_limit_value != page_limit_value.to_integral_value()
        or page_limit_value < 1
    ):
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth 최대 페이지 수는 1 이상이어야 합니다."
        )
    page_limit = int(page_limit_value)

    output: list[dict[str, object]] = []
    context_fk200 = ""
    context_nk200 = ""
    continuation = ""
    seen_keys: set[tuple[str, str]] = set()
    page_count = 0
    for _ in range(page_limit):
        response = send_prepared_request(
            build_kis_overseas_working_orders_request(
                access_token=access_token,
                context_fk200=context_fk200,
                context_nk200=context_nk200,
                continuation=continuation,
            )
        )
        payload = ensure_kis_payload_ok(
            response,
            scope="해외주식 미체결 주문",
        )
        if str(payload.get("rt_cd") or "").strip() != "0":
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 주문 API 조회 실패: rt_cd=0이 없어 "
                "성공 응답을 증명할 수 없습니다."
            )
        if "output" not in payload:
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 주문 API 조회 실패: output이 없어 "
                "빈 주문 목록을 증명할 수 없습니다."
            )
        page_rows = payload.get("output")
        if isinstance(page_rows, list):
            rows = page_rows
        elif isinstance(page_rows, dict) and page_rows:
            # The official sample explicitly wraps a singular output object.
            rows = [page_rows]
        else:
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 주문 API 조회 실패: output 형식이 "
                "공식 목록/단일행 형식이 아니거나 빈 객체라 부재를 "
                "증명할 수 없습니다."
            )
        for row in rows:
            if not isinstance(row, dict):
                raise BrokerNotReadyError(
                    "kis 해외주식 미체결 주문 API 조회 실패: 주문 행 "
                    "형식이 올바르지 않습니다."
                )
            output.append(dict(row))
        page_count += 1

        tr_cont = str(response.get("trCont") or "").strip().upper()
        if tr_cont not in {"", "D", "E", "M", "F"}:
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 주문 API 조회 실패: 알 수 없는 "
                f"연속조회 상태({tr_cont})입니다."
            )
        if tr_cont not in {"M", "F"}:
            return {
                "rt_cd": "0",
                "output": output,
                "page_count": page_count,
                "pagination_complete": True,
                "fetched_at": current.astimezone(timezone.utc)
                .isoformat()
                .replace("+00:00", "Z"),
            }
        next_fk200 = str(
            payload.get("ctx_area_fk200")
            or payload.get("CTX_AREA_FK200")
            or ""
        ).strip()
        next_nk200 = str(
            payload.get("ctx_area_nk200")
            or payload.get("CTX_AREA_NK200")
            or ""
        ).strip()
        next_key = (next_fk200, next_nk200)
        if not any(next_key) or next_key in seen_keys:
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 주문 API 조회 실패: 연속조회 키가 "
                "누락되었거나 반복되어 전체 주문 truth를 증명할 수 없습니다."
            )
        seen_keys.add(next_key)
        context_fk200 = next_fk200
        context_nk200 = next_nk200
        continuation = "N"
    raise BrokerNotReadyError(
        f"kis 해외주식 미체결 주문 API 조회 실패: {page_limit}페이지 "
        "안에 연속조회가 끝나지 않았습니다."
    )


def _kis_overseas_truth_decimal(
    row: dict[str, object],
    *keys: str,
    label: str,
    integral: bool,
) -> Decimal:
    raw = _kis_truth_value(row, *keys)
    if raw is None:
        raise BrokerNotReadyError(
            f"kis 해외주식 미체결 행에 {label} 값이 없습니다."
        )
    try:
        value = Decimal(str(raw).replace(",", "").strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            f"kis 해외주식 미체결 행의 {label} 형식이 올바르지 않습니다."
        ) from exc
    if (
        not value.is_finite()
        or value < 0
        or (integral and value != value.to_integral_value())
    ):
        raise BrokerNotReadyError(
            f"kis 해외주식 미체결 행의 {label} 값을 신뢰할 수 없습니다."
        )
    return value


def _kis_overseas_truth_occurred_at(
    order_date: str,
    order_time: str,
) -> str:
    try:
        local = datetime.strptime(
            f"{order_date}{order_time}",
            "%Y%m%d%H%M%S",
        ).replace(tzinfo=_KIS_NEW_YORK)
    except ValueError as exc:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 주문 일시가 올바르지 않습니다."
        ) from exc
    return local.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _normalize_kis_overseas_working_order_row(
    row: dict[str, object],
    *,
    observed_new_york_date: str,
) -> dict[str, object]:
    order_date = str(_kis_truth_value(row, "ord_dt") or "").strip()
    order_time = str(_kis_truth_value(row, "ord_tmd") or "").strip()
    organization_no = str(
        _kis_truth_value(row, "ord_gno_brno") or ""
    ).strip().upper()
    broker_order_id = str(_kis_truth_value(row, "odno") or "").strip()
    symbol = str(_kis_truth_value(row, "pdno") or "").strip().upper()
    exchange = str(
        _kis_truth_value(row, "ovrs_excg_cd") or ""
    ).strip().upper()
    currency = str(
        _kis_truth_value(row, "tr_crcy_cd") or ""
    ).strip().upper()
    try:
        canonical_order_date = datetime.strptime(
            order_date,
            "%Y%m%d",
        ).strftime("%Y%m%d")
    except ValueError as exc:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 주문일자가 올바르지 않습니다."
        ) from exc
    if canonical_order_date != order_date or order_date > observed_new_york_date:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 주문일자를 신뢰할 수 없습니다."
        )
    if len(order_time) != 6 or not order_time.isdigit():
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 주문시각 형식이 올바르지 않습니다."
        )
    if not organization_no:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행에 주문조직번호가 없습니다."
        )
    if not broker_order_id:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행에 공식 ODNO가 없습니다."
        )
    if not symbol:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행에 종목코드가 없습니다."
        )
    if exchange not in {"NASD", "NYSE", "AMEX"}:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 미국 거래소 코드를 확정할 수 없습니다."
        )
    if currency != "USD":
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 거래 통화가 USD가 아닙니다."
        )

    side_code = str(
        _kis_truth_value(row, "sll_buy_dvsn_cd") or ""
    ).strip()
    if side_code == "02":
        side = "BUY"
    elif side_code == "01":
        side = "SELL"
    else:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 매수·매도 코드를 확정할 수 없습니다."
        )

    requested = _kis_overseas_truth_decimal(
        row,
        "ft_ord_qty",
        label="주문수량",
        integral=True,
    )
    filled = _kis_overseas_truth_decimal(
        row,
        "ft_ccld_qty",
        label="누적체결수량",
        integral=True,
    )
    remaining = _kis_overseas_truth_decimal(
        row,
        "nccs_qty",
        label="미체결수량",
        integral=True,
    )
    order_price = _kis_overseas_truth_decimal(
        row,
        "ft_ord_unpr3",
        label="주문단가",
        integral=False,
    )
    average_fill_price = _kis_overseas_truth_decimal(
        row,
        "ft_ccld_unpr3",
        label="평균체결단가",
        integral=False,
    )
    if requested <= 0:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 주문수량은 0보다 커야 합니다."
        )
    if remaining <= 0:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 전용 응답에 양수 미체결수량이 없습니다."
        )
    if filled + remaining != requested:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행의 체결·미체결 합계가 주문수량과 "
            "일치하지 않습니다."
        )
    if filled > 0 and average_fill_price <= 0:
        raise BrokerNotReadyError(
            "kis 해외주식 부분체결 행에 양수 평균체결단가가 없습니다."
        )
    if filled == 0 and average_fill_price != 0:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 행에 체결 없이 평균체결단가가 있습니다."
        )

    broker_order_key = ":".join(
        (order_date, organization_no, broker_order_id, exchange, symbol)
    )
    state = "partially_filled" if filled > 0 else "accepted"
    return {
        "broker_id": "kis",
        "broker_order_id": broker_order_id,
        "broker_order_key": broker_order_key,
        "local_order_id": "",
        "correlation": "official-broker-order-id-only",
        "order_date": order_date,
        "order_time": order_time,
        "organization_no": organization_no,
        "symbol": symbol,
        "asset": "미국주식",
        "exchange": exchange,
        "currency": currency,
        "side": side,
        "requested_quantity": float(requested),
        "filled_quantity": float(filled),
        "remaining_quantity": float(remaining),
        "order_price": float(order_price),
        "average_fill_price": float(average_fill_price),
        "state": state,
        "terminal": False,
        "working": True,
        "occurred_at": _kis_overseas_truth_occurred_at(
            order_date,
            order_time,
        ),
        "source": "kis_overseas_inquire_nccs",
        "raw": dict(row),
    }


def normalize_kis_overseas_working_order_truth(
    payload: object,
) -> dict[str, object]:
    """Normalize a complete US working-order snapshot without local guesses."""

    data = payload if isinstance(payload, dict) else {}
    if data.get("pagination_complete") is not True:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 전체 페이지 완료 증거가 없습니다."
        )
    if str(data.get("rt_cd") or "").strip() != "0":
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth에 rt_cd=0 성공 증거가 없습니다."
        )
    fetched_at = str(data.get("fetched_at") or "").strip()
    if not fetched_at:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth에 조회 기준시각이 없습니다."
        )
    try:
        parsed_fetched_at = datetime.fromisoformat(
            fetched_at.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 조회 기준시각이 올바르지 않습니다."
        ) from exc
    if parsed_fetched_at.tzinfo is None or parsed_fetched_at.utcoffset() is None:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 조회 기준시각에 시간대가 없습니다."
        )
    observed_new_york_date = parsed_fetched_at.astimezone(
        _KIS_NEW_YORK
    ).strftime("%Y%m%d")
    observed_at = (
        parsed_fetched_at.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )

    raw_page_count = data.get("page_count")
    if isinstance(raw_page_count, bool):
        raw_page_count = None
    try:
        page_count_value = Decimal(str(raw_page_count).strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 페이지 수가 올바르지 않습니다."
        ) from exc
    if (
        not page_count_value.is_finite()
        or page_count_value != page_count_value.to_integral_value()
        or page_count_value < 1
    ):
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 완료 페이지 수가 올바르지 않습니다."
        )
    page_count = int(page_count_value)

    raw_rows = data.get("output")
    if not isinstance(raw_rows, list):
        raise BrokerNotReadyError(
            "kis 해외주식 미체결 truth의 output 형식이 올바르지 않습니다."
        )
    selected: dict[str, dict[str, object]] = {}
    for raw in raw_rows:
        if not isinstance(raw, dict):
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 truth에 비정상 주문 행이 있습니다."
            )
        current = _normalize_kis_overseas_working_order_row(
            raw,
            observed_new_york_date=observed_new_york_date,
        )
        key = str(current["broker_order_key"])
        previous = selected.get(key)
        if previous is not None and previous != current:
            raise BrokerNotReadyError(
                "kis 해외주식 미체결 truth에 같은 공식 주문키의 충돌하는 "
                "행이 있습니다."
            )
        selected[key] = current
    working_orders = sorted(
        selected.values(),
        key=lambda item: (
            str(item["order_time"]),
            str(item["broker_order_key"]),
        ),
    )
    order_id_counts: dict[str, int] = {}
    for order in working_orders:
        order_id = str(order["broker_order_id"])
        order_id_counts[order_id] = order_id_counts.get(order_id, 0) + 1
    ambiguous_order_ids = sorted(
        order_id
        for order_id, count in order_id_counts.items()
        if count > 1
    )
    absence_authoritative = not working_orders
    absence_authority_blockers = (
        [] if absence_authoritative else ["KIS_US_WORKING_ORDERS_PRESENT"]
    )
    return {
        "schema_version": KIS_OVERSEAS_WORKING_ORDER_TRUTH_SCHEMA,
        "broker_id": "kis",
        "market": "US",
        "complete": True,
        "pagination_complete": True,
        "as_of_new_york_date": observed_new_york_date,
        "page_count": page_count,
        "order_count": len(working_orders),
        "working_order_count": len(working_orders),
        "event_count": 0,
        "orders": working_orders,
        "working_orders": working_orders,
        "events": [],
        "ambiguous_broker_order_ids": ambiguous_order_ids,
        "correlation_policy": "official-broker-order-id-only",
        "query_scope": {
            "account_wide": True,
            "working_status": "active-unfilled",
            "date_filter": None,
            "exchange": "NASD-all-us-markets",
        },
        "account_wide_working_orders_authoritative": True,
        "accountWideWorkingOrdersAuthoritative": True,
        "absence_is_authoritative": absence_authoritative,
        "account_wide_absence_authoritative": absence_authoritative,
        "accountWideAbsenceAuthoritative": absence_authoritative,
        "absence_authority_blockers": absence_authority_blockers,
        "absenceAuthorityBlockers": absence_authority_blockers,
        "observed_at": observed_at,
    }


KIS_DOMESTIC_ORDER_TRUTH_SCHEMA = "kis-domestic-order-truth-v1"
_KIS_SEOUL = ZoneInfo("Asia/Seoul")


def kis_execution_lookback_days() -> int:
    """Return the bounded inclusive domestic execution-history window."""

    raw = os.getenv("KIS_EXECUTION_LOOKBACK_DAYS", "7").strip() or "7"
    try:
        value = int(raw)
    except ValueError as exc:
        raise BrokerNotReadyError(
            "KIS_EXECUTION_LOOKBACK_DAYS는 1~31 사이 정수여야 합니다."
        ) from exc
    if value < 1 or value > 31:
        raise BrokerNotReadyError(
            "KIS_EXECUTION_LOOKBACK_DAYS는 1~31 사이여야 합니다."
        )
    return value


def fetch_kis_domestic_order_truth(
    access_token: str,
    *,
    start_date: str,
    end_date: str,
    max_pages: int = 20,
) -> dict[str, object]:
    """Fetch every official ``inquire-daily-ccld`` continuation page.

    An absent order is meaningful only when the response is successful and
    every page has been consumed.  Broken or repeated context keys therefore
    fail the complete snapshot instead of publishing a partial order list.
    Every request still goes through ``send_prepared_request`` and thus the
    shared KIS account/app-key REST limiter.
    """

    from .kis_domestic_functional_get_client import kis_domestic_functional_account_fingerprint

    output1: list[dict[str, object]] = []
    context_fk100 = ""
    context_nk100 = ""
    continuation = ""
    seen_keys: set[tuple[str, str]] = set()
    account_fingerprint = ""
    page_count = 0
    for _ in range(max(1, int(max_pages))):
        prepared = build_kis_domestic_execution_request(
            access_token=access_token,
            start_date=start_date,
            end_date=end_date,
            context_fk100=context_fk100,
            context_nk100=context_nk100,
            continuation=continuation,
        )
        query = prepared.query or {}
        cano, product = str(query.get("CANO") or ""), str(query.get("ACNT_PRDT_CD") or "")
        fingerprint = ""
        if (prepared.can_send and prepared.headers.get("tr_id") == "TTTC0081R"
                and prepared.url.startswith(f"{KIS_LIVE_BASE_URL}{prepared.endpoint}?")):
            fingerprint = kis_domestic_functional_account_fingerprint(cano, product)
        if page_count and fingerprint != account_fingerprint:
            raise BrokerNotReadyError("KIS 국내주식 주문·체결 조회 중 계좌가 변경됐습니다.")
        account_fingerprint = fingerprint
        response = send_prepared_request(prepared)
        payload = ensure_kis_payload_ok(response, scope="국내주식 주문·체결")
        if str(payload.get("rt_cd") or "").strip() != "0":
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 API 조회 실패: rt_cd=0이 없어 "
                "성공 응답을 증명할 수 없습니다."
            )
        if "output1" not in payload:
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 API 조회 실패: output1이 없어 "
                "빈 주문 목록을 증명할 수 없습니다."
            )
        page_rows = payload.get("output1")
        rows = (
            page_rows
            if isinstance(page_rows, list)
            else [page_rows]
            if isinstance(page_rows, dict)
            else None
        )
        if rows is None:
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 API 조회 실패: output1 형식이 "
                "올바르지 않습니다."
            )
        for row in rows:
            if not isinstance(row, dict):
                raise BrokerNotReadyError(
                    "kis 국내주식 주문·체결 API 조회 실패: 주문 행 형식이 "
                    "올바르지 않습니다."
                )
            if fingerprint and any(
                value not in (None, "", expected)
                for name, expected in (("cano", cano), ("acnt_prdt_cd", product))
                for key, value in row.items() if isinstance(key, str) and key.lower() == name
            ):
                raise BrokerNotReadyError("KIS 국내주식 주문·체결 응답 계좌가 조회 계좌와 일치하지 않습니다.")
            output1.append(dict(row))
        page_count += 1

        tr_cont = str(response.get("trCont") or "").strip().upper()
        if tr_cont not in {"", "D", "E", "M", "F"}:
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 API 조회 실패: 알 수 없는 "
                f"연속조회 상태({tr_cont})입니다."
            )
        if tr_cont not in {"M", "F"}:
            return {
                "rt_cd": "0",
                "output1": output1,
                "query_start_date": str(start_date),
                "query_end_date": str(end_date),
                "page_count": page_count,
                "pagination_complete": True,
                "portfolio_account_fingerprint": account_fingerprint,
            }
        next_fk100 = str(
            payload.get("ctx_area_fk100")
            or payload.get("CTX_AREA_FK100")
            or ""
        ).strip()
        next_nk100 = str(
            payload.get("ctx_area_nk100")
            or payload.get("CTX_AREA_NK100")
            or ""
        ).strip()
        next_key = (next_fk100, next_nk100)
        if not any(next_key) or next_key in seen_keys:
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 API 조회 실패: 연속조회 키가 "
                "누락되었거나 반복되어 전체 주문 truth를 증명할 수 없습니다."
            )
        seen_keys.add(next_key)
        context_fk100 = next_fk100
        context_nk100 = next_nk100
        continuation = "N"
    raise BrokerNotReadyError(
        f"kis 국내주식 주문·체결 API 조회 실패: {max_pages}페이지 안에 "
        "연속조회가 끝나지 않았습니다."
    )


def _kis_truth_value(row: dict[str, object], *keys: str) -> object | None:
    for key in keys:
        for candidate in (key, key.upper()):
            if candidate in row and row[candidate] not in (None, ""):
                return row[candidate]
    return None


def _kis_truth_decimal(
    row: dict[str, object],
    *keys: str,
    label: str,
    required: bool = True,
) -> Decimal:
    raw = _kis_truth_value(row, *keys)
    if raw is None:
        if not required:
            return Decimal("0")
        raise BrokerNotReadyError(
            f"kis 국내주식 주문·체결 행에 {label} 값이 없습니다."
        )
    try:
        value = Decimal(str(raw).replace(",", "").strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            f"kis 국내주식 주문·체결 행의 {label} 형식이 올바르지 않습니다."
        ) from exc
    if (
        not value.is_finite()
        or value < 0
        or value != value.to_integral_value()
    ):
        raise BrokerNotReadyError(
            f"kis 국내주식 주문·체결 행의 {label} 수량을 신뢰할 수 없습니다."
        )
    return value


def _kis_truth_price(
    row: dict[str, object],
    *,
    filled: Decimal,
) -> Decimal:
    for keys in (
        ("avg_prvs",),
        ("avg_ccld_unpr",),
        ("ccld_unpr",),
    ):
        raw = _kis_truth_value(row, *keys)
        if raw is None:
            continue
        try:
            price = Decimal(str(raw).replace(",", "").strip())
        except (InvalidOperation, ValueError):
            continue
        if price.is_finite() and price > 0:
            return price
    amount_raw = _kis_truth_value(row, "tot_ccld_amt")
    if amount_raw is not None and filled > 0:
        try:
            amount = Decimal(str(amount_raw).replace(",", "").strip())
        except (InvalidOperation, ValueError):
            amount = Decimal("0")
        if amount.is_finite() and amount > 0:
            return amount / filled
    if filled > 0:
        raise BrokerNotReadyError(
            "kis 국내주식 체결 행에 양수 평균 체결가가 없어 fill truth를 "
            "확정할 수 없습니다."
        )
    return Decimal("0")


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _kis_truth_occurred_at(order_date: str, order_time: str) -> str:
    normalized_time = order_time if len(order_time) == 6 else "000000"
    try:
        local = datetime.strptime(
            f"{order_date}{normalized_time}",
            "%Y%m%d%H%M%S",
        ).replace(tzinfo=_KIS_SEOUL)
    except ValueError as exc:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행의 주문 일시가 올바르지 않습니다."
        ) from exc
    return local.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _kis_truth_query_window(data: dict[str, object]) -> tuple[str, str]:
    start = str(data.get("query_start_date") or "").strip()
    end = str(data.get("query_end_date") or "").strip()
    for value, label in ((start, "시작일"), (end, "종료일")):
        try:
            normalized = datetime.strptime(value, "%Y%m%d").strftime("%Y%m%d")
        except ValueError as exc:
            raise BrokerNotReadyError(
                f"kis 국내주식 주문·체결 truth의 조회 {label}이 올바르지 않습니다."
            ) from exc
        if normalized != value:
            raise BrokerNotReadyError(
                f"kis 국내주식 주문·체결 truth의 조회 {label} 형식이 올바르지 않습니다."
            )
    if start > end:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth의 조회 시작일이 종료일보다 늦습니다."
        )
    return start, end


def _normalize_kis_domestic_truth_row(
    row: dict[str, object],
) -> dict[str, object]:
    order_date = str(_kis_truth_value(row, "ord_dt") or "").strip()
    broker_order_id = str(_kis_truth_value(row, "odno") or "").strip()
    organization_no = str(
        _kis_truth_value(
            row,
            "ord_gno_brno",
            "krx_fwdg_ord_orgno",
        )
        or ""
    ).strip().upper()
    symbol_text = str(_kis_truth_value(row, "pdno") or "").strip().upper()
    if not broker_order_id:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행에 공식 ODNO가 없습니다."
        )
    if not organization_no:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행에 주문조직번호가 없어 공식 주문 "
            "식별자를 확정할 수 없습니다."
        )
    if not symbol_text:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행에 종목코드가 없습니다."
        )
    if len(order_date) != 8 or not order_date.isdigit():
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행에 유효한 주문일자가 없습니다."
        )
    side_code = str(
        _kis_truth_value(row, "sll_buy_dvsn_cd") or ""
    ).strip().upper()
    side_name = str(
        _kis_truth_value(row, "sll_buy_dvsn_cd_name") or ""
    ).strip().upper()
    if side_code in {"02", "BUY", "B"} or side_name in {"매수", "BUY"}:
        side = "BUY"
    elif side_code in {"01", "SELL", "S"} or side_name in {"매도", "SELL"}:
        side = "SELL"
    else:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행의 매수·매도 구분을 확정할 수 없습니다."
        )

    requested = _kis_truth_decimal(row, "ord_qty", label="주문수량")
    filled = _kis_truth_decimal(row, "tot_ccld_qty", label="누적체결수량")
    remaining = _kis_truth_decimal(row, "rmn_qty", label="미체결수량")
    rejected = _kis_truth_decimal(
        row,
        "rjct_qty",
        label="거부수량",
        required=False,
    )
    canceled = _kis_truth_decimal(
        row,
        "cncl_cfrm_qty",
        "cnc_cfrm_qty",
        label="취소확인수량",
        required=False,
    )
    if requested <= 0:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행의 주문수량은 0보다 커야 합니다."
        )
    if any(value > requested for value in (filled, remaining, rejected, canceled)):
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행의 상태 수량이 주문수량을 초과합니다."
        )
    cancel_flag_text = str(
        _kis_truth_value(row, "cncl_yn") or ""
    ).strip().upper()
    cancel_flag = cancel_flag_text in {"Y", "1", "TRUE"}
    tolerance = Decimal("0")
    if filled == requested and remaining == tolerance:
        if canceled > tolerance or rejected > tolerance or cancel_flag:
            raise BrokerNotReadyError(
                "kis 국내주식 완전체결 행에 취소·거부 상태가 함께 있어 "
                "수량 truth를 확정할 수 없습니다."
            )
        state = "filled"
    elif rejected > tolerance:
        if (
            cancel_flag
            or canceled > tolerance
            or filled + rejected != requested
            or remaining != tolerance
        ):
            raise BrokerNotReadyError(
                "kis 국내주식 거부 행의 체결·거부·미체결 수량 상태가 "
                "일관되지 않습니다."
            )
        state = "rejected"
    elif cancel_flag or canceled > tolerance:
        if (
            rejected > tolerance
            or remaining != tolerance
            or filled + canceled != requested
        ):
            raise BrokerNotReadyError(
                "kis 국내주식 취소 행의 체결·취소·미체결 수량이 일치하지 "
                "않습니다."
            )
        state = "canceled"
    else:
        if (
            rejected > tolerance
            or canceled > tolerance
            or filled + remaining != requested
        ):
            raise BrokerNotReadyError(
                "kis 국내주식 주문 행의 체결·미체결 합계가 주문수량과 "
                "일치하지 않습니다."
            )
        state = "partially_filled" if filled > tolerance else "accepted"

    price = _kis_truth_price(row, filled=filled)
    order_time = "".join(
        character
        for character in str(_kis_truth_value(row, "ord_tmd") or "")
        if character.isdigit()
    )
    if len(order_time) != 6:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 행의 주문시각 형식이 올바르지 않습니다."
        )
    occurred_at = _kis_truth_occurred_at(order_date, order_time)
    broker_order_key = ":".join(
        (order_date, organization_no, broker_order_id)
    )
    symbol = kis_symbol(symbol_text)
    return {
        "broker_id": "kis",
        "broker_order_id": broker_order_id,
        "broker_order_key": broker_order_key,
        "local_order_id": "",
        "correlation": "official-broker-order-id-only",
        "order_date": order_date,
        "order_time": order_time,
        "organization_no": organization_no,
        "symbol": symbol,
        "asset": "한국주식/ETF",
        "side": side,
        "requested_quantity": float(requested),
        "filled_quantity": float(filled),
        "remaining_quantity": float(remaining),
        "canceled_quantity": float(canceled),
        "rejected_quantity": float(rejected),
        "average_fill_price": float(price),
        "state": state,
        "terminal": state in {"filled", "canceled", "rejected"},
        "occurred_at": occurred_at,
        "source": "kis_inquire_daily_ccld",
        "raw": dict(row),
    }


def _kis_truth_progresses(
    previous: dict[str, object],
    current: dict[str, object],
) -> bool:
    """Return whether ``current`` is a monotonic official order revision."""

    immutable = (
        "broker_order_id",
        "broker_order_key",
        "symbol",
        "side",
        "requested_quantity",
    )
    if any(previous.get(key) != current.get(key) for key in immutable):
        return False
    previous_filled = Decimal(str(previous["filled_quantity"]))
    current_filled = Decimal(str(current["filled_quantity"]))
    previous_remaining = Decimal(str(previous["remaining_quantity"]))
    current_remaining = Decimal(str(current["remaining_quantity"]))
    if current_filled < previous_filled or current_remaining > previous_remaining:
        return False
    if current_filled == previous_filled and current_remaining == previous_remaining:
        if (
            previous_filled > 0
            and previous.get("average_fill_price")
            != current.get("average_fill_price")
        ):
            return False
        rank = {
            "accepted": 0,
            "partially_filled": 1,
            "canceled": 2,
            "rejected": 2,
            "filled": 3,
        }
        previous_state = str(previous.get("state"))
        current_state = str(current.get("state"))
        previous_rank = rank.get(previous_state, -1)
        current_rank = rank.get(current_state, -1)
        return (
            current_rank > previous_rank
            or (
                current_rank == previous_rank
                and current_state == previous_state
            )
        )
    return True


def _kis_truth_events(order: dict[str, object]) -> list[dict[str, object]]:
    key = str(order["broker_order_key"])
    filled = Decimal(str(order["filled_quantity"]))
    price = Decimal(str(order["average_fill_price"]))
    state = str(order["state"])
    base_raw = {
        "raw_type": "kis_domestic_execution_rest_truth",
        "source": "kis_inquire_daily_ccld",
        "truth_schema_version": KIS_DOMESTIC_ORDER_TRUTH_SCHEMA,
        "official_truth_complete": True,
        "broker_order_key": key,
        "order_date": order["order_date"],
        "order_time": order["order_time"],
        "organization_no": order["organization_no"],
        "requested_quantity": order["requested_quantity"],
        "remaining_quantity": order["remaining_quantity"],
        "canceled_quantity": order["canceled_quantity"],
        "rejected_quantity": order["rejected_quantity"],
        "quantity_mode": "cumulative",
        "cumulative_quantity": order["filled_quantity"],
        "cumulative_average_price": order["average_fill_price"],
        "cost_status": "UNKNOWN",
    }

    def event(
        event_id: str,
        event_state: str,
        quantity: Decimal,
        event_price: Decimal,
    ) -> dict[str, object]:
        return {
            "event_id": event_id,
            "broker_id": "kis",
            "order_id": "",
            "broker_order_id": order["broker_order_id"],
            "broker_order_key": key,
            "symbol": order["symbol"],
            "side": order["side"],
            "quantity": float(quantity),
            "price": float(event_price),
            "fee": 0.0,
            "state": event_state,
            "occurred_at": order["occurred_at"],
            # The shared BrokerExecutionEvent contract currently reads the
            # camel-case spelling. Preserve both at this adapter boundary so
            # durable KIS REST events never lose their official order time.
            "occurredAt": order["occurred_at"],
            **base_raw,
        }

    events: list[dict[str, object]] = []
    if filled > 0:
        fill_state = "filled" if state == "filled" else "partially_filled"
        events.append(
            event(
                f"kis-rest:{key}:fill:{_decimal_text(filled)}",
                fill_state,
                filled,
                price,
            )
        )
    if state in {"accepted", "canceled", "rejected"}:
        status_signature = hashlib.sha256(
            json.dumps(
                {
                    "state": state,
                    "filled": order["filled_quantity"],
                    "remaining": order["remaining_quantity"],
                    "canceled": order["canceled_quantity"],
                    "rejected": order["rejected_quantity"],
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()[:16]
        status_event = event(
            f"kis-rest:{key}:status:{state}:{status_signature}",
            # The shared normalizer maps broker NEW -> ACKNOWLEDGED. It does
            # not accept an adapter-specific ACCEPTED literal directly.
            "new" if state == "accepted" else state,
            Decimal("0"),
            Decimal("0"),
        )
        # A terminal status is not itself a cumulative fill.  The preceding
        # fill event carries that watermark and must be applied first.
        status_event["quantity_mode"] = "delta"
        status_event["quantity"] = 0.0
        events.append(status_event)
    return events


def kis_portfolio_truth_events(orders: list[dict[str, object]], account_fingerprint: str) -> list[dict[str, Any]]:
    """Keep account and exact decimal evidence for each composite order."""
    result = []
    for order in orders:
        raw = order["raw"]
        filled = _kis_truth_decimal(raw, "tot_ccld_qty", label="누적체결수량")
        requested = _kis_truth_decimal(raw, "ord_qty", label="주문수량")
        average = _kis_truth_price(raw, filled=filled)
        notional = _kis_truth_value(raw, "tot_ccld_amt")
        if notional is not None and filled:
            try:
                notional = Decimal(str(notional).replace(",", "").strip())
            except InvalidOperation as exc:
                raise ValueError("KIS 누적 체결 금액을 신뢰할 수 없습니다.") from exc
            if not notional.is_finite() or notional <= 0:
                raise ValueError("KIS 누적 체결 금액을 신뢰할 수 없습니다.")
        else:
            notional = filled * average
        for event in _kis_truth_events(order):
            cumulative = event["quantity_mode"] == "cumulative"
            if not cumulative and event["state"] not in {"canceled", "rejected"}:
                continue
            result.append({
                **{key: event[key] for key in ("event_id", "broker_id", "broker_order_id", "broker_order_key",
                                               "symbol", "side", "state", "occurred_at")},
                "event_id": f"kis-rest:{event['broker_order_key']}:fill:{_decimal_text(filled)}" if cumulative else event["event_id"],
                "account_fingerprint": account_fingerprint,
                "requested_quantity": _decimal_text(requested),
                "quantity_mode": event["quantity_mode"],
                "quantity": _decimal_text(filled) if cumulative else "0",
                "price": _decimal_text(average) if cumulative else "0",
                "cumulative_notional": _decimal_text(notional) if cumulative else "0",
            })
    return result


def normalize_kis_domestic_order_truth(
    payload: object,
) -> dict[str, object]:
    """Normalize a complete official order snapshot without local guesses."""

    data = payload if isinstance(payload, dict) else {}
    if data.get("pagination_complete") is not True:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth의 전체 페이지 완료 증거가 없습니다."
        )
    if str(data.get("rt_cd") or "").strip() != "0":
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth에 rt_cd=0 성공 증거가 없습니다."
        )
    query_start_date, query_end_date = _kis_truth_query_window(data)
    raw_page_count = data.get("page_count")
    if isinstance(raw_page_count, bool):
        raw_page_count = None
    try:
        page_count_value = Decimal(str(raw_page_count).strip())
    except (InvalidOperation, ValueError) as exc:
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth의 페이지 수가 올바르지 않습니다."
        ) from exc
    if (
        not page_count_value.is_finite()
        or page_count_value != page_count_value.to_integral_value()
        or page_count_value < 1
    ):
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth의 완료 페이지 수가 올바르지 않습니다."
        )
    page_count = int(page_count_value)
    raw_rows = data.get("output1")
    if not isinstance(raw_rows, list):
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth의 output1 형식이 올바르지 않습니다."
        )
    selected: dict[str, dict[str, object]] = {}
    for raw in raw_rows:
        if not isinstance(raw, dict):
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 truth에 비정상 주문 행이 있습니다."
            )
        current = _normalize_kis_domestic_truth_row(raw)
        if not query_start_date <= str(current["order_date"]) <= query_end_date:
            raise BrokerNotReadyError(
                "kis 국내주식 주문·체결 truth에 조회 범위 밖 주문일자가 "
                "포함되어 있습니다."
            )
        key = str(current["broker_order_key"])
        previous = selected.get(key)
        if previous is None or previous == current:
            selected[key] = current
            continue
        if _kis_truth_progresses(previous, current):
            selected[key] = current
            continue
        if _kis_truth_progresses(current, previous):
            continue
        raise BrokerNotReadyError(
            "kis 국내주식 주문·체결 truth에 같은 공식 주문키의 충돌하는 "
            "행이 있습니다."
        )
    orders = sorted(
        selected.values(),
        key=lambda item: (
            str(item["order_date"]),
            str(item["order_time"]),
            str(item["broker_order_key"]),
        ),
    )
    order_id_counts: dict[str, int] = {}
    for order in orders:
        order_id = str(order["broker_order_id"])
        order_id_counts[order_id] = order_id_counts.get(order_id, 0) + 1
    ambiguous_order_ids = sorted(
        order_id
        for order_id, count in order_id_counts.items()
        if count > 1
    )
    # The current OMS key is the official ODNO.  If KIS reused an ODNO inside
    # the bounded history window, emitting either row would let a consumer
    # bind it to the wrong local order.  Keep both rows in authoritative truth
    # but withhold events until order date/branch is supplied explicitly.
    events = [
        event
        for order in orders
        if str(order["broker_order_id"]) not in ambiguous_order_ids
        for event in _kis_truth_events(order)
    ]
    return {
        "schema_version": KIS_DOMESTIC_ORDER_TRUTH_SCHEMA,
        "broker_id": "kis",
        "market": "KR",
        "complete": True,
        "pagination_complete": True,
        "query_start_date": query_start_date,
        "query_end_date": query_end_date,
        "page_count": page_count,
        "order_count": len(orders),
        "event_count": len(events),
        "orders": orders,
        "events": events,
        "portfolio_account_fingerprint": data.get("portfolio_account_fingerprint", ""),
        "ambiguous_broker_order_ids": ambiguous_order_ids,
        "correlation_policy": "official-broker-order-id-only",
        "absence_is_authoritative": True,
    }


def lookup_kis_domestic_order_truth(
    truth: object,
    *,
    broker_order_id: str,
    order_date: str = "",
    organization_no: str = "",
) -> dict[str, object]:
    """Resolve one restart/ambiguous-POST order by official identity only.

    KIS domestic cash orders do not expose a caller-provided idempotency key.
    When a POST response is lost there is consequently no safe automatic
    symbol/time/quantity match.  Returning ``UNRESOLVED`` for a missing ODNO
    makes that limitation explicit while still exposing the complete official
    order truth to the recovery workflow/operator.
    """

    data = truth if isinstance(truth, dict) else {}
    if (
        data.get("complete") is not True
        or data.get("pagination_complete") is not True
        or data.get("schema_version") != KIS_DOMESTIC_ORDER_TRUTH_SCHEMA
    ):
        raise BrokerNotReadyError(
            "완전한 KIS 국내주식 주문·체결 truth가 아니므로 주문을 "
            "대조할 수 없습니다."
        )
    rows = data.get("orders")
    if not isinstance(rows, list):
        raise BrokerNotReadyError(
            "KIS 국내주식 주문·체결 truth의 orders 형식이 올바르지 않습니다."
        )
    normalized_id = str(broker_order_id or "").strip()
    normalized_date = str(order_date or "").strip()
    normalized_branch = str(organization_no or "").strip().upper()
    if not normalized_id:
        return {
            "status": "UNRESOLVED",
            "matched": False,
            "absence_authoritative": False,
            "reason": (
                "KIS POST 응답에서 공식 ODNO를 받지 못했습니다. 종목·수량·"
                "시각 근접값으로 주문을 자동 귀속하지 않습니다."
            ),
            "order": None,
            "unmatched_official_order_count": len(rows),
        }
    query_start_date, query_end_date = _kis_truth_query_window(data)
    if normalized_date:
        try:
            parsed_order_date = datetime.strptime(
                normalized_date,
                "%Y%m%d",
            ).strftime("%Y%m%d")
        except ValueError:
            parsed_order_date = ""
        if (
            parsed_order_date != normalized_date
            or not query_start_date <= normalized_date <= query_end_date
        ):
            return {
                "status": "UNRESOLVED",
                "matched": False,
                "absence_authoritative": False,
                "reason": (
                    "주문일자가 완전 조회 범위 밖이거나 형식이 올바르지 않아 "
                    "KIS 주문 부재를 확정할 수 없습니다."
                ),
                "order": None,
                "unmatched_official_order_count": len(rows),
            }
    matches = [
        dict(row)
        for row in rows
        if isinstance(row, dict)
        and str(row.get("broker_order_id") or "").strip() == normalized_id
        and (
            not normalized_date
            or str(row.get("order_date") or "").strip() == normalized_date
        )
        and (
            not normalized_branch
            or str(row.get("organization_no") or "").strip().upper()
            == normalized_branch
        )
    ]
    if len(matches) == 1:
        return {
            "status": "MATCHED",
            "matched": True,
            "absence_authoritative": False,
            "reason": "공식 KIS 주문 식별자로 정확히 대조했습니다.",
            "order": matches[0],
            "unmatched_official_order_count": max(0, len(rows) - 1),
        }
    if not matches:
        return {
            "status": "ABSENT",
            "matched": False,
            "absence_authoritative": True,
            "reason": "완전한 KIS 조회 범위에 해당 공식 주문 식별자가 없습니다.",
            "order": None,
            "unmatched_official_order_count": len(rows),
        }
    return {
        "status": "AMBIGUOUS",
        "matched": False,
        "absence_authoritative": False,
        "reason": (
            "같은 ODNO가 여러 주문일/지점에 존재합니다. 주문일자와 "
            "주문조직번호를 함께 제공해야 합니다."
        ),
        "order": None,
        "candidate_count": len(matches),
        "unmatched_official_order_count": len(rows),
    }


def broker_snapshot_events(accounts: list[dict[str, object]], positions: list[dict[str, object]]) -> list[dict[str, object]]:
    occurred_at = now_datetime_text()
    events: list[dict[str, object]] = []
    for account in accounts:
        cash = numeric_value(str(account.get("broker_cash")), math.nan)
        if not math.isfinite(cash):
            # No cash observation to write, even if equity is known.
            continue
        broker_id = str(account.get("broker_id") or "kis")
        account_name = str(account.get("account") or broker_id)
        currency = str(account.get("currency") or "KRW")
        events.append(
            {
                "event_id": f"{broker_id}:account:{account_name}:{currency}:{occurred_at}",
                "broker_id": broker_id,
                "order_id": "",
                "broker_order_id": "",
                "symbol": "",
                "side": "",
                "quantity": 0.0,
                "price": cash,
                "state": "account_snapshot",
                "occurred_at": occurred_at,
                "account": account_name,
                "currency": currency,
                "cash": cash,
                "detail": account.get("detail", ""),
            }
        )

    for position in positions:
        broker_id = str(position.get("broker_id") or "kis")
        symbol = str(position.get("symbol") or "")
        position_side = str(
            position.get("position_side")
            or position.get("positionSide")
            or ""
        ).strip().upper()
        qty = numeric_value(position.get("broker_qty"), 0.0)
        value = numeric_value(position.get("broker_value"), 0.0)
        events.append(
            {
                "event_id": (
                    f"{broker_id}:position:{symbol}:"
                    f"{position_side or 'NET'}:{occurred_at}"
                ),
                "broker_id": broker_id,
                "order_id": "",
                "broker_order_id": "",
                "symbol": symbol,
                "side": "",
                "quantity": qty,
                "price": value,
                "state": "position_snapshot",
                "occurred_at": occurred_at,
                "asset": position.get("asset", ""),
                "currency": position.get("currency", ""),
                "position_side": position_side,
                "positionSide": position_side,
                "detail": position.get("detail", ""),
            }
        )
    return events


def _spot_cash_observation(
    rows: list, asset_key: str, currency: str, free_key: str,
) -> dict[str, object]:
    """Reconciliation includes locked cash. Neither balance is a valuation of the portfolio."""
    result = {"broker_cash": None, "available_cash": None, "broker_equity": None,
              "valuation_complete": False, "valuation_basis": "unavailable"}
    matches = []
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get(asset_key), str):
            return result
        if row[asset_key].strip().upper() == currency:
            matches.append(row)
    if len(matches) != 1:
        return result
    amounts = []
    for key in (free_key, "locked"):
        text = str(matches[0].get(key)).strip()
        if not re.fullmatch(r"[+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", text):
            return result
        try:
            amount = Decimal(text)
        except ArithmeticError:
            return result
        if not math.isfinite(float(amount)) or (amount and not float(amount)):
            return result
        amounts.append(amount)
    free, locked = amounts
    total = float(free + locked)
    if math.isfinite(total):
        result.update(broker_cash=total, available_cash=float(free), valuation_basis="cash_only")
    return result


def parse_binance_accounts(payload: object) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    balances = data.get("balances")
    rows = balances if isinstance(balances, list) else []
    cash = _spot_cash_observation(rows, "asset", "USDT", "free")
    return [
        {
            "broker_id": "binance",
            "broker_name": "Binance API",
            "account": "Binance Spot",
            "currency": "USDT",
            **cash,
            "detail": ("바이낸스 USDT 예수금에 잠긴 금액이 포함됩니다. 보유 자산을 포함한 총평가액은 미확인입니다."
                       if cash["broker_cash"] is not None else "바이낸스 USDT 가용·잠금 잔고 확인이 필요합니다."),
        }
    ]


def parse_binance_positions(payload: object, *, include_other_stablecoins: bool = False) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    balances = data.get("balances")
    rows = balances if isinstance(balances, list) else []
    cash_assets = {"USDT"} if include_other_stablecoins else {"USDT", "USDC", "BUSD", "FDUSD", "TUSD"}
    positions: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        asset = str(row.get("asset") or "").upper()
        qty = first_numeric(row, "free") + first_numeric(row, "locked")
        if not asset or asset in cash_assets or qty <= 0:
            continue
        positions.append(
            {
                "symbol": asset,
                "asset": "코인",
                "broker_id": "binance",
                "broker_name": "Binance API",
                "currency": asset,
                "broker_qty": qty,
                "broker_value": 0.0,
                "average_price": 0.0,
                "current_price": 0.0,
                "valuation_basis": "unavailable",
                "detail": "Binance spot balance입니다.",
            }
        )
    return positions


def parse_binance_futures_accounts(
    payload: object,
) -> list[dict[str, object]]:
    data = payload if isinstance(payload, dict) else {}
    assets = data.get("assets")
    rows = assets if isinstance(assets, list) else []
    usdt = next(
        (
            row
            for row in rows
            if isinstance(row, dict)
            and str(row.get("asset") or "").upper() == "USDT"
        ),
        {},
    )
    available = first_numeric(
        usdt,
        "availableBalance",
        "marginBalance",
        "walletBalance",
        default=first_numeric(
            data,
            "availableBalance",
            "totalMarginBalance",
            "totalWalletBalance",
        ),
    )
    return [
        {
            "broker_id": "binance-futures",
            "broker_name": "Binance USD-M Futures",
            "account": "Binance USD-M Futures",
            "currency": "USDT",
            "broker_cash": available,
            "wallet_balance": first_numeric(
                usdt,
                "walletBalance",
                default=first_numeric(data, "totalWalletBalance"),
            ),
            "margin_balance": first_numeric(
                usdt,
                "marginBalance",
                default=first_numeric(data, "totalMarginBalance"),
            ),
            "broker_equity": first_numeric(
                usdt,
                "marginBalance",
                "walletBalance",
                default=first_numeric(
                    data,
                    "totalMarginBalance",
                    "totalWalletBalance",
                    default=available,
                ),
            ),
            "valuation_basis": "margin_balance",
            "detail": "Binance Futures signed account endpoint 조회 결과입니다.",
        }
    ]


def parse_binance_futures_positions(
    payload: object,
) -> list[dict[str, object]]:
    if isinstance(payload, dict):
        raw_positions = payload.get("positions")
        rows = (
            raw_positions
            if isinstance(raw_positions, list)
            else [payload]
            if payload.get("symbol")
            else []
        )
    else:
        rows = payload if isinstance(payload, list) else []
    positions: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        symbol = first_text(row, "symbol").strip().upper()
        if not symbol:
            continue
        position_side = first_text(
            row,
            "positionSide",
            default="BOTH",
        ).strip().upper()
        raw_quantity = first_numeric(row, "positionAmt")
        if position_side == "SHORT":
            quantity = -abs(raw_quantity)
        elif position_side == "LONG":
            quantity = abs(raw_quantity)
        else:
            quantity = raw_quantity
        if abs(quantity) <= 1e-12:
            continue
        mark_price = first_numeric(row, "markPrice")
        notional = first_numeric(row, "notional")
        positions.append(
            {
                "symbol": symbol,
                "asset": "코인 USD-M 선물",
                "broker_id": "binance-futures",
                "broker_name": "Binance USD-M Futures",
                "currency": "USDT",
                "broker_qty": quantity,
                "broker_value": (
                    abs(notional)
                    if notional
                    else abs(quantity * mark_price)
                ),
                "average_price": first_numeric(row, "entryPrice"),
                "current_price": mark_price,
                "valuation_basis": "market_notional",
                "position_side": position_side,
                "positionSide": position_side,
                "unrealized_profit": first_numeric(
                    row,
                    "unRealizedProfit",
                    "unrealizedProfit",
                ),
                "liquidation_price": first_numeric(
                    row,
                    "liquidationPrice",
                ),
                "leverage": first_numeric(row, "leverage"),
                "margin_type": first_text(
                    row,
                    "marginType",
                    default="",
                ).upper(),
                "detail": (
                    f"Binance Futures {position_side} "
                    f"positionAmt={quantity:g}"
                ),
            }
        )
    return positions


def normalize_binance_futures_symbol_config(
    payload: object,
    symbol: str,
) -> dict[str, object]:
    rows = payload if isinstance(payload, list) else [payload]
    normalized_symbol = (
        str(symbol or "").strip().upper().removesuffix(".PERP").replace("-", "")
    )
    row = next(
        (
            item
            for item in rows
            if isinstance(item, dict)
            and str(item.get("symbol") or "").upper() == normalized_symbol
        ),
        {},
    )
    return {
        "symbol": normalized_symbol,
        "margin_type": first_text(
            row,
            "marginType",
            default="",
        ).upper(),
        "leverage": first_numeric(row, "leverage"),
        "max_notional": first_numeric(
            row,
            "maxNotionalValue",
            "maxNotional",
        ),
    }


def validate_binance_futures_execution_policy(
    intent: dict[str, object],
    symbol_config: dict[str, object],
) -> None:
    if intent.get("risk_reducing") is True:
        return
    if intent.get("expected_leverage") is not None:
        try:
            expected = Decimal(str(intent["expected_leverage"]))
            observed = Decimal(str(symbol_config.get("leverage")))
            if (isinstance(intent["expected_leverage"], bool) or not expected.is_finite()
                    or expected < 1 or expected != expected.to_integral_value() or expected != observed):
                raise ValueError
        except (InvalidOperation, ValueError, TypeError):
            raise BrokerNotReadyError("FUTURES_EXACT_LEVERAGE_CHANGED") from None
    raw_policy = intent.get("futures_execution_policy")
    policy = (
        dict(raw_policy)
        if isinstance(raw_policy, dict)
        else {
            "marginMode": str(
                intent.get("required_margin_type")
                or intent.get("requiredMarginType")
                or "ISOLATED"
            ),
            "maxLeverageMultiplier": numeric_value(
                intent.get("max_leverage") or intent.get("maxLeverage"),
                1.0,
            ),
            "perTradeRiskPercent": numeric_value(
                intent.get("per_trade_risk_pct"),
                0.5,
            ),
            "maxNotionalPercent": numeric_value(
                intent.get("max_notional_pct"),
                10.0,
            ),
        }
    )
    assessment = compare_futures_policy_to_broker(
        policy,
        {
            "marginType": symbol_config.get("margin_type"),
            "leverage": symbol_config.get("leverage"),
        },
    )
    if assessment.get("compliant") is not True:
        raise BrokerNotReadyError(
            "Binance Futures 현재 설정이 Artifact 정책과 일치하지 않아 "
            "신규 진입을 차단했습니다: "
            + ", ".join(str(item) for item in assessment.get("blockers") or [])
        )


def parse_upbit_accounts(payload: object) -> list[dict[str, object]]:
    rows = payload if isinstance(payload, list) else []
    cash = _spot_cash_observation(rows, "currency", "KRW", "balance")
    return [
        {
            "broker_id": "upbit",
            "broker_name": "Upbit API",
            "account": "Upbit KRW",
            "currency": "KRW",
            **cash,
            "detail": ("업비트 원화 예수금에 잠긴 금액이 포함됩니다. 보유 자산을 포함한 총평가액은 미확인입니다."
                       if cash["broker_cash"] is not None else "업비트 원화 가용·잠금 잔고 확인이 필요합니다."),
        }
    ]


def parse_upbit_positions(payload: object) -> list[dict[str, object]]:
    rows = payload if isinstance(payload, list) else []
    positions: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        currency = str(row.get("currency") or "").upper()
        qty = first_numeric(row, "balance") + first_numeric(row, "locked")
        if not currency or currency == "KRW" or qty <= 0:
            continue
        unit = str(row.get("unit_currency") or "KRW").upper()
        positions.append(
            {
                "symbol": f"{unit}-{currency}" if unit else currency,
                "asset": "코인",
                "broker_id": "upbit",
                "broker_name": "Upbit API",
                # Upbit's average buy price and evaluated value are denominated
                # in unit_currency (normally KRW), not in the held asset.
                "currency": unit,
                "broker_qty": qty,
                "broker_value": first_numeric(row, "avg_buy_price") * qty,
                "average_price": first_numeric(row, "avg_buy_price"),
                "current_price": 0.0,
                "valuation_basis": "cost_basis",
                "detail": "Upbit 보유 자산입니다.",
            }
        )
    return positions


class LiveBrokerRouter:
    """Provider-specific live broker boundary.

    The router can build signed official API requests, but order submission is
    gated by consumed runtime start consent or an exact scoped reservation, and state-layer risk checks.
    """

    def __init__(self, execution_stream_manager: Any | None = None, *,
                 coordination_owner_id: str | None = None, order_coordinator=None,
                 coordination_funds_reader=None, authority_check: Callable[[], None] | None = None,
                 cash_proof_reader=OFFICIAL_CASH_PROOF) -> None:
        self.execution_stream_manager = execution_stream_manager
        from .order_coordination import LiveOrderCoordination, read_dispatch_funds
        self.coordination_owner_id = coordination_owner_id
        self._order_coordination = LiveOrderCoordination(order_coordinator)
        self._coordination_funds_reader = coordination_funds_reader or read_dispatch_funds
        self._order_authority_check = authority_check
        self._cash_proof_reader = cash_proof_reader

    def _coordinated_send(self, intent, submit, *, protection=False, capital_wire_credential_hash=None,
                          instrument_check=None, portfolio_risk_reader=None, portfolio_check=None,
                          cash_wire=None, cash_evidence=None, cash_settings_check=None, verified_identity=None,
                          ownership_check=None):
        from .order_coordination import current_coordination_context
        from trading_runtime.order_coordination import CoordinationError, SubmissionBlocked
        context = current_coordination_context()
        owner_id = self.coordination_owner_id or context.get("ownerId")
        route = str(intent.get("broker_id") or intent.get("broker") or ("binance-futures" if protection else ""))
        capital_options = ({"capital_wire_credential_hash": capital_wire_credential_hash}
                           if capital_wire_credential_hash is not None else {})
        eligibility_options = ({"instrument_check": instrument_check} if instrument_check is not None else {})
        risk_options = ({"portfolio_risk_reader": portfolio_risk_reader, "portfolio_check": portfolio_check}
                        if portfolio_risk_reader is not None else {})
        cash_options = ({"cash_wire": cash_wire, "cash_evidence": cash_evidence, "cash_settings_check": cash_settings_check}
                        if cash_wire is not None else {})
        if verified_identity is not None:
            cash_options["verified_identity"] = verified_identity
        authority_check = self._order_authority_check
        authority_options = {"authority_check": authority_check} if authority_check is not None else {}
        if ownership_check is not None:
            def check_before_submission():
                if authority_check is not None:
                    authority_check()
                ownership_check()
            authority_options["authority_check"] = check_before_submission
        try:
            return self._order_coordination.dispatch(owner_id=owner_id,
                route=route,
                intent=intent, submit=submit, budget_evidence=context.get("budgetEvidence"),
                funds_reader=self._coordination_funds_reader,
                reducing_only=protection or intent.get("risk_reducing") is True,
                **capital_options, **eligibility_options, **risk_options, **authority_options, **cash_options)
        except CoordinationError as exc:
            if instrument_check is not None and isinstance(exc, SubmissionBlocked) and exc.code.startswith("INSTRUMENT_"):
                raise InstrumentOrderNotSent(exc.code) from exc
            if exc.code.startswith("PORTFOLIO_"):
                if isinstance(exc, SubmissionBlocked):
                    raise PortfolioRiskOrderNotSent(exc.code) from exc
                raise RuntimeError("PORTFOLIO_ORDER_SUBMISSION_OUTCOME_UNKNOWN") from exc
            if isinstance(exc, SubmissionBlocked):
                raise OrderAuthorityNotSent(exc.code) from exc
            raise BrokerNotReadyError(exc.code) from exc

    def _binance_risk_admission(self, build_request, market, intent, *, futures_symbol_config=None):
        from trading_runtime.portfolio_risk import PortfolioRiskError
        from .portfolio_risk_admission import BinanceRiskAdmission
        from .read_only_account import ReadFailure

        try:
            return BinanceRiskAdmission(build_request, market=market, intent=intent,
                clock=self._order_coordination.coordinator.clock, futures_symbol_config=futures_symbol_config)
        except PortfolioRiskError as exc:
            raise PortfolioRiskOrderNotSent(exc.code) from exc
        except (ReadFailure, ValueError, OSError, TypeError, ArithmeticError):
            raise PortfolioRiskOrderNotSent("PORTFOLIO_RISK_EVIDENCE_UNVERIFIED") from None

    @staticmethod
    def _binance_coordination_intent(normalized_intent, *, hedge_mode=None):
        """Bind the journal to the wire identity without changing authority input.

        Reject an ID the futures builder would truncate. A different transmitted
        ID would make duplicate protection and later exact reconciliation unsafe.
        """
        identity = dict(normalized_intent)
        client_id = str(identity.get("identifier") or identity.get("new_client_order_id") or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", client_id):
            raise BrokerNotReadyError("COORDINATION_EXACT_CLIENT_ORDER_ID_REQUIRED")
        identity["identifier"] = client_id
        if hedge_mode is not None:
            direction = str(identity.get("position_direction") or identity.get("positionDirection") or "").strip().lower()
            identity["position_side"] = ("SHORT" if direction == "short" else "LONG") if hedge_mode else "BOTH"
        return identity

    @staticmethod
    def _prepared_coordination_intent(intent, prepared):
        from .live_adapters import normalize_side
        identity = dict(intent)
        body = prepared.body
        if not isinstance(body, dict):
            raise BrokerNotReadyError("COORDINATION_EXACT_WIRE_IDENTITY_REQUIRED")
        if prepared.provider == "upbit":
            if not body.get("identifier") or body.get("side") not in {"bid", "ask"} or not body.get("market"):
                raise BrokerNotReadyError("COORDINATION_EXACT_WIRE_IDENTITY_REQUIRED")
            identity.update(symbol=body["market"], side="BUY" if body["side"] == "bid" else "SELL",
                            identifier=body["identifier"])
            if body.get("volume") is not None:
                identity.update(quantity=body["volume"], qty=body["volume"])
            if body["side"] == "bid":
                # A price buy spends the entire KRW amount in price. A limit
                # buy spends the normalized price times the transmitted volume.
                if body.get("ord_type") not in {"price", "limit"} or identity.get("risk_reducing") is True:
                    raise BrokerNotReadyError("COORDINATION_UPBIT_BUY_UNBOUNDED")
                try:
                    price = Decimal(str(body["price"]))
                    volume = Decimal(str(body["volume"])) if body["ord_type"] == "limit" else Decimal(1)
                    if not price.is_finite() or price <= 0 or not volume.is_finite() or volume <= 0:
                        raise ValueError
                    wire_cost = price * volume
                    amount = identity.get("notional")
                    estimate = Decimal(str(amount)) if amount is not None else wire_cost
                    if not estimate.is_finite() or estimate <= 0:
                        raise ValueError
                except (ArithmeticError, KeyError, ValueError):
                    raise BrokerNotReadyError("COORDINATION_UPBIT_BUY_AMOUNT_INVALID") from None
                # Allow only sub-unit float transport noise. Never reserve
                # less than the wire, or reduce a larger conservative estimate.
                if wire_cost - estimate > Decimal("0.00000001"):
                    raise BrokerNotReadyError("COORDINATION_UPBIT_BUY_EXCEEDS_ESTIMATE")
                if amount is None or wire_cost > estimate:
                    identity["notional"] = format(wire_cost, "f")
        elif prepared.provider == "kis":
            if not body.get("PDNO") or not body.get("ORD_QTY"):
                raise BrokerNotReadyError("COORDINATION_EXACT_WIRE_IDENTITY_REQUIRED")
            identity.update(symbol=body["PDNO"], quantity=body["ORD_QTY"], qty=body["ORD_QTY"],
                            side=normalize_side(intent.get("side")))
        else:
            raise BrokerNotReadyError("COORDINATION_EXACT_WIRE_IDENTITY_REQUIRED")
        return identity

    def _assert_coordination_owner(self, route, symbol, **binding):
        from .order_coordination import current_coordination_context
        from trading_runtime.order_coordination import CoordinationError
        owner = self.coordination_owner_id or current_coordination_context().get("ownerId")
        try:
            return self._order_coordination._owned_scope(owner, route, symbol, **binding)
        except CoordinationError as exc:
            raise BrokerNotReadyError(exc.code) from exc

    def _toss_exit_binding(self, owner, symbol, reader, settings):
        from .settled_cash_dispatch import toss_account_identity
        from trading_runtime.order_coordination import CoordinationError
        if not self._order_coordination.has_verified_toss_scope(owner, symbol):
            return {}
        try:
            return {"verified_identity": toss_account_identity(reader, settings)}
        except CoordinationError as exc:
            raise OrderAuthorityNotSent(exc.code) from exc

    def health_check(self, broker_id: str) -> dict[str, object]:
        return {"broker_id": broker_id, "diagnostics": broker_diagnostics(broker_id)}

    def get_account_snapshot(self, broker_id: str) -> dict[str, object]:
        broker_id = broker_id.lower().strip()
        if broker_id == "toss":
            from .toss_adapter import account_snapshot
            return account_snapshot()
        if broker_id == "kis":
            with kis_read_diagnostic_boundary():
                token = issue_kis_access_token()
                payload = fetch_kis_domestic_balance(token)
            return {"broker_id": "kis", "accounts": parse_kis_accounts(payload)}
        if broker_id == "binance":
            payload = ensure_response_ok("binance", send_binance_signed_request(build_binance_account_request))
            return {"broker_id": "binance", "accounts": parse_binance_accounts(payload)}
        if broker_id == "binance-futures":
            payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_account_request,
                    futures=True,
                ),
            )
            return {
                "broker_id": "binance-futures",
                "accounts": parse_binance_futures_accounts(payload),
            }
        if broker_id == "upbit":
            payload = ensure_response_ok("upbit", send_prepared_request(build_upbit_accounts_request()))
            return {"broker_id": "upbit", "accounts": parse_upbit_accounts(payload)}
        raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")

    def list_positions(self, broker_id: str) -> list[dict[str, object]]:
        broker_id = broker_id.lower().strip()
        if broker_id == "toss":
            from .toss_adapter import client, positions
            return positions(client().holdings())
        if broker_id == "kis":
            with kis_read_diagnostic_boundary():
                token = issue_kis_access_token()
                domestic_payload = fetch_kis_domestic_balance(token)
                overseas_payload = fetch_kis_overseas_balance(token)
            return [
                *parse_kis_positions(domestic_payload),
                *parse_kis_overseas_positions(overseas_payload),
            ]
        if broker_id == "binance":
            payload = ensure_response_ok("binance", send_binance_signed_request(build_binance_account_request))
            # Match account polling: non-USDT stablecoins are held assets, not
            # part of the USDT cash row. Keep their native quantity/currency.
            return parse_binance_positions(payload, include_other_stablecoins=True)
        if broker_id == "binance-futures":
            payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_positions_request,
                    futures=True,
                ),
            )
            return parse_binance_futures_positions(payload)
        if broker_id == "upbit":
            payload = ensure_response_ok("upbit", send_prepared_request(build_upbit_accounts_request()))
            return parse_upbit_positions(payload)
        raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")

    def place_order(self, intent: dict[str, object]) -> dict[str, object]:
        from trading_runtime.instrument_eligibility import InstrumentEligibilityError
        from .instrument_order_preflight import (
            checked_binance_sender, kis_submission_check, targeted_symbol, toss_submission_check,
        )
        from .short_live_order_authority import validate_short_live_native_payload, validate_short_live_normalized_payload, validate_short_live_prepared_request
        from .settled_cash_dispatch import (assert_toss_configuration, kis_buy_wire, kis_cash_wire_check,
                                           read_cash_buy_evidence, read_official_toss_cash_buy_evidence,
                                           toss_account_identity, toss_buy_wire)
        validate_short_live_native_payload(intent)
        if not real_orders_enabled() and not _reserved_short_order_authorized(
                str(intent.get("broker_id") or intent.get("broker") or ""), "PLACE_ORDER"):
            raise BrokerNotReadyError("실행 시작 확인 또는 정확한 주문 예약 권한이 필요합니다.")
        broker_id = str(intent.get("broker_id") or intent.get("broker") or "").lower()
        needs_eligibility = targeted_symbol(intent.get("symbol"))
        retry_check = getattr(self, "_order_authority_check", None)
        retry_options = {"retry_authority_check": retry_check} if retry_check is not None else {}
        if needs_eligibility and broker_id not in {"toss", "kis", "binance", "binance-futures"}:
            raise BrokerNotReadyError("INSTRUMENT_ROUTE_UNVERIFIED")
        if broker_id == "toss":
            from .toss_adapter import client, normalized_order, dispatch_funds, number, owned_sell_quantity, check_sell_reservation
            from .order_coordination import current_coordination_context
            from .read_only_account import runtime_settings
            normalized, body = normalized_order(intent)
            options = {}
            checked_settings = runtime_settings()
            client_options = {"settings": checked_settings}
            if needs_eligibility:
                try:
                    options["instrument_check"] = toss_submission_check(normalized, body, client(**client_options), checked_settings)
                except InstrumentEligibilityError as exc:
                    raise InstrumentOrderNotSent(exc.code) from exc
            if normalized["side"] == "BUY":
                try:
                    if self._cash_proof_reader is None:
                        raise CoordinationError("STOCK_CASH_EVIDENCE_REQUIRED")
                    api = client(**client_options)
                    identity = toss_account_identity(api, checked_settings)
                    wire = toss_buy_wire(body, currency=normalized["currency"], identity=identity)
                    reader = self._cash_proof_reader
                    if reader is OFFICIAL_CASH_PROOF:
                        reader = lambda order: read_official_toss_cash_buy_evidence(order, api=api, settings=checked_settings)
                    evidence = read_cash_buy_evidence(reader, wire)
                    options.update(cash_wire=wire, cash_evidence=evidence,
                                   cash_settings_check=lambda: assert_toss_configuration(checked_settings, runtime_settings()))
                except CoordinationError as exc:
                    raise OrderAuthorityNotSent(exc.code) from exc
                except (RuntimeError, OSError, ValueError, TypeError, KeyError) as exc:
                    raise OrderAuthorityNotSent("STOCK_CASH_EVIDENCE_REQUIRED") from exc
            else:
                owner = self.coordination_owner_id or current_coordination_context().get("ownerId")
                if not owner or not str(owner).startswith("live-runtime:"):
                    raise BrokerNotReadyError("TOSS_SELL_EXACT_RUNTIME_OWNER_REQUIRED")
                reader = client(**client_options)
                exit_binding = self._toss_exit_binding(owner, normalized["symbol"], reader, checked_settings)
                options.update(exit_binding)
                checked_intents = []
                available_owned = owned_sell_quantity(self._order_coordination, owner, normalized["symbol"], reader,
                                                     checked_intents=checked_intents, **exit_binding)
                if number(normalized["quantity"]) > available_owned:
                    raise BrokerNotReadyError("TOSS_SELL_EXCEEDS_OWNED_QUANTITY")
                funds = dispatch_funds(normalized, reader)
                if number(funds["required"]) > number(funds["available"]):
                    raise BrokerNotReadyError("TOSS_SELLABLE_QUANTITY_INSUFFICIENT")
                options["ownership_check"] = lambda: check_sell_reservation(
                    self._order_coordination, owner, body["clientOrderId"], checked_intents)
            def submit_toss(before_send=None):
                writer = client(read_only=False, **client_options)
                result = writer.place_order(body, before_send=before_send) if before_send is not None else writer.place_order(body)
                if not isinstance(result, dict) or not result.get("orderId") or result.get("clientOrderId") != body["clientOrderId"]:
                    # The server may have accepted this POST. The coordinator
                    # persists UNKNOWN; neither a fallback nor another ID is safe.
                    raise BrokerNotReadyError("TOSS_ORDER_ACK_IDENTITY_UNKNOWN")
                return {"ok": True, "json": result}
            # The normal start consent gate above and durable shared ownership
            # reservation below both precede the only writable client call.
            return self._coordinated_send(normalized, submit_toss, **options)
        if broker_id == "kis":
            from .read_only_account import ReadOnlyBrokerReader, runtime_settings
            try:
                scoped = has_scoped_kis_dispatch_context()
                authentication = (scoped_kis_authenticated_mutation_preflight(intent) if scoped
                                  else kis_authenticated_mutation_preflight(mode="ORDINARY"))
                with authentication:
                    token = issue_kis_access_token()
                    prepared = build_kis_live_order_request(
                        intent, access_token=token
                    )
                    validate_short_live_prepared_request(prepared)
                    coordinated_intent = self._prepared_coordination_intent(intent, prepared)
                    options = {}
                    if needs_eligibility:
                        try:
                            options["instrument_check"] = kis_submission_check(intent, prepared)
                        except InstrumentEligibilityError as exc:
                            raise InstrumentOrderNotSent(exc.code) from exc
                    if coordinated_intent["side"] == "BUY":
                        try:
                            if self._cash_proof_reader is None:
                                raise CoordinationError("STOCK_CASH_EVIDENCE_REQUIRED")
                            checked_settings = runtime_settings()
                            wire = kis_buy_wire(prepared, coordinated_intent, checked_settings)
                            reader = self._cash_proof_reader
                            if reader is OFFICIAL_CASH_PROOF:
                                account = ReadOnlyBrokerReader(checked_settings)
                                reader = lambda order: account.read_kis_cash_buy_evidence(order, access_token=token)
                            evidence = read_cash_buy_evidence(reader, wire)

                            def check_kis_cash_settings():
                                if kis_buy_wire(prepared, coordinated_intent, runtime_settings()) != wire:
                                    raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_CHANGED")

                            options.update(cash_wire=wire, cash_evidence=evidence, cash_settings_check=check_kis_cash_settings)
                        except CoordinationError as exc:
                            raise OrderAuthorityNotSent(exc.code) from exc
                        except (RuntimeError, OSError, ValueError, TypeError, KeyError) as exc:
                            raise OrderAuthorityNotSent("STOCK_CASH_EVIDENCE_REQUIRED") from exc

                    def submit_kis(before_send=None):
                        if before_send is None:
                            return send_prepared_request(prepared)
                        with kis_cash_wire_check(wire, before_send):
                            return send_prepared_request(prepared)

                    authority_intent = build_kis_mutation_authority_intent(
                        prepared,
                        operation="PLACE_ORDER",
                        claim_id=(
                            "kis-ordinary-place-" + secrets.token_hex(16)
                        ),
                    )
                    final_boundary = scoped_kis_final_mutation_boundary if scoped else ordinary_kis_final_mutation_boundary
                    final_options = {"prepared_request": prepared} if scoped else {}
                    with final_boundary(
                        operation="PLACE_ORDER", intent=authority_intent, **final_options
                    ):
                        response = self._coordinated_send(coordinated_intent, submit_kis, **options)
                    body = (
                        prepared.body
                        if isinstance(prepared.body, dict)
                        else {}
                    )
                    cano = str(body.get("CANO") or "").strip()
                    product = str(
                        body.get("ACNT_PRDT_CD") or ""
                    ).strip()
                    # Persist only a one-way CANO digest.  The state/ledger
                    # needs an exact account join for a later cancel, while
                    # snapshots and audit exports must never expose the raw
                    # account number.
                    response = dict(response)
                    response["kisOrderAccountBinding"] = {
                        "schemaVersion": "kis-order-account-binding/v1",
                        "accountCanoHash": hashlib.sha256(
                            cano.encode("utf-8")
                        ).hexdigest(),
                        "accountProductCode": product,
                        "accountFingerprint": str(
                            authority_intent["accountFingerprint"]
                        ),
                        "credentialConfigurationHash": str(
                            authority_intent[
                                "credentialConfigurationHash"
                            ]
                        ),
                    }
                    return response
            except (KisOrderAuthorityError, InstrumentEligibilityError) as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "binance":
            try:
                normalized_intent = normalize_binance_spot_intent(intent)
                validate_short_live_normalized_payload(normalized_intent)
            except RuntimeError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="SPOT_PLACE_ORDER"
                ):
                    from .order_coordination import current_coordination_context
                    from .portfolio_capital import is_operational_binance_buy

                    owner = self.coordination_owner_id or current_coordination_context().get("ownerId")
                    checked_intent = self._binance_coordination_intent(normalized_intent)
                    build_request = lambda: build_binance_spot_order_request(normalized_intent)
                    options = {}
                    sender = build_request
                    if checked_intent["side"] == "BUY":
                        if checked_intent.get("risk_reducing") is True:
                            if is_operational_binance_buy(owner, broker_id, checked_intent):
                                raise PortfolioRiskOrderNotSent("CAPITAL_BINANCE_SPOT_BUY_CANNOT_REDUCE")
                            raise PortfolioRiskOrderNotSent("PORTFOLIO_RISK_SPOT_BUY_CANNOT_REDUCE")
                        admission = self._binance_risk_admission(build_request, "SPOT", checked_intent)
                        wire_order = admission.wire
                        checked_intent["order_type"] = wire_order.get("type")
                        if checked_intent["order_type"] == "MARKET":
                            checked_intent["quote_order_qty"] = wire_order.get("quoteOrderQty")
                            checked_intent.pop("quoteOrderQty", None)
                        elif checked_intent["order_type"] == "LIMIT":
                            checked_intent["quantity"] = wire_order.get("quantity")
                            checked_intent["price"] = wire_order.get("price")
                        if is_operational_binance_buy(owner, broker_id, checked_intent):
                            options["capital_wire_credential_hash"] = admission.credential_hash
                        options.update(portfolio_risk_reader=admission.collect, portfolio_check=admission.check)
                        sender = admission.sender
                    try:
                        sender, options["instrument_check"] = checked_binance_sender(sender, reviewed=needs_eligibility)
                    except InstrumentEligibilityError as exc:
                        raise InstrumentOrderNotSent(exc.code) from exc
                    return self._coordinated_send(
                        checked_intent, lambda: send_binance_signed_request(
                            sender, retry_timestamp_error=normalized_intent.get("shared_cash_order") is not True,
                            **retry_options,
                        ), **options,
                    )
            except (BinanceOrderAuthorityError, CoordinationError, InstrumentEligibilityError) as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "binance-futures":
            try:
                normalized_intent = normalize_binance_futures_intent(
                    intent
                )
                validate_short_live_normalized_payload(normalized_intent)
            except RuntimeError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
            position_mode_payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_position_mode_request,
                    futures=True,
                ),
            )
            position_mode = (
                position_mode_payload
                if isinstance(position_mode_payload, dict)
                else {}
            )
            if type(position_mode.get("dualSidePosition")) is not bool:
                raise BrokerNotReadyError("FUTURES_POSITION_MODE_UNKNOWN")
            if normalized_intent.get("risk_reducing") is True:
                self._verify_futures_exit_position(normalized_intent,
                    hedge_mode=position_mode["dualSidePosition"])
            from .short_live_order_authority import short_live_dispatch_present
            if short_live_dispatch_present():
                actual_mode = position_mode.get("dualSidePosition")
                if type(actual_mode) is not bool or normalized_intent.get("position_mode") != ("HEDGE" if actual_mode else "ONE_WAY"):
                    raise BrokerNotReadyError("SHORT_LIVE_FUTURES_POSITION_MODE_CHANGED")
            symbol = str(normalized_intent.get("symbol") or "")
            symbol_config_payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    lambda: build_binance_futures_symbol_config_request(
                        symbol
                    ),
                    futures=True,
                ),
            )
            symbol_config = normalize_binance_futures_symbol_config(symbol_config_payload, symbol)
            validate_binance_futures_execution_policy(normalized_intent, symbol_config)
            self._verify_futures_entry_bracket(normalized_intent, symbol_config)
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="FUTURES_PLACE_ORDER"
                ):
                    def build_request():
                        return build_binance_futures_order_request(
                            normalized_intent, hedge_mode=position_mode.get("dualSidePosition") is True,
                        )

                    options = {}
                    sender = build_request
                    checked_intent = self._binance_coordination_intent(normalized_intent,
                        hedge_mode=position_mode["dualSidePosition"])
                    if checked_intent.get("risk_reducing") is not True:
                        admission = self._binance_risk_admission(build_request, "USDM_FUTURES", checked_intent,
                            futures_symbol_config=symbol_config)
                        options.update(portfolio_risk_reader=admission.collect, portfolio_check=admission.check)
                        sender = admission.sender
                    if needs_eligibility:
                        try:
                            sender, options["instrument_check"] = checked_binance_sender(sender)
                        except InstrumentEligibilityError as exc:
                            raise InstrumentOrderNotSent(exc.code) from exc
                    return self._coordinated_send(checked_intent,
                        lambda: send_binance_signed_request(sender, futures=True, **retry_options), **options)
            except (BinanceOrderAuthorityError, InstrumentEligibilityError) as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "upbit":
            prepared = build_upbit_order_request(intent)
            validate_short_live_prepared_request(prepared, consume=True)
            try:
                with ordinary_upbit_final_mutation_boundary(
                    operation="PLACE_ORDER"
                ):
                    return self._coordinated_send(self._prepared_coordination_intent(intent, prepared), lambda: send_prepared_request(prepared))
            except UpbitOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")

    def place_futures_protection(self, intent: dict[str, object]) -> dict[str, object]:
        """Submit exactly one service-reserved close-all conditional stop."""
        from .short_live_order_authority import (
            short_live_dispatch_present, validate_short_live_native_payload,
        )
        from .live_adapters import build_binance_futures_protection_request
        if not short_live_dispatch_present():
            raise BrokerNotReadyError("SCOPED_PROTECTION_RESERVATION_REQUIRED")
        validate_short_live_native_payload(intent)
        if not _reserved_short_order_authorized("binance-futures", "FUTURES_PROTECT"):
            raise BrokerNotReadyError("SCOPED_PROTECTION_RESERVATION_REQUIRED")
        mode = ensure_response_ok("binance-futures", send_binance_signed_request(
            build_binance_futures_position_mode_request, futures=True))
        if (not isinstance(mode, dict) or type(mode.get("dualSidePosition")) is not bool
                or intent.get("position_mode") != ("HEDGE" if mode["dualSidePosition"] else "ONE_WAY")):
            raise BrokerNotReadyError("SHORT_LIVE_FUTURES_POSITION_MODE_CHANGED")
        try:
            with ordinary_binance_final_mutation_boundary(operation="FUTURES_PROTECT"):
                coordination_intent = {**intent, "position_side": (
                    str(intent.get("position_direction")).upper() if mode["dualSidePosition"] else "BOTH")}
                return self._coordinated_send(coordination_intent, lambda: send_binance_signed_request(
                    lambda: build_binance_futures_protection_request(intent), futures=True), protection=True)
        except BinanceOrderAuthorityError as exc:
            raise BrokerNotReadyError(str(exc)) from exc

    def get_futures_protection(self, symbol: str, *, algo_id: str = "", client_algo_id: str = "") -> dict[str, object]:
        from .live_adapters import build_binance_futures_protection_lookup_request
        from .futures_protection_transport import exact_algo_id, exact_client_algo_id
        if not re.fullmatch(r"[A-Z0-9_]{2,40}", str(symbol)):
            raise BrokerNotReadyError("EXACT_PROTECTION_SYMBOL_REQUIRED")
        if algo_id:
            exact_algo_id(algo_id)
        if client_algo_id:
            exact_client_algo_id(client_algo_id)
        raw = ensure_response_ok("binance-futures", send_binance_signed_request(
            lambda: build_binance_futures_protection_lookup_request(algo_id=algo_id, client_algo_id=client_algo_id),
            futures=True))
        if (not isinstance(raw, dict) or raw.get("symbol") != symbol
                or algo_id and str(raw.get("algoId")) != str(algo_id)
                or client_algo_id and raw.get("clientAlgoId") != client_algo_id):
            raise BrokerNotReadyError("EXACT_PROTECTION_IDENTITY_MISMATCH")
        return raw

    def cancel_futures_protection(self, intent: dict[str, object]) -> dict[str, object]:
        """Cancel one exact owned algo; acknowledgment is not flat proof."""
        from .short_live_order_authority import short_live_dispatch_present, validate_short_live_native_payload
        from .live_adapters import build_binance_futures_protection_lookup_request
        if not short_live_dispatch_present():
            raise BrokerNotReadyError("SCOPED_PROTECTION_RESERVATION_REQUIRED")
        validate_short_live_native_payload(intent)
        if not _reserved_short_order_authorized("binance-futures", "FUTURES_CANCEL_PROTECTION"):
            raise BrokerNotReadyError("SCOPED_PROTECTION_RESERVATION_REQUIRED")
        self.get_futures_protection(str(intent.get("symbol") or ""),
            algo_id=str(intent.get("algo_id") or ""), client_algo_id=str(intent.get("client_algo_id") or ""))
        try:
            with ordinary_binance_final_mutation_boundary(operation="FUTURES_CANCEL_PROTECTION"):
                self._assert_coordination_owner("binance-futures", str(intent.get("symbol") or ""))
                return send_binance_signed_request(lambda: build_binance_futures_protection_lookup_request(
                    algo_id=str(intent.get("algo_id") or ""), cancel=True), futures=True)
        except BinanceOrderAuthorityError as exc:
            raise BrokerNotReadyError(str(exc)) from exc

    def list_open_orders(
        self,
        broker_id: str,
        *,
        symbol: str = "",
    ) -> list[dict[str, object]]:
        broker_id = broker_id.lower().strip()
        if broker_id == "toss":
            from .toss_adapter import client, order_status
            payload = client().orders(status="OPEN", symbol=symbol or None)
            rows = payload.get("orders") if isinstance(payload, dict) else None
            if not isinstance(rows, list) or payload.get("hasNext") is not False:
                raise BrokerNotReadyError("TOSS_OPEN_ORDERS_RESPONSE_INVALID")
            return [order_status(row) for row in rows]
        if broker_id != "binance-futures":
            raise BrokerNotReadyError(
                f"미체결 주문 조회를 지원하지 않는 broker_id입니다: {broker_id}"
            )
        payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_open_orders_request(symbol),
                futures=True,
            ),
        )
        if not isinstance(payload, list):
            raise BrokerNotReadyError(
                "Binance Futures 미체결 주문 응답 형식이 올바르지 않습니다."
            )
        return [
            dict(item)
            for item in payload
            if isinstance(item, dict)
        ]

    def get_order_status(
        self,
        broker_id: str,
        *,
        symbol: str,
        broker_order_id: str,
        client_order_id: bool = False,
    ) -> dict[str, object]:
        broker_id = broker_id.lower().strip()
        if broker_id == "toss":
            from .toss_adapter import client, order_status
            if client_order_id:
                raise BrokerNotReadyError("TOSS_EXACT_BROKER_ORDER_ID_REQUIRED")
            result = order_status(client().get_order(broker_order_id))
            if result.get("symbol") != symbol:
                raise BrokerNotReadyError("TOSS_ORDER_SYMBOL_MISMATCH")
            return result
        if broker_id != "binance-futures":
            raise BrokerNotReadyError(
                f"주문 상태 조회를 지원하지 않는 broker_id입니다: {broker_id}"
            )
        payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_order_status_request(
                    symbol,
                    broker_order_id,
                    client_order_id=client_order_id,
                ),
                futures=True,
            ),
        )
        if not isinstance(payload, dict):
            raise BrokerNotReadyError(
                "Binance Futures 주문 상태 응답 형식이 올바르지 않습니다."
            )
        return dict(payload)

    def get_binance_futures_canary_observation(
        self,
        symbol: str,
    ) -> dict[str, object]:
        """Read the fresh account facts required by a Futures canary gate.

        The return value deliberately excludes request URLs, headers, API
        credentials, signatures, broker order payloads, and raw responses.
        """

        normalized_symbol = (
            str(symbol or "")
            .strip()
            .upper()
            .removesuffix(".PERP")
            .replace("-", "")
        )
        if not normalized_symbol:
            raise BrokerNotReadyError(
                "Binance Futures canary symbol이 필요합니다."
            )
        account_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                build_binance_futures_account_request,
                futures=True,
            ),
        )
        account_config_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                build_binance_futures_account_config_request,
                futures=True,
            ),
        )
        position_mode_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                build_binance_futures_position_mode_request,
                futures=True,
            ),
        )
        positions_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                build_binance_futures_positions_request,
                futures=True,
            ),
        )
        symbol_config_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_symbol_config_request(
                    normalized_symbol
                ),
                futures=True,
            ),
        )
        open_orders = self.list_open_orders("binance-futures")
        if not isinstance(account_payload, dict):
            raise BrokerNotReadyError(
                "Binance Futures account 응답 형식이 올바르지 않습니다."
            )
        if not isinstance(account_config_payload, dict):
            raise BrokerNotReadyError(
                "Binance Futures accountConfig 응답 형식이 올바르지 않습니다."
            )
        if not isinstance(position_mode_payload, dict):
            raise BrokerNotReadyError(
                "Binance Futures position mode 응답 형식이 올바르지 않습니다."
            )
        if not isinstance(positions_payload, list):
            raise BrokerNotReadyError(
                "Binance Futures position 응답 형식이 올바르지 않습니다."
            )
        assets = (
            account_payload.get("assets")
            if isinstance(account_payload.get("assets"), list)
            else []
        )
        usdt = next(
            (
                item
                for item in assets
                if isinstance(item, dict)
                and str(item.get("asset") or "").upper() == "USDT"
            ),
            {},
        )
        available_known = (
            isinstance(usdt, dict)
            and "availableBalance" in usdt
        )
        available_usdt: float | None = None
        if available_known:
            try:
                available_usdt = float(usdt.get("availableBalance"))
            except (TypeError, ValueError):
                available_known = False
        position_count = 0
        for item in positions_payload:
            if not isinstance(item, dict):
                continue
            try:
                quantity = float(item.get("positionAmt") or 0)
            except (TypeError, ValueError):
                raise BrokerNotReadyError(
                    "Binance Futures positionAmt를 해석할 수 없습니다."
                )
            if abs(quantity) > 1e-12:
                position_count += 1
        can_trade = account_config_payload.get("canTrade")
        return {
            "account": {
                "can_trade": (
                    can_trade if isinstance(can_trade, bool) else None
                ),
                "available_usdt": available_usdt,
                "available_usdt_known": available_known,
            },
            "position_mode": {
                "dual_side_position": (
                    position_mode_payload.get("dualSidePosition")
                    if isinstance(
                        position_mode_payload.get("dualSidePosition"),
                        bool,
                    )
                    else None
                ),
            },
            "symbol_config": normalize_binance_futures_symbol_config(
                symbol_config_payload,
                normalized_symbol,
            ),
            "position_count": position_count,
            "open_order_count": len(open_orders),
        }

    def get_binance_futures_leverage_limits(self, symbol):
        """Fresh account-specific first bracket; no fixed trading multiplier."""
        normalized = str(symbol or "").strip().upper().removesuffix(".PERP").replace("-", "")
        if not normalized:
            raise BrokerNotReadyError("정확한 선물 종목이 필요합니다.")
        payload = ensure_response_ok("binance-futures", send_binance_signed_request(
            lambda: build_binance_futures_leverage_bracket_request(normalized), futures=True))
        documents = payload if isinstance(payload, list) else [payload]
        matches = [row for row in documents if isinstance(row, dict) and row.get("symbol") == normalized]
        if len(matches) != 1:
            raise BrokerNotReadyError("FUTURES_EXACT_SYMBOL_BRACKETS_REQUIRED")
        first = _select_futures_maintenance_bracket(matches[0], combined_notional_usdt=0)
        maximum = leverage_integer(first["initial_leverage_limit"])
        return {"symbol": normalized, "maximum_leverage": maximum,
            "first_notional_cap": first["notional_cap"], "source": "BINANCE_USER_LEVERAGE_BRACKET"}

    def _verify_futures_exit_position(self, intent, *, hedge_mode):
        """A reduce flag is not proof: read the exact live side and quantity."""
        short = intent.get("position_direction") == "short"
        if intent.get("side") != ("BUY" if short else "SELL"):
            raise BrokerNotReadyError("FUTURES_REDUCTION_SIDE_INVALID")
        symbol = str(intent.get("symbol") or "")
        position_side = ("SHORT" if short else "LONG") if hedge_mode else "BOTH"
        payload = ensure_response_ok("binance-futures", send_binance_signed_request(
            build_binance_futures_positions_request, futures=True))
        if not isinstance(payload, list):
            raise BrokerNotReadyError("FUTURES_REDUCTION_POSITION_UNKNOWN")
        rows = [row for row in payload if isinstance(row, dict) and row.get("symbol") == symbol
                and str(row.get("positionSide") or "BOTH").upper() == position_side]
        if len(rows) != 1:
            raise BrokerNotReadyError("FUTURES_REDUCTION_POSITION_UNKNOWN")
        current = _strict_finite_number(rows[0].get("positionAmt"), label="현재 선물 포지션 수량")
        requested = _strict_finite_number(intent.get("quantity"), label="축소 수량", strictly_positive=True)
        if current == 0 or (current < 0) != short or requested > abs(current):
            raise BrokerNotReadyError("FUTURES_REDUCTION_EXCEEDS_EXACT_POSITION")

    def _verify_futures_entry_bracket(self, intent, symbol_config):
        """Fresh account-specific tier is mandatory at the actual entry edge."""
        if intent.get("risk_reducing") is True:
            return  # A lookup outage must never prevent an exact owned exit.
        if intent.get("position_direction") not in {"long", "short"} or intent.get("side") != ("SELL" if intent.get("position_direction") == "short" else "BUY"):
            raise BrokerNotReadyError("FUTURES_ENTRY_DIRECTION_SIDE_INVALID")
        symbol = str(intent.get("symbol") or "")
        quantity = _strict_finite_number(intent.get("quantity"), label="선물 진입 수량", strictly_positive=True)
        limit_price = _strict_finite_number(intent.get("price") or 0, label="선물 진입 가격", minimum=0)
        market = self.get_binance_futures_risk_inputs(symbol,
            notional_usdt=quantity * limit_price, requested_quantity=quantity)
        if not isinstance(market, dict) or market.get("symbol") != symbol:
            raise BrokerNotReadyError("FUTURES_ENTRY_BRACKET_UNKNOWN")
        leverage = _strict_finite_number(symbol_config.get("leverage"), label="실제 선물 배율", strictly_positive=True)
        maximum = _strict_finite_number(market.get("initial_leverage_limit"), label="실제 구간 허용 배율", strictly_positive=True)
        combined = _strict_finite_number(market.get("combined_notional_usdt"), label="동일 종목 합산 명목가", minimum=0)
        floor = _strict_finite_number(market.get("notional_floor"), label="실제 구간 하한", minimum=0)
        cap = _strict_finite_number(market.get("notional_cap"), label="실제 구간 상한", strictly_positive=True)
        if (not leverage.is_integer() or not maximum.is_integer()
                or max(leverage, maximum) > MAX_SAFE_LEVERAGE_INTEGER or leverage > maximum
                or not floor <= combined < cap or combined < quantity * limit_price):
            raise BrokerNotReadyError("FUTURES_ENTRY_BRACKET_OR_LEVERAGE_EXCEEDED")
        account_cap = _strict_finite_number(symbol_config.get("max_notional") or 0, label="계정 명목 상한", minimum=0)
        if account_cap > 0 and combined > account_cap:
            raise BrokerNotReadyError("FUTURES_ENTRY_ACCOUNT_NOTIONAL_EXCEEDED")

    def get_binance_futures_risk_inputs(
        self,
        symbol: str,
        *,
        notional_usdt: object = 0,
        existing_position_notional_usdt: object | None = None,
        requested_quantity: object | None = None,
    ) -> dict[str, object]:
        """Read mark/funding, maintenance bracket and commission facts.

        This is a read-only USER_DATA/market-data bundle. It deliberately
        returns only the inputs needed by the local risk simulator.
        """

        normalized_symbol = (
            str(symbol or "")
            .strip()
            .upper()
            .removesuffix(".PERP")
            .replace("-", "")
        )
        if not normalized_symbol:
            raise BrokerNotReadyError(
                "Binance Futures risk simulator symbol이 필요합니다."
            )
        premium = ensure_response_ok(
            "binance-futures",
            send_prepared_request(
                build_binance_futures_premium_index_request(
                    normalized_symbol
                )
            ),
        )
        brackets_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_leverage_bracket_request(
                    normalized_symbol
                ),
                futures=True,
            ),
        )
        commission = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_commission_rate_request(
                    normalized_symbol
                ),
                futures=True,
            ),
        )
        if existing_position_notional_usdt is None:
            positions_payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_positions_request,
                    futures=True,
                ),
            )
            existing_notional = _existing_futures_position_notional(
                positions_payload,
                normalized_symbol,
            )
        else:
            existing_notional = _strict_finite_number(
                existing_position_notional_usdt,
                label="기존 포지션 명목금액",
                minimum=0.0,
            )
        if not isinstance(premium, dict):
            raise BrokerNotReadyError(
                "Binance Futures mark/funding 응답 형식이 올바르지 않습니다."
            )
        if not isinstance(commission, dict):
            raise BrokerNotReadyError(
                "Binance Futures commission 응답 형식이 올바르지 않습니다."
            )
        if premium.get("symbol") != normalized_symbol or commission.get("symbol") != normalized_symbol:
            raise BrokerNotReadyError("FUTURES_RISK_INPUT_SYMBOL_MISMATCH")
        mark_price = _strict_finite_number(premium.get("markPrice"), label="markPrice", strictly_positive=True)
        index_price = _strict_finite_number(premium.get("indexPrice"), label="indexPrice", strictly_positive=True)
        funding_rate = _strict_finite_number(premium.get("lastFundingRate"), label="lastFundingRate")
        maker_fee = _strict_finite_number(commission.get("makerCommissionRate"), label="makerCommissionRate", minimum=-1)
        taker_fee = _strict_finite_number(commission.get("takerCommissionRate"), label="takerCommissionRate", minimum=0)
        premium_time = _strict_finite_number(premium.get("time"), label="premium time", strictly_positive=True)
        next_funding = _strict_finite_number(premium.get("nextFundingTime"), label="nextFundingTime", strictly_positive=True)
        age = datetime.now(timezone.utc).timestamp() - premium_time / 1000
        if (not premium_time.is_integer() or not next_funding.is_integer() or not -2 <= age <= 30
                or next_funding <= datetime.now(timezone.utc).timestamp() * 1000 or abs(funding_rate) >= 1 or max(maker_fee, taker_fee) >= 1):
            raise BrokerNotReadyError("FUTURES_RISK_INPUT_TIME_OR_COST_UNKNOWN")
        bracket_rows = (
            brackets_payload
            if isinstance(brackets_payload, list)
            else [brackets_payload]
            if isinstance(brackets_payload, dict)
            else []
        )
        matches = [row for row in bracket_rows if isinstance(row, dict) and row.get("symbol") == normalized_symbol]
        if len(matches) != 1:
            raise BrokerNotReadyError("FUTURES_EXACT_SYMBOL_BRACKETS_REQUIRED")
        symbol_brackets = matches[0]
        requested_notional = _strict_finite_number(
            notional_usdt,
            label="신규 주문 명목금액",
            minimum=0.0,
        )
        if requested_quantity is not None:
            quantity = _strict_finite_number(requested_quantity, label="신규 주문 수량", strictly_positive=True)
            mark = _strict_finite_number(premium.get("markPrice"), label="신규 주문 마크가격", strictly_positive=True)
            requested_notional = max(requested_notional, quantity * mark)
        combined_notional = existing_notional + requested_notional
        selected_bracket = _select_futures_maintenance_bracket(
            symbol_brackets,
            combined_notional_usdt=combined_notional,
        )
        return {
            "symbol": normalized_symbol,
            "mark_price": mark_price,
            "index_price": index_price,
            "funding_rate": funding_rate,
            "premium_time_ms": premium_time,
            "next_funding_time": str(premium.get("nextFundingTime") or ""),
            "requested_notional_usdt": requested_notional,
            "existing_position_notional_usdt": existing_notional,
            "combined_notional_usdt": combined_notional,
            "notional_coef": selected_bracket["notional_coef"],
            "maintenance_margin_rate": selected_bracket[
                "maintenance_margin_rate"
            ],
            "maintenance_margin_cum": selected_bracket[
                "maintenance_margin_cum"
            ],
            "maintenance_margin_amount": selected_bracket[
                "maintenance_margin_amount"
            ],
            "notional_floor": selected_bracket["notional_floor"],
            "notional_cap": selected_bracket["notional_cap"],
            "initial_leverage_limit": selected_bracket[
                "initial_leverage_limit"
            ],
            "maker_fee_rate": max(0.0, maker_fee),
            "taker_fee_rate": taker_fee,
        }

    def configure_binance_futures_symbol(
        self,
        symbol: str,
        *,
        margin_type: str,
        leverage: int,
        change_margin_type: bool,
        change_leverage: bool,
    ) -> dict[str, object]:
        """Apply an explicitly authorized symbol policy.

        The caller owns the fresh-position and one-time-confirmation gates.
        Each mutation is sent at most once so an ambiguous timeout can never
        cause a hidden retry.
        """

        normalized_symbol = (
            str(symbol or "")
            .strip()
            .upper()
            .removesuffix(".PERP")
            .replace("-", "")
        )
        normalized_margin_type = str(margin_type or "").strip().upper()
        normalized_leverage = leverage_integer(leverage)
        if not normalized_symbol:
            raise BrokerNotReadyError("Binance Futures symbol이 필요합니다.")
        if normalized_margin_type not in {"ISOLATED", "CROSSED"}:
            raise BrokerNotReadyError("지원하지 않는 Binance Futures 마진 방식입니다.")
        limits = self.get_binance_futures_leverage_limits(normalized_symbol)
        if normalized_leverage > limits["maximum_leverage"]:
            raise BrokerNotReadyError("현재 종목·계좌의 실제 허용 레버리지를 초과했습니다.")

        applied: list[str] = []
        if change_margin_type:
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="FUTURES_MARGIN_TYPE"
                ):
                    ensure_response_ok(
                        "binance-futures",
                        send_binance_signed_mutation(
                            lambda: build_binance_futures_margin_type_change_request(
                                normalized_symbol,
                                normalized_margin_type,
                            )
                        ),
                    )
            except BinanceOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
            applied.append("margin_type")
        if change_leverage:
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="FUTURES_LEVERAGE"
                ):
                    ensure_response_ok(
                        "binance-futures",
                        send_binance_signed_mutation(
                            lambda: build_binance_futures_leverage_change_request(
                                normalized_symbol,
                                normalized_leverage,
                            )
                        ),
                    )
            except BinanceOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
            applied.append("leverage")
        return {
            "symbol": normalized_symbol,
            "target_margin_type": normalized_margin_type,
            "target_leverage": normalized_leverage,
            "applied": applied,
        }

    def test_binance_futures_order(
        self,
        intent: dict[str, object],
    ) -> dict[str, object]:
        """Validate a signed Futures order without matching-engine submission."""

        try:
            normalized_intent = normalize_binance_futures_intent(intent)
        except RuntimeError as exc:
            raise BrokerNotReadyError(str(exc)) from exc
        position_mode_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                build_binance_futures_position_mode_request,
                futures=True,
            ),
        )
        position_mode = (
            position_mode_payload
            if isinstance(position_mode_payload, dict)
            else {}
        )
        symbol = str(normalized_intent.get("symbol") or "")
        symbol_config_payload = ensure_response_ok(
            "binance-futures",
            send_binance_signed_request(
                lambda: build_binance_futures_symbol_config_request(
                    symbol
                ),
                futures=True,
            ),
        )
        validate_binance_futures_execution_policy(
            normalized_intent,
            normalize_binance_futures_symbol_config(
                symbol_config_payload,
                symbol,
            ),
        )

        def build_test_request() -> Any:
            prepared = build_binance_futures_order_request(
                normalized_intent,
                hedge_mode=position_mode.get("dualSidePosition") is True,
                test=True,
            )
            if (
                prepared.method != "POST"
                or prepared.endpoint
                != BINANCE_FUTURES_TEST_ORDER_ENDPOINT
            ):
                raise BrokerNotReadyError(
                    "Binance Futures test order endpoint 안전검사 실패"
                )
            return prepared

        try:
            # `/order/test` does not reach the matching engine, but it is a
            # signed order-capable smoke path and must be mutually exclusive
            # with the BTCUSDT functional authority just like live orders.
            with ordinary_binance_final_mutation_boundary(
                operation="FUTURES_TEST_ORDER"
            ):
                return send_binance_signed_request(
                    build_test_request,
                    futures=True,
                )
        except BinanceOrderAuthorityError as exc:
            raise BrokerNotReadyError(str(exc)) from exc

    def get_upbit_order_chance(self, market: str) -> dict[str, object]:
        payload = ensure_response_ok(
            "upbit",
            send_prepared_request(build_upbit_order_chance_request(market)),
        )
        if not isinstance(payload, dict):
            raise BrokerNotReadyError("Upbit 주문 가능 정보 응답 형식이 올바르지 않습니다.")
        return payload

    def get_upbit_order(self, order_uuid: str) -> dict[str, object]:
        payload = ensure_response_ok(
            "upbit",
            send_prepared_request(build_upbit_order_detail_request(order_uuid)),
        )
        if not isinstance(payload, dict):
            raise BrokerNotReadyError("Upbit 개별 주문 응답 형식이 올바르지 않습니다.")
        return payload

    def cancel_kis_scoped_cleanup(self, cleanup_context: dict[str, Any], proof: dict[str, Any]) -> dict[str, object]:
        """Only the state-owned STOP scope can reach this separate cancel path."""
        from .kis_scoped_cleanup_adapter import build_kis_scoped_cleanup_request
        from .kis_order_authority import (kis_scoped_cleanup_dispatch_boundary,
            scoped_kis_cleanup_authenticated_preflight, scoped_kis_cleanup_final_boundary)
        if not real_orders_enabled():
            raise BrokerNotReadyError("KIS scoped cancel requires LIVE_TRADER_ENABLE_REAL_ORDERS=true")
        try:
            with kis_scoped_cleanup_dispatch_boundary(cleanup_context), scoped_kis_cleanup_authenticated_preflight():
                token = issue_kis_access_token()
                prepared = build_kis_scoped_cleanup_request(proof, access_token=token)
                operation = "SCOPED_CANCEL_KR" if proof["market"] == "KR" else "SCOPED_CANCEL_US"
                authority = build_kis_mutation_authority_intent(prepared, operation=operation,
                    claim_id="kis-stop-cancel-" + secrets.token_hex(16), owned_order_key={
                        "orderDate": proof["orderDate"], "organizationNo": proof["organizationNo"], "orderNo": proof["orderNo"]})
                with scoped_kis_cleanup_final_boundary(operation=operation, intent=authority, prepared_request=prepared):
                    return send_prepared_request(prepared)
        except KisOrderAuthorityError as exc:
            raise BrokerNotReadyError(str(exc)) from exc

    def cancel_order(self, broker_id: str, broker_order_id: str, **context: object) -> dict[str, object]:
        from .short_live_order_authority import validate_short_live_native_payload, validate_short_live_prepared_request
        validate_short_live_native_payload({"broker_id": broker_id, "broker_order_id": broker_order_id, **context})
        if not real_orders_enabled() and not _reserved_short_order_authorized(broker_id, "CANCEL_ORDER"):
            raise BrokerNotReadyError("실행 시작 확인 또는 정확한 주문 취소 예약 권한이 필요합니다.")
        broker_id = broker_id.lower().strip()
        from .order_coordination import current_coordination_context
        if broker_id == "toss":
            from .read_only_account import runtime_settings
            from .toss_adapter import client, exact_owned_order
            owner = self.coordination_owner_id or current_coordination_context().get("ownerId")
            symbol = str(context.get("symbol") or "").upper()
            if not owner or not symbol:
                raise BrokerNotReadyError("TOSS_CANCEL_EXACT_OWNER_REQUIRED")
            checked_settings = runtime_settings()
            reader = client(settings=checked_settings)
            binding = self._toss_exit_binding(owner, symbol, reader, checked_settings)
            scope = self._assert_coordination_owner("toss", symbol, **binding)
            owned = self._order_coordination.coordinator.list_owned(owner_id=owner)
            matches = []
            for row in owned.get("intents", []):
                if row["scopeKey"] != scope["scopeKey"]:
                    continue
                proof = self._order_coordination.retirement_journal.proof(owner, row["intentId"])
                if str((proof.get("response") or {}).get("brokerOrderId") or "") == broker_order_id:
                    if proof.get("clientOrderId") != row["clientOrderId"]:
                        raise BrokerNotReadyError("TOSS_CANCEL_ORDER_IDENTITY_MISMATCH")
                    matches.append(proof)
            if len(matches) != 1:
                raise BrokerNotReadyError("TOSS_CANCEL_ORDER_NOT_OWNED")
            observed = exact_owned_order(reader.get_order(broker_order_id), matches[0])
            if observed.get("symbol") != symbol or observed.get("state") not in {"new", "partially_filled"}:
                raise BrokerNotReadyError("TOSS_CANCEL_ORDER_STATE_UNCONFIRMED")
            result = client(read_only=False, settings=checked_settings).cancel_order(broker_order_id)
            if not isinstance(result, dict) or str(result.get("orderId") or "") != broker_order_id:
                raise BrokerNotReadyError("TOSS_CANCEL_ACK_IDENTITY_UNKNOWN")
            return {"ok": True, "json": result}
        if self.coordination_owner_id or current_coordination_context().get("ownerId"):
            self._assert_coordination_owner(broker_id, str(context.get("symbol") or ""))
        if broker_id == "kis":
            sealed_kill_intent = context.pop(
                "_kis_kill_authority_intent", None
            )
            kill_revision = context.pop(
                "_kis_kill_cancel_expected_revision", None
            )
            kill_requested = (
                sealed_kill_intent is not None or kill_revision is not None
            )
            try:
                preflight = kis_authenticated_mutation_preflight(
                    mode="KILL_EXACT" if kill_requested else "ORDINARY",
                    intent=(
                        sealed_kill_intent
                        if isinstance(sealed_kill_intent, Mapping)
                        else None
                    ),
                    expected_revision=(
                        kill_revision if type(kill_revision) is int else None
                    ),
                )
                with preflight:
                    token = issue_kis_access_token()
                    order = {**context, "broker_order_id": broker_order_id}
                    prepared = build_kis_cancel_order_request(
                        order, access_token=token
                    )
                    validate_short_live_prepared_request(prepared)
                    domestic_cancel = (
                        prepared.endpoint == KIS_DOMESTIC_CANCEL_ENDPOINT
                    )
                    operation = (
                        "KILL_ORDINARY_CANCEL"
                        if kill_requested
                        else (
                            "CANCEL_ORDER"
                            if domestic_cancel
                            else "OVERSEAS_CANCEL_ORDER"
                        )
                    )
                    if operation == "KILL_ORDINARY_CANCEL" and not domestic_cancel:
                        raise KisOrderAuthorityError(
                            "KIS Kill ordinary cancel is restricted to an exact domestic order"
                        )
                    claim_id = (
                        str(sealed_kill_intent.get("claimId") or "")
                        if isinstance(sealed_kill_intent, Mapping)
                        else "kis-ordinary-cancel-" + secrets.token_hex(16)
                    )
                    authority_intent = build_kis_mutation_authority_intent(
                        prepared,
                        operation=operation,
                        claim_id=claim_id,
                        owned_order_key=(
                            {
                                "orderDate": context.get("order_date"),
                                "organizationNo": context.get("organization_no"),
                                "orderNo": broker_order_id,
                            }
                            if domestic_cancel
                            else None
                        ),
                    )
                    if operation == "KILL_ORDINARY_CANCEL":
                        if (
                            not isinstance(sealed_kill_intent, Mapping)
                            or dict(sealed_kill_intent) != authority_intent
                            or type(kill_revision) is not int
                        ):
                            raise KisOrderAuthorityError(
                                "KIS Kill-cancel reservation changed before broker edge"
                            )
                        boundary = kill_ordinary_kis_cancel_boundary(
                            intent=authority_intent,
                            expected_revision=kill_revision,
                        )
                    else:
                        boundary = ordinary_kis_final_mutation_boundary(
                            operation=operation,
                            intent=authority_intent,
                        )
                    with boundary:
                        return send_prepared_request(prepared)
            except KisOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "binance":
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="SPOT_CANCEL_ORDER"
                ):
                    return send_binance_signed_request(
                        lambda: build_binance_cancel_order_request(
                            str(context.get("symbol") or ""),
                            broker_order_id,
                            client_order_id=bool(
                                context.get("client_order_id")
                            ),
                        )
                    )
            except BinanceOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "binance-futures":
            try:
                with ordinary_binance_final_mutation_boundary(
                    operation="FUTURES_CANCEL_ORDER"
                ):
                    return send_binance_signed_request(
                        lambda: build_binance_futures_cancel_order_request(
                            str(context.get("symbol") or ""),
                            broker_order_id,
                            client_order_id=bool(
                                context.get("client_order_id")
                            ),
                        ),
                        futures=True,
                    )
            except BinanceOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        if broker_id == "upbit":
            prepared = build_upbit_cancel_order_request(
                broker_order_id,
                identifier=bool(context.get("identifier")),
            )
            validate_short_live_prepared_request(prepared, consume=True)
            try:
                with ordinary_upbit_final_mutation_boundary(
                    operation="CANCEL_ORDER"
                ):
                    return send_prepared_request(prepared)
            except UpbitOrderAuthorityError as exc:
                raise BrokerNotReadyError(str(exc)) from exc
        raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")

    def stream_executions(self, broker_id: str) -> dict[str, object]:
        broker_id = broker_id.lower().strip()
        if broker_id not in {
            "kis",
            "binance",
            "binance-futures",
            "upbit",
        }:
            raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")
        if self.execution_stream_manager is None:
            raise BrokerNotReadyError("ExecutionStreamManager를 LiveBrokerRouter에 연결해야 합니다.")
        return self.execution_stream_manager.start((broker_id,))

    @staticmethod
    def _spot_display_valuation(broker_id: str, positions: list[dict[str, object]]) -> list[dict[str, object]]:
        from .spot_account_valuation import PUBLIC_ORIGINS, enrich_spot_display_valuation

        return enrich_spot_display_valuation(
            broker_id, positions,
            lambda url: http_json("GET", url, body=None, headers={}, timeout_seconds=3.0),
            configured_origin=os.getenv(f"{broker_id.upper()}_BASE_URL", "").strip() or PUBLIC_ORIGINS[broker_id],
        )

    def poll_execution_events(self, broker_id: str) -> dict[str, object]:
        broker_id = broker_id.lower().strip()
        if broker_id == "toss":
            from .toss_adapter import account_snapshot
            result = account_snapshot(allow_partial_buying_power=True)
            # Buying power is not cash; do not synthesize ledger cash or fills
            # from account observations. Exact order reads are a separate path.
            return {**result, "events": [], "execution_truth": None,
                    "source": "toss_account_observation_only"}
        if broker_id == "kis":
            with kis_read_diagnostic_boundary():
                token = issue_kis_access_token()
                lookback_days = kis_execution_lookback_days()
                query_end = datetime.now(_KIS_SEOUL).date()
                query_start = query_end - timedelta(days=lookback_days - 1)
                execution_payload = fetch_kis_domestic_order_truth(
                    token,
                    start_date=query_start.strftime("%Y%m%d"),
                    end_date=query_end.strftime("%Y%m%d"),
                )
                execution_truth = normalize_kis_domestic_order_truth(
                    execution_payload
                )
                domestic_payload = fetch_kis_domestic_balance(token)
                overseas_payload = fetch_kis_overseas_balance(token, include_statement_wallet=True)
            accounts = parse_kis_accounts(domestic_payload)
            positions = [
                *parse_kis_positions(domestic_payload),
                *parse_kis_overseas_positions(overseas_payload),
            ]
            truth_events = execution_truth.get("events")
            return {
                "broker_id": "kis",
                "accounts": accounts,
                "positions": positions,
                "events": [
                    *(
                        truth_events
                        if isinstance(truth_events, list)
                        else []
                    ),
                    *broker_snapshot_events(accounts, positions),
                ],
                "orders": execution_truth.get("orders", []),
                "execution_truth": execution_truth,
                "source": "kis_balance_and_domestic_order_truth_poll",
                **({PRIVATE_KIS_WALLET_KEY: overseas_payload[PRIVATE_KIS_WALLET_KEY]}
                   if PRIVATE_KIS_WALLET_KEY in overseas_payload else {}),
            }
        if broker_id == "binance":
            account_request = None

            def build_account_request():
                nonlocal account_request
                account_request = build_binance_account_request()
                return account_request

            payload = ensure_response_ok("binance", send_binance_signed_request(build_account_request))
            binding = (binance_account_observation(payload, account_request, observed_at=datetime.now(timezone.utc))
                       if account_request is not None else None)
            accounts = parse_binance_accounts(payload)
            positions = parse_binance_positions(payload, include_other_stablecoins=True)
            positions = self._spot_display_valuation("binance", positions)
            return {
                "broker_id": "binance",
                "accounts": accounts,
                "positions": positions,
                "events": broker_snapshot_events(accounts, positions),
                "source": "binance_account_poll",
                **({PRIVATE_BINDING_KEY: binding} if binding is not None else {}),
            }
        if broker_id == "binance-futures":
            account_payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_account_request,
                    futures=True,
                ),
            )
            position_payload = ensure_response_ok(
                "binance-futures",
                send_binance_signed_request(
                    build_binance_futures_positions_request,
                    futures=True,
                ),
            )
            accounts = parse_binance_futures_accounts(account_payload)
            positions = parse_binance_futures_positions(position_payload)
            return {
                "broker_id": "binance-futures",
                "accounts": accounts,
                "positions": positions,
                "events": broker_snapshot_events(accounts, positions),
                "source": "binance_futures_account_poll",
            }
        if broker_id == "upbit":
            payload = ensure_response_ok("upbit", send_prepared_request(build_upbit_accounts_request()))
            accounts = parse_upbit_accounts(payload)
            positions = parse_upbit_positions(payload)
            positions = self._spot_display_valuation("upbit", positions)
            return {
                "broker_id": "upbit",
                "accounts": accounts,
                "positions": positions,
                "events": broker_snapshot_events(accounts, positions),
                "source": "upbit_accounts_poll",
            }
        raise BrokerNotReadyError(f"지원하지 않는 broker_id입니다: {broker_id}")
