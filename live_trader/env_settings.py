from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from .env_loader import (
    LIVE_TRADER_SECRET_KEYS,
    default_env_path,
    live_secret_name,
    live_secret_store,
)
from .live_adapters import BINANCE_BASE_URL, BINANCE_FUTURES_BASE_URL, KIS_LIVE_BASE_URL, UPBIT_BASE_URL
from .kis_overseas_funding import DEFAULT_MODE, MODE_KEY, resolve_funding_mode
from .kis_provisional_fees import (
    FEE_SETTING_DEFAULTS, fee_setting_metadata, validate_fee_setting_value,
)
from .toss_account_display import read_toss_account_display, save_toss_account_display


ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = default_env_path()
SettingKind = Literal["text", "secret", "bool", "select"]


@dataclass(frozen=True)
class EnvSettingField:
    key: str
    label: str
    detail: str
    group: str
    kind: SettingKind
    default: str = ""
    required: bool = False
    options: tuple[tuple[str, str], ...] = ()


ENV_SETTING_FIELDS = (
    EnvSettingField("TOSS_CLIENT_ID", "토스증권 Client ID", "토스증권 Open API에서 발급한 Client ID입니다.", "toss", "secret", required=True),
    EnvSettingField("TOSS_CLIENT_SECRET", "토스증권 Client Secret", "Windows 보안 저장소에 보관합니다. 화면에 다시 표시하지 않습니다.", "toss", "secret", required=True),
    EnvSettingField("TOSS_ACCOUNT_SEQ", "토스 공식 API 계좌 식별값 (Account Seq)", "Client ID와 Secret을 저장한 뒤 연결 카드의 ‘사용할 계좌’에서 선택하세요.", "toss", "secret"),
    EnvSettingField("DEFAULT_STOCK_BROKER", "새 주식 연결의 기본 증권사", "새 연결을 만들 때만 제안합니다. 저장된 KIS 전략이나 실행 중인 계좌는 바뀌지 않습니다.", "toss", "select", "toss", True, (("toss", "토스증권"), ("kis", "한국투자증권"))),
    EnvSettingField("SHORT_LIVE_KIS_COST_CONFIRMED", "짧은 시험: 본인 KIS 비용 확인", "본인 계좌의 실제 적용 수수료와 매도세율을 확인한 경우에만 켜세요. 공개 임시 요율을 실제 요율로 취급하지 않습니다.", "kis", "bool", "false"),
    EnvSettingField("SHORT_LIVE_KIS_COST_SOURCE", "짧은 시험: KIS 비용 확인 근거", "본인 계좌 요율을 확인한 문서·상담·조회 근거를 적습니다. 계좌번호나 인증정보는 넣지 마세요.", "kis", "text"),
    EnvSettingField("SHORT_LIVE_KIS_COST_SYMBOLS", "짧은 시험: 확인 요율 적용 종목", "확인한 동일 수수료·세율이 적용되는 6자리 종목코드를 쉼표로 구분합니다. 다른 세율의 주식과 ETF를 섞지 마세요.", "kis", "text"),
    EnvSettingField("SHORT_LIVE_KIS_COST_OBSERVED_AT", "짧은 시험: 비용 확인 시각", "확인 시각을 시간대 포함 ISO 형식으로 입력합니다. 예: 2026-10-22T15:00:00+09:00. 24시간 이내 확인만 사용합니다.", "kis", "text"),
    EnvSettingField("SHORT_LIVE_KIS_FEE_RATE", "짧은 시험: KIS 수수료율", "백분율이 아닌 비율로 입력합니다. 실제 적용 요율을 확인해야 하며 빈 값은 시험을 차단합니다.", "kis", "text"),
    EnvSettingField("SHORT_LIVE_KIS_SELL_TAX_RATE", "짧은 시험: KIS 매도세율", "선택한 종목에 적용되는 매도세율을 비율로 입력합니다. 세금 면제도 확인 근거가 필요합니다.", "kis", "text"),
    EnvSettingField("KIS_APP_KEY", "KIS app key", "KIS 실전투자 app key입니다.", "kis", "secret", required=True),
    EnvSettingField("KIS_APP_SECRET", "KIS app secret", "KIS 실전투자 app secret입니다.", "kis", "secret", required=True),
    EnvSettingField("KIS_ACCOUNT_NO", "KIS 실계좌 번호", "한국투자증권 로그인 ID가 아니라 실계좌 번호(CANO) 앞 8자리입니다.", "kis", "secret", required=True),
    EnvSettingField("KIS_ACCOUNT_PRODUCT_CODE", "KIS 상품 코드", "계좌번호 뒤 2자리입니다. 보통 01을 사용합니다.", "kis", "text", "01", True),
    EnvSettingField("KIS_BASE_URL", "KIS 실전 URL", "실전 서버 URL입니다. 모의투자 URL과 섞지 마세요.", "kis", "text", KIS_LIVE_BASE_URL),
    EnvSettingField(MODE_KEY, "해외주식 결제방식", "통합증거금을 지원하는 해외시장의 기본 방식입니다. 계좌 서비스 신청이나 실거래 활성화는 별도로 확인합니다.", "kis", "select", DEFAULT_MODE, True, (("INTEGRATED_MARGIN", "통합증거금 (원화·자동환전)"), ("FOREIGN_CASH", "외화 현금 (사전환전)"))),
    EnvSettingField("KIS_ESTIMATED_KRX_STOCK_FEE_PERCENT", "KRX 주식 임시 수수료 (%)", "뱅키스 공개 기본표를 참고한 임시 추정값입니다. 본인 계좌·REST API·우대 적용 요율은 확인이 필요합니다. 최소수수료·제세금·자동환전 비용은 별도 미확인입니다.", "kis", "text", FEE_SETTING_DEFAULTS["KIS_ESTIMATED_KRX_STOCK_FEE_PERCENT"], True),
    EnvSettingField("KIS_ESTIMATED_KRX_ETF_FEE_PERCENT", "KRX ETF 임시 수수료 (%)", "뱅키스 공개 ETF 기본표를 참고한 임시 추정값입니다. 주식 기본 요율과 다르며 본인 계좌·REST API·우대 적용은 확인이 필요합니다. 최소수수료·제세금·자동환전 비용은 별도 미확인입니다.", "kis", "text", FEE_SETTING_DEFAULTS["KIS_ESTIMATED_KRX_ETF_FEE_PERCENT"], True),
    EnvSettingField("KIS_ESTIMATED_NXT_STOCK_FEE_PERCENT", "NXT 주식 임시 수수료 (%)", "공개 NXT 주식 기본표를 참고한 임시 추정값입니다. 본인 계좌·REST API 적용 요율과 거래시장 지원은 확인이 필요합니다. 이 설정은 NXT 주문 경로를 활성화하지 않습니다.", "kis", "text", FEE_SETTING_DEFAULTS["KIS_ESTIMATED_NXT_STOCK_FEE_PERCENT"], True),
    EnvSettingField("KIS_ESTIMATED_US_FEE_PERCENT", "미국 주식·ETF 임시 수수료 (%)", "미국 온라인 공개 기본 요율을 참고한 임시 추정값입니다. 본인 매수·매도·REST API·우대 적용은 확인이 필요합니다. 최소수수료·제세금·자동환전·정산 비용은 별도 미확인입니다.", "kis", "text", FEE_SETTING_DEFAULTS["KIS_ESTIMATED_US_FEE_PERCENT"], True),
    EnvSettingField("KIS_HTS_ID", "KIS HTS ID", "한국투자증권 로그인/HTS ID이며 일부 체결·시세 경로에서 사용합니다.", "kis", "secret"),
    EnvSettingField("BINANCE_API_KEY", "Binance API key", "Binance Spot/Futures API key입니다. Futures 거래 권한은 Binance에서 별도로 활성화해야 합니다.", "binance", "secret", required=True),
    EnvSettingField("BINANCE_API_SECRET", "Binance API secret", "Binance Spot/Futures API secret입니다.", "binance", "secret", required=True),
    EnvSettingField("BINANCE_BASE_URL", "Binance Spot URL", "Binance Spot REST base URL입니다.", "binance", "text", BINANCE_BASE_URL),
    EnvSettingField("BINANCE_FUTURES_BASE_URL", "Binance Futures URL", "Binance USD-M Futures REST base URL입니다.", "binance", "text", BINANCE_FUTURES_BASE_URL),
    EnvSettingField("UPBIT_ACCESS_KEY", "Upbit access key", "Upbit Open API access key입니다.", "upbit", "secret", required=True),
    EnvSettingField("UPBIT_SECRET_KEY", "Upbit secret key", "Upbit Open API secret key입니다.", "upbit", "secret", required=True),
    EnvSettingField("UPBIT_BASE_URL", "Upbit URL", "Upbit REST base URL입니다.", "upbit", "text", UPBIT_BASE_URL),

)


def read_env_file(path: Path | None = None) -> dict[str, str]:
    path = path or ENV_PATH
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = unquote_env_value(value.strip())
    return values


def env_settings_snapshot() -> dict[str, Any]:
    file_values = read_env_file()
    store = live_secret_store()
    fields: list[dict[str, Any]] = []
    toss_settings = {}
    for field in ENV_SETTING_FIELDS:
        if field.kind == "secret":
            value = (
                file_values.get(field.key)
                or os.getenv(field.key, "")
                or store.get(live_secret_name(field.key))
            )
        elif field.key in FEE_SETTING_DEFAULTS:
            value = file_values.get(field.key) or os.getenv(field.key, "") or field.default
            if not str(value).strip():
                value = field.default
        elif field.kind == "select":
            value = file_values.get(field.key) or os.getenv(field.key, "") or field.default
        elif field.key in file_values:
            value = file_values[field.key]
        else:
            value = os.getenv(field.key, "")
        configured = bool(str(value).strip())
        if field.group == "toss" and field.kind == "secret":
            toss_settings[field.key] = value
        fields.append(
            {
                "key": field.key,
                "label": field.label,
                "detail": field.detail,
                "group": field.group,
                "kind": field.kind,
                "required": field.required,
                "configured": configured,
                "value": "" if field.kind == "secret" else value,
                "masked": mask_value(value) if field.kind == "secret" else "",
                "default": field.default,
                **fee_setting_metadata(field.key),
                **({"options": [{"value": value, "label": label} for value, label in field.options]} if field.kind == "select" else {}),
            }
        )
    return {
        "envPath": str(ENV_PATH),
        "fields": fields,
        "tossAccountDisplay": read_toss_account_display(toss_settings, store),
        "groups": [
            {"id": "toss", "label": "토스증권", "detail": "국내·미국 현금 주식 · 기본 계좌 후보"},
            {"id": "kis", "label": "한국투자증권", "detail": "한국투자증권 Open API"},
            {"id": "binance", "label": "Binance", "detail": "코인 현물 · USD-M 선물"},
            {"id": "upbit", "label": "Upbit", "detail": "KRW 코인"},
        ],
    }


def save_env_settings(raw_values: dict[str, Any]) -> dict[str, Any]:
    # Settings never grant execution authority. Only exact start consent can.
    if str(raw_values.get("LIVE_TRADER_ENABLE_REAL_ORDERS", "")).strip().lower() in {"1", "true", "yes", "on"}:
        raise ValueError("실거래 권한은 설정 저장이 아니라 실행 시작 시 확인합니다.")
    # Reject an invalid funding choice before any credential migration or write.
    if MODE_KEY in raw_values:
        resolve_funding_mode({MODE_KEY: raw_values[MODE_KEY]})
    if "DEFAULT_STOCK_BROKER" in raw_values and raw_values["DEFAULT_STOCK_BROKER"] not in {"kis", "toss"}:
        raise ValueError("지원하는 기본 증권사를 선택해 주세요.")
    existing = read_env_file()
    # Validate all values which this save would persist before accessing or
    # migrating secrets. A single bad fee cannot cause a partial credential save.
    validated_fees = {
        key: validate_fee_setting_value(key, raw_values[key] if key in raw_values else
            (existing.get(key) or os.getenv(key, "") or default))
        for key, default in FEE_SETTING_DEFAULTS.items()
    }
    field_map = {field.key: field for field in ENV_SETTING_FIELDS}
    store = live_secret_store()
    next_values = {
        key: (
            existing.get(key)
            or os.getenv(key, "")
            or store.get(live_secret_name(key))
            or field.default
        )
        for key, field in field_map.items()
    }
    next_values.update(validated_fees)

    for key in LIVE_TRADER_SECRET_KEYS:
        legacy = existing.get(key, "")
        if legacy:
            store.migrate_plaintext(live_secret_name(key), legacy)

    for key, raw_value in raw_values.items():
        field = field_map.get(str(key))
        if not field:
            continue
        value = normalize_value(raw_value, field)
        if field.kind == "secret" and not value:
            continue
        if field.kind == "secret":
            store.set(live_secret_name(field.key), value)
        next_values[field.key] = value

    write_env_file(next_values, field_map)
    for key, value in next_values.items():
        os.environ[key] = value
    if str(raw_values.get("TOSS_ACCOUNT_SEQ") or "").strip():
        save_toss_account_display(next_values, store)
    return env_settings_snapshot()


def write_env_file(
    values: dict[str, str],
    field_map: dict[str, EnvSettingField],
    path: Path | None = None,
) -> None:
    path = path or ENV_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    managed_keys = set(field_map)
    existing_lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    seen: set[str] = set()
    output: list[str] = []

    for raw_line in existing_lines:
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            output.append(raw_line)
            continue
        key = stripped.split("=", 1)[0].strip()
        if key == "LIVE_TRADER_ENABLE_REAL_ORDERS":
            # Remove the obsolete persisted switch during an explicit save.
            continue
        if key in managed_keys:
            serialized = "" if field_map[key].kind == "secret" else quote_env_value(values.get(key, field_map[key].default))
            output.append(f"{key}={serialized}")
            seen.add(key)
        else:
            output.append(raw_line)

    missing = [field for field in ENV_SETTING_FIELDS if field.key not in seen]
    if missing:
        if output and output[-1].strip():
            output.append("")
        output.append("# Managed by Live Trader settings UI")
        for field in missing:
            serialized = "" if field.kind == "secret" else quote_env_value(values.get(field.key, field.default))
            output.append(f"{field.key}={serialized}")

    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text("\n".join(output).rstrip() + "\n", encoding="utf-8")
    tmp_path.replace(path)


def normalize_value(value: Any, field: EnvSettingField) -> str:
    if field.key in FEE_SETTING_DEFAULTS:
        return validate_fee_setting_value(field.key, value)
    if field.kind == "select":
        if field.key == MODE_KEY:
            return resolve_funding_mode({field.key: value})
        text = str(value or "").strip() or field.default
        if text not in {option[0] for option in field.options}:
            raise ValueError("지원하지 않는 선택값입니다: " + field.key)
        return text
    if field.kind == "bool":
        if isinstance(value, bool):
            return "true" if value else "false"
        return "true" if str(value).strip().lower() in {"1", "true", "yes", "on"} else "false"
    text = str(value or "").strip()
    return text or field.default


def quote_env_value(value: str) -> str:
    text = str(value or "")
    if not text:
        return ""
    if any(char.isspace() for char in text) or any(char in text for char in "#\"'"):
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return text


def unquote_env_value(value: str) -> str:
    text = value.strip()
    if len(text) >= 2 and text[0] == text[-1] == '"':
        return text[1:-1].replace('\\"', '"').replace("\\\\", "\\")
    if len(text) >= 2 and text[0] == text[-1] == "'":
        return text[1:-1]
    return text


def mask_value(value: str) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if len(text) <= 6:
        return "*" * len(text)
    return f"{text[:3]}...{text[-3:]}"
