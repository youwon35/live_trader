"""Read-only projection of existing local observations. Never performs a broker operation."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import math

from .readiness_orders import build_readiness_orders
from .status_observation import BROKER_IDS, broker_account_observation


def _metric(status, label, detail, observed=None):
    result = {"status": status, "label": label, "detail": detail}
    if observed is not None:
        result["observed_at"] = observed.isoformat()
    return result


def _amount(value):
    return type(value) in (int, float) and math.isfinite(value)


def _balance(rows, observed):
    identities = set()
    full = power = cash_only = 0
    for row in rows:
        account, currency = row.get("account"), row.get("currency")
        if not all(isinstance(v, str) and v.strip() for v in (account, currency)):
            continue
        identity = (account.strip(), currency.strip().upper())
        if identity in identities:
            return _metric("attention", "중복 확인", "같은 계좌와 통화의 잔고가 중복되어 확인이 필요합니다.", observed)
        identities.add(identity)
        if row.get("valuation_basis") == "buying_power_only":
            power += int(_amount(row.get("buying_power", row.get("available_cash"))))
        elif row.get("valuation_basis") == "cash_only":
            cash_only += int(_amount(row.get("broker_cash")))
        elif (row.get("valuation_complete", True) is True and _amount(row.get("broker_cash"))
              and _amount(row.get("broker_equity"))):
            full += 1
    if full == len(rows) and full:
        return _metric("verified", "조회 성공",
                       f"계좌·통화 기준 {full}건의 예수금과 총자산을 확인했습니다.", observed)
    if cash_only == len(rows) and cash_only:
        return _metric("attention", "현금만 확인", "현금은 확인했지만 보유자산을 포함한 총자산은 미확인입니다.", observed)
    if power == len(rows) and power:
        return _metric("attention", "주문가능액만", "주문 가능 금액만 조회했습니다. 예수금과 총자산은 미확인입니다.", observed)
    return _metric("attention", "일부 조회" if full + power + cash_only else "잔고 미확인",
                   f"조회 {len(rows)}건 중 잔고 {full}건, 현금만 {cash_only}건, 주문 가능 금액만 {power}건입니다. 누락된 금액은 미확인입니다.", observed)


def _accounts(cache, broker, config, now):
    unknown = _metric("unknown", "미확인", "계좌·잔고에서 해당 계좌의 최신 조회 결과를 확인하세요.")
    if getattr(config, "status", None) == "missing_credentials":
        return _metric("blocked", "설정 필요", "인증 정보 또는 계좌 설정이 비어 있습니다."), unknown
    if getattr(config, "status", None) not in ("connected", "adapter_required"):
        return _metric("unknown", "설정 미확인", "연결 설정 상태를 읽을 수 없습니다."), unknown
    observation = broker_account_observation(cache, broker, now=now)
    if observation["lookup_status"] == "error":
        return _metric("attention", "조회 실패", "최근 계좌 조회가 실패했습니다. 계좌·잔고에서 다시 확인하세요."), unknown
    stamp = observation["observed_at"]
    if (not stamp or len(stamp) < 19 or observation["lookup_status"] not in ("success", "stale")
            or observation["last_success_at"] != stamp or observation["last_attempt_at"] != stamp):
        return _metric("unknown", "응답 미확인", "설정은 있지만 유효한 최근 계좌 조회 기록이 없습니다."), unknown
    # Full reconciliation writes local wall time; the incremental poll writes aware UTC.
    observed = datetime.fromisoformat(stamp.replace("Z", "+00:00")).astimezone(timezone.utc)
    if not observation["account_observation_fresh"]:
        return _metric("unknown", "기록 만료", "마지막 계좌 응답 후 60초가 지났습니다.", observed), unknown
    rows = [row for row in cache["accounts"] if isinstance(row, dict) and row.get("broker_id") == broker]
    if not rows:
        return unknown, unknown
    return (_metric("verified", "응답 확인", "최근 60초 내 인증된 계좌 조회 응답이 있습니다.", observed),
            _balance(rows, observed))


def _order_status(config, controls, enabled, api, balance, history, failed):
    if controls["kill_switch"] is True or controls["kill_switch_rearm_required"] is True:
        return _metric("blocked", "정지·재승인", "주문 정지 또는 정지 후 재승인 대기 상태입니다.")
    if getattr(config, "status", None) != "connected" or config.live_order_adapter_ready is not True:
        return _metric("blocked", "설정 필요", "인증 설정 또는 주문 전송 기능이 준비되지 않았습니다.")
    if controls["daily_loss_entries_blocked"] is True or controls["new_entries_blocked"] is True:
        return _metric("blocked", "신규 차단", "신규 진입 제한이나 일일 손실 제한이 적용 중입니다.")
    if controls["dry_run"] is True or controls["mode"] not in ("SMALL_LIVE", "FULL_LIVE"):
        return _metric("blocked", "운용 제한", "현재 모드에서는 일반 실주문을 전송할 수 없습니다.")
    if enabled is not True or controls["operator_confirmed"] is not True:
        return _metric("blocked", "승인 필요", "일반 운용의 실주문 전송 설정 또는 운용자 확인이 완료되지 않았습니다.")
    if any(controls[k] is not False for k in ("kill_switch", "kill_switch_rearm_required",
                                             "new_entries_blocked", "daily_loss_entries_blocked", "dry_run")):
        return _metric("unknown", "제어 미확인", "운용 설정을 모두 확인할 수 없습니다.")
    if failed or history["unresolved"]["status"] == "attention":
        return _metric("attention", "대조 필요", "주문 조회 오류 또는 미해결 주문이 있습니다. 주문·체결에서 확인하세요.")
    if api["status"] != "verified" or balance["status"] != "verified":
        return _metric("attention", "조회 필요", "최근 계좌 응답과 잔고 확인이 필요합니다.")
    return _metric("attention", "주문별 확인", "종목·계좌별 권한, 미체결 내역과 위험 한도는 주문마다 별도로 검사합니다.")


def broker_readiness_view(state, *, now=None):
    """Read only narrow cached inputs. Never hold the account lock across ledger I/O."""
    data = state.STATE
    with state.ACCOUNT_OBSERVATION_LOCK:
        revision = data["account_configuration_revision"]
        source = data.get("broker_reconciliation") or {}
        cache = {key: deepcopy(source.get(key)) for key in
                 ("accounts", "successful_account_brokers", "account_observations", "errors")}
        active = deepcopy(data.get("orders", []))
        truth = deepcopy((data.get("broker_order_truth") or {}).get("kis"))
        errors = (data.get("execution_events") or {}).get("errors") or []
        failed = {row.get("broker_id") for row in errors if isinstance(row, dict)}
    now = now or datetime.now(timezone.utc)
    orders = build_readiness_orders(state.PROGRAM_LEDGER, active_orders=active, kis_truth=truth, now=now)
    configs = {item.broker_id: item for item in state.broker_readiness()}
    enabled = state.real_orders_enabled()
    controls = {key: data.get(key) for key in ("mode", "dry_run", "operator_confirmed", "new_entries_blocked",
                                              "kill_switch", "kill_switch_rearm_required", "daily_loss_entries_blocked")}
    rows = []
    for broker in BROKER_IDS:
        config = configs.get(broker)
        try:
            api, balance = _accounts(cache, broker, config, now)
        except (ValueError, TypeError, ArithmeticError, OSError):
            api = balance = _metric("unknown", "미확인", "조회 자료의 형식이나 시각을 확인할 수 없습니다.")
        history = orders[broker]
        if broker in failed:
            for metric in history.values():
                if metric["status"] == "verified":
                    metric["status"] = "attention"
                metric["detail"] += " 최근 주문·체결 조회에 오류가 있습니다."
        entry = _order_status(config, controls, enabled, api, balance, history, broker in failed)
        rows.append({"broker_id": broker, "api": api, "balance": balance, "orders": entry, **history})
    with state.ACCOUNT_OBSERVATION_LOCK:
        if revision != data["account_configuration_revision"]:
            raise ValueError("Account configuration changed")
    return {"ok": True, "version": 1, "as_of": now.isoformat(), "account_revision": revision,
            "observation_only": True, "authority_granted": False, "brokers": rows}
