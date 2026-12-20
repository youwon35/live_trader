from __future__ import annotations

import base64
from collections import deque
from contextlib import suppress
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Callable, Iterable
import urllib.error
import urllib.request
import uuid

from .account_profiles import account_observation_scopes
from .live_adapters import binance_timestamp_ms, refresh_binance_time_offset
from trading_runtime.kis_rate_limiter import GLOBAL_KIS_REST_LIMITERS
from trading_runtime.request_opener import open_once
from trading_runtime.kis_websocket_owner import GLOBAL_KIS_WEBSOCKET_OWNERS


_AUTHENTICATED_HTTP_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_BINANCE_FUTURES_PRIVATE_REST_BASE = "https://fapi.binance.com"
_BINANCE_FUTURES_PRIVATE_STREAM_BASE = "wss://fstream.binance.com/ws"
_RECONNECT_DELAYS = (2.0, 2.0, 4.0, 8.0, 16.0, 30.0)


class _StreamRejected(RuntimeError):
    """Local diagnostic only. Never retain a broker's response body."""

    def __init__(self, message: str, *, retry_after: float = 0.0) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def _retry_after_header(headers: Any) -> float:
    """Retry-After on HTTP errors and websocket-client handshake failures."""
    try:
        value = next((str(v).strip() for k, v in headers.items() if str(k).lower() == "retry-after"), "")
        if not value:
            return 0.0
        if value.isdecimal():
            seconds = float(value)
        else:
            seconds = parsedate_to_datetime(value).timestamp() - time.time()
    except (AttributeError, ValueError, TypeError, OverflowError, OSError):
        return 0.0
    return seconds if 0 < seconds <= threading.TIMEOUT_MAX else 0.0


def _stream_failure(exc: Exception) -> tuple[str, float]:
    # HTTP/WS exceptions may include headers, signed parameters or the response body.
    if isinstance(exc, _StreamRejected):
        return str(exc), exc.retry_after
    if isinstance(exc, urllib.error.HTTPError):
        code, headers = exc.code, exc.headers
        # Closing a broken response must not kill the supervisor before it
        # can publish the disconnected state and respect the retry deadline.
        with suppress(OSError):
            exc.close()
    else:
        code = getattr(exc, "status_code", None)
        headers = getattr(exc, "resp_headers", None)
    if code in (418, 429, "418", "429"):
        return f"Private stream rate limit ({code})", _retry_after_header(headers) or 60.0
    return f"{type(exc).__name__}: private stream connection or subscription failed", 0.0


def _check_binance_throttle(payload: dict[str, Any]) -> None:
    # Binance WS retryAfter is an epoch timestamp in milliseconds, not the
    # delay in seconds carried by the HTTP Retry-After header.
    status = payload.get("status")
    if status not in (418, 429, "418", "429"):
        return
    error = payload.get("error")
    data = error.get("data") if isinstance(error, dict) else None
    data = data if isinstance(data, dict) else {}
    try:
        retry_at = float(data.get("retryAfter", payload.get("retryAfter")))
        server_ms = float(data.get("serverTime") or binance_timestamp_ms())
        delay = (retry_at - server_ms) / 1000.0
    except (ValueError, TypeError, OverflowError):
        delay = 0.0
    raise _StreamRejected(
        f"Binance private stream rate limit ({status})",
        retry_after=delay if 0 < delay <= threading.TIMEOUT_MAX else 60.0,
    )


class _AuthenticatedBrokerNoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Keep authenticated broker requests pinned to their original URL."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> None:
        return None


def _open_authenticated_broker_request(
    request: urllib.request.Request,
    *,
    timeout: float,
) -> Any:
    """Open once without redirects and reject any effective-URL change."""

    expected_url = str(request.full_url)
    opener = urllib.request.build_opener(_AuthenticatedBrokerNoRedirectHandler())
    try:
        response = open_once(opener, request, timeout=timeout)
    except urllib.error.HTTPError as exc:
        if int(exc.code or 0) in _AUTHENTICATED_HTTP_REDIRECT_STATUSES:
            exc.close()
            raise RuntimeError(
                "Authenticated broker HTTP redirect is forbidden"
            ) from None
        raise

    status = getattr(response, "status", None)
    if not isinstance(status, int):
        getcode = getattr(response, "getcode", None)
        status = getcode() if callable(getcode) else None
    geturl = getattr(response, "geturl", None)
    effective_url = geturl() if callable(geturl) else None
    if (
        status in _AUTHENTICATED_HTTP_REDIRECT_STATUSES
        or not isinstance(effective_url, str)
        or effective_url != expected_url
    ):
        response.close()
        raise RuntimeError(
            "Authenticated broker HTTP response URL changed"
        )
    return response


def _close_execution_socket(socket: Any) -> None:
    try:
        socket.close()
    finally:
        # websocket-client marks a peer CLOSE disconnected before recv()
        # returns. Its close() then skips the still-open transport.
        if getattr(socket, "connected", None) is False and getattr(socket, "sock", None) is not None:
            socket.shutdown()


def _b64url(payload: bytes) -> str:
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def upbit_websocket_token(access_key: str, secret_key: str, nonce: str | None = None) -> str:
    header = _b64url(json.dumps({"alg": "HS512", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = _b64url(json.dumps({"access_key": access_key, "nonce": nonce or str(uuid.uuid4())}, separators=(",", ":")).encode())
    signature = hmac.new(secret_key.encode(), f"{header}.{payload}".encode(), hashlib.sha512).digest()
    return f"{header}.{payload}.{_b64url(signature)}"


def binance_stream_subscription_params(api_key: str, api_secret: str) -> dict[str, Any]:
    refresh_binance_time_offset()
    params: dict[str, Any] = {"apiKey": api_key, "timestamp": binance_timestamp_ms()}
    signing_payload = "&".join(f"{key}={params[key]}" for key in sorted(params))
    params["signature"] = hmac.new(api_secret.encode(), signing_payload.encode(), hashlib.sha256).hexdigest()
    return params


def _first_amount(row: dict[str, Any], *keys: str) -> Any:
    # A reported zero is authoritative even when another alias is available.
    for key in keys:
        value = row.get(key)
        if value is not None and not (isinstance(value, str) and not value.strip()):
            return value
    return None


def _amount_error(*values: Any) -> dict[str, bool]:
    """Retain a bad-number signal before legacy display conversion defaults to zero."""
    for value in values:
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        try:
            if math.isfinite(float(str(value).replace(",", ""))):
                continue
        except (TypeError, ValueError, OverflowError):
            pass
        return {"invalid_execution_amount": True}
    return {}


def parse_upbit_my_order(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, dict) or str(payload.get("type") or "") not in {"myOrder", "my_order"}:
        return None
    trade_uuid = str(payload.get("trade_uuid") or payload.get("tradeUuid") or "")
    order_uuid = str(payload.get("uuid") or "")
    market = str(payload.get("code") or payload.get("market") or "").upper()
    state = str(payload.get("state") or "").lower()
    executed_value = _first_amount(payload, "executed_volume", "executedVolume")
    paid_fee_value = _first_amount(payload, "paid_fee", "paidFee")
    executed = _float(executed_value)
    paid_fee = _float(paid_fee_value)
    trade_volume_value = _first_amount(payload, "volume", "trade_volume", "tradeVolume")
    trade_fee_value = _first_amount(payload, "trade_fee", "tradeFee")
    is_trade_delta = (
        state == "trade"
        and bool(trade_uuid)
        and trade_volume_value is not None
    )
    quantity = _float(trade_volume_value) if is_trade_delta else executed
    fee_is_delta = is_trade_delta and trade_fee_value is not None
    fee = _float(trade_fee_value) if fee_is_delta else paid_fee
    remaining_value = _first_amount(payload, "remaining_volume", "remainingVolume")
    remaining_volume = _float(remaining_value) if remaining_value is not None else None
    normalized_state = {
        "done": "filled",
        "cancel": "canceled",
        "wait": "accepted",
        "watch": "accepted",
    }.get(state, state or "accepted")
    if state == "trade":
        normalized_state = (
            "filled"
            if remaining_volume is not None and remaining_volume <= 0
            else "partially_filled"
        )
    average_value = _first_amount(payload, "avg_price", "avgPrice")
    average = _float(average_value)
    if not math.isfinite(average) or average < 0:
        average = 0.0
    # A PRICE buy reports the entire budget in price. Only a trade delta
    # can use a single trade's price to value its executed quantity.
    trade_price = _first_amount(payload, "trade_price", "tradePrice", "price") if is_trade_delta else None
    price = _float(trade_price) if is_trade_delta else average
    event_component = (
        f"{trade_uuid}:{state}"
        if trade_uuid
        else (
            f"{state}:{executed:.16g}:{paid_fee:.16g}:"
            f"{payload.get('trades_count') or payload.get('tradesCount') or 0}"
        )
    )
    if not is_trade_delta and executed > 0 and not average:
        # An otherwise identical, priced confirmation must survive deduplication.
        event_component += ":unpriced"
    return {
        "event_id": f"upbit:{order_uuid}:{event_component}",
        **_amount_error(executed_value, paid_fee_value, remaining_value, average_value, trade_price,
                        trade_volume_value if is_trade_delta else None,
                        trade_fee_value if fee_is_delta else None),
        "broker_id": "upbit",
        "order_id": str(payload.get("identifier") or ""),
        "broker_order_id": order_uuid,
        "symbol": market,
        "side": "BUY" if str(payload.get("ask_bid") or payload.get("side") or "").upper() in {"BID", "BUY"} else "SELL",
        "quantity": quantity,
        "price": price,
        "fee": fee,
        "actual_fee_observed": _observed_fee(trade_fee_value if fee_is_delta else paid_fee_value),
        "state": normalized_state,
        "occurred_at": datetime.now(timezone.utc).isoformat(
            timespec="microseconds"
        ).replace("+00:00", "Z"),
        "raw_type": "upbit_my_order",
        # Upbit exposes order-level cumulative watermarks alongside an
        # execution-level volume/fee.  Keeping both contracts explicit lets
        # the state layer suppress replayed/out-of-order fills without
        # changing Binance's already-incremental execution contract.
        "quantity_mode": "delta" if is_trade_delta else "cumulative",
        "fee_mode": "delta" if fee_is_delta else "cumulative",
        "cumulative_quantity": (
            executed if executed_value is not None else None
        ),
        "cumulative_fee": (
            paid_fee if paid_fee_value is not None else None
        ),
        "cumulative_average_price": average,
    }


def _observed_fee(value: Any) -> bool:
    """Distinguish a supplied zero from the legacy parser's zero fallback."""
    if type(value) not in (int, str, float, Decimal):
        return False
    try:
        amount = Decimal(str(value))
        return (amount.is_finite() and amount >= 0 and math.isfinite(float(amount))
                and (not amount or float(amount) > 0))
    except (InvalidOperation, ValueError, OverflowError):
        return False


def _commission_asset(value: Any) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r"[A-Z][A-Z0-9]{1,11}", value) else None


def parse_binance_execution_report(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    event = payload.get("event") if isinstance(payload.get("event"), dict) else payload
    if str(event.get("e") or event.get("eventType") or "") != "executionReport":
        return None
    order_id = str(event.get("i") or event.get("orderId") or "")
    client_order_id = str(event.get("c") or event.get("clientOrderId") or "")
    execution_type = str(event.get("x") or event.get("executionType") or "").upper()
    order_status = str(event.get("X") or event.get("orderStatus") or "").upper()
    state = {
        "FILLED": "filled",
        "PARTIALLY_FILLED": "partially_filled",
        "CANCELED": "canceled",
        "REJECTED": "rejected",
        "EXPIRED": "expired",
        "NEW": "accepted",
    }.get(order_status, execution_type.lower() or "accepted")
    # A cancellation can have a new client ID (c) and a separate original ID (C).
    original_id = str(event.get("C") or event.get("origClientOrderId") or "") if state == "canceled" else ""
    units = _first_amount(event, "l", "lastExecutedQuantity")
    reference = _first_amount(event, "L", "lastExecutedPrice")
    commission = _first_amount(event, "n", "commissionAmount")
    terminal = _first_amount(event, "z", "cumulativeFilledQuantity")
    quantity = _float(units)
    price = _float(reference)
    trade_id = str(event.get("t") or event.get("tradeId") or "")
    symbol = str(event.get("s") or event.get("symbol") or "").strip().upper()
    event_id = f"binance:{order_id}:{trade_id or execution_type}:{order_status}:{quantity}"
    return {
        "event_id": f"{event_id}:symbol={symbol}" if symbol else event_id,
        "broker_id": "binance",
        **_amount_error(units, reference, commission, terminal),
        "order_id": original_id or client_order_id,
        **({"original_client_order_id": original_id} if original_id else {}),
        "broker_order_id": order_id,
        "symbol": symbol,
        "side": str(event.get("S") or event.get("side") or "").upper(),
        "quantity": quantity,
        "price": price,
        # z is order-level evidence, never another incremental trade.
        "terminal_executed_quantity": terminal,
        "fee": _float(commission),
        "actual_fee_observed": _observed_fee(commission),
        "fee_currency": _commission_asset(event.get("N", event.get("commissionAsset"))),
        "state": state,
        "occurred_at": datetime.fromtimestamp(_float(event.get("E") or event.get("eventTime") or 0) / 1000).strftime("%Y-%m-%d %H:%M:%S") if _float(event.get("E") or event.get("eventTime") or 0) > 0 else datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "raw_type": "binance_execution_report",
    }


def parse_binance_futures_order_update(
    payload: Any,
) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    event = (
        payload.get("data")
        if isinstance(payload.get("data"), dict)
        else payload
    )
    if str(event.get("e") or "") != "ORDER_TRADE_UPDATE":
        return None
    order = event.get("o") if isinstance(event.get("o"), dict) else {}
    order_id = str(order.get("i") or "")
    client_order_id = str(order.get("c") or "")
    execution_type = str(order.get("x") or "").upper()
    order_status = str(order.get("X") or "").upper()
    state = {
        "FILLED": "filled",
        "PARTIALLY_FILLED": "partially_filled",
        "CANCELED": "canceled",
        "REJECTED": "rejected",
        "EXPIRED": "expired",
        "NEW": "accepted",
    }.get(order_status, execution_type.lower() or "accepted")
    quantity = _float(order.get("l") or 0)
    reference = _first_amount(order, "L", "ap")
    price = _float(reference)
    trade_id = str(order.get("t") or "")
    event_time = _float(event.get("E") or order.get("T") or 0)
    symbol = str(order.get("s") or "").strip().upper()
    event_id = f"binance-futures:{order_id}:{trade_id or execution_type}:{order_status}:{quantity}"
    return {
        "event_id": f"{event_id}:symbol={symbol}" if symbol else event_id,
        "broker_id": "binance-futures",
        **_amount_error(order.get("l"), reference, order.get("n"), order.get("z")),
        "order_id": client_order_id,
        "broker_order_id": order_id,
        "symbol": symbol,
        "side": str(order.get("S") or "").upper(),
        "position_side": str(order.get("ps") or "BOTH").upper(),
        "reduce_only": order.get("R") is True,
        "quantity": quantity,
        "price": price,
        "terminal_executed_quantity": order.get("z"),
        "fee": _float(order.get("n") or 0),
        "actual_fee_observed": _observed_fee(order.get("n")),
        "fee_currency": _commission_asset(order.get("N")),
        "state": state,
        "occurred_at": (
            datetime.fromtimestamp(event_time / 1000).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            if event_time > 0
            else datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ),
        "raw_type": "binance_futures_order_trade_update",
    }


def _kis_notice_number(value: str) -> Decimal:
    # Never turn malformed broker values into a plausible zero fill.
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
        raise ValueError("KIS_NOTICE_INVALID_NUMBER")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("KIS_NOTICE_INVALID_NUMBER") from exc
    if not number.is_finite():
        raise ValueError("KIS_NOTICE_INVALID_NUMBER")
    return number


def _parse_kis_notice(fields: list[str], *, domestic: bool) -> dict[str, Any] | None:
    """CNTG_YN=1 is intake, 2 is an execution delta, never terminal proof.

    Official samples explicitly reuse CNTG_QTY as ORDER quantity on intake
    (including amendment/cancel/rejection).  A positive value cannot promote
    an intake message to a fill.  Neither notice supplies actual fees or an
    exact cumulative terminal order receipt.
    """
    if not isinstance(fields, (list, tuple)) or len(fields) != (26 if domestic else 25):
        return None
    if any(not isinstance(item, str) for item in fields):
        return None
    quantity_index, price_index, time_index, reject_index, kind_index = (
        (9, 10, 11, 12, 13) if domestic else (8, 9, 10, 11, 12)
    )
    order_no, symbol = fields[2].strip(), fields[8 if domestic else 7].strip().upper()
    side = {"01": "SELL", "02": "BUY"}.get(fields[4])
    kind, rejection, provider_time = fields[kind_index], fields[reject_index].upper(), fields[time_index]
    # Current scoped cash-equity scope is direct KRX only. Never relabel an
    # NXT/SOR notice or a truncated legacy frame with no route proof as KRX.
    venue = ({"1": "KRX"}.get(fields[19]) if domestic
        else {"6": "NASD", "7": "NYSE", "8": "AMEX"}.get(fields[18]))
    if (
        not order_no or not symbol or side is None or kind not in {"1", "2"}
        or rejection not in {"0", "1"}
        or venue is None
        or (provider_time != "" and not re.fullmatch(r"[0-9]{6}", provider_time))
        or (domestic and not provider_time)
    ):
        return None
    try:
        if provider_time:
            datetime.strptime(provider_time, "%H%M%S")
        # Official CNTG_QTY is ten integer digits. This bound also prevents
        # an out-of-schema large integer losing shares in the float bridge.
        if not re.fullmatch(r"[0-9]{1,10}", fields[quantity_index]):
            return None
        reported_quantity = _kis_notice_number(fields[quantity_index])
        if reported_quantity != reported_quantity.to_integral_value():
            return None
        reported_price = _kis_notice_number(fields[price_index] or "0")
        if domestic and fields[price_index] and not re.fullmatch(r"[0-9]{1,9}", fields[price_index]):
            return None
        if not domestic:
            # Official US CNTG_UNPR omits FOUR decimal places. Column24's
            # "12" is the documented field length, not a decimal-scale proof;
            # keep that raw field without inventing its interpretation.
            if fields[price_index] and not re.fullmatch(r"[0-9]{1,9}", fields[price_index]):
                return None
            reported_price /= Decimal(10000)
            if fields[24] and not re.fullmatch(r"[0-9]{1,12}", fields[24]):
                return None
    except (ValueError, InvalidOperation):
        return None
    rejected = rejection == "1"
    execution = kind == "2"
    if execution and (rejected or reported_quantity <= 0 or reported_price <= 0):
        return None
    quantity = float(reported_quantity) if execution else 0.0
    price = float(reported_price) if execution else 0.0
    if not all(math.isfinite(value) for value in (quantity, price)):
        return None
    prefix = "kis" if domestic else "kis-overseas"
    # Classification/raw hash distinguish same-second intake, rejection and
    # fills.  Provider time is retained without inventing a date/timezone.
    raw_hash = hashlib.sha256("^".join(fields).encode("utf-8")).hexdigest()
    return {
        "event_id": f"{prefix}:{order_no}:{provider_time}:{kind}:{rejection}:{raw_hash}",
        "broker_id": "kis", "order_id": "", "broker_order_id": order_no,
        "symbol": f"{symbol}.KS" if domestic and symbol.isdigit() and len(symbol) == 6 else symbol,
        "side": side, "quantity": quantity, "price": price,
        "fee": None, "actual_fee_observed": False, "fee_mode": "unavailable",
        "quantity_mode": "delta", "terminal": False,
        "execution_identity_status": "NO_OFFICIAL_EXECUTION_SEQUENCE_IN_NOTICE",
        "financial_projection_proven": False,
        # A rejected cancel/amendment intake does not reject the ORIGINAL
        # order. Only an exact official REST terminal receipt may close it.
        "state": "partially_filled" if execution else "intake_rejected" if rejected else "order_intake",
        "occurred_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "occurred_at_meaning": "LOCAL_NOTICE_PARSED_NOT_PROVIDER_EXECUTION_TIME",
        "provider_time": provider_time, "provider_time_zone": None,
        "notice_kind": "EXECUTION" if execution else "ORDER_INTAKE",
        "intake_correction_class": fields[5], "intake_acceptance_flag": fields[14 if domestic else 13] if len(fields) > (14 if domestic else 13) else None,
        "exchange": venue, "currency": "KRW" if domestic else "USD",
        "raw_alternate_price": None if domestic else fields[24],
        "reported_notice_quantity": str(reported_quantity), "raw_notice_hash": raw_hash,
        "raw_type": "kis_domestic_execution" if domestic else "kis_overseas_execution",
    }


def parse_kis_domestic_execution(fields: list[str]) -> dict[str, Any] | None:
    return _parse_kis_notice(fields, domestic=True)


def parse_kis_overseas_execution(fields: list[str]) -> dict[str, Any] | None:
    """Normalize official H0GSCNI0/H0GSCNI9 25-column notice."""
    return _parse_kis_notice(fields, domestic=False)


def _float(value: Any) -> float:
    try:
        amount = float(str(value or "0").replace(",", ""))
        return amount if math.isfinite(amount) else 0.0
    except (TypeError, ValueError):
        return 0.0


_BACKLOG_ERROR = "체결 수신 대기열이 가득 찼습니다. 주문·체결 내역을 다시 확인하세요."
_ACCOUNT_ERROR = "다른 계좌의 미저장 체결이 남아 있습니다. 기존 계좌의 원장을 먼저 대조하세요."


class _QueuedReport(dict):
    """Socket identity is private queue metadata, never part of the execution payload."""

    def __init__(self, event: dict[str, Any], scope: str) -> None:
        super().__init__(event)
        self.scope = scope


class ExecutionStreamGap(RuntimeError):
    """Drain the reports already received without claiming stream continuity."""

    def __init__(self, rows: list[dict[str, Any]], detail: str = _BACKLOG_ERROR) -> None:
        super().__init__(detail)
        self.rows = rows


class ExecutionStreamManager:
    """Reconnectable private order/execution streams with a durable audit log."""

    def __init__(
        self,
        data_root: Path,
        *,
        log_max_bytes: int = 5 * 1024 * 1024,
        log_backup_count: int = 3,
        binance_functional_stream_bridge: Any | None = None,
        on_queue_gap: Callable[[], None] | None = None,
    ) -> None:
        self.data_root = Path(data_root)
        self.log_max_bytes = max(1024, int(log_max_bytes))
        self.log_backup_count = max(1, int(log_backup_count))
        self._lock = threading.RLock()
        self._queue_space = threading.Condition(self._lock)
        self._in_flight: dict[str, dict[str, Any]] = {}
        self._reader = threading.local()
        # The one serialized poller acknowledges a drained batch only after
        # SQLite commits. Keep at most one queue plus one handoff per broker.
        self._ledger_batches: dict[str, tuple[str, list[dict[str, Any]]]] = {}
        self._queue_gaps: set[str] = set()
        self._on_queue_gap = on_queue_gap
        self._stop_events: dict[str, threading.Event] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._events: dict[str, deque[dict[str, Any]]] = {
            "kis": deque(maxlen=1000),
            "binance": deque(maxlen=1000),
            "binance-futures": deque(maxlen=1000),
            "upbit": deque(maxlen=1000),
        }
        self._status: dict[str, dict[str, Any]] = {}
        self._retry_reset_at: dict[str, float] = {}
        # Optional and fail-closed.  Ordinary Binance stream consumers retain
        # their existing queue/audit behavior when no functional bridge is
        # provided; the continuous functional lane never infers proof from
        # those ordinary queues.
        self._binance_functional_stream_bridge = (
            binance_functional_stream_bridge
        )
        self._binance_functional_receive_lock = threading.RLock()
        self._binance_functional_terminal_condition = threading.Condition()
        self._binance_functional_terminal_request_id = ""
        self._binance_functional_terminal_done = False
        self._binance_functional_terminal_error = ""
        self._binance_functional_terminal_result: dict[str, Any] = {}

    def begin_binance_functional_terminal_barrier(
        self,
        *,
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        """Receive a same-socket in-band cutoff ACK, then drain and stop.

        A process lock cannot prove the socket receive buffer is empty.  The
        sole reader sends an application-level ``time`` request on the exact
        authenticated connection and keeps reading/journaling until its
        ordered response arrives.  Only that reader may close intake.
        """

        bridge = self._binance_functional_stream_bridge
        if bridge is None:
            raise RuntimeError("Binance functional stream bridge is missing")
        with self._lock:
            event = self._stop_events.get("binance")
            thread = self._threads.get("binance")
            if event is None or thread is None or not thread.is_alive():
                raise RuntimeError("Binance functional stream owner is missing")
        deadline = time.monotonic() + max(0.1, float(timeout))
        with self._binance_functional_terminal_condition:
            if (
                self._binance_functional_terminal_request_id
                and not self._binance_functional_terminal_done
            ):
                raise RuntimeError("Binance terminal barrier is already pending")
            marker_id = "binance-terminal-" + uuid.uuid4().hex
            self._binance_functional_terminal_request_id = marker_id
            self._binance_functional_terminal_done = False
            self._binance_functional_terminal_error = ""
            self._binance_functional_terminal_result = {}
            self._binance_functional_terminal_condition.notify_all()
            while not self._binance_functional_terminal_done:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        "Binance in-band terminal marker response timed out"
                    )
                self._binance_functional_terminal_condition.wait(remaining)
            error = self._binance_functional_terminal_error
            marker_result = dict(self._binance_functional_terminal_result)
        if error:
            raise RuntimeError(error)
        thread.join(timeout=max(0.1, float(timeout)))
        if thread.is_alive():
            raise RuntimeError(
                "Binance functional stream did not stop at terminal barrier"
            )
        return {
            "barrierClosed": True,
            "readerJoined": True,
            **marker_result,
            "stream": bridge.snapshot(),
        }

    def start(self, brokers: Iterable[str] = ("kis", "binance", "upbit")) -> dict[str, Any]:
        with self._lock:
            for broker_id in brokers:
                name = str(broker_id).lower().strip()
                if name not in {
                    "kis",
                    "binance",
                    "binance-futures",
                    "upbit",
                } or (
                    name in self._threads
                    and self._threads[name].is_alive()
                ):
                    continue
                stop_event = threading.Event()
                if name == "binance" and self._binance_functional_stream_bridge is not None:
                    with self._binance_functional_terminal_condition:
                        self._binance_functional_terminal_request_id = ""
                        self._binance_functional_terminal_done = False
                        self._binance_functional_terminal_error = ""
                        self._binance_functional_terminal_result = {}
                self._stop_events[name] = stop_event
                thread = threading.Thread(
                    target=self._run,
                    args=(name, stop_event),
                    daemon=True,
                    name=f"{name}-execution-stream",
                )
                self._threads[name] = thread
                self._status[name] = {"running": True, "connected": False, "lastEventAt": "", "lastError": "", "reconnectCount": 0}
                thread.start()
        return self.snapshot()

    def stop(
        self,
        timeout: float = 5.0,
        *,
        brokers: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        selected = {
            str(item).lower().strip()
            for item in (
                tuple(brokers)
                if brokers is not None
                else tuple(self._threads)
            )
            if str(item).strip()
        }
        with self._lock:
            for name in selected:
                event = self._stop_events.get(name)
                if event is not None:
                    event.set()
            self._queue_space.notify_all()
            threads = [
                thread
                for name, thread in self._threads.items()
                if name in selected
            ]
        for thread in threads:
            thread.join(timeout=max(0.0, timeout))
        with self._lock:
            for name in selected:
                status = self._status.get(name)
                thread = self._threads.get(name)
                if status is not None:
                    status["running"] = bool(thread and thread.is_alive())
                    if not status["running"]:
                        status["connected"] = False
        return self.snapshot()

    def stop_brokers(
        self,
        brokers: Iterable[str],
        *,
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        """Stop only streams owned by one runtime, preserving shared peers."""

        return self.stop(timeout, brokers=brokers)

    def has_queue_gap(self) -> bool:
        with self._lock:
            return bool(self._queue_gaps or self._ledger_batches)

    def drain(
        self, broker_id: str, *, ledger_scope: str | None = None,
    ) -> list[dict[str, Any]]:
        name = str(broker_id).lower()
        with self._lock:
            queue = self._events.setdefault(name, deque(maxlen=1000))
            pending = self._ledger_batches.get(name)
            if pending and ledger_scope != pending[0]:
                raise RuntimeError(_ACCOUNT_ERROR)
            # Reprocess the oldest reports before new arrivals, using their
            # original IDs. Repeated write failures must not grow the batch.
            rows = list(pending[1]) if pending else []
            capacity = (queue.maxlen or 1000) + 1

            def same_account(row):
                return ledger_scope is None or getattr(row, "scope", ledger_scope) == ledger_scope

            while queue and len(rows) < capacity and same_account(queue[0]):
                rows.append(dict(queue.popleft()))
            if (not queue and name in self._in_flight and len(rows) < capacity
                    and same_account(self._in_flight[name])):
                rows.append(dict(self._in_flight.pop(name)))
                self._queue_space.notify_all()
            if ledger_scope is not None and rows:
                self._ledger_batches[name] = (ledger_scope, rows)
            if queue or name in self._in_flight:
                self._mark_queue_gap(name)
                if not same_account(queue[0] if queue else self._in_flight[name]):
                    raise ExecutionStreamGap(rows, _ACCOUNT_ERROR)
            if name in self._queue_gaps:
                self._queue_gaps.remove(name)
                raise ExecutionStreamGap(rows)
            return rows

    def commit_drain(self, broker_id: str, rows: list[dict[str, Any]]) -> None:
        """Release only the precise batch whose ledger transaction completed."""
        name = str(broker_id).lower()
        with self._lock:
            pending = self._ledger_batches.get(name)
            if pending and pending[1] is rows:
                del self._ledger_batches[name]

    def ingest_kis_domestic_fields(
        self,
        tr_id: str,
        fields: Iterable[str],
    ) -> dict[str, Any]:
        """Accept one H0STCNI0 notice from the shared market/private mux."""

        normalized_tr_id = str(tr_id or "").strip().upper()
        if normalized_tr_id != "H0STCNI0":
            raise ValueError("unsupported-kis-private-execution-tr-id")
        event = parse_kis_domestic_execution(
            [str(item) for item in fields]
        )
        if event is None:
            raise ValueError("malformed-kis-domestic-execution-notice")
        self._record("kis", event)
        return dict(event)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "schemaVersion": "broker-execution-streams-v1",
                "running": any(thread.is_alive() for thread in self._threads.values()),
                "brokers": {
                    key: {
                        **value,
                        "queuedEvents": (len(self._events.get(key, ())) + int(key in self._in_flight)
                                         + (len(self._ledger_batches[key][1]) if key in self._ledger_batches else 0)),
                        **({"lastError": _BACKLOG_ERROR, "connected": False} if key in self._queue_gaps else {}),
                    }
                    for key, value in self._status.items()
                },
            }

    def _run(self, broker_id: str, stop_event: threading.Event) -> None:
        failures = 0
        while not stop_event.is_set():
            # Don't read a new socket over a report still awaiting handoff.
            with self._queue_space:
                if broker_id in self._in_flight:
                    self._queue_space.wait(timeout=1.0)
                    continue
                self._retry_reset_at.pop(broker_id, None)
            try:
                self._reader.scope = account_observation_scopes()[broker_id]
                if broker_id == "upbit":
                    self._run_upbit(stop_event)
                elif broker_id == "binance-futures":
                    self._run_binance_futures(stop_event)
                elif broker_id == "binance":
                    self._run_binance(stop_event)
                else:
                    self._run_kis(stop_event)
            except Exception as exc:  # process boundary; status is deliberately credential-free.
                message, minimum_wait = _stream_failure(exc)
                with self._lock:
                    if time.monotonic() >= self._retry_reset_at.pop(broker_id, math.inf):
                        failures = 0
                    status = self._status[broker_id]
                    status["connected"] = False
                    status["lastError"] = message
                    status["reconnectCount"] = int(status.get("reconnectCount") or 0) + 1
                stop_event.wait(max(minimum_wait, _RECONNECT_DELAYS[failures]))
                failures = min(failures + 1, len(_RECONNECT_DELAYS) - 1)
        with self._lock:
            status = self._status.get(broker_id)
            if status is not None:
                status["running"] = False
                status["connected"] = False

    def _run_upbit(self, stop_event: threading.Event) -> None:
        import websocket  # type: ignore[import-not-found]

        access_key = os.getenv("UPBIT_ACCESS_KEY", "").strip()
        secret_key = os.getenv("UPBIT_SECRET_KEY", "").strip()
        if not access_key or not secret_key:
            raise _StreamRejected("Upbit private stream credentials missing")
        token = upbit_websocket_token(access_key, secret_key)
        socket = websocket.create_connection(
            "wss://api.upbit.com/websocket/v1/private",
            header=[f"Authorization: Bearer {token}"],
            timeout=20,
        )
        try:
            socket.send(json.dumps([{"ticket": f"live-trader-{uuid.uuid4()}"}, {"type": "myOrder"}, {"format": "DEFAULT"}]))
            with self._lock:
                self._status["upbit"].update({"connected": True, "lastError": ""})
                # Idle private streams may receive no order events. A stable
                # connection also earns a reset, an immediately closed one does not.
                self._retry_reset_at["upbit"] = time.monotonic() + 60
            while not stop_event.is_set():
                try:
                    raw = socket.recv()
                except Exception as exc:
                    if type(exc).__name__ == "WebSocketTimeoutException":
                        socket.ping()
                        continue
                    raise
                payload = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
                if isinstance(payload, dict) and payload.get("error") is not None:
                    raise _StreamRejected("Upbit private stream subscription failed")
                event = parse_upbit_my_order(payload)
                if event:
                    self._record("upbit", event)
        finally:
            _close_execution_socket(socket)

    def _run_binance(self, stop_event: threading.Event) -> None:
        import websocket  # type: ignore[import-not-found]

        api_key = os.getenv("BINANCE_API_KEY", "").strip()
        api_secret = os.getenv("BINANCE_API_SECRET", "").strip()
        if not api_key or not api_secret:
            raise _StreamRejected("Binance private stream credentials missing")
        bridge = self._binance_functional_stream_bridge
        # The functional journal's continuity SLA is five seconds.  A
        # 20-second blocking recv would hide a half-open socket far too long;
        # ordinary stream behavior remains unchanged when no bridge is bound.
        socket = websocket.create_connection(
            "wss://ws-api.binance.com:443/ws-api/v3",
            timeout=2 if bridge is not None else 20,
        )
        try:
            request_id = str(uuid.uuid4())
            params = binance_stream_subscription_params(api_key, api_secret)
            socket.send(json.dumps({
                "id": request_id,
                "method": "userDataStream.subscribe.signature",
                "params": params,
            }))
            subscription_confirmed = bridge is None
            liveness_request_id = ""
            liveness_sent_monotonic = 0.0
            terminal_sent_id = ""
            if bridge is None:
                # Preserve the ordinary stream's existing status semantics.  The
                # stricter ACK proof below exists only when the isolated
                # functional bridge was explicitly installed.
                with self._lock:
                    self._status["binance"].update(
                        {"connected": True, "lastError": ""}
                    )
            while not stop_event.is_set():
                inbound_ticket = ""
                terminal_ack: dict[str, Any] | None = None
                if bridge is not None and subscription_confirmed:
                    with self._binance_functional_terminal_condition:
                        pending_terminal_id = (
                            self._binance_functional_terminal_request_id
                        )
                    if pending_terminal_id and not terminal_sent_id:
                        # This write alone proves nothing.  Continue receiving
                        # every preceding frame until this exact response is
                        # observed on the same authenticated connection.
                        socket.send(
                            json.dumps(
                                {
                                    "id": pending_terminal_id,
                                    "method": "time",
                                }
                            )
                        )
                        terminal_sent_id = pending_terminal_id
                try:
                    if bridge is None or not subscription_confirmed:
                        raw = socket.recv()
                    else:
                        # Pair the socket receive and durable intake ticket
                        # under the same state-owned fence.  A terminal barrier
                        # can therefore never archive while a frame is already
                        # read but not yet visible as in-flight.
                        with self._binance_functional_receive_lock:
                            raw = socket.recv()
                            begin_inbound = getattr(
                                bridge, "begin_inbound_frame", None
                            )
                            if callable(begin_inbound):
                                inbound_ticket = begin_inbound()
                except Exception as exc:
                    if type(exc).__name__ == "WebSocketTimeoutException":
                        if bridge is None:
                            socket.ping()
                            continue
                        now_monotonic = time.monotonic()
                        if liveness_request_id and (
                            now_monotonic - liveness_sent_monotonic >= 5.0
                        ):
                            raise RuntimeError(
                                "Binance functional stream liveness response deadline missed"
                            )
                        if not liveness_request_id:
                            # Binance WebSocket API ``time`` is an
                            # application-level round trip on this exact
                            # authenticated socket.  Only its matching inbound
                            # response renews durable continuity; the write
                            # itself proves nothing.
                            liveness_request_id = str(uuid.uuid4())
                            liveness_sent_monotonic = now_monotonic
                            socket.send(
                                json.dumps(
                                    {
                                        "id": liveness_request_id,
                                        "method": "time",
                                    }
                                )
                            )
                        continue
                    raise
                try:
                    payload = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
                    _check_binance_throttle(payload)
                    if terminal_sent_id and payload.get("id") == terminal_sent_id:
                        status = int(payload.get("status") or 0)
                        result = payload.get("result")
                        server_time_ms = (
                            int(result.get("serverTime") or 0)
                            if isinstance(result, dict)
                            else 0
                        )
                        if status != 200 or server_time_ms <= 0:
                            raise RuntimeError(
                                "Binance functional terminal marker response is invalid"
                            )
                        if bridge is None:
                            raise RuntimeError(
                                "Binance functional terminal marker bridge disappeared"
                            )
                        terminal_ack = dict(
                            bridge.on_terminal_marker(
                                marker_id=terminal_sent_id,
                                server_time_ms=server_time_ms,
                            )
                        )
                    elif liveness_request_id and payload.get("id") == liveness_request_id:
                        status = int(payload.get("status") or 0)
                        result = payload.get("result")
                        if (
                            status != 200
                            or not isinstance(result, dict)
                            or int(result.get("serverTime") or 0) <= 0
                        ):
                            raise RuntimeError(
                                "Binance functional stream liveness response is invalid"
                            )
                        if bridge is not None:
                            bridge.on_transport_liveness()
                        liveness_request_id = ""
                        liveness_sent_monotonic = 0.0
                        continue
                    if terminal_ack is not None:
                        pass
                    elif payload.get("id") == request_id:
                        status = int(payload.get("status") or 0)
                        if status != 200:
                            raise _StreamRejected("Binance user stream subscription failed")
                        if bridge is not None and subscription_confirmed:
                            raise RuntimeError(
                                "duplicate Binance user stream subscription ACK"
                            )
                        if bridge is not None:
                            bridge.on_subscription_confirmed()
                        subscription_confirmed = True
                        with self._lock:
                            self._retry_reset_at["binance"] = 0.0
                            self._status["binance"].update(
                                {"connected": True, "lastError": ""}
                            )
                        continue
                    elif not subscription_confirmed:
                        raise RuntimeError(
                            "Binance user-data event arrived before subscription ACK"
                        )
                    else:
                        if bridge is not None:
                            # The durable bridge sees execution, account-position, and
                            # balance events before the ordinary execution-only parser.
                            # Unsupported events deliberately tear down and mark a gap.
                            bridge.on_payload(payload)
                        event = parse_binance_execution_report(payload)
                        if event:
                            self._record("binance", event)
                finally:
                    if bridge is not None and inbound_ticket:
                        finish_inbound = getattr(
                            bridge, "finish_inbound_frame", None
                        )
                        if not callable(finish_inbound):
                            raise RuntimeError(
                                "Binance functional inbound fence is incomplete"
                            )
                        finish_inbound(inbound_ticket)
                if terminal_ack is not None:
                    bridge.close_terminal_intake(timeout_seconds=5.0)
                    stop_event.set()
                    terminal_ack.update(
                        {
                            "inBandMarkerReceived": True,
                            "markerConnection": "AUTHENTICATED_BINANCE_WS_API_V3",
                        }
                    )
                    with self._binance_functional_terminal_condition:
                        self._binance_functional_terminal_result = terminal_ack
                        self._binance_functional_terminal_done = True
                        self._binance_functional_terminal_condition.notify_all()
                    break
        finally:
            with self._binance_functional_terminal_condition:
                if (
                    self._binance_functional_terminal_request_id
                    and not self._binance_functional_terminal_done
                ):
                    self._binance_functional_terminal_error = (
                        "Binance stream closed before the in-band terminal marker"
                    )
                    self._binance_functional_terminal_done = True
                    self._binance_functional_terminal_condition.notify_all()
            try:
                if bridge is not None:
                    bridge.on_disconnect(
                        "Binance user stream socket closed or reconnecting"
                    )
            finally:
                _close_execution_socket(socket)

    def _run_binance_futures(self, stop_event: threading.Event) -> None:
        import websocket  # type: ignore[import-not-found]

        api_key = os.getenv("BINANCE_API_KEY", "").strip()
        if not api_key:
            raise _StreamRejected("Binance Futures private stream credentials missing")
        base_url = (
            os.getenv("BINANCE_FUTURES_BASE_URL", "").strip()
            or _BINANCE_FUTURES_PRIVATE_REST_BASE
        ).rstrip("/")
        stream_base = (
            os.getenv("BINANCE_FUTURES_STREAM_URL", "").strip()
            or _BINANCE_FUTURES_PRIVATE_STREAM_BASE
        ).rstrip("/")
        if base_url != _BINANCE_FUTURES_PRIVATE_REST_BASE:
            raise RuntimeError(
                "Binance Futures private REST origin must be the official "
                "production endpoint"
            )
        if stream_base != _BINANCE_FUTURES_PRIVATE_STREAM_BASE:
            raise RuntimeError(
                "Binance Futures private stream origin must be the official "
                "production endpoint"
            )
        listen_key_url = f"{base_url}/fapi/v1/listenKey"
        request = urllib.request.Request(
            listen_key_url,
            data=b"",
            headers={"X-MBX-APIKEY": api_key},
            method="POST",
        )
        with _open_authenticated_broker_request(
            request,
            timeout=10,
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))
        listen_key = str(payload.get("listenKey") or "")
        if not listen_key:
            raise RuntimeError(
                "Binance Futures listenKey 발급에 실패했습니다."
            )
        socket = websocket.create_connection(
            f"{stream_base}/{listen_key}",
            timeout=20,
        )
        last_keepalive = time.monotonic()
        with self._lock:
            self._status["binance-futures"].update(
                {"connected": True, "lastError": ""}
            )
            self._retry_reset_at["binance-futures"] = time.monotonic() + 60
        try:
            while not stop_event.is_set():
                if time.monotonic() - last_keepalive >= 30 * 60:
                    keepalive = urllib.request.Request(
                        listen_key_url,
                        data=b"",
                        headers={"X-MBX-APIKEY": api_key},
                        method="PUT",
                    )
                    with _open_authenticated_broker_request(
                        keepalive,
                        timeout=10,
                    ):
                        pass
                    last_keepalive = time.monotonic()
                try:
                    raw = socket.recv()
                except Exception as exc:
                    if type(exc).__name__ == "WebSocketTimeoutException":
                        socket.ping()
                        continue
                    raise
                payload = json.loads(
                    raw.decode("utf-8")
                    if isinstance(raw, bytes)
                    else raw
                )
                event = parse_binance_futures_order_update(payload)
                if event:
                    self._record("binance-futures", event)
        finally:
            try:
                _close_execution_socket(socket)
            finally:
                try:
                    close_request = urllib.request.Request(
                        listen_key_url,
                        data=b"",
                        headers={"X-MBX-APIKEY": api_key},
                        method="DELETE",
                    )
                    with _open_authenticated_broker_request(
                        close_request,
                        timeout=10,
                    ):
                        pass
                except Exception:
                    pass

    def _run_kis(self, stop_event: threading.Event) -> None:
        import websocket  # type: ignore[import-not-found]

        app_key = os.getenv("KIS_APP_KEY", "").strip()
        app_secret = os.getenv("KIS_APP_SECRET", "").strip()
        hts_id = os.getenv("KIS_HTS_ID", "").strip()
        if not app_key or not app_secret or not hts_id:
            raise _StreamRejected("KIS private stream credentials/HTS ID missing")
        account_id = (
            f"{os.getenv('KIS_ACCOUNT_NO', '').strip()}-"
            f"{os.getenv('KIS_ACCOUNT_PRODUCT_CODE', '').strip()}"
        )
        app_key_id = "sha256:" + hashlib.sha256(
            app_key.encode("utf-8")
        ).hexdigest()
        owner_id = f"live_trader:legacy-private:{os.getpid()}:{id(self)}"
        socket = None
        GLOBAL_KIS_WEBSOCKET_OWNERS.claim(
            account_id=account_id,
            app_key_id=app_key_id,
            owner_id=owner_id,
            environment="LIVE",
        )
        try:
            request = urllib.request.Request(
                "https://openapi.koreainvestment.com:9443/oauth2/Approval",
                data=json.dumps({"grant_type": "client_credentials", "appkey": app_key, "secretkey": app_secret}).encode(),
                headers={"content-type": "application/json; charset=utf-8"},
                method="POST",
            )
            # Approval has a separate, shared app-key-only rate limit.
            GLOBAL_KIS_REST_LIMITERS.get_approval(app_key).acquire()
            with _open_authenticated_broker_request(
                request,
                timeout=10,
            ) as response:
                approval = json.loads(response.read().decode())
            approval_key = str(approval.get("approval_key") or "") if isinstance(approval, dict) else ""
            if not approval_key:
                raise _StreamRejected("KIS private stream approval failed")
            socket = websocket.create_connection("ws://ops.koreainvestment.com:21000/tryitout", timeout=20)
            pending = {"H0STCNI0", "H0GSCNI0"}
            for tr_id in ("H0STCNI0", "H0GSCNI0"):
                socket.send(json.dumps({
                    "header": {"approval_key": approval_key, "custtype": "P", "tr_type": "1", "content-type": "utf-8"},
                    "body": {"input": {"tr_id": tr_id, "tr_key": hts_id}},
                }))
            aes: dict[str, tuple[str, str]] = {}
            with self._lock:
                self._status["kis"].update({"connected": True, "lastError": ""})
            while not stop_event.is_set():
                try:
                    raw = socket.recv()
                except Exception as exc:
                    if type(exc).__name__ == "WebSocketTimeoutException":
                        socket.ping()
                        continue
                    raise
                if raw in ("", b"") and getattr(socket, "connected", None) is False:
                    raise ConnectionError("KIS private stream closed by peer")
                text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
                if text.startswith("{"):
                    payload = json.loads(text)
                    header = payload.get("header") if isinstance(payload, dict) else {}
                    body = payload.get("body") if isinstance(payload, dict) else {}
                    tr_id = str(header.get("tr_id") or "") if isinstance(header, dict) else ""
                    if tr_id in ("H0STCNI0", "H0GSCNI0") and isinstance(body, dict) and "rt_cd" in body:
                        if str(body["rt_cd"]) != "0":
                            raise _StreamRejected("KIS private stream subscription failed")
                        pending.discard(tr_id)
                        if not pending:
                            with self._lock:
                                self._retry_reset_at["kis"] = 0.0
                    output = body.get("output") if isinstance(body, dict) else {}
                    if isinstance(output, dict) and output.get("key") and output.get("iv"):
                        aes[tr_id] = (str(output["key"]), str(output["iv"]))
                    if tr_id.upper() == "PINGPONG":
                        socket.send(text)
                    continue
                if not text.startswith("1|"):
                    continue
                parts = text.split("|", 3)
                if len(parts) < 4 or parts[1] not in aes:
                    continue
                fields = self._decrypt_kis(parts[3], *aes[parts[1]]).split("^")
                event = parse_kis_domestic_execution(fields) if parts[1] == "H0STCNI0" else parse_kis_overseas_execution(fields)
                if event:
                    self._record("kis", event)
        finally:
            try:
                if socket is not None:
                    _close_execution_socket(socket)
            finally:
                GLOBAL_KIS_WEBSOCKET_OWNERS.release(
                    account_id=account_id,
                    app_key_id=app_key_id,
                    owner_id=owner_id,
                )

    @staticmethod
    def _decrypt_kis(ciphertext: str, key: str, iv: str) -> str:
        try:
            from Crypto.Cipher import AES  # type: ignore[import-not-found]
            from Crypto.Util.Padding import unpad  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError("pycryptodome is required for KIS execution notifications") from exc
        decoded = AES.new(key.encode(), AES.MODE_CBC, iv.encode()).decrypt(base64.b64decode(ciphertext))
        return unpad(decoded, AES.block_size).decode("utf-8")

    def _mark_queue_gap(self, broker_id: str) -> None:
        self._queue_gaps.add(broker_id)
        if self._on_queue_gap is not None:
            self._on_queue_gap()

    def _record(self, broker_id: str, event: dict[str, Any]) -> None:
        scope = getattr(self._reader, "scope", None) or account_observation_scopes()[broker_id]
        with self._lock:
            queue = self._events[broker_id]
            # The isolated Binance bridge journals before this observer. It
            # has no queue consumer, only a rolling window for diagnostics.
            rolling = broker_id == "binance" and self._binance_functional_stream_bridge is not None
            pending = None
            if len(queue) < queue.maxlen or rolling:
                queue.append(_QueuedReport(event, scope))
            elif broker_id in self._in_flight:
                # A second producer must never overwrite the first handoff.
                self._mark_queue_gap(broker_id)
                raise RuntimeError(_BACKLOG_ERROR)
            elif not (event.get("event_id") and event == queue[-1]
                      and getattr(queue[-1], "scope", scope) == scope):
                # Only exact adjacent retransmissions can share a queued row.
                # Preserve the report before audit I/O, even if the disk fails.
                pending = self._in_flight[broker_id] = _QueuedReport(event, scope)
            status = self._status.setdefault(
                broker_id,
                {
                    "running": False,
                    "connected": False,
                    "lastEventAt": "",
                    "lastError": "",
                    "reconnectCount": 0,
                    "source": "external-multiplexed-feed",
                },
            )
            status["lastEventAt"] = str(event.get("occurred_at") or "")
            if status.get("connected"):
                self._retry_reset_at[broker_id] = 0.0
            try:
                self._write_audit(event)
            except (OSError, TypeError, ValueError):
                if pending is not None:
                    self._mark_queue_gap(broker_id)
                raise
            if pending is None:
                return
            # Waiting releases the lock for drain/stop. A timed-out report
            # remains available to the consumer before another socket opens.
            stop = self._stop_events.get(broker_id)
            self._queue_space.wait_for(
                lambda: self._in_flight.get(broker_id) is not pending or (stop is not None and stop.is_set()),
                timeout=2.0,
            )
            if self._in_flight.get(broker_id) is pending:
                self._mark_queue_gap(broker_id)
                if stop is None or not stop.is_set():
                    raise RuntimeError(_BACKLOG_ERROR)

    def _write_audit(self, event: dict[str, Any]) -> None:
        log_dir = self.data_root / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        path = log_dir / "broker_execution_stream.jsonl"
        line = json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n"
        self._rotate_log_if_needed(path, len(line.encode("utf-8")))
        with path.open("a", encoding="utf-8") as handle:
            handle.write(line)

    def _rotate_log_if_needed(self, path: Path, incoming_bytes: int) -> None:
        try:
            current_size = path.stat().st_size
        except FileNotFoundError:
            return
        if current_size + incoming_bytes <= self.log_max_bytes:
            return
        oldest = path.with_name(f"{path.name}.{self.log_backup_count}")
        if oldest.exists():
            oldest.unlink()
        for index in range(self.log_backup_count - 1, 0, -1):
            source = path.with_name(f"{path.name}.{index}")
            if source.exists():
                source.replace(path.with_name(f"{path.name}.{index + 1}"))
        path.replace(path.with_name(f"{path.name}.1"))
