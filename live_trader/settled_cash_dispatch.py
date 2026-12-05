"""Bind broker cash evidence to an exact Live Trader cash buy before the wire."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from trading_runtime.order_coordination import CoordinationError, canonical_request_hash, credential_account_identity


_KIS_CASH_CHECK = ContextVar("live_kis_cash_check", default=None)
_TOSS_CONFIGURATION = ("TOSS_CLIENT_ID", "TOSS_CLIENT_SECRET", "TOSS_ACCOUNT_SEQ")
OFFICIAL_CASH_PROOF = object()


class CashEvidenceNotSent(CoordinationError):
    """The provider could not prove this cash buy before any mutation."""


def _positive(value):
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number <= 0:
            raise ValueError
        return number
    except (InvalidOperation, ValueError, TypeError):
        raise CoordinationError("CASH_RESERVATION_BOUNDED_WIRE_REQUIRED") from None


@dataclass(frozen=True)
class CashBuyWire:
    broker: str
    account_identity: str
    currency: str
    symbol: str
    client_order_id: str
    quantity: Decimal
    limit_price: Decimal
    request_hash: str
    exchange: str | None = None


def read_cash_buy_evidence(reader, wire):
    from trading_runtime.cash_reservations import CashReservationEvidence, cash_order_cost_units

    if not callable(reader):
        raise CashEvidenceNotSent("STOCK_CASH_EVIDENCE_REQUIRED")
    try:
        evidence = reader(wire)
    except CoordinationError as exc:
        raise CashEvidenceNotSent(exc.code) from exc
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, ArithmeticError):
        raise CashEvidenceNotSent("STOCK_CASH_EVIDENCE_REQUIRED") from None
    if type(evidence) is not CashReservationEvidence:
        raise CashEvidenceNotSent("STOCK_CASH_EVIDENCE_REQUIRED")
    if (evidence.account_identity != wire.account_identity or evidence.request_hash != wire.request_hash
            or evidence.currency != wire.currency or evidence.broker != wire.broker or evidence.unit_scale != 8
            or evidence.order_cost_units < cash_order_cost_units(wire.quantity, wire.limit_price, 0, unit_scale=8)):
        raise CashEvidenceNotSent("CASH_RESERVATION_WIRE_MISMATCH")
    return evidence


def read_official_toss_cash_buy_evidence(wire, *, api, settings):
    from trading_runtime.toss_cash_reservation import read_toss_cash_buy_evidence

    return read_toss_cash_buy_evidence(api, account_identity=wire.account_identity,
                                       account_seq=settings.get("TOSS_ACCOUNT_SEQ"), currency=wire.currency)


def toss_account_identity(api, settings):
    seq = str(settings.get("TOSS_ACCOUNT_SEQ") or "").strip()
    rows = api.accounts()
    if not isinstance(rows, list) or not seq:
        raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_REQUIRED")
    matches = [row for row in rows if isinstance(row, dict) and str(row.get("accountSeq")) == seq]
    if len(matches) != 1 or matches[0].get("accountType") != "BROKERAGE":
        raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_REQUIRED")
    try:
        return credential_account_identity(broker="toss", api_key=settings.get("TOSS_CLIENT_ID", ""),
            account_number=matches[0].get("accountNo", ""), account_product="VERIFIED_ACCOUNT_NUMBER")
    except CoordinationError:
        raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_REQUIRED") from None


def toss_buy_wire(body, *, currency, identity):
    if (body.get("side") != "BUY" or body.get("orderType") != "LIMIT" or currency not in {"KRW", "USD"}
            or not isinstance(body.get("clientOrderId"), str) or not body["clientOrderId"] or not body.get("symbol")):
        raise CoordinationError("CASH_RESERVATION_BOUNDED_WIRE_REQUIRED")
    return CashBuyWire("toss", identity, currency, body["symbol"], body["clientOrderId"],
        _positive(body.get("quantity")), _positive(body.get("price")),
        canonical_request_hash({"broker": "toss", "account": identity, "currency": currency, "body": body}))


def assert_toss_configuration(settings, current):
    if any(current.get(key) != settings.get(key) for key in _TOSS_CONFIGURATION):
        raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_CHANGED")


def _kis_buy_hash(url, body, headers, client_id):
    header_values = {key.lower(): value for key, value in headers.items()}
    return canonical_request_hash({"broker": "kis", "url": url, "body": body, "tr_id": header_values.get("tr_id"),
                                   "clientOrderId": client_id})


def kis_buy_wire(prepared, intent, settings):
    from .kis_overseas_funding import resolve_funding_mode
    from .live_adapters import KIS_DOMESTIC_ORDER_ENDPOINT, KIS_LIVE_BASE_URL, KIS_OVERSEAS_DAY_ORDER_ENDPOINT, KIS_OVERSEAS_ORDER_ENDPOINT, split_kis_account

    body = prepared.body or {}
    endpoint = prepared.endpoint
    if (prepared.provider != "kis" or prepared.method != "POST" or not prepared.can_send
            or endpoint not in {KIS_DOMESTIC_ORDER_ENDPOINT, KIS_OVERSEAS_ORDER_ENDPOINT, KIS_OVERSEAS_DAY_ORDER_ENDPOINT}
            or prepared.url != KIS_LIVE_BASE_URL + endpoint or body.get("ORD_DVSN") != "00"
            or resolve_funding_mode(settings) == "INTEGRATED_MARGIN"):
        raise CoordinationError("CASH_RESERVATION_BOUNDED_WIRE_REQUIRED")
    cano, product = split_kis_account(settings.get("KIS_ACCOUNT_NO", ""), settings.get("KIS_ACCOUNT_PRODUCT_CODE", ""))
    if ((body.get("CANO"), body.get("ACNT_PRDT_CD")) != (cano, product)
            or prepared.headers.get("appkey") != settings.get("KIS_APP_KEY")
            or prepared.headers.get("appsecret") != settings.get("KIS_APP_SECRET")):
        raise CoordinationError("CASH_RESERVATION_ACCOUNT_PERMISSION_REQUIRED")
    identity = credential_account_identity(broker="kis", account_number=cano, account_product=product)
    currency = "KRW" if endpoint == KIS_DOMESTIC_ORDER_ENDPOINT else "USD"
    client_id = str(intent.get("identifier") or intent.get("client_order_id") or intent.get("clientOrderId") or "").strip()
    if not client_id or not body.get("PDNO"):
        raise CoordinationError("CASH_RESERVATION_BOUNDED_WIRE_REQUIRED")
    return CashBuyWire("kis", identity, currency, body["PDNO"], client_id, _positive(body.get("ORD_QTY")),
        _positive(body.get("ORD_UNPR" if currency == "KRW" else "OVRS_ORD_UNPR")),
        _kis_buy_hash(prepared.url, body, prepared.headers, client_id), body.get("OVRS_EXCG_CD"))


@contextmanager
def kis_cash_wire_check(wire, callback):
    token = _KIS_CASH_CHECK.set((wire, callback))
    try:
        yield
    finally:
        _KIS_CASH_CHECK.reset(token)


def recheck_kis_cash_wire(url, body, headers):
    bound = _KIS_CASH_CHECK.get()
    if bound is None:
        return
    wire, callback = bound
    if _kis_buy_hash(url, body, headers, wire.client_order_id) != wire.request_hash:
        raise CoordinationError("CASH_RESERVATION_WIRE_MISMATCH")
    callback()
