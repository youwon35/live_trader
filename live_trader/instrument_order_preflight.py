"""Fresh Binance order rules and broker evidence for reviewed instruments."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, DecimalException, localcontext
import hmac
import re
from urllib.parse import parse_qsl

from trading_runtime.binance_spot_notional import (
    SpotNotionalError,
    spot_notional_reference_minutes,
    validate_spot_order_notional,
)
from trading_runtime.instrument_eligibility import (
    InstrumentEligibilityError,
    assert_instrument_order_eligible,
    binance_spot_order_permission,
    requires_instrument_order_eligibility,
)

from .live_adapters import (
    BINANCE_FUTURES_ORDER_ENDPOINT, BINANCE_ORDER_ENDPOINT, normalize_side,
    sign_binance_query, split_kis_account,
)
from .read_only_account import ORIGINS, ReadOnlyBrokerReader, runtime_settings


def utc_now():
    return datetime.now(timezone.utc)


def targeted_symbol(symbol):
    return requires_instrument_order_eligibility(
        symbol.strip().upper().removesuffix(".PERP").replace("-", "") if isinstance(symbol, str) else symbol
    )


def _reader():
    return ReadOnlyBrokerReader(runtime_settings())


def _number(value, *, zero=False):
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    number = Decimal(str(value))
    if not number.is_finite() or number < 0 or (not zero and number == 0):
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    return number


def _switch(value):
    return value if type(value) is bool else None


def _wire(prepared, provider, api_key, *, reviewed):
    endpoint = BINANCE_FUTURES_ORDER_ENDPOINT if provider == "binance-futures" else BINANCE_ORDER_ENDPOINT
    path, separator, query = prepared.url.partition("?")
    pairs = parse_qsl(query, strict_parsing=True, keep_blank_values=True)
    wire = dict(pairs)
    if (prepared.provider != provider or prepared.method != "POST" or not prepared.can_send
            or prepared.endpoint != endpoint or path != ORIGINS[provider] + endpoint or not separator
            or len(wire) != len(pairs) or not wire.pop("signature", None) or not wire.pop("timestamp", None)
            or not hmac.compare_digest(prepared.headers.get("X-MBX-APIKEY", ""), api_key)
            or not re.fullmatch(r"[A-Z0-9]{2,32}", wire.get("symbol", ""))
            or (reviewed and wire["symbol"] != "BTCUSDT") or wire.get("side") not in {"BUY", "SELL"}
            or wire.get("type") not in {"LIMIT", "MARKET"}):
        raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
    return wire


def _filter_map(symbol):
    filters = symbol.get("filters")
    if not isinstance(filters, list):
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    result = {}
    for row in filters:
        kind = row.get("filterType") if isinstance(row, dict) else None
        if not isinstance(kind, str) or not kind or kind in result:
            raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
        result[kind] = row
    return result


def _binance_limit_price(wire, filters, *, futures):
    rule = filters.get("PRICE_FILTER")
    if not rule or not {"minPrice", "maxPrice", "tickSize"} <= rule.keys():
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    minimum, maximum, tick = (
        _number(rule[key], zero=True) for key in ("minPrice", "maxPrice", "tickSize")
    )
    if maximum and minimum > maximum:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    price = _number(wire["price"])
    if price < minimum or (maximum and price > maximum):
        raise InstrumentEligibilityError("INSTRUMENT_PRICE_RANGE")
    # USDⓈ-M offsets the grid from minPrice. Spot applies the grid from zero.
    offset = minimum if futures else Decimal(0)
    if tick and (price - offset) % tick:
        raise InstrumentEligibilityError("INSTRUMENT_PRICE_STEP")
    return price


def _binance_lot(filters, *, futures, market):
    standard = filters["LOT_SIZE"]
    lots = [filters["MARKET_LOT_SIZE"]] if market and futures else (
        [standard, filters["MARKET_LOT_SIZE"]] if market else [standard]
    )
    minimum = max(_number(lot["minQty"], zero=True) for lot in lots)
    maxima = [_number(lot["maxQty"], zero=True) for lot in lots]
    steps = [_number(lot["stepSize"], zero=True) for lot in lots]
    step = max(steps) or _number(standard["stepSize"])
    if minimum <= 0 or not any(maxima) or any(step % value for value in steps if value):
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    return minimum, min(value for value in maxima if value), step


def _futures_minimum(filters, *, reduce_only):
    applicable = [_number(filters[kind][field], zero=True) for kind, field in
                  (("MIN_NOTIONAL", "notional"), ("NOTIONAL", "minNotional")) if kind in filters]
    if not applicable:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
    # Binance USD-M explicitly exempts a wire reduceOnly order.
    return Decimal(0) if reduce_only else max(applicable)


def _depth_quantity(reader, symbol, quote, step):
    try:
        depth, _ = reader._get("binance", "/api/v3/depth", query={"symbol": symbol, "limit": 100})
        asks = depth["asks"]
        if not isinstance(asks, list) or not 0 < len(asks) <= 100:
            raise ValueError("Invalid order book")
        with localcontext() as context:
            context.prec = 80
            quantity, prior_price = Decimal(0), Decimal(0)
            for row in asks:
                if not isinstance(row, list) or len(row) != 2:
                    raise ValueError("Invalid ask")
                price, units = (_number(value) for value in row)
                if price <= prior_price:
                    raise ValueError("Unsorted asks")
                value = units * price
                if quote <= value:
                    # Floor the number of steps directly, avoiding a rounded
                    # intermediate base quantity for the final ask.
                    return ((quantity * price + quote) // (step * price)) * step
                quantity += units
                quote -= value
                prior_price = price
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, DecimalException) as exc:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED") from exc
    # The visible book gave a lower bound only. Never use it to establish a max.
    raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED")


def _reference_observation(value, timestamp):
    if type(timestamp) is not int or timestamp <= 0:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED")
    return _number(value), datetime.fromtimestamp(timestamp / 1000, timezone.utc)


def _market_reference(reader, symbol, minutes):
    if minutes:
        ticker, _ = reader._get("binance", "/api/v3/avgPrice", query={"symbol": symbol})
        if type(ticker.get("mins")) is not int or ticker["mins"] != minutes:
            raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED")
        value, timestamp = ticker["price"], ticker["closeTime"]
    else:
        trades, _ = reader._get("binance", "/api/v3/trades", query={"symbol": symbol, "limit": 1})
        if not isinstance(trades, list) or len(trades) != 1:
            raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED")
        value, timestamp = trades[0]["price"], trades[0]["time"]
    return _reference_observation(value, timestamp)


def _spot_references(reader, symbol, minutes):
    if not minutes:
        return {}
    try:
        value, _ = reader._get("binance", "/api/v3/referencePrice", query={"symbol": symbol})
        if value.get("symbol") != symbol or "referencePrice" not in value:
            raise ValueError("Invalid Binance reference price")
        if value["referencePrice"] is None:
            return {window: _market_reference(reader, symbol, window) for window in minutes}
        reference = _reference_observation(value["referencePrice"], value.get("timestamp"))
        return dict.fromkeys(minutes, reference)
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, AttributeError, DecimalException, OverflowError) as exc:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_NOTIONAL_UNVERIFIED") from exc


def _binance_evidence(prepared, *, reviewed=True):
    provider = prepared.provider
    if provider not in {"binance", "binance-futures"}:
        raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
    futures = provider == "binance-futures"
    venue = "BINANCE_FUTURES" if futures else "BINANCE_SPOT"
    reader = _reader()
    reader._credentials(provider)
    key, secret = reader.settings["BINANCE_API_KEY"], reader.settings["BINANCE_API_SECRET"]
    wire = _wire(prepared, provider, key, reviewed=reviewed)
    symbol = wire["symbol"]
    started = utc_now()
    prefix = "/fapi/v1" if futures else "/api/v3"
    info, _ = reader._get(provider, prefix + "/exchangeInfo", query=None if futures else {"symbol": symbol, "showPermissionSets": "true"})
    matches = [row for row in info["symbols"] if row.get("symbol") == symbol]
    if len(matches) != 1:
        raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
    market = matches[0]
    base, quote_asset = market.get("baseAsset"), market.get("quoteAsset")
    if (not all(isinstance(asset, str) and asset for asset in (base, quote_asset)) or base + quote_asset != symbol
            or (reviewed and (base, quote_asset) != ("BTC", "USDT"))
            or (futures and market.get("contractType") != "PERPETUAL")):
        raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
    order_types = market.get("orderTypes")
    status = market.get("status")
    if not isinstance(status, str) or not isinstance(order_types, list) or (not futures and _switch(market.get("isSpotTradingAllowed")) is None):
        raise InstrumentEligibilityError("INSTRUMENT_SESSION_UNVERIFIED")
    if status != "TRADING" or (not futures and market.get("isSpotTradingAllowed") is False):
        raise InstrumentEligibilityError("INSTRUMENT_MARKET_CLOSED")
    if wire["type"] not in order_types:
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_TYPE_UNVERIFIED")

    permission = None
    if reviewed:
        reader._credentials("binance")
        headers = {"X-MBX-APIKEY": key}

        def signed_get(route, endpoint):
            clock, _ = reader._get(route, ("/fapi/v1" if route == "binance-futures" else "/api/v3") + "/time")
            stamp = clock.get("serverTime")
            if type(stamp) is not int or stamp <= 0:
                raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_UNVERIFIED")
            return reader._get(route, endpoint, query=sign_binance_query({"timestamp": stamp, "recvWindow": 5000}, secret),
                               headers=headers)[0]

        account = signed_get(provider, "/fapi/v1/accountConfig" if futures else "/api/v3/account")
        restrictions = signed_get("binance", "/sapi/v1/account/apiRestrictions")
        if futures:
            flags = (_switch(account.get("canTrade")), _switch(restrictions.get("enableFutures")))
            permission = False if False in flags else (True if all(value is True for value in flags) else None)
        else:
            permission = binance_spot_order_permission(account, restrictions, market)

    filters = _filter_map(market)
    is_market = wire["type"] == "MARKET"
    limit_price = None if is_market else _binance_limit_price(wire, filters, futures=futures)
    minimum, maximum, step = _binance_lot(filters, futures=futures, market=is_market)
    quote = _number(wire["quoteOrderQty"]) if "quoteOrderQty" in wire else None
    if quote is not None and (futures or not is_market or wire["side"] != "BUY" or "quantity" in wire
                              or market.get("quoteOrderQtyMarketAllowed") is not True):
        raise InstrumentEligibilityError("INSTRUMENT_ORDER_TYPE_UNVERIFIED")
    if quote is not None:
        precision = market.get("quoteAssetPrecision")
        if type(precision) is not int or not 0 <= precision <= 18:
            raise InstrumentEligibilityError("INSTRUMENT_ORDER_RULES_UNVERIFIED")
        if quote % Decimal(1).scaleb(-precision):
            raise InstrumentEligibilityError("INSTRUMENT_QUOTE_AMOUNT_STEP")
    quantity = _depth_quantity(reader, symbol, quote, step) if quote is not None else _number(wire["quantity"])
    if quantity < minimum:
        raise InstrumentEligibilityError("INSTRUMENT_MIN_QUANTITY")
    if quantity > maximum:
        raise InstrumentEligibilityError("INSTRUMENT_MAX_QUANTITY")
    if (quantity - (minimum if futures else 0)) % step:
        raise InstrumentEligibilityError("INSTRUMENT_QUANTITY_STEP")
    # Spot notional is checked against the applicable current filters below.
    # The shared reviewed-instrument guard needs the scalar for Futures only.
    minimum_notional = Decimal(0)
    notional = None
    if futures:
        minimum_notional = _futures_minimum(filters, reduce_only=wire.get("reduceOnly") == "true")
        if minimum_notional > 0 and is_market:
            ticker, _ = reader._get(provider, "/fapi/v1/premiumIndex", query={"symbol": symbol})
            if ticker.get("symbol") != symbol:
                raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
            mark, observed_at = _reference_observation(ticker["markPrice"], ticker["time"])
            notional, started = quantity * mark, min(started, observed_at)
        elif minimum_notional > 0:
            notional = quantity * limit_price
    else:
        try:
            raw_filters = market["filters"]
            minutes = spot_notional_reference_minutes(raw_filters, order_type=wire["type"])
            references = _spot_references(reader, symbol, minutes)
            validate_spot_order_notional(raw_filters, order_type=wire["type"], quantity=quantity, price=limit_price,
                                         quote_order_qty=quote, reference_prices=references, now=utc_now())
        except SpotNotionalError as exc:
            raise InstrumentEligibilityError(exc.code) from None
    facts = dict(venue=venue, provider="binance", symbol=symbol, observed_at=started, market_open=True,
                 can_trade=permission, quantity=quantity, min_quantity=minimum,
                 quantity_step=step if quote is None and not futures else None,
                 min_notional=minimum_notional, notional=notional)
    if reviewed:
        assert_instrument_order_eligible(now=utc_now(), **facts)
    elif not 0 <= (utc_now() - started).total_seconds() <= 15:
        raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_STALE")
    return wire, reader.settings, facts


def checked_binance_sender(build_request, *, reviewed=True):
    """Pin one reviewed wire request at admission, then verify any retry."""
    try:
        original = build_request()
        provider = original.provider
        wire, settings, facts = _binance_evidence(original, reviewed=reviewed)
    except InstrumentEligibilityError:
        raise
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, AttributeError, DecimalException, OverflowError):
        raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_UNVERIFIED") from None

    def checked_request():
        try:
            if runtime_settings() != settings:
                raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
            request = build_request()
            if _wire(request, provider, settings["BINANCE_API_KEY"], reviewed=reviewed) != wire:
                raise InstrumentEligibilityError("INSTRUMENT_WIRE_CHANGED")
            if provider == "binance":
                # Refresh market rules and price/depth even when the prepared
                # wire is unchanged. This also covers a confirmed timestamp retry.
                _binance_evidence(request, reviewed=reviewed)
                if runtime_settings() != settings:
                    raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
                # Prepare the timestamp and recheck quote deadlines after the
                # reads so their latency does not age the signed order.
                request = build_request()
                if _wire(request, provider, settings["BINANCE_API_KEY"], reviewed=reviewed) != wire:
                    raise InstrumentEligibilityError("INSTRUMENT_WIRE_CHANGED")
            else:
                assert_instrument_order_eligible(now=utc_now(), **facts)
            return request
        except InstrumentEligibilityError:
            raise
        except (RuntimeError, OSError, ValueError, TypeError, KeyError, AttributeError, DecimalException, OverflowError):
            raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_UNVERIFIED") from None

    admitted = None

    def pre_submit():
        nonlocal admitted
        admitted = checked_request()

    def sender():
        nonlocal admitted
        first, admitted = admitted, None
        return first if first is not None else checked_request()

    return sender, pre_submit


def _equity_check(venue, provider, started, quantity, market_open, permission):
    assert_instrument_order_eligible(
        venue=venue, provider=provider, symbol="SOXS", now=utc_now(), observed_at=started,
        market_open=market_open, can_trade=permission, quantity=quantity, min_quantity=1, quantity_step=1,
    )


def _current_kis_window(intent, started):
    from trading_runtime.stock_session_profile import normalize_stock_session_profile, session_window_at

    metadata = intent.get("metadata") if isinstance(intent.get("metadata"), dict) else {}
    profile = normalize_stock_session_profile(intent.get("stockSessionProfile") or metadata.get("stockSessionProfile"),
                                              market="US", provider="kis")
    phase = str(intent.get("sessionPhase") or metadata.get("sessionPhase") or "REGULAR").upper()
    window = session_window_at(profile, started)
    return profile, phase, bool(window and window["phase"] == phase)


def kis_submission_check(intent, prepared):
    """Prove SOXS orderability for the exact AMEX wire account and limit."""
    from trading_runtime.kis_session_routes import kis_order_route
    from .kis_equity_reader import KisEquityReader
    from .live_adapters import KIS_OVERSEAS_DAY_ORDER_ENDPOINT, KIS_OVERSEAS_ORDER_ENDPOINT

    try:
        body = prepared.body or {}
        if (prepared.provider != "kis" or prepared.method != "POST"
                or prepared.endpoint not in {KIS_OVERSEAS_ORDER_ENDPOINT, KIS_OVERSEAS_DAY_ORDER_ENDPOINT}
                or prepared.url != ORIGINS["kis"] + prepared.endpoint or body.get("PDNO") != "SOXS"
                or body.get("OVRS_EXCG_CD") != "AMEX"):
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        started = utc_now()
        quantity = _number(body["ORD_QTY"], zero=True)
        profile, phase, market_open = _current_kis_window(intent, started)
        _equity_check("KIS_OVERSEAS", "kis-ams", started, quantity, market_open, True)
        side = normalize_side(intent["side"])
        route = kis_order_route(profile, market="US", exchange="AMEX", session_phase=phase, side=side)
        if (prepared.endpoint, prepared.headers.get("tr_id"), body.get("ORD_DVSN")) != (
                route["endpoint"], route["trId"], route["orderClass"]):
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        requested = _number(str(intent.get("quantity") or intent.get("qty") or 0).replace(",", ""), zero=True)
        if quantity != requested:
            raise InstrumentEligibilityError("INSTRUMENT_QUANTITY_STEP")
        if not prepared.can_send:
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        price = _number(body["OVRS_ORD_UNPR"])
        requested_price = _number(str(intent.get("price") or 0).replace(",", "").strip())
        if price != requested_price:
            raise InstrumentEligibilityError("INSTRUMENT_PRICE_STEP")
        reader = _reader()
        reader._credentials("kis")
        settings = reader.settings
        cano, product = split_kis_account(settings["KIS_ACCOUNT_NO"], settings["KIS_ACCOUNT_PRODUCT_CODE"])
        if ((body.get("CANO"), body.get("ACNT_PRDT_CD")) != (cano, product)
                or prepared.headers.get("appkey") != settings["KIS_APP_KEY"]
                or prepared.headers.get("appsecret") != settings["KIS_APP_SECRET"]):
            raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
        api = KisEquityReader(reader)
        quote = api.quote("AMEX", "SOXS", stock_session_profile=profile, session_phase=phase)
        if quote.get("orderable") is not True or quote.get("lotSize") != "1":
            raise InstrumentEligibilityError("INSTRUMENT_SESSION_UNVERIFIED")
        if price % _number(quote["priceTick"]):
            raise InstrumentEligibilityError("INSTRUMENT_PRICE_STEP")
        if side == "BUY":
            payload, headers = api._get("/uapi/overseas-stock/v1/trading/inquire-psamount",
                {"CANO": cano, "ACNT_PRDT_CD": product, "OVRS_EXCG_CD": "AMEX",
                 "OVRS_ORD_UNPR": body["OVRS_ORD_UNPR"], "ITEM_CD": "SOXS"})
            cap = api._output(payload, headers)
            if cap.get("tr_crcy_cd") != "USD":
                raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
            maximum = _number(cap["ord_psbl_qty"], zero=True)
        else:
            maximum = _number(api.account_scope("AMEX", "SOXS")["sellableQuantity"], zero=True)
        permission = maximum == maximum.to_integral_value() and maximum >= quantity
        _equity_check("KIS_OVERSEAS", "kis-ams", started, quantity, market_open, permission)
    except InstrumentEligibilityError:
        raise
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, AttributeError, DecimalException, OverflowError):
        raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_UNVERIFIED") from None

    def checked():
        if runtime_settings() != settings:
            raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
        try:
            _, _, opened = _current_kis_window(intent, utc_now())
        except (ValueError, TypeError, KeyError, OSError):
            raise InstrumentEligibilityError("INSTRUMENT_SESSION_UNVERIFIED") from None
        _equity_check("KIS_OVERSEAS", "kis-ams", started, quantity, opened, permission)

    return checked


def toss_submission_check(intent, body, api, settings):
    """Prove the Toss US cash ETF route and exact sellable side."""
    from trading_runtime.toss_session_scope import instant, session_source, stock_session_eligible
    from .toss_adapter import verified_account

    try:
        if (intent.get("market_country") != "US" or intent.get("currency") != "USD"
                or body.get("symbol") != "SOXS" or body.get("orderType") != "LIMIT"):
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        started = utc_now()
        verified_account(api, settings)
        rows = api.stocks(["SOXS"])
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        stock = rows[0]
        if stock.get("market") != "AMEX" or stock.get("securityType") not in {"ETF", "FOREIGN_ETF"}:
            raise InstrumentEligibilityError("INSTRUMENT_ROUTE_UNVERIFIED")
        profile = intent["stockSessionProfile"]
        stock_session_eligible(stock, profile, "SOXS")
        window = session_source(api).current(profile, now=started)
        quantity = _number(body["quantity"], zero=True)
        if not window:
            _equity_check("TOSS_OVERSEAS", "toss-us", started, quantity, False, True)
        close = instant(window["end"])
        # Generic USD buying power does not prove that this account can buy the
        # reviewed inverse ETF. SELL has a current exact-symbol sellable cap.
        permission = None
        if body.get("side") == "SELL":
            cap = api.sellable_quantity("SOXS")
            if not isinstance(cap, dict) or cap.get("symbol", "SOXS") != "SOXS":
                raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
            available = _number(cap.get("sellableQuantity"), zero=True)
            permission = available >= quantity
        _equity_check("TOSS_OVERSEAS", "toss-us", started, quantity, utc_now() < close, permission)
    except InstrumentEligibilityError:
        raise
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, AttributeError, DecimalException, OverflowError):
        raise InstrumentEligibilityError("INSTRUMENT_EVIDENCE_UNVERIFIED") from None

    def checked():
        if runtime_settings() != settings:
            raise InstrumentEligibilityError("INSTRUMENT_ACCOUNT_PERMISSION_UNVERIFIED")
        _equity_check("TOSS_OVERSEAS", "toss-us", started, quantity, utc_now() < close, permission)

    return checked
