"""Final native ticket integrity. Valid math remains separate from order authority."""
from __future__ import annotations
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, localcontext
import re
from trading_runtime.artifact_governance import stable_sha256
from .native_spot_quantity import decimal_value
from .native_spot_preflight import timestamp


class SharedCashFeeCurrencyError(ValueError):
    """Shared cash cannot settle third-asset fees under the current contract."""


def shared_cash_client_order_id(intent):
    metadata = intent.metadata
    marker = metadata.get("shared_cash_rebalance")
    if (metadata.get("broker_id") != "binance" or metadata.get("order_type") != "MARKET"
            or intent.side not in {"BUY", "SELL"} or not isinstance(marker, dict)
            or re.fullmatch(r"[a-f0-9]{64}", str(marker.get("roundId") or "")) is None):
        raise ValueError("SHARED_CASH_TICKET_ROUND_OR_ROUTE_INVALID")
    instance = metadata.get("strategy_instance_id")
    expected = "sc-" + stable_sha256([marker["roundId"], instance, intent.side])[:32]
    if not instance or marker.get("intentKey") != expected:
        raise ValueError("SHARED_CASH_TICKET_INTENT_IDENTITY_INVALID")
    return expected


def _binance_quote_reservation(notional, binding, fee_rate, error_prefix):
    observation = binding["nativeMarketObservation"]
    quote_precision = observation.get("binanceQuoteAssetPrecision")
    if (observation.get("binanceQuoteOrderQtyMarketAllowed") is not True
            or type(quote_precision) is not int or not 0 <= quote_precision <= 18):
        raise ValueError(error_prefix + "BINANCE_QUOTE_BUDGET_UNSUPPORTED")
    with localcontext() as precision:
        precision.prec = 2048
        amount = notional.quantize(Decimal(1).scaleb(-quote_precision), rounding=ROUND_DOWN)
        minimum = decimal_value(binding["sourceQuantityContract"]["minNotional"], "minimum notional")
        if amount <= 0 or amount < minimum:
            raise ValueError(error_prefix + "TICKET_QUOTE_BELOW_PRECISION")
        return amount, format(amount * (1 + fee_rate), "f")


def validate_native_ticket(intent,*,now=None):
    metadata=intent.metadata or {}
    if metadata.get('broker_id')=='kis' or (metadata.get('native_quantity_model') or {}).get('version')=='kis-equity-operational-quantity-v2':
        from .kis_equity_execution import validate_ticket
        return validate_ticket(intent,now=now)
    boundary=metadata.get("native_open_boundary")
    model=metadata.get("native_quantity_model")
    binding=metadata.get("native_preflight")
    if not isinstance(boundary,dict) or not isinstance(model,dict) or not isinstance(binding,dict) or model.get("status")!="READY" or metadata.get("native_quantity_status")!="READY":
        raise ValueError("NATIVE_TICKET_EXACT_MODEL_AND_BOUNDARY_REQUIRED")
    provider=metadata.get("broker_id")
    if provider not in {"binance","upbit"} or boundary.get("provider")!=provider or boundary.get("symbol")!=intent.symbol or boundary.get("attestation")!={"binance":"BINANCE_WEBSOCKET","upbit":"UPBIT_WEBSOCKET"}[provider] or boundary.get("recoveryOnly") is not False or boundary.get("promotionEligible") is not True:
        raise ValueError("NATIVE_TICKET_BOUNDARY_ROUTE_UNPROVEN")
    if boundary.get("evaluationKey")!=metadata.get("runtime_evaluation_key") or boundary.get("sourceArtifactHash")!=metadata.get("source_artifact_hash") or binding.get("deploymentId")!=metadata.get("deployment_id") or binding.get("sourceContractHash")!=model.get("contractHash"):
        raise ValueError("NATIVE_TICKET_BOUNDARY_SCOPE_CHANGED")
    for value in (boundary.get("rawHash"),boundary.get("closedBarHash"),binding.get("marketObservationHash"),binding.get("capitalScopeHash"),binding.get("accountFingerprint")):
        if not isinstance(value,str) or not re.fullmatch("[a-f0-9]{64}",value):
            raise ValueError("NATIVE_TICKET_PROOF_BINDINGS_MISSING")
    current=now or datetime.now(timezone.utc)
    if not 0<=(current-timestamp(boundary["startTime"])).total_seconds()<=30 or not 0<=(timestamp(boundary["observedTime"])-timestamp(boundary["startTime"])).total_seconds()<=30 or not 0<=(current-timestamp(binding["asOf"])).total_seconds()<=15:
        raise ValueError("NATIVE_TICKET_PRICE_OR_PREFLIGHT_EXPIRED")
    if intent.side not in {"BUY","SELL"} or model.get("actualFeeObserved") is not True:
        raise ValueError("NATIVE_TICKET_ACTUAL_FEE_OR_SIDE_MISSING")
    with localcontext() as precision:
        precision.prec=2048
        raw=decimal_value(boundary["open"],"exact open",positive=True)
        slip=decimal_value(binding.get("sourceSlippageRate"),"Source slippage")
        fill=raw*(1+slip if intent.side=="BUY" else 1-slip)
        quantity=decimal_value(model.get("quantity"),"quantity",positive=True)
        notional=quantity*fill
        fee=notional*decimal_value(model["feeRateUsed"],"fee")
        if Decimal(str(intent.quantity))!=quantity or Decimal(str(intent.reference_price))!=fill or decimal_value(model["fillPrice"],"modeled fill")!=fill or decimal_value(model["notional"],"quote notional")!=notional or decimal_value(model["fee"],"quote fee")!=fee:
            raise ValueError("NATIVE_TICKET_DECIMAL_MODEL_TRANSPORT_CHANGED")
        if decimal_value(binding["actualFeeRate"],"actual fee")>decimal_value(model["feeRateUsed"],"conservative fee"):
            raise ValueError("NATIVE_TICKET_FEE_ALLOWANCE_NOT_CONSERVATIVE")
    if provider == "binance":
        from .spot_operational_bounds import validate_operational_ticket
        validate_operational_ticket(model, binding, side=intent.side, now=current)
    shared_fields = {}
    if "shared_cash_rebalance" in metadata:
        shared_fields["clientOrderId"] = shared_cash_client_order_id(intent)
        discount = binding["nativeMarketObservation"].get("binanceCommissionDiscount")
        if (not isinstance(discount, dict) or any(type(discount.get(key)) is not bool
                for key in ("enabledForAccount", "enabledForSymbol"))):
            raise SharedCashFeeCurrencyError("SHARED_CASH_BNB_FEE_SETTING_UNVERIFIED")
        if discount["enabledForAccount"] and discount["enabledForSymbol"]:
            if discount.get("discountAsset") != "BNB":
                raise SharedCashFeeCurrencyError("SHARED_CASH_BNB_FEE_SETTING_UNVERIFIED")
            raise SharedCashFeeCurrencyError("SHARED_CASH_BNB_FEE_UNSUPPORTED")
        deadline = min(timestamp(boundary["startTime"]) + timedelta(seconds=30),
                       timestamp(binding["asOf"]) + timedelta(seconds=15))
        shared_fields["validUntilMs"] = int(deadline.timestamp() * 1000)
        if intent.side == "BUY":
            with localcontext() as precision:
                precision.prec = 2048
                cap = decimal_value(metadata["shared_cash_rebalance"].get("quoteBudget"), "settled all-in quote budget", positive=True)
                if notional + fee > cap:
                    raise ValueError("SHARED_CASH_TICKET_EXCEEDS_SETTLED_QUOTE_BUDGET")
            rate = decimal_value(model["feeRateUsed"], "conservative fee")
            notional, shared_fields["requiredQuoteAmount"] = _binance_quote_reservation(
                notional, binding, rate, "SHARED_CASH_"
            )
    text=format(notional,"f")
    text=text.rstrip("0").rstrip(".") if "." in text else text
    return {"quoteAmount":text,"quantity":model["quantity"],"orderAuthorityGranted":False,"actualFillQuantityGuaranteed":False,**shared_fields}


def native_binance_quote_reservation(intent, *, now=None):
    metadata = intent.metadata
    if (metadata.get("broker_id") != "binance" or intent.side != "BUY"
            or str(metadata.get("order_type") or "").upper() != "MARKET"
            or "shared_cash_rebalance" in metadata):
        raise ValueError("NATIVE_SPOT_BINANCE_ORDINARY_BUY_ONLY")
    ticket = validate_native_ticket(intent, now=now)
    rate = decimal_value(metadata["native_quantity_model"]["feeRateUsed"], "conservative fee")
    quote, required = _binance_quote_reservation(
        Decimal(ticket["quoteAmount"]), metadata["native_preflight"], rate, "NATIVE_SPOT_"
    )
    return format(quote, "f"), required


def native_upbit_quote_amount(intent,*,now=None):
    if intent.side!="BUY" or intent.metadata.get("broker_id")!="upbit":
        raise ValueError("NATIVE_UPBIT_BUY_ONLY")
    return validate_native_ticket(intent,now=now)["quoteAmount"]
