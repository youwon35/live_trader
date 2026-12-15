"""Production wiring for native spot quantity contexts. No order/authority APIs."""
from __future__ import annotations
from datetime import datetime, timedelta, timezone
from pathlib import Path
from decimal import Decimal, localcontext
import re
from time import monotonic
from trading_runtime.artifact_governance import stable_sha256, safe_file_token
from . import paper_candidate_inbox as inbox
from .account_profiles import saved_account_profiles
from .owned_deployment_capital import OwnedCapitalStore, reviewed_scope
from .native_spot_quantity import sizing_from_artifact, decimal_value
from .native_spot_preflight import observe_native_spot
from .read_only_account import ORIGINS, ReadOnlyBrokerReader, runtime_settings, ReadFailure
from .verified_terminal_cache import VerifiedTerminalCache,terminal_identity,terminal_proof


def _shared_dispatch(row):
    metadata = row.get("metadata") or {}
    return "shared_cash_round_id" in metadata or "shared_cash_intent_key" in metadata


def _shared_presend_rejected(row):
    return (row.get("state") == "risk_blocked" and row.get("queue_state") == "blocked"
            and not row.get("broker_response") and not row.get("broker_outcome_ambiguous")
            and row.get("physical_attempt_count", 0) == 0)


def _shared_request_hash(row, proof):
    request = row.get("broker_request")
    if (not isinstance(request, dict)
            or (proof.get("sharedCashTerminal") or {}).get("requestHash") != stable_sha256(request)):
        raise ValueError("OWNED_SHARED_CASH_TERMINAL_REQUEST_CHANGED")


def _binance_placement_matches(row, order, client):
    if order.get("clientOrderId") == client:
        return True
    # Cancellation can replace the original venue client ID. The previously
    # persisted placement binds that ID to this exact symbol/order/time.
    ack = row.get("broker_response") or {}
    placed = ack.get("json") or {}
    return (order.get("status") == "CANCELED" and ack.get("ok") is True
            and type(order.get("time")) is int and order["time"] > 0
            and placed.get("clientOrderId") == client
            and placed.get("symbol") == order.get("symbol")
            and placed.get("orderId") == order.get("orderId")
            and placed.get("transactTime") == order.get("time"))


def current_deployment(deployment_id,specs,roots):
    matches=[]
    for root in roots:
        root=Path(root).resolve()
        entry=inbox._registry(root)["entries"].get(deployment_id)
        if entry:
            definition=inbox._read(root/"deployments"/"definitions"/(safe_file_token(deployment_id,"deployment")+".json"),root)
            digest=stable_sha256({k:v for k,v in definition.items() if k!="definitionHash"})
            if definition.get("definitionHash")!=digest or entry.get("definitionHash")!=digest or any(definition.get(k)!=entry.get(k) for k in ("deploymentId","accountId","environment","symbol","instrumentId","route","strategyArtifact","portfolioArtifact")):
                raise ValueError("NATIVE_CAPITAL_DEPLOYMENT_DEFINITION_CHANGED")
            hashes={spec.artifact_hash for spec in specs}
            primary=entry.get("strategyArtifact") or {}
            portfolio=entry.get("portfolioArtifact") or {}
            if primary.get("artifactHash") not in hashes or (len(specs)>1 and portfolio.get("artifactHash")!={s.portfolio_hash for s in specs}.pop()):
                raise ValueError("NATIVE_CAPITAL_DEPLOYMENT_SCIENTIFIC_BINDING_CHANGED")
            # Re-read every scientific Source and canonical Portfolio from disk;
            # a current registry alone is not proof that loaded files stayed sealed.
            for spec in specs:
                inbox._exact_artifact(inbox._catalog(root, "strategy"), spec.strategy_id, spec.artifact_hash)
            if len(specs) > 1:
                from trading_runtime.portfolio_runtime import load_portfolio_runtime
                loaded = load_portfolio_runtime(root, portfolio["artifactId"])
                expected = {(s.strategy_instance_id, s.artifact_hash, s.portfolio_hash, s.symbol, str(s.target_weight)) for s in specs}
                actual = {(s.strategy_instance_id, s.artifact_hash, s.portfolio_hash, s.symbol, str(s.target_weight)) for s in loaded.specs}
                if expected != actual:
                    raise ValueError("NATIVE_CAPITAL_CANONICAL_PORTFOLIO_MEMBERS_CHANGED")
            matches.append(entry)
    if len(matches)!=1:raise ValueError("NATIVE_CAPITAL_EXACT_CURRENT_DEPLOYMENT_REQUIRED")
    return matches[0]


class NativeSpotRuntime:
    def __init__(self,root,deployment_id,specs,*,reader=None,roots=None,deployment_reader=None,dispatch_reader=None,
                 settled_order_observer=None):
        self.store=OwnedCapitalStore(Path(root)/"logs"/"native_owned_capital.sqlite3")
        self.terminal_cache=VerifiedTerminalCache(Path(root)/"logs"/"verified_terminal_order_cache.sqlite3")
        self.deployment_id=deployment_id;self.specs=tuple(specs)
        self.reader=reader or ReadOnlyBrokerReader(runtime_settings())
        self.roots=roots
        self.deployment_reader=deployment_reader or current_deployment
        self._position_context=None
        self.dispatch_reader=dispatch_reader
        self.settled_order_observer = settled_order_observer

    def scope(self):
        before=stable_sha256(self.reader.settings)
        deployment=self.deployment_reader(self.deployment_id,self.specs,self.roots if self.roots is not None else inbox.configured_artifact_roots())
        providers={s.broker_id for s in self.specs}
        if len(providers)!=1 or next(iter(providers)) not in {"binance","upbit"}:raise ValueError("NATIVE_CAPITAL_SPOT_ONE_ACCOUNT_REQUIRED")
        accounts=[p for p in saved_account_profiles(self.reader.settings) if p["brokerId"]==next(iter(providers))]
        if len(accounts)!=1:raise ValueError("NATIVE_CAPITAL_SAVED_ACCOUNT_MISSING")
        bindings=[]
        for s in self.specs:
            contract=sizing_from_artifact(s.artifact)["quantityContract"]
            if contract["provider"]!=s.broker_id or contract["symbol"]!=s.symbol:raise ValueError("NATIVE_CAPITAL_SOURCE_ROUTE_CHANGED")
            bindings.append({"strategyInstanceId":s.strategy_instance_id,"sourceArtifactHash":s.artifact_hash,"portfolioHash":s.portfolio_hash,"symbol":s.symbol,"quoteCurrency":contract["quoteCurrency"]})
        scope=reviewed_scope(deployment,accounts[0],bindings)
        if before!=stable_sha256(self.reader.settings):raise ValueError("NATIVE_CAPITAL_CREDENTIAL_CONFIGURATION_CHANGED")
        return scope

    def initialize_at_reviewed_manual_start(self, *, approved_principal=None):
        scope=self.scope()
        observation=observe_native_spot(self.reader,sizing_from_artifact(self.specs[0].artifact)["quantityContract"],side="BUY")
        if scope["quoteCurrency"] == "USDT" and self.specs[0].provider == "binance":
            from .account_currency_limits import refresh_conversion_observation
            refresh_conversion_observation(self.reader, native_currency="USDT", broker_id="binance")
        result=self.store.initialize(scope,observation,approved_principal=approved_principal)
        self._position_context=result
        return result

    def _mark(self,spec):
        if spec.provider=="binance":
            response,_=self.reader._get("binance","/api/v3/ticker/price",query={"symbol":spec.symbol})
            if response.get("symbol")!=spec.symbol:raise ValueError("OWNED_MARK_SYMBOL_MISMATCH")
            return str(decimal_value(response.get("price"),"owned mark",positive=True))
        response,_=self.reader._get("upbit","/v1/ticker",query={"markets":spec.symbol})
        if not isinstance(response,list) or len(response)!=1 or response[0].get("market")!=spec.symbol:raise ValueError("OWNED_MARK_SYMBOL_MISMATCH")
        stamp=response[0].get("timestamp")
        if type(stamp)is not int or not 0<=datetime.now(timezone.utc).timestamp()-stamp/1000<=15:raise ValueError("OWNED_MARK_STALE")
        return str(decimal_value(response[0].get("trade_price"),"owned mark",positive=True))

    def shared_cash_display_marks(self, symbols, *, after, now=None):
        """Read recent public Spot trades strictly after the display settlement cutoff."""
        from .native_spot_preflight import timestamp

        if not isinstance(symbols, (tuple, list, set, frozenset)) or len(symbols) > 32:
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_SYMBOLS_INVALID")
        allowed = {
            spec.symbol for spec in self.specs
            if spec.provider == spec.broker_id == "binance" and spec.symbol.endswith("USDT")
            and (sizing_from_artifact(spec.artifact) or {}).get("quantityContract", {}).get("quoteCurrency") == "USDT"
        }
        if (any(not isinstance(symbol, str) or symbol not in allowed for symbol in symbols)
                or len(set(symbols)) != len(symbols)):
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_SYMBOLS_INVALID")
        if not symbols:
            return {}
        if self.reader.settings.get("BINANCE_BASE_URL", "").rstrip("/") not in {"", ORIGINS["binance"]}:
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_ORIGIN_INVALID")
        cutoff = timestamp(after).astimezone(timezone.utc)
        begin = timestamp(now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        if cutoff > begin:
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_TIME_UNVERIFIED")
        start_tick = monotonic()
        # Reserve the transport's configured timeout before beginning each read.
        timeout = getattr(getattr(self.reader, "transport", None), "timeout", 8)
        if type(timeout) not in (int, float) or not 0 < timeout <= 15:
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_READ_BUDGET")
        marks = {}
        for symbol in sorted(symbols):
            if monotonic() - start_tick + timeout > 15:
                raise ValueError("OWNED_SHARED_CASH_DISPLAY_READ_BUDGET")
            records, _ = self.reader._get("binance", "/api/v3/trades", query={"symbol": symbol, "limit": 1})
            if monotonic() - start_tick > 15:
                raise ValueError("OWNED_SHARED_CASH_DISPLAY_READ_BUDGET")
            if not isinstance(records, list) or len(records) != 1 or not isinstance(records[0], dict):
                raise ValueError("OWNED_SHARED_CASH_DISPLAY_TRADE_UNVERIFIED")
            trade = records[0]
            raw_time, trade_id = trade.get("time"), trade.get("id")
            if (type(raw_time) is not int or not 0 < raw_time < 253_402_300_800_000
                    or type(trade_id) is not int or trade_id < 0 or trade.get("symbol", symbol) != symbol
                    or not isinstance(trade.get("price"), str) or not isinstance(trade.get("qty"), str)):
                raise ValueError("OWNED_SHARED_CASH_DISPLAY_TRADE_UNVERIFIED")
            decimal_value(trade["qty"], "public Spot trade quantity", positive=True)
            price = decimal_value(trade["price"], "public Spot trade price", positive=True)
            trade_at = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=raw_time)
            received = begin if now is not None else datetime.now(timezone.utc)
            if trade_at <= cutoff or not timedelta(0) <= received - trade_at <= timedelta(seconds=15):
                raise ValueError("OWNED_SHARED_CASH_DISPLAY_TIME_UNVERIFIED")
            marks[symbol] = (price, trade_at)
        completed = begin if now is not None else datetime.now(timezone.utc)
        if (not timedelta(0) <= completed - begin <= timedelta(seconds=15)
                or any(not timedelta(0) <= completed - when <= timedelta(seconds=15) for _, when in marks.values())):
            raise ValueError("OWNED_SHARED_CASH_DISPLAY_TIME_UNVERIFIED")
        return {symbol: {"price": format(price, "f"), "asOf": when.isoformat()} for symbol, (price, when) in marks.items()}

    def _binance_read(self, path, query, *, timestamp=None):
        from .live_adapters import sign_binance_query

        if timestamp is None:
            clock, _ = self.reader._get("binance", "/api/v3/time")
            timestamp = clock.get("serverTime")
        if type(timestamp) is not int or timestamp <= 0:
            raise ValueError("OWNED_BINANCE_SERVER_TIME_UNPROVEN")
        signed = sign_binance_query(
            {**query, "timestamp": timestamp, "recvWindow": 5000},
            self.reader.settings["BINANCE_API_SECRET"],
        )
        return self.reader._get(
            "binance", path, query=signed,
            headers={"X-MBX-APIKEY": self.reader.settings["BINANCE_API_KEY"]},
        )[0]

    def _binance_terminal(self, scope, spec, row, identity):
        broker_order = identity["brokerOrderId"]
        if not broker_order.isascii() or not broker_order.isdigit():
            raise ValueError("OWNED_BROKER_ORDER_ID_INVALID")
        shared = _shared_dispatch(row)
        request = row.get("broker_request") or {}
        request_hash = stable_sha256(request) if shared else ""
        if shared:
            unsupported = self.terminal_cache.unpriced_shared_cash(identity)
            if unsupported is not None:
                if unsupported["requestHash"] != request_hash:
                    raise ValueError("OWNED_SHARED_CASH_TERMINAL_REQUEST_CHANGED")
                raise ValueError("OWNED_SHARED_CASH_FEE_CURRENCY_UNPRICED")
        params = {"symbol": spec.symbol, "orderId": int(broker_order)}
        order = self._binance_read("/api/v3/order", params)
        side = row["side"]
        if (order.get("symbol") != spec.symbol or str(order.get("orderId")) != broker_order
                or order.get("side") != side):
            raise ValueError("OWNED_BROKER_ORDER_IDENTITY_MISMATCH")
        if order.get("status") not in {"FILLED", "CANCELED", "EXPIRED", "REJECTED"}:
            raise ValueError("OWNED_ORDER_TERMINAL_FILL_TRUTH_PENDING")
        trades = self._binance_read("/api/v3/myTrades", {**params, "limit": 1000})
        if not isinstance(trades, list) or len(trades) >= 1000:
            raise ValueError("OWNED_TRADES_PAGINATION_UNPROVEN")
        contract = sizing_from_artifact(spec.artifact)["quantityContract"]
        metadata = row["metadata"]
        venue_time = order.get("updateTime")
        executed = decimal_value(order.get("executedQty"), "actual executed quantity")
        ordinary_spend = None
        if not shared:
            kind = str(request.get("order_type") or "").upper()
            if (not _binance_placement_matches(row, order, request["identifier"])
                    or kind not in {"MARKET", "LIMIT"} or order.get("type") != kind
                    or (order["status"] == "FILLED" and not executed)
                    or (order["status"] == "REJECTED" and executed)):
                raise ValueError("OWNED_BINANCE_TERMINAL_IDENTITY_MISMATCH")
            if side == "BUY" and kind == "MARKET":
                # Quantity may exceed the estimate on a better fill. Compare quote spend.
                cap = decimal_value(request.get("native_spot_quote_amount") or request.get("notional"),
                                    "market buy quote cap", positive=True)
                ordinary_spend = decimal_value(order.get("cummulativeQuoteQty"), "spent quote")
                if (decimal_value(order.get("origQuoteOrderQty"), "ordered quote") != cap
                        or ordinary_spend > cap or bool(ordinary_spend) != bool(executed)):
                    raise ValueError("OWNED_BINANCE_BUY_QUOTE_MISMATCH")
            else:
                requested = decimal_value(request.get("quantity"), "requested quantity", positive=True)
                ordered = decimal_value(order.get("origQty"), "ordered quantity", positive=True)
                if ordered > requested or executed > ordered or (order["status"] == "FILLED" and executed != ordered):
                    raise ValueError("OWNED_BINANCE_ORDER_QUANTITY_MISMATCH")
        fills = []
        unsupported_fee = False
        with localcontext() as precision:
            precision.prec = 2048
            total = gross = quote_fees = Decimal(0)
            for trade in trades:
                if (trade.get("symbol") != spec.symbol or str(trade.get("orderId")) != broker_order
                        or type(trade.get("id")) is not int or trade["id"] < 0
                        or type(trade.get("isBuyer")) is not bool
                        or ("BUY" if trade["isBuyer"] else "SELL") != side):
                    raise ValueError("OWNED_TRADE_EXACT_ORDER_MISMATCH")
                quantity = decimal_value(trade.get("qty"), "actual trade quantity", positive=True)
                price = decimal_value(trade.get("price"), "actual trade price", positive=True)
                asset = trade.get("commissionAsset")
                currency = "BASE" if asset == contract["baseCurrency"] else asset
                stamp = trade["time"]
                fee = trade.get("commission")
                if ordinary_spend is not None:
                    gross += decimal_value(trade.get("quoteQty"), "actual quote amount", positive=True)
                if shared:
                    order_time = order.get("time")
                    trade_id = trade.get("id")
                    if (type(trade_id) is not int or trade_id < 0
                            or type(order_time) is not int or type(venue_time) is not int
                            or type(stamp) is not int or not 0 < order_time <= stamp <= venue_time):
                        raise ValueError("OWNED_SHARED_CASH_TRADE_TIME_UNPROVEN")
                    amount = decimal_value(trade.get("quoteQty"), "actual trade quote amount", positive=True)
                    if amount != quantity * price:
                        raise ValueError("OWNED_SHARED_CASH_TRADE_QUOTE_UNPROVEN")
                    gross += amount
                    paid = decimal_value(fee, "actual trade fee")
                    if currency == scope["quoteCurrency"]:
                        quote_fees += paid
                    elif paid and (currency != "BASE" or side == "SELL"):
                        if not isinstance(asset, str) or re.fullmatch(r"[A-Z0-9]{1,16}", asset) is None:
                            raise ValueError("OWNED_SHARED_CASH_FEE_CURRENCY_UNPRICED")
                        unsupported_fee = True
                    elif not paid:
                        currency = scope["quoteCurrency"]
                total += quantity
                fills.append(self._fill(
                    scope, spec, row, str(trade["id"]), quantity, price, fee, currency,
                    datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat(),
                ))
            if total != executed:
                raise ValueError("OWNED_TRADES_TOTAL_DIFFERS_FROM_ORDER")
            if ordinary_spend is not None and gross != ordinary_spend:
                raise ValueError("OWNED_BINANCE_BUY_QUOTE_MISMATCH")
            shared_facts = None
            if shared:
                client = request.get("identifier")
                local_quantity = decimal_value(
                    request.get("quantity"), "requested quantity", positive=True,
                )
                order_time = order.get("time")
                if (metadata.get("native_deployment_scope_hash") != scope["scopeHash"]
                        or not isinstance(client, str) or not re.fullmatch(r"sc-[a-f0-9]{32}", client)
                        or client != metadata.get("shared_cash_intent_key")
                        or not _binance_placement_matches(row, order, client)
                        or request.get("symbol") != spec.symbol or request.get("side") != side
                        or request.get("order_type") != "MARKET" or order.get("type") != "MARKET"
                        or type(order_time) is not int or type(venue_time) is not int
                        or not 0 < order_time <= venue_time
                        or gross != decimal_value(order.get("cummulativeQuoteQty"), "order executed quote")
                        or (order["status"] == "FILLED" and executed == 0)
                        or (order["status"] == "REJECTED" and executed != 0)):
                    raise ValueError("OWNED_SHARED_CASH_EXACT_TERMINAL_ORDER_UNPROVEN")
                if side == "SELL":
                    if (decimal_value(order.get("origQty"), "sell ordered quantity") != local_quantity
                            or executed > local_quantity or quote_fees > gross
                            or (order["status"] == "FILLED" and executed != local_quantity)):
                        raise ValueError("OWNED_SHARED_CASH_SELL_TOTAL_UNPROVEN")
                else:
                    cap = decimal_value(
                        request.get("shared_cash_quote_amount"), "buy broker quote cap", positive=True,
                    )
                    if (decimal_value(request.get("notional"), "buy request quote") != cap
                            or decimal_value(order.get("origQuoteOrderQty"), "buy ordered quote") != cap
                            or gross > cap):
                        raise ValueError("OWNED_SHARED_CASH_BUY_QUOTE_CAP_UNPROVEN")
                if unsupported_fee:
                    if len({trade["id"] for trade in trades}) != len(trades):
                        raise ValueError("TERMINAL_CACHE_DUPLICATE_OR_MISSING_EVENT")
                    self.terminal_cache.record_unpriced_shared_cash(
                        identity, request_hash=request_hash, order=order, trades=trades,
                    )
                    raise ValueError("OWNED_SHARED_CASH_FEE_CURRENCY_UNPRICED")
                shared_facts = {
                    "clientOrderId": client, "settledThroughMilliseconds": venue_time,
                    "lastTradeMilliseconds": max((trade["time"] for trade in trades), default=0),
                    "requestHash": request_hash,
                    "quoteDebit": str(gross + quote_fees) if side == "BUY" else "0",
                    "netProceeds": str(gross - quote_fees) if side == "SELL" else "0",
                }
        proof = terminal_proof(
            identity, fills, broker_response=order, executed_quantity=order["executedQty"], all_trades=trades,
        )
        if shared_facts is not None:
            proof["sharedCashTerminal"] = shared_facts
        return fills, proof

    def _dispatch_rows(self):
        if self.dispatch_reader is None:
            from . import state
            rows=state.PROGRAM_LEDGER.order_dispatch_rows(1000000)
        else:rows=self.dispatch_reader()
        if not isinstance(rows,list) or len(rows)>=1000000:raise ValueError("OWNED_DISPATCH_HISTORY_INCOMPLETE")
        return rows

    def sync_owned_fills(self,scope, *, collect_shared=False):
        from .live_adapters import build_upbit_authorization
        rows = self._dispatch_rows()
        pending=[];verified=[];shared_orders=[]
        members={s.strategy_instance_id:s for s in self.specs}
        for row in rows:
            metadata=row.get("metadata") or {}
            if metadata.get("deployment_id")!=scope["deploymentId"]:continue
            sid=metadata.get("strategy_instance_id")
            if sid not in members or metadata.get("source_artifact_hash")!=members[sid].artifact_hash or metadata.get("portfolio_hash")!=members[sid].portfolio_hash or metadata.get("native_account_fingerprint")!=scope["accountFingerprint"]:
                raise ValueError("OWNED_DISPATCH_SCOPE_UNPROVEN")
            broker_order=str(row.get("broker_order_id") or "")
            if broker_order in {"","-"}:
                known_reject = _shared_presend_rejected(row) if _shared_dispatch(row) else (
                    row.get("state") in {"risk_blocked", "adapter_blocked", "rejected"}
                )
                if not known_reject:
                    raise ValueError("OWNED_DISPATCH_UNRESOLVED")
                continue
            spec=members[sid]
            if not isinstance(row.get("broker_request"),dict):
                raise ValueError("OWNED_SPOT_DISPATCH_REQUEST_MISSING")
            identity=terminal_identity(scope,spec,row)
            cached=self.terminal_cache.get(identity)
            if cached is not None:
                if _shared_dispatch(row):
                    _shared_request_hash(row, cached["proof"])
                    shared_orders.append((row, cached["proof"]))
                pending.extend((fill,row) for fill in cached['receipts'])
                continue
            first=len(pending)
            if spec.provider=="binance":
                fills, proof = self._binance_terminal(scope, spec, row, identity)
                pending.extend((fill, row) for fill in fills)
                verified.append((identity, fills, proof))
                if _shared_dispatch(row):
                    shared_orders.append((row, proof))
                continue
            else:
                query={"uuid":broker_order}
                order,_=self.reader._get("upbit","/v1/order",query=query,headers={"Authorization":build_upbit_authorization(self.reader.settings["UPBIT_ACCESS_KEY"],self.reader.settings["UPBIT_SECRET_KEY"],query)})
                if order.get("uuid")!=broker_order or order.get("market")!=spec.symbol or order.get("side")!=("bid" if row.get("side")=="BUY" else "ask") or order.get("state") not in {"done","cancel"}:
                    raise ValueError("OWNED_ORDER_TERMINAL_FILL_TRUTH_PENDING")
                request = row["broker_request"]
                kind = str(request.get("order_type") or "").lower()
                if (order.get("identifier") != request["identifier"] or order.get("ord_type") != kind
                        or kind not in ({"price","limit"} if row["side"] == "BUY" else {"market","limit"})):
                    raise ValueError("OWNED_UPBIT_TERMINAL_IDENTITY_MISMATCH")
                trades=order.get("trades")
                if not isinstance(trades,list) or type(order.get("trades_count")) is not int or len(trades)!=order["trades_count"]:
                    raise ValueError("OWNED_UPBIT_TRADES_INCOMPLETE")
                seen = set()
                for trade in trades:
                    trade_id = trade.get("uuid") if isinstance(trade,dict) else None
                    if (not isinstance(trade_id,str) or not trade_id.strip() or trade_id in seen
                            or trade.get("market",spec.symbol) != spec.symbol
                            or trade.get("side",order["side"]) != order["side"]):
                        raise ValueError("OWNED_UPBIT_TRADE_IDENTITY_MISMATCH")
                    seen.add(trade_id)
                with localcontext() as precision:
                    precision.prec=2048
                    volume=sum((decimal_value(t.get("volume"),"trade volume",positive=True) for t in trades),Decimal(0))
                    funds=sum((decimal_value(t.get("funds"),"trade funds",positive=True) for t in trades),Decimal(0))
                if volume!=decimal_value(order.get("executed_volume"),"executed volume"):raise ValueError("OWNED_UPBIT_TRADES_TOTAL_MISMATCH")
                if kind == "price":
                    cap = decimal_value(request.get("price"), "requested spend", positive=True)
                    if decimal_value(order.get("price"), "ordered spend", positive=True) != cap or funds > cap:
                        raise ValueError("OWNED_UPBIT_BUY_QUOTE_MISMATCH")
                else:
                    requested = decimal_value(request.get("quantity"), "requested quantity", positive=True)
                    if decimal_value(order.get("volume"), "ordered volume", positive=True) != requested or volume > requested:
                        raise ValueError("OWNED_UPBIT_ORDER_QUANTITY_MISMATCH")
                fee=decimal_value(order.get("paid_fee"),"paid fee")
                if not volume and fee:raise ValueError('OWNED_ZERO_FILL_FEE_UNRECONCILED')
                # Final immutable order-level receipt avoids reassigning a changing
                # cumulative paid_fee to partial trades. Actual VWAP is exact Decimal.
                if volume:
                    with localcontext() as precision:
                        precision.prec=2048
                        pending.append((self._fill(scope,spec,row,"terminal-order",volume,funds/volume,fee,scope["quoteCurrency"],max(str(t["created_at"]) for t in trades)),row))
            fills=[fill for fill,_ in pending[first:]]
            proof=terminal_proof(identity,fills,broker_response=order,
                executed_quantity=order.get('executedQty' if spec.provider=='binance' else 'executed_volume'),all_trades=trades)
            verified.append((identity,fills,proof))
        for fill,row in sorted(pending,key=lambda pair:(pair[0]["occurredAt"],pair[0]["eventId"])):
            self.store.append_verified_fill(scope,fill,{"brokerOrderId":str(row["broker_order_id"]),"metadata":row["metadata"],"persistedDispatchVerified":True})
        for identity,fills,proof in verified:self.terminal_cache.put(identity,fills,proof)
        if collect_shared:
            latest = max((datetime.fromisoformat(fill["occurredAt"]) for fill, _ in pending), default=None)
            return latest, shared_orders
        return len(pending)

    @staticmethod
    def _fill(scope,spec,row,event,quantity,price,fee,currency,occurred):
        return {"eventId":spec.provider+":"+scope["accountFingerprint"]+":"+spec.symbol+":"+str(row["broker_order_id"])+":"+event,"brokerOrderId":str(row["broker_order_id"]),"strategyInstanceId":spec.strategy_instance_id,"symbol":spec.symbol,"side":row["side"],"quantity":str(quantity),"price":str(price),"fee":str(fee),"feeCurrency":currency,"occurredAt":occurred,"accountFingerprint":scope["accountFingerprint"]}

    def _shared_scope(self, observation):
        scope = self.scope()
        specs = {spec.strategy_instance_id: spec for spec in self.specs}
        if (observation.deployment_id != scope["deploymentId"]
                or scope["quoteCurrency"] != "USDT"
                or observation.policy.base_currency != scope["quoteCurrency"]
                or set(specs) != observation.prices.keys()
                or any(spec.broker_id != "binance" or spec.portfolio_hash != observation.portfolio_hash
                       for spec in specs.values())):
            raise ValueError("OWNED_SHARED_CASH_BINANCE_SCOPE_UNPROVEN")
        return scope, specs

    def shared_cash_terminal_order(self, observation, member_id, leg, *, idempotency_key, now=None):
        """Join the planned leg to its exact dispatched order and immutable venue fills."""
        from .native_spot_preflight import timestamp

        scope, specs = self._shared_scope(observation)
        spec = specs[member_id]
        member = observation.evidence[member_id]
        expected = {
            "memberId": member_id, "opening": observation.opening.isoformat(),
            "portfolioHash": spec.portfolio_hash, "deploymentId": scope["deploymentId"],
            "capitalScopeHash": scope["scopeHash"], "accountFingerprint": scope["accountFingerprint"],
            "boundaryHash": member["boundaryHash"], "evaluationKey": member["evaluationKey"],
            "sourceArtifactHash": spec.artifact_hash,
        }
        if (any(leg.get(key) != value for key, value in expected.items())
                or not leg.get("roundId") or not leg.get("intentKey")
                or leg.get("side") not in {"BUY", "SELL"}):
            raise ValueError("OWNED_SHARED_CASH_PLANNED_LEG_SCOPE_CHANGED")
        if self.dispatch_reader is None:
            from . import state

            row = state.PROGRAM_LEDGER.order_dispatch_for_idempotency_key(idempotency_key)
        else:
            rows = [item for item in self._dispatch_rows() if item.get("idempotency_key") == idempotency_key]
            if len(rows) > 1:
                raise ValueError("OWNED_SHARED_CASH_AMBIGUOUS_DISPATCH")
            row = rows[0] if rows else None
        if row is None:
            return None
        no_broker = str(row.get("broker_order_id") or "") in {"", "-"}
        if no_broker and not _shared_presend_rejected(row):
            return {"status": "UNKNOWN"}
        metadata = row.get("metadata") or {}
        request = row.get("broker_request") or {}
        requested = decimal_value(request.get("quantity"), "dispatch quantity", positive=True)
        planned = decimal_value(leg.get("quantity"), "planned quantity", positive=True)
        if (row.get("idempotency_key") != idempotency_key or row.get("symbol") != spec.symbol
                or row.get("side") != leg["side"] or row.get("broker_id") != "binance"
                or metadata.get("deployment_id") != scope["deploymentId"]
                or metadata.get("strategy_instance_id") != member_id
                or metadata.get("source_artifact_hash") != spec.artifact_hash
                or metadata.get("portfolio_hash") != spec.portfolio_hash
                or metadata.get("native_account_fingerprint") != scope["accountFingerprint"]
                or metadata.get("shared_cash_round_id") != leg["roundId"]
                or metadata.get("shared_cash_intent_key") != leg["intentKey"]
                or metadata.get("runtime_evaluation_key") != leg["evaluationKey"]
                or metadata.get("native_deployment_scope_hash") != scope["scopeHash"]
                or request.get("identifier") != leg["intentKey"]
                or requested > planned or (leg["side"] == "SELL" and requested != planned)):
            raise ValueError("OWNED_SHARED_CASH_DISPATCH_LEG_MISMATCH")
        correlation = {
            "intentKey": leg["intentKey"], "evaluationKey": leg["evaluationKey"],
            "capitalScopeHash": scope["scopeHash"], "accountFingerprint": scope["accountFingerprint"],
        }
        if no_broker:
            checked = now or datetime.now(timezone.utc)
            if checked < timestamp(leg.get("claimedAt")) or self.scope() != scope:
                raise ValueError("OWNED_SHARED_CASH_TERMINAL_OBSERVATION_TIME_UNPROVEN")
            return {
                **correlation, "observedAt": checked.isoformat(), "reconciled": True, "status": "REJECTED",
                "filledQuantity": "0", "netProceeds": "0", "quoteDebit": "0",
            }
        identity = terminal_identity(scope, spec, row)
        cached = self.terminal_cache.get(identity)
        if cached is None:
            try:
                fills, proof = self._binance_terminal(scope, spec, row, identity)
            except ValueError as error:
                if str(error) != "OWNED_ORDER_TERMINAL_FILL_TRUTH_PENDING":
                    raise
                return {"status": "UNKNOWN"}
        else:
            fills, proof = cached["receipts"], cached["proof"]
        _shared_request_hash(row, proof)
        facts = proof.get("sharedCashTerminal") or {}
        observed_at = now or datetime.now(timezone.utc)
        venue_time = facts.get("settledThroughMilliseconds")
        if (facts.get("clientOrderId") != request["identifier"] or type(venue_time) is not int
                or venue_time <= 0 or venue_time > int(observed_at.timestamp() * 1000) + 15_000
                or observed_at < timestamp(leg.get("claimedAt"))):
            raise ValueError("OWNED_SHARED_CASH_TERMINAL_OBSERVATION_TIME_UNPROVEN")
        if self.scope() != scope:
            raise ValueError("NATIVE_CAPITAL_CURRENT_BINDING_CHANGED_DURING_READ")
        if cached is None:
            self.terminal_cache.put(identity, fills, proof)
        with localcontext() as precision:
            precision.prec = 2048
            base_fees = sum((decimal_value(fill["fee"], "authenticated base fee")
                             for fill in fills if fill["feeCurrency"] == "BASE"), Decimal(0))
        # The verified request hash binds the quote amount compared with origQuoteOrderQty.
        ordered_quote = request.get("shared_cash_quote_amount") if leg["side"] == "BUY" else None
        return {
            **correlation,
            "brokerOrderId": identity["brokerOrderId"], "clientOrderId": facts["clientOrderId"],
            "observedAt": observed_at.isoformat(), "settledThroughMilliseconds": venue_time,
            "lastTradeMilliseconds": facts.get("lastTradeMilliseconds"), "baseFeeQuantity": format(base_fees, "f"),
            "reconciled": True, "status": proof["terminalStatus"], "filledQuantity": proof["executedQuantity"],
            "netProceeds": facts["netProceeds"], "quoteDebit": facts["quoteDebit"],
            **({"orderedQuote": ordered_quote} if ordered_quote is not None else {}),
        }

    def shared_cash_projection(self, observation, terminal_sales=None, *, now=None):
        """Reconcile the owned ledger against a signed balance read after terminal fills."""
        from .native_spot_preflight import timestamp, valid_observation

        started = now or datetime.now(timezone.utc)
        scope, specs = self._shared_scope(observation)
        terminal_sales = terminal_sales or {}
        if any(key not in specs or sale.get("capitalScopeHash") != scope["scopeHash"]
               or sale.get("accountFingerprint") != scope["accountFingerprint"]
               or sale.get("evaluationKey") != observation.evidence[key]["evaluationKey"]
               or sale.get("reconciled") is not True
               or not observation.opening <= timestamp(sale.get("observedAt")) <= started
               for key, sale in terminal_sales.items()):
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_SCOPE_CHANGED")
        last_fill, shared_orders = self.sync_owned_fills(scope, collect_shared=True)
        projection = self.store.project(scope, observation.prices)
        owned_cash = decimal_value(projection["ownedCash"], "deployment-owned cash")
        contexts = {}
        base_assets = {}
        for key, spec in specs.items():
            contract = sizing_from_artifact(spec.artifact)["quantityContract"]
            if contract["contractHash"] != observation.contracts[key]["contractHash"]:
                raise ValueError("OWNED_SHARED_CASH_MEMBER_QUANTITY_CONTRACT_CHANGED")
            base_assets[key] = contract["baseCurrency"]
            contexts[key] = {}
            for side in ("BUY", "SELL"):
                evidence = observe_native_spot(self.reader, contract, side=side, now=now)
                if (evidence.get("profileId") != scope["accountProfileId"]
                        or evidence.get("currency") != scope["quoteCurrency"]
                        or decimal_value(evidence.get("availableCash"), "observed available cash") < owned_cash):
                    raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_NOT_AVAILABLE")
                contexts[key][side] = evidence
        if scope["quoteCurrency"] == "USDT":
            from .account_currency_limits import refresh_conversion_observation

            refresh_conversion_observation(self.reader, native_currency="USDT", broker_id="binance")

        account, balances, completed = self._shared_cash_signed_balances(scope, base_assets.values(), started, now)
        update = account["updateTime"]
        if last_fill is not None and update < int(round(last_fill.timestamp() * 1000)):
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_ACCOUNT_STALE")
        free_cash = balances.get(scope["quoteCurrency"])
        total_cash, total_positions = self.store.account_owned_totals(scope, projection)
        if free_cash is None or free_cash < total_cash:
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_NOT_AVAILABLE")
        common = {
            **projection, "deploymentId": self.deployment_id, "portfolioHash": observation.portfolio_hash,
            "quoteCurrency": scope["quoteCurrency"], "accountFingerprint": scope["accountFingerprint"],
            "accountKnown": True, "accountFresh": True, "reconciliationRequired": False,
        }
        for key, spec in specs.items():
            free_base = balances.get(base_assets[key], Decimal(0))
            if free_base < total_positions[spec.symbol]:
                raise ValueError("OWNED_SHARED_CASH_DEPLOYMENT_POSITION_UNAVAILABLE")
            for side, evidence in contexts[key].items():
                valid_observation(evidence, observation.contracts[key], side=side, now=completed)
                contexts[key][side] = {
                    **common, "sourceArtifactHash": spec.artifact_hash, "strategyInstanceId": key,
                    "asOf": evidence["asOf"], "availableCash": str(owned_cash),
                    "availableAssetQuantity": str(free_base), "actualFeeRate": evidence["feeRate"],
                    "currentQuantityContract": evidence["currentQuantityContract"],
                    "nativeMarketObservation": evidence,
                    "notionalReferencePrice": (evidence.get("marketReference") or {}).get("price"),
                    "exactOpenBoundary": observation.boundary_receipts[key],
                }
        settle = self.settled_order_observer
        if settle is None and self.dispatch_reader is None and shared_orders:
            from .order_coordination import LiveOrderCoordination

            settle = LiveOrderCoordination().reconcile_shared_cash_order
        if settle is not None:
            settlement = {
                "asOf": completed.isoformat(), "accountUpdateMilliseconds": update,
                "accountFingerprint": scope["accountFingerprint"], "capitalScopeHash": scope["scopeHash"],
                "balanceResponseHash": stable_sha256(account), "ownedCash": str(owned_cash),
                "quoteCurrency": scope["quoteCurrency"], "freeQuote": str(free_cash),
            }
            for row, proof in shared_orders:
                settle(row, proof, settlement, settings=self.reader.settings)
        return {
            **common, "asOf": completed.isoformat(), "availableCash": str(owned_cash),
            "accountUpdateMilliseconds": update, "memberContexts": contexts,
        }

    def _shared_cash_signed_balances(self, scope, base_assets, started, now):
        account = self._binance_read("/api/v3/account", {"omitZeroBalances": "false"})
        completed = now or datetime.now(timezone.utc)
        update = account.get("updateTime")
        if (account.get("canTrade") is not True or not isinstance(account.get("balances"), list)
                or type(update) is not int or not 0 <= update <= int(completed.timestamp() * 1000) + 15_000):
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_ACCOUNT_UNPROVEN")
        balances = {}
        relevant = set(base_assets) | {scope["quoteCurrency"]}
        for balance in account["balances"]:
            asset = balance.get("asset")
            if asset in relevant:
                if asset in balances:
                    raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_ASSET_AMBIGUOUS")
                balances[asset] = decimal_value(balance.get("free"), "exchange free balance")
        if not 0 <= (completed - started).total_seconds() <= 15 or self.scope() != scope:
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_OBSERVATION_STALE")
        return account, balances, completed

    def shared_cash_display_projection(self, observation, *, now=None):
        """Refresh a display checkpoint from the settled local ledger and a signed balance GET."""
        started = now or datetime.now(timezone.utc)
        scope, specs = self._shared_scope(observation)
        base_assets = {key: sizing_from_artifact(spec.artifact)["quantityContract"]["baseCurrency"]
                       for key, spec in specs.items()}
        owned = self.store.project(scope, {})
        account, balances, completed = self._shared_cash_signed_balances(scope, base_assets.values(), started, now)
        quote = scope["quoteCurrency"]
        cash = decimal_value(owned["ownedCash"], "settled owned cash")
        total_cash, total_positions = self.store.account_owned_totals(scope, owned)
        if (quote not in balances or balances[quote] < total_cash
                or any(balances.get(asset, Decimal(0)) < total_positions[specs[key].symbol]
                       for key, asset in base_assets.items())):
            raise ValueError("OWNED_SHARED_CASH_SETTLEMENT_NOT_AVAILABLE")
        return {**owned, "deploymentId": self.deployment_id, "portfolioHash": observation.portfolio_hash,
                "quoteCurrency": quote, "accountFingerprint": scope["accountFingerprint"],
                "accountKnown": True, "accountFresh": True, "reconciliationRequired": False,
                "asOf": completed.isoformat(), "availableCash": str(cash),
                "accountUpdateMilliseconds": account["updateTime"]}

    def context(self,spec,side,price,specs,boundary):
        try:
            scope=self.scope()
            self.sync_owned_fills(scope)
            if tuple(s.strategy_instance_id for s in specs)!=tuple(s.strategy_instance_id for s in self.specs):raise ValueError("NATIVE_CAPITAL_MEMBERS_CHANGED")
            projection=self.store.project(scope,{})
            if side=="POSITION":return projection
            started=datetime.now(timezone.utc)
            observation=observe_native_spot(self.reader,sizing_from_artifact(spec.artifact)["quantityContract"],side=side)
            if scope["quoteCurrency"] == "USDT" and spec.provider == "binance":
                from .account_currency_limits import refresh_conversion_observation
                refresh_conversion_observation(self.reader, native_currency="USDT", broker_id="binance")
            marks={s.strategy_instance_id:self._mark(s) for s in self.specs if decimal_value(projection["ownedPositions"][s.strategy_instance_id],"owned position")>0}
            projection=self.store.project(scope,marks)
            total_cash,total_positions=self.store.account_owned_totals(scope,projection)
            if decimal_value(observation["availableCash"],"available cash") < total_cash:
                raise ValueError("OWNED_CAPITAL_EXTERNAL_CASH_CHANGE_RECONCILIATION_REQUIRED")
            if total_positions[spec.symbol] and (observation.get("availableAssetQuantity") is None
                    or decimal_value(observation["availableAssetQuantity"],"available asset") < total_positions[spec.symbol]):
                raise ValueError("OWNED_CAPITAL_EXTERNAL_POSITION_CHANGE_RECONCILIATION_REQUIRED")
            if (datetime.now(timezone.utc)-started).total_seconds()>15:raise ValueError("NATIVE_QUANTITY_MULTIPLE_READS_STALE")
            if self.scope()!=scope:raise ValueError("NATIVE_CAPITAL_CURRENT_BINDING_CHANGED_DURING_READ")
            reference=observation.get("marketReference") or {}
            return {**projection,"deploymentId":self.deployment_id,"sourceArtifactHash":spec.artifact_hash,"strategyInstanceId":spec.strategy_instance_id,"portfolioHash":spec.portfolio_hash,"quoteCurrency":scope["quoteCurrency"],"accountFingerprint":scope["accountFingerprint"],"accountKnown":True,"accountFresh":True,"asOf":observation["asOf"],"availableCash":str(min(decimal_value(projection["ownedCash"],"owned cash"),decimal_value(observation["availableCash"],"available cash"))),"actualFeeRate":observation["feeRate"],"currentQuantityContract":observation["currentQuantityContract"],"nativeMarketObservation":observation,"notionalReferencePrice":reference.get("price"),"exactOpenBoundary":boundary,"orderAuthorityGranted":False}
        except (ValueError,TypeError,KeyError,OSError,ArithmeticError,ReadFailure) as error:
            return {"status":"BLOCKED","reasons":[str(error)],"orderAuthorityGranted":False}
