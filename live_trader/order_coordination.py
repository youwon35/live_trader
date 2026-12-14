"""Live adapter for the shared coordinator. Does not start a runtime or order.

Normal dispatch reads funds only immediately before a real order. Short tests
may inject their already observed exact native-currency budget. Existing order
authority, protection, owner quantity and emergency checks remain authoritative.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal
import os
import sqlite3
import time

from trading_runtime.order_coordination import (
    CoordinationError, OrderCoordinator, SubmissionBlocked, account_identity_hash, canonical_request_hash,
    credential_account_identity, currency_units,
)

_CONTEXT = ContextVar("live_order_coordination_context", default=None)
_ACTIVE_SUBMISSION = ContextVar("live_order_active_submission", default=None)
_UPBIT_ORDER_REJECTIONS = {"create_ask_error", "create_bid_error", "insufficient_funds_ask",
    "insufficient_funds_bid", "under_min_total_ask", "under_min_total_bid", "validation_error",
    "invalid_parameter", "invalid_post_only"}


def explicit_upbit_order_rejection(body):
    # Official create-order errors only. duplicated_identifier/nonce/timeouts
    # cannot prove the original client order did not already get accepted.
    # https://docs.upbit.com/kr/reference/rest-api-guide
    return isinstance(body, dict) and isinstance(body.get("error"), dict) and body["error"].get("name") in _UPBIT_ORDER_REJECTIONS


ROUTES = {
    "BINANCE_SPOT": ("binance", "SPOT"), "binance": ("binance", "SPOT"),
    "BINANCE_USDM_FUTURES": ("binance", "USDM_FUTURES"), "binance-futures": ("binance", "USDM_FUTURES"),
    "UPBIT_KRW_SPOT": ("upbit", "SPOT"), "upbit": ("upbit", "SPOT"),
    "KIS_KRX_CASH": ("kis", "CASH"), "KIS_KRX": ("kis", "CASH"), "KIS_KR_CASH": ("kis", "CASH"),
    "kis": ("kis", "CASH"),
    "toss": ("toss", "CASH"), "TOSS_KR_CASH": ("toss", "CASH"), "TOSS_US_CASH": ("toss", "CASH"),
}


@contextmanager
def live_order_coordination_context(owner_id, *, budget_evidence=None):
    token = _CONTEXT.set({"ownerId": owner_id, "budgetEvidence": budget_evidence})
    try:
        yield
    finally:
        _CONTEXT.reset(token)


def current_coordination_context():
    return _CONTEXT.get() or {}


def recheck_submission_halt():
    """A wire retry must still belong to the original uninterrupted admission."""
    active = _ACTIVE_SUBMISSION.get()
    if active is not None:
        coordinator, revision = active
        coordinator.assert_new_orders_enabled(expected_halt_revision=revision)


def _positive(value):
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number <= 0:
            raise ValueError
        return number
    except (ValueError, ArithmeticError):
        raise CoordinationError("COORDINATION_ORDER_AMOUNT_INVALID") from None


class LiveOrderCoordination:
    def __init__(self, coordinator=None):
        self.coordinator = coordinator if coordinator is not None else OrderCoordinator()
        from .order_coordination_retirement import LiveRetirementJournal
        self.retirement_journal = LiveRetirementJournal(self.coordinator.path.with_name("live-retirement.sqlite3"))

    def reconcile_stopped(self, owner_id, *, worker_stopped=False, reader=None):
        from .order_coordination_retirement import reconcile_stopped_owner
        if not self.coordinator.path.exists():
            return self.retirement_status(owner_id)
        if worker_stopped:
            self.retirement_journal.mark_stopped(owner_id)
        return reconcile_stopped_owner(self, owner_id, reader)

    def reconcile_retained_stopped(self, *, reader=None):
        # Called only by an explicit account refresh. No timer or startup read.
        return {owner: self.reconcile_stopped(owner, reader=reader)
                for owner in self.retirement_journal.stopped_owners()}

    def observe_interrupted_orders(self, *, reader=None):
        from .order_coordination_retirement import observe_interrupted_orders
        return observe_interrupted_orders(self, reader)

    @staticmethod
    def _binding(route, settings=None):
        if route not in ROUTES:
            raise CoordinationError("COORDINATION_ROUTE_UNSUPPORTED")
        broker, market = ROUTES[route]
        settings = os.environ if settings is None else settings
        if broker == "toss":
            identity = credential_account_identity(broker="toss", api_key=settings.get("TOSS_CLIENT_ID", ""),
                account_number=settings.get("TOSS_ACCOUNT_SEQ", ""))
            return broker, market, identity
        identity = credential_account_identity(broker=broker,
            api_key=settings.get("BINANCE_API_KEY" if broker == "binance" else "UPBIT_ACCESS_KEY", ""),
            account_number=settings.get("KIS_ACCOUNT_NO", ""),
            account_product=settings.get("KIS_ACCOUNT_PRODUCT_CODE", ""))
        return broker, market, identity

    def claim(self, owner_id, route, symbols, settings=None, *, verified_identity=None):
        broker, market, identity = self._binding(route, settings)
        if verified_identity is not None:
            identity = verified_identity
        symbols = list(dict.fromkeys(symbols))
        if not symbols:
            raise CoordinationError("COORDINATION_SYMBOLS_REQUIRED")
        prior = {row["scope_key"] for row in self.coordinator.list_owned(owner_id=owner_id)["scopes"] if row["status"] == "CLAIMED"}
        claimed = []
        try:
            for symbol in symbols:
                claimed.append(self.coordinator.claim_scope(owner_id=owner_id, broker=broker,
                    account_identity=identity, market=market, symbol=symbol))
        except BaseException:
            for scope in claimed:
                if scope["scopeKey"] not in prior:
                    try:
                        self.coordinator.release_unsubmitted_scope(scope_key=scope["scopeKey"], owner_id=owner_id)
                    except CoordinationError:
                        pass  # Never turn a concurrently reserved order into an empty claim.
            raise
        return claimed

    def rollback_unsubmitted(self, owner_id, claims):
        """Only empty pre-dispatch claims; any registered intent requires reconciliation."""
        for scope in claims:
            self.coordinator.release_unsubmitted_scope(scope_key=scope["scopeKey"], owner_id=owner_id)

    def retirement_status(self, owner_id):
        """Stopping a monitor is not closing its positions. Never release on stop alone."""
        if not self.coordinator.path.exists():
            return {"retained": False, "scopeCount": 0, "unreconciledIntentCount": 0,
                    "reconciliationRequired": False}
        owned = self.coordinator.list_owned(owner_id=owner_id)
        scopes = [s for s in owned["scopes"] if s["status"] == "CLAIMED"]
        unresolved = [i for i in owned["intents"] if not i["reconciled"]]
        return {"retained": bool(scopes), "scopeCount": len(scopes),
                "unreconciledIntentCount": len(unresolved),
                "reconciliationRequired": bool(scopes),
                "reason": "OWNED_POSITION_AND_ORDER_RECONCILIATION_REQUIRED" if scopes else ""}

    def has_verified_toss_scope(self, owner_id, symbol):
        if not self.coordinator.path.exists():
            return False
        alias = account_identity_hash("toss", "broker-account-unverified:toss")
        return any(row["broker"] == "toss" and row["market"] == "CASH" and row["symbol"] == symbol
                   and row["status"] == "CLAIMED" and row["account_hash"] != alias
                   for row in self.coordinator.list_owned(owner_id=owner_id)["scopes"])

    @contextmanager
    def dispatch_context(self, owner_id, *, budget_evidence=None):
        with live_order_coordination_context(owner_id, budget_evidence=budget_evidence):
            yield

    def _owned_scope(self, owner_id, route, symbol, *, verified_identity=None):
        broker, market, identity = self._binding(route)
        # Looking up existing scopes never claims a foreign/current position.
        matches = [s for s in self.coordinator.list_owned(owner_id=owner_id)["scopes"]
                   if s["broker"] == broker and s["market"] == market and s["symbol"] == symbol
                   and s["namespace"] == "LIVE" and s["status"] == "CLAIMED"]
        if len(matches) != 1:
            raise CoordinationError("COORDINATION_REDUCE_SCOPE_NOT_OWNED")
        if verified_identity is not None:
            identity = verified_identity
        if matches[0]["account_hash"] != account_identity_hash(broker, identity):
            raise CoordinationError("COORDINATION_ACCOUNT_CHANGED")
        # Recheck identity binding, e.g. KIS account changed after this run started.
        expected = self.coordinator.claim_scope(owner_id=owner_id, broker=broker,
            account_identity=identity, market=market, symbol=symbol)
        if expected["scopeKey"] != matches[0]["scope_key"]:
            self.coordinator.release_unsubmitted_scope(scope_key=expected["scopeKey"], owner_id=owner_id)
            raise CoordinationError("COORDINATION_ACCOUNT_CHANGED")
        return expected

    def dispatch(self, *, owner_id, route, intent, submit, budget_evidence=None,
                 funds_reader=None, reducing_only=False, capital_wire_credential_hash=None,
                 instrument_check=None, portfolio_risk_reader=None, portfolio_check=None,
                 authority_check=None, cash_wire=None, cash_evidence=None,
                 cash_settings_check=None, verified_identity=None):
        from .portfolio_capital import is_operational_binance_buy, record_binance_dispatch_binding
        from trading_runtime.portfolio_observation import BinanceSpotBinding

        if not isinstance(owner_id, str) or not owner_id.strip():
            raise CoordinationError("COORDINATION_RUNTIME_OWNER_REQUIRED")
        if not callable(submit):
            raise SubmissionBlocked("COORDINATION_DISPATCH_CALLBACK_INVALID")
        if owner_id.startswith("live-runtime:") and owner_id in self.retirement_journal.stopped_owners():
            raise CoordinationError("COORDINATION_STOPPED_OWNER_CANNOT_SUBMIT")
        # A stop followed by a resume during a slow funds read invalidates the
        # original request, even if a reservation was created only afterwards.
        halt = self.coordinator.get_order_halt()
        if halt["halted"]:
            raise SubmissionBlocked("COORDINATION_NEW_ORDERS_HALTED")
        halt_revision = halt["revision"]
        if type(halt_revision) is not int or halt_revision < 0:
            raise SubmissionBlocked("COORDINATION_STORE_UNAVAILABLE")
        symbol = str(intent.get("symbol") or "").upper()
        capital_required = is_operational_binance_buy(owner_id, route, intent)
        cash_buy = (ROUTES.get(route) in {("kis", "CASH"), ("toss", "CASH")}
                    and str(intent.get("side") or "").strip().upper() == "BUY")
        if cash_buy:
            if reducing_only or cash_wire is None or cash_evidence is None or not callable(cash_settings_check):
                raise SubmissionBlocked("STOCK_CASH_EVIDENCE_REQUIRED")
            verified_identity = cash_wire.account_identity
        if capital_required and reducing_only:
            raise CoordinationError("CAPITAL_BINANCE_SPOT_BUY_CANNOT_REDUCE")
        prior_scopes = {s["scope_key"] for s in self.coordinator.list_owned(owner_id=owner_id)["scopes"]
                        if s["status"] == "CLAIMED"}
        if reducing_only:
            scope = self._owned_scope(owner_id, route, symbol, verified_identity=verified_identity)
        else:
            scope = self.claim(owner_id, route, [symbol], verified_identity=verified_identity)[0]
        try:
            client_id = str(intent.get("identifier") or intent.get("client_order_id") or intent.get("clientOrderId")
                            or intent.get("client_algo_id") or "").strip()
            if not client_id:
                raise CoordinationError("COORDINATION_CLIENT_ORDER_ID_REQUIRED")
            capital_options = {}
            if cash_buy:
                if cash_wire.symbol != symbol or cash_wire.client_order_id != client_id:
                    raise SubmissionBlocked("CASH_RESERVATION_WIRE_MISMATCH")
                capital_options["cash_reservation_evidence"] = cash_evidence
                request_hash = cash_wire.request_hash
                cash_funds = {"currency": cash_wire.currency, "amount_units": cash_evidence.order_cost_units,
                              "available_units": cash_evidence.settled_cash_units, "observed_at": cash_evidence.observed_at}
            elif reducing_only:
                funds = {"currency": "USDT" if route in {"binance", "binance-futures", "BINANCE_SPOT", "BINANCE_USDM_FUTURES"} else "KRW",
                         "required": "0", "available": "0", "observedAt": 0, "unitScale": 8}
            else:
                if capital_required and funds_reader is read_dispatch_funds:
                    funds = read_dispatch_funds(intent, require_capital_binding=True)
                else:
                    funds = budget_evidence if budget_evidence is not None else funds_reader(intent) if funds_reader is not None else None
                if not isinstance(funds, dict) or funds.get("unitScale", 8) != 8:
                    raise CoordinationError("COORDINATION_FRESH_FUNDS_REQUIRED")
                if capital_required:
                    binding = funds.get("capitalBinding")
                    if not isinstance(binding, BinanceSpotBinding) or binding.proof is None:
                        raise CoordinationError("CAPITAL_BINDING_UNKNOWN")
                    if capital_wire_credential_hash is not None and binding.credential_hash != capital_wire_credential_hash:
                        raise CoordinationError("CAPITAL_BINDING_CREDENTIAL_CHANGED")
                    capital_options["capital_credential_hash"] = record_binance_dispatch_binding(self.coordinator, binding)
            risk_options = {}
            if portfolio_risk_reader is not None:
                risk_options["portfolio_risk"] = portfolio_risk_reader()
            if not cash_buy:
                request_hash = canonical_request_hash(dict(intent))
                cash_funds = {"currency": funds.get("currency", ""),
                              "amount_units": currency_units(funds.get("required"), unit_scale=8),
                              "available_units": currency_units(funds.get("available"), unit_scale=8, reserve=False),
                              "observed_at": funds.get("observedAt")}
            receipt = self.coordinator.reserve_intent(scope_key=scope["scopeKey"], owner_id=owner_id,
                intent_key=client_id, request_hash=request_hash, unit_scale=8,
                external_client_order_id=client_id, reducing_only=reducing_only,
                **cash_funds, **capital_options, **risk_options)
        except BaseException as exc:
            if scope["scopeKey"] not in prior_scopes:
                try:
                    self.coordinator.release_unsubmitted_scope(scope_key=scope["scopeKey"], owner_id=owner_id)
                except CoordinationError:
                    pass  # A durable or ambiguous registration must survive.
            if isinstance(exc, CoordinationError) and (cash_buy or exc.code.startswith("PORTFOLIO_")):
                raise SubmissionBlocked(exc.code) from exc
            raise
        try:
            self.retirement_journal.register(owner_id, receipt, intent, route, self.coordinator.clock())
        except (CoordinationError, OSError, sqlite3.Error):
            self._cancel_new_reservation(receipt, owner_id)
            raise
        from .short_live_order_authority import (
            ShortLiveAuthorityError, recheck_short_live_dispatch, short_live_dispatch_present,
        )

        short_dispatch = short_live_dispatch_present()

        @contextmanager
        def order_admission(blocked):
            from trading_runtime.instrument_eligibility import InstrumentEligibilityError
            from trading_runtime.portfolio_risk import PortfolioRiskError

            try:
                if portfolio_check is not None:
                    portfolio_check()
                if instrument_check is not None:
                    instrument_check()
                if authority_check is not None:
                    authority_check()
                if short_dispatch:
                    recheck_short_live_dispatch()
            except (InstrumentEligibilityError, PortfolioRiskError) as exc:
                raise blocked(exc.code) from exc
            except ShortLiveAuthorityError as exc:
                raise blocked(str(exc)) from exc
            yield

        try:
            def recheck_cash_at_wire():
                cash_settings_check()
                self.coordinator.assert_cash_submission_fresh(intent_id=receipt["intentId"], owner_id=owner_id,
                                                               request_hash=cash_wire.request_hash)

            def submit_once():
                token = _ACTIVE_SUBMISSION.set((self.coordinator, halt_revision))
                try:
                    return submit(recheck_cash_at_wire) if cash_buy else submit()
                finally:
                    _ACTIVE_SUBMISSION.reset(token)

            response = self.coordinator.dispatch_submission(
                intent_id=receipt["intentId"], owner_id=owner_id,
                expected_halt_revision=halt_revision, submit=submit_once,
                classify_result=self._result,
                **({"admission": order_admission} if short_dispatch or any(
                    check is not None for check in (instrument_check, portfolio_check, authority_check)
                ) else {}),
            )
        except SubmissionBlocked:
            self._cancel_new_reservation(receipt, owner_id)
            raise
        status, broker_order_id = self._result(response)
        self.retirement_journal.response(owner_id, receipt, response, status, broker_order_id)
        return response

    def _cancel_new_reservation(self, receipt, owner_id):
        if receipt["created"]:
            try:
                self.coordinator.cancel_unsubmitted_intent(intent_id=receipt["intentId"], owner_id=owner_id)
            except (CoordinationError, OSError, sqlite3.Error):
                pass  # A concurrently submitted intent keeps its durable state.

    @staticmethod
    def _result(response):
        """Classify the wire evidence once for both reservation and local journals."""
        if not isinstance(response, dict):
            return "UNKNOWN", ""
        if response.get("outcomeAmbiguous") is True or response.get("redirectBlocked") is True:
            return "UNKNOWN", ""
        failed = response.get("ok") is False
        if response.get("statusCode") is not None:
            code = response["statusCode"]
            if type(code) is not int or code < 200 or 300 <= code < 400 or code == 408 or code >= 500:
                return "UNKNOWN", ""
            if "ok" in response and response["ok"] is not (code < 300):
                return "UNKNOWN", ""
            failed = code >= 400
        if "ok" in response or "json" in response:
            payload = response.get("json")
            if not isinstance(payload, dict):
                return "UNKNOWN", ""
            response = payload
        output = response.get("output") if isinstance(response.get("output"), dict) else {}
        raw_id = response.get("orderId") or response.get("uuid") or response.get("algoId") or output.get("ODNO") or output.get("odno")
        order_id = str(raw_id).strip() if type(raw_id) in (int, str) else ""
        if order_id in {"-", "0"} or type(raw_id) is int and raw_id < 0:
            return "UNKNOWN", ""
        state = str(response.get("status") or response.get("state") or "").upper()
        mapped = {"NEW": "ACKNOWLEDGED", "WAIT": "ACKNOWLEDGED", "WATCH": "ACKNOWLEDGED",
                  "PENDING": "ACKNOWLEDGED", "PARTIAL_FILLED": "PARTIALLY_FILLED",
                  "PARTIALLY_FILLED": "PARTIALLY_FILLED", "FILLED": "FILLED", "DONE": "FILLED",
                  "CANCELED": "CANCELED", "CANCEL": "CANCELED", "REJECTED": "REJECTED", "EXPIRED": "EXPIRED"}
        explicit_rejection = (type(response.get("code")) is int
                              and response["code"] in {-1013, -1021, -1100, -1101, -1102, -1111, -2010, -2015}
                              or explicit_upbit_order_rejection(response)
                              or "rt_cd" in response and str(response["rt_cd"]) != "0")
        if order_id:
            if failed or explicit_rejection:
                return "UNKNOWN", ""
            return mapped.get(state, "ACKNOWLEDGED"), order_id
        return ("REJECTED" if explicit_rejection else "UNKNOWN"), ""

    def reconcile_release(self, owner_id, route, symbols, actual_truth, *, release_scope=True):
        """Caller supplies actual owned-flat + regular/conditional-pending-zero truth.

        actual_truth has observedAt/evidenceHash/ownedPositionFlat/pendingOrderCount
        and terminalOrders {clientOrderId: terminalStatus}. Missing facts retain
        ownership and funds; do not infer flat from balances or elapsed time.
        """
        evidence = dict(owned_position_flat=actual_truth.get("ownedPositionFlat"),
            pending_order_count=actual_truth.get("pendingOrderCount"),
            evidence_hash=actual_truth.get("evidenceHash"), observed_at=actual_truth.get("observedAt"))
        terminal = actual_truth.get("terminalOrders") or {}
        for symbol in symbols:
            scope = self._owned_scope(owner_id, route, symbol)
            for item in self.coordinator.list_owned(owner_id=owner_id)["intents"]:
                if item["scopeKey"] != scope["scopeKey"] or item["reconciled"]:
                    continue
                status = terminal.get(item["clientOrderId"])
                if not isinstance(status, str):
                    raise CoordinationError("COORDINATION_TERMINAL_ORDER_EVIDENCE_MISSING")
                self.coordinator.reconcile_terminal(intent_id=item["intentId"], owner_id=owner_id,
                                                     terminal_status=status, **evidence)
            # Reconciliation only changes local state. Keep the actual observation
            # time; never make broker evidence fresh by replacing it with now.
            if release_scope:
                self.coordinator.release_scope(scope_key=scope["scopeKey"], owner_id=owner_id, **evidence)
        return True

    def reconcile_shared_cash_order(self, dispatch, terminal_proof, account_proof, *, settings):
        """Retire the exact order's cash reservation using independently verified cash."""
        from .native_spot_quantity import decimal_value
        from .verified_terminal_cache import SPOT

        owner = dispatch.get("coordination_owner_id")
        metadata = dispatch.get("metadata") or {}
        request = dispatch.get("broker_request") or {}
        client = request.get("identifier")
        facts = terminal_proof.get("sharedCashTerminal") or {}
        if (not isinstance(owner, str) or not owner.startswith("live-runtime:")
                or not isinstance(client, str) or facts.get("clientOrderId") != client
                or terminal_proof.get("kind") != SPOT
                or terminal_proof.get("terminalVerified") is not True
                or terminal_proof.get("allTradesComplete") is not True
                or not self.coordinator.path.exists()):
            raise CoordinationError("SHARED_CASH_COORDINATION_DISPATCH_UNPROVEN")
        update = account_proof.get("accountUpdateMilliseconds")
        last_trade = facts.get("lastTradeMilliseconds")
        if (account_proof.get("quoteCurrency") != "USDT"
                or account_proof.get("accountFingerprint") != metadata.get("native_account_fingerprint")
                or account_proof.get("capitalScopeHash") != metadata.get("native_deployment_scope_hash")
                or type(update) is not int or type(last_trade) is not int or not 0 <= last_trade <= update
                or decimal_value(account_proof.get("freeQuote"), "settled free quote")
                   < decimal_value(account_proof.get("ownedCash"), "owned cash")):
            raise CoordinationError("SHARED_CASH_COORDINATION_SETTLEMENT_UNPROVEN")
        item = self.coordinator.find_intent(owner_id=owner, intent_key=client)
        if item is None:
            raise CoordinationError("SHARED_CASH_COORDINATION_INTENT_MISSING")
        _, _, account = self._binding("binance", settings)
        return self.coordinator.reconcile_settled_binance_spot_order(
            intent_id=item["intentId"], owner_id=owner, account_identity=account,
            symbol=dispatch["symbol"], client_order_id=client,
            broker_order_id=str(dispatch["broker_order_id"]), side=dispatch["side"],
            terminal_status=terminal_proof["terminalStatus"], observed_at=account_proof["asOf"],
            evidence_hash=canonical_request_hash({"terminal": terminal_proof, "account": account_proof}),
        )


def read_dispatch_funds(intent, *, require_capital_binding=False):
    """Explicit per-order balance read; never used by page rendering or startup."""
    from . import brokers as b
    broker = str(intent.get("broker_id") or intent.get("broker") or "")
    if broker == "toss":
        from .toss_adapter import dispatch_funds
        return dispatch_funds(intent)
    symbol, side = str(intent.get("symbol") or "").upper(), str(intent.get("side") or "").upper()
    binding = None
    quantity = _positive(intent.get("quantity") or intent.get("qty"))
    if require_capital_binding:
        from .live_adapters import normalize_side
        from .portfolio_capital import read_binance_spot_capital_account
        side = normalize_side(intent.get("side"))
        if broker != "binance" or side != "BUY":
            raise CoordinationError("CAPITAL_APPROVAL_WALLET_MISMATCH")
        order_type = str(intent.get("order_type") or "MARKET").strip().upper()
        if order_type == "MARKET":
            quote = intent.get("quote_order_qty") or intent.get("quoteOrderQty")
            if quote is None:
                raise CoordinationError("CAPITAL_BINANCE_BOUNDED_QUOTE_REQUIRED")
            notional = _positive(quote)
        elif order_type == "LIMIT":
            notional = quantity * _positive(intent.get("price"))
        else:
            raise CoordinationError("CAPITAL_BINANCE_BOUNDED_QUOTE_REQUIRED")
        raw, binding = read_binance_spot_capital_account()
    else:
        notional = _positive(intent.get("notional") or quantity * _positive(intent.get("price")))
    currency = "KRW" if broker in {"upbit", "kis"} else "USDT"
    required = notional * Decimal("1.01")
    if broker == "binance":
        if not symbol.endswith("USDT"):
            raise CoordinationError("COORDINATION_QUOTE_SCOPE_UNSUPPORTED")
        currency = "USDT" if side == "BUY" else symbol[:-4]
        if binding is None:
            raw = b.ensure_response_ok(broker, b.send_binance_signed_request(b.build_binance_account_request))
        rows = [r for r in raw.get("balances", []) if r.get("asset") == currency]
        if len(rows) != 1 or "free" not in rows[0]:
            raise CoordinationError("COORDINATION_AVAILABLE_BALANCE_UNKNOWN")
        available = rows[0]["free"]
        if side == "BUY" and intent.get("shared_cash_order") is True:
            required = _positive(intent.get("shared_cash_required_quote"))
            if required < notional:
                raise CoordinationError("COORDINATION_SHARED_CASH_FEE_RESERVE_INVALID")
        elif side == "BUY" and "native_spot_quote_amount" in intent:
            required = _positive(intent.get("native_spot_required_quote"))
            if required < notional or intent["native_spot_quote_amount"] != intent.get("quote_order_qty"):
                raise CoordinationError("COORDINATION_NATIVE_SPOT_FEE_RESERVE_INVALID")
        elif side != "BUY":
            required = quantity
    elif broker == "binance-futures":
        if not symbol.endswith("USDT"):
            raise CoordinationError("COORDINATION_QUOTE_SCOPE_UNSUPPORTED")
        raw = b.ensure_response_ok(broker, b.send_binance_signed_request(b.build_binance_futures_account_request, futures=True))
        rows = [r for r in raw.get("assets", []) if r.get("asset") == "USDT"]
        if len(rows) != 1 or "availableBalance" not in rows[0]:
            raise CoordinationError("COORDINATION_AVAILABLE_BALANCE_UNKNOWN")
        available = rows[0]["availableBalance"]
        policy = intent.get("futures_execution_policy") or {}
        leverage = _positive(policy.get("leverage") or intent.get("max_leverage") or 1)
        required = notional / leverage + notional * Decimal("0.01")
    elif broker == "upbit":
        if not symbol.startswith("KRW-"):
            raise CoordinationError("COORDINATION_QUOTE_SCOPE_UNSUPPORTED")
        currency = "KRW" if side == "BUY" else symbol.split("-", 1)[1]
        raw = b.ensure_response_ok(broker, b.send_prepared_request(b.build_upbit_accounts_request()))
        rows = [r for r in raw if r.get("currency") == currency]
        if len(rows) != 1 or "balance" not in rows[0]:
            raise CoordinationError("COORDINATION_AVAILABLE_BALANCE_UNKNOWN")
        available = rows[0]["balance"]
        required = required if side == "BUY" else quantity
    elif broker == "kis":
        from .read_only_account import ReadOnlyBrokerReader, runtime_settings
        if not symbol.isdigit() or len(symbol) != 6:
            raise CoordinationError("COORDINATION_KIS_DOMESTIC_SCOPE_REQUIRED")
        reader = ReadOnlyBrokerReader(runtime_settings())
        if side == "BUY":
            facts = reader._kis_cash("kis-kr", symbol, notional / quantity)
            available = facts.get("_quote")
        else:
            facts = reader._kis("kis-kr", symbol)
            available = facts.get("_base")
            required, currency = quantity, "KIS" + symbol
        if available is None:
            raise CoordinationError("COORDINATION_AVAILABLE_BALANCE_UNKNOWN")
    else:
        raise CoordinationError("COORDINATION_ROUTE_UNSUPPORTED")
    return {"currency": currency, "available": str(available), "required": str(required),
            "observedAt": binding.observed_at if binding is not None else time.time(), "unitScale": 8,
            **({"capitalBinding": binding} if binding is not None else {})}
