"""Lifecycle gates use owned, reconciled cash inventory for exits after expiry."""
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from live_trader import state
from live_trader.order_management import OrderIntent
from live_trader.program_ledger import ProgramLedger
from live_trader.runtime_scope import RuntimeScope


ACCOUNT = "a" * 64
CREDENTIAL = "b" * 64
SOURCE = "c" * 64
PORTFOLIO = "d" * 64
CAPITAL_SCOPE = "e" * 64


class OwnedLifecycleTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ledger = ProgramLedger(Path(temp.name) / "ledger.sqlite3")
        self.runtime = RuntimeScope("binance", ACCOUNT, "deployment", "crypto", "binding", CREDENTIAL, "USDT")
        self.scope = {"deploymentId": "deployment", "accountProfileId": "profile", "quoteCurrency": "USDT",
                      "accountFingerprint": ACCOUNT, "credentialConfigurationHash": CREDENTIAL,
                      "scopeHash": CAPITAL_SCOPE}
        self.spec = SimpleNamespace(strategy_id="strategy", strategy_instance_id="member", symbol="BTCUSDT",
                                    broker_id="binance", artifact_hash=SOURCE, portfolio_hash=PORTFOLIO)
        self.native = SimpleNamespace(scope=lambda: self.scope, specs=[self.spec],
            store=SimpleNamespace(project=Mock(return_value={"ownedPositions": {"member": "0.4"}})),
            terminal_cache=SimpleNamespace(get=Mock(return_value=None)))
        runtime_id = self.runtime.runtime_id
        self.lease = SimpleNamespace(held=True)
        controller = SimpleNamespace(runtime_scope=self.runtime, _native_runtime=self.native)
        manager = SimpleNamespace(runtimes={runtime_id: controller}, _writer_leases={runtime_id: self.lease})
        self.meta = {"deployment_id": "deployment", "strategy_instance_id": "member",
                     "broker_id": "binance", "risk_reducing": True, "source_artifact_hash": SOURCE,
                     "portfolio_hash": PORTFOLIO, "native_account_fingerprint": ACCOUNT,
                     "native_preflight": {"capitalScopeHash": CAPITAL_SCOPE}}
        self.intent = OrderIntent("strategy", "CRYPTO", "BTCUSDT", "SELL", 0.3, 100, "SMALL_LIVE",
                                  "existing owned position", self.meta)
        self.snapshot = {"fetched_at": datetime.now(timezone.utc).isoformat(),
                         "successful_position_brokers": ["binance"], "errors": [],
                         "positions": [{"broker_id": "binance", "symbol": "BTCUSDT", "quantity": "0.8"}]}
        self._patch(state, "LIVE_CONTINUOUS_CONTROLLER", manager)
        self._patch(state, "PROGRAM_LEDGER", self.ledger)
        self._patch(state, "STATE", {"broker_reconciliation": self.snapshot})
        self.validate_ticket = self._patch("live_trader.native_order_ticket", "validate_native_ticket", Mock())

    def _patch(self, target, name, value):
        context = patch.object(target, name, value) if not isinstance(target, str) else patch(target + "." + name, value)
        self.addCleanup(context.stop)
        return context.start()

    def _row(self, state_name, *, key="previous", broker_order="42"):
        self.ledger.checkpoint_order_dispatch({
            "order_id": key, "idempotency_key": key, "broker_id": "binance", "broker_order_id": broker_order,
            "state": state_name, "symbol": "BTCUSDT", "quantity": 0.6, "side": "BUY", "metadata": self.meta,
        })

    def _eligible(self, intent=None, *, pending_dispatch_key=""):
        return state._operational_owned_cash_sale_verified(
            intent or self.intent, runtime_key=self.runtime.runtime_id, broker_id="binance",
            deployment_id="deployment", pending_dispatch_key=pending_dispatch_key,
        )

    def test_close_is_capped_by_attributed_partial_fill_and_fresh_broker_quantity(self):
        self._row("canceled")
        self.assertFalse(self._eligible())  # Local terminal label alone is insufficient.
        self.native.terminal_cache.get.return_value = {"proof": {"terminalVerified": True}}
        self.assertTrue(self._eligible())
        self.assertFalse(self._eligible(replace(self.intent, quantity=0.5)))  # Broker has 0.8, only 0.4 is owned.
        self.snapshot["positions"][0]["quantity"] = "0.2"
        self.assertFalse(self._eligible())

    def test_no_entry_or_inactive_writer_can_use_owned_exit(self):
        self.assertFalse(self._eligible(replace(self.intent, side="BUY")))
        self.assertFalse(self._eligible(replace(self.intent, metadata=dict(self.meta, deployment_id="other"))))
        self.assertFalse(self._eligible(replace(self.intent, metadata=dict(self.meta, risk_reducing=False))))
        self.lease.held = False
        self.assertFalse(self._eligible())

    def test_only_the_current_known_presend_row_can_be_skipped(self):
        self._row("dispatch_pending", key="new", broker_order="")
        self.assertTrue(self._eligible(pending_dispatch_key="new"))
        self.assertFalse(self._eligible(pending_dispatch_key="another"))
        self._row("unknown", key="other", broker_order="")
        self.assertFalse(self._eligible(pending_dispatch_key="new"))

    def test_expired_ticket_and_changed_credential_still_fail_closed(self):
        self.validate_ticket.side_effect = ValueError("native-order-ticket-expired")
        self.assertFalse(self._eligible())
        self.validate_ticket.side_effect = None
        self.scope["credentialConfigurationHash"] = "f" * 64
        self.assertFalse(self._eligible())


if __name__ == "__main__":
    unittest.main()
