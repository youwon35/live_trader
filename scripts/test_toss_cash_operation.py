"""Offline contract regressions; no app, credential, private API or live order."""
import copy
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from trading_runtime.cash_reservations import CashReservationEvidence, CashSettlementEvidence, cash_order_cost_units
from trading_runtime.continuous_runtime import ClosedBar, RuntimeStrategySpec, StrategyBarDecision
from trading_runtime.order_coordination import (
    CoordinationError, OrderCoordinator, canonical_request_hash, credential_account_identity, currency_units,
)
from trading_runtime.toss_budget import TossBudgetPool
from live_trader.settled_cash_dispatch import OFFICIAL_CASH_PROOF, toss_buy_wire
from live_trader.toss_cash_operation import TossCashOperation, stock_metadata, PURPOSE
from live_trader.toss_cash_ledger import TossCashLedger, terminal_fill
from live_trader.toss_cash_sources import validate_spec


def iso(value): return datetime.fromtimestamp(value,timezone.utc).isoformat()


def spec(symbol='005930',identifier='target-1:s1',timeframe='1m'):
    market='KR' if symbol=='005930' else 'US'
    return RuntimeStrategySpec('p','a'*64,identifier,'s','b'*64,'moving_average_cross',
        'toss:'+market+':'+symbol,symbol,timeframe,'toss','toss',1,
        {'shortMa':2,'longMa':3,'orderQuantity':1},{'asset':'stock'})


def bar(s,end):
    width=60 if s.timeframe=='1m' else 3600
    return ClosedBar(s.instrument_id,s.symbol,'toss',s.timeframe,iso(end-width),iso(end),100,101,99,100,10)


class FixtureAPI:
    client_id = 'fixture'
    account_seq = '1'
    account_number = '1234567890'

    def __init__(self,clock):
        self.clock=clock; self.positions={'005930':Decimal(4),'AAPL':Decimal(2)}
        self.original=dict(self.positions); self.calls=[]; self.book={}; self.fail_ack=False; self.fee_null=False
        self.fx_rate='1500'; self.receipt_offset=0; self.last_observation=None
        self.buy_wires = {}

    def accounts(self): return [{'accountSeq':int(self.account_seq),'accountNo':self.account_number,'accountType':'BROKERAGE'}]
    def stocks(self,symbols):
        return [{'symbol':s,'currency':'KRW' if s=='005930' else 'USD','market':'KOSPI' if s=='005930' else 'NASDAQ',
                 'status':'ACTIVE','securityType':'STOCK' if s=='005930' else 'FOREIGN_STOCK'} for s in symbols]
    def holdings(self,symbol=None):
        return {'items':[{'symbol':symbol,'currency':'KRW' if symbol=='005930' else 'USD','quantity':str(self.positions[symbol])}]}
    def buying_power(self,currency): return {'currency':currency,'cashBuyingPower':'1000000' if currency=='KRW' else '1000'}
    def sellable_quantity(self,symbol): return {'sellableQuantity':str(self.positions[symbol])}
    def commissions(self): return [{'marketCountry':m,'commissionRate':'0.001'} for m in ('KR','US')]
    def orders(self,**kwargs):
        return {'orders':[r for r in self.book.values() if r['status']=='PENDING' and r['symbol']==kwargs.get('symbol')],'hasNext':False}
    def conditional_orders(self,**kwargs): return {'conditionalOrders':[],'hasNext':False}
    def exchange_rate(self):
        self.last_observation={'receivedAt':self.clock()+self.receipt_offset}
        return {'baseCurrency':'USD','quoteCurrency':'KRW','rate':self.fx_rate,'validFrom':iso(self.clock()-3600),'validUntil':iso(self.clock()+3600)}
    def orderbook(self,symbol):
        self.clock.advance(.01); now=self.clock()
        self.last_observation={'receivedAt':now+self.receipt_offset}
        return {'currency':'KRW' if symbol=='005930' else 'USD','timestamp':iso(now),'asks':[{'price':'100','volume':'100'}],'bids':[{'price':'99','volume':'100'}]}
    def read_cash_proof(self, wire):
        # The simulated broker has complete evidence for this exact order.
        # Official Toss reads in the production path cannot supply these facts.
        identity = credential_account_identity(broker='toss', api_key=self.client_id,
            account_number=self.account_number, account_product='VERIFIED_ACCOUNT_NUMBER')
        currency = 'KRW' if wire.symbol == '005930' else 'USD'
        if wire.symbol not in self.positions or (wire.broker, wire.account_identity, wire.currency) != ('toss', identity, currency):
            raise AssertionError('Fixture buy does not match its account, symbol and currency')
        settled = '800000' if currency == 'KRW' else '800'
        obligations = sum(
            Decimal(row['quantity']) * Decimal(row['price'])
            for row in self.book.values()
            if row['side'] == 'BUY' and row['currency'] == currency and row['status'] in {'PENDING', 'PARTIAL_FILLED'}
        )
        fee_bound = wire.quantity * wire.limit_price * Decimal('0.01')
        self.buy_wires[wire.client_order_id] = wire
        return CashReservationEvidence(
            broker=wire.broker, account_identity=identity, currency=currency, unit_scale=8,
            request_hash=wire.request_hash, observed_at=self.clock(),
            settled_cash_units=currency_units(settled, unit_scale=8),
            outstanding_buy_units=currency_units(obligations, unit_scale=8),
            order_cost_units=cash_order_cost_units(wire.quantity, wire.limit_price, fee_bound, unit_scale=8),
            evidence_hash=canonical_request_hash({'fixtureAccount': identity, 'currency': currency,
                'settled': settled, 'outstandingBuys': str(obligations)}),
            authority_hash=canonical_request_hash({'fixtureAllowedBuy': wire.symbol, 'requestHash': wire.request_hash}),
        )

    def place_order(self,wire,*,before_send=None):
        if before_send is not None:
            before_send()
        self.calls.append(('POST',dict(wire)))
        if self.fail_ack: raise RuntimeError('FIXTURE_LOST_ACK')
        oid='o'+str(len(self.book)+1)
        self.book[oid]={**wire,'orderId':oid,'currency':'KRW' if wire['symbol']=='005930' else 'USD','status':'PENDING',
                       'execution':{'filledQuantity':'0','filledAmount':'0','commission':'0','tax':'0','filledAt':None}}
        return {'orderId':oid,'clientOrderId':wire['clientOrderId']}
    def get_order(self,oid): return copy.deepcopy(self.book[oid])
    def cancel_order(self,oid):
        self.calls.append(('CANCEL',oid)); self.book[oid]['status']='CANCELED'; return {'orderId':oid}
    def fill(self,oid,quantity=None,*,status='FILLED'):
        row=self.book[oid]; qty=Decimal(quantity or row['quantity']); fee=Decimal('0.1')
        self.positions[row['symbol']]+=qty*(1 if row['side']=='BUY' else -1)
        row.update(status=status,execution={'filledQuantity':str(qty),'filledAmount':str(qty*Decimal(row['price'])),
            'commission':None if self.fee_null else str(fee),'tax':'0','filledAt':iso(self.clock())})


class Clock:
    def __init__(self): self.now=datetime(2026,11,6,4,0,5,tzinfo=timezone.utc).timestamp()
    def __call__(self): return self.now
    def advance(self,s): self.now+=s


class Feed:
    def __init__(self,specs,clock):
        self.specs=specs; self.clock=clock
        self.subscriptions=list({s.stream_key:SimpleNamespace(instrument_id=s.instrument_id,symbol=s.symbol,timeframe=s.timeframe) for s in specs}.values())
    def connect(self): pass
    def disconnect(self): pass
    def warmup(self,subscription,limit):
        s=next(s for s in self.specs if s.symbol==subscription.symbol and s.timeframe==subscription.timeframe)
        step=60 if s.timeframe=='1m' else 3600
        return [bar(s,int(self.clock()//step)*step-(limit-1-i)*step) for i in range(limit)]


class OperationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory(); self.addCleanup(self.tmp.cleanup); self.root=Path(self.tmp.name)
        self.clock=Clock(); self.api=FixtureAPI(self.clock); self.specs=[spec()]; self.hash='c'*64
        self.settings={'TOSS_CLIENT_ID':'fixture','TOSS_CLIENT_SECRET':'not-real','TOSS_ACCOUNT_SEQ':'1'}
        runtime_settings = patch.dict(os.environ, self.settings)
        runtime_settings.start()
        self.addCleanup(runtime_settings.stop)
        self.writable=[]
        def factory(values,readonly):
            self.writable.append(not readonly); return self.api
        def resolve(config):
            return tuple(self.specs),[],{s.strategy_instance_id:str(1/len([x for x in self.specs if (x.symbol=='005930')==(s.symbol=='005930')])) for s in self.specs},self.hash
        @contextmanager
        def boundary(): yield {'active':False}
        self.op=TossCashOperation(self.root/'op',settings=lambda:dict(self.settings),client_factory=factory,resolver=resolve,
            feed_factory=lambda specs,api:Feed(specs,self.clock),pool=TossBudgetPool(self.root/'pool.sqlite3',clock=self.clock),
            coordinator=OrderCoordinator(self.root/'owners.sqlite3',clock=self.clock),clock=self.clock,
            monotonic=self.clock,boundary=boundary,cash_proof_reader=self.api.read_cash_proof)
        notifications = patch.object(self.op, '_notify_new_terminal_fill')
        notifications.start()
        self.addCleanup(notifications.stop)
        self.open=patch('live_trader.toss_cash_operation.regular_open',return_value=True); self.open.start(); self.addCleanup(self.open.stop)
    def prepare(self):
        return self.op.prepare({'targets':[{'fixture':'immutable'}],'tossBindingConfirmed':True,'budgetKrwByMarket':{'KR':300000,'US':300000},'durationHours':6})
    def start(self):
        p=self.prepare()['preparation']; return self.op.start({'preparationId':p['preparationId'],'sourceHash':p['sourceHash'],'liveConsent':True},spawn=False)
    def decision(self,s=None,side='BUY'):
        s=s or self.specs[0]
        return StrategyBarDecision(s.strategy_instance_id,s.strategy_id,side,'fixture',bar(s,int(self.clock()//60)*60),'e')
    def dispatch(self,side='BUY'):
        return self.op.dispatch_signal(self.specs[0],self.decision(side=side),self.clock())

    def post_buy_settlement(self, order_id, *, posted_debit, terminal_status):
        """Supply an independent fixture cash posting to the shared coordinator."""
        order = self.api.book[order_id]
        wire = self.api.buy_wires[order['clientOrderId']]
        owner = self.op.owner
        intent, = [row for row in self.op.coordinator.list_owned(owner_id=owner)['intents']
                   if row['clientOrderId'] == wire.client_order_id]
        debit = currency_units(posted_debit, unit_scale=8)
        return self.op.coordinator.reconcile_settled_cash_order(intent_id=intent['intentId'], owner_id=owner,
            evidence=CashSettlementEvidence(
                broker=wire.broker, account_identity=wire.account_identity, currency=wire.currency, unit_scale=8,
                request_hash=wire.request_hash, client_order_id=wire.client_order_id, broker_order_id=order_id,
                terminal_status=terminal_status, filled=debit > 0, settled_debit_units=debit,
                observed_at=self.clock(), evidence_hash=canonical_request_hash({'fixturePosting': order_id,
                    'account': wire.account_identity, 'debit': posted_debit, 'status': terminal_status}),
            ))

    def seed_owned_fill(self):
        # A recovered run can already have a terminal buy. Create that ledger
        # state with the local fake transport, independently of new-buy authority.
        spec = self.specs[0]
        request = {
            'clientOrderId': 'fixture-owned-buy', 'symbol': spec.symbol, 'side': 'BUY',
            'orderType': 'LIMIT', 'timeInForce': 'DAY', 'quantity': '1', 'price': '100',
        }
        self.op.ledger.register(self.op.owner, request['clientOrderId'], {**request,'currency':'KRW'}, spec.strategy_instance_id)
        ack = self.api.place_order(request)
        self.op.ledger.acknowledge(self.op.owner, request['clientOrderId'], ack)
        self.api.fill(ack['orderId'])
        self.op.reconcile()

    def test_prepare_never_orders_claims_or_creates_owned_ledger(self):
        result=self.prepare()
        self.assertTrue(result['readOnly']); self.assertEqual(result['purpose'],PURPOSE)
        self.assertFalse(result['nativePromotion']); self.assertEqual(self.api.calls,[])
        self.assertFalse(any(self.writable)); self.assertFalse(self.op.ledger.path.exists())
        self.assertFalse(self.op.pool.path.exists()); self.assertFalse(self.op.coordinator.path.exists())

    def assert_no_buy_reserved_or_sent(self):
        self.assertFalse(any(self.writable))
        self.assertEqual(self.api.calls, [])
        self.assertEqual(self.op.ledger.orders(self.op.owner), [])
        self.assertEqual(self.op.coordinator.list_owned(owner_id=self.op.owner)['intents'], [])

    def test_default_official_buying_power_is_not_complete_cash_proof(self):
        self.op._cash_proof_reader = OFFICIAL_CASH_PROOF
        self.start()
        self.assertTrue(self.dispatch())
        self.assertEqual(self.op.view['activity'][0]['kind'], 'ORDER_BLOCKED')
        self.assertEqual(self.op.view['activity'][0]['detail'], 'STOCK_CASH_SETTLED_BALANCE_UNVERIFIED')
        self.assert_no_buy_reserved_or_sent()

    def test_absent_buy_proof_blocks_before_order_reservation(self):
        self.op._cash_proof_reader = None
        self.start()
        self.assertTrue(self.dispatch())
        self.assertEqual(self.op.view['activity'][0]['detail'], 'STOCK_CASH_EVIDENCE_REQUIRED')
        self.assert_no_buy_reserved_or_sent()

    def test_buy_proof_for_different_symbol_cannot_be_reused(self):
        def read_wrong_symbol(wire):
            other_order = {'symbol': '000660', 'clientOrderId': wire.client_order_id,
                'side': 'BUY', 'orderType': 'LIMIT', 'timeInForce': 'DAY',
                'quantity': str(wire.quantity), 'price': str(wire.limit_price)}
            other_wire = toss_buy_wire(other_order, currency=wire.currency, identity=wire.account_identity)
            return replace(self.api.read_cash_proof(wire), request_hash=other_wire.request_hash,
                authority_hash=canonical_request_hash({'fixtureAllowedBuy': other_wire.symbol,
                    'requestHash': other_wire.request_hash}))

        self.op._cash_proof_reader = read_wrong_symbol
        self.start()
        self.assertTrue(self.dispatch())
        self.assertEqual(self.op.view['activity'][0]['detail'], 'CASH_RESERVATION_WIRE_MISMATCH')
        self.assert_no_buy_reserved_or_sent()

    def test_expired_buy_proof_blocks_before_order_reservation(self):
        self.op._cash_proof_reader = lambda wire: replace(self.api.read_cash_proof(wire), observed_at=self.clock() - 31)
        self.start()
        with self.assertRaisesRegex(CoordinationError, 'OBSERVATION_NOT_FRESH'):
            self.dispatch()
        self.assert_no_buy_reserved_or_sent()

    def test_buy_proof_expiring_at_final_wire_sends_no_order(self):
        self.start()
        place_order = self.api.place_order

        def delayed_place_order(wire, *, before_send):
            self.clock.advance(31)
            return place_order(wire, before_send=before_send)

        with (patch.object(self.api, 'place_order', side_effect=delayed_place_order),
              self.assertRaisesRegex(CoordinationError, 'OBSERVATION_NOT_FRESH')):
            self.dispatch()
        self.assertEqual([], self.api.calls)
        intent, = self.op.coordinator.list_owned(owner_id=self.op.owner)['intents']
        self.assertEqual('UNKNOWN', intent['state'])
        self.assertFalse(intent['reconciled'])
        self.assertEqual(1, self.op.ledger.project(self.op.owner)['unresolvedOrders'])
        self.assertFalse(self.dispatch())
        self.assertEqual([], self.api.calls)

    def test_preferences_save_without_credentials_or_network(self):
        self.op.factory=lambda *_:self.fail('preferences must not contact broker')
        value=self.op.preferences({'budgetKrwByMarket':{'KR':300000,'US':300000},'durationHours':6})
        self.assertTrue(value['ok']); self.assertEqual(self.op.preferences()['budgetKrwByMarket']['US'],300000)

    def test_us_foreign_stock_and_fixed_usd_budget(self):
        self.specs=[spec('AAPL')]
        p=self.prepare()['preparation']; self.assertEqual(p['budgets'],{'USD':'200.00'})
        self.api.fx_rate='1000'
        self.op.start({'preparationId':p['preparationId'],'sourceHash':p['sourceHash'],'liveConsent':True},spawn=False)
        self.assertEqual(self.op.ledger.project(self.op.owner)['cash'],{'USD':'200.00'})

    def test_us_foreign_etf_and_numeric_baseline_format(self):
        self.specs=[spec('AAPL')]
        original=self.api.stocks
        self.api.stocks=lambda symbols:[{**r,'securityType':'FOREIGN_ETF'} for r in original(symbols)]
        p=self.prepare()['preparation']
        self.api.positions['AAPL']=Decimal('2.000')
        self.op.start({'preparationId':p['preparationId'],'sourceHash':p['sourceHash'],'liveConsent':True},spawn=False)
        self.assertEqual(self.op.ledger.project(self.op.owner)['cash'],{'USD':'200.00'})

    def test_account_picker_requires_no_seq_and_masks_account(self):
        from live_trader.toss_adapter import account_choices
        result=account_choices(self.api,{'TOSS_CLIENT_ID':'fixture','TOSS_CLIENT_SECRET':'not-real'})
        self.assertEqual(result['accounts'],[{'accountSeq':'1','label':'토스증권 · ••••7890','selected':False}])
        self.assertNotIn('1234567890',str(result)); self.assertEqual(self.api.calls,[])
        self.settings.pop('TOSS_ACCOUNT_SEQ')
        with self.assertRaisesRegex(ValueError,'ACCOUNT_SELECTION_REQUIRED'): self.prepare()

    def test_identity_edit_denied_until_owned_cleanup_finished(self):
        writes=[]
        self.assertTrue(self.op.save_settings({'TOSS_CLIENT_ID':'new'},lambda:writes.append(1) or {'ok':True})['ok'])
        self.start()
        self.assertFalse(self.op.save_settings({'TOSS_ACCOUNT_SEQ':'2'},lambda:writes.append(2) or {'ok':True})['ok'])
        self.assertEqual(writes,[1])
        self.op._finish()
        self.assertTrue(self.op.save_settings({'TOSS_ACCOUNT_SEQ':'2'},lambda:writes.append(3) or {'ok':True})['ok'])

    def test_external_identity_change_never_cancels_with_another_account(self):
        self.start(); self.dispatch()
        self.settings['TOSS_CLIENT_SECRET']='changed-outside-app'
        with self.assertRaisesRegex(ValueError,'CREDENTIALS_CHANGED'): self.op._finish()
        self.assertEqual([row[0] for row in self.api.calls],['POST'])
        self.assertEqual(self.op.ledger.project(self.op.owner)['unresolvedOrders'],1)
        self.assertEqual(self.op.ledger.unfinished(),[self.op.owner])
        self.assertFalse(any(row['kind']=='CANCEL_INTENT' for row in self.op.ledger.facts(self.op.owner)))

    def test_post_uses_same_settings_snapshot_after_account_verification(self):
        self.start(); captured=[]; original=self.op.factory
        def factory(values, read_only):
            captured.append((read_only, dict(values)))
            return original(values, read_only)

        self.op.factory = factory
        self.assertTrue(self.dispatch())
        self.assertEqual(captured, [(True, self.settings), (False, self.settings)])
        self.assertEqual(len(self.api.calls), 1)

    def test_account_change_after_verification_blocks_final_buy_wire(self):
        self.start(); captured=[]; original=self.op.factory
        def factory(values,read_only):
            if read_only:
                api=original(values,read_only)
                class Checked:
                    def accounts(inner):
                        result=api.accounts(); self.settings['TOSS_ACCOUNT_SEQ']='2'; return result
                return Checked()
            captured.append(dict(values)); return original(values,read_only)
        self.op.factory=factory
        with self.assertRaisesRegex(CoordinationError, 'ACCOUNT_PERMISSION_CHANGED'):
            self.dispatch()
        self.assertEqual([values['TOSS_ACCOUNT_SEQ'] for values in captured], ['1'])
        self.assertEqual(len(self.api.calls), 0)

    def test_concurrent_cancel_claim_sends_only_once(self):
        self.start(); self.dispatch()
        barrier=threading.Barrier(2); original=self.op.ledger.append
        def append(owner,kind,key,value):
            if kind=='CANCEL_INTENT': barrier.wait(timeout=5)
            return original(owner,kind,key,value)
        self.op.ledger.append=append
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures=[pool.submit(self.op.reconcile,cancel=True) for _ in range(2)]
            for future in futures: future.result(timeout=10)
        self.assertEqual([row[0] for row in self.api.calls],['POST','CANCEL'])

    def test_recovery_and_owned_close_share_serialization_lock(self):
        self.start(); entered=threading.Event(); release=threading.Event(); calls=[]
        original_finish=self.op._finish
        def finish():
            entered.set(); self.assertTrue(release.wait(5)); original_finish()
        self.op._finish=finish
        with ThreadPoolExecutor(max_workers=2) as pool:
            recovery=pool.submit(self.op.recover,{'ownerId':self.op.owner,'cancelOwnedOrders':True})
            self.assertTrue(entered.wait(5))
            owner_revision = self.op.status()['unfinishedOwnerDetails'][0]['holdingsRevision']
            close=pool.submit(self.op.close_owned,{'ownerId':self.op.owner,'liveConsent':True,'holdingsRevision':owner_revision})
            self.assertFalse(close.done())
            release.set(); self.assertTrue(recovery.result(timeout=5)['ok'])
            with self.assertRaisesRegex(ValueError,'EXACT_RECOVERY_OWNER_REQUIRED'): close.result(timeout=5)
        self.assertEqual(self.api.calls,[])

    def test_shared_quote_before_signal_defers_without_order(self):
        self.start(); observed=self.clock(); self.api.receipt_offset=-.5
        self.assertFalse(self.op.dispatch_signal(self.specs[0],self.decision(),observed))
        self.assertEqual(self.api.calls,[]); self.assertEqual(self.op.ledger.orders(self.op.owner),[])
        self.api.receipt_offset=0
        self.assertTrue(self.op.dispatch_signal(self.specs[0],self.decision(),observed))
        self.assertEqual(len(self.api.calls),1)

    def test_native_owned_capital_reserves_same_currency_only(self):
        from live_trader.owned_deployment_capital import OwnedCapitalStore, reviewed_scope
        account={'accountFingerprint':'f'*64,'credentialConfigurationHash':'c'*64,'profileId':'toss-primary','accountBindingId':'binding','brokerId':'toss'}
        store=OwnedCapitalStore(self.root/'native.sqlite3')
        def initialize(identifier,currency):
            deployment={'deploymentId':identifier,'environment':'LIVE','lifecycle':'before-live-small','accountId':'binding','route':'toss',
                'permissions':{'liveReviewBindingHash':'r'*64,'liveAccountProfileId':'toss-primary','liveAccountFingerprint':'f'*64,
                    'liveAccountCredentialConfigurationHash':'c'*64,'liveCapitalPolicy':{'basis':'ACCOUNT_AVAILABLE_CASH','percent':'100'}}}
            scope=reviewed_scope(deployment,account,[{'strategyInstanceId':'s1','sourceArtifactHash':'a'*64,'portfolioHash':'p'*64,'symbol':'005930' if currency=='KRW' else 'AAPL','quoteCurrency':currency}])
            return store.initialize(scope,{'accountBinding':'SAVED_CREDENTIAL_CONFIGURATION_OBSERVED','profileId':'toss-primary','currency':currency,
                'openOrders':'SYMBOL_NONE_OBSERVED','asOf':iso(self.clock()),'availableCash':'300000' if currency=='KRW' else '200'},now=datetime.fromtimestamp(self.clock(),timezone.utc))
        initialize('domestic','KRW'); initialize('us','USD')
        with self.assertRaisesRegex(ValueError,'ALREADY_RESERVED'): initialize('us-duplicate','USD')

    def test_fx_shared_receipt_is_not_refreshed_by_read(self):
        self.specs=[spec('AAPL')]; self.api.receipt_offset=-61
        with self.assertRaisesRegex(ValueError,'FX_RECEIPT'): self.prepare()

    def test_exact_consent_source_and_ttl(self):
        p=self.prepare()['preparation']; request={'preparationId':p['preparationId'],'sourceHash':p['sourceHash'],'liveConsent':False}
        with self.assertRaisesRegex(ValueError,'CONSENT'): self.op.start(request,spawn=False)
        request['liveConsent']=True; self.hash='d'*64
        with self.assertRaisesRegex(ValueError,'SCOPE_CHANGED'): self.op.start(request,spawn=False)
        self.hash='c'*64; self.clock.advance(181)
        with self.assertRaisesRegex(ValueError,'EXPIRED'): self.op.start(request,spawn=False)
        self.assertEqual(self.api.calls,[])

    def test_expiry_during_slow_start_reads_rechecked_before_claim(self):
        p=self.prepare()['preparation']; original=self.api.buying_power
        def slow(currency): self.clock.advance(181); return original(currency)
        self.api.buying_power=slow
        with self.assertRaisesRegex(ValueError,'EXPIRED'): self.op.start({'preparationId':p['preparationId'],'sourceHash':p['sourceHash'],'liveConsent':True},spawn=False)
        self.assertFalse(self.op.ledger.path.exists())

    def test_owned_roundtrip_exact_terminal_amount_fees_and_existing_holdings_preserved(self):
        self.start(); self.dispatch(); self.api.fill('o1'); self.op.reconcile()
        p=self.op.ledger.project(self.op.owner); self.assertEqual(p['cash']['KRW'],'299899.9'); self.assertEqual(p['positions']['target-1:s1'],'1')
        self.dispatch('SELL'); self.api.fill('o2'); self.op.reconcile()
        with self.assertRaisesRegex(CoordinationError, 'UNRESOLVED_INTENTS_PREVENT_RELEASE'):
            self.op._finish()
        self.post_buy_settlement('o1', posted_debit='100.1', terminal_status='FILLED')
        self.op._finish()
        self.assertEqual(self.api.positions,self.api.original)
        self.assertEqual(self.op.ledger.project(self.op.owner)['cash']['KRW'],'299998.8')
        self.assertEqual(self.op.ledger.unfinished(),[])
        self.assertEqual([c[1]['side'] for c in self.api.calls],['BUY','SELL'])

    def test_unknown_ack_has_one_intent_and_no_retry_or_guess_cancel(self):
        self.start(); self.api.fail_ack=True
        with self.assertRaisesRegex(RuntimeError,'LOST_ACK'): self.dispatch()
        with self.assertRaisesRegex(ValueError,'UNKNOWN_NO_RETRY'): self.op.reconcile(cancel=True)
        self.assertFalse(self.dispatch())
        self.assertEqual(len(self.api.calls),1); self.assertEqual(self.op.ledger.project(self.op.owner)['unresolvedOrders'],1)
        self.assertEqual(len(self.op.pool.inspect(account_identity=self.op.prepared['identity'],currency='KRW')),1)

    def test_cancel_is_at_most_once_and_partial_fill_is_owned(self):
        self.specs=[replace(spec(),parameters={'shortMa':2,'longMa':3,'orderQuantity':2})]
        self.start(); self.dispatch(); self.api.fill('o1','1',status='PARTIAL_FILLED')
        self.op.reconcile(cancel=True); self.op.reconcile(cancel=True)
        self.assertEqual([c[0] for c in self.api.calls],['POST','CANCEL'])
        self.assertEqual(self.op.ledger.project(self.op.owner)['positions']['target-1:s1'],'1')
        self.op._finish(); self.assertEqual(self.op.view['state'],'RECONCILIATION_REQUIRED')

    def test_missing_terminal_fee_does_not_become_zero(self):
        self.start(); self.dispatch(); self.api.fee_null=True; self.api.fill('o1')
        with self.assertRaises(ValueError): self.op.reconcile()
        self.assertEqual(self.op.ledger.project(self.op.owner)['unresolvedOrders'],1)

    def test_existing_shares_cannot_be_sold_and_external_change_blocks(self):
        self.start(); self.dispatch('SELL'); self.assertEqual(self.api.calls,[])
        self.api.positions['005930']+=1
        with self.assertRaisesRegex(ValueError,'EXTERNAL_POSITION_CHANGE'): self.dispatch()
        self.assertEqual(self.api.calls,[])

    def test_sale_claim_rechecks_ownership_and_pending_orders_before_post(self):
        self.start()
        self.seed_owned_fill()
        owner, ledger = self.op.owner, self.op.ledger
        member = self.specs[0].strategy_instance_id
        request = dict(ledger.orders(owner)[0]['request'], side='SELL', clientOrderId='reserved-sell')
        with self.assertRaisesRegex(ValueError, 'EXCEEDS_OWNED'):
            ledger.register(owner, 'reserved-sell', dict(request, quantity='2'), member)
        with self.assertRaisesRegex(ValueError, 'EXCEEDS_OWNED'):
            ledger.register(owner, 'reserved-sell', request, 'other-member')
        with self.assertRaisesRegex(ValueError, 'IDENTITY_MISMATCH'):
            ledger.register(owner, 'reserved-sell', dict(request, symbol='000660'), member)
        original = self.op._assert_account_dispatch

        def reserve_during_preflight(symbol):
            original(symbol)
            ledger.register(owner, 'reserved-sell', request, member)

        self.op._assert_account_dispatch = reserve_during_preflight
        calls = list(self.api.calls)
        with self.assertRaisesRegex(ValueError, 'EXECUTION_UNKNOWN'):
            self.dispatch('SELL')
        self.assertEqual(self.api.calls, calls)
        self.assertEqual(ledger.project(owner)['unresolvedOrders'], 1)
        with self.assertRaisesRegex(ValueError, 'ALREADY_REGISTERED'):
            ledger.register(owner, 'reserved-sell', request, member)

    def test_reused_order_id_cannot_hide_an_unresolved_sale(self):
        self.start()
        self.seed_owned_fill()
        owner, ledger = self.op.owner, self.op.ledger
        buy, = ledger.orders(owner)
        request = dict(buy['request'], side='SELL', clientOrderId='ambiguous-sell')
        ledger.register(owner, 'ambiguous-sell', request, buy['strategyInstanceId'])
        ledger.acknowledge(owner, 'ambiguous-sell', {'orderId': buy['ack']['orderId'], 'clientOrderId': 'ambiguous-sell'})
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_OWNED_ORDER'):
            ledger.project(owner)
        with self.assertRaisesRegex(ValueError, 'DUPLICATE_OWNED_ORDER'):
            self.op.reconcile()

    def test_stale_original_quote_receipt_never_orders(self):
        self.start(); self.api.receipt_offset=-31
        with self.assertRaisesRegex(ValueError,'QUOTE_STALE'): self.dispatch()
        self.assertEqual(self.api.calls,[])

    def test_same_stream_all_instances_evaluated_once_even_while_order_pending(self):
        self.specs=[spec(),spec(identifier='target-2:s2')]; self.start(); self.dispatch()
        self.op.evaluator=lambda s,b,h:StrategyBarDecision(s.strategy_instance_id,s.strategy_id,'HOLD','fixture',b,'e')
        self.clock.advance(60); b=bar(self.specs[0],int(self.clock()//60)*60)
        before=len(self.op.histories[self.specs[0].stream_key]); self.op.ingest_bar(b)
        self.assertEqual(self.op.view['evaluations'],2)
        self.assertEqual(len(self.op.histories[self.specs[0].stream_key]),before+1)
        self.op.ingest_bar(b); self.assertEqual(self.op.view['evaluations'],2)

    def test_closed_session_defers_observed_signal_and_stop_discards(self):
        self.start(); self.op.pending_signals={'target-1:s1':(self.specs[0],self.decision(),self.clock())}
        with patch('live_trader.toss_cash_operation.regular_open',return_value=False): self.op.dispatch_pending()
        self.assertEqual(self.api.calls,[]); self.assertEqual(len(self.op.pending_signals),1)
        observed=self.clock(); self.clock.advance(3600)
        with patch('live_trader.toss_cash_operation.regular_open',side_effect=lambda symbol,stamp:stamp>observed),patch('live_trader.toss_cash_operation.next_session_window',return_value=True): self.op.dispatch_pending()
        self.assertEqual(len(self.api.calls),1)
        self.op.pending_signals={'again':(self.specs[0],self.decision(),self.clock())}
        self.op.stop({'ownerId':self.op.owner}); self.assertEqual(self.op.pending_signals,{})

    def test_partial_release_can_finish_again_without_releasing_other_owner(self):
        self.start(); claim=self.op.claims[0]; original=self.op.pool.release
        self.op.pool.release=lambda **kw:(_ for _ in ()).throw(RuntimeError('fixture release interrupted'))
        with self.assertRaisesRegex(RuntimeError,'interrupted'): self.op._finish()
        self.assertEqual(self.op.coordinator.inspect_scope(scope_key=self.op.scopes[0]['scopeKey'])['status'],'RELEASED')
        self.op.pool.release=original; self.op._finish(); self.assertEqual(self.op.ledger.unfinished(),[])

    def test_shared_account_currency_claim_blocks_gpt_but_other_currency_independent(self):
        self.start(); identity=self.op.prepared['identity']
        with self.assertRaises(RuntimeError): self.op.pool.claim(account_identity=identity,owner_id='gpt-other',currency='KRW',limit='300000')
        usd=self.op.pool.claim(account_identity=identity,owner_id='gpt-other',currency='USD',limit='200')
        self.assertEqual(usd['currency'],'USD')

    def test_cash_sources_reject_crypto_short_and_leverage(self):
        for s in (replace(spec(),artifact={'asset':'crypto'}),replace(spec(),parameters={'positionDirection':'short'}),replace(spec(),parameters={'leverage':2})):
            with self.subTest(s=s),self.assertRaises(ValueError): validate_spec(s)
        self.assertEqual(validate_spec(spec())[2],'KRW')

    def test_explicit_owned_close_requires_consent_and_sells_no_existing_asset(self):
        self.start(); self.seed_owned_fill(); self.op._finish()
        self.assertEqual(self.api.positions['005930'],5)
        with self.assertRaisesRegex(ValueError,'CONSENT'): self.op.close_owned({'ownerId':self.op.owner,'liveConsent':False})
        approved = self.op.status()['unfinishedOwnerDetails'][0]
        self.assertEqual(approved['accountLabel'], '••••7890')
        self.assertEqual(approved['startedAt'], self.op.view['startedAt'])
        with patch('live_trader.toss_cash_operation.threading.Thread') as thread:
            thread.return_value.is_alive.return_value=False
            self.op.close_owned({'ownerId':self.op.owner,'liveConsent':True,'holdingsRevision':approved['holdingsRevision']})
            worker_args = thread.call_args.kwargs['args']
        self.op.thread=None
        def fill_wait(_seconds):
            self.clock.advance(2)
            for oid,row in self.api.book.items():
                if row['status']=='PENDING': self.api.fill(oid)
            return False
        self.op.stop_event.wait=fill_wait
        self.op._close_owned_worker(*worker_args)
        self.assertEqual(self.api.positions,self.api.original)
        self.assertEqual(self.api.calls[-1][1]['quantity'],'1')
        self.assertEqual(self.api.calls[-1][1]['side'],'SELL')
        self.assertEqual(self.op.ledger.unfinished(),[])

    def test_owned_close_consent_is_bound_to_owner_and_holdings(self):
        self.start()
        self.seed_owned_fill()
        owner = self.op.owner
        other = 'live-runtime:toss-fixture-other'
        scope = self.op.ledger.project(owner)['scope']
        self.op.ledger.initialize(other, scope, {'KRW': '300000'})
        first, second = (
            next(row for row in self.op.status()['unfinishedOwnerDetails'] if row['ownerId'] == target)
            for target in (owner, other)
        )
        self.assertNotEqual(first['holdingsRevision'], second['holdingsRevision'])
        self.assertEqual(first['positions'][0]['quantity'], '1')
        self.assertEqual(second['positions'][0]['quantity'], '0')
        self.assertFalse(second['closeReady'])
        calls = self.api.calls[:]
        with self.assertRaisesRegex(ValueError, 'HOLDINGS_CHANGED'):
            self.op.close_owned({'ownerId': other, 'holdingsRevision': first['holdingsRevision'], 'liveConsent': True})
        self.op.ledger.append(owner, 'TERMINAL', owner + ':fixture-extra-fill', {
            'strategyInstanceId': self.specs[0].strategy_instance_id, 'side': 'BUY',
            'currency': 'KRW', 'quantity': '1', 'amount': '100', 'fee': '0', 'orderId': 'fixture-extra-fill',
        })
        self.assertEqual(self.op.ledger.project(owner)['positions'][self.specs[0].strategy_instance_id], '2')
        with self.assertRaisesRegex(ValueError, 'HOLDINGS_CHANGED'):
            self.op.close_owned({'ownerId': owner, 'holdingsRevision': first['holdingsRevision'], 'liveConsent': True})
        self.assertEqual(self.api.calls, calls)

    def test_terminal_limit_price_change_and_ledger_rewrite_are_rejected(self):
        self.start(); self.dispatch(); self.api.fill('o1'); self.api.book['o1']['price']='999'
        with self.assertRaisesRegex(ValueError,'PRICE_MISMATCH'): self.op.reconcile()
        fact=self.op.ledger.facts(self.op.owner)[0]
        with self.assertRaisesRegex(ValueError,'IDENTITY_CONFLICT'): self.op.ledger.append(self.op.owner,'START',self.op.owner+':start',{'different':True})

    def test_async_preparation_status_does_not_wait_for_network(self):
        import threading
        waiting=threading.Event(); proceed=threading.Event(); original=self.op.factory
        def slow(values,readonly): waiting.set(); proceed.wait(2); return original(values,readonly)
        self.op.factory=slow
        try:
            value=self.op.begin_prepare({'targets':[{}],'tossBindingConfirmed':True,'budgetKrwByMarket':{'KR':300000,'US':300000},'durationHours':6})
            self.assertTrue(waiting.wait(1)); self.assertTrue(self.op.status()['preparing'])
            with self.assertRaisesRegex(ValueError,'ALREADY_RUNNING'): self.op.begin_prepare({})
        finally:
            proceed.set(); self.op.preparation_thread.join(2)
        self.assertEqual(self.op.status()['state'],'PREPARED'); self.assertEqual(self.api.calls,[])

    def test_source_percentage_and_integer_quantity_are_preserved(self):
        from live_trader.toss_cash_sources import source_sizing
        s=replace(spec(),artifact={'asset':'stock','executionSizing':{'paperOrderQuantity':'3'}},parameters={'positionSize':5})
        self.assertEqual(source_sizing(s),(Decimal(3),Decimal(5)))
        with self.assertRaisesRegex(ValueError,'LONG'): validate_spec(replace(spec(),artifact={'asset':'stock','position_direction':'short'}))
        with self.assertRaisesRegex(ValueError,'WHOLE_SHARE'): source_sizing(replace(s,artifact={'order_quantity':.5}))


if __name__=='__main__': unittest.main()
