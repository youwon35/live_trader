import assert from 'node:assert/strict';
import test from 'node:test';
import {holdingOrigins} from '../src/holdingOrigins.js';
import {liveReconciliationIssues} from '../src/liveReconciliationDisplay.js';

function fixture(broker='toss') {
  const currency = ['toss','kis'].includes(broker) ? 'USD' : 'KRW';
  const row = {broker_id:broker,symbol:'TEST',position_side:'',currency,status:'mismatch',
    program_source:'missing',program_qty_value:0,broker_qty_value:10};
  const item = {brokerId:broker,symbol:'TEST',currency,kind:'position',side:'',before:0,after:10,
    baselineAt:'',programSource:'missing',fingerprint:'b'.repeat(64),acknowledged:true,
    reviewReason:'EXISTING_HOLDING',classification:currency==='USD'?'UNMANAGED_EQUITY_INVENTORY':'UNMANAGED_SPOT_INVENTORY'};
  const data = {api_connected:true,reconciliation:{positions:[row],accounts:[],errors:[],
    summary:{position_count:1,mismatch_count:1,account_count:0,api_required_count:0,error_count:0,status:'fail'}},
    reconciliation_review:{items:[item]}};
  return {data,row,item,entry:()=>holdingOrigins(data,liveReconciliationIssues(data))[0]};
}

test('exact review separates external holdings from unconfirmed inventory without changing raw rows',()=>{
  for(const broker of ['kis','toss','binance','upbit']) {
    const {data,row,item,entry}=fixture(broker);
    const original=structuredClone(data);
    assert.equal(entry().label,'기존 보유 · 사용자 확인');
    assert.deepEqual(data,original);
    item.acknowledged=false;
    assert.match(entry().label,/매수 경로 미확인/);
    item.acknowledged=true;
    row.broker_qty_value=9;
    assert.match(entry().label,/매수 경로 미확인/);
  }
});

test('wrong classification, side, currency, stale link and ambiguous symbols cannot label a manual holding',()=>{
  for (const change of [f=>f.item.classification='UNMANAGED_SPOT_INVENTORY',f=>f.item.classification='HISTORICAL_BALANCE_REFERENCE',
      f=>f.row.position_side='LONG',f=>f.row.currency='KRW',f=>f.data.api_connected=false,
      f=>f.data.reconciliation.positions.push({...f.row}),f=>f.row.broker_qty_value=null]) {
    const f=fixture();change(f);assert.doesNotMatch(f.entry().label,/사용자 확인/);
  }
  assert.equal(fixture('binance-futures').entry(),undefined);
});

test('never treat a shared symbol, a baseline or an old poll as a strategy sell budget',()=>{
  const {entry,row}=fixture();
  Object.assign(row,{program_source:'fill',program_qty_value:3});
  assert.deepEqual(entry(),{broker:'toss',symbol:'TEST',currency:'USD',observed:'10',ledger:'3',label:'원장 초과 보유 · 초과분 귀속 미확인'});
  Object.assign(row,{program_source:'event_poll',program_qty_value:10,status:'pass'});
  assert.match(entry().label,/과거 조회/);
  Object.assign(row,{program_source:'baseline'});
  assert.match(entry().label,/전략별 체결 확인 필요/);
});
