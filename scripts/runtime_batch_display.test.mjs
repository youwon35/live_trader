import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {createRequire} from 'node:module';
import {spawnSync} from 'node:child_process';
import * as runtimeBatchModel from '../src/runtimeBatchModel.js';
const {runtimeBatchReview,runtimeBatchReason}=runtimeBatchModel;
import {signalDiagnostics} from '../src/signalDiagnostics.js';
import * as operationPreview from '../../../packages/design/operation-preview.js';
const require=createRequire(import.meta.url),{transformSync}=require('esbuild');
const root=fileURLToPath(new URL('../',import.meta.url));

function actualPrepare(blocked, count=1) {
  const code=`import importlib.util,json,pathlib,sys,tempfile
p=pathlib.Path(sys.argv[1]);s=importlib.util.spec_from_file_location('batch_ui_fixture',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
def resolve(selection):
 if sys.argv[2]=='blocked': raise ValueError('synthetic selection not connected')
 return {'scope':{'runtimeScopeId':'runtime-1','brokerId':'binance','capitalCurrency':'USDT','deploymentId':selection['deployment_id'],'profileId':selection['profile_id']},'manifestInputsHash':'fixture'}
def no_start(*args): raise AssertionError('preparation must not start')
with tempfile.TemporaryDirectory() as d:
 service=m.RuntimeBatchService(pathlib.Path(d),resolve=resolve,start=no_start,observe=lambda:{'runtimes':{}})
 print(json.dumps(service.prepare({'selections':[{'profile_id':'crypto','mode':'MONITOR','deployment_id':f'deployment-{i}','strategy_id':'strategy-1','portfolio_id':'portfolio-1'} for i in range(1,int(sys.argv[3])+1)]})))`;
  const result=spawnSync(process.env.PYTHON || 'python',['-c',code,path.join(root,'live_trader/runtime_batch.py'),blocked?'blocked':'ready',String(count)],{encoding:'utf8',windowsHide:true});
  assert.equal(result.status,0,result.stderr);return JSON.parse(result.stdout);
}
const text=node=>node==null?'':typeof node!=='object'?String(node):(node.children||[]).map(text).join('');
const all=node=>node&&typeof node==='object'?[node,...(node.children||[]).flatMap(all)]:[];
function harness(prepare,read,{storage=new Map(),onStart,visible=true,renderSelection,options}={}) {
  globalThis.window={localStorage:{
    getItem:key=>storage.get(key) ?? null,
    setItem:(key,value)=>storage.set(key,value),
    removeItem:key=>storage.delete(key),
  }};
  const cells=[];let index=0;
  const hooks={createElement:(type,props,...children)=>typeof type==='function'
    ?type({...props,children:children.flat(Infinity)})
    :({type,props:props||{},children:children.flat(Infinity)}),
    useState(initial){const i=index++;if(!(i in cells))cells[i]=typeof initial==='function'?initial():initial;return[cells[i],v=>{cells[i]=typeof v==='function'?v(cells[i]):v;}];},
    useRef(initial){const i=index++;return cells[i]??=( {current:initial});},useEffect(){index++;},useId(){return `fixture-${index++}`;}};
  const compiled=transformSync(fs.readFileSync(path.join(root,'src/RuntimeBatchLauncher.jsx'),'utf8'),{loader:'jsx',format:'cjs',jsx:'transform'}).code;
  const loaded={exports:{}};let starts=0;
  Function('require','module','exports',compiled)(id=>{
    if(id==='react')return {...hooks,default:hooks,__esModule:true};
    if(id==='lucide-react')return new Proxy({},{get:(_,k)=>k});
    if(id==='./api.js')return {prepareRuntimeBatch:prepare,getRuntimeBatchStatus:read};
    if(id==='./runtimeBatchModel.js')return runtimeBatchModel;
    if(id==='./liveDashboardModel.js')return {routeName:v=>v};
    if(id==='../../../packages/design/operation-preview.js')return operationPreview;
    if(id.endsWith('.css'))return {};throw Error('Unexpected dependency '+id);
  },loaded,loaded.exports);
  const sample={id:'deployment-1',profileId:'crypto',context:{id:'deployment-1',name:'검사용 전략',strategyId:'strategy-1',portfolioId:'portfolio-1',brokerId:'binance',symbol:'BTCUSDT',timeframe:'1h'}};
  const render=()=>{index=0;return loaded.exports.default({options:options || [sample],visible,renderSelection,
    onStartMember:async(...args)=>{starts++;return onStart ? onStart(...args) : {};}});};
  const button=(tree,label)=>all(tree).find(n=>n.type==='button'&&text(n).includes(label));
  function choose(){const input=all(render()).find(n=>n.type==='input'&&n.props.type==='checkbox');input.props.onChange({target:{checked:true}});}
  return {render,button,choose,starts:()=>starts};
}

test('actual service all-blocked response never claims connection success or enables start',async()=>{
  const response=actualPrepare(true);assert.equal(response.ok,false);assert.equal(response.batch.members[0].status,'BLOCKED');
  const h=harness(async()=>response,async()=>response);h.choose();await h.button(h.render(),'구성 확인').props.onClick();
  const tree=h.render();assert.match(text(tree),/모든 경로가 차단되어 시작할 수 없습니다/);
  assert.doesNotMatch(text(tree),/구성 연결을 확인했습니다/);
  const start=h.button(tree,'함께 관찰');assert.equal(start.props.disabled,true);
  await start.props.onClick();assert.equal(h.starts(),0);
});
test('missing preparation batch is an error, not a retained ready result',async()=>{
  const h=harness(async()=>({ok:true}),async()=>({ok:true}));h.choose();await h.button(h.render(),'구성 확인').props.onClick();
  assert.match(text(h.render()),/같은 구성의 상태를 확인하지 못했습니다/);assert.equal(h.button(h.render(),'함께 관찰'),undefined);
});
test('missing or wrong-identity refresh locks old ready display until the same batch is observed',async()=>{
  const response=actualPrepare(false);let next={ok:true};
  const h=harness(async()=>response,async()=>next);h.choose();await h.button(h.render(),'구성 확인').props.onClick();
  assert.equal(h.button(h.render(),'함께 관찰').props.disabled,false);
  await h.button(h.render(),'실행 결과 조회').props.onClick();
  assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);assert.match(text(h.render()),/최근 실행 상태를 확인하지 못했습니다/);
  next={ok:true,batch:{...response.batch,batchId:'different-request'}};
  await h.button(h.render(),'실행 결과 조회').props.onClick();assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);
  next={ok:true,batch:{...response.batch,scopeHash:'b'.repeat(64)}};
  await h.button(h.render(),'실행 결과 조회').props.onClick();assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);
  next={ok:true,batch:{...response.batch,members:response.batch.members.map(member=>({...member,selection:{...member.selection,deployment_id:'wrong-id'}}))}};
  await h.button(h.render(),'실행 결과 조회').props.onClick();assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);
  next={ok:true,batch:response.batch};await h.button(h.render(),'실행 결과 조회').props.onClick();
  assert.equal(h.button(h.render(),'함께 관찰').props.disabled,false);assert.equal(h.starts(),0);
});
test('mixed batch and observed runtime facts are described independently',()=>{
  const batch=actualPrepare(false).batch;
  const mixed={...batch,members:[...batch.members,{memberId:'blocked',status:'BLOCKED'}]};
  assert.match(runtimeBatchReview(mixed).message,/1개/);assert.equal(runtimeBatchReview(mixed).canStart,true);
  assert.doesNotMatch(runtimeBatchReview(mixed).message,/선택한 2개 구성의 연결 정보를 확인했습니다/);
  assert.match(runtimeBatchReview({...mixed,members:[{memberId:'running',status:'RUNNING'},{memberId:'unknown',status:'UNKNOWN'}]}).message,/현재 1개 경로가 실행 중/);
});
test('a missing start outcome keeps the original once-only lock through a later PREPARED read',async()=>{
  const response=actualPrepare(false),h=harness(async()=>response,async()=>({ok:true,batch:response.batch}));
  h.choose();await h.button(h.render(),'구성 확인').props.onClick();await h.button(h.render(),'함께 관찰').props.onClick();
  assert.equal(h.starts(),1);assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);
  assert.equal(all(h.render()).filter(node=>node.props?.role==='alert').length,1,'one alert retains both failure and observation diagnostics');
  assert.equal(h.button(h.render(),'구성 확인').props.disabled,true);
  await h.button(h.render(),'실행 결과 조회').props.onClick();assert.equal(h.button(h.render(),'함께 관찰').props.disabled,true);assert.equal(h.starts(),1);
});
test('the operation roster can select while the dedicated batch panel is hidden',()=>{
  let selection;
  const h=harness(null,null,{visible:false,renderSelection:props=>{
    selection=props;return {type:'div',props:{id:'external-selection'},children:[]};
  }});
  const panel=h.render();
  assert.equal(all(panel).find(node=>node.props.id==='live-operation-batch').props.hidden,true);
  assert.ok(all(panel).find(node=>node.props.id==='external-selection'));
  assert.equal(all(panel).filter(node=>node.props?.type==='checkbox').length,0);
  assert.equal(selection.canSelect('deployment-1'),true);
  assert.equal(selection.canSelect('missing'),false);
  selection.toggle('deployment-1',true);
  h.render();assert.deepEqual(selection.ids,['deployment-1']);
  selection.toggle('deployment-1',false);
  h.render();assert.deepEqual(selection.ids,[]);
});

test('dispatch recovery is saved before submission, restored on reload, and queried by the original ID only',async()=>{
  const response=actualPrepare(false),storage=new Map(),lookups=[];
  response.batch.privateData={token:'private-batch'};
  response.batch.members[0].runtimeObservation={lastError:'private observation'};
  let dispatch;
  const h=harness(async()=>response,null,{storage,onStart:(profile,mode,context,reference)=>{
    dispatch={profile,mode,context,reference};
    const record=JSON.parse([...storage.values()][0]);
    assert.equal(record.batch.batchId,reference.batchId);
    assert.equal(record.batch.scopeHash,reference.scopeHash);
    assert.equal(record.pendingMemberId,reference.memberId);
    assert.equal(record.mode,'MONITOR');
    assert.deepEqual(record.batch.members[0].selection.deployment_id,context.id);
    assert.doesNotMatch([...storage.values()][0],/private|account|runtimeObservation/i);
    return new Promise(()=>{});
  }});
  h.choose();await h.button(h.render(),'구성 확인').props.onClick();
  void h.button(h.render(),'함께 관찰').props.onClick();
  assert.equal(h.starts(),1);
  assert.equal(dispatch.reference.batchId,response.batch.batchId);

  let observed=response;
  const reloaded=harness(null,async id=>{lookups.push(id);return observed;},{storage});
  assert.equal(lookups.length,0);
  assert.match(text(reloaded.render()),/이전 시작 요청이 저장되어 있습니다/);
  assert.equal(reloaded.button(reloaded.render(),'함께 관찰').props.disabled,true);
  await reloaded.button(reloaded.render(),'실행 결과 조회').props.onClick();
  assert.deepEqual(lookups,[response.batch.batchId]);
  assert.match(text(reloaded.render()),/새 구성 준비와 재시작이 잠겨/);
  assert.equal(JSON.parse([...storage.values()][0]).pendingMemberId,'member-1');
  observed={ok:true,batch:{...response.batch,status:'RUNNING',
    members:response.batch.members.map(member=>({...member,status:'RUNNING',attempted:true}))}};
  await reloaded.button(reloaded.render(),'실행 결과 조회').props.onClick();
  assert.deepEqual(lookups,[response.batch.batchId,response.batch.batchId]);
  assert.match(text(reloaded.render()),/현재 1개 경로가 실행 중/);
  assert.equal(JSON.parse([...storage.values()][0]).pendingMemberId,null);
  assert.equal(reloaded.button(reloaded.render(),'함께 관찰').props.disabled,true);
  assert.equal(reloaded.starts(),0);
});

test('a persistent storage write failure prevents any dispatch',async()=>{
  const response=actualPrepare(false);
  const storage=new Map();
  storage.set=()=>{throw Error('storage unavailable');};
  const h=harness(async()=>response,async()=>{throw Error('unexpected status request');},{storage});
  h.choose();await h.button(h.render(),'구성 확인').props.onClick();
  await h.button(h.render(),'함께 관찰').props.onClick();
  assert.equal(h.starts(),0);
  assert.match(text(h.render()),/시작 요청을 보내지 않았습니다/);
});

test('exact server expiry or rejection unlocks fresh preparation without resubmitting the old member',async()=>{
  const {batch}=actualPrepare(false);
  for (const terminal of ['EXPIRED','BLOCKED']) {
    const storage=new Map();
    const read=async id=>{
      assert.equal(id,batch.batchId);
      return {ok:true,batch:{...batch,status:terminal,
        members:batch.members.map(member=>({...member,status:terminal,attempted:false}))}};
    };
    harness(null,read,{storage});
    runtimeBatchModel.saveRuntimeBatchRecovery(batch,'MONITOR','member-1');
    const reloaded=harness(null,read,{storage});
    assert.equal(reloaded.button(reloaded.render(),'구성 확인').props.disabled,true);
    await reloaded.button(reloaded.render(),'실행 결과 조회').props.onClick();
    assert.equal(JSON.parse([...storage.values()][0]).pendingMemberId,null);
    assert.equal(reloaded.button(reloaded.render(),'구성 확인').props.disabled,false);
    assert.equal(reloaded.button(reloaded.render(),'함께 관찰').props.disabled,true);
    assert.equal(reloaded.starts(),0);
  }
});

test('a partial UNKNOWN sequence stops before later members and retains the same batch for observation',async()=>{
  const response=actualPrepare(false,3),storage=new Map(),starts=[];
  const options=response.batch.members.map(({selection})=>({
    id:selection.deployment_id,profileId:selection.profile_id,
    context:{id:selection.deployment_id,strategyId:selection.strategy_id,portfolioId:selection.portfolio_id},
  }));
  const [first,second,third]=response.batch.members;
  const running={...first,status:'RUNNING',attempted:true};
  const unknown={...second,status:'UNKNOWN',attempted:true};
  const firstOutcome={...response.batch,status:'PARTIAL',members:[running,second,third]};
  const partialOutcome={...response.batch,status:'PARTIAL',members:[running,unknown,third]};
  const h=harness(async()=>response,async id=>{
    assert.equal(id,response.batch.batchId);
    return {ok:true,batch:partialOutcome};
  },{options,storage,onStart:(_profile,_mode,_context,reference)=>{
    assert.equal(reference.batchId,response.batch.batchId);
    assert.equal(reference.scopeHash,response.batch.scopeHash);
    assert.equal(JSON.parse([...storage.values()][0]).pendingMemberId,reference.memberId);
    starts.push(reference.memberId);
    return reference.memberId===first.memberId
      ? {ok:true,batch:firstOutcome}
      : {ok:false,outcomeUnknown:true,batch:partialOutcome};
  }});
  for (let index=0;index<options.length;index++) {
    const checkboxes=all(h.render()).filter(node=>node.type==='input'&&node.props.type==='checkbox');
    checkboxes[index].props.onChange({target:{checked:true}});
  }
  await h.button(h.render(),'구성 확인').props.onClick();
  await h.button(h.render(),'함께 관찰').props.onClick();
  assert.deepEqual(starts,[first.memberId,second.memberId]);
  const record=JSON.parse([...storage.values()][0]);
  assert.equal(record.pendingMemberId,second.memberId);
  assert.deepEqual(record.batch.members.map(member=>member.status),['RUNNING','UNKNOWN','PREPARED']);
  assert.match(text(h.render()),/새 구성 준비와 재시작이 잠겨/);
});
function loadTossPanel() {
  const code=transformSync(fs.readFileSync(path.join(root,'src/TossCashOperationPanel.jsx'),'utf8')+'\nexport {message};',{loader:'jsx',format:'cjs',jsx:'transform'}).code;
  const loaded={exports:{}};
  Function('require','module','exports',code)(id=>{
    if(id==='react')return {};if(id==='./api.js')return {request:()=>{throw Error('No real API');}};
    if(id==='./useProgressLogTail.js')return {useProgressLogTail:()=>{throw Error('No component effects in the presentation tests');}};
    if(id==='./useVisibleStatusPoll.js')return {useVisibleStatusPoll:()=>{throw Error('No component effects in the presentation tests');}};
    if(id==='./signalDiagnostics.js')return {signalDiagnostics};
    if(id==='../../../packages/design/operation-preview.js')return operationPreview;
    if(id.endsWith('.css'))return {};throw Error('Unexpected import '+id);
  },loaded,loaded.exports);
  return loaded.exports;
}
test('Toss diagnostics translate the actual prefixed basis error without changing unknown reasons',()=>{
  const loaded = loadTossPanel();
  assert.match(loaded.message('INDICATOR_PRICE_BASIS_REVALIDATION_REQUIRED: WARMUP_NOT_EXACT_NEUTRAL_PAIR'),/근거가 준비될 때까지 운용을 시작하지 않습니다/);
  assert.match(loaded.message('TOSS_EXIT_QUANTITY_CONTRACT_UNSUPPORTED'),/전체를 매도하는 방식만 지원/);
  assert.match(loaded.message('TOSS_ACCOUNT_SEQ_REQUIRED'), /설정·진단 → 연결·설정 → 토스증권에서/);
  assert.equal(loaded.message('UNKNOWN_ORIGINAL_ERROR'),'UNKNOWN_ORIGINAL_ERROR');
  assert.match(runtimeBatchReason('BATCH_MEMBER_SELECTION_BLOCKED'),/운용 설정을 확인/);
  assert.match(runtimeBatchReason('runtime-account-already-running-another-deployment'),/같은 계좌에서 다른 운용이 실행 중/);
  assert.equal(runtimeBatchReason('future-reason'), 'future-reason');
});

const tossMonitorFixture = () => ({
  ownerId: "owner-new", state: "RUNNING", running: true, startedAt: 1000, evaluations: 2, ordersSubmitted: 1,
  ledger: {
    fillCount: 0, unresolvedOrders: 1, positions: { a: "2" },
    scope: {
      scopes: [{ ownerId: "owner-new", broker: "toss", market: "CASH", symbol: "005930" }],
      specs: [
        { strategyInstanceId: "a", symbol: "005930", timeframe: "5m", parameters: { stockSessionProfile: { mode: "REGULAR" } } },
        { strategyInstanceId: "b", symbol: "005930", timeframe: "1h" },
        { strategyInstanceId: "foreign", symbol: "AAPL", timeframe: "5m" },
      ],
    },
  },
  activity: [
    { kind: "ORDER", at: 1079, detail: "005930 BUY 2" },
    { kind: "EVALUATION", at: 1080, detail: "005930 HOLD", calculation: {
      symbol: "005930", timeframe: "5m", signal: "HOLD", reason: "이동평균 교차 없음",
      metadata: {currentShort: 128400, currentLong: 129500, secret: "fixture"},
    } },
    { kind: "EVALUATION", at: 1100, detail: "005930 SELL" },
    { kind: "EVALUATION", at: 1084, detail: "AAPL BUY" },
    { kind: "EVALUATION", at: 999, detail: "005930 BUY" },
  ],
});

test('Toss monitor binds positions to this owner and keeps same-symbol strategies distinct',()=>{
  const {projectTossCashMonitor} = loadTossPanel();
  const snapshot = tossMonitorFixture();
  const view = projectTossCashMonitor(snapshot, 1090);
  assert.deepEqual(view.instruments.map(row=>[row.symbol,row.timeframe,row.position]),[
    ["005930","5m","2"],["005930","1h",null],
  ]);
  assert.equal(view.instruments[0].session, "정규장");
  assert.equal(view.unresolved, 1); assert.equal(view.filled, 0);
  assert.deepEqual(view.latestDecision, {symbol:"005930",side:"HOLD",at:1080});
  assert.deepEqual(view.latestOrder, {symbol:"005930",side:"BUY",at:1079});
  assert.deepEqual(view.calculations.map(row=>[row.symbol,row.timeframe,row.values.map(field=>field.value)]),[
    ["005930","5m",[128400,129500]],
  ]);
  assert.equal(projectTossCashMonitor({...snapshot,state:"CLOSING"},1090).latestDecision,null);
  assert.equal(projectTossCashMonitor(snapshot,1090).returnPercent,undefined);
});

test('Toss monitor rejects a carried prior ledger and does not invent missing counts',()=>{
  const {projectTossCashMonitor} = loadTossPanel();
  const snapshot = tossMonitorFixture();
  const view = projectTossCashMonitor({...snapshot,ownerId:"another"},1090);
  assert.deepEqual(view.instruments,[]); assert.equal(view.evaluations,null);
  assert.equal(view.filled,null); assert.equal(view.latestDecision,null); assert.equal(view.latestOrder,null);
  assert.deepEqual(view.calculations,[]);
  assert.equal(projectTossCashMonitor({...snapshot,ordersSubmitted:"0"},1090).acknowledged,null);
  assert.equal(projectTossCashMonitor({...snapshot,ledger:{...snapshot.ledger,unresolvedOrders:0}},1090).instruments[1].position,"0");
});
