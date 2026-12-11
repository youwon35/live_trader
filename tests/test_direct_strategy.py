"""Offline canonical catalog -> account binding -> normal runtime contract tests."""
from __future__ import annotations
import ast
from copy import deepcopy
import hashlib
import importlib
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

STAGE = Path(__file__).resolve().parents[1]
SYSTEM = Path('D:/github/PROGRAM/trading-system')
runtime_package = STAGE.parents[1] / 'packages/trading_runtime' if STAGE.parent.name == 'apps' else SYSTEM / 'packages/trading_runtime'
sys.path.insert(0, str(runtime_package if runtime_package.exists() else SYSTEM / 'packages/trading_runtime'))
import trading_runtime
trading_runtime.__path__.insert(0, str(STAGE.parent / 'shared/trading_runtime'))
# Package __init__ can eagerly import the old loader before the staging overlay.
if (STAGE.parent/'shared/trading_runtime/portfolio_runtime.py').is_file():
    sys.modules.pop('trading_runtime.portfolio_runtime',None)
PACKAGE = '_direct_live_offline'
package = types.ModuleType(PACKAGE)
package.__path__ = [str(STAGE / 'live_trader')]
sys.modules[PACKAGE] = package
service = importlib.import_module(PACKAGE + '.direct_strategy')
contracts = importlib.import_module(PACKAGE + '.contracts')
from trading_runtime.artifact_governance import (DeploymentStore, artifact_reference, stable_sha256,
    seal_strategy_artifact, seal_strategy_instance, seal_portfolio_artifact, assert_verified_strategy_instance)
from trading_runtime.strategy_runtime_eligibility import build_backtester_qualification, runtime_instance_payload
from trading_runtime.portfolio_final_execution import EXECUTION_INPUTS_SCHEMA, _execution_instance_id
from trading_runtime.portfolio_runtime import load_portfolio_runtime
from test_native_spot_quantity import sizing

SETTINGS = {'BINANCE_API_KEY':'offline-public-id', 'BINANCE_API_SECRET':'offline-secret'}

def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding='utf-8')

def final_lock(scope, manifest):
    component = 'portfolioManifest' if scope == 'portfolio' else 'finalChampionManifest'
    manifest_sha = hashlib.sha256(json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    envelope = {'schemaVersion': 'backtester-server-sealed-manifest-v1', 'scope': scope, 'components': {component: manifest}}
    envelope_sha = hashlib.sha256(json.dumps(envelope, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return {'id': 'offline-lock', 'scope': scope, 'openedNow': True, 'serverManifestSha256': envelope_sha,
        'serverManifestDigestSchema': 'backtester-server-sealed-manifest-v1',
        'serverManifestComponentSha256': {component: manifest_sha}}

def qualify(source, *, portfolio=False, final='pass', policy_version='backtester-promotion-policy-v1'):
    source = {key: value for key, value in source.items() if key not in {'artifactLock', 'backtesterQualification'}}
    policy = {'schemaVersion': policy_version, 'validationProfile': 'standard'}
    policy['policyHash'] = stable_sha256(policy)
    metrics = {'totalReturn': 0.11}
    report = {'status': final, 'promotionPolicy': policy, 'promotionPolicyHash': policy['policyHash'],
        'computeEngine': 'python-server', 'computeEngineVersion': 'python-server-0.3.0',
        'metrics': metrics, 'gates': [{'status': final}]}
    source.update(promotionPolicy=policy, promotionPolicyHash=policy['policyHash'], metrics=metrics, finalTest=report)
    if portfolio:
        manifest = {**source.get('portfolioFinalManifest', {}), 'schemaVersion': 'backtester-portfolio-final-manifest-v1',
                    'promotionPolicy': policy, 'promotionPolicyHash': policy['policyHash']}
        for key in ('rebalance', 'baseCurrency', 'cashPolicy', 'calendarPolicy', 'optimization', 'strategyAssignments', 'strategyInstanceTemplates'):
            if key in source.get('portfolio', {}):
                manifest[key] = source['portfolio'][key]
        if 'weights' in source.get('portfolio', {}):
            manifest['targetWeights'] = source['portfolio']['weights']
        report['schemaVersion'] = 'portfolio-final-test-v2'
        source.update(portfolioFinalTest=report, portfolioFinalManifest=manifest, portfolioFinalLock=final_lock('portfolio', manifest))
    else:
        snapshot = {'contentSha256': 'c' * 64, 'versionId': 'offline-version'}
        source['dataArtifact'] = {**(source.get('dataArtifact') or {}), 'datasetSnapshot': snapshot}
        settings = source.get('settings', source['parameters'])
        manifest = {'schemaVersion': 'backtester-final-champion-manifest-v1',
            'champion': {'parameters': settings}, 'datasetSnapshot': snapshot}
        report.update(kind='final-test', strategyId=source['strategyId'], settings=settings, holdoutState='OPENED',
            championManifest=manifest, holdoutLock=final_lock('strategy', manifest),
            dataset={'symbol': source['symbol'], 'interval': source['timeframe'], 'dataArtifact': source['dataArtifact']})
    if final == 'pass' and policy_version == 'backtester-promotion-policy-v1' and (not portfolio or manifest.get('executionInputs')):
        source['backtesterQualification'] = build_backtester_qualification(source, portfolio=portfolio)
    return (seal_portfolio_artifact if portfolio else seal_strategy_artifact)(source)

def fixture(root, *, portfolio=False, mode='real', plugin='moving_average_cross', stage='backtested', final='pass',
            policy_version='backtester-promotion-policy-v1'):
    source = qualify({'id':'source-one','schemaVersion':'strategy-artifact-v1',
        'artifactType':'strategy','name':'Direct offline fixture','plugin':plugin,'symbol':'BTCUSDT',
        'strategyId':plugin,
        'asset':'CRYPTO','timeframe':'1m','parameters':{'shortMa':3,'longMa':5},
        'lifecycle_status':stage, 'data_mode':mode,
        'permissions':{'paper_trader_verified':False}}, final=final, policy_version=policy_version)
    reference = artifact_reference(source)
    write(root / 'source.json', source)
    result = None
    if portfolio:
        instance = seal_strategy_instance({**runtime_instance_payload(source, reference['artifactHash'], 'template-one'),
            'symbol':'BTCUSDT','timeframe':'1m','marketDataProvider':'binance','brokerId':'binance'})
        embedded = {**instance, 'instanceId':'member-one', 'templateInstanceId':'template-one',
            'sourceInstanceHash':assert_verified_strategy_instance(instance)}
        result = qualify({'id':'portfolio-one','schemaVersion':'portfolio-artifact-v1',
            'artifactType':'portfolio','lifecycle_status':'backtested','strategyInstances':[embedded]}, portfolio=True)
        write(root / 'strategy-instances/one.json', instance)
        write(root / 'portfolios/one.json', result)
    return source, result


def executable_portfolio_fixture(root, source):
    assets, snapshots, templates, members = [], [], [], []
    assignments, weights, quantity_hashes = {}, {}, {}
    for asset in ('BTC', 'ETH'):
        symbol = f'{asset}USDT'
        execution_sizing = sizing(symbol=symbol, baseCurrency=asset)
        original = qualify({
            **source, 'id': f'portfolio-source-{asset}', 'symbol': symbol, 'executionSizing': execution_sizing,
            'parameters': {**source['parameters'], 'executionTiming': 'next-open', 'executionSizing': execution_sizing},
        })
        write(root / f'{asset}.json', original)
        template_id = f'si-{asset}'
        template = seal_strategy_instance({
            **runtime_instance_payload(original, artifact_reference(original)['artifactHash'], template_id),
            'symbol': symbol, 'timeframe': '1m', 'brokerId': 'binance', 'marketDataProvider': 'binance',
        })
        write(root / 'strategy-instances' / f'{asset}.json', template)
        templates.append(template)
        asset_input = {'assetId': asset, 'snapshotId': asset, 'symbol': symbol, 'timeframe': '1m',
                       'currency': 'USDT', 'brokerId': 'binance', 'marketDataProvider': 'binance'}
        assets.append(asset_input)
        snapshots.append({'datasetId': asset, 'symbol': symbol, 'timeframe': '1m'})
        member_id = _execution_instance_id(asset, asset_input, template_id, original['id'])
        quantity_hashes[member_id] = execution_sizing['quantityContract']['contractHash']
        members.append({**template, 'instanceId': member_id, 'templateInstanceId': template_id,
                        'strategyId': original['id'], 'sourceInstanceHash': assert_verified_strategy_instance(template),
                        'sourceQuantityContractHash': quantity_hashes[member_id], 'currency': 'USDT',
                        'positionSizeFraction': 1, 'data': {'datasetId': asset},
                        'allocation': {'normalizedWeight': 0.5}})
        assignments[asset], weights[asset] = [template_id], 50

    portfolio = qualify({
        'id': 'portfolio-one', 'schemaVersion': 'portfolio-artifact-v1', 'artifactType': 'portfolio',
        'lifecycle_status': 'backtested', 'strategyInstances': members,
        'portfolio': {'strategyMode': 'multi', 'resultBaseCurrency': 'USDT', 'baseCurrency': 'USDT',
                      'assetIds': list(weights),
                      'rebalance': 'daily', 'strategyAssignments': assignments, 'weights': weights,
                      'strategyInstanceTemplates': templates},
        'portfolioFinalManifest': {
            'executionInputs': {'schemaVersion': EXECUTION_INPUTS_SCHEMA, 'strategyMode': 'multi', 'assets': assets},
            'assetSnapshots': snapshots, 'executionProfile': {'executionTiming': 'next-open', 'fee': 0, 'slippage': 0},
        },
        'executionPolicy': {
            'model': 'target-weight-diff-orders', 'orderTiming': 'next-open', 'feePercent': 0, 'slippagePercent': 0,
            'orderGuard': 'pre-trade-risk-check-required',
            'sharedCash': {'schemaVersion': 'shared-cash-rebalance-v1', 'schedule': 'daily', 'orderTiming': 'next-open',
                           'strategyMode': 'multi', 'baseCurrency': 'USDT', 'timeframe': '1m', 'targetVolatility': 0,
                           'minimumCashWeight': 0, 'weights': {key: 0.5 for key in quantity_hashes},
                           'positionFractions': {key: 1 for key in quantity_hashes},
                           'quantityContractHashes': quantity_hashes, 'quantityModel': 'native-spot-quantity-v1'},
        },
    }, portfolio=True)
    write(root / 'portfolios/one.json', portfolio)
    return json.loads((root / 'BTC.json').read_text(encoding='utf-8'))


class DirectStrategyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=STAGE)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source, _ = fixture(self.root)
        self.network = patch.object(socket, 'socket', side_effect=AssertionError('Network forbidden'))
        self.network.start()
        self.addCleanup(self.network.stop)

    def catalog(self): return service.list_candidates(roots=[self.root],settings=SETTINGS)
    def request(self, kind='strategy:'):
        catalog = self.catalog()
        row = next(row for row in catalog['candidates'] if row['candidateId'].startswith(kind))
        return {key:row[key] for key in ('rootKey','candidateId','identityHash','registryHash')} | {
            'accountProfileId':catalog['accounts'][0]['profileId'], 'capitalPercent':10}
    def register(self, kind='strategy:'):
        return service.register(self.request(kind),roots=[self.root],settings=SETTINGS)

    def test_official_pass_can_register_without_paper_source_mutation_or_execution(self):
        original = (self.root/'source.json').read_bytes()
        result = self.register()
        self.assertEqual(result['mode'],'MONITOR')
        self.assertIs(result['authorizationGranted'],False)
        self.assertEqual(result['ordersSubmitted'],0)
        deployment = DeploymentStore(self.root).get(result['deploymentId'])
        self.assertEqual(deployment['lifecycle'],'backtested')
        self.assertIs(deployment['permissions']['paper_trader_verified'],False)
        self.assertNotIn('paperEvidenceId', deployment['permissions'])
        self.assertEqual((self.root/'source.json').read_bytes(),original)
        self.assertTrue(service.assess(self.root,self.source,deployment,settings=SETTINGS)['ready'])

    def test_failure_unknown_policy_and_unverified_pass_cannot_register(self):
        for options, reason in (
            ({'final': 'fail'}, 'Final PASS'),
            ({'policy_version': 'unsupported-policy-v9'}, '검증 정책 버전'),
            ({}, '연결하는 증거'),
        ):
            with self.subTest(options=options):
                source, _ = fixture(self.root, **options)
                if not options:
                    source.pop('backtesterQualification')
                    write(self.root/'source.json', seal_strategy_artifact(source))
                catalog = self.catalog()
                self.assertEqual([], catalog['candidates'])
                self.assertIn(reason, catalog['unavailable'][0]['reason'])
                row = service._catalog(self.root)[0]
                request = {**{key: catalog['unavailable'][0][key] for key in ('rootKey', 'candidateId')},
                    'identityHash': row['identityHash'], 'registryHash': stable_sha256(service.files._registry(self.root)),
                    'accountProfileId': catalog['accounts'][0]['profileId'], 'capitalPercent': 10}
                with self.assertRaisesRegex(ValueError, reason):
                    service.register(request, roots=[self.root], settings=SETTINGS)
        self.assertEqual([], DeploymentStore(self.root).list())

    def test_resealed_parameter_and_portfolio_config_cannot_reuse_a_pass(self):
        source, portfolio = fixture(self.root, portfolio=True)
        altered = seal_strategy_artifact({**source, 'parameters': {'shortMa': 3, 'longMa': 100}})
        write(self.root/'source.json', altered)
        self.assertIn('파라미터', self.catalog()['unavailable'][0]['reason'])
        write(self.root/'source.json', source)
        write(self.root/'portfolios/one.json', seal_portfolio_artifact({**portfolio, 'portfolio': {'weights': {'BTCUSDT': 99}}}))
        self.assertNotIn('portfolio:portfolio-one', [row['candidateId'] for row in self.catalog()['candidates']])
        self.assertIn('동결한 입력', self.catalog()['unavailable'][0]['reason'])

    def test_shared_cash_portfolio_is_explicitly_blocked_before_registration(self):
        _, portfolio = fixture(self.root, portfolio=True)
        source = qualify({**portfolio, 'portfolio': {'strategyMode': 'multi', 'rebalance': 'daily'},
            'executionPolicy': {'model': 'target-weight-diff-orders'}}, portfolio=True)
        write(self.root/'portfolios/one.json', source)
        catalog = self.catalog()
        self.assertEqual(['strategy:source-one'], [row['candidateId'] for row in catalog['candidates']])
        self.assertIn('공유 현금', catalog['unavailable'][0]['reason'])

    def test_historical_portfolio_remains_readable_and_cannot_be_newly_registered(self):
        fixture(self.root, portfolio=True)
        catalog = self.catalog()
        self.assertEqual(['strategy:source-one'], [row['candidateId'] for row in catalog['candidates']])
        self.assertIn('동결 입력', catalog['unavailable'][0]['reason'])
        self.assertEqual('BTCUSDT', load_portfolio_runtime(self.root, 'portfolio-one').specs[0].symbol)
        self.assertEqual([], DeploymentStore(self.root).list())

    def test_mixed_broker_portfolio_is_visible_without_enabling_registration(self):
        source, portfolio = fixture(self.root, portfolio=True)
        equity = qualify({**source, 'id': 'stock-source', 'name': '삼성전자 저장 전략',
            'asset': 'STOCK', 'symbol': '005930', 'brokerId': 'kis', 'marketDataProvider': 'kis'})
        template = seal_strategy_instance(runtime_instance_payload(
            equity, artifact_reference(equity)['artifactHash'], 'stock-template',
        ))
        member = {**template, 'instanceId': 'stock-member', 'templateInstanceId': 'stock-template',
            'sourceInstanceHash': assert_verified_strategy_instance(template)}
        mixed = seal_portfolio_artifact({**portfolio, 'name': '비트코인·삼성전자',
            'strategyInstances': [*portfolio['strategyInstances'], member]})
        write(self.root/'stock.json', equity)
        write(self.root/'strategy-instances/stock.json', template)
        write(self.root/'portfolios/one.json', mixed)
        self.assertEqual({spec.broker_id for spec in load_portfolio_runtime(self.root, 'portfolio-one').specs}, {'binance', 'kis'})

        def assert_review(catalog):
            self.assertNotIn('portfolio:portfolio-one', [row['candidateId'] for row in catalog['candidates']])
            row = next(row for row in catalog['unavailable'] if row['candidateId'] == 'portfolio:portfolio-one')
            self.assertEqual(row['name'], '비트코인·삼성전자')
            self.assertIn('여러 거래소·증권사', row['reason'])
            self.assertNotIn('identityHash', row)

        assert_review(self.catalog())
        with patch.object(service, 'load_portfolio_runtime', side_effect=ValueError('지원하지 않는 공유 현금 계약')):
            assert_review(self.catalog())
        with self.assertRaises(ValueError):
            service.register({**self.request(), 'candidateId': 'portfolio:portfolio-one'}, roots=[self.root], settings=SETTINGS)
        self.assertEqual([], DeploymentStore(self.root).list())

    def test_unsupported_plugin_and_unverified_source_have_visible_reasons(self):
        fixture(self.root, plugin='missing_plugin')
        catalog = self.catalog()
        self.assertEqual([], catalog['candidates'])
        self.assertEqual('strategy:source-one', catalog['unavailable'][0]['candidateId'])
        self.assertIn('지원하지 않는 실시간 전략 플러그인', catalog['unavailable'][0]['reason'])
        value = json.loads((self.root/'source.json').read_text(encoding='utf-8'))
        write(self.root/'copy.json', value)
        catalog = self.catalog()
        self.assertEqual([], catalog['candidates'])
        self.assertIn('중복', catalog['unavailable'][0]['reason'])

    def test_same_bar_breakout_is_absent_from_live_catalog_and_rejects_old_standalone(self):
        source, _ = fixture(self.root, plugin="breakout")
        with self.assertRaisesRegex(ValueError, "같은 봉 진입·청산"):
            service.source_eligibility(source)
        self.assertEqual(self.catalog()["candidates"], [])

        tree = ast.parse((STAGE / "live_trader/continuous_live.py").read_text(encoding="utf-8-sig"))
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "LiveContinuousController")
        method = next(node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name == "_standalone_spec")
        method.decorator_list = []
        namespace = {"Any": object, "RuntimeStrategySpec": object}
        exec(compile(ast.Module(body=[method], type_ignores=[]), "<actual standalone spec>", "exec"), namespace)
        with self.assertRaisesRegex(ValueError, "같은 봉 진입·청산"):
            namespace["_standalone_spec"](source)

    def test_source_mode_lifecycle_tamper_and_unimplemented_plugin_rejected(self):
        for options in ({'mode':'sample'},{'mode':'unknown'},{'stage':'retired'},{'plugin':'missing_plugin'}):
            with self.subTest(options=options):
                fixture(self.root,**options)
                self.assertEqual(self.catalog()['candidates'],[])
        fixture(self.root)
        changed=json.loads((self.root/'source.json').read_text());changed['parameters']['longMa']=100
        write(self.root/'source.json',changed)
        self.assertEqual(self.catalog()['candidates'],[])

    def test_request_cas_and_changed_account_and_source_fail_closed(self):
        request=self.request()
        result=self.register()
        with self.assertRaises(ValueError):service.register(request,roots=[self.root],settings=SETTINGS)
        deployment=DeploymentStore(self.root).get(result['deploymentId'])
        self.assertFalse(service.assess(self.root,self.source,deployment,settings={**SETTINGS,'BINANCE_API_SECRET':'changed'})['ready'])
        other=deepcopy(self.source);other['parameters']['longMa']=7;other=seal_strategy_artifact(other)
        write(self.root/'source.json',other)
        self.assertFalse(service.assess(self.root,self.source,deployment,settings=SETTINGS)['ready'])

    def test_invalid_capital_and_unknown_request_fields_do_not_register(self):
        request=self.request()
        for value in (True,0,-1,101,float('nan'),float('inf'),'10'):
            with self.subTest(value=value),self.assertRaises(ValueError):
                service.register({**request,'capitalPercent':value},roots=[self.root],settings=SETTINGS)
        with self.assertRaises(ValueError): service.register({**request,'start':True},roots=[self.root],settings=SETTINGS)
        self.assertEqual(DeploymentStore(self.root).list(),[])

    def test_portfolio_runtime_spec_exactly_matches_direct_binding(self):
        self.source = executable_portfolio_fixture(self.root, self.source)
        result=self.register('portfolio:')
        deployment=DeploymentStore(self.root).get(result['deploymentId'])
        direct=service.assess(self.root,self.source,deployment,settings=SETTINGS)
        self.assertTrue(direct['ready'],direct)
        row={'direct_execution':direct,'lifecycle_status':'backtested'}
        spec=load_portfolio_runtime(self.root,'portfolio-one').specs[0]
        self.assertEqual(direct["memberTargetWeights"][spec.strategy_instance_id], spec.target_weight)
        self.assertNotIn("memberTargetWeights", direct["binding"])
        self.assertTrue(service.binding_covers_spec(row,spec))
        from dataclasses import replace
        self.assertFalse(service.binding_covers_spec(row,replace(spec,symbol='ETHUSDT')))
        pid,pref,members=service.manifest_members(row)
        metadata={'directBindings':[direct['binding']],'directBindingsHash':stable_sha256([direct['binding']]),
            'strategyMembers':members,'deploymentBinding':{**deployment,'directExecutionBindingHash':direct['binding']['bindingHash']}}
        self.assertTrue(service.validate_manifest(metadata))
        metadata['strategyMembers'][0]['timeframe']='5m'
        self.assertFalse(service.validate_manifest(metadata))

    def test_projection_requires_bound_final_pass_and_does_not_require_paper(self):
        result=self.register()
        deployment=DeploymentStore(self.root).get(result['deploymentId'])
        with patch.dict(os.environ,SETTINGS,clear=False):
            enriched=contracts.enrich_strategy_artifact_runtime(self.root,self.root/'source.json',self.source,deployment_rows=[deployment])
        self.assertTrue(enriched['_direct_execution']['ready'],enriched['_direct_execution'])
        self.assertFalse(enriched['_paper_live_qualification_required'])
        projected=contracts.normalize_strategy_artifact(enriched)
        self.assertFalse(projected['paper_trader_verified'])
        self.assertTrue(projected['backtester_verified'])
        self.assertTrue(projected['permissions']['live_allowed'],projected['permissions'])

    def test_settings_only_futures_route_is_not_relabelled_as_spot(self):
        source=deepcopy(self.source)
        source['settings']=source.pop('parameters')
        source.update(symbol='SOLUSDT',timeframe='1h',marketDataProvider='binance-futures',
            brokerId='binance-futures',marketType='futures',dataArtifact={'provider':'binance'})
        source=seal_strategy_artifact(source)
        self.assertEqual(service._broker(source,'SOLUSDT'),'binance-futures')
        instance=seal_strategy_instance(runtime_instance_payload(source,artifact_reference(source)['artifactHash'],'futures-template'))
        embedded={**instance,'instanceId':'futures-member','templateInstanceId':'futures-template',
            'sourceInstanceHash':assert_verified_strategy_instance(instance)}
        portfolio=seal_portfolio_artifact({'id':'futures-portfolio','lifecycle_status':'backtested',
            'strategyInstances':[embedded]})
        write(self.root/'source.json',source);write(self.root/'strategy-instances/future.json',instance)
        write(self.root/'portfolios/future.json',portfolio)
        spec=load_portfolio_runtime(self.root,'futures-portfolio').specs[0]
        self.assertEqual((spec.provider,spec.broker_id),('binance-futures','binance-futures'))
        candidates=service._catalog(self.root)
        self.assertEqual(len(candidates),2)
        self.assertTrue(all(row['members'][0]['brokerId']=='binance-futures' for row in candidates))
        self.assertEqual(spec.parameters,source['settings'])
        self.assertEqual([], self.catalog()['candidates'])
        self.assertTrue(all('Binance USD-M 선물' in row['reason'] for row in self.catalog()['unavailable']))

    def test_actual_normal_deployment_manifest_and_standalone_spec_bind(self):
        self.source=qualify({**self.source,"settings":{**self.source["parameters"],"fee":0.1,"interval":"1h"}})
        write(self.root/"source.json",self.source)
        result=self.register();deployment=DeploymentStore(self.root).get(result['deploymentId'])
        with patch.dict(os.environ,SETTINGS,clear=False):
            row=contracts.normalize_strategy_artifact(contracts.enrich_strategy_artifact_runtime(self.root,self.root/'source.json',self.source,deployment_rows=[deployment]))
        tree=ast.parse((STAGE/'live_trader/state.py').read_text(encoding='utf-8-sig'))
        names={'_current_live_deployment_binding','_live_deployment_binding_is_executable','_operational_artifact_hash'}
        selected=[node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name in names]
        from trading_runtime.lifecycle import normalize_lifecycle_status
        namespace={'Any':object,'Path':Path,'DeploymentStore':DeploymentStore,'governance_sha256':stable_sha256,
            'normalize_lifecycle_status':normalize_lifecycle_status,'safe_float':lambda value,default=0:float(value or default),
            '_normalized_execution_permission_digest':lambda value:stable_sha256(value)}
        exec(compile(ast.Module(body=selected,type_ignores=[]),'<pure actual normal binding>','exec'),namespace)
        binding=namespace['_current_live_deployment_binding'](row,require_store=True)
        self.assertTrue(namespace['_live_deployment_binding_is_executable'](binding,mode='SMALL_LIVE'))
        pid,pref,members=service.manifest_members(row)
        metadata={'deploymentBinding':binding,'directBindings':[row['direct_execution']['binding']],
            'directBindingsHash':stable_sha256([row['direct_execution']['binding']]),'strategyMembers':members}
        self.assertTrue(service.validate_manifest(metadata),metadata)
        self.assertEqual(namespace['_operational_artifact_hash'](row),members[0]['artifactHash'])
        controller=ast.parse((STAGE/'live_trader/continuous_live.py').read_text(encoding='utf-8-sig'))
        cls=next(n for n in controller.body if isinstance(n,ast.ClassDef) and n.name=='LiveContinuousController')
        method=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name=='_standalone_spec')
        method.decorator_list=[]
        from trading_runtime.continuous_runtime import RuntimeStrategySpec
        from trading_runtime.portfolio_runtime import infer_market_route
        namespace.update(RuntimeStrategySpec=RuntimeStrategySpec,infer_market_route=infer_market_route,artifact_content_hash=lambda _: (_ for _ in ()).throw(AssertionError('DTO hash cannot replace canonical source')))
        exec(compile(ast.Module(body=[method],type_ignores=[]),'<actual standalone spec>','exec'),namespace)
        spec=namespace['_standalone_spec'](row)
        self.assertTrue(service.binding_covers_spec(row,spec))

    def test_actual_controller_direct_gate_keeps_identity_and_futures_guards(self):
        self.source = executable_portfolio_fixture(self.root, self.source)
        result=self.register('portfolio:'); deployment=DeploymentStore(self.root).get(result['deploymentId'])
        direct=service.assess(self.root,self.source,deployment,settings=SETTINGS)
        row={'direct_execution':direct,'deployment_id':result['deploymentId'],
             'lifecycle_status':'backtested','live_eligible':True,'live_small_eligible':True}
        spec=load_portfolio_runtime(self.root,'portfolio-one').specs[0]
        tree=ast.parse((STAGE/'live_trader/continuous_live.py').read_text(encoding='utf-8-sig'))
        cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='LiveContinuousController')
        cls.body=[n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name in {
            '_direct_binding_for_spec','_spec_mode_allowed','_paper_final_binding_blocker'}]
        namespace={'__package__':PACKAGE,'Any':object,
            'futures_execution_policy_from_artifact':lambda value:{'valid':False}}
        state=types.ModuleType(PACKAGE+'.state')
        state.portfolio_rows=lambda:[]
        state.strategy_rows=lambda _: [row]
        state.paper_live_qualification_gate_for_strategy=lambda _: (_ for _ in ()).throw(AssertionError('Direct must not load Paper'))
        with patch.dict(sys.modules,{PACKAGE+'.state':state}):
            exec(compile(ast.Module(body=[cls],type_ignores=[]),'<actual direct controller gates>','exec'),namespace)
            controller=namespace['LiveContinuousController']
            self.assertTrue(controller._spec_mode_allowed(spec,'SMALL_LIVE',result['deploymentId']))
            self.assertEqual(controller._paper_final_binding_blocker((spec,),result['deploymentId']),'')
            self.assertFalse(controller._spec_mode_allowed(spec,'SMALL_LIVE','wrong-deployment'))
            from dataclasses import replace
            self.assertFalse(controller._spec_mode_allowed(replace(spec,artifact={**spec.artifact,'market_type':'futures'}),'SMALL_LIVE',result['deploymentId']))
            state.strategy_rows=lambda _: [row,{**row,'deployment_id':'another'}]
            self.assertEqual(controller._direct_binding_for_spec(spec),{})
            self.assertTrue(controller._paper_final_binding_blocker((spec,)).startswith('direct-binding-ambiguous'))
            self.assertTrue(controller._spec_mode_allowed(spec,'SMALL_LIVE',result['deploymentId']))

if __name__=='__main__':unittest.main()
