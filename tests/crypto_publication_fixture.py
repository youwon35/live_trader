"""Write portable, offline-only BTC publication pairs for verification tests."""

from hashlib import sha256
import json
from pathlib import Path

from trading_runtime.artifact_governance import seal_strategy_artifact, seal_strategy_instance


def write_crypto_publication(root: Path):
    def write(path, value):
        payload = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        path.write_bytes(payload)
        return sha256(payload).hexdigest()

    proof = {
        "schemaVersion": "crypto-dual-5m-functional-publication-proof-v1",
        "status": "PASS",
        "canonicalSavedPayloadVerifier": "PASS",
        "localShadowPaperVerifier": "PASS",
        "boundedFunctionalPermitRequired": True,
        "continuousRuntime": True,
        "naturalSignalsOnly": True,
        "signalForcingUsed": False,
        "promotionEligible": False,
        "useAsPromotionEvidence": False,
        "generalLiveAllowed": False,
        "externalBrokerCalls": 0,
        "networkOrderCount": 0,
        "publications": [],
    }
    for provider, symbol, currency, route in (
        ("binance", "BTCUSDT", "USDT", "BINANCE_SPOT_CONTINUOUS"),
        ("upbit", "KRW-BTC", "KRW", "UPBIT_KRW_SPOT_CONTINUOUS"),
    ):
        group = f"crypto-{provider}"
        source_id = f"offline-{provider}-btc-moving-average"
        instance_id = f"si-{source_id}"
        exchange = f"{provider.upper()}_SPOT"
        parameters = {"shortMa": 3, "longMa": 10, "executionRoute": route, "exchange": exchange}
        artifact = seal_strategy_artifact({
            "id": source_id, "strategy_id": source_id, "artifact_schema_version": "strategy-artifact-v2",
            "asset": "CRYPTO", "assetGroup": group, "instrumentType": "SPOT",
            "symbol": symbol, "timeframe": "5m", "promotionEligible": False,
            "plugin": "moving_average_cross", "parameters": parameters,
        })
        source_hash = artifact["artifactLock"]["artifactHash"]
        instance = seal_strategy_instance({
            "instanceId": instance_id, "sourceStrategyId": source_id, "sourceArtifactHash": source_hash,
            "qualifiedSymbol": symbol, "qualifiedTimeframe": "5m",
            "asset": "CRYPTO", "assetGroup": group, "instrumentType": "SPOT",
            "marketDataProvider": provider, "realtimeMarketDataProvider": provider, "brokerId": provider,
            "marketGroup": "CRYPTO_SPOT", "executionRoute": route, "exchange": exchange,
            "settlementCurrency": currency, "continuousRuntime": True, "immutable": True,
            "pluginId": "moving_average_cross", "parameters": parameters,
            "qualification": {"naturalSignalsOnly": True, "promotionEligible": False,
                              "evidenceClass": "FUNCTIONAL_TEST_NON_PROMOTION"},
            "runtimeMarketDataContract": {"realtimeProvider": provider, "closedBarRequired": True,
                                          "openBoundaryAttestationRequired": f"{provider.upper()}_WEBSOCKET"},
        })
        artifact_path = root / f"{source_id}.json"
        instance_path = root / f"{instance_id}.json"
        proof["publications"].append({
            "provider": provider, "group": group, "symbol": symbol, "activeCatalogVisible": True,
            "strategyArtifactId": source_id, "strategyArtifactHash": source_hash,
            "strategyArtifactPath": str(artifact_path), "strategyArtifactFileSha256": write(artifact_path, artifact),
            "strategyInstanceId": instance_id, "strategyInstanceHash": instance["artifactHash"],
            "strategyInstancePath": str(instance_path), "strategyInstanceFileSha256": write(instance_path, instance),
        })

    proof["proofHash"] = sha256(json.dumps(proof, ensure_ascii=False, sort_keys=True,
                                           separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()
    path = root / "crypto-dual-5m-publication-proof-v1.json"
    write(path, proof)
    return path
