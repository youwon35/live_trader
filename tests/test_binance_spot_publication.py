from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from dataclasses import replace
from tests.crypto_publication_fixture import write_crypto_publication
from live_trader.binance_spot_publication import (
    BinancePublicationError,
    load_binance_spot_publication_binding,
    verify_binance_spot_publication,
)


class BinanceSpotPublicationTest(unittest.TestCase):
    def setUp(self):
        self.proof = write_crypto_publication(Path(self.enterContext(tempfile.TemporaryDirectory())))

    def binding(self):
        return load_binance_spot_publication_binding(proof_path=self.proof, account_fingerprint="c" * 64)

    def test_backend_resolves_unique_active_btcusdt_pair_without_client_selection(self) -> None:
        loaded = self.binding()
        self.assertEqual("offline-binance-btc-moving-average", loaded.strategy_artifact_id)
        self.assertEqual("si-offline-binance-btc-moving-average", loaded.strategy_instance_id)
        self.assertEqual("c" * 64, loaded.account_fingerprint)

    def test_saved_btcusdt_pair_has_distinct_exact_identities(self) -> None:
        binding = self.binding()
        result = verify_binance_spot_publication(binding, proof_path=self.proof)
        self.assertTrue(result["complete"])
        self.assertNotEqual(
            result["strategyArtifactHash"], result["artifactFileSha256"]
        )
        self.assertNotEqual(
            result["strategyInstanceHash"], result["instanceFileSha256"]
        )
        self.assertEqual(binding.publication_proof_hash, result["publicationProofHash"])

    def test_declared_hash_cannot_be_substituted_for_file_sha(self) -> None:
        binding = self.binding()
        with self.assertRaisesRegex(BinancePublicationError, "FileSha256"):
            verify_binance_spot_publication(
                replace(binding, artifact_file_sha256=binding.strategy_artifact_hash),
                proof_path=self.proof,
            )

    def test_tampered_proof_content_is_rejected_before_path_trust(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            clone = json.loads(self.proof.read_text(encoding="utf-8"))
            clone["naturalSignalsOnly"] = False
            path = Path(temporary) / "tampered-proof.json"
            path.write_text(json.dumps(clone), encoding="utf-8")
            with self.assertRaises(BinancePublicationError):
                verify_binance_spot_publication(self.binding(), proof_path=path)


if __name__ == "__main__":
    unittest.main()
