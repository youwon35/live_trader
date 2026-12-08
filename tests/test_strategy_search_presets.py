from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from live_trader import server


class StrategySearchPresetsTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / "strategy-search-presets.json"
        self.enterContext(patch.object(server, "STRATEGY_SEARCH_PRESETS_FILE", self.path))
        self.document = {
            "schemaVersion": "strategy-search-presets-v1",
            "updatedAt": "2026-12-08T00:00:00Z",
            "metadata": {"source": "fixture"},
            "presets": [
                {"id": "strategy-a", "name": "A", "entity": "strategy"},
                {"id": "portfolio-a", "name": "P", "context": {"entity": "portfolio"}},
                {"id": "strategy-b", "name": "B", "entity": "strategy"},
                {"id": "strategy-c", "name": "C", "entity": "strategy"},
            ],
        }
        self.path.write_text(json.dumps(self.document), encoding="utf-8")

    def test_remove_only_requested_strategy_ids_and_retry_is_idempotent(self) -> None:
        payload = {"removeIds": ["strategy-a", "strategy-c", "portfolio-a", "unknown"]}
        result = server.remove_strategy_search_presets(payload)
        self.assertEqual((result["removedCount"], result["missingCount"]), (2, 2))
        self.assertEqual([item["id"] for item in result["presets"]], ["portfolio-a", "strategy-b"])
        self.assertEqual(json.loads(self.path.read_text(encoding="utf-8"))["metadata"], self.document["metadata"])

        saved = self.path.read_bytes()
        repeated = server.remove_strategy_search_presets(payload)
        self.assertEqual((repeated["removedCount"], repeated["missingCount"]), (0, 4))
        self.assertEqual(self.path.read_bytes(), saved)

    def test_upsert_and_legacy_migration_do_not_reinsert_removed_rows(self) -> None:
        server.remove_strategy_search_presets({"removeIds": ["strategy-a"]})
        legacy = server.write_strategy_search_presets({"presets": self.document["presets"], "migrationOnly": True})
        self.assertEqual([item["id"] for item in legacy["presets"]], ["portfolio-a", "strategy-b", "strategy-c"])
        saved = server.upsert_strategy_search_preset({"upsertPreset": {"id": "strategy-b", "name": "B new"}})
        self.assertEqual([item["id"] for item in saved["presets"]], ["portfolio-a", "strategy-c", "strategy-b"])
        self.assertEqual(saved["presets"][-1]["name"], "B new")

    def test_failed_replace_leaves_original_document_and_can_retry(self) -> None:
        saved = self.path.read_bytes()
        with patch.object(Path, "replace", side_effect=PermissionError("fixture")):
            with self.assertRaises(PermissionError):
                server.remove_strategy_search_presets({"removeIds": ["strategy-a"]})
        self.assertEqual(self.path.read_bytes(), saved)
        self.assertEqual({path.name for path in self.path.parent.iterdir()}, {self.path.name, "strategy-search-presets.lock"})
        self.assertEqual(server.remove_strategy_search_presets({"removeIds": ["strategy-a"]})["removedCount"], 1)

    def test_invalid_document_keeps_original_data(self) -> None:
        self.path.write_bytes(b"invalid")
        with self.assertRaises(ValueError):
            server.remove_strategy_search_presets({"removeIds": ["strategy-a"]})
        self.assertEqual(self.path.read_bytes(), b"invalid")
