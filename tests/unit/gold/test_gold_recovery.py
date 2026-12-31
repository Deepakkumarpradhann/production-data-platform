import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.gold.gold_publisher import publish_gold


class TestGoldRecovery(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)

        self.root = Path(tmp.name)
        self.manifest = self.root / "current_manifest.json"

        self.stage("old")
        self.publish("old")

        self.before = self.manifest.read_bytes()

        self.stage("new")

    def stage(self, run):
        table = self.root / "_staging" / run / "orders"
        table.mkdir(parents=True)
        (table / "marker").write_text(run)

    def publish(self, run):
        return publish_gold(
            run,
            "silver_1",
            ["orders"],
            True,
            str(self.root),
        )

    def check_previous(self):
        self.assertEqual(
            self.manifest.read_bytes(),
            self.before,
        )

        old = self.root / "versions/old/orders/marker"

        self.assertEqual(old.read_text(), "old")

        self.assertFalse(
            list(self.root.glob(".manifest_*.tmp"))
        )

    def test_rename_failure_allows_retry(self):

        with patch(
            "src.gold.gold_publisher.os.rename",
            side_effect=OSError("move failed"),
        ), self.assertRaisesRegex(
            OSError, "move failed"
        ):
            self.publish("new")

        self.check_previous()

        self.assertTrue(
            (self.root / "_staging/new/orders/marker").is_file()
        )

        self.publish("new")

        self.assertEqual(
            json.loads(self.manifest.read_bytes())["run_id"],
            "new",
        )

    def test_replace_failure_leaves_unpublished_version(self):

        with patch(
            "src.gold.gold_publisher.os.replace",
            side_effect=OSError("swap failed"),
        ), self.assertRaisesRegex(
            OSError, "swap failed"
        ):
            self.publish("new")

        self.check_previous()

        self.assertTrue(
            (self.root / "versions/new/orders/marker").is_file()
        )

        with self.assertRaisesRegex(
            FileExistsError,
            "Gold version already exists",
        ):
            self.publish("new")

        self.check_previous()
