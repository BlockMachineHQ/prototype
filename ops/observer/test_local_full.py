import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "local_full", Path(__file__).with_name("prepare-local-full.py")
)
local_full = importlib.util.module_from_spec(spec)
spec.loader.exec_module(local_full)


class LocalFullTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.inputs = self.root / "capture" / "inputs"
        self.inputs.mkdir(parents=True)
        self.source = self.inputs / local_full.ARCHIVE
        self.source.write_bytes(b"completed archive fixture")
        self.manifest = self.source.with_name(local_full.ARCHIVE + ".json")
        self.record = {**local_full.metadata(self.source), "retained": str(self.source),
                       "sha256": hashlib.sha256(self.source.read_bytes()).hexdigest(),
                       "matched_a1_window": False}
        self.manifest.write_text(json.dumps(self.record))
        self.leg = self.root / "local-full-leg-2"
        self.size = patch.object(local_full, "SIZE", self.source.stat().st_size)
        self.size.start()
        self.addCleanup(self.size.stop)

    def test_fresh_single_full_and_preserved_source_manifest(self):
        original = self.manifest.read_bytes()
        local_full.prepare(self.root)
        local_full.prepare(self.root, verify=True)
        self.assertEqual((self.leg / "snapshots" / local_full.ARCHIVE).stat().st_ino,
                         self.source.stat().st_ino)
        self.assertEqual((self.leg / "capture" / "source-manifest.json").read_bytes(), original)
        self.assertEqual(self.manifest.read_bytes(), original)
        self.assertEqual(list((self.leg / "ledger").iterdir()), [])

    def test_bad_hash_refuses_before_creating_leg(self):
        self.record["sha256"] = "0" * 64
        self.manifest.write_text(json.dumps(self.record))
        with self.assertRaisesRegex(SystemExit, "SHA-256 verification failed"):
            local_full.prepare(self.root)
        self.assertFalse(self.leg.exists())

    def test_missing_completed_manifest_refuses_before_creating_leg(self):
        self.manifest.unlink()
        with self.assertRaises(FileNotFoundError):
            local_full.prepare(self.root)
        self.assertFalse(self.leg.exists())

    def test_existing_leg_and_incremental_contamination_refuse(self):
        local_full.prepare(self.root)
        with self.assertRaisesRegex(SystemExit, "refusing reuse"):
            local_full.prepare(self.root)
        (self.leg / "snapshots" / "incremental-snapshot-unwanted").write_bytes(b"wrong input")
        with self.assertRaisesRegex(SystemExit, "exactly the selected full"):
            local_full.prepare(self.root, verify=True)

    def test_redirected_archive_refuses(self):
        other = self.inputs / "other"
        self.source.rename(other)
        self.source.symlink_to(other)
        with self.assertRaisesRegex(SystemExit, "unredirected regular file"):
            local_full.prepare(self.root)
        self.assertFalse(self.leg.exists())


if __name__ == "__main__":
    unittest.main()
