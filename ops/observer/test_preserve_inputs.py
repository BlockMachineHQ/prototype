import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "preserver", Path(__file__).with_name("preserve-inputs.py")
)
preserver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preserver)

FULL = "snapshot-10-Abc.tar.zst"
INCREMENTAL = "incremental-snapshot-10-20-Def.tar.zst"


class PreserveInputsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.capture = self.root / "capture"
        self.remote = self.root / "snapshots" / "remote"
        self.capture.mkdir()
        self.remote.mkdir(parents=True)
        self.retained = self.capture / "inputs"

    def preserve(self, **kwargs):
        preserver.preserve(self.capture, self.remote.parent, **kwargs)

    def test_only_completed_names_and_idempotent_manifest(self):
        (self.remote / FULL).write_bytes(b"full archive")
        (self.remote / ("tmp-" + INCREMENTAL)).write_bytes(b"partial")
        self.preserve()
        target = self.retained / FULL
        self.assertEqual(target.stat().st_ino, (self.remote / FULL).stat().st_ino)
        manifest = self.retained / (FULL + ".json")
        original = manifest.read_bytes()
        self.assertEqual(json.loads(original)["sha256"], hashlib.sha256(b"full archive").hexdigest())
        self.assertFalse((self.retained / ("tmp-" + INCREMENTAL)).exists())
        self.preserve()
        self.assertEqual(original, manifest.read_bytes())

    def test_link_all_before_hash_and_finish_after_source_cleanup(self):
        for name in (FULL, INCREMENTAL):
            (self.remote / name).write_bytes(name.encode())
        real_sha256 = hashlib.sha256

        def check_links():
            for name in (FULL, INCREMENTAL):
                self.assertTrue((self.retained / name).exists())
                (self.remote / name).unlink(missing_ok=True)
            return real_sha256()

        with patch.object(preserver.hashlib, "sha256", side_effect=check_links):
            self.preserve()
        self.assertEqual(len(list(self.retained.glob("*.json"))), 2)

    def test_link_only_then_hash_retained_input(self):
        (self.remote / FULL).write_bytes(b"archive")
        self.preserve(link_only=True)
        self.assertFalse((self.retained / (FULL + ".json")).exists())
        (self.remote / FULL).unlink()
        self.preserve()
        self.assertTrue((self.retained / (FULL + ".json")).exists())

    def test_reject_symlink_and_wrong_inode(self):
        (self.remote / FULL).write_bytes(b"archive")
        self.retained.mkdir()
        target = self.retained / FULL
        target.symlink_to(self.remote / FULL)
        with self.assertRaisesRegex(SystemExit, "identity conflict"):
            self.preserve()
        target.unlink()
        target.write_bytes(b"different archive")
        with self.assertRaisesRegex(SystemExit, "identity conflict"):
            self.preserve()

    def test_reject_stale_or_partial_manifest(self):
        (self.remote / FULL).write_bytes(b"archive")
        self.preserve()
        (self.remote / FULL).write_bytes(b"changed archive")
        with self.assertRaisesRegex(SystemExit, "manifest does not match"):
            self.preserve()
        (self.retained / (FULL + ".json")).write_text('{"sha256":')
        with self.assertRaises(json.JSONDecodeError):
            self.preserve()

    def test_failed_manifest_publication_never_exposes_partial_json(self):
        (self.remote / FULL).write_bytes(b"archive")

        def fail_after_partial_write(record, output, **kwargs):
            output.write('{"partial":')
            raise OSError("injected writer failure")

        with patch.object(preserver.json, "dump", side_effect=fail_after_partial_write):
            with self.assertRaisesRegex(OSError, "injected writer failure"):
                self.preserve()
        self.assertFalse((self.retained / (FULL + ".json")).exists())
        self.preserve()
        json.loads((self.retained / (FULL + ".json")).read_text())

    def test_duplicate_watcher_refuses_without_waiting(self):
        with (self.capture / "preserve-inputs.lock").open("w") as lock:
            preserver.fcntl.flock(lock, preserver.fcntl.LOCK_EX | preserver.fcntl.LOCK_NB)
            with patch.object(preserver, "ROOT", self.root), \
                 patch.object(preserver.socket, "gethostname", return_value="sahil-server"), \
                 patch.object(preserver.sys, "argv", ["preserve-inputs.py"]):
                with self.assertRaisesRegex(SystemExit, "already running"):
                    preserver.main()

    def test_changing_archive_never_publishes_manifest(self):
        source = self.remote / FULL
        source.write_bytes(b"archive")
        real_sha256 = hashlib.sha256

        def mutate_before_hash():
            source.write_bytes(b"different archive length")
            return real_sha256()

        with patch.object(preserver.hashlib, "sha256", side_effect=mutate_before_hash):
            with self.assertRaisesRegex(SystemExit, "archive changed"):
                self.preserve()
        self.assertFalse((self.retained / (FULL + ".json")).exists())


if __name__ == "__main__":
    unittest.main()
