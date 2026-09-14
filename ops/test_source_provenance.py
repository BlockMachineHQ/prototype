"""Checker regressions: python3 -B -m unittest discover -s ops -p test_source_provenance.py"""

import copy
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "provenance", Path(__file__).with_name("check-source-provenance.py"))
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)
PIN = "a" * 40
SOURCE = f"git+{checker.ORIGIN}?rev={PIN}#{PIN}"


class ProvenanceTests(unittest.TestCase):
    def test_manifest_refuses_empty_duplicate_and_invalid_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "manifest.txt"
            header = f"# Resolved revision: {PIN}\n"
            blob = f"{'b' * 40} runtime/src/lib.rs\n"
            manifest.write_text(header + blob)
            self.assertEqual(checker.read_manifest(manifest),
                             (PIN, {"runtime/src/lib.rs": "b" * 40}))
            for text in (header, header + header + blob, header + blob * 2,
                         header + f"{'b' * 40} ../escape\n",
                         header + "invalid runtime/src/lib.rs\n"):
                with self.subTest(text=text), self.assertRaises(ValueError):
                    manifest.write_text(text)
                    checker.read_manifest(manifest)

    def test_root_and_lock_drift_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cargo = f'''[workspace.dependencies]
solana-runtime = "=4.2.1"
solana-core = {{ git = "{checker.ORIGIN}", rev = "{PIN}" }}
[patch.crates-io]
solana-runtime = {{ git = "{checker.ORIGIN}", rev = "{PIN}" }}
'''
            lock = "\n".join(f'''[[package]]
name = "{name}"
version = "4.2.1"
source = "{SOURCE}"
''' for name in ("solana-runtime", "solana-core"))
            (root / "Cargo.toml").write_text(cargo)
            (root / "Cargo.lock").write_text(lock)
            self.assertEqual(checker.cargo_identity(root, PIN)[0], SOURCE)
            for changed_cargo, changed_lock in (
                (cargo.replace(PIN, "c" * 40), lock),
                (cargo, lock.replace(SOURCE, "registry+https://example.org/index")),
                (cargo, lock + lock),
            ):
                with self.subTest(cargo=changed_cargo, lock=changed_lock):
                    (root / "Cargo.toml").write_text(changed_cargo)
                    (root / "Cargo.lock").write_text(changed_lock)
                    with self.assertRaises(ValueError):
                        checker.cargo_identity(root, PIN)

    def test_resolution_requires_production_edges_and_exact_identity(self):
        root = Path("/production")
        metadata = {
            "workspace_root": str(root),
            "packages": [
                {"id": "bm", "name": "bm", "source": None,
                 "manifest_path": "/production/bin/bm/Cargo.toml"},
                *[{"id": name, "name": name, "source": SOURCE,
                   "manifest_path": f"/agave/{folder}/Cargo.toml"}
                  for name, folder in (("solana-runtime", "runtime"), ("solana-core", "core"))],
            ],
            "resolve": {"nodes": [
                {"id": "bm", "deps": [
                    {"pkg": name, "dep_kinds": [{"kind": None}]}
                    for name in ("solana-runtime", "solana-core")]},
                {"id": "solana-runtime", "deps": []},
                {"id": "solana-core", "deps": []},
            ]},
        }
        selected = {"solana-runtime", "solana-core"}
        self.assertEqual(checker.resolved_source(metadata, root, SOURCE, selected), Path("/agave"))
        for mutation in ("dev-only", "path-override", "duplicate", "other-workspace"):
            bad = copy.deepcopy(metadata)
            if mutation == "dev-only":
                bad["resolve"]["nodes"][0]["deps"][0]["dep_kinds"][0]["kind"] = "dev"
            elif mutation == "path-override":
                bad["packages"][1]["source"] = None
            elif mutation == "duplicate":
                bad["packages"].append({**bad["packages"][1], "id": "other-runtime"})
            else:
                bad["workspace_root"] = "/experiment"
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                checker.resolved_source(bad, root, SOURCE, selected)

    def test_exact_head_committed_blob_and_working_bytes(self):
        # Git's known empty blob; no fixture repository or commits needed.
        empty_blob = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.rs"
            source.write_bytes(b"")
            blobs = {"source.rs": empty_blob}
            with patch.object(checker, "run", side_effect=[PIN, empty_blob]):
                checker.check_blobs(root, PIN, blobs)
            with patch.object(checker, "run", return_value="c" * 40):
                with self.assertRaisesRegex(ValueError, "HEAD differs"):
                    checker.check_blobs(root, PIN, blobs)
            with patch.object(checker, "run", side_effect=[PIN, "c" * 40]):
                with self.assertRaisesRegex(ValueError, "HEAD blob differs"):
                    checker.check_blobs(root, PIN, blobs)
            source.write_bytes(b"\r\n")
            with patch.object(checker, "run", side_effect=[PIN, empty_blob]):
                with self.assertRaisesRegex(ValueError, "working source blob differs"):
                    checker.check_blobs(root, PIN, blobs)
            source.unlink()
            with patch.object(checker, "run", side_effect=[PIN, empty_blob]):
                with self.assertRaises(FileNotFoundError):
                    checker.check_blobs(root, PIN, blobs)


if __name__ == "__main__":
    unittest.main()
