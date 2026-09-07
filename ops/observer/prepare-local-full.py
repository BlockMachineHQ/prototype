#!/usr/bin/env python3
"""Prepare one fresh sahil leg from the completed second full, never old state."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import stat
from datetime import datetime, timezone

ROOT = Path("/home/aniket/observer/pre-latch-20260907")
ARCHIVE = "snapshot-444955709-31iMNNfYA4ZB5CUwz1xTvYxXnXZAjBtyE39Gasv2JDVr.tar.zst"
SIZE = 119944097780
PIN = "3e516432e5d4029c16ee88c59a9bda02e997cb5a"
BINARY_SHA256 = "4b8db0b5526ec19262303273544a849f742843a47784fa69507171eacd7eb0eb"
CHILDREN = ("ledger", "accounts", "index", "snapshots", "tower", "logs", "capture")


def metadata(path):
    info = path.lstat()
    if path.resolve() != path or not stat.S_ISREG(info.st_mode):
        raise SystemExit("not an unredirected regular file: " + str(path))
    return {"bytes": info.st_size, "device": info.st_dev,
            "inode": info.st_ino, "mtime_ns": info.st_mtime_ns}


def prepare(root, verify=False):
    source = root / "capture" / "inputs" / ARCHIVE
    manifest = source.with_name(ARCHIVE + ".json")
    leg = root / "local-full-leg-2"
    target = leg / "snapshots" / ARCHIVE
    for parent in (root, root / "capture", source.parent):
        if not parent.is_dir() or parent.resolve() != parent:
            raise SystemExit("missing or redirected parent: " + str(parent))
    if not verify and (leg.exists() or leg.is_symlink()):
        raise SystemExit("fresh leg already exists; refusing reuse")
    before = metadata(source)
    metadata(manifest)
    original_manifest = manifest.read_bytes()
    record = json.loads(original_manifest)
    if not (
        before["bytes"] == SIZE
        and all(record.get(key) == value for key, value in before.items())
        and record.get("retained") == str(source)
        and re.fullmatch(r"[0-9a-f]{64}", record.get("sha256", ""))
        and record.get("matched_a1_window") is False
    ):
        raise SystemExit("completed second-full manifest does not match source")
    if verify:
        for path in (leg, *(leg / child for child in CHILDREN)):
            if not path.is_dir() or path.resolve() != path:
                raise SystemExit("missing or redirected leg directory")
        saved = leg / "capture" / "source-manifest.json"
        metadata(saved)
        if saved.read_bytes() != original_manifest or metadata(target) != before:
            raise SystemExit("prepared input identity changed")
        if sorted(p.name for p in target.parent.iterdir()) != [ARCHIVE]:
            raise SystemExit("snapshot directory must contain exactly the selected full")
        selected_path = leg / "capture" / "selected-input.json"
        metadata(selected_path)
        selected = json.loads(selected_path.read_bytes())
        if not (selected.get("sha256") == record["sha256"]
                and selected.get("target") == str(target)
                and selected.get("base_revision") == PIN
                and selected.get("binary_sha256") == BINARY_SHA256):
            raise SystemExit("selected-input provenance mismatch")
        print(json.dumps(selected, sort_keys=True), flush=True)
        return
    # Recheck bytes before authorizing a stop or creating any new runtime state.
    print("verifying completed retained second full: " + str(source), flush=True)
    digest = hashlib.sha256()
    with source.open("rb") as archive:
        while chunk := archive.read(8 * 1024 * 1024):
            digest.update(chunk)
    if metadata(source) != before or digest.hexdigest() != record["sha256"]:
        raise SystemExit("archive changed or SHA-256 verification failed; no leg created")
    leg.mkdir()
    for child in CHILDREN:
        (leg / child).mkdir()
    os.link(source, target, follow_symlinks=False)
    if metadata(target) != before:
        raise SystemExit("linked input identity mismatch; leave failed preparation untouched")
    selected = {
        "prepared_utc": datetime.now(timezone.utc).isoformat(),
        "source": str(source), "target": str(target), **before,
        "sha256": digest.hexdigest(), "base_revision": PIN,
        "binary_sha256": BINARY_SHA256, "incremental": None,
        "snapshot_fetch": False, "matched_window": False,
    }
    for name, data in (
        ("source-manifest.json", original_manifest),
        ("selected-input.json", (json.dumps(selected, sort_keys=True) + "\n").encode()),
    ):
        with (leg / "capture" / name).open("xb") as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
    print(json.dumps(selected, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true",
                        help="verify prepared paths/metadata, without rehashing or writing")
    args = parser.parse_args()
    if socket.gethostname() != "sahil-server" or ROOT.resolve() != ROOT:
        raise SystemExit("wrong host/root")
    prepare(ROOT, args.verify)


if __name__ == "__main__":
    main()
