#!/usr/bin/env python3
"""Hard-link completed default-gossip archives, then hash them without loading RAM.

Run on sahil only. This is provenance preservation, not snapshot verification,
state reuse, an input-window alignment decision, or a parity trace converter.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import stat
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = Path("/home/aniket/observer/pre-latch-20260907")
ARCHIVE = re.compile(
    r"(?:snapshot-\d+|incremental-snapshot-\d+-\d+)-"
    r"[1-9A-HJ-NP-Za-km-z]+\.tar\.(?:zst|bz2|lz4|gz)"
)


def preserve(capture, snapshots, link_only=False):
    retained = capture / "inputs"
    retained.mkdir(exist_ok=True)
    if retained.resolve() != retained:
        raise SystemExit("redirected input destination")
    # Pin every completed archive before starting any potentially lengthy hash.
    for directory in (snapshots, snapshots / "remote"):
        if not directory.exists():
            continue
        if directory.resolve() != directory:
            raise SystemExit("redirected snapshot directory")
        for source in sorted(directory.iterdir()):
            if not ARCHIVE.fullmatch(source.name):
                continue
            before = source.lstat()
            if not stat.S_ISREG(before.st_mode):
                raise SystemExit("archive is not a regular file")
            target = retained / source.name
            if not target.exists() and not target.is_symlink():
                os.link(source, target, follow_symlinks=False)
            linked = target.lstat()
            if not stat.S_ISREG(linked.st_mode) or (before.st_dev, before.st_ino) != (
                linked.st_dev, linked.st_ino
            ):
                raise SystemExit("retained archive identity conflict")
    # Also finish hashes after runtime retention has unlinked the source name.
    for target in sorted(retained.iterdir()):
        if not ARCHIVE.fullmatch(target.name):
            continue
        before = target.lstat()
        if not stat.S_ISREG(before.st_mode):
            raise SystemExit("retained archive is not a regular file")
        if link_only:
            print("linked, not hash-verified: " + target.name, flush=True)
            continue
        manifest = retained / (target.name + ".json")
        if manifest.exists() or manifest.is_symlink():
            if not stat.S_ISREG(manifest.lstat().st_mode):
                raise SystemExit("manifest is not a regular file")
            record = json.loads(manifest.read_text())
            if not (
                record.get("retained") == str(target)
                and record.get("bytes") == before.st_size
                and record.get("device") == before.st_dev
                and record.get("inode") == before.st_ino
                and record.get("mtime_ns") == before.st_mtime_ns
                and re.fullmatch(r"[0-9a-f]{64}", record.get("sha256", ""))
                and record.get("matched_a1_window") is False
            ):
                raise SystemExit("existing manifest does not match retained archive")
            continue
        print("hashing " + target.name, flush=True)
        digest = hashlib.sha256()
        with os.fdopen(os.open(target, os.O_RDONLY | os.O_NOFOLLOW), "rb") as archive:
            opened = os.fstat(archive.fileno())
            if (before.st_dev, before.st_ino) != (opened.st_dev, opened.st_ino):
                raise SystemExit("retained archive replaced before hashing")
            while chunk := archive.read(8 * 1024 * 1024):
                digest.update(chunk)
            after = os.fstat(archive.fileno())
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise SystemExit("archive changed while hashing; no manifest published")
        record = {
            "captured_utc": datetime.now(timezone.utc).isoformat(),
            "retained": str(target), "archive_name": target.name,
            "bytes": after.st_size, "sha256": digest.hexdigest(),
            "device": after.st_dev, "inode": after.st_ino,
            "mtime_ns": after.st_mtime_ns,
            "input_source": "pinned Agave default mainnet gossip snapshot bootstrap",
            "matched_a1_window": False,
        }
        # A killed writer may leave a temp file, never a partial accepted manifest.
        with tempfile.NamedTemporaryFile(mode="w", dir=retained, prefix=".manifest-") as output:
            json.dump(record, output, sort_keys=True)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            os.link(output.name, manifest)
        directory_fd = os.open(retained, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        print(json.dumps(record, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--link-only", action="store_true")
    parser.add_argument("--watch-seconds", type=int, default=0)
    args = parser.parse_args()
    if not 0 <= args.watch_seconds <= 43200:
        parser.error("watch must be bounded to at most 43200 seconds")
    if socket.gethostname() != "sahil-server" or ROOT.resolve() != ROOT:
        raise SystemExit("wrong host/root")
    capture = ROOT / "capture"
    snapshots = ROOT / "snapshots"
    for parent in (capture, snapshots):
        if not parent.is_dir() or parent.resolve() != parent:
            raise SystemExit("missing or redirected parent")
    deadline = time.monotonic() + args.watch_seconds
    lock_fd = os.open(capture / "preserve-inputs.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock_fd, "r+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("input preserver already running") from None
        print(json.dumps({"started_utc": datetime.now(timezone.utc).isoformat(),
                          "pid": os.getpid(), "watch_seconds": args.watch_seconds}), flush=True)
        while True:
            preserve(capture, snapshots, args.link_only)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (capture / "validator.exit").exists():
                break
            time.sleep(min(60, remaining))
        print("input preservation finished; matched window still undeclared", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
