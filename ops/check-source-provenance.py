#!/usr/bin/env python3
"""Verify pinned production Agave sources without building Rust targets.

Run from any directory: python3 ops/check-source-provenance.py
Requires Python 3.11+, Git, Cargo/rustc and an already cached host dependency
graph. Cargo metadata is locked/offline; a stale lockfile is an error. This
checks identity and selected exact blobs, not protocol behavior or every file
in Agave. No copied implementations or source-text structural assertions.
"""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tomllib


ROOT = Path(__file__).resolve().parent.parent
MANIFEST = Path(__file__).with_name("agave-source-manifest.txt")
ORIGIN = "https://github.com/BlockMachineHQ/agave.git"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args, cwd):
    result = subprocess.run(args, cwd=cwd, capture_output=True, text=True)
    require(result.returncode == 0, f"{' '.join(args)} failed:\n{result.stderr}")
    return result.stdout.strip()


def read_manifest(path):
    revisions, blobs = [], {}
    for line in path.read_text().splitlines():
        if line.startswith("# Resolved revision: "):
            revisions.append(line.removeprefix("# Resolved revision: "))
        elif line and not line.startswith("#"):
            digest, source = line.split()
            require(re.fullmatch(r"[0-9a-f]{40}", digest), f"invalid blob: {line}")
            parts = PurePosixPath(source)
            require(not parts.is_absolute() and ".." not in parts.parts
                    and str(parts) == source and source not in blobs,
                    f"invalid or duplicate source path: {source}")
            blobs[source] = digest
    require(len(revisions) == 1 and re.fullmatch(r"[0-9a-f]{40}", revisions[0]),
            "manifest needs one full resolved revision")
    require(blobs, "empty source manifest")
    return revisions[0], blobs


def cargo_identity(root, revision):
    """Bind root declarations and lock resolution before consulting Cargo."""
    with (root / "Cargo.toml").open("rb") as stream:
        cargo = tomllib.load(stream)
    with (root / "Cargo.lock").open("rb") as stream:
        lock = tomllib.load(stream)
    dependencies = cargo["workspace"]["dependencies"]
    patches = cargo["patch"]["crates-io"]
    selected = {}
    for name in patches.keys() | dependencies.keys():
        # Workspace registry declarations must not hide their patch identity.
        for candidate in (patches.get(name), dependencies.get(name)):
            if isinstance(candidate, dict) and "agave" in candidate.get("git", ""):
                require(candidate.get("git") == ORIGIN
                        and candidate.get("rev") == revision
                        and not any(key in candidate for key in ("path", "branch", "tag")),
                        f"root Cargo identity differs for {name}")
                selected[candidate.get("package", name)] = candidate
    for name in ("solana-runtime", "solana-core"):
        require(name in dependencies and name in selected,
                f"root Cargo must pin production {name}")
        spec = dependencies[name]
        require(not isinstance(spec, dict) or "path" not in spec,
                f"root Cargo path override for {name}")
    expected = f"git+{ORIGIN}?rev={revision}#{revision}"
    for name in selected:
        packages = [p for p in lock["package"] if p["name"] == name]
        # Some declared patches may be unused on this workspace/target.
        require(all(p.get("source") == expected for p in packages),
                f"Cargo.lock source differs for {name}")
        if name in ("solana-runtime", "solana-core"):
            require(len(packages) == 1, f"need exactly one locked {name}")
    return expected, set(selected)


def resolved_source(metadata, root, expected, selected):
    require(Path(metadata["workspace_root"]).resolve() == root.resolve(),
            "metadata is not for the production workspace")
    packages = {p["id"]: p for p in metadata["packages"]}
    for name in selected:
        matches = [p for p in packages.values() if p["name"] == name]
        require(all(p.get("source") == expected for p in matches),
                f"resolved source differs for {name}")
    # A dev-only dependency cannot establish production provenance.
    applications = [p for p in packages.values()
                    if Path(p["manifest_path"]).resolve() == root / "bin/bm/Cargo.toml"]
    require(len(applications) == 1, "missing production bm package")
    nodes = {n["id"]: n for n in metadata["resolve"]["nodes"]}
    pending, reachable = [applications[0]["id"]], set()
    while pending:
        package = pending.pop()
        if package in reachable:
            continue
        reachable.add(package)
        for dep in nodes[package]["deps"]:
            if any(kind["kind"] in (None, "build") for kind in dep["dep_kinds"]):
                pending.append(dep["pkg"])
    roots = set()
    for name in ("solana-runtime", "solana-core"):
        matches = [p for p in packages.values() if p["name"] == name]
        require(len(matches) == 1 and matches[0]["source"] == expected
                and matches[0]["id"] in reachable,
                f"need exactly one production-resolved pinned {name}")
        roots.add(Path(matches[0]["manifest_path"]).resolve().parent.parent)
    require(len(roots) == 1, "core/runtime resolve to different source checkouts")
    return roots.pop()


def check_blobs(source_root, revision, blobs):
    require(run("git", "rev-parse", "HEAD", cwd=source_root) == revision,
            f"Agave HEAD differs from {revision}: {source_root}")
    for path, expected in blobs.items():
        committed = run("git", "rev-parse", f"HEAD:{path}", cwd=source_root)
        require(committed == expected, f"HEAD blob differs: {path}")
        source = source_root / path
        require(not source.is_symlink() and source.resolve().is_relative_to(source_root.resolve()),
                f"source path escapes checkout or is a symlink: {path}")
        data = source.read_bytes()
        # Hash actual working bytes, without Git clean filters or autocrlf.
        actual = hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()
        require(actual == expected, f"working source blob differs: {path}")


def main():
    revision, blobs = read_manifest(MANIFEST)
    expected, selected = cargo_identity(ROOT, revision)
    rustc = run(os.environ.get("RUSTC", "rustc"), "-vV", cwd=ROOT)
    host = next(line.removeprefix("host: ") for line in rustc.splitlines()
                if line.startswith("host: "))
    metadata = json.loads(run(
        os.environ.get("CARGO", "cargo"), "metadata", "--manifest-path",
        str(ROOT / "Cargo.toml"), "--format-version", "1", "--locked", "--offline",
        "--filter-platform", host, cwd=ROOT))
    source_root = resolved_source(metadata, ROOT, expected, selected)
    check_blobs(source_root, revision, blobs)
    print(f"PASS: production Cargo identity/resolution, Agave HEAD {revision}, "
          f"{len(blobs)} committed and working source blobs ({source_root})")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, StopIteration) as error:
        print(f"source provenance FAILED: {error}", file=sys.stderr)
        sys.exit(1)
