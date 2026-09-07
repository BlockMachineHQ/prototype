#!/usr/bin/env python3
"""Run pinned RPC resolver lock regressions without building a second validator.

The resolver and commitment dispatch are extracted verbatim from Git objects at
the required pin. Surrounding Bank/cache types are test doubles: this is a source
method/lock test, NOT an integrated Agave test or a complete producer validation.
The only resolver edit is a deterministic scheduling seam between its two reads.
"""
import argparse
import hashlib
from pathlib import Path
import subprocess
import tempfile

PIN = "3e516432e5d4029c16ee88c59a9bda02e997cb5a"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agave", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args()
    if not args.scratch.is_dir():
        parser.error("scratch parent must already exist")
    head = subprocess.check_output(
        ["git", "-C", str(args.agave), "rev-parse", "HEAD"], text=True
    ).strip()
    if head != PIN:
        parser.error("Agave HEAD does not match required pin")
    methods = []
    for path, start, end in (
        ("rpc/src/rpc.rs", "    #[allow(deprecated)]\n    fn bank(",
         "    fn genesis_creation_time("),
        ("runtime/src/commitment.rs", "    pub fn slot_with_commitment(",
         "    fn highest_slot_with_confirmation_count("),
    ):
        source = subprocess.check_output(
            ["git", "-C", str(args.agave), "show", f"{PIN}:{path}"], text=True
        )
        assert source.count(start) == 1 and source.count(end) == 1
        method = source[source.index(start):source.index(end)]
        print(f"{path} method sha256={hashlib.sha256(method.encode()).hexdigest()}", flush=True)
        methods.append(method)
    seam = "        match commitment.commitment {"
    assert methods[0].count(seam) == 1
    methods[0] = methods[0].replace(seam, "        after_cache_read();\n\n" + seam)
    harness = Path(__file__).with_name("visibility_harness.rs").read_text()
    for marker, method in zip(("// PINNED_RPC_BANK", "// PINNED_COMMITMENT_DISPATCH"), methods):
        assert harness.count(marker) == 1
        harness = harness.replace(marker, method)
    with tempfile.TemporaryDirectory(prefix="observer-visibility-", dir=args.scratch) as directory:
        source = Path(directory) / "visibility.rs"
        binary = Path(directory) / "visibility-tests"
        source.write_text(harness)
        subprocess.run(["rustc", "+1.96.1", "--edition=2024", "--test", "-Dwarnings",
                        str(source), "-o", str(binary)], check=True)
        subprocess.run([str(binary), "--nocapture"], check=True)


if __name__ == "__main__":
    main()
