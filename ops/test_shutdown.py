#!/usr/bin/env python3
"""Exercise the real Makefile and Rust signal handler without a ledger or network.

Run: python3 ops/test_shutdown.py
Uses a temporary checkout-shaped fixture and the ignored Rust signal child.
Foreground process-group SIGINT models terminal/tmux Ctrl+C. Works on Unix.
This does not exercise make stop's Linux-only /proc/checkpoint verification.
"""

import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]


def wait_for(log, text, count=1):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        contents = log.read_text() if log.exists() else ""
        if contents.count(text) >= count:
            return contents
        time.sleep(0.02)
    raise AssertionError(f"missing {text!r} x{count} in {log}: {contents}")


def run_case(binary, mode):
    with tempfile.TemporaryDirectory(prefix="bm-stop-test-") as temp:
        root = Path(temp)
        (root / "target/release").mkdir(parents=True)
        (root / "tools").mkdir()
        (root / "logs").mkdir()
        # Build is covered by cargo below. No production bm/store is launched.
        cargo = root / "tools/cargo"
        cargo.write_text("#!/bin/sh\nexit 0\n")
        cargo.chmod(0o755)
        bm = root / "target/release/bm"
        bm.write_text(
            "#!/bin/sh\nexec " + shlex.quote(str(binary))
            + " --exact shutdown::tests::signal_child --ignored --nocapture\n"
        )
        bm.chmod(0o755)
        env = dict(os.environ, PATH=f"{root / 'tools'}:{os.environ['PATH']}")
        with (root / "console").open("wb") as console:
            process = subprocess.Popen(
                ["make", "-f", str(ROOT / "Makefile"), "run", "BM_FLAGS=",
                 f"LOGS_DIR={root / 'logs'}"],
                cwd=root, env=env, start_new_session=True,
                stdin=subprocess.PIPE, stdout=console, stderr=subprocess.STDOUT,
            )
            try:
                deadline = time.monotonic() + 8
                while not list((root / "logs").glob("*.log")):
                    assert process.poll() is None, "make exited before creating log"
                    assert time.monotonic() < deadline, "no log"
                    time.sleep(0.02)
                log = next((root / "logs").glob("*.log"))
                ready = wait_for(log, "SIGNAL_READY")
                pid = int(re.search(r"SIGNAL_READY pid=(\d+)", ready)[1])
                if mode == "interrupt":
                    os.killpg(process.pid, signal.SIGINT)
                    wait_for(log, "still running")
                    assert process.poll() is None
                    time.sleep(2.1)
                    os.killpg(process.pid, signal.SIGINT)
                    wait_for(log, "still running", 2)
                    os.killpg(process.pid, signal.SIGINT)
                elif mode == "terminate":
                    os.kill(pid, signal.SIGTERM)
                elif mode in ["failure", "interrupt-failure"]:
                    if mode == "interrupt-failure":
                        os.killpg(process.pid, signal.SIGINT)
                        wait_for(log, "still running")
                    os.kill(pid, signal.SIGUSR1)
                    assert process.wait(timeout=8) != 0
                    contents = wait_for(log, "[bm] exited status=")
                    assert "[bm] exited status=0" not in contents
                    print(f"PASS {mode}: abnormal child exit retained")
                    return
                wait_for(log, "Graceful shutdown requested")
                for sig in [signal.SIGINT, signal.SIGTERM, signal.SIGHUP]:
                    os.kill(pid, sig)
                wait_for(log, "without escalation", 3)
                assert process.poll() is None, "signals interrupted the drain"
                process.stdin.write(b"drain complete\n")
                process.stdin.flush()
                status = process.wait(timeout=8)
                contents = wait_for(log, "[bm] exited status=")
                assert "[bm] exited status=0" in contents, contents
                # make itself may report interruption after its recipe finishes;
                # the authoritative result is bm's preserved exit status/log.
                print(f"PASS {mode}: clean child exit logged; make status={status}")
            finally:
                # Test fixture only. Production make stop never escalates.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait(timeout=8)


def main():
    build = subprocess.run(
        ["cargo", "test", "-p", "bm", "--release", "--locked", "--no-run",
         "--message-format=json"], cwd=ROOT, check=True, capture_output=True, text=True,
    )
    artifacts = [json.loads(line) for line in build.stdout.splitlines()]
    binary = next(Path(item["executable"]) for item in artifacts
                  if item.get("reason") == "compiler-artifact"
                  and item["target"]["name"] == "bm" and item.get("executable"))
    for mode in ["interrupt", "terminate", "failure", "interrupt-failure"]:
        run_case(binary, mode)


if __name__ == "__main__":
    main()
