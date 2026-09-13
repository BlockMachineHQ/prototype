#!/usr/bin/env python3
"""Bounded POSIX supervisor for the allowlisted Rust JSONL probe. No network code."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import selectors
import signal
import subprocess
import time
from datetime import datetime, timezone

RESERVE = 65536  # Separate, enforced metadata allowance within total byte limit.
MAX_BYTES = 256 * 1024 * 1024


class StopRequested(Exception):
    """Distinct from InterruptedError, which selectors may consume as EINTR."""


def utc():
    return datetime.now(timezone.utc).isoformat()


def exclusive(path):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb')


def stop_owned(child):
    # Never signal a process group, a supplied PID, a tunnel, or a BM process.
    if child.poll() is None:
        child.kill()
    child.wait(timeout=2)


def supervise(directory, command, duration=28800, leg_seconds=3600,
              attempts=16, backoff=1, byte_limit=MAX_BYTES,
              interval_ms=5000, timeout_ms=5000, ports=()):
    if not (0 < duration <= 28800 and 0 < leg_seconds <= 3600
            and 1 <= attempts <= 16 and 0 < backoff <= 30
            and RESERVE < byte_limit <= MAX_BYTES
            and 100 <= interval_ms <= 60000 and 1 <= timeout_ms <= 30000
            and len(ports) <= 4 and all(1 <= p <= 65535 for p in ports)):
        raise ValueError('invalid_bounds')
    directory = Path(directory)
    directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    origin = time.monotonic()
    deadline = origin + duration
    remaining = byte_limit - RESERVE
    metadata_bytes = 0
    result = 'attempt_limit'
    previous_end = None
    failures = 0
    manifest_path = directory / 'events.jsonl'
    with exclusive(manifest_path) as manifest:
        def event(kind, **fields):
            nonlocal metadata_bytes
            data = (json.dumps(dict(schema=1, kind=kind, utc=utc(),
                                   elapsed_s=time.monotonic()-origin, **fields),
                               allow_nan=False) + '\n').encode()
            if metadata_bytes + len(data) > RESERVE:
                raise ValueError('metadata_limit')
            manifest.write(data)
            manifest.flush()
            metadata_bytes += len(data)

        event('run_start', duration_s=duration, leg_limit_s=leg_seconds,
              attempt_limit=attempts, byte_limit=byte_limit,
              raw_byte_limit=remaining, backoff_initial_s=backoff,
              backoff_cap_s=30, interval_ms=interval_ms, timeout_ms=timeout_ms,
              sources=len(ports))
        try:
            for attempt in range(1, attempts + 1):
                now = time.monotonic()
                if now >= deadline:
                    result = 'global_deadline'
                    break
                if remaining == 0:
                    result = 'byte_limit'
                    break
                leg_deadline = min(deadline, now + leg_seconds)
                seconds = max(1, math.ceil(leg_deadline-now))
                args = [*command, '--duration-secs', str(seconds),
                        '--interval-ms', str(interval_ms), '--timeout-ms', str(timeout_ms),
                        '--max-samples', str(min(432000, math.ceil(seconds*1000/interval_ms)))]
                for port in ports:
                    args += ['--bm-metrics-url', f'http://127.0.0.1:{port}/metrics']
                name = f'leg-{attempt:03d}.jsonl'
                path = directory / name
                event('leg_start', leg=attempt, file=name,
                      inter_leg_gap_s=None if previous_end is None else now-previous_end)
                child = None
                reason = 'child_exit'
                out_hash, err_hash = hashlib.sha256(), hashlib.sha256()
                written = stderr_bytes = 0
                terminal = None
                pending = b''
                oversized = False
                try:
                    with exclusive(path) as output, selectors.DefaultSelector() as selector:
                        # env omitted deliberately: inherit without inspecting or serializing it.
                        child = subprocess.Popen(args, stdin=subprocess.DEVNULL,
                                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                                 start_new_session=True)
                        event('child_started', leg=attempt, pid=child.pid)
                        for stream, label in ((child.stdout, 'stdout'), (child.stderr, 'stderr')):
                            os.set_blocking(stream.fileno(), False)
                            selector.register(stream, selectors.EVENT_READ, label)
                        while selector.get_map() or child.poll() is None:
                            now = time.monotonic()
                            if now >= leg_deadline:
                                reason = 'global_deadline' if now >= deadline else 'leg_deadline'
                                break
                            ready = selector.select(min(0.1, leg_deadline-now))
                            for key, _ in ready:
                                data = os.read(key.fileobj.fileno(), 65536)
                                if not data:
                                    selector.unregister(key.fileobj)
                                    continue
                                if key.data == 'stderr':
                                    err_hash.update(data)
                                    stderr_bytes += len(data)
                                    continue
                                kept = data[:remaining]
                                output.write(kept)
                                output.flush()
                                out_hash.update(kept)
                                written += len(kept)
                                remaining -= len(kept)
                                # Only fixed terminal statuses can enter supervisor metadata.
                                for part in kept.splitlines(keepends=True):
                                    if not oversized:
                                        pending += part
                                        if len(pending) > 65536:
                                            pending = b''
                                            oversized = True
                                    if part.endswith(b'\n'):
                                        if not oversized:
                                            try:
                                                row = json.loads(pending)
                                                if isinstance(row, dict) and row.get('kind') == 'end':
                                                    value = row.get('status')
                                                    terminal = value if value in ('complete', 'provider_poll_failed',
                                                        'connect_error', 'timeout', 'missing_endpoint',
                                                        'missing_token', 'invalid_token', 'invalid_endpoint') else 'other'
                                            except (ValueError, UnicodeError):
                                                pass
                                        pending = b''
                                        oversized = False
                                if remaining == 0:
                                    reason = 'byte_limit'
                                    break
                            if reason == 'byte_limit':
                                break
                except (KeyboardInterrupt, StopRequested):
                    reason = 'interrupted'
                    raise
                except OSError:
                    reason = 'local_io_or_spawn_error'
                finally:
                    if child is not None:
                        stop_owned(child)
                        child.stdout.close()
                        child.stderr.close()
                    if path.exists():
                        path.chmod(0o400)
                    previous_end = time.monotonic()
                    event('leg_end', leg=attempt, reason=reason,
                          returncode=None if child is None else child.returncode,
                          terminal_status=terminal, bytes=written, sha256=out_hash.hexdigest(),
                          stderr_bytes=stderr_bytes, stderr_sha256=err_hash.hexdigest(),
                          incomplete_tail=bool(pending) or oversized)
                if reason in ('global_deadline', 'byte_limit', 'local_io_or_spawn_error'):
                    result = reason
                    break
                healthy = terminal == 'complete' and child.returncode == 0
                failures = 0 if healthy else failures + 1
                if attempt < attempts:
                    delay = 0 if healthy else min(30, backoff * 2 ** (failures-1))
                    delay = min(delay, max(0, deadline-time.monotonic()))
                    event('gap_start', after_leg=attempt, planned_backoff_s=delay,
                          cause='rotation' if healthy else 'failed_or_incomplete_leg')
                    time.sleep(delay)
        except (KeyboardInterrupt, StopRequested):
            result = 'interrupted'
        finally:
            event('run_end', reason=result, raw_bytes=byte_limit-RESERVE-remaining)
    manifest_path.chmod(0o400)
    return result


class SafeParser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, 'invalid_arguments\n')


def main():
    parser = SafeParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=Path(__file__).parent/'target/debug/yellowstone-reference')
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--duration-secs', type=int, default=28800)
    parser.add_argument('--leg-secs', type=int, default=3600)
    parser.add_argument('--max-attempts', type=int, default=16)
    parser.add_argument('--backoff-secs', type=int, default=1)
    parser.add_argument('--max-bytes', type=int, default=MAX_BYTES)
    parser.add_argument('--interval-ms', type=int, default=5000)
    parser.add_argument('--timeout-ms', type=int, default=5000)
    parser.add_argument('--bm-port', type=int, action='append', default=[])
    args = parser.parse_args()

    def interrupted(signum, frame):
        raise StopRequested()

    signal.signal(signal.SIGTERM, interrupted)
    try:
        reason = supervise(args.output_dir, [str(args.binary.resolve())],
                           args.duration_secs, args.leg_secs, args.max_attempts,
                           args.backoff_secs, args.max_bytes, args.interval_ms,
                           args.timeout_ms, args.bm_port)
    except (Exception, KeyboardInterrupt):
        print('supervisor_failed')  # No arbitrary exception, argument or stderr text.
        return 2
    print(json.dumps({'kind': 'supervisor_exit', 'reason': reason}))
    return 0 if reason == 'global_deadline' else 1


if __name__ == '__main__':
    raise SystemExit(main())
