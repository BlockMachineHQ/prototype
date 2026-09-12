#!/usr/bin/env python3
"""Finite Linux telemetry and opt-in sparse CPU capture; no SSH or BM signals."""
import argparse
from datetime import datetime, timezone
import importlib.util
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.request


def sibling(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


capture = sibling('profile-replay-capture')
PROC = Path('/proc')
CGROUP = Path('/sys/fs/cgroup')
SOURCE_LIMIT = 4 << 20
RESERVE = 1 << 20
ENV = tuple(k for k in capture.ALLOWED_ENV if k != 'BM_REPLAY_TIMELINE_DIR')


def utc():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, value):
    temporary = path.with_suffix('.partial')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def bounded_read(path):
    with path.open('rb') as stream:
        # proc sysctl handlers can reject a multi-MiB read with ENOMEM even
        # for tiny values such as boot_id. Bound each kernel read as well.
        data = bytearray()
        while len(data) <= SOURCE_LIMIT:
            chunk = stream.read(min(4096, SOURCE_LIMIT + 1 - len(data)))
            if not chunk:
                break
            data.extend(chunk)
    if len(data) > SOURCE_LIMIT:
        raise ValueError('source_size_limit')
    return data.decode('utf-8', errors='replace')


def identity(pid, exe):
    p = PROC / str(pid)
    before = capture.stat(p / 'stat')['starttime']
    actual = (p / 'exe').resolve(strict=True)
    a, b = (p / 'exe').stat(), exe.stat()
    after = capture.stat(p / 'stat')['starttime']
    if before != after or actual != exe or (a.st_dev, a.st_ino) != (b.st_dev, b.st_ino):
        raise RuntimeError('identity_mismatch')
    return dict(pid=pid, start_ticks=before, executable=str(actual), device=a.st_dev,
                inode=a.st_ino, executable_size=a.st_size, executable_mtime_ns=a.st_mtime_ns,
                boot_id=bounded_read(PROC / 'sys/kernel/random/boot_id').strip())


def verify(pid, exe, expected):
    if identity(pid, exe) != expected:
        raise RuntimeError('identity_changed')


def source(function):
    result = dict(start_monotonic=time.monotonic(), utc=utc())
    try:
        result.update(ok=True, raw=function())
    except Exception as error:
        # Exception text can contain credentials; retain class and errno only.
        result.update(ok=False, error=type(error).__name__, errno=getattr(error, 'errno', None))
    result['end_monotonic'] = time.monotonic()
    return result


def metrics():
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    deadline = time.monotonic() + 2
    with opener.open('http://127.0.0.1:9100/metrics', timeout=2) as stream:
        data = bytearray()
        while True:
            chunk = stream.read1(min(65536, SOURCE_LIMIT + 1 - len(data)))
            if time.monotonic() > deadline:
                raise TimeoutError('metrics_deadline')
            data.extend(chunk)
            if len(data) > SOURCE_LIMIT:
                raise ValueError('source_size_limit')
            if not chunk:
                break
    return data.decode('utf-8')


def sample(pid, exe, expected):
    verify(pid, exe, expected)
    p = PROC / str(pid)
    sources = {'metrics': source(metrics)}
    for name in ('stat', 'status', 'io', 'schedstat', 'cgroup'):
        sources['proc/' + name] = source(lambda name=name: bounded_read(p / name))
    for name in ('meminfo', 'stat', 'pressure/cpu', 'pressure/io', 'pressure/memory'):
        sources['host/' + name] = source(lambda name=name: bounded_read(PROC / name))
    groups = [line[3:] for line in sources['proc/cgroup'].get('raw', '').splitlines() if line.startswith('0::')]
    if len(groups) != 1:
        sources['cgroup/discovery'] = {'ok': False, 'error': 'unavailable_or_not_v2'}
    else:
        group = (CGROUP / groups[0].lstrip('/')).resolve()
        if group != CGROUP and CGROUP not in group.parents:
            raise RuntimeError('invalid_cgroup_path')
        while True:
            for name in ('cpu.stat', 'cpu.max', 'cpuset.cpus.effective', 'memory.current',
                         'memory.max', 'memory.high', 'memory.events', 'memory.stat',
                         'memory.swap.current', 'io.stat', 'cpu.pressure', 'io.pressure', 'memory.pressure'):
                key = 'cgroup/' + str(group.relative_to(CGROUP)) + '/' + name
                sources[key] = source(lambda group=group, name=name: bounded_read(group / name))
            if group == CGROUP:
                break
            group = group.parent
    verify(pid, exe, expected)
    return dict(utc=utc(), monotonic=time.monotonic(), identity=expected, sources=sources)


class Recorder:
    """Only signal the direct, unreaped perf child created here."""
    def __init__(self, out, pid, seconds, cap, target_identity=None):
        import resource
        self.path = out
        self.meta = dict(status='starting', start_utc=utc(), start_monotonic=time.monotonic(),
                         seconds=seconds, file_limit_bytes=cap, kind='cpu-clock', frequency=49,
                         target_identity=target_identity)
        self.process = None
        self.log = None
        write_json(out.with_suffix('.json'), self.meta)
        try:
            self.log = out.with_suffix('.log').open('xb')
            def limits():
                resource.setrlimit(resource.RLIMIT_FSIZE, (cap, cap))
            self.process = subprocess.Popen(
                ['/usr/bin/perf', 'record', '--clockid', 'mono', '--no-buildid-cache',
                 '-m', '128', '-e', 'cpu-clock', '-F', '49', '--call-graph', 'dwarf,8192',
                 '-p', str(pid), '-o', str(out), '--', 'sleep', str(seconds)],
                stdin=subprocess.DEVNULL, stdout=self.log, stderr=self.log,
                env={'PATH': '/usr/bin:/bin', 'LC_ALL': 'C'}, preexec_fn=limits,
                start_new_session=True)
        except BaseException as error:
            self.finish('launch_failed', type(error).__name__)
            raise

    def finish(self, reason=None, error=None):
        p = self.process
        try:
            if p is not None and p.poll() is None:
                p.send_signal(signal.SIGINT)
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()  # owned child only, never target PID or process group
                    p.wait(timeout=3)
            if self.log:
                self.log.close()
            if not reason:
                reason = 'complete' if p is not None and p.returncode == 0 else 'recorder_failed'
                with self.path.with_suffix('.log').open(errors='replace') as log:
                    if any(re.search(r'\bLOST\b|lost\s+\d+|is being ignored because', line, re.I) for line in log):
                        reason = 'loss_or_ignored_option'
        except BaseException as failure:
            reason, error = 'cleanup_failed', type(failure).__name__
            raise
        finally:
            if self.log:
                self.log.close()
            self.meta.update(status=reason, returncode=p.returncode if p else None, error=error,
                             end_utc=utc(), end_monotonic=time.monotonic())
            write_json(self.path.with_suffix('.json'), self.meta)


def disk_size(out):
    return sum(p.stat().st_size for p in out.iterdir() if p.is_file())


def run(args):
    out = Path(args.output)
    out.mkdir(mode=0o700)  # new only: no resume or overwrites
    manifest = dict(schema=1, status='starting', host=socket.gethostname(), start_utc=utc(),
                    interval_seconds=args.interval, duration_seconds=args.duration,
                    budget_bytes=args.budget_mib << 20, perf_enabled=args.enable_perf,
                    perf_every_seconds=args.perf_every, perf_seconds=args.perf_seconds,
                    perf_max=args.perf_max, perf_file_limit_bytes=args.perf_mib << 20,
                    samples=0, missing_sources=0, clock='CLOCK_MONOTONIC',
                    metrics_identity='operator-selected local endpoint; not PID-authenticated')
    recorder = None
    reason = 'failed'
    old_handlers = {}
    try:
        write_json(out / 'manifest.json', manifest)
        for sig in (signal.SIGINT, signal.SIGTERM):
            old_handlers[sig] = signal.signal(sig, lambda *_: (_ for _ in ()).throw(InterruptedError()))
        if socket.gethostname().split('.')[0] not in ('bm-eu-p1', 'bm-eu-a1'):
            raise RuntimeError('host_not_P1_or_A1')
        exe = Path(args.exe).resolve(strict=True)
        expected = identity(args.pid, exe)
        manifest.update(identity=expected, hz=os.sysconf('SC_CLK_TCK'), kernel=os.uname().release)
        manifest['tool_sha256'] = {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
                                   for name in ('profile-replay-night.py', 'profile-replay-capture.py')}
        revision = subprocess.check_output(['git', '-C', args.checkout, 'rev-parse', 'HEAD'],
                                           timeout=5, stderr=subprocess.DEVNULL, text=True).strip()
        dirty = subprocess.check_output(['git', '-C', args.checkout, 'status', '--porcelain'],
                                       timeout=5, stderr=subprocess.DEVNULL)
        if revision != args.expected_revision or dirty:
            raise RuntimeError('checkout_not_clean_expected_revision')
        manifest['checkout_revision'] = revision
        manifest['revision_binding'] = 'checkout assertion; exe inode match does not prove build revision'
        env_source = source(lambda: bounded_read(PROC / str(args.pid) / 'environ'))
        manifest['environment_available'] = env_source['ok']
        manifest['environment'] = {}
        for entry in env_source.get('raw', '').split('\0'):
            key, _, value = entry.partition('=')
            if key in ENV:
                manifest['environment'][key] = value if re.fullmatch(r'[0-9]{1,12}', value) else '<non-numeric omitted>'
        manifest['status'] = 'running'
        write_json(out / 'manifest.json', manifest)
        start = time.monotonic()
        deadline, due, perf_due, count = start + args.duration, start, start, 0
        budget = args.budget_mib << 20
        with (out / 'samples.jsonl').open('x') as stream:
            while time.monotonic() < deadline:
                now = time.monotonic()
                verify(args.pid, exe, expected)
                if recorder and (recorder.process.poll() is not None or now >= recorder.meta['start_monotonic'] + args.perf_seconds + 5):
                    recorder.finish('collector_timeout' if recorder.process.poll() is None else None)
                    perf_status = recorder.meta['status']
                    recorder = None
                    if perf_status != 'complete':
                        raise RuntimeError('perf_failed')
                if now >= due:
                    row = sample(args.pid, exe, expected)
                    row.update(sequence=manifest['samples'], scheduled_monotonic=due,
                               lateness_seconds=now-due, perf_active=recorder is not None)
                    payload = json.dumps(row, allow_nan=False) + '\n'
                    reserved = 2 * (args.perf_mib << 20) if recorder else 0
                    if disk_size(out) + len(payload.encode()) + reserved + RESERVE > budget:
                        reason = 'budget_exhausted'
                        break
                    stream.write(payload)
                    stream.flush()
                    manifest['samples'] += 1
                    manifest['missing_sources'] += sum(not s['ok'] for s in row['sources'].values())
                    due += args.interval
                    if due <= time.monotonic():
                        due = time.monotonic() + args.interval
                if args.enable_perf and recorder is None and count < args.perf_max and now >= perf_due and deadline-now > args.perf_seconds+10:
                    if disk_size(out) + 2 * (args.perf_mib << 20) + RESERVE >= budget:
                        reason = 'budget_exhausted'
                        break
                    verify(args.pid, exe, expected)
                    recorder = Recorder(out / ('cpu-%04d.data' % count), args.pid, args.perf_seconds, args.perf_mib << 20, expected)
                    count += 1
                    perf_due = now + args.perf_every
                time.sleep(min(.25, max(0, deadline-time.monotonic())))
            else:
                reason = 'complete'
    except BaseException as error:
        reason = 'interrupted' if isinstance(error, (InterruptedError, KeyboardInterrupt)) else 'failed'
        manifest['failure'] = dict(type=type(error).__name__, errno=getattr(error, 'errno', None))
        if isinstance(error, RuntimeError) and re.fullmatch('[A-Za-z0-9_]+', str(error)):
            manifest['failure']['code'] = str(error)
    finally:
        for sig in old_handlers:
            signal.signal(sig, signal.SIG_IGN)
        try:
            if recorder:
                recorder.finish('session_' + reason)
        except Exception as error:
            manifest['cleanup_failure'] = type(error).__name__
            reason = 'failed'
        manifest.update(status=reason, end_utc=utc(), end_monotonic=time.monotonic())
        try:
            write_json(out / 'manifest.json', manifest)
        finally:
            for sig, handler in old_handlers.items():
                signal.signal(sig, handler)
    print(json.dumps({'output': str(out), 'status': reason, 'samples': manifest['samples']}))
    return 0 if reason == 'complete' else 1


def finite(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError('must be finite and positive')
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pid', type=int, required=True)
    parser.add_argument('--exe', default='/home/bm/prototype/target/release/bm')
    parser.add_argument('--checkout', default='/home/bm/prototype')
    parser.add_argument('--expected-revision', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--duration', type=finite, default=43200)
    parser.add_argument('--interval', type=finite, default=15)
    parser.add_argument('--budget-mib', type=int, default=1024)
    parser.add_argument('--enable-perf', action='store_true')
    parser.add_argument('--perf-every', type=finite, default=3600)
    parser.add_argument('--perf-seconds', type=finite, default=10)
    parser.add_argument('--perf-max', type=int, default=12)
    parser.add_argument('--perf-mib', type=int, default=32)
    args = parser.parse_args()
    if not (args.pid > 1 and 1 <= args.interval <= 3600 and args.duration <= 86400
            and 8 <= args.budget_mib <= 16384 and 1 <= args.perf_seconds <= 30
            and args.perf_every >= 600 and 1 <= args.perf_max <= 24 and 1 <= args.perf_mib <= 128):
        parser.error('outside finite bounds; see ops/profile-replay-night.md')
    return run(args)


if __name__ == '__main__':
    sys.exit(main())
