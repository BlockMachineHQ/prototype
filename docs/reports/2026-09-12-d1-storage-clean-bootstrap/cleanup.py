#!/usr/bin/env python3
"""Task-specific destructive D1 cleanup explicitly authorized by the operator.

Requires the already verified clean stop and exact source identities. Preserves
compact evidence outside the directories removed. This is dated evidence, not
standing authorization or a general host-cleaning tool.
"""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

HOME = Path('/home/bm')
ROOT = HOME / '.blockmachine'
CHECKOUT = HOME / 'prototype'
BENCH = HOME / 'prototype-storage-io-bench'
RUNTIME_HASH = 'fdd5245e6d872896f6c1763f0c4eae707c37f02bf5f0335af91fc7211e7a4cf0'
BENCH_HASH = 'bc4abe534350b147865598de6ddd3ad9a39c2cf08878f25547b8be5cd01acbff'


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def snapshot():
    return dict(utc=datetime.now(timezone.utc).isoformat(),
                df=command('df', '-B1', '/', '/tmp'),
                memory=Path('/proc/meminfo').read_text())


if os.uname().nodename != 'bm-eu-d1' or os.getuid() != (HOME.stat().st_uid):
    raise RuntimeError('unexpected host/user')
if subprocess.run(['pgrep', '-x', 'bm|cargo|rustc|perf|write_shape_io|yello-diff|yello_diff'], capture_output=True).returncode != 1:
    raise RuntimeError('a replay/test/build/profile process remains')
patches = {}
for checkout, expected in [(CHECKOUT, RUNTIME_HASH), (BENCH, BENCH_HASH)]:
    patch = subprocess.check_output(['git', '-C', str(checkout), 'diff', 'HEAD', '--binary'])
    if hashlib.sha256(patch).hexdigest() != expected:
        raise RuntimeError(f'source changed: {checkout}')
    patches[checkout.name] = patch

db = ROOT / 'ledger/extracted/db'
if (db / 'delta/dirty').exists():
    raise RuntimeError('clean-stop evidence contradicted by dirty marker')
with (db / 'state.bin').open('rb') as stream:
    header = stream.read(60)
if len(header) != 60 or header[:8] != b'BMSTAT10':
    raise RuntimeError('unexpected clean checkpoint header')

stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
archive = ROOT / 'evidence' / ('storage-cleanup-' + stamp)
archive.mkdir(parents=True, exist_ok=False)
record = dict(before=snapshot(), archive=str(archive),
              checkpoint_slot=int.from_bytes(header[12:20], 'little'),
              checkpoint_header_hex=header.hex(),
              checkpoint_bytes=(db / 'state.bin').stat().st_size,
              source_hashes=dict(runtime=RUNTIME_HASH, benchmark=BENCH_HASH),
              removed=[], preserved=[])
for name, patch in patches.items():
    (archive / (name + '.patch')).write_bytes(patch)

logs = ROOT / 'logs'
for path in sorted(logs.iterdir()):
    if path.is_symlink():
        raise RuntimeError(f'unclassified symlink: {path}')
    if path.is_file() and path.suffix == '.json':
        shutil.copy2(path, archive / path.name)
        record['preserved'].append(str(path))
    elif path.is_file() and path.name.startswith('bm-') and path.suffix == '.log':
        with path.open('rb') as stream:
            stream.seek(max(0, path.stat().st_size - 65536))
            (archive / (path.name + '.last64k')).write_bytes(stream.read())
    elif path.is_dir() and path.name.startswith('profile-'):
        dest = archive / path.name
        dest.mkdir()
        for item in path.iterdir():
            if item.is_file() and item.suffix in ('.json', '.log') and item.stat().st_size <= 1 << 20:
                shutil.copy2(item, dest / item.name)
                record['preserved'].append(str(item))
    elif not (path.is_dir() and path.name.startswith('io-shape-')) and path.name != 'storage-writes-20260912-1.bin':
        raise RuntimeError(f'unclassified log artifact: {path}')

targets = [ROOT / 'ledger', ROOT / 'snapshots', logs,
           CHECKOUT / 'target/debug', CHECKOUT / 'target/tmp',
           HOME / 'yello-diff/target']
for path in Path('/tmp').iterdir():
    match = re.fullmatch(r'bm-(?:observer-test|replay-driver-stakes-test)-(\d+)-\d+-\d+', path.name)
    poller = re.fullmatch(r'(\d+)-\d+-bm_parity_poller(?:_match)?\.ndjson', path.name)
    if match or poller:
        pid = (match or poller)[1]
        if path.is_symlink() or path.stat().st_uid != os.getuid() or Path('/proc', pid).exists():
            raise RuntimeError(f'test artifact is not proven stale: {path}')
        targets.append(path)

for path in targets:
    if not path.exists():
        continue
    if path.is_symlink() or path.resolve() != path or path.is_mount():
        raise RuntimeError(f'unsafe deletion target: {path}')
    allocated = int(command('du', '-sx', '-B1', str(path)).split()[0])
    entry = dict(path=str(path), allocated_bytes=allocated)
    record['removed'].append(entry)
    # Write the selected inventory before each operation so an interruption is
    # recoverable from evidence rather than an inferred completed cleanup.
    (archive / 'cleanup.json').write_text(json.dumps(record, indent=2) + '\n')
    if path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink()
    entry['completed'] = True
    print(json.dumps(entry), flush=True)

allocated = int(command('du', '-sx', '-B1', str(BENCH)).split()[0])
subprocess.run(['git', '-C', str(CHECKOUT), 'worktree', 'remove', '--force', str(BENCH)], check=True)
record['removed'].append(dict(path=str(BENCH), allocated_bytes=allocated, completed=True,
                              source_preserved_locally=True))
logs.mkdir()
os.sync()
record['after'] = snapshot()
(archive / 'cleanup.json').write_text(json.dumps(record, indent=2) + '\n')
print(json.dumps(dict(archive=str(archive), before=record['before']['df'], after=record['after']['df']), indent=2))
