#!/usr/bin/env python3
"""Run an isolated D1 write-shape case and retain its exact provenance."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('mode', choices=('store', 'direct'))
parser.add_argument('name')
parser.add_argument('--depth', type=int, default=32)
args = parser.parse_args()
if os.uname().nodename != 'bm-eu-d1':
    raise RuntimeError('This experiment is explicitly selected for D1')
base = Path('/home/bm/prototype-storage-io-bench')
logs = Path('/home/bm/.blockmachine/logs')
output = logs / args.name
trace = logs / 'storage-writes-20260912-1.bin'
executable = base / 'target/release/examples/write_shape_io'
if output.parent != logs or output.exists() or not logs.is_dir():
    raise RuntimeError('Require a new direct child of the normal logs directory')
if subprocess.run(['pgrep', '-x', 'bm'], capture_output=True).returncode != 1:
    raise RuntimeError('Stop replay before the isolated timing experiment')

def git(*args):
    return subprocess.check_output(['git', '-C', str(base), *args])

def resources():
    return {name: Path('/proc', name).read_text() for name in ('meminfo', 'diskstats', 'stat')}

diff = git('diff', 'HEAD', '--binary')
record = dict(host=os.uname().nodename, kernel=os.uname().release,
              revision=git('rev-parse', 'HEAD').decode().strip(),
              status=git('status', '--short').decode(), source_diff=diff.decode(),
              source_diff_sha256=hashlib.sha256(diff).hexdigest(),
              executable_sha256=hashlib.sha256(executable.read_bytes()).hexdigest(),
              trace_sha256=hashlib.sha256(trace.read_bytes()).hexdigest(),
              start=datetime.now(timezone.utc).isoformat(), before=resources())
command = [str(executable), str(trace), str(output), args.mode, str(args.depth)]
environment = os.environ.copy()
environment.pop('BM_STORAGE_WRITE_TRACE', None)
result = subprocess.run(command, capture_output=True, text=True, env=environment, timeout=180)
record.update(command=command, returncode=result.returncode, stdout=result.stdout,
              stderr=result.stderr, end=datetime.now(timezone.utc).isoformat(), after=resources())
if result.returncode == 0:
    record['measurement'] = json.loads(result.stdout)
# Preserve evidence outside the synthetic store, including a failed case.
with (logs / (args.name + '.json')).open('x') as stream:
    json.dump(record, stream, indent=2)
print(json.dumps({key: record[key] for key in ('command', 'returncode', 'start', 'end')}, indent=2))
print(result.stdout, end='')
print(result.stderr, end='')
if result.returncode:
    raise SystemExit(result.returncode)
