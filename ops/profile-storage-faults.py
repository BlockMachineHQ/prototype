#!/usr/bin/env python3
"""Classify a bounded major-fault capture by stable store mapping tier."""
import argparse
import bisect
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import subprocess


def lookup(ranges, starts, address):
    index = bisect.bisect_right(starts, address) - 1
    if index >= 0 and address < ranges[index][1]:
        return ranges[index][2]
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('name')
    args = parser.parse_args()
    directory, name = args.directory, args.name
    if directory.parent != Path('/home/bm/.blockmachine/logs') or not re.fullmatch(r'faults-\d{6}', name):
        parser.error('require a named fault capture in the normal logs directory')
    record = json.loads((directory / (name + '.json')).read_text())
    log = (directory / (name + '.log')).read_text()
    if record['returncode'] or record['bound_stop'] or record['unsupported_option'] or re.search(r'lost \d+ chunks', log, re.I):
        raise RuntimeError('invalid recording')
    maps = json.loads((directory / (name + '-ranges.json')).read_text())
    starts = {}
    for side, ranges in maps.items():
        if not ranges or any(start >= end for start, end, _ in ranges) or any(a[1] > b[0] for a, b in zip(ranges, ranges[1:])):
            raise RuntimeError('invalid mapping ranges')
        starts[side] = [entry[0] for entry in ranges]
    result = subprocess.run(['sudo', '-n', 'perf', 'script', '-G', '--ns', '-i', str(directory / (name + '.data')),
                             '-F', 'comm,pid,tid,time,event,addr'], capture_output=True, text=True, timeout=60)
    if result.returncode or re.search(r'\b(?:LOST|lost \d+)\b', result.stderr):
        raise RuntimeError('fault decode failed: ' + result.stderr)
    pattern = re.compile(r'^\s*(.*?)\s+(\d+)/(\d+)\s+(\d+)\.(\d+):\s+major-faults:\s+([0-9a-f]+)\s*$')
    counts = Counter()
    roles = defaultdict(Counter)
    times = []
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        match = pattern.match(line)
        if not match:
            raise RuntimeError('unparsed fault event: ' + line)
        comm, pid, tid, seconds, fraction, address = match.groups()
        if int(pid) != record['start']['pid']:
            raise RuntimeError('unexpected process in capture')
        address = int(address, 16)
        before = lookup(maps['before'], starts['before'], address)
        after = lookup(maps['after'], starts['after'], address)
        kind = before if before is not None and before == after else 'unmapped_or_changed'
        role = 'execution_pool' if comm.startswith('bmReplayExec') else comm
        counts[kind] += 1
        roles[role][kind] += 1
        times.append(int(seconds) * 10**9 + int(fraction.ljust(9, '0')))
    if not times:
        raise RuntimeError('empty capture')
    digest = subprocess.check_output(['sudo', '-n', 'sha256sum', str(directory / (name + '.data'))], text=True).split()[0]
    summary = dict(capture=name, source_sha256=digest, events=sum(counts.values()),
                   sample_span_seconds=(max(times) - min(times)) / 1e9,
                   tiers=dict(counts), roles={role: dict(values) for role, values in roles.items()},
                   mapping_ranges={side: len(ranges) for side, ranges in maps.items()},
                   limits='Fault counts, not I/O bytes or wait duration. Tier requires agreement between before/after mapping ranges; unmapped/changed addresses withheld.')
    with (directory / (name + '-summary.json')).open('x') as stream:
        json.dump(summary, stream, indent=2)
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    assert lookup([[0, 10, 'index'], [10, 20, 'data']], [0, 10], 9) == 'index'
    assert lookup([[0, 10, 'index'], [10, 20, 'data']], [0, 10], 10) == 'data'
    assert lookup([[0, 10, 'index'], [10, 20, 'data']], [0, 10], 20) is None
    main()
