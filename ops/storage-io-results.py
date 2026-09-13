#!/usr/bin/env python3
"""Summarize isolated I/O results with host-wide Linux disk-sector deltas."""
import argparse
import json
from pathlib import Path


def sectors(text, device):
    for line in text.splitlines():
        fields = line.split()
        if len(fields) >= 14 and fields[2] == device:
            counters = [int(value) for value in fields[3:]]
            return counters[2], counters[6]
    raise ValueError('missing selected device')


def summarize(directory, device):
    rows = []
    identities = set()
    for path in directory.glob('io-shape-*.json'):
        data = json.loads(path.read_text())
        if data['returncode'] != 0 or data['measurement']['verification'] != 'passed':
            raise ValueError('failed case: ' + str(path))
        identities.add((data['source_diff_sha256'], data['executable_sha256'], data['trace_sha256']))
        before = sectors(data['before']['diskstats'], device)
        after = sectors(data['after']['diskstats'], device)
        delta = [end - start for start, end in zip(before, after)]
        if min(delta) < 0:
            raise ValueError('device counters reset')
        rows.append(dict(case=path.stem, start=data['start'],
                         host_read_bytes=delta[0] * 512, host_write_bytes=delta[1] * 512,
                         **data['measurement']))
    if not rows or len(identities) != 1:
        raise ValueError('require cases with one exact source/binary/input identity')
    return dict(device=device, source_identity=list(identities.pop()),
                cases=sorted(rows, key=lambda row: row['start']),
                limits='Disk deltas are host-wide sectors times512; include metadata/journal/background activity. Timed surfaces differ and are not replay throughput.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--device', default='vda')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    assert sectors('254 0 vda 1 0 2 0 3 0 4 0 0 0 0', 'vda') == (2, 4)
    result = json.dumps(summarize(args.directory, args.device), indent=2) + '\n'
    if args.output:
        with args.output.open('x') as stream:
            stream.write(result)
    print(result, end='')
