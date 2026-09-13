#!/usr/bin/env python3
"""Verify the immutable raw archive against its remote and per-file SHA-256s."""
import hashlib
import json
from pathlib import Path
import tarfile

ROOT = Path(__file__).resolve().parent
ARCHIVE = ROOT / 'p1-transition-20260913-raw.tar.gz'
EXPECTED = '870896384465d721a8a33a2a7134efe0f26eabf624787c3960a0855d64b02b0d'


def digest(stream):
    h = hashlib.sha256()
    while chunk := stream.read(1024 * 1024):
        h.update(chunk)
    return h.hexdigest()


with ARCHIVE.open('rb') as stream:
    archive_hash = digest(stream)
assert archive_hash == EXPECTED, (archive_hash, EXPECTED)
actual = {}
expected = {}
selected = {}
keep = {'summary.json', 'cpu-analysis.json', 'scheduler-joint-analysis.json',
        'smaps-summary-000.json', 'smaps-summary-060.json', 'smaps-summary-120.json',
        'series.csv', 'cpu.svg', 'sampling-manifest.json', 'perf-preflight.json',
        'checkout-clean-restored.json'}
with tarfile.open(ARCHIVE, 'r|gz') as archive:
    for entry in archive:
        if not entry.isfile():
            continue
        stream = archive.extractfile(entry)
        assert stream is not None
        name = Path(entry.name)
        if name.name == 'SHA256SUMS':
            content = stream.read()
            for line in content.decode().splitlines():
                checksum, relative = line.split('  ', 1)
                expected[str(name.parent / relative)] = checksum
            actual[entry.name] = hashlib.sha256(content).hexdigest()
        elif name.name in keep:
            content = stream.read()
            actual[entry.name] = hashlib.sha256(content).hexdigest()
            selected[name.name] = content
        else:
            actual[entry.name] = digest(stream)
assert expected
assert all(actual.get(k) == v for k, v in expected.items())
assert set(actual) - set(expected) == {
    'p1-transition-20260913T0036Z/SHA256SUMS',
    'p1-transition-perf-20260913T0037Z/SHA256SUMS',
}
for name, content in selected.items():
    (ROOT / name).write_bytes(content)
cpu = json.loads(selected['cpu-analysis.json'])
scheduler = json.loads(selected['scheduler-joint-analysis.json'])
compact = {
    'cpu': {k: v for k, v in cpu.items() if k != 'stacks'},
    'scheduler': {k: v for k, v in scheduler.items()
                  if k not in ('timeline', 'blocked_stacks')},
}
(ROOT / 'profile-summary.json').write_text(json.dumps(compact, indent=2) + '\n')
result = {'archive': ARCHIVE.name, 'sha256': archive_hash,
          'archive_bytes': ARCHIVE.stat().st_size,
          'verified_source_files': len(expected), 'all_file_hashes_match': True}
(ROOT / 'verification.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result, indent=2))
