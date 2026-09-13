#!/usr/bin/env python3
"""Validate and summarize bounded BMWRITE1 rooted-write shape captures."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import struct


def decode(raw):
    if len(raw) > 16 * 1024 * 1024 or raw[:8] != b'BMWRITE1':
        raise ValueError('invalid size or magic')
    position = 8

    def take(length):
        nonlocal position
        end = position + length
        if end > len(raw):
            raise ValueError('truncated capture')
        value = raw[position:end]
        position = end
        return value

    frames = []
    while True:
        tag = take(1)[0]
        if tag == 0:
            count, = struct.unpack('<I', take(4))
            if count != len(frames) or position != len(raw):
                raise ValueError('invalid footer or trailing data')
            return frames
        if tag != 1 or len(frames) >= 256:
            raise ValueError('invalid frame tag or count')
        slot, writes, deletes = struct.unpack('<QII', take(16))
        if writes * 41 + deletes * 32 > len(raw) - position:
            raise ValueError('declared frame exceeds capture')
        changes = []
        for _ in range(writes):
            key = take(32)
            length, live = struct.unpack('<QB', take(9))
            if live not in (0, 1):
                raise ValueError('invalid live flag')
            changes.append((key, length, bool(live)))
        removed = [take(32) for _ in range(deletes)]
        frames.append((slot, changes, removed))


def summarize(raw):
    frames = decode(raw)
    lengths = Counter()
    keys = set()
    repeated = 0
    deletes = 0
    zero_writes = 0
    for _, writes, removed in frames:
        deletes += len(removed)
        for key, length, live in writes:
            if not live:
                zero_writes += 1
                continue
            repeated += key in keys
            keys.add(key)
            lengths[length] += 1
    count = sum(lengths.values())
    encoded_bytes = sum((length + 64) * n for length, n in lengths.items())
    aligned_bytes = sum(((length + 64 + 4095) // 4096 * 4096) * n for length, n in lengths.items())
    return dict(sha256=hashlib.sha256(raw).hexdigest(), capture_bytes=len(raw),
                frames=len(frames), first_slot=frames[0][0] if frames else None,
                last_slot=frames[-1][0] if frames else None,
                live_writes=count, unique_written_keys=len(keys), repeated_live_writes=repeated,
                explicit_deletes=deletes, zero_lamport_writes=zero_writes,
                encoded_write_bytes=encoded_bytes,
                dedicated_writes=sum(n for length, n in lengths.items() if length + 64 > 1 << 20),
                unpacked_4k_aligned_write_bytes=aligned_bytes,
                unpacked_4k_padding_ratio=aligned_bytes / encoded_bytes if encoded_bytes else None,
                most_frequent_data_lengths=lengths.most_common(20),
                limits='Rooted write shapes only; no account contents, pre-existing delta residency, reads, or execution dependencies. Padding is modeled, not measured disk I/O.')


def coalescing_model(raw):
    frames = decode(raw)
    models = []
    for window in (1, 2, 4, 8, 16, 32, 120):
        pending = {}
        bytes_pending = 0
        peak = 0
        writes = 0
        packed_bytes = 0
        updates = 0
        for index, (_, changes, deletes) in enumerate(frames):
            for key in deletes:
                bytes_pending -= pending.get(key, 0)
                pending[key] = 0  # retain the index/tombstone update
            for key, length, live in changes:
                bytes_pending -= pending.get(key, 0)
                pending[key] = length + 64 if live else 0
                bytes_pending += pending[key]
            peak = max(peak, bytes_pending)
            if (index + 1) % window == 0 or index + 1 == len(frames):
                writes += bytes_pending
                packed_bytes += (bytes_pending + 4095) // 4096 * 4096
                updates += len(pending)
                pending.clear()
                bytes_pending = 0
        models.append(dict(roots_per_window=window, encoded_bytes=writes,
                           packed_4k_bytes=packed_bytes, index_updates=updates,
                           peak_pending_encoded_bytes=peak))
    return dict(trace_sha256=hashlib.sha256(raw).hexdigest(), models=models,
                limits='Modeled superseded-write elimination only. Excludes index bytes, allocator/cleaning traffic and metadata memory. Changes when backing writes complete; requires authoritative bounded dirty state and per-record modification slots. Not a runtime policy or measured speedup.')


def self_test():
    header = b'BMWRITE1'
    frame = b'\1' + struct.pack('<QII', 42, 1, 1) + b'a' * 32 + struct.pack('<QB', 100, 1) + b'b' * 32
    raw = header + frame + b'\0' + struct.pack('<I', 1)
    summary = summarize(raw)
    assert summary['live_writes'] == 1 and summary['encoded_write_bytes'] == 164
    assert summary['explicit_deletes'] == 1 and summary['first_slot'] == 42
    repeated = coalescing_model(header + frame + frame + b'\0' + struct.pack('<I', 2))['models']
    assert repeated[0]['encoded_bytes'] == 328 and repeated[1]['encoded_bytes'] == 164
    deleted = b'\1' + struct.pack('<QII', 43, 0, 1) + b'a' * 32
    removed = coalescing_model(header + frame + deleted + b'\0' + struct.pack('<I', 2))['models'][1]
    assert removed['encoded_bytes'] == 0 and removed['peak_pending_encoded_bytes'] == 164
    for bad in (raw[:-1], raw + b'X', header + frame, header + b'\2', header + b'\0' + struct.pack('<I', 2)):
        try:
            decode(bad)
        except ValueError:
            pass
        else:
            raise AssertionError('accepted malformed capture')
    print('Passed: shape accounting, truncation, trailing bytes, tags and footer validation')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', nargs='?', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--coalescing', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        self_test()
    else:
        if args.trace is None or args.trace.stat().st_size > 16 * 1024 * 1024:
            parser.error('require a trace no larger than 16 MiB')
        analyze = coalescing_model if args.coalescing else summarize
        result = json.dumps(analyze(args.trace.read_bytes()), indent=2) + '\n'
        if args.output:
            with args.output.open('x') as stream:
                stream.write(result)
        print(result, end='')
