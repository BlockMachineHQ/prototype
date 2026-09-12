#!/usr/bin/env python3
"""Offline interval-quality comparison; arbitrary CPU profile decoding via analyzer."""
import argparse
import contextlib
from collections import Counter
import importlib.util
import json
import math
from pathlib import Path
import re


def sibling(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


capture = sibling('profile-replay-capture')
SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*(?:\{(?:[^"{}]|"(?:\\.|[^"\\])*")*\})?)\s+(\S+)(?:\s+(\S+))?$')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')
SLOT = 'bm_replay_shadow_processed_slot'


def parse_metrics(text):
    result = {}
    for line in text.splitlines():
        if not line.strip() or line.startswith('#'):
            continue
        match = SAMPLE.fullmatch(line)
        if not match or match[3] is not None:
            raise ValueError('malformed_or_explicit_timestamp')
        key, value = match[1], float(match[2])
        # Prometheus permits NaN and +/-Inf. Preserve them here; interval
        # accounting excludes only affected series, never unrelated measurements.
        if '{' in key:
            name, labels = key.split('{', 1)
            pairs = LABEL.findall(labels[:-1])
            if LABEL.sub('', labels[:-1]).replace(',', '').strip():
                raise ValueError('malformed_labels')
            if len({k for k, _ in pairs}) != len(pairs):
                raise ValueError('duplicate_label')
            key = name + '{' + ','.join(k + '="' + v + '"' for k, v in sorted(pairs)) + '}'
        if key in result:
            raise ValueError('duplicate_series')
        result[key] = value
    return result


def midpoint(source):
    return (source['start_monotonic'] + source['end_monotonic']) / 2


def interval(a, b, expected_interval, hz):
    result = dict(start=a['utc'], end=b['utc'], quality=[], metric_deltas={}, wall_ms_per_advanced_slot={})
    result['missing_sources'] = sorted(k for k in a['sources'].keys() | b['sources'].keys()
                                       if not a['sources'].get(k, {}).get('ok') or not b['sources'].get(k, {}).get('ok'))
    if a['identity'] != b['identity']:
        result['quality'].append('identity_changed')
        return result
    for name, parse in (('metrics', parse_metrics), ('proc/stat', capture.parse_stat)):
        sa, sb = a['sources'].get(name, {}), b['sources'].get(name, {})
        if not sa.get('ok') or not sb.get('ok'):
            result['quality'].append(name + ':missing')
            continue
        seconds = midpoint(sb) - midpoint(sa)
        result[name + '_seconds'] = seconds
        if seconds <= 0 or seconds > expected_interval * 1.5:
            result['quality'].append(name + ':interval_gap_or_nonmonotonic')
            continue
        if max(sa['end_monotonic'] - sa['start_monotonic'], sb['end_monotonic'] - sb['start_monotonic']) > expected_interval / 2:
            result['quality'].append(name + ':wide_read_window')
            continue
        try:
            ma, mb = parse(sa['raw']), parse(sb['raw'])
        except (ValueError, KeyError, IndexError):
            result['quality'].append(name + ':parse_failure')
            continue
        if name == 'proc/stat':
            if ma['starttime'] != mb['starttime']:
                result['quality'].append('proc/stat:identity_changed')
                continue
            deltas = {k: mb[k]-ma[k] for k in ('utime', 'stime', 'minflt', 'majflt')}
            if any(v < 0 for v in deltas.values()):
                result['quality'].append('proc/stat:reset')
                continue
            result['proc_deltas'] = deltas
            result['cpu_cores'] = (deltas['utime'] + deltas['stime']) / hz / seconds
            continue
        result['missing_series'] = sorted(ma.keys() ^ mb.keys())
        result['nonfinite_series'] = sorted(k for k in ma.keys() | mb.keys()
                                           if (k in ma and not math.isfinite(ma[k]))
                                           or (k in mb and not math.isfinite(mb[k])))
        result['unavailable_series'] = sorted(set(result['missing_series']) | set(result['nonfinite_series']))
        ma = {k: v for k, v in ma.items() if math.isfinite(v)}
        mb = {k: v for k, v in mb.items() if math.isfinite(v)}
        deltas = {k: mb[k]-ma[k] for k in ma.keys() & mb.keys() if k.split('{')[0].endswith('_total')}
        result['reset_series'] = sorted(k for k, v in deltas.items() if v < 0)
        if result['reset_series']:
            result['quality'].append('metrics:counter_reset')
            continue  # no bridging a detected exporter reset
        result['metric_deltas'] = deltas
        if SLOT not in ma or SLOT not in mb:
            result['quality'].append('metrics:processed_slot_missing')
            continue
        advance = mb[SLOT] - ma[SLOT]
        if advance < 0:
            result['quality'].append('metrics:processed_slot_regressed')
            result['metric_deltas'] = {}
            continue
        result.update(advanced=advance, slots_per_second=advance/seconds,
                      processed_start=ma[SLOT], processed_end=mb[SLOT])
        for key, delta in deltas.items():
            if key.startswith('bm_replay_wall_stage_ns_total{'):
                # Exact canonical label set retains scope/stage and any other
                # dimensions. Never sum overlapping worker/feed/root scopes.
                result['wall_ms_per_advanced_slot'][key] = delta / 1e6 / advance if advance > 0 else None
    return result


def summarize(directory):
    manifest = json.loads((directory / 'manifest.json').read_text())
    quality = Counter()
    intervals = []
    previous = None
    missing = Counter()
    sample_file = directory / 'samples.jsonl'
    if not sample_file.exists():
        quality['samples_file_missing'] += 1
    with sample_file.open() if sample_file.exists() else contextlib.nullcontext([]) as stream:
        for line in stream:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                quality['invalid_or_partial_jsonl_record'] += 1
                previous = None
                continue
            if not isinstance(row, dict) or not all(k in row for k in ('utc', 'identity', 'sources')):
                quality['invalid_or_partial_jsonl_record'] += 1
                previous = None
                continue
            missing.update(k for k, v in row['sources'].items() if not v['ok'])
            if previous:
                item = interval(previous, row, manifest['interval_seconds'], manifest['hz'])
                intervals.append(item)
                quality.update(item['quality'])
            previous = row
    good = [i for i in intervals if 'advanced' in i]
    seconds = sum(i['metrics_seconds'] for i in good)
    wall = {}
    unavailable = Counter(k for i in intervals for k in i.get('unavailable_series', []))
    for key in sorted({k for i in good for k in i['wall_ms_per_advanced_slot']}):
        selected = [i for i in good if key in i['wall_ms_per_advanced_slot']]
        advance = sum(i['advanced'] for i in selected)
        wall[key] = dict(ms_per_advanced_slot=sum(i['metric_deltas'][key] for i in selected)/1e6/advance if advance else None,
                         advanced=advance, covered_seconds=sum(i['metrics_seconds'] for i in selected))
    return dict(directory=str(directory), manifest=manifest, quality=dict(quality), missing_sources=dict(missing),
                unavailable_series=dict(unavailable),
                valid_metrics_seconds=seconds, valid_metrics_intervals=len(good),
                slots_per_second=sum(i['advanced'] for i in good)/seconds if seconds else None,
                wall=wall, intervals=intervals)


def decode_cpu(path, metadata):
    analyzer = sibling('profile-replay-analyze')
    meta = json.loads(metadata.read_text())
    legacy_complete = ('status' not in meta and meta.get('returncode') == 0
                       and not meta.get('bound_stop') and not meta.get('unsupported_option')
                       and 'start' in meta and 'end' in meta)
    if meta.get('status') != 'complete' and not legacy_complete:
        raise ValueError('profile_not_complete')
    log = path.with_suffix('.log').read_text()
    if re.search(r'\bLOST\b|lost\s+\d+|is being ignored because', log, re.I):
        raise ValueError('profile_loss_or_ignored_option')
    events, warnings = analyzer.perf_script(path, cpu=True, privileged=False)
    if any(e['event'] != 'cpu-clock' for e in events):
        raise ValueError('not_cpu_clock_profile')
    target = meta.get('target_identity') or meta.get('start', {})
    if target and any(e['pid'] != target['pid'] for e in events):
        raise ValueError('unexpected_profile_pid')
    start = meta.get('start_monotonic', meta.get('start', {}).get('monotonic'))
    end = meta.get('end_monotonic', meta.get('end', {}).get('monotonic'))
    if start is None or end is None or any(not start <= e['t']/1e9 <= end for e in events):
        raise ValueError('profile_outside_metadata_envelope')
    analyzer.demangle(events)
    return dict(metadata=meta, warnings=warnings, cpu=analyzer.cpu_profile(events, []),
                limits='Sampled CPU only; no scheduler/waste inference or matched proc census. Thread names are sampled, not lifetime-verified.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='mode', required=True)
    compare = sub.add_parser('compare')
    compare.add_argument('directories', nargs='+', type=Path)
    cpu = sub.add_parser('cpu')
    cpu.add_argument('profile', type=Path)
    cpu.add_argument('--metadata', type=Path, required=True)
    args = parser.parse_args()
    if args.mode == 'cpu':
        result = decode_cpu(args.profile, args.metadata)
    else:
        result = dict(runs=[summarize(p) for p in args.directories],
                      limits='Independent observation windows, not paired experiments. Rates use each source midpoint interval; no cross-host monotonic subtraction. Wall series stay separated by all labels, including scope. Missing/reset/gapped intervals are excluded, not zero-filled; undetectable reset-and-catch-up remains possible. Cgroup counters include other members. No waste, causality or speedup claim.')
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
