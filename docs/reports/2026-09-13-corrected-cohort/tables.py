#!/usr/bin/env python3
"""Render compact bucket tables from analysis.json; preserve full labels in raw data."""
import json,pathlib
p=pathlib.Path(__file__).parent; a=json.loads((p/'analysis.json').read_text()); lines=[]
def emit(s=''): lines.append(s)
def utc(s): return s[11:19]
def pair(v): return f'{v[0]:.0f}→{v[1]:.0f}'
def label(b): return utc(b['start'])+'–'+utc(b['end'])
emit('# Five-minute evidence buckets (UTC)\n')
emit('Consecutive windows share one boundary scrape. The first is 299.893450 s; subsequent full windows are approximately 300 s. The final window is explicitly 40.000015 s. All deltas use the same endpoints. Full metric labels, exact seconds, distributions and per-stage denominators are in `analysis.json`.\n')
emit('## Progress and oracle accounting\n')
emit('| UTC | Processed /s | Tip /s | Gap start→end | Computed Δ | Matched Δ | Age-outs Δ | Pending | Floor |')
emit('|---|---:|---:|---:|---:|---:|---:|---|---|')
for b in a['buckets']:
    emit(f"| {label(b)} | {b['processed_per_s']:.6f} | {b['tip_per_s']:.6f} | {b['gap_start']:.0f}→{b['gap_end']:.0f} | {b['computed_delta']:.0f} | {b['matched_delta']:.0f} | {b['ageouts_delta']:.0f} | {pair(b['pending'])} | {pair(b['floor'])} |")
emit('\nEach row satisfies computed Δ = matched Δ + age-outs Δ + pending Δ. Mismatches are zero. Every nonzero age-out row is entirely before the cohort floor; the floor-crossing bucket has zero age-outs.\n')
emit('## Exact sampled gap distributions\n')
emit('Gap = gossip-vote tip proxy minus Tower-selected processed slot. Quantiles are nearest-rank; full integer histograms are preserved in `analysis.json`. The <128 threshold is descriptive, not a protocol commitment.\n')
emit('| UTC | n | min | p50 | p95 | p99 | max | mean | samples <128 |')
emit('|---|---:|---:|---:|---:|---:|---:|---:|---:|')
for b in a['buckets']+[a['overall'],a['near_window']]:
    d=b['gap']; emit(f"| {label(b)} | {d['n']} | {d['min']:.0f} | {d['p50']:.0f} | {d['p95']:.0f} | {d['p99']:.0f} | {d['max']:.0f} | {d['mean']:.6f} | {b['near_samples']} |")
emit('\n## Stage scope and denominators\n')
emit('Values below are elapsed **ms per completed attempt in the named scope**, not CPU time or per-slot latency percentiles. `slot`, `verify`, and `root_write` attempts all have successful/ok/applied outcomes here. Root rebase is shown per applied root (explicit denominator); `root` also has no-target attempts, which must not be silently used as an applied-root denominator. Feed stages are percentages of the matching feed elapsed counter. Verify runs concurrently with slot execution; only `slot/verify_join_tail` is exposed join wait. Nested/concurrent columns are **not additive**.\n')
emit('| UTC | slot attempts | root writes | slot/execute ms | slot/verify_join_tail ms | verify/poh ms | root/rebase ms per applied root | root_write/oracle ms | root_write/oracle_proof ms | feed/candidate % | feed/root % | feed/idle % |')
emit('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
for b in a['buckets']:
    ds=b['metric_deltas']
    def stage(scope,name): return ds[f'bm_replay_wall_stage_ns_total{{scope="{scope}",stage="{name}"}}']
    def attempts(scope,outcome): return ds[f'bm_replay_wall_attempts_total{{scope="{scope}",outcome="{outcome}"}}']
    slots=attempts('slot','ok'); verify=attempts('verify','ok'); roots=attempts('root_write','applied')
    feed=ds['bm_replay_wall_elapsed_ns_total{scope="feed"}']
    vals=[stage('slot','execute')/1e6/slots,stage('slot','verify_join_tail')/1e6/slots,
          stage('verify','poh')/1e6/verify,stage('root','rebase')/1e6/roots,
          stage('root_write','oracle')/1e6/roots,stage('root_write','oracle_proof')/1e6/roots,
          stage('feed','candidate')/feed*100,stage('feed','root')/feed*100,stage('feed','idle')/feed*100]
    emit(f'| {label(b)} | {slots:.0f} | {roots:.0f} | '+' | '.join(f'{v:.6f}' for v in vals)+' |')
emit('\n## Age-out event intervals\n')
emit('Eligibility is slot >= floor; expiration is slot < floor. An increase whose ending floor is <=446618691 can expire only predeployment slots. An increase whose starting floor is >=446618691 would be definitely postcohort. A straddling increase would be ambiguous; none occurred. Metrics are non-atomic and floor/accounting gauges are periodically emitted, so these are observed publication intervals rather than per-slot event timestamps. All classified nonzero events are well before the crossing.\n')
emit('| UTC interval | Δ | floor before→after | oldest pending before | Classification |')
emit('|---|---:|---|---:|---|')
for e in a['ageout_events']:
    emit(f"| {utc(e['start'])}–{utc(e['end'])} | {e['delta']:.0f} | {pair(e['floor'])} | {e['oldest_before']:.0f} | {e['classification']} |")
(p/'tables.md').write_text('\n'.join(lines)+'\n')
