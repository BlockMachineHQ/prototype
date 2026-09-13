#!/usr/bin/env python3
"""Verify completed observation accounting, identity, boundaries, and export hashes."""
import hashlib,json,pathlib
p=pathlib.Path(__file__).parent
a=json.loads((p/'analysis.json').read_text()); h=json.loads((p/'handoff-final.json').read_text())
assert a['end']['reason']=='floor_and_near_tip_gates'
assert a['last']['metrics']['bm_bankhash_oracle_floor_slot']==446620691
assert a['near_runs'][-1]['seconds']>=900 and a['near_runs'][-1]['gap']['max']<128
assert a['samples']==369 and a['sample_interval']['max']<7.5
assert a['accounting_residual_histogram']=={'0.0':369}
assert a['overall']['frozen']['histogram']=={'32.0':369}
assert all(e['classification']=='predeployment' and e['floor'][1]<=446618691 for e in a['ageout_events'])
assert sum(e['delta'] for e in a['ageout_events'])==8
assert all(v==0 for v in a['error_metric_max'].values())
assert a['log_counts'].get('error_or_fatal',0)==0 and not h['log_tail_errors']
for b in a['buckets']:
    assert b['computed_delta']==b['matched_delta']+b['ageouts_delta']+b['pending'][1]-b['pending'][0]
for ident in [a['identity']['identity'],a['end']['identity'],h]:
    assert ident['pid']==2822765 and ident['revision']=='32329a29c4ab5b6fc9c675f6402c6256fc03b764'
    assert not ident['worktree'] and not ident['wait_env']
assert h['stat_start_ticks']==a['identity']['identity']['start_ticks']==a['end']['identity']['start_ticks']
assert h['sha256']==a['identity']['identity']['sha256']=='e174dcf03ffb31b8b52569f8ba3bbcadff3be7a21a3348bbd7ee26dd87983dd6'
expected={'samples.jsonl':'162d8ba837bc1b43dc4f88e1f93c73634a5fef78a0fb9338f33c3c4f33c57950',
          'sample.py':'5c8d8df413f62937d5865ed15ad628703aedbff33e7310e06b9e00a6e9ab79fb'}
for name,digest in expected.items(): assert hashlib.sha256((p/name).read_bytes()).hexdigest()==digest
assert (p/'samples.jsonl').stat().st_size==843144
assert h['log_tail_offset']<=a['last']['log_end']
for name,source in h['sources'].items():
    assert hashlib.sha256((p.parents[2]/'lib/replay/src'/name).read_bytes()).hexdigest()==source['sha256']
files=sorted(f for f in p.iterdir() if f.is_file() and f.name!='SHA256SUMS')
(p/'SHA256SUMS').write_text(''.join(f'{hashlib.sha256(f.read_bytes()).hexdigest()}  {f.name}\n' for f in files))
print(json.dumps(dict(validation='passed',artifacts=len(files),bytes=sum(f.stat().st_size for f in files),
    raw_sha256=expected['samples.jsonl'],stop_reason=a['end']['reason'],samples=a['samples']),indent=2))
