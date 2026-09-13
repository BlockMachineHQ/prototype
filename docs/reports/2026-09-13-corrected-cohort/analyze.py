#!/usr/bin/env python3
"""Offline analysis of the preserved 5-second metric arrays (schema records included)."""
import collections, json, math, pathlib
P=pathlib.Path(__file__).parent
rows=[]; end=None; identity=None
for line in (P/'samples.jsonl').read_text().splitlines():
    x=json.loads(line)
    if x['type']=='schema': keys=x['keys']
    elif x['type']=='identity': identity=x
    elif x['type']=='end': end=x
    elif x['type']=='sample':
        x['m']=dict(zip(keys,x.pop('values'))); rows.append(x)
C='bm_bankhash_computed_total'; M='bm_bankhash_matched_total'; A='bm_bankhash_computed_unreconciled_total'
F='bm_bankhash_oracle_floor_slot'; PEND='bm_bankhash_computed_pending'; S='bm_replay_shadow_processed_slot'; T='bm_tip_slot'
def distribution(v):
    s=sorted(v)
    return dict(n=len(s),min=s[0],p50=s[math.ceil(.5*len(s))-1],p95=s[math.ceil(.95*len(s))-1],
                p99=s[math.ceil(.99*len(s))-1],max=s[-1],mean=sum(s)/len(s),
                histogram=dict(sorted(collections.Counter(v).items())))
def bucket(rs):
    a,b=rs[0],rs[-1]; am,bm=a['m'],b['m']; dt=b['elapsed']-a['elapsed']; ds=bm[S]-am[S]
    delta={k:bm.get(k,0)-am.get(k,0) for k in am.keys()|bm.keys() if k.endswith('_total') or '_total{' in k}
    stages={k:dict(delta_ns=v,ms_per_processed_slot=v/1e6/ds if ds else None,
                   elapsed_fraction=v/1e9/dt if dt else None)
            for k,v in delta.items() if k.startswith(('bm_replay_wall_stage_', 'bm_replay_wall_elapsed_'))}
    for k,detail in stages.items():
        scope=k.split('scope="',1)[1].split('"',1)[0]
        attempts=sum(v for name,v in delta.items() if name.startswith('bm_replay_wall_attempts_total{') and 'scope="'+scope+'"' in name)
        detail['scope_attempts']=attempts
        detail['ms_per_scope_attempt']=detail['delta_ns']/1e6/attempts if attempts else None
    return dict(start=a['utc'],end=b['utc'],seconds=dt,processed_advance=ds,processed_per_s=ds/dt if dt else None,
        tip_advance=bm[T]-am[T],tip_per_s=(bm[T]-am[T])/dt if dt else None,
        gap_start=a['gap'],gap_end=b['gap'],gap=distribution([x['gap'] for x in rs]),
        ingest_processed_gap=distribution([x['m']['bm_ingest_live_tip_slot']-x['m'][S] for x in rs]),
        tip_executed_gap=distribution([x['m'][T]-x['m']['bm_replay_executed_frontier'] for x in rs]),
        near_samples=sum(x['gap']<128 for x in rs),floor=[am[F],bm[F]],
        computed_delta=bm[C]-am[C],matched_delta=bm[M]-am[M],ageouts_delta=bm[A]-am[A],
        pending=[am[PEND],bm[PEND]],oldest=[am['bm_bankhash_oldest_unreconciled_slot'],bm['bm_bankhash_oldest_unreconciled_slot']],
        frozen=distribution([x['m']['bm_replay_frozen_bank_count'] for x in rs]),
        metric_deltas=delta,wall_stages=stages)
buckets=[]
# Consecutive nominal 5-minute windows share a boundary sample; final partial is explicit.
for i in range(0,len(rows)-1,60): buckets.append(bucket(rows[i:min(i+61,len(rows))]))
ageouts=[]
for a,b in zip(rows,rows[1:]):
    da=b['m'][A]-a['m'][A]
    if da:
        fa,fb=a['m'][F],b['m'][F]
        classification='predeployment' if fb<=446618691 else ('definitely_postcohort' if fa>=446618691 else 'crossing_ambiguous')
        ageouts.append(dict(start=a['utc'],end=b['utc'],delta=da,floor=[fa,fb],classification=classification,
                            oldest_before=a['m']['bm_bankhash_oldest_unreconciled_slot']))
near_runs=[]; first=None
for i,x in enumerate(rows):
    good=x['gap']<128 and (i==0 or x['elapsed']-rows[i-1]['elapsed']<7.5)
    if good and first is None: first=i
    if first is not None and (not good or i==len(rows)-1):
        last=i if good else i-1
        near_runs.append(dict(start=rows[first]['utc'],end=rows[last]['utc'],
                              seconds=rows[last]['elapsed']-rows[first]['elapsed'],
                              gap=distribution([r['gap'] for r in rows[first:last+1]])))
        first=None
accounting=collections.Counter(x['m'][C]-x['m'][M]-x['m'][A]-x['m'][PEND]-x['m']['bm_bankhash_mismatched_total'] for x in rows)
out=dict(identity=identity,end=end,samples=len(rows),overall=bucket(rows),buckets=buckets,
         ageout_events=ageouts,near_runs=near_runs,accounting_residual_histogram=dict(accounting),
         sample_interval=distribution([b['elapsed']-a['elapsed'] for a,b in zip(rows,rows[1:])])) if len(rows)>1 else {}
if out:
    out['near_window']=bucket([x for x in rows if x['utc']>=near_runs[-1]['start']]) if near_runs else None
    out['first_floor_crossing']=next((dict(utc=x['utc'],floor=x['m'][F]) for x in rows if x['m'][F]>446618691),None)
    out['first_target_floor']=next((dict(utc=x['utc'],floor=x['m'][F]) for x in rows if x['m'][F]>=446620691),None)
    out['error_metric_max']={k:max(x['m'].get(k,0) for x in rows) for k in set().union(*(x['m'].keys() for x in rows)) if k.startswith('bm_fatal') or k in ('bm_bankhash_mismatched_total','bm_overlay_flush_error','bm_shred_prefetch_faults_total')}
    out['log_counts']=dict(sum((collections.Counter(x['log_counts']) for x in rows),collections.Counter()))
    out['log_backlog_samples']=sum(not x['log_caught_up'] for x in rows)
    out['last']=dict(utc=rows[-1]['utc'],metrics=rows[-1]['m'],gap=rows[-1]['gap'],near_seconds=rows[-1]['near_seconds'],log_end=rows[-1]['log_end'])
    (P/'analysis.json').write_text(json.dumps(out,indent=2)+'\n')
    print(json.dumps(dict(samples=len(rows),utc=rows[-1]['utc'],gap=rows[-1]['gap'],floor=rows[-1]['m'][F],
         pending=rows[-1]['m'][PEND],ageouts=rows[-1]['m'][A],near_seconds=rows[-1]['near_seconds'],
         processed_per_s=out['overall']['processed_per_s'],last_bucket={k:v for k,v in buckets[-1].items() if k in ('seconds','processed_per_s','gap_start','gap_end','floor','ageouts_delta','matched_delta','pending')},
         end=end),indent=2))
