#!/usr/bin/env python3
import collections
import gzip
import json
import math
from pathlib import Path
import re

P=Path(__file__).resolve().parent
raw=P/'raw'
analysis=json.loads((raw/'stack-analysis.json').read_text())
def metrics(text):
    result={}
    for line in text.splitlines():
        if not line or line.startswith('#'): continue
        key,value=line.rsplit(' ',1)
        result[key]=float(value)
    return result
def proc(text):
    f=text.rsplit(')',1)[1].split()
    return (int(f[11])+int(f[12]))/100
def meter(path):
    rows=[json.loads(line) for line in path.read_text().splitlines()]
    a,b=rows[0],rows[-1]; ma,mb=metrics(a['metrics']),metrics(b['metrics'])
    seconds=(b['monotonic']+b['end_monotonic']-a['monotonic']-a['end_monotonic'])/2
    advance=mb['bm_replay_shadow_processed_slot']-ma['bm_replay_shadow_processed_slot']
    selected={}
    for key in sorted(ma.keys() & mb.keys()):
        if not re.search(r'vote|gossip|commitment|retained|bm_tip_slot|ingest_live_tip_slot|processed_slot|lag_slots|execute_ns|execute_svm_ns|feed_dispatch|vote_scan|sanitize_verify|finalize_slot|prepare_slot|lifecycle|native|program_cache|svm_timing|transaction_locks|transaction_dag|bankhash|bm_fatal|wait_attribution.*(?:dispatch_to_receive|completion_to_deschedule)',key): continue
        if re.search(r'flush|storage|read_|write_|load_us|load_program_us',key): continue
        if not math.isfinite(ma[key]) or not math.isfinite(mb[key]): continue
        delta=mb[key]-ma[key]
        selected[key]=dict(start=ma[key],end=mb[key],delta=delta,per_second=delta/seconds,
                           ms_per_advanced_slot=delta/1e6/advance if '_ns_total' in key else None,
                           min=min(metrics(r['metrics']).get(key,math.inf) for r in rows),
                           max=max(metrics(r['metrics']).get(key,-math.inf) for r in rows))
    tip=lambda m:max(m['bm_tip_slot'],m['bm_ingest_live_tip_slot'])
    result=dict(start=a['utc'],end=b['utc'],samples=len(rows),seconds=seconds,advanced=advance,
       processed_per_second=advance/seconds,tip_per_second=(tip(mb)-tip(ma))/seconds,
       gap_start=tip(ma)-ma['bm_replay_shadow_processed_slot'],gap_end=tip(mb)-mb['bm_replay_shadow_processed_slot'],
       cpu_seconds=proc(b['stat'])-proc(a['stat']),cpu_cores=(proc(b['stat'])-proc(a['stat']))/seconds,metrics=selected)
    for stage in ['dispatch_to_receive','completion_to_deschedule']:
        ns=f'bm_replay_wait_attribution_ns_total{{stage="{stage}"}}'
        obs=f'bm_replay_wait_attribution_observations_total{{stage="{stage}"}}'
        if ns in selected and obs in selected:
            result[stage+'_mean_us']=selected[ns]['delta']/selected[obs]['delta']/1000
    return result

result={'initial_meter':meter(raw/'samples.jsonl')}
if (raw/'meter'/'final-identity.json').exists(): result['five_minute_meter']=meter(raw/'meter'/'samples.jsonl')
cpu=analysis['cpu']; sw=analysis['switch']
result['cpu']={key:cpu[key] for key in ['samples','period_ns','inclusive_categories','warnings']}
result['cpu']['exec_pool_percent']=sum(row[2] for row in cpu['roles'] if row[0].startswith('bmReplayExec'))
result['cpu']['gossip_threads_percent']=sum(row[2] for row in cpu['roles'] if 'Gossip' in row[0])
result['cpu']['selected_inclusive_symbols']=[r for r in cpu['inclusive_symbols'] if re.search(r'vote_listener|CommitmentTracker|RetainedBudget|RetainedReservation|reserve_retained|ProgramCache|jit_compile|sort|prune|Scheduling|scheduler|futex|Mutex|RwLock',r[0])]
result['switch']={key:sw[key] for key in ['events','target_switchouts','target_threads','trace_identified_additional_threads','completed_running_ns','completed_offcpu_ns_by_switchout_state','inclusive_offcpu_stack_ns','warnings','limits']}
futex=[(frames,ns) for frames,ns in sw['offcpu_stacks'] if any('futex' in f for f in frames)]
result['switch']['top_futex_stacks']=futex[:8]
result['switch']['vote_futex_stacks']=[(f,n) for f,n in futex if any('vote_listener' in x or 'CommitmentTracker' in x for x in f)]
result['switch']['resolved_user_futex_ns']=sum(ns for frames,ns in futex if any('(bm)' in f and '[unknown]' not in f for f in frames))
result['switch']['rayon_parking_futex_ns']=sum(ns for frames,ns in futex if any('rayon_core' in f and 'sleep' in f for f in frames))
result['switch']['job_receive_futex_ns']=sum(ns for frames,ns in futex if any('ExecJob' in f and 'recv' in f for f in frames))
result['switch']['exec_pool_futex_ns']=sum(ns for frames,ns in futex if frames[0].startswith('bmReplayExec'))
result['switch']['futex_ns_by_thread']=dict(collections.Counter({name:sum(n for f,n in futex if f[0]==name) for name in {f[0] for f,n in futex}}))
with gzip.open(raw/'cpu.decoded-1-0.json.gz','rt') as stream: events=json.load(stream)['events']
rows=[json.loads(line) for line in (raw/'samples.jsonl').read_text().splitlines()]
inside=[r for r in rows if cpu['first_ns'] <= r['monotonic']*1e9 <= cpu['last_ns']]
if len(inside)>=2:
    a,b=inside[0],inside[-1]
    sampled=sum(e['period'] for e in events if a['monotonic']*1e9 <= e['t'] < b['monotonic']*1e9)/1e9
    actual=proc(b['stat'])-proc(a['stat'])
    result['cpu']['matched_census']=dict(seconds=b['monotonic']-a['monotonic'],sample_cpu_seconds=sampled,proc_cpu_seconds=actual,ratio=sampled/actual)
(P/'summary.json').write_text(json.dumps(result,indent=2))
print(json.dumps({key:{k:v for k,v in value.items() if k!='metrics'} for key,value in result.items() if 'meter' in key},indent=2))
print('CPU census',result['cpu'].get('matched_census'))
print('CPU exec pool%',result['cpu']['exec_pool_percent'],'gossip threads%',result['cpu']['gossip_threads_percent'])
print('Switch',result['switch']['completed_offcpu_ns_by_switchout_state'], 'additional threads',result['switch']['trace_identified_additional_threads'])
print('Resolved user futex ns',result['switch']['resolved_user_futex_ns'])
for key in ['rayon_parking_futex_ns','job_receive_futex_ns','exec_pool_futex_ns']: print(key,result['switch'][key])
if 'five_minute_meter' in result:
    for key,value in result['five_minute_meter']['metrics'].items():
        if re.search(r'gossip_retained|capacity_rejected|retained_bytes$|owner="(?:gossip|commitment)"|execute_ns|feed_dispatch|vote_scan|sanitize_verify|prepare_slot|finalize_slot|svm_timing_ns.*(?:execute|program_cache|jit|elf|executor)|wait_attribution|bankhash',key):
            print(key,value)
