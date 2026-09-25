#!/usr/bin/env python3
"""Export perf evidence on a selected bm host; render offline profiling views.

No runtime mutation. export runs installed perf/c++filt; fetch/render run locally.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import html
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import bisect
import gzip
import xml.etree.ElementTree as ET

# Optional explicit capture-name overrides, used to reproduce historical
# sessions exactly. When unset, export discovers session captures from their
# recorded argv and validates the selection; see select_captures.
CPU_NAME = None
JOINT_CPU = None
SCHED_NAME = None
STACK_NAME = None
REPEAT_CPU = None
HEADER = re.compile(r'^\s*(.*?)\s+(\d+)/(\d+)\s+(?:\[(\d+)\]\s+)?(\d+)\.(\d+):\s*(?:(\d+)\s+)?(cpu-clock|sched:\w+):\s*(.*)$')
FRAME = re.compile(r'^\s+([0-9a-f]+)\s+(.*?)\s+\((.*)\)\s*$')


def role(name):
    if name.startswith(('bmReplayFlow','solScHandleV')):
        return 'Transaction handlers'
    if name.startswith('solScheduleV'):
        return 'Native replay scheduler'
    if name.startswith('bmReplayExec'):
        return 'Exec pool / rebase / helpers'
    if name.startswith('bmReplayVerify'):
        return 'Verification'
    if name.startswith('bmReplayHash'):
        return 'Transaction sanitation / hashing'
    if name.startswith('bmReplayFlush'):
        return 'Flush'
    if name.startswith('bmReplayFeed'):
        return 'Feed / coordinator (shared name)'
    if name.startswith('bmReplay'):
        return 'Other replay'
    if name.startswith(':') or name=='[unknown]':
        return 'Unknown thread role'
    return 'Other bm / '+name


def perf_script(path, stacks=True, max_stack=None, trace=False):
    print('Decoding '+path.name,file=sys.stderr,flush=True)
    cache=path.with_suffix(f'.decoded-{int(stacks)}-{max_stack or 0}-{int(trace)}.json.gz')
    fingerprint=[path.stat().st_size,path.stat().st_mtime_ns,4]
    if cache.exists():
        with gzip.open(cache,'rt') as stream:
            saved=json.load(stream)
        if saved['fingerprint']==fingerprint:
            return saved['events'],saved['warnings']
    fields = 'comm,pid,tid,cpu,time,event,trace' if trace else 'comm,pid,tid,time,event'
    if stacks:
        fields += ',period,ip,sym,dso'
    opts=['--max-stack',str(max_stack)] if max_stack else []
    # Full-stack symbolization of ~300MB captures on a busy replay host
    # legitimately exceeds 180s; keep a fail-loud ceiling, allow longer.
    decode_timeout=int(os.environ.get('BM_PERF_DECODE_TIMEOUT','900'))
    proc = subprocess.run(['sudo','-n','perf','script','--ns',*opts,'-i',str(path),'-F',fields],
                          capture_output=True,text=True,timeout=decode_timeout)
    if proc.returncode:
        raise RuntimeError(proc.stderr)
    if re.search(r'\b(?:LOST|lost \d+)\b',proc.stderr):
        raise RuntimeError('Lost events during decode: '+proc.stderr)
    events=[]; current=None
    for line in proc.stdout.splitlines():
        if stacks and current and line.startswith('\t') and (match:=FRAME.match(line)):
            _,sym,dso=match.groups()
            current['stack'].append(sym+' ('+Path(dso).name+')')
            continue
        match=HEADER.match(line)
        if match:
            comm,pid,tid,cpu,seconds,fraction,period,event,trace=match.groups()
            current=dict(comm=comm,pid=int(pid),tid=int(tid),cpu=int(cpu) if cpu else None,
                         t=int(seconds)*10**9+int(fraction.ljust(9,'0')),
                         period=int(period or 0),event=event,trace=trace,stack=[])
            events.append(current)
        elif stacks and current and (match:=FRAME.match(line)):
            _,sym,dso=match.groups()
            current['stack'].append(sym+' ('+Path(dso).name+')')
    if not events:
        raise RuntimeError('No decoded events: '+proc.stderr[:1000])
    events.sort(key=lambda e:e['t'])
    if sum(p.stat().st_size for p in path.parent.iterdir() if p.is_file()) < 1536 << 20:
        partial=cache.with_suffix('.partial')
        with gzip.open(partial,'wt',compresslevel=1) as stream:
            json.dump({'fingerprint':fingerprint,'events':events,'warnings':proc.stderr},stream,separators=(',',':'))
        if partial.stat().st_size > 256 << 20:
            raise RuntimeError('Decoded cache output bound exceeded')
        partial.replace(cache)
    print('Decoded '+path.name+': '+str(len(events))+' events',file=sys.stderr,flush=True)
    return events,proc.stderr


def demangle(events):
    unique=sorted({f for e in events for f in e['stack']})
    symbols=[f.rsplit(' (',1)[0] for f in unique]
    result=subprocess.run(['c++filt','-s','rust'],input='\n'.join(symbols)+'\n',
                          capture_output=True,text=True,check=True,timeout=30)
    lines=result.stdout.splitlines()
    assert len(lines)==len(unique)
    mapping={old:new+' ('+old.rsplit(' (',1)[1] for old,new in zip(unique,lines)}
    for e in events:
        e['stack']=[mapping[f] for f in e['stack']]


def metrics_summary(meta,hz):
    a,b=meta['start'],meta['end']; ma,mb=a['metrics'],b['metrics']
    seconds=b['monotonic']-a['monotonic']
    def metric_delta(key):
        return mb[key]-ma[key] if key in ma and key in mb else None
    advance=metric_delta('bm_replay_shadow_processed_slot')
    def gap(m):
        keys=('bm_tip_slot','bm_ingest_live_tip_slot','bm_replay_shadow_processed_slot')
        return max(m[keys[0]],m[keys[1]])-m[keys[2]] if all(k in m for k in keys) else None
    cpu=(sum(b['proc'][k]-a['proc'][k] for k in ('utime','stime')))/hz
    wall={}; wall_seconds={}; resets=[]
    for key,value in mb.items():
        if key.startswith('bm_replay_wall_stage_ns_total') and key in ma:
            labels=dict(re.findall(r'(\w+)="([^"]*)"',key))
            delta=value-ma[key]
            if delta<0: resets.append(key)
            wall.setdefault(labels['scope'],{})[labels['stage']]=delta/1e6/advance if advance is not None and advance>0 and delta>=0 else None
            wall_seconds.setdefault(labels['scope'],{})[labels['stage']]=delta/1e9 if delta>=0 else None
    return dict(start=a['utc'],end=b['utc'],seconds=seconds,advanced=advance,
                 rate=advance/seconds if advance is not None and advance>=0 and seconds>0 else None,cpu_cores=cpu/seconds if seconds>0 else None,gap_start=gap(ma),gap_end=gap(mb),
                 major_faults=b['proc']['majflt']-a['proc']['majflt'],wall_ms_per_advanced_slot=wall,
                 wall_seconds=wall_seconds,counter_resets=resets,
                 mismatch_delta=metric_delta('bm_bankhash_mismatched_total'),
                 unreconciled_delta=metric_delta('bm_bankhash_computed_unreconciled_total'))


def cpu_profile(events,observations,checkpoints=None,hz=100):
    names=defaultdict(set)
    for o in observations:
        names[o['tid']].add(o['comm'])
    folded=Counter(); roles=Counter(); leaf=Counter(); categories=Counter()
    quality=Counter(); tids=set(); unknown_tids=set()
    for e in events:
        tids.add(e['tid']); comm=e['comm']; frames=e['stack'] or ['[missing stack]']
        if comm.startswith(':'):
            choices=names[e['tid']]
            preferred=[n for n in choices if n.startswith(('bmReplayFlow','solScHandleV'))]
            if preferred:
                comm=preferred[-1]; quality['role_from_proc_observation']+=1
            elif len(choices)==1:
                comm=next(iter(choices)); quality['role_from_proc_observation']+=1
        r=role(comm)
        if r=='Unknown thread role': unknown_tids.add(e['tid'])
        if r in ('Unknown thread role','Exec pool / rebase / helpers') and any(
            'execute_entry_timeline' in f or 'execute_and_commit_entry' in f or
            'load_and_execute_sanitized_transactions' in f for f in frames):
            r='Transaction handlers (stack-inferred)'; quality['role_from_stack']+=1
        # Anonymous executable memory in this process is produced only by the
        # rBPF JIT (crates.io solana-sbpf 0.21.1 with the unified "jit"
        # feature): an exhaustive enumeration of the dependency graph at bm
        # fa69331 / agave pin 39fe69b found no other PROT_EXEC anonymous
        # mapping (builtins/precompiles are native code in the file-backed bm
        # DSO). perf itself renames anonymous exec mappings to
        # /tmp/perf-<pid>.map and, because nothing writes that file, resolves
        # their IPs to "[unknown] (perf-...map)". A perf-map leaf on an
        # execution-pool (or unidentified) thread is therefore JIT-compiled
        # SBF program execution whose host stack was truncated by the
        # CFI-less JIT region — not rebase/helper work. The inference is
        # enumeration-based, not definitional: re-verify when dependencies
        # change. unresolved_leaf_weight_ns below still counts these leaves,
        # so the honest data-quality metric is unchanged.
        if r in ('Unknown thread role','Exec pool / rebase / helpers') and frames[0].startswith('[unknown] (perf-'):
            r='SBF execution (JIT leaf, unwound-truncated)'; quality['role_from_perf_map_leaf']+=1
        weight=e['period']
        assert weight>0
        roles[r]+=weight; leaf[frames[0]]+=weight
        if '[unknown]' in frames[0] or '[missing stack]' in frames[0]:
            quality['unresolved_leaf_weight_ns']+=weight
        if len(frames)==1:
            quality['single_frame_weight_ns']+=weight
        # Categories are exclusive stack-based buckets; preserve uncategorized
        # and unresolved work. Inclusive frame costs remain in flamegraphs.
        joined='\n'.join(frames)
        if r=='SBF execution (JIT leaf, unwound-truncated)':
            cat='SBF execution (JIT leaf, truncated)'
        elif '[unknown]' in frames[0]: cat='Unresolved leaf / generated code'
        elif r=='Verification': cat='Verification thread CPU'
        elif 'JitCompiler' in joined or 'jit_compile' in joined: cat='JIT compilation path'
        elif 'program_loader' in joined or 'program_cache_entry' in joined: cat='Other program loading path'
        elif 'FrozenAccountView' in joined or '::get_with_location' in joined or '::base::Base' in joined or 'account_loader' in joined: cat='Account resolution/loading path'
        elif r=='Flush': cat='Flush thread CPU'
        elif r=='Exec pool / rebase / helpers': cat='Exec pool CPU'
        else: cat='Other / unclassified CPU'
        categories[cat]+=weight
        folded[tuple([r]+list(reversed(frames)))]+=weight
    census=None
    points=[p for p in checkpoints or [] if events[0]['t']<=p['monotonic_ns']<=events[-1]['t']]
    if len(points)>=2:
        a,b=points[0],points[-1]
        actual_ns=sum(b['proc'][k]-a['proc'][k] for k in ('utime','stime'))/hz*1e9
        sampled=sum(e['period'] for e in events if a['monotonic_ns']<=e['t']<b['monotonic_ns'])
        census=dict(start_ns=a['monotonic_ns'],end_ns=b['monotonic_ns'],
                    proc_cpu_ns=actual_ns,sample_period_ns=sampled,
                    sample_to_proc_ratio=sampled/actual_ns if actual_ns else None,
                    uncertainty='proc CPU ticks are quantized; read/timestamp skew and sampling boundaries remain')
    return dict(first_ns=events[0]['t'],last_ns=events[-1]['t'],samples=len(events),
                period_weight_ns=sum(roles.values()),thread_count=len(tids),tids=sorted(tids),
                unknown_named_tids=len(unknown_tids),roles=dict(roles),categories=dict(categories),
                leaf_top=leaf.most_common(30),quality=dict(quality),
                census_check=census,stacks=[[list(k),v] for k,v in folded.items()])


def scheduler_profile(events,stack_events,initial,pid):
    """State accounting only after an observed transition; no backward guessing.

    proc lifetime snapshots own existing TIDs; trace PID and fork ancestry extend
    membership. Reused TIDs within the capture are rejected, not merged.
    """
    target={int(t) for t in initial}; names={int(t):s['comm'] for t,s in initial.items()}
    for e in events:
        if e['pid']==pid:
            target.add(e['tid'])
            if not e['comm'].startswith(':'):
                names[e['tid']]=e['comm']
    fork_re=re.compile(r'comm=(.*?) pid=(\d+) child_comm=(.*?) child_pid=(\d+)')
    for e in events:
        if e['event']=='sched:sched_process_fork' and (m:=fork_re.search(e['trace'])):
            if int(m[2]) in target:
                target.add(int(m[4])); names.setdefault(int(m[4]),m[3])
    first,last=events[0]['t'],events[-1]['t']
    current={int(tid):('unknown',first,None) for tid in initial if int(tid) in target}
    # initial variables above deliberately refer to only pre-existing threads.
    born={tid:first for tid in current}; ended={}; per=defaultdict(Counter)
    durations=[]; blocked=[]; quality=Counter(); observed_switches={}
    out_re=re.compile(r'prev_comm=(.*?) prev_pid=(\d+) prev_prio=\d+ prev_state=(\S+) ==> next_comm=(.*?) next_pid=(\d+)')
    wake_re=re.compile(r'comm=(.*?) pid=(\d+) prio=')
    exit_re=re.compile(r'comm=(.*?) pid=(\d+)')
    def transition(tid,state,t,cpu=None):
        if tid not in target or tid in ended: return
        if tid not in current:
            born[tid]=t; current[tid]=('unknown',t,None)
        old,start,oldcpu=current[tid]
        assert t>=start, ('nonmonotonic thread',tid,start,t)
        if t>start:
            per[tid][old]+=t-start
            durations.append((tid,start,t,old,oldcpu))
            if old in ('sleeping','uninterruptible'):
                blocked.append((tid,start,t,old))
        current[tid]=(state,t,cpu)
    for e in events:
        text,t=e['trace'],e['t']
        if e['event']=='sched:sched_process_fork' and (m:=fork_re.search(text)):
            child=int(m[4])
            if child in target:
                if child in born: raise ValueError('TID reused or duplicate fork')
                born[child]=t; current[child]=('unknown',t,None)
        elif e['event']=='sched:sched_switch' and (m:=out_re.search(text)):
            prev,nxt=int(m[2]),int(m[5]); state=m[3]
            if prev in target:
                names[prev]=m[1]
                if prev not in ended:
                    if prev in current and current[prev][0]!='running':
                        quality['switch_out_without_observed_running']+=1
                        quality['switch_out_previous_'+current[prev][0]]+=1
                        # A missing switch-in means the preceding interval cannot
                        # be wholly attributed to the previous recorded state.
                        current[prev]=('unknown',current[prev][1],None)
                    observed_switches[(prev,t)]=(e['cpu'],nxt,state)
                    transition(prev,'runnable' if state.startswith('R') else 'uninterruptible' if state.startswith('D') else 'sleeping',t)
            if nxt in target:
                names[nxt]=m[4]
                if nxt in current and current[nxt][0]=='running':
                    quality['switch_in_without_observed_out']+=1
                    current[nxt]=('unknown',current[nxt][1],None)
                transition(nxt,'running',t,e['cpu'])
        elif e['event'] in ('sched:sched_wakeup','sched:sched_wakeup_new') and (m:=wake_re.search(text)):
            tid=int(m[2])
            if tid in target and tid not in ended:
                names[tid]=m[1]
                old=current.get(tid,('unknown',None,None))[0]
                if old in ('running','runnable'):
                    quality['redundant_or_racing_wakeup']+=1
                else:
                    transition(tid,'runnable',t)
        elif e['event']=='sched:sched_process_exit' and (m:=exit_re.search(text)):
            tid=int(m[2])
            if tid in target:
                transition(tid,'unknown',t); ended[tid]=t
    for tid in list(current):
        if tid not in ended: transition(tid,'unknown',last)
    # Match stack-bearing switch events to the scheduler stream using thread,
    # CPU, next-thread and state. Separate perf instances can timestamp the same
    # tracepoint a few microseconds apart; ambiguous matches are withheld.
    lookup=defaultdict(list)
    for e in stack_events:
        if (m:=out_re.search(e['trace'])):
            lookup[(int(m[2]),e['cpu'],int(m[5]),m[3])].append((e['t'],e['stack']))
    folded=Counter(); wait_categories=Counter(); matched_ns=0; blocked_ns=0
    matches=[]; tolerance=50_000
    for tid,start,end,state in blocked:
        duration=end-start; blocked_ns+=duration
        identity=observed_switches.get((tid,start))
        candidates=[]
        if identity:
            options=lookup.get((tid,*identity),[])
            # binary search once timestamps are sorted; narrow neighboring range
            pos=bisect.bisect_left(options,(start-tolerance,))
            candidates=[(abs(t-start),frames) for t,frames in options[pos:pos+4] if abs(t-start)<=tolerance]
        if len(candidates)==1 and duration>=2*tolerance:
            error,frames=candidates[0]
            if frames:
                matched_ns+=duration; matches.append(error)
                if any('filemap_fault' in f or 'filemap_get_pages' in f for f in frames): category='File-backed paging stack'
                elif any('folio_wait' in f for f in frames): category='Folio/page wait stack'
                elif any('futex' in f for f in frames) and any('crossbeam_channel' in f and 'ExecJob' in f and '::recv' in f for f in frames): category='Handler waiting for next job (dispatch cause unknown)'
                elif any('futex' in f for f in frames) and any('rayon_core' in f and '::sleep::' in f and '>::sleep::' in f for f in frames): category='Rayon pool parking'
                elif any('futex' in f for f in frames) and any('rayon_core' in f for f in frames): category='Rayon synchronization (idle cause unresolved)'
                elif any('futex' in f for f in frames) and any('crossbeam_channel' in f and '::recv' in f for f in frames): category='Channel receive (payload/cause unresolved)'
                elif any('futex' in f for f in frames): category='Futex wait (lock/channel/parking unresolved)'
                elif any('epoll' in f or 'poll_' in f for f in frames): category='Poll/event wait'
                elif any('hrtimer' in f or 'nanosleep' in f for f in frames): category='Timed sleep'
                else: category='Other blocked stack'
                wait_categories[category]+=duration
                folded[tuple([role(names.get(tid,'[unknown]')),category]+list(reversed(frames)))]+=duration
                continue
        quality['unmatched_or_ambiguous_blocked_intervals']+=1
        wait_categories['Unattributed blocked time']+=duration
        folded[(role(names.get(tid,'[unknown]')),'Unattributed blocked time')]+=duration
    roles=defaultdict(Counter); perthread=[]
    for tid,values in per.items():
        life=ended.get(tid,last)-born[tid]
        assert sum(values.values())==life,(tid,values,life)
        r=role(names.get(tid,'[unknown]')); roles[r].update(values)
        perthread.append(dict(tid=tid,name=names.get(tid,'[unknown]'),role=r,born=born[tid],
                              end=ended.get(tid,last),states=dict(values),lifetime_ns=life))
    # Retain every observed bm lane; do not hide background concurrency.
    timeline=durations
    return dict(first_ns=first,last_ns=last,thread_count=len(perthread),
                roles={r:dict(v) for r,v in roles.items()},threads=perthread,
                quality=dict(quality),blocked_ns=blocked_ns,stack_matched_blocked_ns=matched_ns,
                max_stack_match_error_ns=max(matches,default=0),stack_match_tolerance_ns=tolerance,
                wait_categories=dict(wait_categories),blocked_stacks=[[list(k),v] for k,v in folded.items()],
                timeline=timeline,timeline_roles='all observed bm threads',
                output_events=len(events),stack_events=len(stack_events))


def compact(data):
    if 'frames' in data: return data
    frames=[]; ids={}
    def number(name):
        if name not in ids:
            ids[name]=len(frames); frames.append(name)
        return ids[name]
    profiles=[(data['cpu'],'stacks')]
    for key in ('joint_cpu','cpu_repeat','common_cpu'):
        if key in data: profiles.append((data[key],'stacks'))
    if 'scheduler' in data: profiles.append((data['scheduler'],'blocked_stacks'))
    for profile,key in profiles:
        profile[key]=[[[number(f) for f in stack],w] for stack,w in profile[key]]
    data['frames']=frames
    return data


def expanded(data,profile,key):
    frames=data.get('frames')
    return [[([frames[i] for i in s] if frames else s),w] for s,w in profile[key]]


def display_name(name):
    name=re.sub(r'\[[0-9a-f]{16}\]','',name)
    name=re.sub(r'::h[0-9a-f]{16}','',name)
    return name


def flamegraph(stacks,title,unit):
    root={'name':title,'weight':0,'children':{}}
    for frames,w in stacks:
        root['weight']+=w; n=root
        for f in frames:
            n=n['children'].setdefault(f,{'name':f,'weight':0,'children':{}}); n['weight']+=w
    if not root['weight']: raise ValueError('Empty flamegraph')
    def depth(n): return 1+max((depth(c) for c in n['children'].values()),default=0)
    levels=min(depth(root),65); width=1800; height=levels*23+100
    out=[f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img" aria-label="{html.escape(title)}">',
         '<style>text{font-family:Arial,sans-serif;fill:#253746;font-size:11px}.frame:hover{stroke:#152d40;stroke-width:2}</style>',
         f'<rect width="{width}" height="{height}" fill="white"/>',
         f'<text x="10" y="27" style="font-size:21px;font-weight:bold">{html.escape(title)}</text>',
         f'<text x="10" y="49">Width = {html.escape(unit)} · total {root["weight"]/1e9:.3f} thread-seconds · root at bottom · hover for full symbol</text>']
    def draw(n,x,w,level):
        if w<.6 or level>=levels: return
        y=height-24*(level+1)-12
        hue=int(hashlib.sha256(n['name'].encode()).hexdigest()[:4],16)%55+5
        color=f'hsl({hue},75%,70%)'
        full=html.escape(f'{n["name"]}\n{n["weight"]/1e6:.3f} ms; {100*n["weight"]/root["weight"]:.3f}% of this profile')
        out.append(f'<g class="frame"><title>{full}</title><rect x="{x:.3f}" y="{y}" width="{w:.3f}" height="22" fill="{color}" stroke="white" stroke-width=".4"/>')
        text=display_name(n['name']); count=int((w-6)/6)
        if count>5:
            text=text if len(text)<=count else text[:count-1]+'…'
            out.append(f'<text x="{x+3:.3f}" y="{y+15}">{html.escape(text)}</text>')
        out.append('</g>')
        cursor=x
        for c in sorted(n['children'].values(),key=lambda c:c['name']):
            cw=w*c['weight']/n['weight']; draw(c,cursor,cw,level+1); cursor+=cw
    draw(root,8,width-16,0); out.append('</svg>')
    text=''.join(out); ET.fromstring(text); return text


def speedscope(stacks,name,filename):
    frames=[]; ids={}; samples=[]; weights=[]
    for stack,weight in stacks:
        row=[]
        for f in stack:
            if f not in ids: ids[f]=len(frames); frames.append({'name':f})
            row.append(ids[f])
        samples.append(row); weights.append(weight)
    filename.write_text(json.dumps({'$schema':'https://www.speedscope.app/file-format-schema.json',
        'name':name,'shared':{'frames':frames},'profiles':[{'type':'sampled','name':name,'unit':'nanoseconds',
        'startValue':0,'endValue':sum(weights),'samples':samples,'weights':weights}],
        'activeProfileIndex':0,'exporter':'bm perf evidence analyzer'},separators=(',',':'))+'\n')


def store_analysis(endpoints, seconds):
    """Endpoint-only demand evidence; no reset repair or caller attribution.

    Contracts: replay/metrics.rs; publishers: feed.rs and overlay::flush_request;
    populations: callback::get_account_shared_data, overlay::resolve_with_hot,
    overlay diagnostics and read_cache::load. Byte gauges describe delta slabs,
    not the snapshot tier, RSS or physical I/O.
    """
    counters={
        'callback_count':'bm_replay_svm_load_count_total',
        'callback_ns':'bm_replay_svm_load_ns_total',
        'cache_hits':'bm_overlay_base_cache_hit_total',
        'cache_misses':'bm_overlay_base_cache_miss_total',
        'staged_writes':'bm_replay_staged_writes_total',
        'flushed_writes':'bm_overlay_accounts_written_total',
        'supermajority_roots':'bm_replay_root_applied_supermajority_total',
        'tower_roots':'bm_replay_root_applied_tower_total',
        'allocations':'bm_overlay_delta_allocations_total',
        'reused_allocations':'bm_overlay_delta_reused_allocations_total',
        'replayed_transactions':'bm_replay_transactions_total',
        'scratch_reads':'bm_overlay_get_scratch_total',
        'hot_reads':'bm_overlay_get_hot_total',
        'base_reads':'bm_overlay_get_base_total',
        'flush_commit_ns':'bm_overlay_flush_commit_ns_total',
        'committed_slots':'bm_overlay_slots_committed_total',
    }
    gauges={
        'alive_bytes':'bm_overlay_delta_alive_bytes',
        'capacity_bytes':'bm_overlay_delta_capacity_bytes',
        'occupied_slot_bytes':'bm_overlay_delta_occupied_slot_bytes',
        'cache_bytes':'bm_overlay_base_cache_bytes',
        'disk_available_bytes':'bm_store_disk_available_bytes',
    }
    def validity(value):
        if value is None: return 'missing'
        if not isinstance(value,(int,float)) or isinstance(value,bool): return 'invalid'
        if not math.isfinite(value): return 'nonfinite'
        return 'negative' if value<0 else 'ok'
    sources={}
    for alias,metric in {**counters,**gauges}.items():
        raw=[endpoints.get(side,{}).get(metric) for side in ('start','end')]
        statuses=[validity(v) for v in raw]
        values=[v if s=='ok' else None for v,s in zip(raw,statuses)]
        status=next((s for s in statuses if s!='ok'),'ok')
        delta=values[1]-values[0] if status=='ok' else None
        if delta is not None and not math.isfinite(delta): status='nonfinite'
        if status=='ok' and alias in counters and delta<0: status='reset'
        sources[alias]=dict(metric=metric,kind='counter' if alias in counters else 'gauge',
                            start=values[0],end=values[1],endpoint_status=dict(zip(('start','end'),statuses)),
                            delta=delta if status=='ok' else None,status=status)
    time_status=validity(seconds)
    if time_status=='ok' and seconds==0: time_status='zero_denominator'
    window=dict(value=seconds if validity(seconds)=='ok' else None,status=time_status,
                source='envelope.seconds (end.monotonic - start.monotonic)',unit='seconds')
    measures={}
    def operand(names,field='delta',operation='sum'):
        entries=[sources[n] for n in names]
        statuses=[e['status'] if field=='delta' else e['endpoint_status'][field] for e in entries]
        status=next((s for s in statuses if s!='ok'),'ok')
        vals=[e[field] for e in entries]
        value=(sum(vals) if operation=='sum' else vals[0]-vals[1]) if status=='ok' else None
        if value is not None and not math.isfinite(value): status='nonfinite'; value=None
        return dict(sources=[e['metric'] for e in entries],field=field,operation=operation,value=value,status=status)
    def measure(name,numerator,denominator=None,unit='ratio'):
        status=numerator['status']; value=numerator['value']
        if status=='ok' and value<0: status='inconsistent'
        if denominator is not None:
            if status=='ok': status=denominator['status']
            if status=='ok' and denominator['value']==0: status='zero_denominator'
            if status=='ok': value/=denominator['value']
        if status=='ok' and not math.isfinite(value): status='nonfinite'
        if status=='ok' and unit=='ratio' and value>1: status='inconsistent'
        measures[name]=dict(value=value if status=='ok' else None,status=status,unit=unit,
                            numerator=numerator,denominator=denominator)
    for alias in counters:
        measure(alias+'_per_second',operand([alias]),window,'ns/s' if alias.endswith('_ns') else 'count/s')
    measure('callback_mean_ns',operand(['callback_ns']),operand(['callback_count']),'ns/callback')
    measure('callback_loads_per_replayed_transaction',operand(['callback_count']),operand(['replayed_transactions']),'callbacks/replayed transaction')
    # No existing counter separates checkpoint elapsed time from this numerator.
    # Retain operands for audit, but never present an incompatible-population ratio.
    measures['flush_commit_ns_per_committed_slot']=dict(
        value=None,status='population_mismatch',unit='ns/committed slot',
        numerator=operand(['flush_commit_ns']),denominator=operand(['committed_slots']))
    measure('cache_hit_ratio',operand(['cache_hits']),operand(['cache_hits','cache_misses']))
    measure('allocation_reuse_ratio',operand(['reused_allocations']),operand(['allocations']))
    roots=operand(['supermajority_roots','tower_roots'])
    for alias in ('staged_writes','flushed_writes'):
        measure(alias+'_per_applied_root',operand([alias]),roots,'writes/applied root')
    for side in ('start','end'):
        measure(side+'_live_utilization',operand(['alive_bytes'],side),operand(['capacity_bytes'],side))
        measure(side+'_occupied_utilization',operand(['occupied_slot_bytes'],side),operand(['capacity_bytes'],side))
        measure(side+'_slab_slack_bytes',operand(['occupied_slot_bytes','alive_bytes'],side,'subtract'),unit='bytes')
        measure(side+'_unoccupied_capacity_bytes',operand(['capacity_bytes','occupied_slot_bytes'],side,'subtract'),unit='bytes')
    return dict(window=window,sources=sources,measures=measures)


def store_access_analysis(data):
    """Versioned sampled windows, collection snapshots and separate population deltas."""
    window_fields=('sequence duration_seconds inclusion_probability selected_keys drops loss_total '
                   'overflow_ops pending_at_close valid complete skipped_windows key_capacity table_storage_bytes').split()
    scope_fields=('observed_ops observed_payload_bytes observed_absent_ops observed_zero_live_ops '
                  'observed_encoded_bytes sampled_ops sampled_payload_bytes sampled_absent_ops '
                  'sampled_encoded_bytes distinct_keys latest_payload_bytes max_payload_bytes '
                  'latest_live_keys latest_encoded_bytes reused_read_ops read_after_write_ops').split()
    estimates=('estimated_distinct_keys estimated_latest_payload_bytes estimated_max_payload_bytes '
               'estimated_latest_encoded_bytes estimated_coalescible_encoded_bytes').split()
    observed_fields=[k for k in scope_fields if k.startswith('observed_')]
    collection_fields=('schema_version loss_total sampled_events_total queue_depth buffered_events '
                       'pending_producers drain_deferred queue_capacity buffer_capacity safe_cutoff_seconds '
                       'poll_seconds late_events_total stopped').split()
    caveats=[
        'Always-on store_access.rs telemetry: process-keyed Bernoulli key selection at 1/64, shared across scopes and windows. Published estimates scale selected-key totals by 64; they are estimates, not exact cardinalities. No averaging or sums across overlapping scopes/windows are performed.',
        'SVM and ALT cover all view tiers. Schema v2 windows contain selected-key demand only: sampled_ops counts repeats, distinct_keys is per scope, and selected_keys is the shared window table population. Full-population observed_* values are cumulative sharded atomics published at poll, including unsampled events, independent of sampled queue/window admission. They are never attached to a sampled window as its exact population, and no per-window unsampled ratios are computed. Legacy unversioned/v1 window observed_* fields retain their original admitted population.',
        'Cumulative observed endpoint deltas/rates use collector-envelope seconds, not sampled-window duration or poll time. Poll publication and sharded reads are not atomic and can lag captures; rates are interval demand evidence, not exact event-boundary rates. Missing/nonfinite values, resets and invalid/zero durations remain unavailable without zero substitution or reset repair. Separate captures can overlap: do not sum their deltas. Collection loss does not remove full-population observations.',
        'Drops, table overflow, pending-at-close producers or late events invalidate window estimates. V2 late_events and collection late_events_total are sticky session faults: any positive captured value withholds all v2 window estimates in this export, including earlier snapshots. Skipped windows may contain dropped demand and are not idle. Current queue depth, buffered events, pending producers and drain_deferred describe collection at poll, not loss in every previously completed window.',
        'Latest payload sums the last observed data length per selected key; max payload sums each key’s maximum data length in that window, not simultaneous peak RAM. Absent/deleted keys have zero latest payload; live zero-data accounts are distinct from absence. RAM metadata, indexes, allocator/slab overhead, checkpoint and filesystem bytes are not included.',
        'Root_attempt records pre-commit attempts, not eligible or successful writes. Encoded live records are 64 + data bytes; deletes encode no record. Estimated coalescible encoded bytes is 64 times sampled_encoded_bytes minus latest_encoded_bytes: an ideal upper bound, not realizable savings or permission to discard intermediate writes.',
        'Read-after-write counts selected-key reads after a root attempt within the window. V2 sorts producer timestamps with sampled-event sequence tie breaks; legacy unversioned/v1 uses telemetry lock admission order. Neither is storage happens-before or underlying I/O latency. Reuse spans SVM and ALT reads within a window and is attributed to the current read scope. Bucket 0 is zero ns; buckets 1–62 cover [2^(b-1), 2^b) ns; bucket 63 includes the saturated tail. This is a reuse time bucket distribution, not a cache miss curve or stack-distance model.',
        'V2 collection poll_seconds and safe_cutoff_seconds are telemetry-process-relative times, not UTC. Their difference is publication-time cutoff lag, not poll execution duration, queue latency or current snapshot age. A safe cutoff requires pending producers == 0 followed by an empty queue; drain_deferred can delay windows. Queue and staging capacity are each 16384 events. table_storage_bytes covers three v2 key tables (six in legacy v1), not total telemetry memory, channel/staging overhead or recorder allocations.',
        'Sources are capture endpoint snapshots or resource sample snapshots of the last published window. A start endpoint can contain a preexisting window. The schema has no absolute window-start timestamp or telemetry origin: capture coverage/timestamps do not establish that a window occurred entirely in capture. Sequence is process-relative; duration is reported separately from the 1s/10s/60s track label. Missing publications and skipped intervals cannot be reconstructed.',
        'Gauge publication and capture reads are not atomic. Conflicting snapshots for one sequence/track are retained as variants with estimates withheld, never silently repaired. Missing/NaN estimates remain unavailable even when raw counts could be scaled. Deduplication is within this export’s common process identity only; no cross-export or cross-process merging is attempted.',
    ]
    manifest=data.get('manifest',{})
    identity={k:manifest.get(k) for k in ('host','pid','executable','executable_sha256','build_id','revision')}
    identity['starttime']=manifest.get('proc',{}).get('starttime')
    report=dict(schema_version=2,process_identity=identity,caveats=caveats,windows=[],
                collection_snapshots=[],observed_intervals=[],session_late_events=False,status='missing')
    snapshots=[]
    for capture,ends in data.get('metric_endpoints',{}).items():
        envelope=data.get('envelopes',{}).get(capture,{})
        for side,metrics in ends.items():
            timing=data.get('metric_endpoint_times',{}).get(capture,{}).get(side,{})
            source=dict(kind='capture_endpoint_snapshot',capture=capture,endpoint=side,
                        utc=timing.get('utc',envelope.get(side)),
                        capture_start_utc=envelope.get('start'),capture_end_utc=envelope.get('end'),
                        **{k:timing.get(k) for k in ('monotonic','read_start_ns','read_end_ns')})
            snapshots.append((metrics,source))
    for capture,record in data.get('resource_series',{}).items():
        for index,sample in enumerate(record.get('samples',[])):
            source=dict(kind='resource_sample_snapshot',capture=capture,sample_index=index,
                        **{k:sample.get(k) for k in ('utc','monotonic','read_start_ns','read_end_ns')})
            snapshots.append((sample.get('metrics',{}),source))
    def field(value,integer=True):
        status='ok'
        if value is None: status='missing'
        elif isinstance(value,bool) or not isinstance(value,(int,float)): status='invalid'
        elif not math.isfinite(value): status='nonfinite'
        elif value<0: status='negative'
        elif integer and (value!=int(value) or value>2**53-1): status='invalid_integer'
        return dict(value=value if status=='ok' else None,status=status)
    def parse_metrics(metrics):
        parsed={}
        for key,value in metrics.items():
            match=re.fullmatch(r'bm_store_access_(window|scope|reuse|observed|collection)\{(.*)\}',key)
            if not match: continue
            family=match[1]; labels=dict(re.findall(r'(\w+)="([^"]*)"',match[2]))
            identity_key=(family,labels.get('window'),labels.get('scope'),labels.get('field') if family!='reuse' else labels.get('bucket'))
            parsed[identity_key]=value if identity_key not in parsed else None
        return parsed
    def schema(raw,present,modern=False):
        if not present: return 'missing_v2_version' if modern else 'legacy_unversioned'
        version=field(raw)
        if version['status']!='ok': return 'invalid_version'
        return {1:'v1',2:'v2'}.get(version['value'],'unsupported_version')
    groups={}; endpoint_snapshots={}
    for metrics,source in snapshots:
        parsed=parse_metrics(metrics); tracks={}
        modern=any(k[0] in ('observed','collection') for k in parsed)
        health={k:field(parsed.get(('collection',None,None,k)),not k.endswith('_seconds')) for k in collection_fields}
        health_schema=schema(parsed.get(('collection',None,None,'schema_version')),
                             ('collection',None,None,'schema_version') in parsed,True)
        if modern:
            problems=[k+':'+v['status'] for k,v in health.items() if v['status']!='ok']
            if health_schema!='v2': problems.append('collection_schema:'+health_schema)
            for key in ('drain_deferred','stopped'):
                if health[key]['value'] not in (0,1): problems.append(key+':invalid_flag')
            for key in ('queue_capacity','buffer_capacity'):
                if health[key]['value']!=16384: problems.append(key+':unexpected_capacity')
            for small,large in [('queue_depth','queue_capacity'),('buffered_events','buffer_capacity'),
                                ('safe_cutoff_seconds','poll_seconds')]:
                if health[small]['value'] is not None and health[large]['value'] is not None and health[small]['value']>health[large]['value']:
                    problems.append(small+'>'+large)
            cutoff,poll=health['safe_cutoff_seconds'],health['poll_seconds']
            lag_status=next((v['status'] for v in (cutoff,poll) if v['status']!='ok'),'ok')
            lag=poll['value']-cutoff['value'] if lag_status=='ok' else None
            if lag is not None and lag<0: lag_status='inconsistent'
            if health_schema!='v2': lag_status='invalid_schema'
            observed={s:{k:field(parsed.get(('observed',None,s,k))) for k in observed_fields} for s in ('svm','alt','root_attempt')}
            record=dict(source=source,runtime_schema=health_schema,fields=health,issues=problems,
                        cutoff_lag_seconds=dict(value=lag if lag_status=='ok' else None,status=lag_status),
                        observed_cumulative=observed)
            report['collection_snapshots'].append(record)
            if source['kind']=='capture_endpoint_snapshot': endpoint_snapshots[(source['capture'],source['endpoint'])]=record
            if health['late_events_total']['value'] is not None and health['late_events_total']['value']>0:
                report['session_late_events']=True
        for (family,label,scope,name),value in parsed.items():
            if family in ('window','scope','reuse'): tracks.setdefault(label,{})[(family,scope,name)]=value
        for label,raw in tracks.items():
            version_key=('window',None,'schema_version')
            classification=schema(raw.get(version_key),version_key in raw,modern or ('window',None,'late_events') in raw)
            legacy=classification in ('legacy_unversioned','v1')
            fields=window_fields+(['schema_version'] if classification=='v1' else [] if legacy else ['schema_version','late_events'])
            metadata={k:field(raw.get(('window',None,k)),k not in ('duration_seconds','inclusion_probability')) for k in fields}
            issues=[k+':'+v['status'] for k,v in metadata.items() if v['status']!='ok']
            if not legacy and classification!='v2': issues.append('window_schema:'+classification)
            if not legacy:
                late=metadata['late_events']['value']
                if late!=0: issues.append('late_events')
                if late is not None and late>0: report['session_late_events']=True
                if modern and health_schema!='v2': issues.append('collection_schema:'+health_schema)
                if modern and health['late_events_total']['status']!='ok': issues.append('collection_late_events_unavailable')
            m={k:v['value'] for k,v in metadata.items()}
            widths={'1s':1,'10s':10,'60s':60}
            if label not in widths: issues.append('unknown_window_label')
            if m['valid']!=1: issues.append('not_valid')
            if m['complete']!=1: issues.append('incomplete')
            for key in ('drops','overflow_ops','pending_at_close'):
                if m[key]!=0: issues.append(key)
            if m['inclusion_probability']!=1/64: issues.append('inclusion_probability')
            if m['key_capacity']!=8192: issues.append('key_capacity')
            if m['selected_keys'] is not None and m['selected_keys']>8192: issues.append('selected_keys_capacity')
            if m['duration_seconds']!=widths.get(label) or m['duration_seconds']==0: issues.append('duration_seconds')
            for small,large in [('drops','loss_total'),('skipped_windows','sequence')]:
                if m[small] is not None and m[large] is not None and m[small]>m[large]: issues.append(small+'>'+large)
            scopes={}
            for scope in ('svm','alt','root_attempt'):
                counts={k:field(raw.get(('scope',scope,k))) for k in scope_fields if legacy or not k.startswith('observed_')}
                reuse={str(b):field(raw.get(('reuse',scope,str(b)))) for b in range(64)}
                errors=[k+':'+v['status'] for k,v in counts.items() if v['status']!='ok']
                c={k:v['value'] for k,v in counts.items()}
                for small,large in [('sampled_ops','observed_ops'),('distinct_keys','sampled_ops'),
                                    ('latest_live_keys','distinct_keys'),('latest_payload_bytes','max_payload_bytes'),
                                    ('max_payload_bytes','sampled_payload_bytes'),('sampled_payload_bytes','observed_payload_bytes'),
                                    ('sampled_absent_ops','observed_absent_ops'),('observed_absent_ops','observed_ops'),
                                    ('sampled_absent_ops','sampled_ops'),('observed_zero_live_ops','observed_ops'),
                                    ('latest_encoded_bytes','sampled_encoded_bytes'),('sampled_encoded_bytes','observed_encoded_bytes'),
                                    ('reused_read_ops','sampled_ops'),('read_after_write_ops','sampled_ops')]:
                    if c.get(small) is not None and c.get(large) is not None and c[small]>c[large]: errors.append(small+'>'+large)
                if c['distinct_keys'] is not None and m['selected_keys'] is not None and c['distinct_keys']>m['selected_keys']:
                    errors.append('distinct_keys>selected_keys')
                if all(v['status']=='ok' for v in counts.values()):
                    if legacy and c['observed_absent_ops']+c['observed_zero_live_ops']>c['observed_ops']:
                        errors.append('absent_plus_zero_live>observed_ops')
                    for prefix in (('observed','sampled','latest') if legacy else ('sampled','latest')):
                        live=c['latest_live_keys'] if prefix=='latest' else c[prefix+'_ops']-c[prefix+'_absent_ops']
                        encoded=64*live+c[prefix+'_payload_bytes'] if scope=='root_attempt' else 0
                        if c[prefix+'_encoded_bytes']!=encoded: errors.append(prefix+'_encoded_bytes_inconsistent')
                    if scope=='root_attempt' and (c['reused_read_ops'] or c['read_after_write_ops']):
                        errors.append('root_attempt_read_counts')
                reuse_issues=[b+':'+v['status'] for b,v in reuse.items() if v['status']!='ok']
                if not reuse_issues and c['reused_read_ops'] is not None and sum(v['value'] for v in reuse.values())!=c['reused_read_ops']:
                    reuse_issues.append('bucket_total!=reused_read_ops')
                published={k:field(raw.get(('scope',scope,k))) for k in estimates}
                # Validate the emitter's arithmetic, but never synthesize a replacement.
                operands=[c['distinct_keys'],c['latest_payload_bytes'],c['max_payload_bytes'],c['latest_encoded_bytes'],
                          max(0,c['sampled_encoded_bytes']-c['latest_encoded_bytes']) if c['sampled_encoded_bytes'] is not None and c['latest_encoded_bytes'] is not None else None]
                for name,operand in zip(estimates,operands):
                    value=published[name]
                    if value['status']=='ok' and operand is not None and value['value']!=operand*64:
                        value.update(value=None,status='inconsistent_estimate')
                for value in published.values():
                    if value['status']=='ok' and (issues or errors): value.update(value=None,status='invalid_window_or_scope')
                scopes[scope]=dict(counts=counts,estimates=published,reuse_ns_log2=reuse,reuse_issues=reuse_issues,issues=errors)
            variant=dict(runtime_schema=classification,metadata=metadata,scopes=scopes,issues=issues,sources=[source])
            seq=m['sequence']
            # Invalid identity cannot safely deduplicate unrelated windows.
            key=(classification,label,seq) if seq is not None else (classification,label,None,len(report['windows']))
            if key not in groups:
                window=dict(runtime_schema=classification,window=label,sequence=seq,variants=[],status='ok')
                groups[key]=window; report['windows'].append(window)
            window=groups[key]
            signature=json.dumps([metadata,scopes,issues],sort_keys=True,allow_nan=False)
            existing=next((v for sig,v in window['variants'] if sig==signature),None)
            if existing is not None: existing['sources'].append(source)
            else: window['variants'].append((signature,variant))
    for window in report['windows']:
        window['variants']=[v for _,v in window['variants']]
        if report['session_late_events'] and window['runtime_schema']=='v2':
            for variant in window['variants']:
                variant['issues'].append('session_late_events')
                for scope in variant['scopes'].values():
                    for value in scope['estimates'].values():
                        if value['status']=='ok': value.update(value=None,status='session_late_events')
        if len(window['variants'])>1:
            window['status']='conflicting_snapshots'
            for variant in window['variants']:
                for scope in variant['scopes'].values():
                    for value in scope['estimates'].values():
                        if value['status']=='ok': value.update(value=None,status='conflicting_snapshots')
        elif any(v['issues'] or any(s['issues'] or any(e['status']!='ok' for e in s['estimates'].values())
                                   for s in v['scopes'].values()) for v in window['variants']):
            window['status']='unavailable_estimates'
    # Full-population cumulative gauges have a different clock/population than
    # window tables. Keep deltas exclusively on their capture endpoints.
    for capture,ends in data.get('metric_endpoints',{}).items():
        if not any((capture,side) in endpoint_snapshots for side in ('start','end')): continue
        endpoints={side:endpoint_snapshots.get((capture,side)) for side in ('start','end')}
        duration=field(data.get('envelopes',{}).get(capture,{}).get('seconds'),False)
        if duration['status']=='ok' and duration['value']==0: duration['status']='zero_denominator'
        measures={}
        for scope in ('svm','alt','root_attempt'):
            measures[scope]={}
            for name in observed_fields:
                values={side:record['observed_cumulative'][scope][name] if record else field(None) for side,record in endpoints.items()}
                status=next((v['status'] for v in values.values() if v['status']!='ok'),'ok')
                if status=='ok' and any(r['runtime_schema']!='v2' for r in endpoints.values()): status='invalid_schema'
                delta=values['end']['value']-values['start']['value'] if status=='ok' else None
                if delta is not None and delta<0: status='reset'
                rate_status=status if status!='ok' else duration['status']
                rate=delta/duration['value'] if rate_status=='ok' else None
                if rate is not None and not math.isfinite(rate): rate=None; rate_status='nonfinite'
                measures[scope][name]=dict(endpoints=values,delta=dict(value=delta if status=='ok' else None,status=status),
                                          per_second=dict(value=rate,status=rate_status),unit='bytes/s' if name.endswith('_bytes') else 'ops/s')
        report['observed_intervals'].append(dict(capture=capture,duration_seconds=duration,
            sources={side:r['source'] if r else None for side,r in endpoints.items()},scopes=measures))
    if report['windows'] or report['collection_snapshots']: report['status']='observed'
    return report


def story(data):
    """Whole-process account. Every measure retains its population and window."""
    def table(headers, rows):
        def cell(v):
            if v is None: return 'unavailable'
            if isinstance(v,float): return f'{v:.3f}'
            return html.escape(str(v))
        return '<div class="scroll"><table><tr>'+''.join('<th>'+cell(h)+'</th>' for h in headers)+'</tr>'+''.join('<tr>'+''.join('<td>'+cell(v)+'</td>' for v in row)+'</tr>' for row in rows)+'</table></div>'
    def section(id,title,body):
        return f'<section id="{id}"><h2>{title}</h2>{body}</section>'
    def numbers(text):
        values={}
        for line in (text or '').splitlines():
            parts=line.replace(':','').split()
            if len(parts)>=2:
                try: values[parts[0]]=float(parts[1])
                except ValueError: pass
        return values
    def difference(a,b,key):
        return b[key]-a[key] if key in a and key in b else None
    cpu=data['cpu']; sched=data.get('scheduler'); manifest=data['manifest']
    result={'schema_version':2,'pool_accounting':[], 'largest_wall_stage_by_scope':{},'resource_series':[],
            'common_cpu_account':{k:v for k,v in data.get('common_cpu',{}).items() if k!='stacks'}}
    sections=[]
    context={k:manifest.get(k) for k in ('host','utc','pid','command','executable','executable_sha256','build_id','revision','worktree','env','kernel','cgroup_limits','collector_sha256')}
    context['analyzer_sha256']=data.get('analyzer_sha256')
    sections.append(section('context','Capture context', '<p>Checkout revision and executable identity are separate observations. Resource samples and perf streams have independent timestamp boundaries.</p><details><summary>Identity, configuration and limits</summary><pre>'+html.escape(json.dumps(context,indent=2))+'</pre></details>'))
    rows=[]
    for name,r in data['envelopes'].items():
        rows.append([name,r['seconds'],r['advanced'],r['rate'],r['gap_start'],r['gap_end'],r['cpu_cores'],r['major_faults'],r['mismatch_delta'],r['unreconciled_delta']])
    sections.append(section('progress','Progress and correctness', '<p>Baseline is unprofiled. Other rows describe collector envelopes, including attachment/teardown. Frontier advancement is not a count of all replay attempts; zero mismatches does not establish complete oracle coverage.</p>'+table(['Capture','Seconds','Frontier advance','Slots/s','Lag start','Lag end','CPU cores','Major faults','Mismatch Δ','Unreconciled Δ'],rows)))
    wall=[]
    for name,r in data['envelopes'].items():
        scopes=[]
        for scope,stages in r.get('wall_ms_per_advanced_slot',{}).items():
            raw=r.get('wall_seconds',{}).get(scope,{})
            if not raw and r['advanced'] is not None and r['advanced']>0:
                raw={k:v*r['advanced']/1000 if v is not None else None for k,v in stages.items()}
            measured={k:v for k,v in raw.items() if v is not None}
            total=sum(measured.values())
            ordered=sorted(stages,key=lambda k:-(raw.get(k) or 0))
            if measured:
                top=max(measured,key=measured.get)
                result['largest_wall_stage_by_scope'][name+'/'+scope]={'stage':top,'seconds':measured[top]}
            endpoints=data.get('metric_endpoints',{}).get(name,{})
            attempts=[]
            for side in ('start','end'):
                metrics=endpoints.get(side,{})
                vals=[v for k,v in metrics.items() if k.startswith('bm_replay_wall_attempts_total{') and f'scope="{scope}"' in k]
                attempts.append(sum(vals) if vals else None)
            count=attempts[1]-attempts[0] if all(v is not None for v in attempts) else None
            scopes.append('<details open><summary>'+html.escape(scope)+'</summary>'+table(['Stage','Wall seconds','Share within scope %','ms/advanced slot','ms/completed attempt'],[[k,raw.get(k),100*raw[k]/total if total and raw.get(k) is not None else None,stages[k],1000*raw[k]/count if count and count>0 and raw.get(k) is not None else None] for k in ordered])+'</details>')
        wall.append('<details><summary>'+html.escape(name)+'</summary>'+''.join(scopes)+'</details>')
    sections.append(section('wall','Lifecycle wall time', '<p>Each scope partitions its own lifecycle. Feed → candidate → parent → slot and root → root_write → submit/adopt contain nested work; do not add scopes. Verification overlaps execution; its duration is distinct from the exposed verification join tail. All stages, including idle and failed work, remain visible. Shares use reported stage totals; counter publication can cross capture boundaries.</p>'+''.join(wall)))
    result['store_analysis']={}
    caveats=[
        'Rates use collector-envelope seconds, not perf sample span. Endpoint reads and periodic publication are not atomic; resets hidden between endpoints cannot be detected. Missing, nonfinite, negative counter deltas and zero denominators remain unavailable; no reset extrapolation is attempted.',
        'Callback ns/count is mean observed callback load latency (including scratch/retained-parent and overlay/base reads), not disk latency. Summed callback time overlaps SVM execution and concurrent workers; it is not exposed wall delay or a percentage slowdown estimate.',
        'Callback loads per replayed transaction uses bm_replay_transactions_total: input transaction counts from completed speculative-slot outcomes, including votes and transactions with execution errors, not only successful transactions, unique signatures or rooted transactions. Callback profile publication can lag transaction-count publication through asynchronous DAG aggregation; this is an interval demand ratio, not a matched per-transaction sample.',
        'Cache hit ratio is hits/(hits+misses) for shared read-cache probes, not the SVM callback population or all account reads. Other callers, stage preflight and diagnostic cache probes can contribute. Scratch, hot writes and pinned preimages can bypass this cache; disabled or bypassed cache demand is not measured by misses. Misses can include absent accounts, not just successful parses. These counters do not identify caller-specific eligibility or latency.',
        'Scratch/hot/base path rates are not exhaustive and not SVM-only. Scratch includes active and retained-parent writes and tombstones; hot includes rooted unflushed writes and tombstones. Pinned preimage reads are missing from these path counters. Base counts durable-base fallback, including cache hits and misses, not physical disk reads. Do not add cache probes to base counts or normalize these paths as an exhaustive account-read partition.',
        'Staged writes include speculative/repeated work. Flushed writes count successful non-checkpoint durable writes, excluding deletes; asynchronous flush crosses window boundaries. Per-root values divide by the sum of the exact supermajority and Tower applied-root counter deltas, requiring both series. They are interval demand ratios, not writes causally assigned to each root; slot frontier distance is never a root count.',
        'Flush elapsed ns and successful non-checkpoint committed slots retain separate deltas and rates. Timing covers elapsed time inside successful base.commit_slot calls (including checkpoints); the slot counter counts only successful non-checkpoint commits, including empty-write slots. Timing excludes queue wait, write-vector preparation and completion cleanup. Its periodic publication differs from the immediate slot counter. Checkpoint timing cannot be separated in existing evidence: ns per committed slot is unavailable with status population_mismatch, with both operands retained for audit. No frontier proxy or critical-path delay is inferred.',
        'Space utilization is live or occupied slab bytes / mapped delta capacity at each endpoint. Slab slack is occupied minus live bytes; unoccupied capacity is capacity minus occupied. Gauge decreases are valid. These exclude snapshot storage and are not RSS or filesystem free space; disk available and cache occupancy retain their separate gauges. Reuse is delta reused allocations / delta allocations, not an endpoint lifetime ratio.',
        'Missing measurements: these legacy endpoint counters alone do not provide account byte demand, size/depth/latency distributions, caller classification or critical-path delay. When store-access telemetry is present, the separate working-set section supplies logical payload/encoded demand and sampled footprints for its named scopes. Exact materialization bytes, full caller/tier coverage, latency/depth distributions and critical-path delay remain unmeasured.',
    ]
    body=''.join('<p>'+html.escape(text)+'</p>' for text in caveats)
    for name in sorted(set(data['envelopes'])|set(data.get('metric_endpoints',{}))):
        analysis=store_analysis(data.get('metric_endpoints',{}).get(name,{}),data['envelopes'].get(name,{}).get('seconds'))
        result['store_analysis'][name]=analysis
        def formula(o):
            if o is None: return None
            if 'source' in o: return o['source']+' = '+str(o['value'])
            join=' - ' if o['operation']=='subtract' else ' + '
            return join.join(o['field']+'('+s+')' for s in o['sources'])+' = '+str(o['value'])
        body+='<details open><summary>'+html.escape(name)+'</summary>'+table(
            ['Measure','Value','Unit','Status','Numerator / source','Denominator'],
            [[k,m['value'],m['unit'],m['status'],formula(m['numerator']),formula(m['denominator'])] for k,m in analysis['measures'].items()])
        body+=table(['Source metric','Kind','Start','End','Delta (gauges may decrease)','Status','Endpoint status'],
                    [[s['metric'],s['kind'],s['start'],s['end'],s['delta'],s['status'],s['endpoint_status']] for s in analysis['sources'].values()])+'</details>'
    result['store_analysis_caveats']=caveats
    sections.append(section('store-demand','Store demand and space',body))
    access=store_access_analysis(data)
    result['store_access_analysis']=access
    body=''.join('<p>'+html.escape(text)+'</p>' for text in access['caveats'])
    if access['status']=='missing': body+='<p>Store-access telemetry unavailable in this export (missing metric families).</p>'
    elif not access['windows']: body+='<p>Sampled-window telemetry unavailable; only collection/full-population snapshots were captured.</p>'
    body+='<h3>Collection health snapshots</h3>'
    if not access['collection_snapshots']: body+='<p>V2 collection health unavailable in this export.</p>'
    for record in access['collection_snapshots']:
        source=record['source']
        body+='<details><summary>'+html.escape(f"{source['capture']} / {source.get('endpoint',source.get('sample_index'))} / {source['utc']} — {record['runtime_schema']}")+'</summary>'
        body+=table(['Collection field','Value','Status'],[[k,v['value'],v['status']] for k,v in {**record['fields'],'cutoff_lag_seconds':record['cutoff_lag_seconds']}.items()])
        body+='<pre>'+html.escape(json.dumps(record,indent=2,allow_nan=False))+'</pre></details>'
    body+='<h3>Full-population cumulative endpoint demand (separate from sampled windows)</h3>'
    if not access['observed_intervals']: body+='<p>V2 cumulative endpoint rates unavailable in this export.</p>'
    for interval in access['observed_intervals']:
        body+='<h4>'+html.escape(interval['capture'])+'</h4>'
        body+=table(['Scope','Cumulative field','Start','End','Delta','Delta status','Per second','Unit','Rate status'],
                    [[scope,k,m['endpoints']['start']['value'],m['endpoints']['end']['value'],m['delta']['value'],m['delta']['status'],m['per_second']['value'],m['unit'],m['per_second']['status']]
                     for scope,measures in interval['scopes'].items() for k,m in measures.items()])
        body+='<details><summary>Endpoint sources and duration</summary><pre>'+html.escape(json.dumps(interval,indent=2,allow_nan=False))+'</pre></details>'
    for window in access['windows']:
        body+='<h3>'+html.escape(f"{window['runtime_schema']} / {window['window']} / sequence {window['sequence']} — {window['status']}")+'</h3>'
        for variant in window['variants']:
            body+=table(['Window field','Value','Status'],[[k,v['value'],v['status']] for k,v in variant['metadata'].items()])
            body+=table(['Scope','Measure','Value','Status'],[[scope,k,v['value'],v['status']] for scope,s in variant['scopes'].items() for k,v in {**s['counts'],**s['estimates']}.items()])
            body+='<details><summary>Source coverage, snapshot times, validity and reuse time buckets</summary><pre>'+html.escape(json.dumps(variant,indent=2,allow_nan=False))+'</pre></details>'
    body+='<details><summary>Common export process identity</summary><pre>'+html.escape(json.dumps(access['process_identity'],indent=2))+'</pre></details>'
    sections.append(section('store-access','Working-set and write-coalescing windows',body))
    if sched:
        categories=defaultdict(Counter)
        for frames,n in expanded(data,sched,'blocked_stacks'): categories[frames[0]][frames[1]]+=n
        span=(sched['last_ns']-sched['first_ns'])/1e9
        for role_name,states in sorted(sched['roles'].items()):
            lifetime=sum(states.values())
            waits=categories[role_name]
            result['pool_accounting'].append(dict(role=role_name,observed_threads=sum(t['role']==role_name for t in sched['threads']),thread_seconds=lifetime/1e9,states_percent={k:100*v/lifetime if lifetime else None for k,v in states.items()},wait_seconds={k:v/1e9 for k,v in waits.items()},average_parked_workers=waits.get('Rayon pool parking',0)/1e9/span if span else None))
        rows=[[p['role'],p['observed_threads'],p['thread_seconds'],*[p['states_percent'].get(k,0) for k in ('running','runnable','sleeping','uninterruptible','unknown')],p['average_parked_workers']] for p in result['pool_accounting']]
        body=table(['Role / pool','Observed threads','Thread-seconds','Running %','Runnable %','Sleeping %','Uninterruptible %','Unknown %','Average parked workers'],rows)
        body+=table(['Role / pool','Blocked category','Thread-seconds'],[[p['role'],k,v] for p in result['pool_accounting'] for k,v in sorted(p['wait_seconds'].items(),key=lambda x:-x[1])])
    else: body='<p>No scheduler capture: pool utilization and wait attribution unavailable.</p>'
    sections.append(section('pools','Whole-process concurrency and waits','<p>All observed roles receive the same accounting. Sleeping is not proof of contention. Thread-seconds overlap across workers; normalized percentages include unknown lifetime. Exact thread names can be truncated or shared. Missing role/category combinations are not proof of zero cost outside the observed population.</p>'+body))
    common=data.get('common_cpu')
    body='<p>Whole-capture CPU describes all sampled work. The common-window view uses only samples within the observed CPU/scheduler overlap; it is not an exact CPU census.</p>'
    for label,p in [('Whole CPU capture',cpu),('CPU within scheduler overlap',common)]:
        if p:
            body+='<h3>'+label+'</h3>'+table(['CPU role','Sampled seconds','Sample share %'],[[r,n/1e9,100*n/p['period_weight_ns'] if p['period_weight_ns'] else None] for r,n in sorted(p['roles'].items(),key=lambda x:-x[1])])
            hotspots=defaultdict(Counter)
            for frames,n in expanded(data,p,'stacks'): hotspots[frames[0]][frames[-1]]+=n
            body+='<details><summary>Top sampled CPU leaves for every role</summary>'+table(['Role','Leaf (unresolved retained)','Sampled seconds'],[[r,f,n/1e9] for r,leaves in sorted(hotspots.items()) for f,n in leaves.most_common(5)])+'</details>'
        else: body+='<p>Common-window CPU unavailable in this artifact.</p>'
    sections.append(section('cpu-account','Whole-process CPU account',body))
    series=data.get('resource_series',{})
    body='<p>Timestamped samples expose coarse progress/resource trends. Reads are bracketed, not atomic; approximately one-second sampling cannot identify task or phase boundaries. PSI is host-wide; cgroup counters retain their scope.</p>'
    memory_rows=[]; io_rows=[]; pressure_rows=[]; cgroup_rows=[]
    for name,ends in data.get('resource_endpoints',{}).items():
        for side,values in ends.items():
            fields={**numbers(values.get('memory')),**numbers(values.get('process_status'))}
            memory_rows.append([name,side,*[fields[k]/1048576 if k in fields else None for k in ('MemAvailable','VmRSS','RssAnon','RssFile','VmSwap')]])
        a,b=ends['start'],ends['end']
        ia,ib=numbers(a.get('process_io')),numbers(b.get('process_io'))
        io_rows.append([name,*[difference(ia,ib,k) for k in ('read_bytes','write_bytes','rchar','wchar','syscr','syscw')]])
        for resource in ('cpu','memory','io'):
            for level in ('some','full'):
                def psi(values):
                    text=(values.get('pressure') or {}).get(resource,'')
                    line=next((line for line in text.splitlines() if line.startswith(level+' ')), '')
                    m=re.search(r'total=(\d+)',line)
                    return int(m[1]) if m else None
                x,y=psi(a),psi(b)
                pressure_rows.append([name,resource,level,(y-x)/1e6 if x is not None and y is not None else None])
        for group,after in (b.get('cgroups') or {}).items():
            before=(a.get('cgroups') or {}).get(group,{})
            for kind in ('cpu.stat','memory.events'):
                x,y=numbers(before.get(kind)),numbers(after.get(kind))
                for key in sorted(x.keys()|y.keys()):
                    cgroup_rows.append([name,group,kind,key,difference(x,y,key)])
    body+=table(['Capture','Endpoint','Available GiB','RSS GiB','Anonymous GiB','File-backed GiB','Swap GiB'],memory_rows)
    body+=table(['Capture','Read bytes Δ','Write bytes Δ','Read chars Δ','Write chars Δ','Read syscalls Δ','Write syscalls Δ'],io_rows)
    body+='<details><summary>Host pressure and cgroup deltas</summary>'+table(['Capture','Resource','PSI level','Pressure seconds Δ'],pressure_rows)+table(['Capture','Cgroup (ancestors overlap)','Counter file','Counter','Delta'],cgroup_rows)+'</details>'
    for name,record in series.items():
        samples=record.get('samples',[]); rows=[]
        for a,b in zip(samples,samples[1:]):
            r=metrics_summary({'start':a,'end':b},manifest['hz'])
            result['resource_series'].append({'series':name,**r})
            rows.append([b['utc'],r['seconds'],r['advanced'],r['rate'],r['gap_end'],r['cpu_cores'],r['major_faults'],(b.get('read_end_ns',0)-b.get('read_start_ns',0))/1e6])
        body+='<h3>'+html.escape(name)+'</h3>'+table(['UTC end','Seconds','Advance','Slots/s','Lag end','CPU cores','Major faults','Read bracket ms'],rows)
    if not series: body+='<p>No retained resource time series in this artifact; endpoint evidence follows.</p>'
    body+='<details><summary>Memory, I/O, pressure and cgroup samples (complete numeric evidence)</summary><pre>'+html.escape(json.dumps({'endpoints':data.get('resource_endpoints',{}),'memory':data.get('memory_snapshots',{}),'series':series},indent=2))+'</pre></details>'
    sections.append(section('resources','Memory, storage, pressure and progress over time',body))
    body='<p>All captured BM metric families are included, covering workload, ingress, replay, persistence and background services when emitted. Values are endpoints and arithmetic differences, not automatically counter rates. Missing series are unavailable. Negative counter deltas require reset investigation; gauges may decrease normally.</p>'
    for name,ends in data.get('metric_endpoints',{}).items():
        a,b=ends['start'],ends['end']
        rows=[[k,a.get(k),b.get(k),b[k]-a[k] if k in a and k in b else None] for k in sorted(a.keys()|b.keys())]
        body+='<details><summary>'+html.escape(name)+'</summary>'+table(['Metric','Start','End','Difference'],rows)+'</details>'
    sections.append(section('metrics','Complete workload and subsystem metrics',body))
    body='<p>Largest wall contributors are ranked within each lifecycle above; CPU consumers and wait mechanisms have independent rankings. They are not a combined bottleneck score or a claim of removable time.</p><ul><li>Application phase/task markers are absent: no exact ready-work starvation, dependency-chain or completion-to-dispatch attribution.</li><li>Sampled switch stacks may have incomplete ancestry or folded symbols; channel payload names do not establish the owning task.</li><li>Historical exports retain their original classifier results. Re-export raw captures to apply the current conservative wait classifier.</li><li>Workload changes, page residency and profiling overhead can change observed costs. Co-occurrence in a coarse interval does not establish causation.</li></ul>'
    body+='<details><summary>Capture selection, rejected captures and decoder diagnostics</summary><pre>'+html.escape(json.dumps({'selection':data.get('capture_selection'),'warnings':data.get('decode_warnings'),'scheduler_quality':sched.get('quality') if sched else None},indent=2))+'</pre></details>'
    sections.append(section('findings','Findings and unresolved attribution',body))
    return ''.join(sections),result


def render(directory, quiet=False, final_only=False):
    data=compact(json.loads((directory/'profile.json').read_text()))
    if not final_only:
        (directory/'profile.json').write_text(json.dumps(data,separators=(',',':'))+'\n')
    cpu,sched=data['cpu'],data.get('scheduler')
    allcpu=expanded(data,cpu,'stacks')
    blocked=expanded(data,sched,'blocked_stacks') if sched else []
    is_replay=lambda s: s[0] in ('Transaction handlers','Transaction handlers (stack-inferred)',
        'Feed / coordinator (shared name)','Verification','Flush','Exec pool / rebase / helpers',
        'SBF execution (JIT leaf, unwound-truncated)','Other replay','Native replay scheduler')
    is_worker=lambda s: s[0].startswith('Transaction handlers') or s[0] in (
        'Exec pool / rebase / helpers','SBF execution (JIT leaf, unwound-truncated)')
    worker_role=('Transaction handlers' if 'Transaction handlers' in sched['roles'] else 'Exec pool / rebase / helpers') if sched else None
    groups=[('cpu-all','All bm CPU',allcpu,'sampled CPU-clock period weight'),
            ('blocked-all','All bm blocked stacks',blocked,'measured blocked thread duration; includes idle time'),
            ('cpu-replay','Replay CPU',[x for x in allcpu if is_replay(x[0])],'sampled CPU-clock period weight'),
            ('cpu-handlers','Execution-worker CPU (transactions, rebase and helpers)',[x for x in allcpu if is_worker(x[0])],'sampled CPU-clock period weight'),
            ('blocked-replay','Replay blocked time · includes idle parking',[x for x in blocked if is_replay(x[0])],'measured blocked duration, excluding runnable delay'),
            ('blocked-handlers','Execution-worker blocked time (includes parking)',[x for x in blocked if is_worker(x[0])],'measured blocked duration, excluding runnable delay'),
            ('blocked-handlers-other','Other execution-worker blocking (job waits and Rayon parking removed)',
             [x for x in blocked if is_worker(x[0]) and x[0][1] not in ('Handler waiting for next job (dispatch cause unknown)','Rayon pool parking')],
             'remaining blocked duration; not proven assigned-work time')]
    flame_sections=[]
    for name,title,stacks,units in groups:
        if not stacks:
            flame_sections.append(f'<section id="{name}"><h2>{title}</h2><p>No samples in this population.</p></section>')
            continue
        svg=flamegraph(stacks,title,units)
        if not final_only:
            (directory/(name+'.svg')).write_text(svg+'\n')
            speedscope(stacks,title,directory/(name+'.speedscope.json'))
        links='' if final_only else f'<p><a href="{name}.svg">Standalone SVG</a> · <a href="{name}.speedscope.json">Speedscope file</a> (use Left Heavy / Sandwich for aggregate samples)</p>'
        flame_sections.append(f'<section id="{name}"><h2>{title}</h2>{links}<div class="scroll">{svg}</div></section>')
    overview,accounting=story(data)
    # Chrome trace-event export uses exact TID lanes; no merged handler lifetimes.
    if sched:
        origin=sched['first_ns']
        events=[]
        for r in sched['threads']:
            events.append({'ph':'M','name':'thread_name','pid':data['manifest']['pid'],'tid':r['tid'],
                           'args':{'name':r['name']+' / '+str(r['tid'])}})
        for tid,a,b,state,cpu_id in sched['timeline']:
            if b>a:
                events.append({'ph':'X','name':state,'cat':'scheduler','pid':data['manifest']['pid'],'tid':tid,
                                'ts':(a-origin)/1000,'dur':(b-a)/1000,'args':{'cpu':cpu_id}})
        for record in data.get('resource_series',{}).values():
            for sample in record.get('samples',[]):
                t=int(sample['monotonic']*1e9)
                if origin<=t<=sched['last_ns']:
                    keys=('bm_replay_shadow_processed_slot','bm_tip_slot','bm_ingest_live_tip_slot')
                    events.append(dict(ph='C',name='Progress (coarse metric sample)',pid=data['manifest']['pid'],tid=0,ts=(t-origin)/1000,args={k:sample['metrics'][k] for k in keys if k in sample['metrics']}))
        if not final_only:
            (directory/'threads.perfetto.json').write_text(json.dumps({'traceEvents':events,'displayTimeUnit':'ms'},separators=(',',':'))+'\n')
    states=('running','runnable','sleeping','uninterruptible','unknown')
    colors={'running':'#168977','runnable':'#df9418','sleeping':'#7e8fa8','uninterruptible':'#ca5365','unknown':'#cdd5dd'}
    rolerows=[]
    if sched:
        for r,v in sorted(sched['roles'].items(),key=lambda x:-sum(x[1].values())):
            total=sum(v.values()); pcs=[100*v.get(s,0)/total for s in states]
            rolerows.append('<tr><th>'+html.escape(r)+'</th><td>'+f'{total/1e9:.3f}'+'</td>'+''.join(f'<td>{p:.2f}%</td>' for p in pcs)+'</tr>')
    # All observed roles use the same timeline, including short-lived threads.
    if sched:
        selected=sorted(sched['threads'],key=lambda r:(r['role'],r['name'],r['born']))
        selected_ids={r['tid']:i for i,r in enumerate(selected)}
        w,h=1800,110+len(selected)*25; left=285; plotw=w-left-25; span=sched['last_ns']-origin
        timeline=[f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}"><style>text{{font:12px Arial;fill:#253746}}</style><rect width="{w}" height="{h}" fill="white"/><text x="12" y="24" style="font-size:20px">P1 scheduler timeline · selected exact thread lifetimes</text>']
        for i in range(6):
            x=left+i*plotw/5
            timeline.append(f'<line x1="{x}" x2="{x}" y1="48" y2="{h-40}" stroke="#dae1e6"/><text x="{x}" y="44">{span/1e9*i/5:.2f}s</text>')
        for r in selected:
            yy=65+selected_ids[r['tid']]*25
            timeline.append(f'<text x="10" y="{yy+12}">{r["name"]} / {r["tid"]}</text>')
        for tid,a,b,state,cpuid in sched['timeline']:
            if tid not in selected_ids: continue
            x=left+(a-origin)/span*plotw; wid=(b-a)/span*plotw; yy=65+selected_ids[tid]*25
            timeline.append(f'<rect x="{x:.4f}" y="{yy}" width="{wid:.4f}" height="18" fill="{colors[state]}"><title>{state}: {(b-a)/1e6:.3f} ms; CPU {cpuid}</title></rect>')
        for i,s in enumerate(states):
            timeline.append(f'<rect x="{left+i*235}" y="{h-24}" width="12" height="12" fill="{colors[s]}"/><text x="{left+18+i*235}" y="{h-13}">{s}</text>')
        timeline.append('</svg>'); timeline=''.join(timeline)
        timeline=timeline.replace('P1 scheduler timeline',html.escape(data['manifest'].get('host','bm'))+' scheduler timeline')
        ET.fromstring(timeline)
        if not final_only:
            (directory/'thread-timeline.svg').write_text(timeline+'\n')
    else:
        span=0
        timeline='<p class="note">No scheduler or switch-stack capture in this session; thread-state and blocked-stack attribution requires the joint capture set.</p>'
    cpu_table=[]
    for name,weight in sorted(cpu['roles'].items(),key=lambda x:-x[1]):
        cpu_table.append(f'<tr><th>{html.escape(name)}</th><td>{weight/1e9:.3f}</td><td>{weight/cpu["period_weight_ns"]*100:.2f}%</td></tr>')
    handler_wait=Counter()
    for frames,weight in blocked:
        if frames[0]==worker_role: handler_wait[frames[1]]+=weight
    baselines=[]
    for name,r in sorted(data['envelopes'].items(),key=lambda x:x[1]['start']):
        rate=f'{r["rate"]:.3f}' if r['rate'] is not None else 'unavailable'
        cores=f'{r["cpu_cores"]:.3f}' if r['cpu_cores'] is not None else 'unavailable'
        gap=f'{r["gap_end"]-r["gap_start"]:+.0f}' if r['gap_end'] is not None and r['gap_start'] is not None else 'unavailable'
        baselines.append(f'<tr><th>{html.escape(name)}</th><td>{r["start"][11:19]}–{r["end"][11:19]}</td><td>{rate}</td><td>{cores}</td><td>{gap}</td></tr>')
    worker_states=sched['roles'].get(worker_role,{}) if sched and worker_role else {}
    worker_total=sum(worker_states.values())
    quality=dict(cpu_samples=cpu['samples'],cpu_sample_span_s=(cpu['last_ns']-cpu['first_ns'])/1e9,
                 cpu_period_weight_s=cpu['period_weight_ns']/1e9,
                 unresolved_cpu_leaf_pct=100*cpu['quality'].get('unresolved_leaf_weight_ns',0)/cpu['period_weight_ns'],
                 cpu_census_check=cpu.get('census_check'),repeat_leaf_only_census_check=data.get('cpu_repeat',{}).get('census_check'),env=data['manifest']['env'])
    if sched:
        quality.update(scheduler_span_s=span/1e9,scheduler_threads=sched['thread_count'],
                  stack_matched_blocked_pct=100*sched['stack_matched_blocked_ns']/sched['blocked_ns'] if sched['blocked_ns'] else None,
                  scheduler_quality=sched['quality'],worker_role=worker_role,worker_blocked_categories_ns=dict(handler_wait))
    quality['cpu_role_sample_percent']={r:100*w/cpu['period_weight_ns'] for r,w in cpu['roles'].items()}
    quality['worker_state_percent']={s:100*v/worker_total for s,v in worker_states.items()} if worker_total else {}
    quality['worker_job_wait_percent_of_lifetime']=100*handler_wait['Handler waiting for next job (dispatch cause unknown)']/worker_total if worker_total else None
    quality['worker_paging_wait_percent_of_lifetime']=100*handler_wait['File-backed paging stack']/worker_total if worker_total else None
    quality['cpu_categories_percent']={k:100*v/cpu['period_weight_ns'] for k,v in cpu['categories'].items()}
    quality['cpu_leaf_top']=cpu['leaf_top']
    inclusive=Counter()
    for frames,weight in allcpu:
        for frame in set(frames[1:]): inclusive[frame]+=weight
    quality['cpu_inclusive_top']=[{'frame':f,'sample_percent':100*w/cpu['period_weight_ns']} for f,w in inclusive.most_common(30)]
    quality['capture_envelopes']=data['envelopes']
    quality['whole_process']=accounting
    def memory_fields(text):
        wanted={'MemAvailable','MemTotal','VmRSS','RssAnon','RssFile','Shmem'}
        result={}
        for line in (text or '').splitlines():
            fields=line.split()
            if len(fields)>=2 and fields[0].rstrip(':') in wanted:
                result[fields[0].rstrip(':')+'_GiB']=int(fields[1])/1048576
        return result
    quality['memory_endpoints']={name:{side:{**memory_fields(values.get('memory')),
        **memory_fields(values.get('process_status'))} for side,values in endpoints.items()}
        for name,endpoints in data.get('resource_endpoints',{}).items()}
    (directory/'summary.json').write_text(json.dumps(quality,indent=2)+'\n')
    coverage=(f'<p>CPU samples cover '+f'{quality["cpu_sample_span_s"]:.3f}s; unresolved leaf weight is {quality["unresolved_cpu_leaf_pct"]:.2f}%. Scheduler stream covers {quality["scheduler_span_s"]:.3f}s across {quality["scheduler_threads"]} thread lifetimes; {quality["stack_matched_blocked_pct"]:.2f}% of classified blocked duration has a matched stack.'+'</p>'
              if sched else
              f'<p>CPU samples cover '+f'{quality["cpu_sample_span_s"]:.3f}s; unresolved leaf weight is {quality["unresolved_cpu_leaf_pct"]:.2f}%. No scheduler or switch-stack capture in this session, so thread-state and blocked-stack attribution is absent.'+'</p>')
    thread_links=('<p><a href="threads.perfetto.json">Complete replay-thread Perfetto trace</a> · <a href="thread-timeline.svg">Timeline SVG</a></p>' if sched else
                  '<p>Thread-state views are absent because this session has no scheduler capture.</p>')
    page='''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>P1 flamegraph profile · 12 September 2026</title><style>
body{font:15px system-ui,sans-serif;background:#f3f6f8;color:#203746;margin:0;padding:28px}main{max-width:1800px;margin:auto}h1{font-size:34px;letter-spacing:-1px}p,li{line-height:1.65}section{margin:22px 0;padding:22px;border:1px solid #dce4e8;background:white;border-radius:7px}.scroll{overflow:auto}svg{width:100%;height:auto;min-width:1200px}a{color:#087887}table{border-collapse:collapse;width:100%;font-size:13px}th,td{padding:8px 12px;border-bottom:1px solid #dce4e8;text-align:right}th:first-child{text-align:left}.note{border-left:4px solid #ca8b24;padding:8px 16px;background:#fff7e8}nav{position:sticky;top:0;padding:14px 0;background:#f3f6f8;z-index:2}.badge{color:#087887;font-weight:700;letter-spacing:2px;font-size:12px}@page{size:A3 landscape;margin:12mm}@media print{body{padding:0;background:white;print-color-adjust:exact}nav{display:none}section{break-before:page;border:0;padding:0}svg{min-width:0}.scroll{overflow:visible}tr{break-inside:avoid}}
</style><main><div class="badge">BLOCKMACHINE / P1 / 2026-09-12</div><h1>CPU work, blocked stacks and thread scheduling</h1>
<p>Existing run: <strong>8f09ea1 · PID 295233</strong>. Attached captures; no replay stop, rebuild, checkpoint reopen or snapshot fetch.</p>
<nav><a href="#cpu-all">CPU</a> · <a href="#cpu-handlers">Handler CPU</a> · <a href="#blocked-handlers">Handler blocked stacks</a> · <a href="#threading">Threading</a> · <a href="#quality">Evidence quality</a> · <a href="README.md">Report</a></nav>
<p class="note"><strong>Different denominators.</strong> CPU widths are sampled CPU-clock period weights. Blocked widths are joined scheduler durations, excluding runnable delay but including idle parking. Neither is a partition of bank wall time. Missing task markers prevent separating every handler's idle parking from assigned-work waits.</p>
<p class="note"><strong>Configuration differs from the old canaries.</strong> None of the allowlisted BM cache/read-ahead/timeline options was set in this process. This is the source-default configuration, not the earlier tier-3 / byte-ranking / absence-cache treatment.</p>
'''+''.join(flame_sections)+'<section id="threading"><h2>Thread states</h2><p>Percentages use each role’s summed observed thread lifetimes. Sleeping may be expected parking; uninterruptible is not synonymous with storage. Unknown includes censored boundaries and inconsistent transitions. Thread names can be shared by the feed and scoped coordinator.</p><div class="scroll">'+timeline+'</div>'+thread_links+'<table><tr><th>Role</th><th>Thread-seconds</th>'+''.join('<th>'+s+'</th>' for s in states)+'</tr>'+''.join(rolerows)+'</table></section><section><h2>CPU sample distribution</h2><p>Period-weighted samples, not an exact CPU census. The profile includes ephemeral handlers; user stacks can truncate and JIT code can remain unresolved.</p><table><tr><th>Role</th><th>Sample weight, seconds</th><th>Share</th></tr>'+''.join(cpu_table)+'</table></section><section id="quality"><h2>Evidence quality and capture envelopes</h2><p>The direct --off-cpu backend ignored the option (BPF skeletons absent). The system-wide DWARF switch pilot lost one chunk and is rejected. Selected captures have no recorder loss warning. Frame-pointer switch stacks provide kernel wait context but incomplete user ancestry. Only unique matches within 50 µs and blocked intervals ≥100 µs are attributed; the rest remain unattributed.</p>'+coverage+'<p>The table below uses the complete collector envelope, including perf startup/finalization. It is not the exact CPU sampling interval. Different replayed slots and short windows prevent a causal overhead percentage.</p><table><tr><th>Capture</th><th>UTC envelope</th><th>Advanced slots/s</th><th>Process CPU cores</th><th>Gap change</th></tr>'+''.join(baselines)+'</table></section></main></html>'
    host=html.escape(data['manifest'].get('host','bm-eu-p1'))
    date=html.escape(data['manifest']['utc'][:10])
    revision=data['manifest']['revision']['stdout'].strip()[:7]
    page=page.replace('8f09ea1 · PID 295233',f'{html.escape(revision)} · PID {data["manifest"]["pid"]}')
    page=page.replace('P1',host).replace('12 September 2026',date).replace('2026-09-12',date)
    page=page.replace('Handler CPU','Worker CPU').replace('Handler blocked stacks','Worker blocked stacks')
    page=page.replace('<h1>CPU work, blocked stacks and thread scheduling</h1>', '<h1>Whole-process performance account</h1>')
    page=page.replace('Complete replay-thread Perfetto trace','All observed-thread Perfetto trace')
    page=page.replace('selected exact thread lifetimes','all observed thread lifetimes')
    page=page.replace('<nav>', '<nav><a href="#context">Context</a> · <a href="#progress">Progress</a> · <a href="#wall">Wall time</a> · <a href="#pools">All pools</a> · <a href="#resources">Resources</a> · <a href="#metrics">Metrics</a> · <a href="#findings">Findings</a> · ')
    page=page.replace('<section id="cpu-all">',overview+'<section id="cpu-all">',1)
    page=page.replace(' · <a href="README.md">Report</a>','')
    page=page.replace('None of the allowlisted BM cache/read-ahead/timeline options was set in this process. This is the source-default configuration, not the earlier tier-3 / byte-ranking / absence-cache treatment.',
        'Allowlisted startup options: '+html.escape(json.dumps(data['manifest']['env']))+'. Options are evidence of startup inputs, not proof that this revision consumes them.')
    page=page.replace('The direct --off-cpu backend ignored the option (BPF skeletons absent). The system-wide DWARF switch pilot lost one chunk and is rejected.',
        'This report uses CPU sampling and scheduler/switch-stack reconstruction. Rejected or unavailable backends are recorded in the accompanying evidence report.')
    note='<p class="note">Persistent execution-pool lifetimes include transaction handling, rebase/finalization work and parking. Their state percentages are not transaction-handler active-time percentages. Only stack-evidenced execution is labeled transaction work; no bank/task critical path is reconstructed.</p>'
    census=quality['repeat_leaf_only_census_check']
    if census and census['sample_to_proc_ratio'] is not None:
        note+=f'<p class="note">Separate high-frequency leaf-only repeat: sampled/process CPU ratio {100*census["sample_to_proc_ratio"]:.2f}% over a matched inner interval. This is a coverage check, not a replacement callgraph or causal overhead measurement.</p>'
    page=page.replace('<section id="quality"><h2>Evidence quality and capture envelopes</h2>', '<section id="quality"><h2>Evidence quality and capture envelopes</h2>'+note)
    page=page.replace('<main>', '<style>@media print{.scroll{overflow:visible;break-inside:avoid}svg{max-height:215mm;min-width:0;object-fit:contain}section{break-inside:auto}h2{break-after:avoid}tr{break-inside:avoid}}</style><main>',1)
    if final_only:
        page=page.replace('<p><a href="threads.perfetto.json">All observed-thread Perfetto trace</a> · <a href="thread-timeline.svg">Timeline SVG</a></p>',
                           '<p>The observed-thread timeline is embedded above. Render without --final-only to generate auxiliary trace exports.</p>')
    (directory/'index.html').write_text(page+'\n')
    for file in directory.glob('*.speedscope.json'):
        spec=json.loads(file.read_text()); frames=spec['shared']['frames']
        for profile in spec['profiles']:
            assert len(profile['samples'])==len(profile['weights'])
            assert sum(profile['weights'])==profile['endValue']-profile['startValue']
            assert all(0<=i<len(frames) for s in profile['samples'] for i in s)
    assert sum(cpu['roles'].values())==cpu['period_weight_ns']
    if sched:
        assert sum(sched['wait_categories'].values())==sched['blocked_ns']
        assert all(sum(t['states'].values())==t['lifetime_ns'] for t in sched['threads'])
    if not quiet:
        print(json.dumps(quality,indent=2))
    for frames,weight in sorted(blocked,key=lambda x:-x[1]):
        if not quiet and frames[0]==worker_role and weight>=200_000_000:
            print('HANDLER WAIT',round(weight/1e9,3),frames[1],*[display_name(f)[:180] for f in frames[2:] if '(bm)' in f])


def self_test():
    def e(t,event,trace,tid=1): return dict(t=t,cpu=0,pid=10,tid=tid,comm='bmReplayFlow00',event=event,trace=trace,stack=[])
    def switch(t,prev,nxt,state): return e(t,'sched:sched_switch',f'prev_comm=bmReplayFlow00 prev_pid={prev} prev_prio=120 prev_state={state} ==> next_comm=bmReplayFlow00 next_pid={nxt} next_prio=120')
    scale=1_000_000
    raw=[switch(0,0,1,'R'),switch(2*scale,1,0,'S'),
         e(7*scale,'sched:sched_wakeup','comm=bmReplayFlow00 pid=1 prio=120 target_cpu=0',tid=0),
         switch(9*scale,0,1,'R'),switch(12*scale,1,0,'R')]
    stack=dict(raw[1],t=raw[1]['t']+1000,stack=['schedule ([kernel.kallsyms])','filemap_fault ([kernel.kallsyms])'])
    r=scheduler_profile(raw,[stack],{'1':{'comm':'bmReplayFlow00'}},10)
    s=next(x for x in r['threads'] if x['tid']==1)['states']
    assert s=={'running':5*scale,'sleeping':5*scale,'runnable':2*scale},s
    assert r['stack_matched_blocked_ns']==5*scale
    # Missing switch-in: the interval must become unknown, not be assigned to
    # blocking or CPU. Ambiguous stack matches must remain unattributed.
    missing=scheduler_profile([raw[0],raw[1],switch(8*scale,1,0,'S'),raw[-1]],[],{'1':{'comm':'bmReplayFlow00'}},10)
    assert next(x for x in missing['threads'] if x['tid']==1)['states']['unknown']>=6*scale
    ambiguous=scheduler_profile(raw,[stack,dict(stack,t=stack['t']+1)],{'1':{'comm':'bmReplayFlow00'}},10)
    assert ambiguous['stack_matched_blocked_ns']==0
    parking=dict(stack,stack=['futex_wait ([kernel.kallsyms])','crossbeam_channel::flavors::list::Channel<ExecJob>::recv (bm)'])
    pr=scheduler_profile(raw,[parking],{'1':{'comm':'bmReplayFlow00'}},10)
    assert pr['wait_categories']['Handler waiting for next job (dispatch cause unknown)']==5*scale
    for frame,expected in [('<rayon_core::sleep::Sleep>::sleep::<closure> (bm)','Rayon pool parking'),
                           ('<rayon_core::sleep::Sleep>::wake_specific_thread (bm)','Rayon synchronization (idle cause unresolved)'),
                           ('crossbeam_channel::Channel<DagWork>::recv (bm)','Channel receive (payload/cause unresolved)')]:
        fixture=dict(stack,stack=['futex_wait ([kernel.kallsyms])',frame])
        classified=scheduler_profile(raw,[fixture],{'1':{'comm':'bmReplayFlow00'}},10)
        assert classified['wait_categories'][expected]==5*scale,classified
    background=scheduler_profile(raw,[stack],{'1':{'comm':'solGossipWork00'}},10)
    assert background['timeline'], 'background lanes must not be filtered out'
    census_events=[dict(t=t,period=1_000_000,tid=1,comm='bmReplayFlow00',stack=['f (bm)']) for t in (1,2,3,4)]
    cr=cpu_profile(census_events,[],[{'monotonic_ns':2,'proc':{'utime':0,'stime':0}}, {'monotonic_ns':4,'proc':{'utime':1,'stime':0}}],100)
    assert cr['census_check']['sample_to_proc_ratio']==.2
    assert role('bmReplayExec00')=='Exec pool / rebase / helpers'
    pooled=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayExec00',stack=['execute_and_commit_entry (bm)'])],[])
    assert pooled['roles']=={'Transaction handlers (stack-inferred)':5}
    idle=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayExec00',stack=['rayon_core::sleep (bm)'])],[])
    assert idle['roles']=={'Exec pool / rebase / helpers':5}
    jit=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayExec00',stack=['[unknown] (perf-123.map)'])],[])
    assert jit['roles']=={'SBF execution (JIT leaf, unwound-truncated)':5}
    assert jit['categories']=={'SBF execution (JIT leaf, truncated)':5}
    assert jit['quality']['unresolved_leaf_weight_ns']==5
    libc=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayExec00',stack=['[unknown] (libc.so.6)'])],[])
    assert libc['roles']=={'Exec pool / rebase / helpers':5}
    assert libc['categories']=={'Unresolved leaf / generated code':5}
    kern=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayExec00',stack=['[unknown] ([kernel.kallsyms])'])],[])
    assert kern['roles']=={'Exec pool / rebase / helpers':5}
    # Offline rendering covers missing series, zero progress and counter resets.
    import tempfile
    wall_key='bm_replay_wall_stage_ns_total{scope="feed",stage="idle"}'
    def snap(t,value):
        return dict(utc=f'2026-09-21T00:00:0{t}+00:00',monotonic=t,metrics={wall_key:value,'bm_replay_shadow_processed_slot':10},proc=dict(utime=t,stime=0,majflt=t))
    envelope=metrics_summary(dict(start=snap(1,2e9),end=snap(2,1e9)),100)
    assert envelope['wall_ms_per_advanced_slot']['feed']['idle'] is None
    assert envelope['wall_seconds']['feed']['idle'] is None
    assert envelope['counter_resets']==[wall_key]
    fixture=dict(manifest=dict(pid=10,host='fixture',utc='2026-09-21',revision={'stdout':'fixture'},env={},hz=100),cpu=pooled,scheduler=r,envelopes={'baseline':envelope},metric_endpoints={'baseline':{'start':{'<metric>':1},'end':{'<metric>':2}}})
    overview,account=story(fixture)
    assert '&lt;metric&gt;' in overview and '<metric>' not in overview
    assert 'Store demand and space' in overview
    assert account['store_analysis']['baseline']['measures']['callback_mean_ns']['status']=='missing'
    # Old exports without metric_endpoints still render explicit unavailable evidence.
    old=dict(fixture); del old['metric_endpoints']
    old_page,old_account=story(old)
    assert 'Store demand and space' in old_page
    assert old_account['store_analysis']['baseline']['sources']['cache_hits']['status']=='missing'
    assert old_account['store_access_analysis']['status']=='missing'
    assert 'Store-access telemetry unavailable' in old_page
    # Authoritative emit-schema fixture: selected keys, not a 1/64 operation sample.
    def access_fixture(sequence=7,label='1s'):
        metrics={}
        def put(family,labels,value):
            metrics['bm_store_access_'+family+'{'+','.join(f'{k}="{v}"' for k,v in labels.items())+'}']=value
        metadata=dict(sequence=sequence,duration_seconds={'1s':1,'10s':10,'60s':60}[label],
                      inclusion_probability=1/64,selected_keys=2,drops=0,loss_total=4,
                      overflow_ops=0,pending_at_close=0,valid=1,complete=1,skipped_windows=3,
                      key_capacity=8192,table_storage_bytes=12582912)
        for k,v in metadata.items(): put('window',dict(window=label,field=k),v)
        for scope in ('svm','alt','root_attempt'):
            root=scope=='root_attempt'
            counts=dict(observed_ops=100,observed_payload_bytes=1000,observed_absent_ops=1,
                        observed_zero_live_ops=2,observed_encoded_bytes=7336 if root else 0,
                        sampled_ops=4,sampled_payload_bytes=40,sampled_absent_ops=1,
                        sampled_encoded_bytes=232 if root else 0,distinct_keys=2,
                        latest_payload_bytes=10,max_payload_bytes=30,latest_live_keys=1,
                        latest_encoded_bytes=74 if root else 0,reused_read_ops=0 if root else 2,
                        read_after_write_ops=0 if root else 1)
            counts.update(estimated_distinct_keys=128,estimated_latest_payload_bytes=640,
                          estimated_max_payload_bytes=1920,estimated_latest_encoded_bytes=4736 if root else 0,
                          estimated_coalescible_encoded_bytes=10112 if root else 0)
            for k,v in counts.items(): put('scope',dict(window=label,scope=scope,field=k),v)
            for b in range(64): put('reuse',dict(window=label,scope=scope,bucket=b),2 if b==4 and not root else 0)
        return metrics
    access_metrics=access_fixture()
    def access_data(metrics):
        return dict(manifest=dict(host='fixture',pid=10,proc=dict(starttime=123)),
                    envelopes={'baseline':dict(start='capture-start',end='capture-end')},
                    metric_endpoints={'baseline':dict(start=metrics,end=metrics)})
    valid_access=store_access_analysis(access_data(access_metrics))
    w=valid_access['windows'][0]; v=w['variants'][0]
    assert w['status']=='ok' and len(v['sources'])==2
    assert valid_access['process_identity']['starttime']==123
    assert v['metadata']['skipped_windows']['value']==3 # Information, not an idle interval or validity flag.
    assert v['sources'][0]['utc']=='capture-start'
    assert v['sources'][0]['kind']=='capture_endpoint_snapshot'
    assert v['scopes']['svm']['counts']['sampled_ops']['value']==4
    assert v['scopes']['svm']['counts']['observed_ops']['value']==100
    assert v['scopes']['root_attempt']['estimates']['estimated_coalescible_encoded_bytes']['value']==10112
    repeated=access_data(access_metrics)
    reordered={re.sub(r'window="1s",field="([^"]+)"',r'field="\1",window="1s"',k):v for k,v in access_metrics.items()}
    repeated['resource_series']={'resources-fixture':{'samples':[
        dict(utc=f'sample-{i}',monotonic=i,metrics=reordered) for i in range(5)]}}
    repeated['metric_endpoints']['later']=dict(start=access_fixture(8),end=access_fixture(8))
    repeated['metric_endpoints']['wide']=dict(start=access_fixture(7,'10s'),end=access_fixture(7,'10s'))
    dedup=store_access_analysis(repeated)
    assert len(dedup['windows'])==3 # Same sequence on different duration tracks stays separate.
    assert len(dedup['windows'][0]['variants'][0]['sources'])==7
    assert dedup['windows'][0]['variants'][0]['sources'][-1]['utc']=='sample-4'
    for field_name,bad_value in [('valid',0),('valid',2),('complete',0),('drops',1),
                                 ('overflow_ops',1),('pending_at_close',1),('sequence',-1),
                                 ('sequence',.5),('sequence',2**53),('sequence',float('nan')),
                                 ('duration_seconds',0),('duration_seconds',float('inf')),
                                 ('inclusion_probability',0),('selected_keys',8193),
                                 ('skipped_windows',-1),('key_capacity',-1),('loss_total',-1)]:
        bad=dict(access_metrics); bad[f'bm_store_access_window{{window="1s",field="{field_name}"}}']=bad_value
        analysis=store_access_analysis(access_data(bad))
        for window in analysis['windows']:
            assert window['status']=='unavailable_estimates'
            for scope in window['variants'][0]['scopes'].values():
                assert all(e['value'] is None for e in scope['estimates'].values())
        json.dumps(analysis,allow_nan=False)
    # Every required window field missing invalidates estimates, including pending/skipped evidence.
    for key in [k for k in access_metrics if k.startswith('bm_store_access_window{')]:
        bad=dict(access_metrics); del bad[key]
        assert store_access_analysis(access_data(bad))['windows'][0]['status']=='unavailable_estimates'
    estimate_key='bm_store_access_scope{window="1s",scope="svm",field="estimated_latest_payload_bytes"}'
    for value in (None,float('nan'),float('inf'),-1,641):
        bad=dict(access_metrics)
        if value is None: del bad[estimate_key]
        else: bad[estimate_key]=value
        analysis=store_access_analysis(access_data(bad))
        estimate=analysis['windows'][0]['variants'][0]['scopes']['svm']['estimates']['estimated_latest_payload_bytes']
        assert estimate['value'] is None # Never repair a missing/NaN estimate from latest_payload_bytes.
        json.dumps(analysis,allow_nan=False)
    for name,value in [('observed_ops',None),('sampled_ops',101),('distinct_keys',3),
                       ('latest_encoded_bytes',1),('observed_payload_bytes',float('nan'))]:
        bad=dict(access_metrics); key=f'bm_store_access_scope{{window="1s",scope="svm",field="{name}"}}'
        if value is None: del bad[key]
        else: bad[key]=value
        scope=store_access_analysis(access_data(bad))['windows'][0]['variants'][0]['scopes']['svm']
        assert scope['issues'] and all(e['value'] is None for e in scope['estimates'].values())
    bad=dict(access_metrics); del bad['bm_store_access_reuse{window="1s",scope="svm",bucket="4"}']
    scope=store_access_analysis(access_data(bad))['windows'][0]['variants'][0]['scopes']['svm']
    assert scope['reuse_ns_log2']['4']==dict(value=None,status='missing')
    assert scope['reuse_issues']==['4:missing']
    conflict=access_data(access_metrics)
    conflict['metric_endpoints']['baseline']['end']=dict(access_metrics)
    conflict['metric_endpoints']['baseline']['end'][estimate_key]=float('nan')
    conflicting=store_access_analysis(conflict)['windows'][0]
    assert conflicting['status']=='conflicting_snapshots' and len(conflicting['variants'])==2
    assert all(e['value'] is None for variant in conflicting['variants'] for s in variant['scopes'].values() for e in s['estimates'].values())
    access_page,access_account=story(dict(fixture,metric_endpoints=access_data(access_metrics)['metric_endpoints']))
    assert 'Working-set and write-coalescing windows' in access_page
    assert 'ideal upper bound' in access_page and 'not a cache miss curve' in access_page
    assert 'preexisting window' in access_page and 'RAM metadata' in access_page
    assert access_account['store_access_analysis']['windows'][0]['status']=='ok'
    assert valid_access['windows'][0]['runtime_schema']=='legacy_unversioned'
    explicit_v1=dict(access_metrics)
    explicit_v1['bm_store_access_window{window="1s",field="schema_version"}']=1
    assert store_access_analysis(access_data(explicit_v1))['windows'][0]['runtime_schema']=='v1'
    assert store_access_analysis(access_data(explicit_v1))['windows'][0]['status']=='ok'
    # V2 retains sampled windows but moves all observed demand to cumulative gauges.
    def access_v2(sequence=7,population=100,poll=10):
        metrics={}
        for k,v in access_fixture(sequence).items():
            if 'field="observed_' in k:
                metrics[k.replace('_scope{window="1s",','_observed{')]=v*population
            else: metrics[k]=v
        metrics['bm_store_access_window{window="1s",field="schema_version"}']=2
        metrics['bm_store_access_window{window="1s",field="late_events"}']=0
        health=dict(schema_version=2,loss_total=4,sampled_events_total=80,queue_depth=3,
                    buffered_events=5,pending_producers=2,drain_deferred=1,queue_capacity=16384,
                    buffer_capacity=16384,safe_cutoff_seconds=poll-2,poll_seconds=poll,
                    late_events_total=0,stopped=0)
        for k,v in health.items(): metrics[f'bm_store_access_collection{{field="{k}"}}']=v
        return metrics
    def v2_data():
        result=access_data(access_v2())
        result['envelopes']['baseline']['seconds']=10
        result['metric_endpoints']['baseline']['end']=access_v2(8,102,20)
        return result
    v2=store_access_analysis(v2_data())
    assert v2['schema_version']==2 and len(v2['windows'])==2
    assert all(w['status']=='ok' and w['runtime_schema']=='v2' for w in v2['windows'])
    assert all(not k.startswith('observed_') for w in v2['windows'] for s in w['variants'][0]['scopes'].values() for k in s['counts'])
    assert v2['collection_snapshots'][0]['cutoff_lag_seconds']==dict(value=2,status='ok')
    assert not v2['collection_snapshots'][0]['issues']
    demand_v2=v2['observed_intervals'][0]['scopes']['svm']
    assert demand_v2['observed_ops']['delta']==dict(value=200,status='ok')
    assert demand_v2['observed_ops']['per_second']==dict(value=20,status='ok')
    assert demand_v2['observed_payload_bytes']['per_second']==dict(value=200,status='ok')
    assert v2['observed_intervals'][0]['sources']['start']['utc']=='capture-start'
    repeated_v2=v2_data()
    repeated_v2['resource_series']={'resources-v2':{'samples':[
        dict(utc=f'v2-sample-{i}',metrics=access_v2(7,101+i,11+i)) for i in range(3)]}}
    repeated_report=store_access_analysis(repeated_v2)
    assert len(repeated_report['windows'])==2
    assert len(repeated_report['windows'][0]['variants'])==1 # Changing collection health is not a window conflict.
    assert len(repeated_report['windows'][0]['variants'][0]['sources'])==4
    assert len(repeated_report['collection_snapshots'])==5
    assert len(repeated_report['observed_intervals'])==1
    # Sticky late faults invalidate previously captured windows, even when the
    # latest window's own late_events gauge has not yet been republished.
    for metric in ('bm_store_access_collection{field="late_events_total"}',
                   'bm_store_access_window{window="1s",field="late_events"}'):
        late=v2_data(); late['metric_endpoints']['baseline']['end'][metric]=1
        result=store_access_analysis(late)
        assert result['session_late_events']
        assert all(e['value'] is None for w in result['windows'] for s in w['variants'][0]['scopes'].values() for e in s['estimates'].values())
        assert result['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']['value']==20
    for name,value in [('schema_version',None),('schema_version',3),('schema_version',float('nan')),
                       ('late_events',None),('late_events',-1),('late_events',float('nan')),
                       ('sequence',-1),('drops',1),('overflow_ops',1),('pending_at_close',1),('complete',0)]:
        bad=access_v2(); key=f'bm_store_access_window{{window="1s",field="{name}"}}'
        if value is None: del bad[key]
        else: bad[key]=value
        result=store_access_analysis(access_data(bad))
        assert all(w['status']=='unavailable_estimates' for w in result['windows'])
        json.dumps(result,allow_nan=False)
    # No zero substitution in health or cumulative counters, and no NaN estimate repair.
    for name in ('schema_version','loss_total','sampled_events_total','queue_depth','buffered_events',
                 'pending_producers','drain_deferred','queue_capacity','buffer_capacity',
                 'safe_cutoff_seconds','poll_seconds','late_events_total','stopped'):
        for value in (None,float('nan'),-1):
            bad=access_v2(); key=f'bm_store_access_collection{{field="{name}"}}'
            if value is None: del bad[key]
            else: bad[key]=value
            result=store_access_analysis(access_data(bad))
            record=result['collection_snapshots'][0]
            assert record['fields'][name]['value'] is None and record['issues']
            if name in ('poll_seconds','safe_cutoff_seconds'): assert record['cutoff_lag_seconds']['value'] is None
            json.dumps(result,allow_nan=False)
    for name,value in [('queue_depth',16385),('buffered_events',16385),('drain_deferred',2),
                       ('stopped',2),('safe_cutoff_seconds',11)]:
        bad=access_v2(); bad[f'bm_store_access_collection{{field="{name}"}}']=value
        result=store_access_analysis(access_data(bad))
        assert result['collection_snapshots'][0]['issues']
        if name=='safe_cutoff_seconds': assert result['collection_snapshots'][0]['cutoff_lag_seconds']['value'] is None
    observed_key='bm_store_access_observed{scope="svm",field="observed_ops"}'
    for value,status in [(None,'missing'),(float('nan'),'nonfinite'),(-1,'negative'),(9999,'reset')]:
        bad=v2_data(); end=bad['metric_endpoints']['baseline']['end']
        if value is None: del end[observed_key]
        else: end[observed_key]=value
        result=store_access_analysis(bad)
        measure=result['observed_intervals'][0]['scopes']['svm']['observed_ops']
        assert measure['delta']==dict(value=None,status=status)
        assert measure['per_second']==dict(value=None,status=status)
        assert all(w['status']=='ok' for w in result['windows']) # Not a matched window population.
        json.dumps(result,allow_nan=False)
    for duration,status in [(None,'missing'),(0,'zero_denominator'),(-1,'negative'),(float('nan'),'nonfinite')]:
        bad=v2_data(); bad['envelopes']['baseline']['seconds']=duration
        result=store_access_analysis(bad)
        measure=result['observed_intervals'][0]['scopes']['svm']['observed_ops']
        assert measure['delta']['value']==200 and measure['per_second']==dict(value=None,status=status)
        json.dumps(result,allow_nan=False)
    bad=v2_data(); del bad['metric_endpoints']['baseline']['start']
    assert store_access_analysis(bad)['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']['status']=='missing'
    bad=access_v2(); bad[estimate_key]=float('nan')
    assert store_access_analysis(access_data(bad))['windows'][0]['variants'][0]['scopes']['svm']['estimates']['estimated_latest_payload_bytes']==dict(value=None,status='nonfinite')
    v2_render=dict(fixture,metric_endpoints=v2_data()['metric_endpoints'],
                   envelopes={'baseline':dict(envelope,seconds=10)})
    v2_page,v2_account=story(v2_render)
    assert 'Collection health snapshots' in v2_page and 'Full-population cumulative endpoint demand' in v2_page
    assert 'cutoff_lag_seconds' in v2_page and 'producer timestamps' in v2_page
    assert v2_account['store_access_analysis']['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']['value']==20
    health_only={k:v for k,v in access_v2().items() if k.startswith(('bm_store_access_collection{','bm_store_access_observed{'))}
    health_page,health_account=story(dict(fixture,metric_endpoints=access_data(health_only)['metric_endpoints']))
    assert 'only collection/full-population snapshots' in health_page
    assert health_account['store_access_analysis']['windows']==[]
    bad=v2_data(); bad['metric_endpoints']['baseline']['end']=access_v2()
    assert store_access_analysis(bad)['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']==dict(value=0,status='ok')
    bad['metric_endpoints']['baseline']['end']['bm_store_access_collection{field="schema_version"}']=3
    assert store_access_analysis(bad)['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']==dict(value=None,status='invalid_schema')
    # Known nonzero baselines distinguish interval deltas from lifetime ratios.
    start={
        'bm_replay_svm_load_count_total':100, 'bm_replay_svm_load_ns_total':10000,
        'bm_overlay_base_cache_hit_total':200, 'bm_overlay_base_cache_miss_total':100,
        'bm_replay_staged_writes_total':1000, 'bm_overlay_accounts_written_total':400,
        'bm_replay_root_applied_supermajority_total':30, 'bm_replay_root_applied_tower_total':20,
        'bm_overlay_delta_allocations_total':100, 'bm_overlay_delta_reused_allocations_total':10,
        'bm_overlay_delta_alive_bytes':600, 'bm_overlay_delta_occupied_slot_bytes':800,
        'bm_overlay_delta_capacity_bytes':2000, 'bm_overlay_base_cache_bytes':100,
        'bm_store_disk_available_bytes':9000,
    }
    increments=dict(zip(list(start)[:10],[20,6000,30,10,80,40,1,3,20,15]))
    end={k:v+increments.get(k,0) for k,v in start.items()}
    end.update(bm_overlay_delta_alive_bytes=300,bm_overlay_delta_occupied_slot_bytes=400,
               bm_overlay_delta_capacity_bytes=1000,bm_overlay_base_cache_bytes=50)
    for metric,before,after in [
        ('bm_replay_transactions_total',500,505),
        ('bm_overlay_get_scratch_total',100,160),
        ('bm_overlay_get_hot_total',200,220),
        ('bm_overlay_get_base_total',300,350),
        ('bm_overlay_flush_commit_ns_total',100000,112000),
        ('bm_overlay_slots_committed_total',50,53),
    ]:
        start[metric]=before; end[metric]=after
    ends=dict(start=start,end=end)
    demand=store_analysis(ends,10); m=demand['measures']
    expected={'callback_mean_ns':300,'callback_count_per_second':2,'callback_ns_per_second':600,
              'cache_hits_per_second':3,'cache_misses_per_second':1,'cache_hit_ratio':.75,
              'staged_writes_per_second':8,'flushed_writes_per_second':4,
              'staged_writes_per_applied_root':20,'flushed_writes_per_applied_root':10,
              'allocation_reuse_ratio':.75,'allocations_per_second':2,'reused_allocations_per_second':1.5,
              'start_live_utilization':.3,'end_live_utilization':.3,'end_occupied_utilization':.4,
              'start_slab_slack_bytes':200,'end_slab_slack_bytes':100,'end_unoccupied_capacity_bytes':600}
    expected.update(callback_loads_per_replayed_transaction=4,replayed_transactions_per_second=.5,
                    scratch_reads_per_second=6,hot_reads_per_second=2,base_reads_per_second=5,
                    flush_commit_ns_per_second=1200,committed_slots_per_second=.3)
    for key,value in expected.items(): assert m[key]['value']==value,(key,m[key])
    assert m['flushed_writes_per_applied_root']['denominator']['value']==4
    assert m['callback_mean_ns']['numerator']['sources']==['bm_replay_svm_load_ns_total']
    assert m['callback_loads_per_replayed_transaction']['denominator']['sources']==['bm_replay_transactions_total']
    assert m['flush_commit_ns_per_committed_slot']['denominator']['sources']==['bm_overlay_slots_committed_total']
    flush_ratio=m['flush_commit_ns_per_committed_slot']
    assert flush_ratio['status']=='population_mismatch' and flush_ratio['value'] is None
    assert flush_ratio['numerator']['value']==12000
    assert flush_ratio['denominator']['value']==3
    assert demand['sources']['capacity_bytes']['delta']==-1000
    assert demand['sources']['capacity_bytes']['status']=='ok'
    assert demand['sources']['cache_bytes']['delta']==-50
    # One absent/reset source must invalidate dependent sums, never substitute zero.
    for metric,measure in [('bm_overlay_base_cache_miss_total','cache_hit_ratio'),
                           ('bm_replay_svm_load_count_total','callback_mean_ns'),
                           ('bm_replay_root_applied_tower_total','flushed_writes_per_applied_root'),
                           ('bm_overlay_delta_allocations_total','allocation_reuse_ratio'),
                           ('bm_replay_transactions_total','callback_loads_per_replayed_transaction'),
                           ('bm_overlay_slots_committed_total','committed_slots_per_second'),
                           ('bm_overlay_flush_commit_ns_total','flush_commit_ns_per_second')]:
        for side in ('start','end'):
            broken={k:dict(v) for k,v in ends.items()}; del broken[side][metric]
            assert store_analysis(broken,10)['measures'][measure]['status']=='missing'
        broken=dict(start=start,end=dict(end)); broken['end'][metric]=start[metric]-1
        reset=store_analysis(broken,10)
        assert reset['measures'][measure]['status']=='reset'
        assert reset['measures'][measure]['value'] is None
    zero=store_analysis(dict(start=start,end=start),10)['measures']
    assert zero['callback_count_per_second']['value']==0
    for key in ('callback_mean_ns','cache_hit_ratio','allocation_reuse_ratio','staged_writes_per_applied_root',
                'callback_loads_per_replayed_transaction'):
        assert zero[key]['status']=='zero_denominator'
    assert zero['flush_commit_ns_per_committed_slot']['status']=='population_mismatch'
    assert zero['flush_commit_ns_per_committed_slot']['value'] is None
    for duration,status in [(0,'zero_denominator'),(-1,'negative'),(None,'missing'),(float('inf'),'nonfinite')]:
        bad=store_analysis(ends,duration)
        assert bad['measures']['staged_writes_per_second']['status']==status
        assert bad['measures']['callback_mean_ns']['value']==300
        json.dumps(bad,allow_nan=False)
    for value in (float('nan'),float('inf'),float('-inf')):
        broken=dict(start=start,end=dict(end)); broken['end']['bm_replay_svm_load_ns_total']=value
        broken['end']['bm_overlay_delta_capacity_bytes']=value
        bad=store_analysis(broken,10)
        assert bad['measures']['callback_mean_ns']['status']=='nonfinite'
        assert bad['measures']['end_live_utilization']['status']=='nonfinite'
        assert bad['measures']['start_live_utilization']['value']==.3
        json.dumps(bad,allow_nan=False)
    broken=dict(start=start,end=dict(end)); broken['end']['bm_overlay_delta_capacity_bytes']=0
    assert store_analysis(broken,10)['measures']['end_live_utilization']['status']=='zero_denominator'
    assert store_analysis(broken,10)['measures']['end_unoccupied_capacity_bytes']['status']=='inconsistent'
    measured=dict(fixture,metric_endpoints={'baseline':ends},envelopes={'baseline':dict(envelope,seconds=10)})
    measured_page,measured_account=story(measured)
    assert measured_account['store_analysis']['baseline']==demand
    assert 'bm_replay_svm_load_count_total' in measured_page and 'ns/callback' in measured_page
    assert 'percentage slowdown' in measured_page
    assert 'not exhaustive and not SVM-only' in measured_page
    assert 'Checkpoint timing cannot be separated' in measured_page
    assert 'population_mismatch' in measured_page
    assert 'Missing measurements:' in measured_page
    handler=next(p for p in account['pool_accounting'] if p['role']=='Transaction handlers')
    assert handler['thread_seconds']==sum(t['lifetime_ns'] for t in r['threads'] if t['role']=='Transaction handlers')/1e9
    assert abs(sum(handler['states_percent'].values())-100)<1e-9
    with tempfile.TemporaryDirectory() as tmp:
        directory=Path(tmp)
        access_render=dict(fixture,metric_endpoints=access_data(access_metrics)['metric_endpoints'])
        (directory/'profile.json').write_text(json.dumps(access_render))
        render(directory,quiet=True,final_only=True)
        access_summary=json.loads((directory/'summary.json').read_text())['whole_process']['store_access_analysis']
        assert access_summary['windows'][0]['variants'][0]['scopes']['svm']['estimates']['estimated_distinct_keys']['value']==128
        assert 'Working-set and write-coalescing windows' in (directory/'index.html').read_text()
        (directory/'profile.json').write_text(json.dumps(v2_render))
        render(directory,quiet=True,final_only=True)
        v2_summary=json.loads((directory/'summary.json').read_text())['whole_process']['store_access_analysis']
        assert v2_summary['schema_version']==2
        assert v2_summary['observed_intervals'][0]['scopes']['svm']['observed_ops']['per_second']['value']==20
        assert 'Collection health snapshots' in (directory/'index.html').read_text()
        (directory/'profile.json').write_text(json.dumps(fixture))
        render(directory,quiet=True,final_only=True)
        page=(directory/'index.html').read_text()
        assert 'Whole-process performance account' in page and 'Lifecycle wall time' in page
        assert 'href="threads.perfetto.json"' not in page
        assert json.loads((directory/'summary.json').read_text())['whole_process']['schema_version']==2
        fixture['common_cpu']=dict(pooled,window_start_ns=1,window_end_ns=1)
        fixture['resource_series']={'resources-test':{'samples':[snap(1,0),snap(2,1e9)]}}
        fixture['resource_endpoints']={'baseline':{'start':{'memory':'MemAvailable: 1048576 kB','process_io':'read_bytes: 1'},'end':{'memory':'MemAvailable: 2097152 kB','process_io':'read_bytes: 11'}}}
        (directory/'profile.json').write_text(json.dumps(fixture))
        render(directory,quiet=True)
        summary=json.loads((directory/'summary.json').read_text())
        assert summary['whole_process']['resource_series'][0]['wall_seconds']['feed']['idle']==1
        trace=json.loads((directory/'threads.perfetto.json').read_text())
        assert trace['traceEvents']
        native_events=[dict(t=1,period=5,tid=1,comm=':renamed',stack=['f (bm)']),
                       dict(t=2,period=7,tid=2,comm='solScheduleV',stack=['g (bm)'])]
        fixture['cpu']=cpu_profile(native_events,[dict(tid=1,comm='solScHandleV00')])
        assert fixture['cpu']['roles']=={'Transaction handlers':5,'Native replay scheduler':7}
        (directory/'profile.json').write_text(json.dumps(fixture))
        render(directory,quiet=True)
        assert 'Native replay scheduler' in (directory/'cpu-replay.svg').read_text()
        assert 'Transaction handlers' in (directory/'cpu-handlers.svg').read_text()
        del fixture['scheduler']
        (directory/'profile.json').write_text(json.dumps(fixture))
        render(directory,quiet=True,final_only=True)
        assert 'No scheduler capture' in (directory/'index.html').read_text()
    for record,log in [({'returncode':1},''),({'returncode':0,'bound_stop':'timeout'},''),
                       ({'returncode':0,'unsupported_option':True},''),({'returncode':0},'lost 1 chunks')]:
        try: validate_capture('fixture',record,log)
        except RuntimeError: pass
        else: raise AssertionError('Invalid capture accepted')
    validate_capture('fixture',{'returncode':0},'')
    try: export(Path('/tmp/foreign'))
    except ValueError: pass
    else: raise AssertionError('Foreign export directory accepted')
    def fake_argv(shape,frequency='49'):
        base=['sudo','-n','perf','record','--proc-map-timeout','60000','--clockid','mono','--no-buildid-cache','-m','256']
        shapes={'cpu':['-e','cpu-clock','-F',frequency,'--sample-cpu','--call-graph','dwarf,8192','-p','123'],
                'scheduler':['-a','-e','sched:sched_switch,sched:sched_wakeup,sched:sched_wakeup_new'],
                'switch-fp':['-e','sched:sched_switch','-c','32','--call-graph','fp','-p','123'],
                'off-cpu':['--off-cpu','-e','cpu-clock','-F','49','--call-graph','dwarf,8192','-p','123']}
        return base+shapes[shape]+['-o','/home/bm/.blockmachine/logs/profile-fixture/'+shape+'-010203.data','--','sleep','30']
    assert classify_capture('cpu-010203',fake_argv('cpu'))=='cpu'
    assert classify_capture('cpu-010203',fake_argv('cpu',frequency='199'))=='repeat'
    assert classify_capture('scheduler-010203',fake_argv('scheduler'))=='scheduler'
    assert classify_capture('switch-fp-010203',fake_argv('switch-fp'))=='switch-fp'
    assert classify_capture('off-cpu-010203',fake_argv('off-cpu'))=='off-cpu'
    try: classify_capture('cpu-010203',['perf','record','-e','cycles','-p','1'])
    except ValueError: pass
    else: raise AssertionError('Unknown capture shape accepted')
    def session(records):
        files={name:{'argv':fake_argv(shape,frequency),'returncode':0} for name,shape,frequency in records}
        return files,{name:'' for name in files}
    # Joint-only session (the attach full recipe): the joint cpu serves as the
    # primary CPU profile; the rejected off-cpu attempt is reported, not used.
    joint=(('cpu-010203','cpu','49'),('scheduler-010203','scheduler','49'),('switch-fp-010203','switch-fp','49'))
    files,logs=session(joint+(('off-cpu-010205','off-cpu','49'),))
    files['off-cpu-010205']['unsupported_option']=True
    files['baseline-010201']={'name':'baseline-010201'}
    files['memory-010204']={'snapshot':{}}
    selection,classified,rejected=select_captures(files,logs,{})
    assert selection==dict(cpu='cpu-010203',joint='cpu-010203',scheduler='scheduler-010203',
                           stacks='switch-fp-010203',repeat=None),selection
    assert 'off-cpu-010205' in rejected and 'baseline-010201' not in classified
    # D1-style session: standalone cpu plus the joint trio plus a 199 Hz repeat.
    files,logs=session(joint+(('cpu-124748','cpu','49'),('cpu-132056','cpu','199')))
    selection,_,_=select_captures(files,logs,{})
    assert selection['cpu']=='cpu-124748' and selection['joint']=='cpu-010203' and selection['repeat']=='cpu-132056'
    # Ambiguity and asymmetric scheduler pairs fail closed; overrides win.
    files,logs=session(joint+(('cpu-124748','cpu','49'),('cpu-999999','cpu','49')))
    try: select_captures(files,logs,{})
    except RuntimeError: pass
    else: raise AssertionError('Ambiguous cpu captures accepted')
    files,logs=session((('cpu-010203','cpu','49'),('scheduler-010203','scheduler','49')))
    try: select_captures(files,logs,{})
    except RuntimeError: pass
    else: raise AssertionError('Asymmetric scheduler pair accepted')
    files,logs=session(joint+(('cpu-124748','cpu','49'),('cpu-999999','cpu','49')))
    assert select_captures(files,logs,{'cpu':'cpu-999999'})[0]['cpu']=='cpu-999999'
    try: select_captures(files,logs,{'cpu':'scheduler-010203'})
    except RuntimeError: pass
    else: raise AssertionError('Wrong-class override accepted')
    c=cpu_profile([dict(t=1,period=5,tid=1,comm='bmReplayFlow00',stack=['f (bm)'])],[])
    assert c['period_weight_ns']==5 and sum(c['roles'].values())==5
    svg=flamegraph([[['a','b'],3],[['a','c'],2]],'Fixture','test weight')
    ET.fromstring(svg)
    assert HEADER.match(' :123 10/123 [001] 123.000000001: 42 cpu-clock: ')
    assert HEADER.match(' :123 10/123 123.000000001: 42 cpu-clock: ')
    print('Passed: blocked/runnable/CPU partition, missing transitions, ambiguous joins, weights, SVG parsing, capture selection, store demand counts/rates/space, store-access v2/legacy schemas, collection health/sticky late faults, separate cumulative rates/resets, window validity/support/dedup/conflicts/provenance/HTML/JSON, invalid evidence and old-artifact rendering')


def classify_capture(name, argv):
    """Map a recorded capture argv to its decode role from its perf options."""
    events=[argv[i+1] for i,flag in enumerate(argv) if flag=='-e']
    if '--off-cpu' in argv:
        return 'off-cpu'
    if events==['cpu-clock'] and '-p' in argv:
        # The collector's 199 Hz convention is the leaf-only repeat census.
        frequency=int(argv[argv.index('-F')+1]) if '-F' in argv else 0
        return 'repeat' if frequency==199 else 'cpu'
    if events==['sched:sched_switch'] and '-p' in argv and 'fp' in argv:
        return 'switch-fp'
    if events and all(e.startswith('sched:') for e in events) and '-a' in argv:
        return 'scheduler'
    raise ValueError('Unclassified capture shape: '+name)


def capture_stamp(name):
    return name.rsplit('-',1)[1]


def select_captures(files, logs, overrides):
    """Pick one capture per role from a session directory's capture records.

    Discovery is argv-classified and fail-closed: unusable captures are reported
    rather than silently dropped, ambiguous classes require an explicit override,
    and scheduler attribution needs its complete scheduler+switch-fp pair. The
    joint trio (cpu/scheduler/switch-fp) shares one capture timestamp.
    """
    classified={name:classify_capture(name,record['argv']) for name,record in files.items() if 'argv' in record}
    def rejection(name):
        try:
            validate_capture(name,files[name],logs.get(name,''))
        except RuntimeError as failure:
            return str(failure)
        return None
    rejected={name:rejection(name) for name in classified}
    rejected={name:reason for name,reason in rejected.items() if reason}
    joint_stamps=({capture_stamp(n) for n,c in classified.items() if c=='scheduler'}
                  & {capture_stamp(n) for n,c in classified.items() if c=='switch-fp'}
                  & {capture_stamp(n) for n,c in classified.items() if c=='cpu'})
    def usable(expected,label,joint=None,override=None):
        if override:
            if override not in files or 'argv' not in files[override]:
                raise RuntimeError(f'{label} override {override} is not a capture in this session')
            if classify_capture(override,files[override]['argv'])!=expected:
                raise RuntimeError(f'{label} override {override} is not a {expected} capture')
            reason=rejection(override)
            if reason:
                raise RuntimeError(reason)
            return override
        candidates=[n for n,c in classified.items()
                    if c==expected and n not in rejected
                    and (joint is None or (capture_stamp(n) in joint_stamps)==joint)]
        if len(candidates)>1:
            raise RuntimeError(f'Ambiguous {label} captures {sorted(candidates)}; pass an explicit name flag')
        return candidates[0] if candidates else None
    selection={}
    selection['cpu']=(usable('cpu','cpu',joint=False,override=overrides.get('cpu'))
                      or usable('cpu','cpu',joint=True))
    selection['joint']=usable('cpu','joint cpu',joint=True,override=overrides.get('joint'))
    selection['scheduler']=usable('scheduler','scheduler',override=overrides.get('scheduler'))
    selection['stacks']=usable('switch-fp','switch stacks',override=overrides.get('stacks'))
    selection['repeat']=usable('repeat','repeat census',override=overrides.get('repeat'))
    if not selection['cpu']:
        raise RuntimeError('No valid cpu capture in this session')
    if bool(selection['scheduler'])!=bool(selection['stacks']):
        raise RuntimeError('Scheduler attribution needs both scheduler and switch-fp captures')
    return selection,classified,rejected


def validate_capture(name, record, log):
    if record.get('returncode')!=0 or record.get('bound_stop') or record.get('unsupported_option'):
        raise RuntimeError('Invalid capture '+name)
    if re.search(r'lost \d+ chunks',log,re.I) or 'is being ignored because' in log:
        raise RuntimeError('Lost recording events or unsupported option '+name)


def export(directory):
    if directory.parent!=Path('/home/bm/.blockmachine/logs') or not directory.name.startswith('profile-'):
        raise ValueError('Export only from the normal profiling directory')
    manifest=json.loads((directory/'manifest.json').read_text())
    files={p.stem:json.loads(p.read_text()) for p in directory.glob('*.json') if p.name!='manifest.json'}
    logs={p.stem:p.read_text() for p in directory.glob('*.log')}
    overrides=dict(cpu=CPU_NAME,joint=JOINT_CPU,scheduler=SCHED_NAME,stacks=STACK_NAME,repeat=REPEAT_CPU)
    selection,classified,rejected=select_captures(files,logs,overrides)
    selected=[n for n in (selection['cpu'],selection['joint'],selection['scheduler'],
                          selection['stacks'],selection['repeat']) if n]
    print(json.dumps({'capture_selection':selection,'rejected':rejected}),file=sys.stderr,flush=True)
    cpu,errors=perf_script(directory/(selection['cpu']+'.data'))
    joint=perf_script(directory/(selection['joint']+'.data'))[0] if selection['joint'] else []
    scheduler=(perf_script(directory/(selection['scheduler']+'.data'),stacks=False,trace=True)[0]
               if selection['scheduler'] else [])
    stacks=perf_script(directory/(selection['stacks']+'.data'),trace=True)[0] if selection['stacks'] else []
    repeat=perf_script(directory/(selection['repeat']+'.data'),max_stack=1)[0] if selection['repeat'] else []
    print('Demangling',file=sys.stderr,flush=True)
    demangle(cpu+joint+stacks+repeat)
    observations=[]
    for name in selected:
        observations.extend(files[name].get('thread_observations',[]))
    cpu_data=cpu_profile(cpu,observations,files[selection['cpu']].get('proc_checkpoints'),manifest['hz'])
    print('Accounting scheduler intervals',file=sys.stderr,flush=True)
    # Only compact filtered evidence is transferred; system-wide raw sched data
    # stays on the host. No stacks belonging to unrelated processes are exported.
    result=dict(manifest=manifest,source_directory=str(directory),logs=logs,
                 analyzer_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest() if Path(__file__).is_file() else None,
                 resource_series={k:v for k,v in files.items() if k.startswith('resources-')},
                 metric_endpoints={k:{side:v[side]['metrics'] for side in ('start','end')} for k,v in files.items() if 'start' in v},
                 metric_endpoint_times={k:{side:{field:v[side].get(field) for field in ('utc','monotonic','read_start_ns','read_end_ns')} for side in ('start','end')} for k,v in files.items() if 'start' in v},
                  memory_snapshots={k:v for k,v in files.items() if k.startswith('memory-')},
                  resource_endpoints={k:{side:{field:v[side].get(field) for field in ('memory','process_status','process_io','pressure','cgroups','read_start_ns','read_end_ns')} for side in ('start','end')} for k,v in files.items() if 'start' in v},
                 envelopes={k:metrics_summary(v,manifest['hz']) for k,v in files.items() if 'start' in v},
                capture_selection=dict(classes=classified,selected=selection,rejected=rejected),
                source_hashes={name:subprocess.check_output(['sudo','-n','sha256sum',str(directory/(name+'.data'))],text=True,timeout=20).split()[0] for name in selected},
                cpu=cpu_data,decode_warnings=errors)
    if selection['joint'] and selection['joint']!=selection['cpu']:
        result['joint_cpu']=cpu_profile(joint,observations)
    if selection['repeat']:
        result['cpu_repeat']=cpu_profile(repeat,observations,files[selection['repeat']].get('proc_checkpoints'),manifest['hz'])
    if selection['scheduler']:
        result['scheduler']=scheduler_profile(scheduler,stacks,files[selection['scheduler']]['start']['threads'],manifest['pid'])
        source=joint if selection['joint'] else cpu
        s=result['scheduler']
        if source:
            begin=max(s['first_ns'],min(e['t'] for e in source))
            end=min(s['last_ns'],max(e['t'] for e in source))
            shared=[e for e in source if begin<=e['t']<=end]
            if shared:
                result['common_cpu']=cpu_profile(shared,observations)
                result['common_cpu'].update(window_start_ns=begin,window_end_ns=end)
    print('Serializing validated export',file=sys.stderr,flush=True)
    payload=json.dumps(compact(result),separators=(',',':'))
    if len(payload.encode()) > 128 << 20:
        raise RuntimeError('Filtered export exceeds 128 MiB bound')
    # Preserve the filtered result before transfer, so a disconnected SSH client
    # cannot lose completed analysis. Raw scheduler data remains on the host.
    partial=directory/'export.partial'
    partial.write_text(payload+'\n')
    partial.replace(directory/'export.json')
    print(payload)


def main():
    global CPU_NAME,JOINT_CPU,SCHED_NAME,STACK_NAME,REPEAT_CPU
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('export','fetch','render','self-test'))
    parser.add_argument('directory',nargs='?')
    parser.add_argument('--remote-directory')
    parser.add_argument('--quiet',action='store_true')
    parser.add_argument('--final-only',action='store_true',help='render only self-contained HTML and summary, without links to auxiliary exports')
    parser.add_argument('--host',default='bm-eu-p1',choices=('bm-eu-p1','bm-eu-a1','bm-eu-d1'))
    parser.add_argument('--cpu-name',default=None,help='explicit capture override; unset discovers from the session records')
    parser.add_argument('--joint-cpu-name',default=None)
    parser.add_argument('--scheduler-name',default=None)
    parser.add_argument('--stacks-name',default=None)
    parser.add_argument('--repeat-cpu-name',default=None)
    args=parser.parse_args()
    CPU_NAME,JOINT_CPU,SCHED_NAME,STACK_NAME,REPEAT_CPU=(args.cpu_name,args.joint_cpu_name,args.scheduler_name,args.stacks_name,args.repeat_cpu_name)
    overrides=[n for n in (CPU_NAME,JOINT_CPU,SCHED_NAME,STACK_NAME,REPEAT_CPU) if n]
    if not all(re.fullmatch(r'(?:cpu|pilot|scheduler|switch-fp|switch-stacks|off-cpu)-\d{6}',n) for n in overrides):
        raise ValueError('Invalid capture basenames')
    if args.mode=='export': export(Path(args.directory))
    elif args.mode=='fetch':
        out=Path(args.directory); out.mkdir(exist_ok=True)
        if not args.remote_directory or not re.fullmatch(r'/home/bm/\.blockmachine/logs/profile-[A-Za-z0-9-]+',args.remote_directory):
            raise ValueError('Invalid remote profiling directory')
        name_flags=[]
        for flag,value in (('--cpu-name',CPU_NAME),('--joint-cpu-name',JOINT_CPU),('--scheduler-name',SCHED_NAME),
                           ('--stacks-name',STACK_NAME),('--repeat-cpu-name',REPEAT_CPU)):
            if value: name_flags += [flag,value]
        r=subprocess.run(['ssh','-o','BatchMode=yes','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3',args.host,'python3','-','export',args.remote_directory,*name_flags],
                         input=Path(__file__).read_text(),capture_output=True,text=True,timeout=480)
        if r.returncode:
            raise RuntimeError(r.stderr)
        data=json.loads(r.stdout)
        (out/'profile.json').write_text(json.dumps(data,separators=(',',':'))+'\n')
        print('Exported',len(r.stdout),'bytes; CPU samples',data['cpu']['samples'],
              'scheduler threads',data['scheduler']['thread_count'] if 'scheduler' in data else None)
    elif args.mode=='render':
        render(Path(args.directory),args.quiet,args.final_only)
    else:
        self_test()


if __name__=='__main__':
    main()
