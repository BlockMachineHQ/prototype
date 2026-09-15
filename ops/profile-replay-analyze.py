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
    if name.startswith('bmReplayFlow'):
        return 'Transaction handlers'
    if name.startswith('bmReplayExec'):
        return 'Exec pool / rebase / helpers'
    if name.startswith('bmReplayVerify'):
        return 'Verification'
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
    advance=mb['bm_replay_shadow_processed_slot']-ma['bm_replay_shadow_processed_slot']
    def gap(m):
        return max(m['bm_tip_slot'],m['bm_ingest_live_tip_slot'])-m['bm_replay_shadow_processed_slot']
    cpu=(sum(b['proc'][k]-a['proc'][k] for k in ('utime','stime')))/hz
    wall={}
    for key,value in mb.items():
        if key.startswith('bm_replay_wall_stage_ns_total') and key in ma:
            labels=dict(re.findall(r'(\w+)="([^"]*)"',key))
            wall.setdefault(labels['scope'],{})[labels['stage']]=(value-ma[key])/1e6/advance if advance>0 else None
    return dict(start=a['utc'],end=b['utc'],seconds=seconds,advanced=advance,
                rate=advance/seconds,cpu_cores=cpu/seconds,gap_start=gap(ma),gap_end=gap(mb),
                major_faults=b['proc']['majflt']-a['proc']['majflt'],wall_ms_per_advanced_slot=wall,
                mismatch_delta=mb.get('bm_bankhash_mismatched_total',0)-ma.get('bm_bankhash_mismatched_total',0),
                unreconciled_delta=mb.get('bm_bankhash_computed_unreconciled_total',0)-ma.get('bm_bankhash_computed_unreconciled_total',0))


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
            preferred=[n for n in choices if n.startswith('bmReplayFlow')]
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
                elif any('futex' in f for f in frames) and any('rayon_core' in f and 'sleep' in f for f in frames): category='Rayon pool parking'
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
    # Retain replay lanes in the display; all bm threads remain in accounting.
    timeline=[d for d in durations if names.get(d[0],'').startswith('bmReplay')]
    return dict(first_ns=first,last_ns=last,thread_count=len(perthread),
                roles={r:dict(v) for r,v in roles.items()},threads=perthread,
                quality=dict(quality),blocked_ns=blocked_ns,stack_matched_blocked_ns=matched_ns,
                max_stack_match_error_ns=max(matches,default=0),stack_match_tolerance_ns=tolerance,
                wait_categories=dict(wait_categories),blocked_stacks=[[list(k),v] for k,v in folded.items()],
                timeline=timeline,timeline_roles='bmReplay* only; full bm thread accounting above',
                output_events=len(events),stack_events=len(stack_events))


def compact(data):
    if 'frames' in data: return data
    frames=[]; ids={}
    def number(name):
        if name not in ids:
            ids[name]=len(frames); frames.append(name)
        return ids[name]
    profiles=[(data['cpu'],'stacks')]
    for key in ('joint_cpu','cpu_repeat'):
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


def render(directory, quiet=False, final_only=False):
    data=compact(json.loads((directory/'profile.json').read_text()))
    if not final_only:
        (directory/'profile.json').write_text(json.dumps(data,separators=(',',':'))+'\n')
    cpu,sched=data['cpu'],data.get('scheduler')
    allcpu=expanded(data,cpu,'stacks')
    blocked=expanded(data,sched,'blocked_stacks') if sched else []
    is_replay=lambda s: s[0] in ('Transaction handlers','Transaction handlers (stack-inferred)',
        'Feed / coordinator (shared name)','Verification','Flush','Exec pool / rebase / helpers',
        'SBF execution (JIT leaf, unwound-truncated)','Other replay')
    is_worker=lambda s: s[0].startswith('Transaction handlers') or s[0] in (
        'Exec pool / rebase / helpers','SBF execution (JIT leaf, unwound-truncated)')
    worker_role=('Transaction handlers' if 'Transaction handlers' in sched['roles'] else 'Exec pool / rebase / helpers') if sched else None
    groups=[('cpu-all','All bm CPU',allcpu,'sampled CPU-clock period weight'),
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
        if not final_only:
            (directory/'threads.perfetto.json').write_text(json.dumps({'traceEvents':events,'displayTimeUnit':'ms'},separators=(',',':'))+'\n')
    states=('running','runnable','sleeping','uninterruptible','unknown')
    colors={'running':'#168977','runnable':'#df9418','sleeping':'#7e8fa8','uninterruptible':'#ca5365','unknown':'#cdd5dd'}
    rolerows=[]
    if sched:
        for r,v in sorted(sched['roles'].items(),key=lambda x:-sum(x[1].values())):
            total=sum(v.values()); pcs=[100*v.get(s,0)/total for s in states]
            rolerows.append('<tr><th>'+html.escape(r)+'</th><td>'+f'{total/1e9:.3f}'+'</td>'+''.join(f'<td>{p:.2f}%</td>' for p in pcs)+'</tr>')
    # A compact timeline shows persistent replay workers and ten example handler
    # lifetimes. The Perfetto export retains every observed replay TID lane.
    if sched:
        candidates=[r for r in sched['threads'] if r['name'].startswith('bmReplay')]
        persistent=sorted([r for r in candidates if not r['name'].startswith('bmReplayFlow') and r['lifetime_ns']>5e9],key=lambda r:r['name'])
        handlers=sorted([r for r in candidates if r['name'].startswith('bmReplayFlow')],key=lambda r:(r['born'],r['tid']))[:10]
        selected=persistent+handlers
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
        baselines.append(f'<tr><th>{name}</th><td>{r["start"][11:19]}–{r["end"][11:19]}</td><td>{r["rate"]:.3f}</td><td>{r["cpu_cores"]:.3f}</td><td>{r["gap_end"]-r["gap_start"]:+.0f}</td></tr>')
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
        page=page.replace('<p><a href="threads.perfetto.json">Complete replay-thread Perfetto trace</a> · <a href="thread-timeline.svg">Timeline SVG</a></p>',
                          '<p>The selected-thread timeline is embedded above. See the report README for recovery of full analysis exports.</p>')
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
    print('Passed: blocked/runnable/CPU partition, missing transitions, ambiguous joins, weights, SVG parsing and capture selection')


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
                 memory_snapshots={k:v for k,v in files.items() if k.startswith('memory-')},
                 resource_endpoints={k:{side:{field:v[side].get(field) for field in ('memory','process_status','process_io','pressure')} for side in ('start','end')} for k,v in files.items() if 'start' in v},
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
