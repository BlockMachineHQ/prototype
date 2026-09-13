#!/usr/bin/env python3
"""A1-only, bounded read-only process/metrics/log observation; no process signals."""
import collections, datetime, hashlib, json, os, pathlib, re, subprocess, sys, time, urllib.request

BASE = pathlib.Path('/home/bm/.blockmachine/logs/night-reuse-32329a2-20260913T0506Z')
OUT = BASE / 'corrected-cohort-v2.jsonl'
PID = 2822765
REV = '32329a29c4ab5b6fc9c675f6402c6256fc03b764'
LOG = pathlib.Path('/home/bm/.blockmachine/logs/bm-20260913T051218Z.log')
PROC = pathlib.Path('/proc') / str(PID)
ANSI = re.compile(r'\x1b\[[0-9;]*m')
def cmd(*args):
    return subprocess.check_output(args, text=True).strip()
def identity():
    stat = (PROC/'stat').read_text().rsplit(')', 1)[1].split()
    return dict(pid=PID, start_ticks=stat[19], exe=os.readlink(PROC/'exe'),
                exe_inode=(PROC/'exe').stat().st_ino,
                revision=cmd('git','-C','/home/bm/prototype','rev-parse','HEAD'),
                worktree=cmd('git','-C','/home/bm/prototype','status','--porcelain'),
                argv=(PROC/'cmdline').read_bytes().decode().split('\0'),
                wait_env=[x for x in (PROC/'environ').read_bytes().decode().split('\0') if x.startswith('BM_WAIT')])
def metrics():
    with urllib.request.urlopen('http://127.0.0.1:9100/metrics', timeout=3) as r:
        text=r.read(200000).decode()
    return {k:float(v) for line in text.splitlines() if line and not line.startswith('#') for k,v in [line.rsplit(' ',1)]}
def wanted(k):
    return k.startswith(('bm_bankhash_', 'bm_fatal', 'bm_tip_', 'bm_ingest_live_tip',
        'bm_replay_wall_', 'bm_replay_shadow_', 'bm_replay_cluster_', 'bm_replay_oracle_',
        'bm_replay_vote_candidates_', 'bm_replay_native_cache_samples_')) or k in {
        'bm_phase','bm_replay_executed_frontier','bm_replay_lag_slots','bm_replay_frozen_bank_count',
        'bm_replay_identity_retained','bm_replay_slots_total','bm_replay_root_applied_tower_total',
        'bm_replay_speculative_executed_total','bm_replay_frontier_stall_seconds',
        'bm_overlay_flush_error','bm_shred_prefetch_faults_total','bm_replay_parent_stall'}
start=time.monotonic(); initial=identity()
deadline=datetime.datetime.fromisoformat('2026-09-13T06:27:34+00:00').timestamp()
assert initial['revision']==REV and not initial['worktree'] and not initial['wait_env'], initial
initial['sha256']=hashlib.file_digest((PROC/'exe').open('rb'),'sha256').hexdigest()
initial['tmux']=cmd('tmux','list-panes','-a','-F','#{session_name} #{pane_pid} #{pane_current_command}')
initial['metrics_listener']=cmd('ss','-ltnp','sport = :9100')
log=LOG.open(); keys=None; near_start=None; previous=None; n=0
with OUT.open('x', buffering=1) as out:
    def emit(x):
        out.write(json.dumps(x,separators=(',',':'),allow_nan=False)+'\n')
    emit(dict(type='identity',utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),identity=initial,
              log=str(LOG),limit_seconds=3600,interval_seconds=5,cap_bytes=6*1024*1024,
              cohort=446618691,target_floor=446620691))
    try:
        while True:
            tick=time.monotonic(); now=datetime.datetime.now(datetime.timezone.utc).isoformat()
            stat=(PROC/'stat').read_text().rsplit(')',1)[1].split()
            if stat[19]!=initial['start_ticks'] or (PROC/'exe').stat().st_ino!=initial['exe_inode']:
                raise RuntimeError('process identity changed')
            m=metrics(); selected={k:v for k,v in m.items() if wanted(k)}
            current=sorted(selected)
            if current!=keys:
                keys=current; emit(dict(type='schema',keys=keys))
            counts=collections.Counter(); examples={}; fatal_log=False
            # Incremental scan only, capped at 2 MiB per interval; startup prefix is separately scoped.
            offset=log.tell(); text=log.read(2*1024*1024)
            if text and not text.endswith('\n'):
                text+=log.readline()
            for line in ANSI.sub('',text).splitlines():
                category=None
                if re.search(r'\bERROR\b|panicked at|\bFATAL\b|\[bm\] exited',line):
                    category='error_or_fatal'; fatal_log=True
                elif 'applying root' in line: category='selected_root'
                elif 'speculative sibling bank frozen' in line: category='frozen'
                elif ' WARN ' in line: category='warning'
                if category:
                    counts[category]+=1; examples[category]=line
            gap=m['bm_tip_slot']-m['bm_replay_shadow_processed_slot']
            if gap<128 and (previous is None or tick-previous<7.5):
                if near_start is None: near_start=tick
            else: near_start=None
            near=0 if near_start is None else tick-near_start
            emit(dict(type='sample',utc=now,elapsed=tick-start,values=[selected[k] for k in keys],
                      gap=gap,near_seconds=near,log_start=offset,log_end=log.tell(),
                      log_counts=counts,log_examples=examples,log_caught_up=log.tell()>=LOG.stat().st_size))
            fatal_metric=any(v>0 for k,v in m.items() if k.startswith('bm_fatal') or k in ('bm_bankhash_mismatched_total','bm_overlay_flush_error'))
            if fatal_metric or fatal_log:
                reason='fatal_or_error_observed'; break
            if m['bm_bankhash_oracle_floor_slot']>=446620691 and near>=900:
                reason='floor_and_near_tip_gates'; break
            if time.time()>=deadline or tick-start>=3600:
                reason='one_hour_bound'; break
            if out.tell()>6*1024*1024-30000:
                reason='byte_bound'; break
            previous=tick; n+=1
            time.sleep(max(0,start+n*5-time.monotonic()))
        emit(dict(type='end',utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),reason=reason,identity=identity()))
    except Exception as e:
        emit(dict(type='end',utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),reason='monitor_error',error=repr(e)))
        raise
