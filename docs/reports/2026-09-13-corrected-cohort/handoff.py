#!/usr/bin/env python3
"""Bounded A1-only read-only final identity and source/log provenance export."""
import json, pathlib, subprocess
remote=r'''
import datetime,hashlib,json,os,pathlib,re,subprocess,urllib.request
def cmd(*a): return subprocess.check_output(a,text=True).strip()
p=pathlib.Path('/proc/2822765'); base=pathlib.Path('/home/bm/.blockmachine/logs/night-reuse-32329a2-20260913T0506Z')
log=pathlib.Path('/home/bm/.blockmachine/logs/bm-20260913T051218Z.log')
with log.open('rb') as f:
    f.seek(max(0,log.stat().st_size-512*1024)); offset=f.tell(); text=f.read().decode(errors='replace')
text=re.sub(r'\x1b\[[0-9;]*m','',text)
examples={}
for line in text.splitlines()[1:]:
    for label,needle in [('root','applying root'),('frozen','speculative sibling bank frozen'),('feed','replay feed window'),('native','solana_runtime::consensus::heaviest_subtree_fork_choice')]:
        if needle in line: examples[label]=line
errors=[l for l in text.splitlines()[1:] if re.search(r'\bERROR\b|panicked at|\bFATAL\b|\[bm\] exited',l)]
sources={}
for name,ranges in {'oracle.rs':[(566,587)],'observer_root.rs':[(434,482)],'driver.rs':[], 'feed.rs':[(1488,1499)],'shadow.rs':[]}.items():
    f=pathlib.Path('/home/bm/prototype/lib/replay/src')/name
    content=f.read_bytes(); lines=content.decode().splitlines()
    sources[name]=dict(sha256=hashlib.sha256(content).hexdigest(),excerpts=[dict(first=a,last=b,text='\n'.join(lines[a-1:b])) for a,b in ranges])
with urllib.request.urlopen('http://127.0.0.1:9100/metrics',timeout=3) as r: prom=r.read(200000).decode()
metrics={k:float(v) for line in prom.splitlines() if line and not line.startswith('#') for k,v in [line.rsplit(' ',1)] if k.startswith(('bm_bankhash_','bm_fatal','bm_tip_','bm_replay_shadow_','bm_replay_frozen_bank','bm_replay_cluster_')) or k in ('bm_phase','bm_overlay_flush_error','bm_shred_prefetch_faults_total')}
out=dict(utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),pid=2822765,
    stat_start_ticks=p.joinpath('stat').read_text().rsplit(')',1)[1].split()[19],
    exe=os.readlink(p/'exe'),sha256=hashlib.file_digest((p/'exe').open('rb'),'sha256').hexdigest(),
    revision=cmd('git','-C','/home/bm/prototype','rev-parse','HEAD'),worktree=cmd('git','-C','/home/bm/prototype','status','--porcelain'),
    argv=(p/'cmdline').read_bytes().decode().split('\0'),
    wait_env=[x for x in (p/'environ').read_bytes().decode().split('\0') if x.startswith('BM_WAIT')],
    tmux=cmd('tmux','list-panes','-a','-F','#{session_name} #{pane_pid} #{pane_current_command} #{pane_current_path}'),
    listener=cmd('ss','-ltnp','sport = :9100'),
    collectors=[l for l in cmd('ps','-u','bm','-o','pid,ppid,args','--width','1000').splitlines() if 'profile-replay-night.py --pid 2822765' in l or 'timeout 3620 python3' in l],
    collector_manifest=json.loads((base/'telemetry/manifest.json').read_text()),
    paths={str(f):dict(bytes=f.stat().st_size,mtime=f.stat().st_mtime) for f in [log,base/'telemetry/samples.jsonl',base/'corrected-cohort-v2.jsonl']},
    metrics=metrics,log_tail_offset=offset,log_tail_errors=errors,log_examples=examples,sources=sources)
print(json.dumps(out,indent=2))
'''
out=subprocess.check_output(['ssh','bm-eu-a1','python3 -B -'],input=remote,text=True,timeout=30)
data=json.loads(out)
(pathlib.Path(__file__).parent/'handoff-final.json').write_text(out)
print(json.dumps({k:data[k] for k in ('utc','pid','revision','worktree','sha256','stat_start_ticks','wait_env','tmux','log_tail_errors')},indent=2))
