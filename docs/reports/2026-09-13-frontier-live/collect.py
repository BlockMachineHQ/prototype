"""Read-only paired endpoint collection; local evidence only."""
import concurrent.futures
import datetime
import json
import pathlib
import subprocess
import time

OUT = pathlib.Path(__file__).parent
HOSTS = {"p1": 1767955, "a1": 2689309}
REMOTE = r'''python3 - <<'PY'
import datetime,json,os,pathlib,subprocess,urllib.request
pid=PID
p=pathlib.Path('/proc')/str(pid)
def cmd(args):
 r=subprocess.run(args,capture_output=True,text=True); return {'code':r.returncode,'out':r.stdout,'err':r.stderr}
d={'utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'pid':pid,'alive':p.exists()}
d['revision']=cmd(['git','-C','/home/bm/prototype','rev-parse','HEAD'])
d['worktree']=cmd(['git','--no-optional-locks','-C','/home/bm/prototype','status','--short'])
d['tmux']=cmd(['tmux','list-panes','-a','-F','#{session_name} #{pane_id} #{pane_current_command}'])
if p.exists():
 d['exe']=os.readlink(p/'exe'); d['exe_stat']=[os.stat(p/'exe').st_dev,os.stat(p/'exe').st_ino]
 d['checkout_exe_stat']=[os.stat('/home/bm/prototype/target/release/bm').st_dev,os.stat('/home/bm/prototype/target/release/bm').st_ino]
 d['cmdline']=(p/'cmdline').read_bytes().replace(b'\0',b' ').decode()
 d['stat']=(p/'stat').read_text()
 d['status']='\n'.join(x for x in (p/'status').read_text().splitlines() if x.startswith(('State:','VmRSS:','Threads:')))
 d['wait_env']=[x.decode() for x in (p/'environ').read_bytes().split(b'\0') if x.startswith(b'BM_REPLAY_WAIT_ATTRIBUTION=')]
 d['meminfo']='\n'.join(x for x in pathlib.Path('/proc/meminfo').read_text().splitlines() if x.startswith(('MemTotal:','MemAvailable:','SwapFree:')))
 cg=(p/'cgroup').read_text().strip().split('::',1)[-1]
 events=pathlib.Path('/sys/fs/cgroup')/cg.lstrip('/')/'memory.events'
 if events.exists(): d['memory_events']=events.read_text()
d['pane']=cmd(['tmux','capture-pane','-p','-t','PANE','-S','-35'])
logs=list(pathlib.Path('/home/bm/.blockmachine/logs').glob('bm-*.log'))
if logs:
 log=max(logs,key=lambda x:x.stat().st_mtime)
 with log.open('rb') as f:
  f.seek(max(0,log.stat().st_size-65536)); lines=f.read().decode(errors='replace').splitlines()
 d['log']=str(log); d['log_bytes']=log.stat().st_size
 d['log_tail']=lines[-8:]
 d['log_progress']=[x for x in lines if 'replay feed window' in x][-1:]
 d['log_alerts']=[x for x in lines if any(w in x.lower() for w in ('fatal','panicked','exited status=',' error '))]
try:
 d['metrics']=urllib.request.urlopen('http://127.0.0.1:9100/metrics',timeout=10).read().decode()
except Exception as e: d['metrics_error']=str(e)
d['end_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
print(json.dumps(d))
PY'''

def sample(host, pid, label):
    command = REMOTE.replace('pid=PID',f'pid={pid}').replace('PANE', 'bm-a1-7e0679d-fresh' if host=='a1' else 'bm-p1-reuse-a5769c')
    r=subprocess.run(['ssh',f'bm-eu-{host}',command],capture_output=True,text=True,timeout=30)
    if r.returncode:
        d={'error':r.stderr,'output':r.stdout}
    else:
        d=json.loads(r.stdout)
        metrics=d.pop('metrics','')
        # Preserve endpoint samples without HELP/TYPE or unrelated subsystem series.
        prefixes=('bm_replay_','bm_bankhash_','bm_votelistener_','bm_tip_','bm_bank_slot','bm_ingest_live_tip_slot','bm_phase','bm_overlay_flush_error','bm_shred_prefetch_errors','bm_prefetch_')
        lines=[x for x in metrics.splitlines() if x.startswith(prefixes) or (x.startswith('bm_') and any(w in x.split(' ',1)[0] for w in ('fatal','prefetch','error')))]
        d['fatal_series']=[x for x in metrics.splitlines() if x.startswith('bm_fatal')]
        (OUT/f'{label}-{host}.prom').write_text('\n'.join(lines)+'\n')
    (OUT/f'{label}-{host}.json').write_text(json.dumps(d,indent=2)+'\n')
    print(label,host,d.get('utc'), 'alive=',d.get('alive'),d.get('metrics_error',''),flush=True)
    if host=='a1' and (not d.get('alive') or d.get('log_alerts') or any(float(x.rsplit(' ',1)[-1]) != 0 for x in d.get('fatal_series',[])) or any(x in d.get('pane',{}).get('out','').lower() for x in ('fatal','panicked','exited status='))):
        print('A1 STOP/FATAL CHECK REQUIRED',d.get('log_alerts'),d.get('pane'),flush=True)

if __name__=='__main__':
    import sys
    label=sys.argv[1]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda kv: sample(*kv,label),HOSTS.items()))
