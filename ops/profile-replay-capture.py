#!/usr/bin/env python3
"""Bounded P1 attachment profiler. Run on P1 via `python3 - ...`.

This collector never stops/restarts bm, changes host configuration, or installs
software. Sudo is restricted to perf recording/listing and stopping that exact
collector on a bound violation. Data lives in the normal bm logs directory.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = Path('/home/bm/.blockmachine/logs')
EXE = Path('/home/bm/prototype/target/release/bm')
ALLOWED_ENV = ('BM_CACHE_ABSENCE', 'BM_DURABLE_READAHEAD',
               'BM_FLUSH_SEED_TIMING', 'BM_PROGRAM_CACHE_MULTIPLIER',
               'BM_EXPERIMENTAL_BYTE_CACHE_RANKING', 'BM_REPLAY_TIMELINE_SLOTS',
               'BM_REPLAY_TIMELINE_SKIP', 'BM_REPLAY_TIMELINE_DIR')


def run(args):
    p = subprocess.run(args, text=True, capture_output=True, timeout=20)
    return {'argv': args, 'returncode': p.returncode, 'stdout': p.stdout, 'stderr': p.stderr}


def stat(path):
    text = path.read_text()
    name = text[text.index('(')+1:text.rindex(')')]
    fields = text[text.rindex(')')+2:].split()
    return dict(comm=name, state=fields[0], ppid=int(fields[1]),
                minflt=int(fields[7]), majflt=int(fields[9]),
                utime=int(fields[11]), stime=int(fields[12]), starttime=int(fields[19]))


def threads(pid):
    output = {}
    for p in (Path('/proc')/str(pid)/'task').iterdir():
        try:
            output[p.name] = stat(p/'stat')
        except (OSError, ValueError):
            pass  # thread exited during inventory; kernel lifecycle owns coverage
    return output


def snapshot(pid):
    p = Path('/proc')/str(pid)
    metrics = {}
    with urllib.request.urlopen('http://127.0.0.1:9100/metrics', timeout=4) as stream:
        for line in stream.read(4 << 20).decode().splitlines():
            if line and not line.startswith('#'):
                key, value = line.rsplit(' ', 1)
                if key.startswith(('bm_replay_', 'bm_overlay_', 'bm_bankhash_', 'bm_tip_', 'bm_ingest_live_tip')):
                    metrics[key] = float(value)
    return dict(utc=datetime.now(timezone.utc).isoformat(), monotonic=time.monotonic(),
                pid=pid, proc=stat(p/'stat'), threads=threads(pid), metrics=metrics,
                cpu=Path('/proc/stat').read_text(),
                pressure={name: (Path('/proc/pressure')/name).read_text() for name in ('cpu','io','memory')})


def perf_stop(process):
    """Signal only the verified perf child of this collector's sudo process."""
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():
            continue
        try:
            s = stat(p/'stat')
            if (s['ppid'] == process.pid or int(p.name) == process.pid) and (p/'exe').resolve() == Path('/usr/bin/perf'):
                subprocess.run(['sudo','-n','kill','-INT',p.name], check=True, timeout=5)
                return
        except (OSError, ValueError):
            continue
    raise RuntimeError('Cannot identify exact perf collector to stop; never signal bm')


def size(directory):
    return sum(p.stat().st_size for p in directory.iterdir() if p.is_file())


def capture(directory, pid, identity, name, seconds, options):
    if any((directory/(name+suffix)).exists() for suffix in ('.data','.log','.json')):
        raise RuntimeError('Refusing to overwrite an existing capture')
    start = snapshot(pid)
    args = ['sudo','-n','perf','record','--proc-map-timeout','60000',
            '--clockid','mono','--no-buildid-cache','-m','256',*options,
            '-o',str(directory/(name+'.data')),'--','sleep',str(seconds)]
    record = dict(name=name, argv=args, start=start)
    observed = {}; checkpoints=[]; last_checkpoint=0
    # No output pipes or shell process groups. Monitor only owned recorder files.
    with (directory/(name+'.log')).open('w') as log:
        process = subprocess.Popen(args, stdout=log, stderr=log)
        deadline = time.monotonic()+seconds+75
        reason = None
        while process.poll() is None:
            time.sleep(.2)
            if time.monotonic()-last_checkpoint >= 1:
                checkpoints.append(dict(monotonic_ns=time.monotonic_ns(),proc=stat(Path('/proc')/str(pid)/'stat')))
                last_checkpoint=time.monotonic()
            # Cheap role/lifetime inventory covers short-lived worker renames.
            # These observations are not a replacement for scheduler events.
            for tid, s in threads(pid).items():
                key=f'{tid}:{s["starttime"]}:{s["comm"]}'
                if key not in observed:
                    observed[key]=dict(tid=int(tid),starttime=s['starttime'],comm=s['comm'],monotonic=time.monotonic())
            try:
                actual = stat(Path('/proc')/str(pid)/'stat')['starttime']
            except OSError:
                actual = None
            if actual != identity:
                reason = 'target_process_changed'
            elif size(directory) > 1536 << 20:
                reason = 'session_output_bound'
            elif (directory/(name+'.data')).exists() and (directory/(name+'.data')).stat().st_size > 384 << 20:
                reason = 'capture_output_bound'
            elif time.monotonic() > deadline:
                reason = 'collector_timeout'
            if reason:
                perf_stop(process)
                process.wait(timeout=15)
                break
    log_text=(directory/(name+'.log')).read_text()
    record.update(returncode=process.returncode, bound_stop=reason, end=snapshot(pid),thread_observations=list(observed.values()),proc_checkpoints=checkpoints,
                  unsupported_option='is being ignored because' in log_text)
    (directory/(name+'.json')).write_text(json.dumps(record,indent=2)+'\n')
    print(json.dumps({'capture':name,'returncode':process.returncode,'bound_stop':reason,
                      'bytes':size(directory),'start':record['start']['utc'],'end':record['end']['utc']}),flush=True)
    if reason:
        raise RuntimeError(reason)
    if record['unsupported_option']:
        raise RuntimeError('perf ignored a requested option; the capture cannot validate that feature')
    return record


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('pilot','cpu','scheduler','switch-stacks','off-cpu','baseline','joint'))
    parser.add_argument('--directory')
    parser.add_argument('--seconds',type=int,default=5)
    parser.add_argument('--frequency',type=int,choices=(49,99,199),default=49)
    args=parser.parse_args()
    if not 1 <= args.seconds <= 30:
        raise ValueError('duration must be 1..30 seconds')
    pids=subprocess.check_output(['pgrep','-x','bm'],text=True).split()
    if len(pids)!=1:
        raise RuntimeError('Expected exactly one bm process')
    pid=int(pids[0]); proc=Path('/proc')/str(pid)
    if (proc/'exe').resolve()!=EXE:
        raise RuntimeError('Unexpected executable')
    identity=stat(proc/'stat')['starttime']
    directory=Path(args.directory) if args.directory else BASE/('profile-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-p1')
    if directory.parent!=BASE or not BASE.is_dir():
        raise ValueError('Only a direct capture directory inside the standard logs path is allowed')
    if args.directory:
        manifest=json.loads((directory/'manifest.json').read_text())
        if (manifest['pid'],manifest['proc']['starttime'])!=(pid,identity):
            raise RuntimeError('Capture session target changed')
    else:
        directory.mkdir()
        # Allowlist only; no other environment value is persisted or printed.
        env={}
        for item in (proc/'environ').read_bytes().split(b'\0'):
            key,sep,value=item.partition(b'=')
            if key.decode(errors='replace') in ALLOWED_ENV:
                env[key.decode()]=value.decode(errors='replace')
        manifest=dict(pid=pid,proc=stat(proc/'stat'),threads=threads(pid),
                      utc=datetime.now(timezone.utc).isoformat(),directory=str(directory),
                      executable=str(EXE),command=(proc/'cmdline').read_bytes().replace(b'\0',b' ').decode(),
                      build_id=run(['readelf','-n',str(proc/'exe')]),
                      revision=run(['git','-C','/home/bm/prototype','rev-parse','HEAD']),
                      worktree=run(['git','-C','/home/bm/prototype','status','--short','--branch']),
                      perf=run(['perf','version','--build-options']),env=env,
                      cgroup=(proc/'cgroup').read_text(),hz=os.sysconf('SC_CLK_TCK'),
                      clock='CLOCK_MONOTONIC',kernel=os.uname().release)
        # Include effective limits along the complete cgroup ancestry.
        group=Path('/sys/fs/cgroup')/(manifest['cgroup'].strip().split('::',1)[1].lstrip('/'))
        manifest['cgroup_limits']={}
        while str(group).startswith('/sys/fs/cgroup'):
            manifest['cgroup_limits'][str(group)]={n:(group/n).read_text().strip() for n in ('cpu.max','cpu.stat','cpuset.cpus.effective','memory.max') if (group/n).is_file()}
            group=group.parent
        (directory/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print(json.dumps({'directory':str(directory),'pid':pid,'mode':args.mode}),flush=True)
    if args.mode=='baseline':
        a=snapshot(pid); time.sleep(args.seconds); b=snapshot(pid)
        name='baseline-'+datetime.now(timezone.utc).strftime('%H%M%S')
        (directory/(name+'.json')).write_text(json.dumps(dict(name=name,start=a,end=b),indent=2)+'\n')
        print(json.dumps({'baseline':name,'start':a['utc'],'end':b['utc']}),flush=True)
        return
    name=args.mode+'-'+datetime.now(timezone.utc).strftime('%H%M%S')
    if args.mode=='joint':
        # Scheduler state has no callchains; process-local switch stacks
        # use frame-pointer mode for kernel callchains. User unwind is explicitly
        # incomplete on binaries without guaranteed frame pointers.
        jobs=[('cpu',args.seconds,['-e','cpu-clock','-F',str(args.frequency),'--sample-cpu','--call-graph','dwarf,8192','-p',str(pid)]),
              ('scheduler',min(args.seconds,10),['-a','-e','sched:sched_switch,sched:sched_wakeup,sched:sched_wakeup_new,sched:sched_process_fork,sched:sched_process_exit']),
              ('switch-fp',min(args.seconds,10),['-e','sched:sched_switch','-c','32','--call-graph','fp','-p',str(pid)])]
        stamp=datetime.now(timezone.utc).strftime('%H%M%S')
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures=[pool.submit(capture,directory,pid,identity,f'{n}-{stamp}',s,opt) for n,s,opt in jobs]
            for f in futures:
                f.result()
        return
    if args.mode in ('pilot','cpu'):
        options=['-e','cpu-clock','-F',str(args.frequency),'--sample-cpu','--call-graph','dwarf,8192','-p',str(pid)]
    elif args.mode=='scheduler':
        options=['-a','-e','sched:sched_switch,sched:sched_wakeup,sched:sched_wakeup_new,sched:sched_process_fork,sched:sched_process_exit']
    elif args.mode=='switch-stacks':
        options=['-e','sched:sched_switch','-c','32','--call-graph','fp','-p',str(pid)]
    else:
        options=['--off-cpu','-e','cpu-clock','-F','49','--call-graph','dwarf,8192','-p',str(pid)]
    capture(directory,pid,identity,name,args.seconds,options)


if __name__=='__main__':
    main()
