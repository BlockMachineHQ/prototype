#!/usr/bin/env python3
"""Bounded bm attachment profiler. Run on the selected host via `python3 - ...`.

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
import re
import time
import hashlib
import threading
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
    started = time.monotonic_ns()
    p = Path('/proc')/str(pid)
    metrics = {}
    with urllib.request.urlopen('http://127.0.0.1:9100/metrics', timeout=4) as stream:
        payload=stream.read((4 << 20)+1)
        if len(payload)>4 << 20:
            raise RuntimeError('Metrics response exceeds 4 MiB bound')
        for line in payload.decode().splitlines():
            if line and not line.startswith('#'):
                key, value = line.rsplit(' ', 1)
                if key.startswith('bm_'):
                    metrics[key] = float(value)
    if metrics.get('bm_phase') != 9 or any(v for k,v in metrics.items() if k.startswith('bm_fatal') or k in ('bm_bankhash_mismatched_total','bm_overlay_flush_error')):
        raise RuntimeError('Target is not in healthy replay; stop profiling')
    group=Path('/sys/fs/cgroup')/(p/'cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    cgroups={}
    while str(group).startswith('/sys/fs/cgroup'):
        cgroups[str(group)]={n:(group/n).read_text() for n in ('cpu.stat','memory.events') if (group/n).is_file()}
        group=group.parent
    result = dict(utc=datetime.now(timezone.utc).isoformat(), monotonic=time.monotonic(),
                 pid=pid, proc=stat(p/'stat'), threads=threads(pid), metrics=metrics,
                 memory=Path('/proc/meminfo').read_text(),
                 process_status=(p/'status').read_text(), process_io=(p/'io').read_text(),
                 cpu=Path('/proc/stat').read_text(),
                  pressure={name: (Path('/proc/pressure')/name).read_text() for name in ('cpu','io','memory')}, cgroups=cgroups)
    result.update(read_start_ns=started, read_end_ns=time.monotonic_ns())
    return result


class SampleSeries:
    """One bounded health/resource sampler shared by concurrent recorders."""
    def __init__(self):
        self.lock = threading.Lock()
        self.samples = []

    def sample(self, pid):
        with self.lock:
            if not self.samples or time.monotonic()-self.samples[-1]['monotonic'] >= 1:
                if len(self.samples) >= 128:
                    raise RuntimeError('Resource sample bound exceeded')
                self.samples.append(snapshot(pid))


def verify_target(pid, identity):
    proc=Path('/proc')/str(pid)
    if stat(proc/'stat')['starttime'] != identity or (proc/'exe').resolve()!=EXE:
        raise RuntimeError('Target process identity changed')
    a,b=(proc/'exe').stat(),EXE.stat()
    if (a.st_dev,a.st_ino)!=(b.st_dev,b.st_ino):
        raise RuntimeError('Running executable differs from checkout executable')


def perf_stop(process):
    """Signal only the verified perf child of this collector's sudo process."""
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():
            continue
        try:
            s = stat(p/'stat')
            if s['ppid'] == process.pid or int(p.name) == process.pid:
                # sudo-owned perf may deny an unprivileged /proc/exe read.
                # Resolve only a child of our recorder wrapper, never arbitrary
                # root processes; verify the exact executable before signaling.
                exe=subprocess.run(['sudo','-n','readlink','-f',str(p/'exe')],
                                   capture_output=True,text=True,check=True,timeout=5)
                if exe.stdout.strip()=='/usr/bin/perf':
                    subprocess.run(['sudo','-n','kill','-INT',p.name], check=True, timeout=5)
                    return
        except (OSError, ValueError):
            continue
    raise RuntimeError('Cannot identify exact perf collector to stop; never signal bm')


def size(directory):
    return sum(p.stat().st_size for p in directory.iterdir() if p.is_file())


def capture(directory, pid, identity, name, seconds, options, series=None):
    verify_target(pid,identity)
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
        try:
            while process.poll() is None:
                time.sleep(.2)
                verify_target(pid,identity)
                if time.monotonic()-last_checkpoint >= 1:
                    checkpoints.append(dict(monotonic_ns=time.monotonic_ns(),proc=stat(Path('/proc')/str(pid)/'stat')))
                    if series is None:
                        snapshot(pid)
                    else:
                        series.sample(pid)
                    last_checkpoint=time.monotonic()
                for tid, s in threads(pid).items():
                    key=f'{tid}:{s["starttime"]}:{s["comm"]}'
                    if key not in observed:
                        observed[key]=dict(tid=int(tid),starttime=s['starttime'],comm=s['comm'],monotonic=time.monotonic())
                if size(directory) > 1536 << 20:
                    reason = 'session_output_bound'
                elif (directory/(name+'.data')).exists() and (directory/(name+'.data')).stat().st_size > 384 << 20:
                    reason = 'capture_output_bound'
                elif time.monotonic() > deadline:
                    reason = 'collector_timeout'
                if reason:
                    break
        finally:
            if process.poll() is None:
                perf_stop(process)
                process.wait(timeout=15)
    log_text=(directory/(name+'.log')).read_text()
    record.update(returncode=process.returncode, bound_stop=reason, end=snapshot(pid),thread_observations=list(observed.values()),proc_checkpoints=checkpoints,
                  unsupported_option='is being ignored because' in log_text)
    (directory/(name+'.json')).write_text(json.dumps(record,indent=2)+'\n')
    print(json.dumps({'capture':name,'returncode':process.returncode,'bound_stop':reason,
                      'bytes':size(directory),'start':record['start']['utc'],'end':record['end']['utc']}),flush=True)
    if reason:
        raise RuntimeError(reason)
    if process.returncode or record['unsupported_option'] or re.search(r'lost \d+ chunks',log_text,re.I):
        raise RuntimeError('Recorder failed, ignored an option, or lost data; capture rejected')
    return record


def self_test():
    from unittest.mock import patch
    from types import SimpleNamespace
    series=SampleSeries()
    with patch(__name__+'.snapshot',return_value={'monotonic':10}) as read, patch('time.monotonic',return_value=10):
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(series.sample,[123,123,123]))
        assert read.call_count==1 and len(series.samples)==1
    with patch(__name__+'.snapshot',side_effect=RuntimeError('unhealthy')), patch('time.monotonic',return_value=12):
        try: series.sample(123)
        except RuntimeError: pass
        else: raise AssertionError('Health failures must propagate')
    with patch.object(Path,'iterdir',return_value=iter([Path('/proc/123')])):
        with patch(__name__+'.stat',return_value={'ppid':900}):
            with patch.object(subprocess,'run',return_value=SimpleNamespace(stdout='/usr/bin/perf\n')) as command:
                perf_stop(SimpleNamespace(pid=900))
                assert command.call_args_list[-1].args[0]==['sudo','-n','kill','-INT','123']
    with patch.object(Path,'iterdir',return_value=iter([Path('/proc/123')])):
        with patch(__name__+'.stat',return_value={'ppid':900}):
            with patch.object(subprocess,'run',return_value=SimpleNamespace(stdout=str(EXE)+'\n')) as command:
                try: perf_stop(SimpleNamespace(pid=900))
                except RuntimeError: pass
                else: raise AssertionError('Wrong executable accepted')
                assert len(command.call_args_list)==1  # identity read only, no signal
    print('Passed: owned perf signal and wrong-executable refusal (mocked; no host signals)')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('pilot','cpu','scheduler','switch-stacks','off-cpu','baseline','joint','memory','self-test'))
    parser.add_argument('--directory')
    parser.add_argument('--expected-revision')
    parser.add_argument('--seconds',type=int,default=5)
    parser.add_argument('--frequency',type=int,choices=(49,99,199),default=49)
    args=parser.parse_args()
    if args.mode=='self-test':
        self_test()
        return
    if not args.expected_revision:
        raise ValueError('--expected-revision is required for capture')
    if not 1 <= args.seconds <= 30:
        raise ValueError('duration must be 1..30 seconds')
    pids=subprocess.check_output(['pgrep','-x','bm'],text=True).split()
    if len(pids)!=1:
        raise RuntimeError('Expected exactly one bm process')
    pid=int(pids[0]); proc=Path('/proc')/str(pid)
    if (proc/'exe').resolve()!=EXE:
        raise RuntimeError('Unexpected executable')
    identity=stat(proc/'stat')['starttime']
    verify_target(pid,identity)
    revision=run(['git','-C','/home/bm/prototype','rev-parse','HEAD'])
    # Untracked evidence directories are normal on the hosts and cannot change
    # the running binary's identity; only tracked modifications are source drift.
    worktree=run(['git','-C','/home/bm/prototype','status','--porcelain','--untracked-files=no'])
    if revision['returncode'] or worktree['returncode'] or worktree['stdout'] or revision['stdout'].strip()!=args.expected_revision:
        raise RuntimeError('Expected a clean checkout at the selected revision')
    directory=Path(args.directory) if args.directory else BASE/('profile-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-'+os.uname().nodename)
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
                      host=os.uname().nodename,
                      utc=datetime.now(timezone.utc).isoformat(),directory=str(directory),
                      executable=str(EXE),command=(proc/'cmdline').read_bytes().replace(b'\0',b' ').decode(),
                      build_id=run(['readelf','-n',str(proc/'exe')]),
                      executable_sha256=run(['sha256sum',str(proc/'exe')]),
                      collector_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest() if Path(__file__).is_file() else None,
                      revision=revision,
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
    if args.mode=='memory':
        record=dict(snapshot=snapshot(pid),smaps_rollup=(proc/'smaps_rollup').read_text(),cgroups={})
        group=Path('/sys/fs/cgroup')/(proc/'cgroup').read_text().strip().split('::',1)[1].lstrip('/')
        while str(group).startswith('/sys/fs/cgroup'):
            record['cgroups'][str(group)]={n:(group/n).read_text().strip() for n in
                ('memory.current','memory.max','memory.high','memory.events','memory.swap.current') if (group/n).is_file()}
            group=group.parent
        verify_target(pid,identity)
        name='memory-'+datetime.now(timezone.utc).strftime('%H%M%S')
        with (directory/(name+'.json')).open('x') as stream: json.dump(record,stream,indent=2)
        print(json.dumps({'memory':name,'smaps_rollup':record['smaps_rollup'],'cgroups':record['cgroups']}),flush=True)
        return
    if args.mode=='baseline':
        a=snapshot(pid); time.sleep(args.seconds); verify_target(pid,identity); b=snapshot(pid)
        name='baseline-'+datetime.now(timezone.utc).strftime('%H%M%S')
        (directory/(name+'.json')).write_text(json.dumps(dict(name=name,start=a,end=b),indent=2)+'\n')
        print(json.dumps({'baseline':name,'start':a['utc'],'end':b['utc']}),flush=True)
        return
    name=args.mode+'-'+datetime.now(timezone.utc).strftime('%H%M%S')
    if args.mode=='joint':
        # Scheduler state has no callchains; sampled process-local switch stacks
        # use frame-pointer mode for kernel callchains. User unwind is explicitly
        # incomplete on binaries without guaranteed frame pointers.
        jobs=[('cpu',args.seconds,['-e','cpu-clock','-F',str(args.frequency),'--sample-cpu','--call-graph','dwarf,8192','-p',str(pid)]),
              ('scheduler',min(args.seconds,10),['-a','-e','sched:sched_switch,sched:sched_wakeup,sched:sched_wakeup_new,sched:sched_process_fork,sched:sched_process_exit']),
              ('switch-fp',min(args.seconds,10),['-e','sched:sched_switch','-c','32','--call-graph','fp','-p',str(pid)])]
        stamp=datetime.now(timezone.utc).strftime('%H%M%S')
        resource_path=directory/f'resources-{stamp}.json'
        if resource_path.exists():
            raise RuntimeError('Refusing to overwrite resource series')
        series=SampleSeries()
        try:
            with ThreadPoolExecutor(max_workers=3) as pool:
                futures=[pool.submit(capture,directory,pid,identity,f'{n}-{stamp}',s,opt,series) for n,s,opt in jobs]
                for f in futures:
                    f.result()
        finally:
            with resource_path.open('x') as stream:
                json.dump({'samples':series.samples},stream)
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
