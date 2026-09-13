#!/usr/bin/env python3
"""Operator-selected P1-only bounded capture; no explicit process-map reads."""
import concurrent.futures
import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.request

PID = 1767955
REV = 'a5769c786ac289a782082e81ac42f92b3ebc80c8'
OUT = Path(__file__).resolve().parent
PROC = Path('/proc') / str(PID)

def command(args):
    return subprocess.check_output(args, text=True, timeout=15).strip()

def identity():
    stat = (PROC / 'stat').read_text().rsplit(')', 1)[1].split()
    exe = (PROC / 'exe').stat()
    disk = Path('/home/bm/prototype/target/release/bm').stat()
    result = dict(pid=PID, starttime=stat[19], exe=os.readlink(PROC / 'exe'),
                  inode=[exe.st_dev, exe.st_ino], revision=command(['git', '-C', '/home/bm/prototype', 'rev-parse', 'HEAD']),
                  worktree=command(['git', '-C', '/home/bm/prototype', 'status', '--porcelain']))
    assert result['revision'] == REV and not result['worktree']
    assert (exe.st_dev, exe.st_ino) == (disk.st_dev, disk.st_ino)
    return result

BASE = identity()
wait = [v.decode() for v in (PROC / 'environ').read_bytes().split(b'\0') if v.startswith(b'BM_REPLAY_WAIT')]
(OUT / 'identity.json').write_text(json.dumps(dict(identity=BASE, wait=wait,
    cmdline=(PROC / 'cmdline').read_bytes().replace(b'\0', b' ').decode(),
    tmux=command(['tmux','list-panes','-a','-F','#{session_name} #{pane_pid} #{pane_current_command}']),
    hz=os.sysconf('SC_CLK_TCK')), indent=2))

def snapshot():
    assert identity() == BASE
    start = time.monotonic()
    with urllib.request.urlopen('http://127.0.0.1:9100/metrics', timeout=3) as response:
        metrics = response.read(4 << 20).decode()
    threads = {}
    for p in (PROC / 'task').iterdir():
        try:
            threads[p.name] = (p / 'stat').read_text()
        except FileNotFoundError:
            pass
    return dict(utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                monotonic=start, end_monotonic=time.monotonic(), metrics=metrics,
                stat=(PROC / 'stat').read_text(), threads=threads)

def record(name, options, seconds):
    assert identity() == BASE
    args = ['sudo','-n','timeout','--signal=INT','60','perf','record',
            '--proc-map-timeout','500','--clockid','mono','--no-buildid-cache',
            '--no-buildid','-m','256','--max-size','128M', *options,
            '-o',str(OUT / (name+'.data')),'--','sleep',str(seconds)]
    before = snapshot()
    with (OUT / (name+'.log')).open('w') as log:
        result = subprocess.run(args, stdout=log, stderr=log, timeout=75)
    after = snapshot()
    (OUT / (name+'.json')).write_text(json.dumps(dict(argv=args, returncode=result.returncode,
                                                     start=before, end=after)))
    return result.returncode

def profiles():
    if '--meter-only' in sys.argv:
        return
    time.sleep(5)
    record('cpu', ['-e','cpu-clock','-F','49','--call-graph','dwarf,8192','-p',str(PID)], 20)
    record('switch', ['-a','-e','sched:sched_switch','-c','1','--call-graph','fp'], 10)

with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
    future = pool.submit(profiles)
    start = time.monotonic()
    with (OUT / 'samples.jsonl').open('w') as stream:
        for index in range(61):
            time.sleep(max(0, start + index * 5 - time.monotonic()))
            stream.write(json.dumps(snapshot())+'\n')
            stream.flush()
    future.result()
(OUT / 'final-identity.json').write_text(json.dumps(identity(), indent=2))
print('Capture completed', flush=True)
