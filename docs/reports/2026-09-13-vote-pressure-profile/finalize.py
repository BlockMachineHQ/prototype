#!/usr/bin/env python3
import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import sys

P=Path(__file__).resolve().parent
def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda:stream.read(1<<20),b''): h.update(chunk)
    return h.hexdigest()
if '--verify-local' in sys.argv:
    raw=P/'raw'
    manifest=json.loads((raw/'SHA256.json').read_text())
    assert all(digest(raw/name)==value for name,value in manifest.items())
    print('Verified',len(manifest),'raw files;',sum((raw/name).stat().st_size for name in manifest),'bytes')
else:
    def command(args):
        p=subprocess.run(args,capture_output=True,text=True,timeout=15)
        return dict(argv=args,returncode=p.returncode,stdout=p.stdout,stderr=p.stderr)
    final=dict(utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),checks=[
        command(['git','-C','/home/bm/prototype','rev-parse','HEAD']),
        command(['git','-C','/home/bm/prototype','status','--porcelain']),
        command(['ps','-p','1767955,1779853,1782193','-o','pid,lstart,etime,args']),
        command(['ps','-C','perf','-o','pid,args']),
        command(['stat','-Lc','%d:%i %s %Y','/proc/1767955/exe','/home/bm/prototype/target/release/bm']),
        command(['tmux','list-panes','-a','-F','#{session_name} #{pane_pid} #{pane_current_command}'])])
    (P/'handoff.json').write_text(json.dumps(final,indent=2))
    manifest={str(path.relative_to(P)):digest(path) for path in sorted(P.rglob('*')) if path.is_file() and path.name!='SHA256.json'}
    (P/'SHA256.json').write_text(json.dumps(manifest,indent=2))
    print(json.dumps(final,indent=2))
