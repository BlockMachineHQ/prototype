"""Network-free supervisor regressions with synthetic children; no credential reads."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from supervise import RESERVE, stop_owned, supervise


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.output = self.root / 'capture'

    def run_child(self, script, **kwargs):
        return supervise(self.output, [sys.executable, '-c', script],
                         **dict(duration=3, attempts=3, backoff=.01, **kwargs))

    def events(self):
        return [json.loads(line) for line in (self.output/'events.jsonl').read_bytes().splitlines()]

    def test_transient_restart_and_attempt_limit_with_explicit_gaps(self):
        marker = self.root / 'marker'
        script = f'''import pathlib,sys,json
p=pathlib.Path({str(marker)!r})
failed=not p.exists()
p.touch()
print(json.dumps(dict(kind='end', status='provider_poll_failed' if failed else 'complete')))
sys.exit(1 if failed else 0)
'''
        self.assertEqual(self.run_child(script), 'attempt_limit')
        events = self.events()
        ends = [e for e in events if e['kind']=='leg_end']
        self.assertEqual([e['terminal_status'] for e in ends], ['provider_poll_failed','complete','complete'])
        gaps = [e for e in events if e['kind']=='gap_start']
        self.assertEqual([e['planned_backoff_s'] for e in gaps], [.01, 0])
        self.assertEqual(len(list(self.output.glob('leg-*.jsonl'))), 3)
        self.assertTrue(all(p.stat().st_mode & 0o222 == 0 for p in self.output.iterdir()))
        before = (self.output/'leg-001.jsonl').read_bytes()
        with self.assertRaises(FileExistsError):
            self.run_child(script)
        self.assertEqual((self.output/'leg-001.jsonl').read_bytes(), before)

    def test_exponential_failure_backoff(self):
        self.run_child('import sys; sys.exit(1)')
        gaps = [e['planned_backoff_s'] for e in self.events() if e['kind']=='gap_start']
        self.assertEqual(gaps, [.01, .02])

    def test_backoff_cap(self):
        with patch('supervise.time.sleep') as sleep:
            supervise(self.output, [sys.executable,'-c','raise SystemExit(1)'],
                      duration=100, attempts=4, backoff=20)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [20,30,30])

    def test_sigterm_reaps_owned_child_and_records_interruption(self):
        helper = f'''import signal,sys
from supervise import supervise, StopRequested
def stop(signum,frame): raise StopRequested()
signal.signal(signal.SIGTERM,stop)
supervise({str(self.output)!r}, [sys.executable,'-c','import time; time.sleep(10)'],duration=5)
'''
        parent = subprocess.Popen([sys.executable,'-B','-c',helper], cwd=Path(__file__).parent,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic()+3
            pid = None
            while time.monotonic()<deadline:
                manifest = self.output/'events.jsonl'
                if manifest.exists():
                    rows = [json.loads(line) for line in manifest.read_bytes().splitlines()
                            if line.endswith(b'}')]
                    pid = next((r['pid'] for r in rows if r['kind']=='child_started'), None)
                    if pid is not None:
                        break
                time.sleep(.01)
            self.assertIsNotNone(pid)
            parent.terminate()
            parent.wait(timeout=3)
            self.assertEqual(self.events()[-1]['reason'], 'interrupted')
            self.assertEqual(next(e for e in self.events() if e['kind']=='leg_end')['reason'], 'interrupted')
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        finally:
            stop_owned(parent)

    def test_global_deadline_stops_only_owned_child(self):
        unrelated = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(10)'])
        try:
            start = time.monotonic()
            result = supervise(self.output, [sys.executable,'-c','import time; time.sleep(10)'],
                               duration=.2, leg_seconds=1, backoff=.01)
            self.assertEqual(result, 'global_deadline')
            self.assertLess(time.monotonic()-start, 2)
            self.assertIsNone(unrelated.poll())
            end = next(e for e in self.events() if e['kind']=='leg_end')
            self.assertEqual(end['reason'], 'global_deadline')
            self.assertLess(end['returncode'], 0)
        finally:
            stop_owned(unrelated)

    def test_per_leg_deadline_and_restart(self):
        result = supervise(self.output, [sys.executable,'-c','import time; time.sleep(10)'],
                           duration=2, leg_seconds=.1, attempts=2, backoff=.01)
        self.assertEqual(result, 'attempt_limit')
        self.assertEqual([e['reason'] for e in self.events() if e['kind']=='leg_end'],
                         ['leg_deadline', 'leg_deadline'])

    def test_byte_cap_and_partial_tail(self):
        result = supervise(self.output, [sys.executable,'-c',
                           'import os,time; os.write(1,b"x"*10000); time.sleep(10)'],
                           duration=2, byte_limit=RESERVE+123)
        self.assertEqual(result, 'byte_limit')
        self.assertEqual((self.output/'leg-001.jsonl').stat().st_size, 123)
        self.assertLessEqual(sum(p.stat().st_size for p in self.output.iterdir()), RESERVE+123)
        end = next(e for e in self.events() if e['kind']=='leg_end')
        self.assertTrue(end['incomplete_tail'])
        self.assertEqual(end['bytes'], 123)

    def test_stderr_suppressed_and_environment_inherited(self):
        # Pass a fresh synthetic environment only to a test helper; never inspect real env.
        code = '''import os,sys,json
assert os.environ['B_X_TOKEN']=='SYNTHETIC-ONLY'
sys.stderr.write('SYNTHETIC-ONLY arbitrary failure')
print(json.dumps(dict(kind='end',status='complete')))
'''
        helper = f'''from supervise import supervise
import sys
supervise({str(self.output)!r}, [sys.executable,'-c',{code!r}], duration=2, attempts=1)
'''
        completed = subprocess.run([sys.executable, '-c', helper],
                                   cwd=Path(__file__).parent,
                                   env={'B_X_TOKEN':'SYNTHETIC-ONLY'}, capture_output=True, timeout=5)
        self.assertEqual(completed.returncode, 0)
        self.assertEqual(completed.stdout+completed.stderr, b'')
        for path in self.output.iterdir():
            self.assertNotIn(b'SYNTHETIC-ONLY', path.read_bytes())
        end = next(e for e in self.events() if e['kind']=='leg_end')
        self.assertGreater(end['stderr_bytes'], 0)
        self.assertEqual(len(end['stderr_sha256']), 64)
        self.assertEqual(end['terminal_status'], 'complete')

    def test_cli_does_not_echo_bad_arguments(self):
        run = subprocess.run([sys.executable, str(Path(__file__).with_name('supervise.py')),
                              '--token', 'SYNTHETIC-ONLY'], capture_output=True)
        self.assertEqual(run.returncode, 2)
        self.assertNotIn(b'SYNTHETIC-ONLY', run.stdout+run.stderr)

    def test_invalid_bounds_create_nothing(self):
        for settings in ({'duration':28801}, {'leg_seconds':3601}, {'attempts':17},
                         {'byte_limit':256*1024*1024+1}, {'backoff':31}):
            with self.assertRaises(ValueError):
                supervise(self.output, ['unused'], **settings)
        self.assertFalse(self.output.exists())


if __name__ == '__main__':
    unittest.main()
