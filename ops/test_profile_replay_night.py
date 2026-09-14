"""Synthetic-only safety/quality regressions: no host, network or perf access."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import signal
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


night = load('profile-replay-night')
compare = load('profile-replay-compare')


def row(t, slot, count, identity=1):
    raw = (f'{compare.SLOT} {slot}\n'
           f'bm_replay_wall_stage_ns_total{{stage="execute",scope="feed"}} {count}\n'
           f'bm_replay_wall_stage_ns_total{{scope="worker",stage="execute"}} {count*3}\n')
    return dict(utc=str(t), identity=identity, sources={'metrics': dict(
        ok=True, raw=raw, start_monotonic=t, end_monotonic=t+.01)})


class QualityTests(unittest.TestCase):
    def test_arbitrary_cpu_name_uses_explicit_decoder_kind(self):
        analyzer = Mock()
        analyzer.perf_script.return_value = ([{'event': 'cpu-clock', 'pid': 42, 't': 1000000000}], '')
        analyzer.cpu_profile.return_value = {'samples': 1}
        with tempfile.TemporaryDirectory() as tmp, patch.object(compare, 'sibling', return_value=analyzer):
            path = Path(tmp) / 'any-name-at-all.data'
            path.with_suffix('.log').write_text('')
            path.with_suffix('.json').write_text(json.dumps(dict(status='complete', target_identity={'pid': 42}, start_monotonic=0, end_monotonic=2)))
            result = compare.decode_cpu(path, path.with_suffix('.json'))
            self.assertEqual(result['cpu']['samples'], 1)
            analyzer.perf_script.assert_called_once_with(path, cpu=True, privileged=False)
            analyzer.perf_script.return_value[0][0]['pid'] = 43
            with self.assertRaisesRegex(ValueError, 'unexpected_profile_pid'):
                compare.decode_cpu(path, path.with_suffix('.json'))

    def test_scopes_and_source_wall(self):
        result = compare.interval(row(0, 10, 0), row(10, 20, 100000000), 10, 100)
        self.assertAlmostEqual(result['slots_per_second'], 1)
        self.assertEqual(sorted(result['wall_ms_per_advanced_slot'].values()), [10, 30])

    def test_counter_reset_is_not_negative_work(self):
        result = compare.interval(row(0, 10, 100), row(10, 20, 1), 10, 100)
        self.assertIn('metrics:counter_reset', result['quality'])
        self.assertNotIn('advanced', result)
        self.assertEqual(len(result['reset_series']), 2)

    def test_identity_reuse_and_interval_gap(self):
        result = compare.interval(row(0, 10, 1), row(10, 20, 2, identity=2), 10, 100)
        self.assertEqual(result['quality'], ['identity_changed'])
        result = compare.interval(row(0, 10, 1), row(50, 20, 2), 10, 100)
        self.assertNotIn('advanced', result)
        self.assertIn('metrics:interval_gap_or_nonmonotonic', result['quality'])

    def test_missing_series_not_zero(self):
        a, b = row(0, 10, 1), row(10, 20, 2)
        b['sources']['metrics']['raw'] = f'{compare.SLOT} 20\n'
        result = compare.interval(a, b, 10, 100)
        self.assertEqual(len(result['missing_series']), 2)
        self.assertEqual(result['wall_ms_per_advanced_slot'], {})

    def test_proc_cpu_uses_own_read_interval_and_detects_reset(self):
        a, b = row(0, 10, 1), row(10, 20, 2)
        def stat(ticks):
            fields = ['0'] * 20
            fields[0], fields[11], fields[19] = 'S', str(ticks), '123'
            return '42 (name with ) spaces) ' + ' '.join(fields)
        a['sources']['proc/stat'] = dict(ok=True, raw=stat(100), start_monotonic=1, end_monotonic=1.1)
        b['sources']['proc/stat'] = dict(ok=True, raw=stat(1000), start_monotonic=10, end_monotonic=10.1)
        result = compare.interval(a, b, 10, 100)
        self.assertAlmostEqual(result['cpu_cores'], 1)
        b['sources']['proc/stat']['raw'] = stat(1)
        result = compare.interval(a, b, 10, 100)
        self.assertIn('proc/stat:reset', result['quality'])
        self.assertNotIn('cpu_cores', result)

    def test_labels_spaces_and_nonfinite(self):
        self.assertEqual(compare.parse_metrics('x_total{b="hello world",a="1"} 2'),
                         {'x_total{a="1",b="hello world"}': 2})
        self.assertTrue(compare.math.isnan(compare.parse_metrics('x NaN')['x']))
        for raw in ('x 1 123', 'x 1\nx 2'):
            with self.assertRaises(ValueError):
                compare.parse_metrics(raw)

    def test_nonfinite_series_does_not_invalidate_finite_measurements(self):
        a, b = row(0, 10, 0), row(10, 20, 100000000)
        for r, extra in ((a, 'bad_total +Inf\n'), (b, 'bad_total 9\n')):
            r['sources']['metrics']['raw'] += 'bm_catchup_eta_seconds +Inf\n' + extra
        original = a['sources']['metrics']['raw']
        result = compare.interval(a, b, 10, 100)
        self.assertEqual(result['quality'], ['proc/stat:missing'])
        self.assertAlmostEqual(result['slots_per_second'], 1)
        self.assertEqual(sorted(result['wall_ms_per_advanced_slot'].values()), [10, 30])
        self.assertEqual(result['nonfinite_series'], ['bad_total', 'bm_catchup_eta_seconds'])
        self.assertNotIn('bad_total', result['metric_deltas'])
        self.assertEqual(a['sources']['metrics']['raw'], original)
        json.dumps(result, allow_nan=False)
        b['sources']['metrics']['raw'] = f'{compare.SLOT} NaN\n'
        result = compare.interval(a, b, 10, 100)
        self.assertNotIn('advanced', result)
        self.assertIn(compare.SLOT, result['unavailable_series'])

    def test_partial_record_does_not_bridge(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / 'manifest.json').write_text(json.dumps(dict(interval_seconds=10, hz=100)))
            (out / 'samples.jsonl').write_text(json.dumps(row(0, 10, 1)) + '\n{bad\n' + json.dumps(row(10, 20, 2)) + '\n')
            result = compare.summarize(out)
            self.assertEqual(result['valid_metrics_intervals'], 0)
            self.assertEqual(result['quality']['invalid_or_partial_jsonl_record'], 1)

    def test_failed_preflight_is_comparable(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / 'manifest.json').write_text('{"status":"failed"}')
            result = compare.summarize(out)
            self.assertIsNone(result['slots_per_second'])
            self.assertEqual(result['quality']['samples_file_missing'], 1)

    def test_scope_denominators_follow_series_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / 'manifest.json').write_text(json.dumps(dict(interval_seconds=10, hz=100)))
            rows = [row(0, 10, 0), row(10, 20, 100000000), row(20, 120, 200000000)]
            rows[2]['sources']['metrics']['raw'] = f'{compare.SLOT} 120\n'
            (out / 'samples.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
            result = compare.summarize(out)
            self.assertEqual(result['slots_per_second'], 5.5)
            self.assertEqual(sorted(v['ms_per_advanced_slot'] for v in result['wall'].values()), [10, 30])
            self.assertTrue(all(v['advanced'] == 10 for v in result['wall'].values()))


    def test_current_publication_and_unavailable_retired_measurements(self):
        a, b = row(0, 10, 0), row(10, 20, 0)
        for r, slot in ((a, 10), (b, 20)):
            r['sources']['metrics']['raw'] = (
                f'{compare.SLOT} {slot}\n'
                'bm_replay_published_slot{commitment="confirmed"} 999\n'
                'bm_replay_published_slot{commitment="finalized"} 888\n')
        self.assertEqual(compare.interval(a, b, 10, 100)['advanced'], 10)
        for raw in (
            'bm_replay_shadow_processed_slot 30\n',
            'bm_replay_published_slot{commitment="confirmed"} 30\n',
            '',
            *(f'{compare.SLOT} {v}\n' for v in ('NaN', '+Inf', '-1', '1.5', '9007199254740992')),
            f'{compare.SLOT} 30\n{compare.SLOT} 31\n',
            f'{compare.SLOT} 30 123\n',
            f'{compare.SLOT} 30\nbm_replay_published_slot{{host="x",commitment="processed"}} 31\n',
            f'{compare.SLOT} 30\nbm_replay_published_slot{{host="x",commitment="processed"}} NaN\n',
        ):
            with self.subTest(raw=raw):
                b['sources']['metrics']['raw'] = raw
                self.assertNotIn('advanced', compare.interval(a, b, 10, 100))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / 'manifest.json').write_text(json.dumps(dict(interval_seconds=10, hz=100)))
            b['sources']['metrics']['raw'] = f'{compare.SLOT} 20\n'
            (out / 'samples.jsonl').write_text(json.dumps(a) + '\n' + json.dumps(b) + '\n')
            summary = compare.summarize(out)
            self.assertIsNone(summary['wall'])
            self.assertEqual(summary['wall_status'], 'unavailable_retired')

    def test_malformed_labels_rejected(self):
        for labels in ('a="1"b="2"', 'a="1",,b="2"', 'a="1",a="2"', 'a="bad\\q"'):
            with self.subTest(labels=labels), self.assertRaises(ValueError):
                compare.parse_metrics(f'x{{{labels}}} 1')

    def test_analyzer_does_not_invent_oracle_or_missing_publication(self):
        analyzer = load('profile-replay-analyze')
        def endpoint(t, metrics):
            return dict(utc=str(t), monotonic=t, metrics=metrics,
                        proc=dict(utime=0, stime=0, majflt=0))
        meta = dict(start=endpoint(0, {}), end=endpoint(10, {}))
        result = analyzer.metrics_summary(meta, 100)
        self.assertIsNone(result['rate'])
        self.assertIsNone(result['gap_end'])
        self.assertIsNone(result['wall_ms_per_advanced_slot'])
        self.assertEqual(result['oracle_status'], 'unavailable_retired')
        self.assertNotIn('mismatch_delta', result)
        meta['start']['metrics'] = {compare.SLOT: 10}
        meta['end']['metrics'] = {compare.SLOT: 20}
        self.assertEqual(analyzer.metrics_summary(meta, 100)['rate'], 1)

    def test_current_environment_allowlist(self):
        self.assertIn('ACCOUNT_VIEW_BYTES', night.ENV)
        for retired in ('NATIVE_VIEW_BYTES', 'BM_CACHE_ABSENCE', 'BM_DURABLE_READAHEAD',
                        'BM_FLUSH_SEED_TIMING', 'BM_PROGRAM_CACHE_MULTIPLIER',
                        'BM_EXPERIMENTAL_BYTE_CACHE_RANKING', 'BM_REPLAY_TIMELINE_SLOTS',
                        'BM_REPLAY_WAIT_ATTRIBUTION'):
            self.assertNotIn(retired, night.ENV)


class SafetyTests(unittest.TestCase):
    def test_bounded_read_uses_small_reads_and_enforces_total_limit(self):
        class ProcStream(io.BytesIO):
            def read(self, size=-1):
                if size > 4096 or size < 0:
                    raise OSError(12, 'oversized proc read')
                return super().read(size)
        path = Mock()
        path.open.return_value = ProcStream(b'boot-id\n')
        self.assertEqual(night.bounded_read(path), 'boot-id\n')
        path.open.return_value = ProcStream(b'x' * (night.SOURCE_LIMIT + 1))
        with self.assertRaisesRegex(ValueError, 'source_size_limit'):
            night.bounded_read(path)

    def test_proc_identity_start_and_inode(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            exe = root / 'bm'
            exe.write_text('binary')
            p = root / '42'
            p.mkdir()
            (p / 'exe').symlink_to(exe)
            with patch.object(night, 'PROC', root), patch.object(night, 'bounded_read', return_value='boot'), patch.object(night.capture, 'stat', return_value={'starttime': 123}):
                expected = night.identity(42, exe)
                self.assertEqual(expected['start_ticks'], 123)
                with patch.object(night.capture, 'stat', return_value={'starttime': 124}):
                    with self.assertRaisesRegex(RuntimeError, 'identity_changed'):
                        night.verify(42, exe, expected)
                other = root / 'other'
                other.write_text('replacement')
                with self.assertRaisesRegex(RuntimeError, 'identity_mismatch'):
                    night.identity(42, other)

    def test_missing_source_redacts_exception_input(self):
        result = night.source(Mock(side_effect=OSError('token=secret')))
        self.assertFalse(result['ok'])
        self.assertNotIn('secret', json.dumps(result))
        self.assertIn('end_monotonic', result)

    def test_cgroup_ancestry_and_missing_files_are_retained(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            proc, cg = root / 'proc', root / 'cgroup'
            (proc / '42').mkdir(parents=True)
            (cg / 'slice').mkdir(parents=True)
            (proc / '42/cgroup').write_text('0::/slice\n')
            (cg / 'cpu.stat').write_text('usage_usec 12\n')
            (cg / 'slice/cpu.stat').write_text('usage_usec 3\n')
            with patch.object(night, 'PROC', proc), patch.object(night, 'CGROUP', cg), patch.object(night, 'verify'), patch.object(night, 'metrics', return_value='x 1\n'):
                result = night.sample(42, root / 'bm', {'pid': 42})
            self.assertEqual(result['sources']['cgroup/./cpu.stat']['raw'], 'usage_usec 12\n')
            self.assertEqual(result['sources']['cgroup/slice/cpu.stat']['raw'], 'usage_usec 3\n')
            self.assertFalse(result['sources']['cgroup/slice/memory.events']['ok'])

    def test_perf_launch_failure_finalized(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(night.subprocess, 'Popen', side_effect=PermissionError('secret')):
            path = Path(tmp) / 'arbitrary.data'
            with self.assertRaises(PermissionError):
                night.Recorder(path, 42, 1, 1024)
            meta = json.loads(path.with_suffix('.json').read_text())
            self.assertEqual(meta['status'], 'launch_failed')
            self.assertIn('end_utc', meta)
            self.assertNotIn('secret', json.dumps(meta))

    def test_only_owned_child_signalled_and_cleanup_finalized(self):
        with tempfile.TemporaryDirectory() as tmp:
            child = Mock(returncode=-9)
            child.poll.return_value = None
            child.wait.side_effect = [subprocess.TimeoutExpired('perf', 3), -9]
            with patch.object(night.subprocess, 'Popen', return_value=child) as launch:
                recorder = night.Recorder(Path(tmp) / 'cpu.data', 4242, 1, 1024)
                recorder.finish('session_interrupted')
                child.send_signal.assert_called_once_with(signal.SIGINT)
                child.kill.assert_called_once_with()
                self.assertNotIn('sudo', launch.call_args.args[0])
                self.assertEqual(launch.call_args.kwargs['env'], {'PATH': '/usr/bin:/bin', 'LC_ALL': 'C'})
                import resource
                with patch.object(resource, 'setrlimit') as limit:
                    launch.call_args.kwargs['preexec_fn']()
                    limit.assert_called_once_with(resource.RLIMIT_FSIZE, (1024, 1024))
                self.assertEqual(recorder.meta['status'], 'session_interrupted')

    def run_fake(self, tmp, failure=None, budget=False):
        out = Path(tmp) / 'run'
        args = SimpleNamespace(output=str(out), interval=1, duration=2, budget_mib=8,
                               enable_perf=False, perf_every=3600, perf_seconds=1, perf_max=1,
                               perf_mib=1, exe=tmp, pid=42, checkout=tmp, expected_revision='abc')
        now = [0.0]
        def sleep(seconds):
            now[0] += seconds
        patches = [patch.object(night.socket, 'gethostname', return_value='bm-eu-p1'),
                   patch.object(night, 'identity', return_value={'pid': 42}),
                   patch.object(night, 'verify'), patch.object(night, 'bounded_read', return_value='SECRET=hidden\0ACCOUNT_VIEW_BYTES=4294967296\0BM_STORAGE_WRITE_TRACE=secret\0BM_CACHE_ABSENCE=1\0NATIVE_VIEW_BYTES=123\0'),
                   patch.object(night.subprocess, 'check_output', side_effect=['abc', b'']),
                   patch.object(night, 'sample', side_effect=failure, return_value=row(0, 1, 1)),
                   patch.object(night.time, 'monotonic', side_effect=lambda: now[0]),
                   patch.object(night.time, 'sleep', side_effect=sleep)]
        if budget:
            patches.append(patch.object(night, 'disk_size', return_value=8 << 20))
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()):
            for p in patches:
                stack.enter_context(p)
            code = night.run(args)
        return code, json.loads((out / 'manifest.json').read_text()), out

    def test_finite_run_and_environment_whitelist(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, meta, out = self.run_fake(tmp)
            self.assertEqual(code, 0)
            self.assertEqual(meta['samples'], 2)
            self.assertEqual(meta['environment']['ACCOUNT_VIEW_BYTES'], '4294967296')
            self.assertEqual(meta['environment']['BM_STORAGE_WRITE_TRACE'], '<non-numeric omitted>')
            self.assertNotIn('BM_CACHE_ABSENCE', meta['environment'])
            self.assertNotIn('NATIVE_VIEW_BYTES', meta['environment'])
            self.assertNotIn('hidden', (out / 'manifest.json').read_text())
            self.assertNotIn('secret', (out / 'manifest.json').read_text())

    def test_failure_interrupt_and_budget_finalization(self):
        for failure, budget, status in ((RuntimeError('identity_changed'), False, 'failed'),
                                        (InterruptedError(), False, 'interrupted'), (None, True, 'budget_exhausted')):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                code, meta, _ = self.run_fake(tmp, failure, budget)
                self.assertEqual(code, 1)
                self.assertEqual(meta['status'], status)
                self.assertIn('end_utc', meta)


if __name__ == '__main__':
    unittest.main()
