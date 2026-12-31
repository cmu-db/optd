"""Offline JOB protocol tests. No PostgreSQL or benchmark binary required."""

from contextlib import nullcontext, redirect_stdout
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import job_replay as job
import test_check_job_plans
import test_compare_upload
from workload_capture import workload


class JobReplay(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name).resolve()
        _, self.index, self.case = next(job.jobs(['1a']))
        self.pg = test_compare_upload.ComparisonTest()
        self.pg.query, self.pg.sql = '1a', self.case.sql
        self.pg.bindings = {alias: self.case.bindings[alias] for alias in ('mc', 'ct', 'mi_idx', 'it', 't')}
        self.pg.calls, self.pg.roles_path = [], {'hint_library': self.folder / 'library'}
        self.pg.changes = {'upload_select_notice': 'matching'}
        self.hints = self.pg.plan()[1][:-1]
        # pg_hint_plan sorts the aliases in join-method diagnostics, not in Leading.
        self.pg.hints = ['NestLoop(' + ' '.join(sorted(h[9:-1].split())) + ')' if h.startswith('NestLoop(') else h
                         for h in self.hints]
        self.pg.hinted = f"/*+ {' '.join(self.hints)} */\n{self.case.sql}"
        self.exporter = Mock()
        self.exporter.poll.return_value = None
        self.execute = job.LocalAttempt(['psql'], self.exporter, 'fixture', '000A-001B-1', '1:3:2')
        self.calls = []

    def psql(self, cmd, *, input, stdout, stderr, timeout):
        self.assertEqual(timeout, 330)
        script = input.decode()
        self.assertIn("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSET TRANSACTION SNAPSHOT '000A-001B-1';",
                      script)
        self.assertIn("SET LOCAL statement_timeout='300s';\nSET LOCAL geqo=off;", script)
        self.assertIn("pg_current_snapshot()::text='1:3:2'", script)
        self.assertNotIn('max_parallel_workers_per_gather', script)
        number, label = Path(stderr.name).name.split('-')
        arm, stage, _ = label.split('.')
        self.calls.append((int(number), arm, stage))
        self.assertEqual(script.startswith('LOAD '), arm != 'native')
        self.assertEqual('enable_hint=on' in script, arm == 'full')
        self.assertTrue(script.endswith((self.pg.sql if arm == 'native' else self.pg.hinted) + '\nROLLBACK;\n'))
        if stage == 'plan':
            self.assertIn('ANALYZE, TIMING OFF, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON', script)
            self.assertEqual('SUMMARY OFF' in script, number == '0')
        # Reuse the upload fixture's notices, column markers and directed plan.
        legacy = script.replace(self.execute.session, "SET statement_timeout='45s';\nBEGIN READ ONLY;\n")
        legacy = legacy.replace('TIMING OFF, BUFFERS', 'TIMING OFF, SUMMARY OFF')
        rows = self.pg.psql(legacy, stderr=stderr, raw=True)
        if stage == 'results':
            rows = rows[:4]
        else:
            doc, = json.loads(rows[0])
            for node in job.walk(doc['Plan']):
                if node['Node Type'] == 'Nested Loop':
                    node['Join Type'] = 'Inner'
                if node['Node Type'] == 'Index Scan':
                    node['Index Cond'] = '(ct.id = mc.company_type_id)'
            doc['Settings'] = job.SETTINGS.copy()
            if number != '0':
                doc['Execution Time'] = [99, 100, 3, 1, 2][int(number)] + (10 if arm == 'full' else 0)
                doc['Planning Time'] = 0.5
            rows = [json.dumps([doc]).encode()]
        return subprocess.CompletedProcess(cmd, 0, b'1\0' + b'\0'.join(rows) + b'\0')

    def replay(self, driver=None):
        self.calls.clear()
        with patch('job_replay.subprocess.run', driver or self.psql):
            report = job.run_case(self.execute, self.folder, self.case, self.pg.roles_path['hint_library'],
                                  self.hints, self.index)
        if report['status'] != 'paired':
            self.assertNotIn('median_ms', report)
        return report

    def test_original_sql_and_subset_order(self):
        source = workload('job-imdb')
        all_jobs = list(job.jobs())
        self.assertEqual(len(all_jobs), 113)
        for name, index, case in all_jobs:
            self.assertEqual(case.sql.encode(), source[name][0].encode())
            self.assertEqual(', '.join(f'{table} AS {alias}' for alias, table in case.bindings.items()),
                             case.sql.split(' FROM ')[1].split(' WHERE ')[0])
        ids = [name for name, _, _ in all_jobs]
        self.assertCountEqual(ids, source.keys())
        self.assertEqual(sha256(' '.join(ids).encode('ascii')).hexdigest(),
                         'ddac1276c0ea67e149fa173c14ea705f6efb46a1580829ffb305c725531c06c2')
        self.assertEqual(list(job.jobs(['11c', '6e', '31c'])), [all_jobs[92], all_jobs[33], all_jobs[32]])
        for invalid in (['10a', '10a'], ['missing']):
            with self.assertRaises(ValueError):
                list(job.jobs(invalid))

    def test_invalid_schedule_even_for_subset(self):
        order = job.JOB_ORDER_V1
        for invalid in (order[:-1], order + ('1a',), order[:-1] + ('missing',)):
            with patch.object(job, 'JOB_ORDER_V1', invalid), self.assertRaisesRegex(ValueError, 'exactly once'):
                list(job.jobs(['1a']))

    def test_schedule_parity(self):
        for position, (name, index, _) in enumerate(job.jobs()):
            self.assertEqual(index, position, name)
            a, b = ('native', 'full') if position % 2 == 0 else ('full', 'native')
            self.assertEqual(list(job.schedule(index)), [
                (0, a), (0, b), (0, 'disabled'), (1, b), (1, a),
                (2, a), (2, b), (3, b), (3, a), (4, a), (4, b)], name)
        for name in ('11c', '31c'):
            _, index, _ = next(job.jobs([name]))
            self.assertEqual(next(job.schedule(index)), (0, 'native'), name)

    def test_matched(self):
        report = self.replay()
        self.assertEqual(report['status'], 'paired', report)
        self.assertEqual(report['median_ms'], {'native': 2, 'full': 12})
        for attempt in report['attempts']:
            for field in ('execution_ms', 'planning_ms'):
                self.assertEqual(field in attempt, attempt['round'] != 0, attempt)
        order = ['native', 'full', 'disabled', 'full', 'native', 'native', 'full', 'full', 'native', 'native', 'full']
        self.assertEqual([(a, s) for _, a, s in self.calls], [(a, s) for a in order for s in ('results', 'plan')])
        self.assertEqual(len(list(self.folder.glob('*.stderr'))), 22)
        self.assertEqual(len(list(self.folder.glob('*.plan.json'))), 11)

    def test_diagnostics(self):
        for key, value in [('upload_select_notice', None), ('empty_upload_explain', True), ('disabled_applied', True)]:
            with self.subTest(key=key), patch.dict(self.pg.changes, {key: value}):
                report = self.replay()
                self.assertEqual(report['status'], 'disabled_failed' if key == 'disabled_applied' else 'incomplete')

    def test_extra_hint_blocks_on_either_stream(self):
        for arm in ('native', 'full', 'disabled'):
            for stage in ('results', 'plan'):
                def extra(*args, **kwargs):
                    proc = self.psql(*args, **kwargs)
                    if self.calls[-1] == (0, arm, stage):
                        kwargs['stderr'].write(b'\npg_hint_plan:\nused hint:\nnot used hint:\nduplication hint:\nerror hint:\n')
                    return proc
                with self.subTest(arm=arm, stage=stage):
                    report = self.replay(extra)
                    self.assertEqual(report['arms'][arm], 'error')
                    if arm == 'disabled':
                        self.assertEqual(report['status'], 'disabled_failed')

    def test_typed_mismatch(self):
        for key, value in [('rows', lambda rows: [b'\x1f1.00']), ('column', b'amount\x1ftext')]:
            with self.subTest(key=key), patch.dict(self.pg.changes, {key: value}):
                self.assertEqual(self.replay()['status'], 'quarantined')

    def test_plan_checks(self):
        for change in [{'Actual Loops': 0}, {'Node Type': 'Gather', 'Workers Planned': 0, 'Workers Launched': 0},
                       {'Node Type': 'Gather Merge', 'Workers Planned': 17, 'Workers Launched': 17},
                       {'Node Type': 'Gather', 'Workers Planned': 1, 'Workers Launched': True}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                job.validate_plan({'Settings': job.SETTINGS, 'Plan': {**self.pg.plan()[0], **change}}, self.case, None)
        for target in ('0-disabled', '3-native', '4-full'):
            def drift(*args, **kwargs):
                proc = self.psql(*args, **kwargs)
                if Path(kwargs['stderr'].name).name == target + '.plan.stderr':
                    proc.stdout = proc.stdout.replace(b'"Parallel Aware": false', b'"Parallel Aware": true', 1)
                return proc
            with self.subTest(target=target):
                report = self.replay(drift)
                self.assertEqual(report['arms'][target.split('-')[1]], 'shape_mismatch')
                if 'disabled' in target:
                    self.assertEqual(len(report['attempts']), 3)

    def test_invalid_actual_plans(self):
        def replace_plan(plan):
            plan.clear()
            plan['Node Type'] = 'Result'

        def scan(plan):
            return next(node for node in job.walk(plan) if node.get('Alias') == 'ct')

        def hidden_scan(plan):
            scan(plan)['Plans'] = [{'Node Type': 'Seq Scan', 'Actual Loops': 1}]

        changes = {'empty': replace_plan, 'hidden scan': hidden_scan,
                   'relation': lambda p: scan(p).update({'Relation Name': 'wrong_table'}),
                   'schema': lambda p: scan(p).update(Schema='other'), 'join': lambda p: p.update({'Join Type': 'Anti'})}
        for arms in [('native', 'disabled'), ('full',), ('disabled',)]:
            for label, change in changes.items():
                with self.subTest(arms=arms, change=label):
                    report = self.mutate_plans(arms, change)
                    for arm in arms:
                        self.assertEqual(report['arms'][arm], 'error')
        for cond in ('(ct.id > mc.company_type_id)', '(ct.id = mc.id)', '(ct.id = it.id)'):
            with self.subTest(condition=cond):
                report = self.mutate_plans(('full',), lambda p: scan(p).update({'Index Cond': cond}))
                self.assertEqual(report['arms']['full'], 'error')

    def test_aliasless_bitmap_index_is_not_a_table_scan(self):
        def bitmap(plan):
            heap = next(node for node in job.walk(plan) if node.get('Alias') == 'ct')
            index = {'Node Type': 'Bitmap Index Scan', 'Actual Loops': 4, 'Parent Relationship': 'Outer',
                     'Index Name': heap.pop('Index Name'), 'Index Cond': heap.pop('Index Cond')}
            heap.pop('Scan Direction')
            heap.update({'Node Type': 'Bitmap Heap Scan', 'Plans': [index]})

        self.assertEqual(self.mutate_plans(('native', 'disabled'), bitmap)['status'], 'paired')

    def mutate_plans(self, arms, change):
        def driver(*args, **kwargs):
            proc = self.psql(*args, **kwargs)
            _, arm, stage = self.calls[-1]
            if stage == 'plan' and arm in arms:
                doc, = json.loads(proc.stdout.split(b'\0')[1])
                change(doc['Plan'])
                proc.stdout = b'1\0' + json.dumps([doc]).encode() + b'\0'
            return proc
        return self.replay(driver)

    def test_memoize_key_drift(self):
        def memoize(plan):
            child = plan['Plans'][1]
            key = 'mc.id' if self.calls[-1][0] == 4 else 'mc.movie_id'
            plan['Plans'][1] = {'Node Type': 'Memoize', 'Parent Relationship': 'Inner',
                                'Cache Key': key, 'Plans': [child]}
        self.assertEqual(self.mutate_plans(('full',), memoize)['arms']['full'], 'shape_mismatch')

    def test_timeout_provenance_and_retirement(self):
        for stage in ('results', 'plan'):
            for issue, expected in [('server', 'statement_timeout'), ('client', 'client_timeout'),
                                    ('line', 'error'), ('import', 'error'), ('exit', 'error'), ('multiple', 'error')]:
                def timeout(cmd, **kwargs):
                    if Path(kwargs['stderr'].name).name != f'3-full.{stage}.stderr':
                        return self.psql(cmd, **kwargs)
                    if issue == 'client':
                        raise subprocess.TimeoutExpired(cmd, 330)
                    if issue == 'multiple':
                        kwargs['stderr'].write(b'psql:<stdin>:1: ERROR:  other failure\n')
                    line = kwargs['input'].count(b'\n') - (2 if issue == 'line' else 1)
                    kwargs['stderr'].write(f'psql:<stdin>:{line}: ERROR:  canceling statement due to statement timeout\n'.encode())
                    return subprocess.CompletedProcess(cmd, 2 if issue == 'exit' else 3, b'' if issue == 'import' else b'1\0')
                with self.subTest(issue=issue, stage=stage):
                    report = self.replay(timeout)
                    self.assertEqual(report['arms'], {'native': 'ok', 'full': expected, 'disabled': 'ok'})
                    self.assertEqual(self.calls[-1], (4, 'native', 'plan'))
                    self.assertNotIn((4, 'full', 'results'), self.calls)

    def test_disabled_timeout_is_not_a_pair(self):
        for target in ('results', 'plan'):
            def timeout(cmd, **kwargs):
                if Path(kwargs['stderr'].name).name == f'0-disabled.{target}.stderr':
                    line = kwargs['input'].count(b'\n') - 1
                    kwargs['stderr'].write(f'psql:<stdin>:{line}: ERROR:  canceling statement due to statement timeout\n'.encode())
                    return subprocess.CompletedProcess(cmd, 3, b'1\0')
                return self.psql(cmd, **kwargs)
            with self.subTest(stage=target):
                report = self.replay(timeout)
                self.assertEqual(report['status'], 'disabled_failed')
                self.assertEqual(report['arms']['disabled'], 'statement_timeout')
                self.assertEqual(len(report['attempts']), 3)

    def test_executables_are_not_searched_on_path(self):
        catalog = self.folder / 'catalog'
        catalog.write_text('{}')
        other = self.folder / 'other'
        other.mkdir()
        for directory, text in ((self.folder, 'expected'), (other, 'other')):
            for name in ('psql', 'planner'):
                exe = directory / name
                exe.write_text(f'#!/bin/sh\necho {text}\n')
                exe.chmod(0o700)
        output = self.folder / 'output'
        argv = ['--catalog', str(catalog), '--output', str(output), '--database', 'fixture', '--role', 'role',
                '--port', '5432', '--socket', str(self.folder), '--query', '1a', '--binary', './planner',
                '--psql', './psql', '--library', str(catalog)]
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(self.folder)
        with patch.dict(os.environ, PATH=str(other)), patch.object(job.fixture, 'local_only'), \
                patch.object(Path, 'is_socket', return_value=True), patch.object(job, 'preflight') as check, \
                patch.object(job, 'plan', return_value=(1, {})) as planner, redirect_stdout(StringIO()):
            self.assertEqual(job.main(argv), 1)
            identity = json.loads((output / 'identity.json').read_bytes())
            for key, path in [('psql', check.call_args.args[0][0]), ('planner', planner.call_args.args[0])]:
                with self.subTest(executable=key):
                    self.assertEqual(identity[key], job.digest(self.folder / key))
                    self.assertEqual(subprocess.check_output([path]), b'expected\n')

    def test_cli_exact_inputs(self):
        catalog = self.folder / 'catalog'
        raw = b'{}\n'
        catalog.write_bytes(raw)
        output = self.folder / 'output'
        argv = ['--catalog', str(catalog), '--output', str(output), '--database', 'fixture', '--role', 'role',
                '--port', '5432', '--socket', str(self.folder), '--query', '1a', '--binary', str(catalog),
                '--psql', str(catalog), '--library', str(catalog)]
        self.pg.roles_path['hint_library'] = catalog
        with patch.object(job, 'connection'), patch.object(job, 'preflight'), redirect_stdout(StringIO()), \
                patch.object(job, 'plan', return_value=(0, {})) as planner, \
                patch.object(job, 'checked_hints', return_value=self.hints) as checked, \
                patch.object(job, 'snapshot', return_value=nullcontext(self.execute)), \
                patch('job_replay.subprocess.run', self.psql):
            self.assertEqual(job.main(argv), 0)
        planner.assert_called_once_with(catalog.resolve(), catalog, self.case.sql, greedy=False, measured=True)
        self.assertEqual(checked.call_args.args[2], sha256(raw).hexdigest())
        self.assertEqual(json.loads((output / 'identity.json').read_bytes())['schedule'], 'job-v1')
        self.assertEqual(json.loads((output / '1a/report.json').read_bytes())['status'], 'paired')

    def test_exporter_lifetime(self):
        fake = "import sys; input(); input(); print('fixture|000A-001B-1|1:3:2\\0', flush=True); sys.stdin.read()"
        command = [sys.executable, '-c', fake]
        with job.snapshot(command, 'fixture', self.folder) as execute:
            self.assertEqual(execute.session, self.execute.session)
            self.assertIsNone(execute.exporter.poll())
        with self.assertRaisesRegex(ValueError, 'exporter closed'):
            execute('not executed', self.folder / 'error')
        with self.assertRaisesRegex(ValueError, 'wrong snapshot database'), job.snapshot(command, 'other', self.folder):
            self.fail('wrong database accepted')

    def test_preflight(self):
        pg = test_compare_upload.ComparisonTest()
        self.addCleanup(pg.doCleanups)
        pg.setUp()
        pg.make_pack('job-imdb', '1a')
        catalog = pg.bundle
        catalog['source'].update(database='fixture', collected_at='now')
        for table in catalog['relations']:
            table['indexes'][0]['kind'] = 'i'
        raw = json.dumps(catalog).encode() + b'\0'
        with patch('job_replay.subprocess.run') as run:
            run.return_value.stdout = b't\0' + raw
            job.preflight(['psql'], 'fixture', catalog)
            sql = run.call_args.kwargs['input'].decode()
            for key, value in job.PREFLIGHT.items():
                self.assertIn(f"current_setting('{key}') = '{value}'", sql)
            run.return_value.stdout = b'f\0' + raw
            with self.assertRaisesRegex(ValueError, 'profile'):
                job.preflight(['psql'], 'fixture', catalog)
            run.return_value.stdout = b't\0' + raw
            catalog['settings']['random_page_cost'] = 2
            with self.assertRaisesRegex(ValueError, 'catalog does not match'):
                job.preflight(['psql'], 'fixture', catalog)
            catalog['relations'][0]['indexes'][0]['ready'] = False
            with self.assertRaisesRegex(ValueError, 'PK inventory'):
                job.preflight(['psql'], 'fixture', catalog)

    def test_bad_execution_times_and_profile(self):
        for field, value in [('Execution Time', 0), ('Execution Time', float('nan')), ('Settings', {})]:
            def corrupt(*args, **kwargs):
                proc = self.psql(*args, **kwargs)
                if Path(kwargs['stderr'].name).name == '4-full.plan.stderr':
                    doc, = json.loads(proc.stdout.split(b'\0')[1])
                    doc[field] = value
                    proc.stdout = b'1\0' + json.dumps([doc]).encode() + b'\0'
                return proc
            with self.subTest(field=field, value=value):
                self.assertEqual(self.replay(corrupt)['status'], 'incomplete')

    def test_checked_export(self):
        export = test_check_job_plans.JobHints()
        export.setUp()
        export.response['physical']['comparisons'] = 1
        case = job.replace(self.case, sql=export.sql, bindings={'a': 't', 'b': 't'})
        self.assertEqual(job.checked_hints(case, export.catalog, 'fixture', 0, export.response), export.hints)
        for version, code, comparisons in [('wrong', 0, 1), ('fixture', 1, 1), ('fixture', 0, 0)]:
            export.response['physical']['comparisons'] = comparisons
            with self.assertRaises(ValueError):
                job.checked_hints(case, export.catalog, version, code, export.response)


if __name__ == '__main__':
    unittest.main()
