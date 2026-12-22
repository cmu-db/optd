"""Offline controls. No databases, builds, advisor processes or benchmark timings."""

from dataclasses import replace
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import benchmark as bench
from benchmark_inputs import advise, cases, check_export, load
from benchmark_plans import attempt, inspect, shape, used_hints, variants

JOB, Q3 = cases()
CASE = replace(JOB, bindings={'b': 'bar', 'a': 'foo'}, expected=['right'])
HINTS = ['Leading(("b" "a"))', 'SeqScan("b")', 'IndexScan("a" "foo_pkey")', 'HashJoin("b" "a")']
SELECTED = {'physical': {'status': 'selected'}, 'hints': HINTS}
FALLBACK = {'physical': {'status': 'unsupported'},
            'hints': ['Leading((("customer" "orders") "lineitem"))']}
NOTICES = '''NOTICE:  pg_hint_plan:
used hint:
SeqScan(b)
IndexScan(a foo_pkey)
HashJoin(a b)
Leading((b a))
not used hint:
duplication hint:
error hint:

'''
PLAN = {'Node Type': 'Hash Join', 'Plans': [
    {'Node Type': 'Seq Scan', 'Alias': 'b', 'Relation Name': 'bar'},
    {'Node Type': 'Hash', 'Plans': [{'Node Type': 'Index Scan', 'Alias': 'a',
                                   'Relation Name': 'foo', 'Index Name': 'foo_pkey'}]},
]}


def good(hints, phase, planned):
    return {'status': 'ok', 'explain': {'Plan': PLAN, 'Execution Time': 12 if hints else 10,
                                       'Planning Time': 1}}


class BenchmarkTest(unittest.TestCase):
    def test_pinned_inputs(self):
        self.assertEqual((len(JOB.hashes), len(Q3.hashes)), (21, 8))
        self.assertEqual((len(JOB.bindings), len(Q3.bindings)), (5, 3))
        self.assertEqual(Q3.keys['lineitem'], 'l_orderkey, l_linenumber')
        self.assertEqual(len(Q3.expected), 10)
        self.assertEqual(Q3.expected[0], '223140|355369.0698|1995-03-14|0')
        self.assertEqual(JOB.expected[0].split('|')[-1], '1934')
        for case in (JOB, Q3):
            self.assertEqual(case.schema.count('autovacuum_enabled=false'), len(case.keys))
            self.assertNotIn('CREATE INDEX', case.schema)

    def test_copy_then_key_analyze_export(self):
        table = {'name': 'foo', 'rows': 3, 'columns': [{'null_frac': 0}],
                 'constraints': [{'kind': 'p', 'name': 'foo_pkey', 'columns': ['id']}],
                 'indexes': [{'name': 'foo_pkey', 'valid': True, 'unique': True}]}
        bundle = {'format_version': 2, 'source': {'postgres_version': 190000, 'schema': 'public'},
                  'relations': [table]}
        sql = []

        def fake(sql_text, stderr, timeout):
            self.assertGreater(timeout, 0)
            sql.append(sql_text)
            return [json.dumps(bundle)]

        def convert(args, **kwargs):
            Path(args[-1].split("TO '")[1].split("'")[0]).touch()

        case = replace(CASE, keys={'foo': 'id'})
        with patch('benchmark_inputs.subprocess.run', side_effect=convert):
            self.assertEqual(json.loads(load(fake, case, {'foo': 'foo.parquet'}, 'duckdb')), bundle)
        self.assertIn('COPY foo', sql[1])
        self.assertIn('ADD PRIMARY KEY (id)', sql[1])
        self.assertIn('ANALYZE foo;', sql[2])
        self.assertIn('export_schema public', sql[3])
        for wrong in (dict(bundle, format_version=1), dict(bundle, relations=[dict(table, rows=0)]),
                      dict(bundle, relations=[dict(table, indexes=table['indexes'] * 2)])):
            with self.assertRaises(ValueError):
                check_export(wrong, case.keys)

    def test_piped_worker_bound_to_snapshot_and_sql(self):
        snapshot = b'{"format_version":2}'
        version = hashlib.sha256(snapshot).hexdigest()
        response = dict(SELECTED, catalog_version=version, original_sql=CASE.sql, hinted_sql='DROP')
        with patch('benchmark_inputs.subprocess.run') as worker:
            worker.return_value.stdout = json.dumps(response)
            self.assertEqual(advise('advisor', CASE, snapshot), response)
            self.assertEqual(worker.call_args.args[0], ['advisor', '--worker'])
            header, body = worker.call_args.kwargs['input'].split(b'\n', 1)
            self.assertEqual(json.loads(header), [{'dataset_id': 'private', 'sql': CASE.sql}, version])
            self.assertEqual(body, snapshot)
            worker.return_value.stdout = json.dumps(dict(response, catalog_version='other'))
            with self.assertRaises(ValueError):
                advise('advisor', CASE, snapshot)

    def test_directed_tree_method_index_and_bindings(self):
        self.assertEqual(inspect(PLAN, HINTS, CASE.bindings), ([], []))
        for modified in (dict(PLAN, Plans=PLAN['Plans'][::-1]), dict(PLAN, **{'Node Type': 'Nested Loop'})):
            self.assertTrue(inspect(modified, HINTS, CASE.bindings)[0])
        self.assertTrue(inspect(PLAN, ['IndexScan("a" "other")'], CASE.bindings)[0])
        self.assertTrue(inspect(PLAN, HINTS, {'b': 'foo', 'a': 'bar'})[0])
        for bad in ['*/ DROP TABLE foo; /*', 'SeqScan("unknown")', 'IndexScan("a" "bar_pkey")']:
            with self.assertRaises(ValueError):
                variants(CASE, dict(SELECTED, hints=HINTS[:1] + [bad] + HINTS[2:]))

    def test_notice_and_actual_plan_are_independent(self):
        self.assertTrue(used_hints(NOTICES, HINTS))
        for notices in ('', NOTICES.replace('not used hint:', 'not used hint:\nSeqScan(b)'),
                        NOTICES.replace('error hint:', 'error hint:\nBad()'),
                        NOTICES.replace('Leading((b a))', 'Leading((a b))')):
            self.assertFalse(used_hints(notices, HINTS))

        def fake(sql, stderr):
            stderr.write(NOTICES.encode())
            return [json.dumps([{'Plan': dict(PLAN, Filter='changed')}])]

        record = attempt(fake, 'lib', CASE, HINTS, 'trial', shape(PLAN))
        self.assertEqual(record['status'], 'plan_mismatch')
        self.assertTrue(record['used'])

    def test_distinct_attempt_failures(self):
        for message, status in [('statement timeout', 'timeout'), ('bad query', 'error')]:
            def fail(sql, stderr):
                stderr.write(message.encode())
                raise subprocess.CalledProcessError(1, 'psql')
            self.assertEqual(attempt(fail, 'lib', CASE, [], 'verify')['status'], status)
        for rows, status in [(['right'], 'ignored_hint'), (['wrong'], 'result_mismatch')]:
            result = attempt(lambda sql, stderr: rows, 'lib', CASE, HINTS, 'verify')
            self.assertEqual(result['status'], status)
        result = attempt(lambda sql, stderr: Q3.expected[::-1], 'lib', Q3, [], 'verify')
        self.assertEqual(result['status'], 'result_mismatch')

    def test_fail_closed_before_trials(self):
        for failed in ('plan', 'verify', 'warmup'):
            def run(hints, phase, planned):
                self.assertNotEqual(phase, 'trial')
                if phase == failed and hints == HINTS:
                    return {'status': 'result_mismatch'}
                return good(hints, phase, planned)
            result = bench.compare(CASE, SELECTED, 5, run, lambda r: None)
            self.assertEqual(result['status'], 'failed_checks')
            self.assertEqual(result['rounds'], [])

    def test_missing_hints_and_q3_control(self):
        result = bench.compare(CASE, dict(SELECTED, hints=[]), 5, good, lambda r: None)
        self.assertEqual(result['status'], 'skipped')
        self.assertFalse(result['rounds'])
        result = bench.compare(Q3, FALLBACK, 5, good, lambda r: None)
        self.assertTrue(result['control'])
        self.assertEqual(result['skipped'], {'fixed': 'unsupported'})
        self.assertEqual(set(result['medians']), {'leading', 'native'})
        with self.assertRaises(ValueError):
            variants(Q3, SELECTED)
        with self.assertRaises(ValueError):
            bench.compare(CASE, SELECTED, 4, good, lambda r: None)

    def test_worker_shortfall_excludes_round_on_either_side(self):
        for short in ('native', 'leading', 'fixed', None):
            def run(hints, phase, planned):
                name = 'fixed' if hints == HINTS else 'leading' if hints else 'native'
                requested = 1 if short is None and hints else 2
                node = {'Node Type': 'Gather', 'Workers Planned': requested, 'Plans': [PLAN]}
                if phase == 'trial':
                    node['Workers Launched'] = 0 if name == short else requested

                def fake(sql, stderr):
                    if hints:
                        notice = NOTICES if hints == HINTS else NOTICES.replace(
                            'SeqScan(b)\nIndexScan(a foo_pkey)\nHashJoin(a b)\n', '')
                        stderr.write(notice.encode())
                    if 'EXPLAIN' not in sql:
                        return CASE.expected
                    return [json.dumps([{'Plan': node, 'Execution Time': 1, 'Planning Time': 2}])]

                return attempt(fake, 'lib', CASE, hints, phase, planned)

            with self.subTest(short=short):
                report = bench.compare(CASE, SELECTED, 5, run, lambda r: None)
                self.assertEqual(report['matched_rounds'], 0 if short else 5)
                self.assertEqual(report['status'], 'partial' if short else 'ok')
                if short:
                    self.assertEqual(report['counts']['worker_shortfall'], 5)
                    self.assertEqual(report['rounds'][0][short]['workers'], [[2, 0]])
                    self.assertFalse(report['medians'])
                    with tempfile.TemporaryDirectory() as tmp:
                        args = SimpleNamespace(output=Path(tmp))
                        with patch('benchmark.execute', return_value=report):
                            self.assertFalse(bench.run_cases(args, [CASE], {'job': {}}, 'run'))
                        self.assertFalse(bench.completed(args.output, 'job', 'run'))
                        saved = json.loads(next(args.output.glob('job-*/report.json')).read_bytes())
                        self.assertEqual(saved['rounds'][0][short]['workers'], [[2, 0]])

    def test_interleave_and_exclude_whole_broken_pair(self):
        failures = iter(['timeout', 'error', 'plan_mismatch'] + ['ok'] * 5)

        def run(hints, phase, planned):
            record = good(hints, phase, planned)
            if hints == HINTS and phase == 'trial':
                record['status'] = next(failures)
            return record

        report = bench.compare(CASE, SELECTED, 8, run, lambda r: None)
        self.assertEqual([next(iter(r)) for r in report['rounds'][:3]], ['native', 'leading', 'fixed'])
        self.assertEqual(report['status'], 'partial')
        self.assertEqual(report['matched_rounds'], 5)
        for key in ('timeout', 'error', 'plan_mismatch'):
            self.assertEqual(report['counts'][key], 1)
        self.assertFalse(report['planning_time_comparable'])
        self.assertTrue(report['medians']['fixed']['regression_over_10pct'])
        self.assertFalse(bench.summarize(report['rounds'][:-1], report['arms'])['medians'])

    def test_synthetic_run_uses_only_trusted_sql_and_records_all_trials(self):
        calls = []

        def psql(sql, stderr=None):
            if 'FROM pg_settings' in sql:
                return ['{}']
            self.assertIn(CASE.sql, sql)
            self.assertNotIn('DROP', sql)
            calls.append(sql)
            if '/*+' in sql:
                notice = NOTICES if 'SeqScan' in sql else NOTICES.replace(
                    'SeqScan(b)\nIndexScan(a foo_pkey)\nHashJoin(a b)\n', '')
                stderr.write(notice.encode())
            if 'EXPLAIN' in sql:
                return [json.dumps([good([], '', None)['explain']])]
            return CASE.expected

        with tempfile.TemporaryDirectory() as tmp, patch('benchmark.fixture.cluster') as cluster, \
                patch('benchmark.load', return_value=b'{}'), patch('benchmark.idle'), \
                patch('benchmark.advise', return_value=dict(SELECTED, hinted_sql='DROP')):
            cluster.return_value.__enter__.return_value = psql
            args = SimpleNamespace(prefix='prefix', library='lib', advisor='advisor',
                                   duckdb='duckdb', trials=5)
            result = bench.execute(args, CASE, {}, Path(tmp))
            cluster.assert_called_once_with('prefix', client_timeout=60)
            self.assertEqual(result['status'], 'ok')
            self.assertEqual(result['matched_rounds'], 5)
            self.assertEqual(len(calls), 24)
            self.assertTrue(all('ANALYZE' not in sql for sql in calls[:9]))
            self.assertTrue(all('ANALYZE' in sql for sql in calls[9:]))
            self.assertEqual(len(json.loads((Path(tmp) / 'progress.json').read_bytes())['rounds']), 5)

    def test_resume_only_completed_identity_and_intact_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            args = SimpleNamespace(output=out)
            run_id = bench.manifest(out, {'trials': 5}, False)
            self.assertEqual(bench.manifest(out, {'trials': 5}, True), run_id)
            with self.assertRaises(ValueError):
                bench.manifest(out, {'trials': 6}, True)

            def execute(args, case, files, folder):
                bench.save(folder / 'catalog.json', {})
                bench.save(folder / 'advice.json', {})
                return {'status': 'ok'}

            with patch('benchmark.execute', side_effect=subprocess.TimeoutExpired('psql', 60)):
                self.assertFalse(bench.run_cases(args, [JOB], {'job': {}}, run_id))
            failure = json.loads(next(out.glob('job-*/report.json')).read_bytes())
            self.assertEqual(failure['status'], 'timeout')
            self.assertFalse(bench.completed(out, 'job', run_id))
            with patch('benchmark.execute', side_effect=execute) as runner:
                for _ in range(2):
                    self.assertTrue(bench.run_cases(args, [JOB], {'job': {}}, run_id))
                self.assertEqual(runner.call_count, 1)
            self.assertEqual(len(list(out.glob('job-*/report.json'))), 2)
            with self.assertRaises(ValueError):
                bench.completed(out, 'job', 'different')
            next(out.glob('job-*/catalog.json')).write_text('changed')
            with self.assertRaises(ValueError):
                bench.completed(out, 'job', run_id)


if __name__ == '__main__':
    unittest.main()
