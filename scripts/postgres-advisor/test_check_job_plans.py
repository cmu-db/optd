from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import check_job_plans as checker
from workload_capture import workload


class JobHints(unittest.TestCase):
    def setUp(self):
        self.catalog = json.loads((checker.TESTS / 'advisor_http/pg19.json').read_bytes())
        self.sql = 'SELECT MIN(a.x) FROM t AS a, t AS b WHERE a.x=b.x'
        self.join = {'kind': 'join', 'join_type': 'Inner', 'method': 'Hash'}
        tree = {'kind': 'join'}
        for i, side in enumerate(('outer', 'inner')):
            alias = 'ab'[i]
            self.join[side] = {'kind': 'rename', 'title': f'ρ Rename({alias})', 'input': {
                'kind': 'scan', 'table_name': 't', 'method': 'Sequential', 'parallel_aware': False}}
            tree[side] = {'kind': 'scan', 'binding': dict(query_block=0, occurrence=i,
                                                         schema='public', table='t', alias=alias)}
        self.scan = self.join['outer']['input']
        self.hints = ['Leading(("a" "b"))', 'SeqScan("a")', 'SeqScan("b")', 'HashJoin("a" "b")']
        self.response = dict(search='dphyp', catalog_version='fixture', original_sql=self.sql,
                             physical=dict(status='selected', scope='full', plan=self.join),
                             join_tree=tree, hints=self.hints,
                             order_only_sql=f'/*+ {self.hints[0]} */\n{self.sql}')
        self.render()

    def render(self):
        self.response['hinted_sql'] = f"/*+ {' '.join(self.hints)} */\n{self.sql}"

    def verify(self):
        return checker.verify(self.response, self.sql, 'fixture', 'dphyp', self.catalog)

    def test_swapped_physical_children(self):
        self.assertEqual(self.verify(), 'full')
        self.join['outer'], self.join['inner'] = self.join['inner'], self.join['outer']
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_join_method_in_both_exports(self):
        self.hints[-1] = 'NestLoop("a" "b")'
        self.render()
        with self.assertRaises(ValueError):
            self.verify()

    def test_malformed_index_scan(self):
        self.hints[1] = 'IndexScan("a" "broken'
        self.render()
        with self.assertRaises(ValueError):
            self.verify()

    def test_index_must_match_physical_scan_and_catalog_table(self):
        self.scan.update(method='BTree', index='T_x', index_only=False)
        self.hints[1] = 'IndexScan("a" "T_x")'
        self.render()
        self.assertEqual(self.verify(), 'full')
        self.hints[1] = 'IndexScan("a" "wrong")'
        self.render()
        with self.assertRaises(ValueError):
            self.verify()
        self.scan['index'] = 'wrong'
        with self.assertRaises(ValueError):
            self.verify()

    def test_index_belongs_to_the_scanned_table(self):
        table = self.catalog['relations'][0]
        self.catalog['relations'].append(dict(table, name='other'))
        table['indexes'] = []
        self.scan.update(method='BTree', index='T_x', index_only=False)
        self.hints[1] = 'IndexScan("a" "T_x")'
        self.render()
        with self.assertRaises(ValueError):
            self.verify()

    def test_quoted_index_name_and_exact_syntax(self):
        self.catalog['relations'][0]['indexes'][0]['name'] = 'Odd"Index'
        self.scan.update(method='BTree', index='Odd"Index', index_only=False)
        self.hints[1] = 'IndexScan("a" "Odd""Index")'
        self.render()
        self.assertEqual(self.verify(), 'full')
        self.hints[1] = self.hints[1][:-1]
        self.render()
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_binding(self):
        binding = self.response['join_tree']['outer']['binding']
        for key, value in [('occurrence', 1), ('query_block', 1), ('schema', 'other'), ('table', 'other')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.response['join_tree']['outer']['binding'] = {**binding, key: value}
                self.verify()

    def test_each_sql_arm_must_match(self):
        for arm in ('order_only_sql', 'hinted_sql'):
            previous = self.response[arm]
            self.response[arm] = previous.replace('("a" "b")', '("b" "a")')
            with self.subTest(arm=arm), self.assertRaises(ValueError):
                self.verify()
            self.response[arm] = previous


class JobQueryBytes(unittest.TestCase):
    def test_inventory_and_selection_preserve_canonical_sql(self):
        queries = checker.job_queries()
        self.assertEqual(queries, {name: sql for name, (sql, _) in workload('job-imdb').items()})
        self.assertEqual(len(queries), 113)
        self.assertTrue(all(sql.encode().endswith(b';') for sql in queries.values()))
        self.assertEqual(checker.job_queries(['1a']), {'1a': queries['1a']})
        with self.assertRaisesRegex(ValueError, 'unknown JOB queries: typos'):
            checker.job_queries(['1a', 'typos'])

    def test_checker_sends_canonical_sql_to_planner(self):
        catalog = checker.TESTS / 'advisor_http/pg19.json'
        with patch.object(checker, 'plan', return_value=(0, {})) as plan:
            with patch.object(checker, 'verify', return_value='full') as verify:
                with redirect_stdout(io.StringIO()):
                    self.assertFalse(checker.check('planner', catalog, False, ['1a']))
        sql = workload('job-imdb')['1a'][0]
        self.assertEqual(plan.call_args.args, ('planner', catalog, sql, False))
        self.assertEqual(plan.call_args.kwargs, {'measured': False})
        self.assertEqual(verify.call_args.args[1], sql)


class PlannerInvocation(unittest.TestCase):
    def test_explicit_relative_executable_is_not_searched_on_path(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bin_dir = root / 'bin'
            bin_dir.mkdir()
            for path, name in ((root / 'planner', 'requested'), (bin_dir / 'planner', 'other')):
                path.write_text(f'#!/bin/sh\nprintf \'{{"binary":"{name}"}}\'\n')
                path.chmod(0o700)
            previous = Path.cwd()
            try:
                os.chdir(root)
                with patch.dict(os.environ, {'PATH': str(bin_dir)}):
                    result = checker.plan(Path('./planner'), 'export.json', 'SELECT 1;', False)
            finally:
                os.chdir(previous)
        self.assertEqual(result, (0, {'binary': 'requested'}))

    def test_unmeasured_poll_cannot_run_past_parent_deadline(self):
        with patch.object(checker.subprocess, 'Popen') as spawn:
            proc = spawn.return_value.__enter__.return_value
            proc.poll.return_value = None
            proc.communicate.side_effect = subprocess.TimeoutExpired('planner', 0.25)
            with patch.object(checker.time, 'monotonic', side_effect=[0, 309.9, 310]):
                with patch.object(checker.subprocess, 'run') as sample:
                    sample.return_value.stdout = b'1024'
                    self.assertEqual(checker.plan(sys.executable, 'export.json', 'SELECT 1;', False),
                                     (1, {'code': 'process_timeout'}))
            proc.communicate.assert_called_once()
            self.assertAlmostEqual(proc.communicate.call_args.kwargs['timeout'], 0.1)
            sample.assert_not_called()
            proc.kill.assert_called_once()

    def test_measured_uses_hard_limit_launcher_and_all_flags(self):
        with patch.object(checker.sys, 'platform', 'linux'):
            with patch.object(checker.subprocess, 'Popen') as spawn:
                proc = spawn.return_value.__enter__.return_value
                proc.returncode = 0
                proc.poll.return_value = 0
                proc.communicate.return_value = (b'{}', b'')
                with patch.object(checker.time, 'monotonic', side_effect=[10, 12]):
                    result = checker.plan(sys.executable, 'export.json', 'SELECT 1;', False,
                                          measured=True)
                self.assertEqual(result, (0, {}))
                self.assertEqual(spawn.call_args.args[0], [
                    sys.executable, '-I', '-c', checker.MEASURED_LAUNCHER,
                    str(Path(sys.executable).resolve()), 'export.json',
                    '--estimate-missing-index-heights', '--bidirectional-index-probes',
                    '--reverse-spilling-hash-builds',
                ])
                self.assertEqual(spawn.call_args.kwargs['env']['RAYON_NUM_THREADS'], '2')
                self.assertEqual(spawn.call_args.kwargs['env']['TOKIO_WORKER_THREADS'], '2')
                proc.communicate.assert_called_once_with(b'SELECT 1;', timeout=308)

    def test_measured_rejects_greedy_and_non_linux_before_start(self):
        with patch.object(checker.subprocess, 'Popen') as spawn:
            with self.assertRaisesRegex(ValueError, 'native DPhyp'):
                checker.plan('planner', 'export.json', 'SELECT 1;', True, measured=True)
            with patch.object(checker.sys, 'platform', 'darwin'):
                with self.assertRaisesRegex(ValueError, 'Linux hard resource limits'):
                    checker.plan('planner', 'export.json', 'SELECT 1;', False, measured=True)
            spawn.assert_not_called()

    def test_measured_wall_timeout_does_not_sample_rss(self):
        with patch.object(checker.sys, 'platform', 'linux'):
            with patch.object(checker.subprocess, 'Popen') as spawn:
                proc = spawn.return_value.__enter__.return_value
                proc.poll.return_value = None
                proc.communicate.side_effect = subprocess.TimeoutExpired('planner', 310)
                with patch.object(checker.subprocess, 'run') as sample:
                    result = checker.plan(sys.executable, 'export.json', 'SELECT 1;', False,
                                          measured=True)
                self.assertEqual(result, (1, {'code': 'process_timeout'}))
                sample.assert_not_called()
                proc.kill.assert_called_once()
                proc.wait.assert_called_once()

    @unittest.skipUnless(sys.platform == 'linux', 'requires Linux resource limits')
    def test_measured_child_receives_kernel_limits_and_input(self):
        with tempfile.TemporaryDirectory() as temp:
            probe = Path(temp) / 'probe.py'
            probe.write_text('''import json, os, resource, sys
print(json.dumps({
    'as': resource.getrlimit(resource.RLIMIT_AS),
    'cpu': resource.getrlimit(resource.RLIMIT_CPU),
    'threads': [os.environ['RAYON_NUM_THREADS'], os.environ['TOKIO_WORKER_THREADS']],
    'sql': sys.stdin.read(),
    'flags': sys.argv[1:],
}))
''')
            status, response = checker.plan(sys.executable, probe, 'SELECT 1;', False,
                                            measured=True)
        self.assertEqual(status, 0, response)
        self.assertEqual(response['as'], [4 * 1024**3] * 2)
        self.assertEqual(response['cpu'], [305, 305])
        self.assertEqual(response['threads'], ['2', '2'])
        self.assertEqual(response['sql'], 'SELECT 1;')
        self.assertEqual(response['flags'], list(checker.MEASURED_FLAGS))

    def test_watchdog_allows_300_second_planner_and_kills_at_310(self):
        with patch.object(checker.subprocess, 'Popen') as spawn:
            proc = spawn.return_value.__enter__.return_value
            proc.poll.return_value = None
            proc.communicate.side_effect = subprocess.TimeoutExpired('planner', 0.25)
            with patch.object(checker.time, 'monotonic', side_effect=[0, 0, 300, 310]):
                with patch.object(checker.subprocess, 'run') as sample:
                    sample.return_value.stdout = b'1024'
                    self.assertEqual(checker.plan(sys.executable, 'export.json', 'SELECT 1;', False),
                                     (1, {'code': 'process_timeout'}))
            sample.assert_called_once()
            proc.kill.assert_called_once()
            proc.wait.assert_called_once()


if __name__ == '__main__':
    unittest.main()
