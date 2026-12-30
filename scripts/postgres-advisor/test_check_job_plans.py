from contextlib import redirect_stdout
import io
import json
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
        self.assertEqual(verify.call_args.args[1], sql)


if __name__ == '__main__':
    unittest.main()
