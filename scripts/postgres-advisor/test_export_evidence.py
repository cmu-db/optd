"""Synthetic private envelopes; never read saved benchmark runs or connect to PostgreSQL."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from export_evidence import export
from workload_capture import sql_checksum, workload


def fixture(job=True):
    pack, query = ('job-imdb', '11c') if job else ('tpch-sf0.1', 'q3')
    sql = workload(pack)[query][0]
    tables = (dict(cn='company_name', ct='company_type', k='keyword', lt='link_type',
                   mc='movie_companies', mk='movie_keyword', ml='movie_link', t='title') if job else
              {t: t for t in ('customer', 'orders', 'lineitem')})
    methods, names, tree, plan = [], [], None, None
    for alias, table in tables.items():
        scan = {'Node Type': 'Seq Scan', 'Schema': 'public', 'Alias': alias, 'Relation Name': table,
                'Filter': 'private-canary', 'Actual Rows': 3, 'Plan Rows': 5, 'Actual Loops': 2}
        names.append(f'"{alias}"')
        methods.append(f'SeqScan("{alias}")')
        if plan is None:
            tree, plan = names[0], scan
        else:
            tree = f'({tree} {names[-1]})'
            methods.append('HashJoin(' + ' '.join(names) + ')')
            plan = {'Node Type': 'Hash Join', 'Actual Loops': 1, 'Actual Rows': 4,
                    'Plans': [dict(plan, **{'Parent Relationship': 'Outer'}),
                              dict(scan, **{'Parent Relationship': 'Inner'})]}
    hints = [f'Leading({tree})', *methods]
    if not job:
        hints.append('Set(max_parallel_workers_per_gather 0)')
        for operator in ('Aggregate', 'Sort', 'Limit'):
            plan = {'Node Type': operator, 'Actual Rows': 10, 'Actual Loops': 1, 'Plans': [plan]}
    arm = 'fixed'
    skipped = {'leading': 'not_run'}
    physical = dict(status='selected', scope='full' if job else 'join_subtree')
    version = ('' if job else 'upload-') + 'a' * 64
    advice = dict(physical=physical, hints=hints, catalog_version=version, original_sql=sql,
                  hinted_sql='/*+ ' + ' '.join(hints) + ' */\n' + sql)
    observed = [h.replace('"', '').replace('HashJoin(customer orders lineitem)',
                                         'HashJoin(customer lineitem orders)') for h in hints]
    notices = ('private-canary\npg_hint_plan:\nused hint:\n' + '\n'.join(observed)
               + '\nnot used hint:\nduplication hint:\nerror hint:\n\n')
    times = (30, 10, 20) if job else (30, 10, 20, 9, 25, 21)
    rounds = [{key: dict(status='ok', diagnostics=notices if key == arm else '',
                         explain=[{'Plan': deepcopy(plan), 'Execution Time': ms if key == arm else ms + 2}])
               for key in ('native', arm)} for ms in times]
    report = dict(arms={'native': [], arm: hints}, skipped=skipped, rounds=rounds,
                  parity='result_check' if job else 'typed_receipt')
    protocol = dict(control_slot=0, warmup_namespace='shared', warmup_slots=[1],
                    measurement_slots=[2, 3, 4], minimum_matched=3)
    if not job:
        protocol = dict(control_slot=None, warmup_namespace='separate', warmup_slots=[1, 2],
                        measurement_slots=list(range(1, 7)), minimum_matched=6)
    for slot, batch in zip(protocol['measurement_slots'], rounds):
        batch['slot'] = slot
    return dict(version=1, batch_status='complete', source_manifest_sha256='d' * 64,
                pack_id=pack, case_id=query, pg_version='19.0', sql_sha256=sql_checksum(sql),
                planner_kind='benchmark' if job else 'advisor', planner_sha256=('b' if job else 'c') * 64,
                catalog_sha256='a' * 64, protocol=protocol, advice=advice, report=report)


def project(data):
    raw = json.dumps(data).encode()
    return export(raw, hashlib.sha256(raw).hexdigest())


class EvidenceTest(unittest.TestCase):
    def test_job_cli_and_privacy(self):
        data = fixture()
        data['noise'] = 'noisy'
        raw = json.dumps(data).encode()
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / 'private.json'
            source.write_bytes(raw)
            cmd = [sys.executable, '-B', Path(__file__).with_name('export_evidence.py'), source, '--sha256']
            result = subprocess.run([*cmd, hashlib.sha256(raw).hexdigest()], check=True, capture_output=True)
            bad = subprocess.run([*cmd, 'f' * 64], capture_output=True)
        self.assertNotEqual(bad.returncode, 0)
        self.assertEqual(bad.stdout, b'')
        self.assertNotIn(b'private-canary', result.stdout + bad.stderr)
        self.assertNotIn(b'SELECT', result.stdout)
        case = json.loads(result.stdout)
        self.assertEqual(case['noise'], 'noisy')
        self.assertEqual(case['provenance']['protocol']['warmup_namespace'], 'shared')
        self.assertEqual(case['selected'], {'scope': 'full', 'plan_dag': None})
        self.assertEqual(case['arms']['leading']['status'], 'not_run')
        self.assertIsNone(case['arms']['native']['hint_comment'])
        fixed = case['arms']['fixed']
        self.assertEqual(fixed['hint_comment'], data['advice']['hinted_sql'].splitlines()[0])
        self.assertEqual(fixed['execution_median_ms'], 20)
        self.assertEqual(fixed['sample_round'], 2)
        self.assertEqual(fixed['trials'][0], {'round': 2, 'execution_ms': 30})
        nodes = fixed['pg_plan']['nodes']
        self.assertEqual(nodes[0]['children'], [1, 14])
        self.assertEqual((nodes[14]['alias'], nodes[14]['actual_rows'], nodes[14]['actual_loops']), ('t', 3, 2))

    def test_q3_subtree_and_missing_pairs(self):
        data = fixture(False)
        case = project(data)
        self.assertEqual(case['noise'], 'unknown')
        self.assertEqual(case['provenance']['planner_sha256'], 'c' * 64)
        self.assertEqual(case['selected']['scope'], 'join_subtree')
        self.assertEqual(case['arms']['fixed']['execution_median_ms'], 20.5)
        self.assertEqual(case['arms']['fixed']['matched_rounds'], 6)
        self.assertEqual(case['provenance']['protocol']['warmup_namespace'], 'separate')
        self.assertEqual(case['provenance']['protocol']['warmup_slots'], [1, 2])
        self.assertEqual([t['round'] for t in case['arms']['fixed']['trials']], [1, 2, 3, 4, 5, 6])
        leading = case['arms']['leading']
        self.assertEqual(leading['status'], 'not_run')
        self.assertEqual(leading['trials'], [])
        for key in ('pg_plan', 'hint_comment', 'execution_median_ms', 'sample_round'):
            self.assertIsNone(leading[key])
        del data['report']['rounds'][0]['native']
        data['report']['rounds'][1]['fixed']['status'] = 'timeout'
        case = project(data)
        self.assertEqual(case['excluded_rounds'], [dict(round=1, reason='missing'), dict(round=2, reason='timeout')])
        for key in ('native', 'fixed'):
            self.assertEqual(case['arms'][key]['matched_rounds'], 0)
            self.assertEqual(case['arms'][key]['trials'], [])
            self.assertEqual(case['arms'][key]['status'], 'unverified')
            self.assertIsNone(case['arms'][key]['execution_median_ms'])

    def test_reject_duplicate_slots_and_wrong_namespaces(self):
        for job, field, value in [
            (True, 'warmup_namespace', 'separate'), (True, 'warmup_slots', [2]),
            (False, 'warmup_namespace', 'shared'), (False, 'warmup_slots', [1, 1]),
            (False, 'warmup_slots', [True, 2]), (False, 'measurement_slots', [1, 2, 3, 4, 5, 5]),
            (False, 'measurement_slots', [3, 4, 5, 6, 7, 8]), (False, 'minimum_matched', 5),
        ]:
            with self.subTest(job=job, field=field, value=value):
                data = fixture(job)
                data['protocol'][field] = value
                with self.assertRaises(ValueError):
                    project(data)
        data = fixture(False)
        del data['protocol']['warmup_namespace']
        with self.assertRaises(ValueError):
            project(data)
        data = fixture(False)
        data['report']['rounds'].insert(0, {'slot': 1})
        with self.assertRaises(ValueError):
            project(data)

    def test_reject_mixed_or_unsafe_evidence(self):
        for path, value in [
            (('case_id',), '1a'), (('noise',), 'secret'), (('planner_sha256',), 'bad'),
            (('sql_sha256',), 'f' * 64), (('advice', 'catalog_version'), 'c' * 64),
            (('advice', 'hinted_sql'), '/*+ private-canary */'),
            (('advice', 'hints', 1), 'SeqScan("cn") */ SELECT 1; /*'),
            (('protocol', 'measurement_slots'), [1, 2, 3]),
            (('report', 'parity'), 'failed'), (('batch_status',), 'aborted'),
            (('batch_status',), 'smoke'), (('report', 'rounds', 0, 'slot'), 1),
            (('report', 'rounds', 1, 'fixed', 'diagnostics'), ''),
            (('report', 'rounds', 0, 'native', 'explain', 0, 'Execution Time'), float('nan')),
            (('report', 'rounds', 2, 'fixed', 'explain', 0, 'Plan', 'Node Type'), 'Nested Loop'),
            (('report', 'rounds', 2, 'native', 'explain', 0, 'Plan', 'Node Type'), 'private-canary'),
            (('report', 'rounds', 2, 'fixed', 'explain', 0, 'Plan', 'Plans', 1, 'Alias'), 'secret'),
        ]:
            with self.subTest(path=path):
                data = fixture()
                target = data
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                with self.assertRaises(ValueError):
                    project(data)

    def test_no_sql_normalization_or_reconstructed_hints(self):
        data = fixture()
        advice = data['advice']
        advice['original_sql'] += '\n'
        advice['hinted_sql'] += '\n'
        with self.assertRaises(ValueError):
            project(data)
        data['sql_sha256'] = sql_checksum(advice['original_sql'])
        self.assertEqual(project(data)['provenance']['sql_sha256'], data['sql_sha256'])
        advice['hinted_sql'] = advice['hinted_sql'].rstrip()
        with self.assertRaises(ValueError):
            project(data)

    def test_q3_rejects_wrong_scope_parallel_or_reordered_plan(self):
        for change in ('scope', 'serial', 'parallel', 'order', 'wrong_receipt', 'extra_document'):
            with self.subTest(change=change):
                data = fixture(False)
                arm = data['report']['rounds'][0]['fixed']
                root = arm['explain'][0]['Plan']
                if change == 'scope':
                    data['advice']['physical']['scope'] = 'full'
                elif change == 'serial':
                    data['advice']['hints'].pop()
                elif change == 'parallel':
                    root['Parallel Aware'] = True
                elif change == 'order':
                    join = root['Plans'][0]['Plans'][0]['Plans'][0]
                    join['Plans'].reverse()
                    for child, side in zip(join['Plans'], ('Outer', 'Inner')):
                        child['Parent Relationship'] = side
                elif change == 'wrong_receipt':
                    data['report']['parity'] = 'result_check'
                else:
                    arm['explain'].append({'Execution Time': 1})
                with self.assertRaises(ValueError):
                    project(data)

    def test_duplicate_identity_rejected(self):
        raw = b'{"pack_id":"job-imdb","pack_id":"tpch-sf1"}'
        with self.assertRaises(ValueError):
            export(raw, hashlib.sha256(raw).hexdigest())
