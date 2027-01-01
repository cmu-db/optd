import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from benchmark_inputs import digest
from pg19 import fixture
from workload_capture import DEMOS, PACKS, TPCH_COUNTS, dataset, workload
from workload_pack import advise, assemble, check

HERE = Path(__file__).resolve().parent


class PackTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        (self.root / 'sql').mkdir()
        identity, case = dataset('tpch-sf0.1')
        inputs = dict(zip(sorted(case.keys), TPCH_COUNTS['0.1']))
        self.bundle = {'format_version': 2, 'source': {'postgres_version': 190000, 'schema': 'public'},
                       'relations': []}
        indexes = {}
        for table, key in case.keys.items():
            columns = key.split(', ')
            name = table + '_pkey'
            indexes[table] = {'name': name, 'columns': columns}
            self.bundle['relations'].append({
                'name': table, 'schema': 'public', 'kind': 'r', 'rows': inputs[table],
                'columns': [{'null_frac': 0}],
                'constraints': [{'kind': 'p', 'name': name, 'columns': columns}],
                'indexes': [{'name': name, 'method': 'btree', 'valid': True, 'unique': True,
                             'ready': True, 'live': True, 'immediate': True, 'predicate': None,
                             'expressions': None, 'includes': [],
                             'keys': [{'column': column} for column in columns]}],
            })
        self.manifest = {
            'manifest_version': 1, 'pack_id': 'tpch-sf0.1', 'dataset': identity, 'generator': None,
            'catalog': {'path': 'catalog.json', 'format_version': 2}, 'pk_indexes': indexes,
            'pg19': {'revision': fixture.REVISION, 'version_num': 190000,
                     'binary_sha256': dict.fromkeys(['postgres', 'initdb', 'pg_isready', 'psql'], 'a' * 64)},
            'repo_commit': 'b' * 40, 'advisor_sha256': 'a' * 64, 'max_relations': 8,
            'worker_timeout_seconds': 8, 'sql_variant': 'datafusion-results-slt',
            'cleanup_verified': True, 'diagnostic_result': {'query': 'q3', 'rows': 10,
                                                            'verified_against': 'pinned-slt'},
            'coverage': {'canonical': {'full_physical': 21, 'logical_only': 1},
                         'variants': {'full_physical': 1},
                         'diagnostics': {'logical_only': 1, 'full_physical': 1}},
            'inputs': {table: {'sha256': case.hashes[table], 'rows': count} for table, count in inputs.items()},
            'cases': [], 'native_explain': {}, 'demo_results': {},
        }
        for query, (sql, source_hash) in workload('tpch-sf0.1').items():
            path = self.root / f'sql/{query}.sql'
            path.write_bytes(sql.encode())
            sql_sha = digest(path)
            self.manifest['native_explain'][query] = {'status': 'ok', 'sql_sha256': sql_sha}
            control = query == 'q3'
            if control:
                self.manifest['diagnostic_result']['sql_sha256'] = sql_sha
            if query in DEMOS:
                self.manifest['demo_results'][query] = {'status': 'matched-duckdb', 'sql_sha256': sql_sha}
            self.manifest['cases'].append({
                'id': query, 'diagnostic': control or query in DEMOS, 'source_sha256': source_hash,
                'variant': 'tpch-demo' if query in DEMOS else 'datafusion-results-slt',
                'sql': {'path': f'sql/{query}.sql', 'sha256': sql_sha}, 'relations': 2,
                'status': 'logical_only' if control else 'full_physical',
                'reason': 'unsupported sort' if control else None,
            })
        self.write_catalog()

    def write_catalog(self):
        path = self.root / 'catalog.json'
        path.write_text(json.dumps(self.bundle))
        self.manifest['catalog']['sha256'] = digest(path)

    def run_check(self, manifest):
        (self.root / 'manifest.json').write_text(json.dumps(manifest))
        return subprocess.run([sys.executable, '-B', HERE / 'workload_pack.py', 'check', self.root],
                              capture_output=True, text=True, timeout=10)

    def test_inventory_covers_both_suites_and_preserves_sql(self):
        self.assertEqual([len(workload(name).keys() - set(DEMOS)) for name in PACKS], [113, 22, 22])
        self.assertTrue(set(DEMOS).isdisjoint(workload('job-imdb')))
        self.assertTrue(set(DEMOS) <= workload('tpch-sf0.1').keys())
        self.assertEqual(workload('tpch-sf0.1'), workload('tpch-sf1'))
        self.assertIn('mc.note  not like', workload('job-imdb')['1a'][0])
        result = self.run_check(self.manifest)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('"canonical": {"full_physical": 21, "logical_only": 1}', result.stdout)
        self.assertIn('"variants": {"full_physical": 1}', result.stdout)
        self.assertIn('"diagnostics": {"full_physical": 1, "logical_only": 1}', result.stdout)

    def test_fails_closed_on_mismatched_manifest(self):
        for key, bad, message in [
            ('pack_id', 'tpch-sf1', 'SF1'),
            ('dataset', dict(self.manifest['dataset'], scale_factor='1'), 'dataset suite, scale or revision'),
            ('cases', self.manifest['cases'][:-1], 'incomplete or duplicate'),
            ('pk_indexes', {}, 'PK inventory'),
            ('cleanup_verified', False, 'cleanup not verified'),
            ('coverage', {}, 'incorrect split coverage counts'),
        ]:
            with self.subTest(key=key):
                candidate = dict(self.manifest, **{key: bad})
                result = self.run_check(candidate)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
        candidate = copy.deepcopy(self.manifest)
        candidate['inputs']['orders']['rows'] *= 10
        with self.assertRaisesRegex(ValueError, 'input row count does not match scale'):
            check(self.root, candidate)
        candidate = copy.deepcopy(self.manifest)
        candidate['cases'][0]['relations'] = 9
        with self.assertRaisesRegex(ValueError, 'incorrect coverage record'):
            check(self.root, candidate)

    def test_refuses_rehashed_wrong_sql_or_catalog(self):
        self.bundle['relations'][0]['rows'] *= 10
        self.write_catalog()
        with self.assertRaisesRegex(ValueError, 'catalog row estimate does not match input scale'):
            check(self.root, self.manifest)
        self.bundle['relations'][0]['rows'] //= 10
        self.bundle['relations'][0]['indexes'].append({'name': 'secondary'})
        self.write_catalog()
        with self.assertRaises(ValueError):
            check(self.root, self.manifest)
        self.bundle['relations'][0]['indexes'].pop()
        self.write_catalog()
        entry = self.manifest['cases'][0]['sql']
        path = self.root / entry['path']
        path.write_text('SELECT 1;')
        with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
            check(self.root, self.manifest)
        entry['sha256'] = digest(path)
        with self.assertRaisesRegex(ValueError, 'not the pinned variant'):
            check(self.root, self.manifest)

    def test_assemble_refuses_sql_changed_since_capture(self):
        originals = workload('tpch-sf0.1')
        for query in ('q3', 'demo-promo-join-count'):
            with self.subTest(query=query), tempfile.TemporaryDirectory() as scratch:
                root = Path(scratch)
                (root / 'catalog.json').write_bytes((self.root / 'catalog.json').read_bytes())
                (root / 'capture.json').write_text(json.dumps(self.manifest))
                changed = dict(originals, **{query: ('SELECT 1;', '4' * 64)})
                with patch('workload_pack.workload', return_value=changed), \
                     patch('workload_pack.advise', return_value=('full_physical', None, 1)) as advisor:
                    with self.assertRaisesRegex(ValueError, f'capture SQL checksum mismatch: {query}'):
                        assemble(root, Path(sys.executable), 'b' * 40)
                advisor.assert_not_called()
                self.assertFalse((root / 'manifest.json').exists())

    def test_rejects_missing_or_detached_capture_hashes(self):
        for record, query, message in [
            ('native_explain', 'q3', 'capture SQL checksum mismatch'),
            ('diagnostic_result', None, 'mismatched diagnostic result evidence'),
            ('demo_results', 'demo-promo-join-count', 'mismatched demo result evidence'),
        ]:
            for bad in (None, 'f' * 64):
                with self.subTest(record=record, bad=bad):
                    manifest = copy.deepcopy(self.manifest)
                    evidence = manifest[record] if query is None else manifest[record][query]
                    if bad is None:
                        del evidence['sql_sha256']
                    else:
                        evidence['sql_sha256'] = bad
                    with self.assertRaisesRegex(ValueError, message):
                        check(self.root, manifest)

    def test_worker_uses_exact_upload_bytes_and_separates_decisions(self):
        worker = self.root / 'fake-worker'
        worker.write_text(f'''#!{sys.executable}
import hashlib, json, sys
assert sys.argv[1:] == ['--upload-worker']
raw = sys.stdin.buffer.read()
assert raw.endswith(b'"catalog":{{ "a": 1 }}}}')
sql = json.loads(raw)['sql']
if sql == 'fail limit':
    print(json.dumps({{'code': 'relation_limit', 'message': 'at most eight'}}))
else:
    version = hashlib.sha256(b'{{ "a": 1 }}').hexdigest()
    response = dict(catalog_version='upload-'+version, original_sql=sql, join_tree={{'kind': 'scan'}})
    if sql == 'full':
        response.update(physical={{'status': 'selected'}}, hints=['SeqScan(t)'])
    else:
        response.update(physical={{'status': 'unsupported', 'reason': 'sort'}}, hints=[])
    print(json.dumps(response))
''')
        worker.chmod(0o700)
        snapshot = self.root / 'sample.json'
        snapshot.write_bytes(b'{ "a": 1 }')
        raw, version = snapshot.read_bytes(), digest(snapshot)
        self.assertEqual(advise(worker, 'full', raw, version), ('full_physical', None, 1))
        self.assertEqual(advise(worker, 'fallback', raw, version), ('logical_only', 'sort', 1))
        self.assertEqual(advise(worker, 'fail limit', raw, version),
                         ('relation_limit', 'relation_limit: at most eight', None))
        with self.assertRaisesRegex(ValueError, 'did not match the request'):
            advise(worker, 'full', raw, 'a' * 64)

    def test_worker_scope_distinguishes_join_subtree_from_full_query(self):
        sql = workload('tpch-sf0.1')['q3'][0]
        catalog_hash = 'a' * 64
        scan = {'kind': 'scan'}
        response = {
            'catalog_version': 'upload-' + catalog_hash, 'original_sql': sql,
            'join_tree': {'kind': 'join', 'outer': scan,
                          'inner': {'kind': 'join', 'outer': scan, 'inner': scan}},
            'hints': ['Leading((lineitem (customer orders)))', 'SeqScan(lineitem)',
                      'SeqScan(customer)', 'SeqScan(orders)', 'NestLoop(customer orders)',
                      'HashJoin(lineitem customer orders)'],
        }

        def classify(*, baseline=False, **physical):
            output = json.dumps(dict(response, physical=dict(status='selected', **physical))).encode()
            with patch('workload_pack.subprocess.run', return_value=subprocess.CompletedProcess([], 0, output)):
                return advise(Path(sys.executable), sql, b'{}', catalog_hash, baseline=baseline)

        self.assertEqual(classify(), ('full_physical', None, 3))
        self.assertEqual(classify(scope='full'), ('full_physical', None, 3))
        reason = 'fixed-tree search at @42'
        self.assertEqual(classify(scope='join_subtree', root_unsupported_reason=reason),
                         ('partial_physical', reason, 3))
        for physical in ({'scope': 'future_scope'}, {'scope': None}, {'scope': 'join_subtree'}):
            with self.subTest(physical=physical), self.assertRaises(ValueError):
                classify(**physical)
        with self.assertRaisesRegex(ValueError, 'missing baseline serial hint'):
            classify(baseline=True)
        with patch.dict(response, hints=response['hints'] + ['Set(max_parallel_workers_per_gather 0)']):
            self.assertEqual(classify(baseline=True), ('full_physical', None, 3))
        for hint in ['Set(max_parallel_workers_per_gather 0)', 'Set(max_parallel_workers_per_gather 4)',
                     'Parallel(orders 4 hard)']:
            with self.subTest(hint=hint), self.assertRaisesRegex(ValueError, 'extra physical hints'):
                with patch.dict(response, hints=response['hints'] + [hint]):
                    classify(scope='full')

    def test_checker_counts_partial_without_promoting_it(self):
        manifest = copy.deepcopy(self.manifest)
        q3 = next(case for case in manifest['cases'] if case['id'] == 'q3')
        q3.update(status='partial_physical', reason='fixed-tree search at @42', relations=3)
        for key in ('canonical', 'diagnostics'):
            manifest['coverage'][key]['partial_physical'] = manifest['coverage'][key].pop('logical_only')
        self.assertEqual(check(self.root, manifest)['coverage']['canonical'],
                         {'full_physical': 21, 'partial_physical': 1})
        manifest['native_explain']['q3']['status'] = 'explain_error'
        with self.assertRaisesRegex(ValueError, 'incorrect coverage record: q3'):
            check(self.root, manifest)

    def test_worker_timeout_is_inventory_not_success(self):
        worker = self.root / 'slow-worker'
        worker.write_text(f'#!{sys.executable}\nimport time\ntime.sleep(10)\n')
        worker.chmod(0o700)
        self.assertEqual(advise(worker, 'SELECT 1;', b'{}', 'a' * 64, timeout=0.1),
                         ('timeout', 'worker_deadline', None))


if __name__ == '__main__':
    unittest.main()
