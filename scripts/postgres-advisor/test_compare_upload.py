import json
import os
from contextlib import ExitStack, contextmanager, redirect_stderr
from dataclasses import replace
from hashlib import sha256
from io import StringIO
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from benchmark_inputs import digest
from compare_upload import main
from comparison_inputs import BASELINE, PG_TOOLS, QUERIES, ROLES
from pg19 import fixture
from web_check import SERIAL_HINT, advisor
from workload_capture import DEMOS, DIAGNOSTIC, TPCH_COUNTS, cases, dataset, workload
from workload_pack import coverage


class ComparisonTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.config = self.root / 'optd'
        self.config.mkdir(mode=0o700)
        self.config_path = self.config / 'upload-comparison.json'
        self.roots = {name: self.root / name for name in ('pack', 'data', 'advisor_source', 'pg_prefix', 'pg_source')}
        for name, path in self.roots.items():
            path.mkdir(mode=0o700)
        self.pack, self.source = (self.roots[k] for k in ('pack', 'data'))
        (self.pack / 'sql').mkdir()
        prefix = self.roots['pg_prefix']
        (prefix / 'bin').mkdir()
        (prefix / fixture.SOURCE_RECORD).write_text(json.dumps(str(self.roots['pg_source'])))
        tools = self.root / 'tools'
        tools.mkdir(mode=0o700)
        self.roles = {}
        for role in sorted(ROLES):
            path = (prefix / 'bin' if role in PG_TOOLS else tools) / role
            path.write_text(role)
            path.chmod(0o700)
            self.roles[role] = {'path': str(path), 'sha256': digest(path)}
        self.roles_path = {name: Path(item['path']) for name, item in self.roles.items()}
        self.calls = []
        self.changes = {}
        old_umask = os.umask(0o077)
        self.addCleanup(os.umask, old_umask)
        self.patches = ExitStack()
        self.addCleanup(self.patches.close)
        self.patches.enter_context(patch.dict(os.environ, XDG_CONFIG_HOME=str(self.root)))
        self.patches.enter_context(patch('compare_upload.fixture.local_only'))
        self.patches.enter_context(patch('compare_upload.fixture.run', self.command))
        self.patches.enter_context(patch('compare_upload.fixture.cluster', self.cluster))
        self.patches.enter_context(patch('compare_upload.advisor', self.advisor))
        self.patches.enter_context(patch('benchmark_inputs.subprocess.run', self.duckdb))
        self.make_pack('tpch-sf1', 'q3')

    def make_pack(self, pack_id, query):
        identity, case = dataset(pack_id)
        self.pack_id, self.query = pack_id, query
        self.bindings = QUERIES[case.suite][query][1]
        if pack_id == 'tpch-sf1':
            parquet = self.source / 'parquet'
            (self.source / 'generator.version').write_text('synthetic generator\n')
            extension = self.source / 'tpch.duckdb_extension'
            extension.write_bytes(b'synthetic extension')
            generator = {'duckdb_version': 'synthetic generator', 'recipe': 'duckdb-tpch-dbgen-sf1',
                         'extension_sha256': digest(extension)}
            identity['revision'] = 'duckdb-dbgen:' + digest(extension)
            self.counts = dict(zip(sorted(case.keys), TPCH_COUNTS['1']))
        else:
            parquet = self.source / case.suite / case.revision
            generator = None
            self.counts = (dict(zip(sorted(case.keys), TPCH_COUNTS['0.1'])) if case.suite == 'tpch'
                           else dict.fromkeys(case.keys, 10))
        parquet.mkdir(parents=True)
        self.parquet = parquet
        for table in case.keys:
            (parquet / f'{table}.parquet').write_text(table)
        hashes = {table: digest(parquet / f'{table}.parquet') for table in case.keys}
        if generator:
            (self.source / 'tables.sha256').write_text(''.join(f'{sha} {table}.parquet\n' for table, sha in hashes.items()))
        else:
            self.patches.enter_context(patch('workload_capture.cases', lambda: iter(
                replace(item, hashes=hashes) if item.suite == case.suite else item for item in cases())))
        relations, pks = [], {}
        for table, keys in case.keys.items():
            columns, name = keys.split(', '), table + '_pkey'
            pks[table] = {'name': name, 'columns': columns}
            relations.append({'name': table, 'schema': 'public', 'kind': 'r', 'rows': self.counts[table],
                              'columns': [{'name': key, 'formatted_type': 'bigint', 'not_null': True,
                                           'collation': None, 'null_frac': 0} for key in columns],
                              'constraints': [{'kind': 'p', 'name': name, 'columns': columns}],
                              'indexes': [{'name': name, 'method': 'btree', 'valid': True, 'unique': True,
                                           'ready': True, 'live': True, 'immediate': True, 'predicate': None,
                                           'expressions': None, 'includes': [],
                                           'keys': [{'column': key} for key in columns]}]})
        self.bundle = {'format_version': 2, 'source': {'postgres_version': 190000, 'schema': 'public',
                                                      'encoding': 'UTF8', 'collate': 'C', 'ctype': 'C'},
                       'settings': {'random_page_cost': 4}, 'relations': relations}
        self.catalog = (json.dumps(self.bundle) + '\n').encode()
        (self.pack / 'catalog.json').write_bytes(self.catalog)
        records, native, demos = [], {}, {}
        for name, (sql, slt_sha) in workload(pack_id).items():
            sql_path = f'sql/{name}.sql'
            (self.pack / sql_path).write_bytes(sql.encode())
            sql_sha = digest(self.pack / sql_path)
            native[name] = {'status': 'ok', 'sql_sha256': sql_sha}
            if name in DEMOS:
                demos[name] = {'status': 'matched-duckdb', 'sql_sha256': sql_sha}
            fallback = name in ('q3', 'q14')
            records.append({'id': name, 'sql': {'path': sql_path, 'sha256': sql_sha},
                            'variant': 'tpch-demo' if name in DEMOS else 'datafusion-results-slt',
                            'source_sha256': slt_sha, 'diagnostic': name == DIAGNOSTIC[case.suite] or name in DEMOS,
                            'status': 'logical_only' if fallback else 'full_physical',
                            'reason': 'unsupported' if fallback else None, 'relations': 3})
        self.sql = workload(pack_id)[query][0]
        self.manifest = {'manifest_version': 1, 'sql_variant': 'datafusion-results-slt', 'pack_id': pack_id,
                         'dataset': identity, 'generator': generator, 'repo_commit': BASELINE,
                         'advisor_sha256': self.roles['advisor']['sha256'], 'cleanup_verified': True,
                         'worker_timeout_seconds': 8, 'max_relations': 8, 'native_explain': native,
                         'pg19': {'revision': fixture.REVISION, 'version_num': 190000,
                                  'binary_sha256': {role: self.roles[role]['sha256'] for role in PG_TOOLS}},
                         'inputs': {t: {'rows': n, 'sha256': hashes[t]} for t, n in self.counts.items()},
                         'catalog': {'path': 'catalog.json', 'sha256': digest(self.pack / 'catalog.json'),
                                     'format_version': 2}, 'pk_indexes': pks, 'cases': records,
                         'coverage': coverage(records), 'demo_results': demos,
                         'diagnostic_result': {'query': DIAGNOSTIC[case.suite], 'rows': 1 if case.suite == 'job' else 10,
                                               'verified_against': 'duckdb-sf1' if generator else 'pinned-slt',
                                               'sql_sha256': native[DIAGNOSTIC[case.suite]]['sql_sha256']}}
        self.write_approval()

    def write_approval(self):
        path = self.pack / 'manifest.json'
        path.write_text(json.dumps(self.manifest))
        self.approval = {'pack_id': self.pack_id, 'manifest_sha256': digest(path), 'roles': self.roles,
                         'roots': {key: str(path) for key, path in self.roots.items()}}
        self.config_path.write_text(json.dumps(self.approval))
        self.config_path.chmod(0o600)

    def invoke(self, name='output', *flags):
        output = self.root / name
        result = main(['--pack', self.pack_id, '--case', self.query, '--output', str(output), *flags])
        self.assertEqual(result, 0)
        return output

    def rejects(self, expected, name, *flags, status=1):
        with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit) as result:
            self.invoke(name, *flags)
        self.assertEqual(result.exception.code, status)
        self.assertIn(expected, stderr.getvalue())
        return self.root / name

    def command(self, *args, **options):
        if args[0] == 'git':
            self.assertLessEqual(options['timeout'], 10)
            if args[4] == 'status':
                return ''
            return (BASELINE + '\n' if args[3] == self.roots['advisor_source'] else (fixture.REVISION + '\n') * 2)
        self.assertEqual(args[0], self.roles_path['curl'])
        self.assertIn('--disable', args)
        self.assertEqual(args[args.index('--noproxy') + 1], '*')
        self.assertEqual(args[-1], 'http://127.0.0.1:31415/api/optimize/upload')
        self.assertEqual(options['timeout'], 30)
        self.assertEqual(args[args.index('--max-time') + 1], '25')
        request = Path(args[args.index('--data-binary') + 1][1:]).read_bytes()
        body = json.loads(request)
        self.assertEqual(body['catalog'], self.bundle)
        self.assertIn(self.catalog, request)
        response = Path(args[args.index('--output') + 1])
        if body['sql'].startswith('/*+'):
            self.calls.append('negative HTTP')
            self.assertEqual(body['sql'], '/*+ SeqScan(x) */\n' + self.sql)
            response.write_text(json.dumps({'code': 'existing_hints', 'history': {'enabled': False}}))
            return self.changes.get('negative_status', '422')
        self.calls.append('upload HTTP')
        self.assertEqual(body['sql'], self.sql)
        _, self.hints = self.plan()
        self.hinted = '/*+ ' + ' '.join(self.hints) + ' */\n' + self.sql
        full = self.query == '1a'
        physical = {'status': 'selected', 'plan': {'kind': 'join'}} if full else {
            'status': 'unsupported', 'reason': 'no physical plan'}
        reply = {'original_sql': self.sql, 'catalog_version': 'upload-' + sha256(self.catalog.strip()).hexdigest(),
                 'hinted_sql': self.hinted, 'physical': physical, 'hints': self.hints, 'history': {'enabled': False}}
        if 'scope' in self.changes:
            physical['scope'] = self.changes['scope']
        reply.update(self.changes.get('reply', {}))
        if self.changes.get('http_interrupt'):
            response.write_text('partial')
            signal.raise_signal(signal.SIGTERM)
        response.write_text(json.dumps(reply))
        return '200'

    def duckdb(self, args, *, check, timeout):
        self.assertEqual(args[0], self.roles_path['duckdb'])
        self.assertTrue(check)
        self.assertEqual(timeout, 600)
        sql = args[-1]
        path = next(path for path in self.parquet.glob('*.parquet') if str(path) in sql)
        csv = Path(sql.split(" TO '")[1].split("'", 1)[0])
        csv.write_text(path.stem)
        self.calls.append('stage')
        return subprocess.CompletedProcess(args, 0)

    @contextmanager
    def cluster(self, prefix, *, lifecycle, client_timeout, data_parent):
        self.assertEqual(prefix, self.roots['pg_prefix'])
        self.assertEqual(client_timeout, 60)
        self.assertTrue(data_parent.is_dir())
        self.calls.append('postgres start')
        try:
            yield self.psql
        finally:
            self.calls.append('postgres stop')
            if self.changes.get('cleanup_error'):
                raise RuntimeError('synthetic shutdown failure')
            lifecycle.shutdown_seconds = 1

    @contextmanager
    def advisor(self, path):
        self.assertEqual(path, self.roles_path['advisor'])
        self.assertIn('reload counts', self.calls)
        self.calls.append('advisor start')
        try:
            yield 'http://127.0.0.1:31415'
        finally:
            self.calls.append('advisor stop')

    def plan(self):
        order = list(self.bindings)
        full = self.query == '1a'
        scans, joins = [], []

        def scan(alias, index=None):
            table = self.bindings[alias]
            node = {'Node Type': 'Seq Scan', 'Schema': 'public', 'Relation Name': table,
                    'Alias': alias, 'Actual Loops': 1, 'Parallel Aware': False}
            if index:
                pk = table + '_pkey'
                scans.append(f'IndexScan("{alias}" "{pk}")')
                node.update({'Node Type': 'Index Scan', 'Index Name': pk, 'Scan Direction': 'Forward',
                             'Index Cond': f'({alias}.id = {index}.id)', 'Actual Loops': 4})
            else:
                scans.append(f'SeqScan("{alias}")')
            return node

        plan, tree = scan(order[0]), f'"{order[0]}"'
        for i, alias in enumerate(order[1:], 1):
            right = scan(alias, order[0] if full and i == 1 else None)
            tree = f'({tree} "{alias}")'
            plan['Parent Relationship'], right['Parent Relationship'] = 'Outer', 'Inner'
            plan = {'Node Type': 'Nested Loop' if full else 'Hash Join', 'Actual Loops': 1,
                    'Parallel Aware': False, 'Plans': [plan, right]}
            joins.append('NestLoop(' + ' '.join(f'"{a}"' for a in order[:i + 1]) + ')')
        leading = [f'Leading({tree})']
        return plan, leading + scans + joins + [SERIAL_HINT] if full else leading

    def psql(self, sql, *, stderr=None, raw=False, timeout=None):
        if not raw:
            if sql.startswith('COPY') or 'COPY ' in sql:
                self.assertIn('ALTER TABLE', sql)
            if sql.startswith('\\set export_schema'):
                return [json.dumps(dict(self.bundle, settings=self.changes.get('settings', self.bundle['settings'])))]
            if sql.startswith("SET statement_timeout='90s';"):
                self.calls.append('reload counts')
                self.assertEqual(timeout, 100)
                return [f'{table}|{count}' for table, count in self.counts.items()]
            return []
        self.assertIn("SET statement_timeout='45s';", sql)
        self.assertIn('BEGIN READ ONLY;', sql)
        enabled = 'enable_hint=on' in sql
        uses_library = sql.startswith('LOAD ')
        if uses_library:
            self.assertTrue(sql.startswith(f"LOAD '{self.roles_path['hint_library']}';"))
            self.assertIn('pg_hint_plan.debug_print=on;', sql)
        arm = 'upload' if enabled else 'disabled' if uses_library else 'native'
        query = self.hinted if uses_library else self.sql
        self.assertTrue(sql.endswith(query + '\nROLLBACK;\n'))
        if 'EXPLAIN (' in sql:
            self.calls.append(arm + ' plan')
            self.assertIn('ANALYZE, TIMING OFF, SUMMARY OFF', sql)
            plan, _ = self.plan()
            if arm == 'upload':
                change = self.changes.get('plan')
                if change:
                    change(plan)
            if arm == 'disabled' and self.changes.get('missing_disabled_select'):
                (Path(stderr.name).parent / 'disabled.results.stderr').unlink()
            if (enabled and not self.changes.get('empty_upload_explain')) or (
                    arm == 'disabled' and self.changes.get('disabled_applied')):
                stderr.write(('pg_hint_plan:\nused hint:\n' + '\n'.join(h.replace('"', '') for h in self.hints)
                              + '\nnot used hint:\nduplication hint:\nerror hint:\n').encode())
            elif arm == 'disabled' and self.changes.get('disabled_bad_notice'):
                stderr.write(b'pg_hint_plan:\nused hint:\nnot used hint:\nduplication hint:\nerror hint:\nSeqScan(x)\n')
            return [json.dumps([{'Plan': plan}]).encode()]
        self.calls.append(arm + ' results')
        self.assertIn(query.removesuffix(';') + '\n\\gdesc\n', sql)
        select_notice = self.changes.get(f'{arm}_select_notice')
        if select_notice == 'matching':
            stderr.write(('psql:<stdin>:19: NOTICE:  pg_hint_plan:\nused hint:\n'
                          + '\n'.join(h.replace('"', '') for h in self.hints)
                          + '\nnot used hint:\nduplication hint:\nerror hint:\n\n').encode())
        elif select_notice:
            stderr.write(select_notice)
        marker = re.search(r"SELECT '(columns_[0-9a-f]+)'", sql)[1].encode()
        null = re.search(r"\\pset null '(null_[0-9a-f]+)'", sql)[1].encode()
        rows = [null + b'\x1f1.00', null + b'\x1f1.0', b'\x1f2.000']
        column = b'amount\x1fnumeric'
        if arm == 'upload':
            rows = self.changes.get('rows', lambda values: values)(rows)
            column = self.changes.get('column', column)
        return [b'name\x1ftext', column, marker, *rows]

    def test_dry_checks_are_prelaunch_and_write_only_workload(self):
        output = self.invoke()
        self.assertEqual(self.calls, [])
        self.assertEqual(set(output.iterdir()), {output / 'workload.json'})
        self.assertEqual(output.stat().st_mode & 0o777, 0o700)
        self.assertEqual((output / 'workload.json').stat().st_mode & 0o777, 0o600)
        record = json.loads((output / 'workload.json').read_bytes())
        self.assertEqual(record['roles'], self.roles)
        self.assertEqual(record['sql_sha256'], sha256(self.sql.encode()).hexdigest())
        self.assertEqual(record['expected_scope'], 'leading_only')
        self.rejects('output must be new', 'output', '--execute')
        self.assertEqual(self.calls, [])

    def test_rejects_unsafe_paths_before_launch_even_with_identical_bytes(self):
        for name in ('pack', 'data', 'advisor_source', 'pg_prefix', 'pg_source', 'optd', 'tools'):
            with self.subTest(name=name):
                self.assertFalse(self.rejects('outside', name + '/out').exists())
        checkout = self.root / 'other-checkout'
        checkout.mkdir(mode=0o700)
        (checkout / '.git').write_text('gitdir: external\n')
        self.rejects('outside the checkout', 'other-checkout/out')
        alias = self.root / 'linked'
        alias.symlink_to(self.root, target_is_directory=True)
        self.rejects('canonical, nonsymlink directory', 'linked/out', '--execute')
        self.config_path.chmod(0o644)
        self.rejects('owner-only', 'public-approval', '--execute')
        self.config_path.chmod(0o600)
        for path in [self.pack / 'manifest.json', self.pack / 'sql' / 'q3.sql', self.pack / 'catalog.json',
                     self.source / 'generator.version', self.source / 'tables.sha256',
                     self.source / 'tpch.duckdb_extension', self.parquet / 'orders.parquet', self.roles_path['curl']]:
            with self.subTest(path=path.name):
                target = path.with_suffix('.target')
                path.rename(target)
                path.symlink_to(target)
                self.assertFalse(self.rejects('file', 'symlink-out').exists())
                path.unlink()
                target.rename(path)
        self.assertEqual(self.calls, [])

    def test_rejects_stale_and_swapped_artifacts(self):
        for name, path, error in [
            ('manifest', self.pack / 'manifest.json', 'independent approval'),
            ('sql', self.pack / 'sql/q3.sql', 'checksum mismatch'),
            ('generator', self.source / 'generator.version', 'reload inputs differ'),
            ('input', self.parquet / 'orders.parquet', 'SF1 input checksum mismatch'),
            ('library', self.roles_path['hint_library'], 'role hint_library'),
            ('duckdb', self.roles_path['duckdb'], 'role duckdb'),
        ]:
            with self.subTest(name=name):
                original = path.read_bytes()
                path.write_bytes(original + b'change')
                self.assertFalse(self.rejects(error, 'bad-' + name).exists())
                path.write_bytes(original)
        left, right = (self.roles_path[r] for r in ('advisor', 'duckdb'))
        first, second = left.read_bytes(), right.read_bytes()
        left.write_bytes(second)
        right.write_bytes(first)
        self.rejects('wrong digest', 'swapped')
        left.write_bytes(first)
        right.write_bytes(second)
        self.roles['advisor'], self.roles['duckdb'] = self.roles['duckdb'], self.roles['advisor']
        self.config_path.write_text(json.dumps(self.approval))
        self.rejects('does not match the baseline advisor', 'swapped-role-pins')
        self.assertEqual(self.calls, [])

    def test_rejects_timing_and_other_modes_at_the_cli(self):
        for option in ('--trials', '--partial-timing', '--quiet-window', '--candidate-advisor', '--history-db'):
            with self.subTest(option=option):
                self.rejects('unrecognized arguments', 'unused', option, status=2)
        self.assertEqual(self.calls, [])

    def test_repeated_pack_or_case_does_not_reach_runner(self):
        for selector in (('--case', 'q14'), ('--case=q3',), ('--pack', 'tpch-sf0.1'), ('--pack=tpch-sf1',)):
            with self.subTest(selector=selector), patch('compare_upload.run', return_value=0) as run:
                output = self.rejects('exactly once', 'repeated', '--execute', *selector, status=2)
                run.assert_not_called()
                self.assertFalse(output.exists())

    def test_disabled_select_notice_rejects_the_case(self):
        self.make_pack('tpch-sf0.1', 'q3')
        for pack, query in (('tpch-sf0.1', 'q3'), ('job-imdb', '1a')):
            with self.subTest(pack=pack):
                if pack == 'job-imdb':
                    self.make_pack(pack, query)
                self.changes = {'disabled_select_notice': 'matching'}
                name = f'disabled-select-{query}'
                with redirect_stderr(StringIO()) as stderr:
                    try:
                        self.invoke(name, '--execute')
                    except SystemExit as error:
                        self.assertEqual(error.code, 1)
                    else:
                        receipt = json.loads((self.root / name / 'evidence.json').read_bytes())
                        self.fail(f'{pack}/{query} accepted SELECT hint use: status={receipt["status"]}, '
                                  f'hints_used={receipt["disabled_control"]["hints_used"]}')
                self.assertIn('disabled control applied hints', stderr.getvalue())
                output = self.root / name
                self.assertIn('used hint:', (output / 'disabled.results.stderr').read_text())
                self.assertEqual((output / 'disabled.plan.stderr').read_bytes(), b'')
                self.assertEqual(json.loads((output / 'evidence.json').read_bytes())['status'], 'failed')

    def test_canonical_fallback_and_full_replay(self):
        for pack, query, scope in (('tpch-sf1', 'q3', 'leading_only'), ('job-imdb', '1a', 'full')):
            with self.subTest(pack=pack):
                if query == '1a':
                    self.make_pack(pack, query)
                    self.changes['rows'] = lambda rows: rows[::-1]
                    self.changes['upload_select_notice'] = 'matching'
                self.calls.clear()
                out = self.invoke(query, '--execute')
                evidence = json.loads((out / 'evidence.json').read_bytes())
                self.assertEqual(evidence['status'], 'ok')
                self.assertEqual(evidence['physical_scope'], scope)
                self.assertEqual(evidence['results']['rows'], 3)
                self.assertEqual(evidence['results']['ordered'], query == 'q3')
                self.assertFalse(evidence['disabled_control']['hints_used'])
                for arm, key in [('upload', 'upload'), ('disabled', 'disabled_control')]:
                    self.assertEqual(evidence[key]['diagnostics_sha256'], {
                        f'{arm}.{phase}.stderr': digest(out / f'{arm}.{phase}.stderr')
                        for phase in ('results', 'plan')
                    })
                self.assertEqual((out / 'catalog.json').read_bytes(), self.catalog)
                self.assertEqual((out / 'original.sql').read_bytes(), self.sql.encode())
                self.assertLess(self.calls.index('reload counts'), self.calls.index('negative HTTP'))
                self.assertEqual(self.calls[-2:], ['advisor stop', 'postgres stop'])
                self.assertTrue(evidence['postgres_stopped_and_scratch_removed'] and evidence['advisor_stopped'])

    def test_rejects_missing_or_contradictory_hint_diagnostics(self):
        incomplete = b'psql:<stdin>:19: NOTICE:  pg_hint_plan:\nused hint:\n'
        conflicting = incomplete + b'Leading((orders customer))\nnot used hint:\nduplication hint:\nerror hint:\n\n'
        for i, (changes, reason) in enumerate([
            ({'disabled_select_notice': incomplete}, 'ambiguous hint diagnostics'),
            ({'missing_disabled_select': True}, 'disabled.results.stderr'),
            ({'upload_select_notice': incomplete}, 'ambiguous hint diagnostics'),
            ({'upload_select_notice': conflicting}, 'upload SELECT did not report the exact applied hints'),
            ({'empty_upload_explain': True}, 'upload EXPLAIN did not report the exact applied hints'),
        ]):
            with self.subTest(reason=reason, changes=changes):
                self.changes = changes
                output = self.rejects(reason, f'bad-diagnostics-{i}', '--execute')
                evidence = json.loads((output / 'evidence.json').read_bytes())
                self.assertEqual(evidence['status'], 'failed')
                self.assertNotIn('disabled_control', evidence)
                self.assertEqual(self.calls[-2:], ['advisor stop', 'postgres stop'])

    def test_mock_replay_rejects_wrong_scope_sql_results_and_control(self):
        for i, (changes, message) in enumerate([
            ({'settings': {}}, 'reload changed'),
            ({'scope': 'join_subtree'}, 'Leading-only fallback'),
            ({'reply': {'original_sql': 'SELECT 1;'}}, 'changed the SQL'),
            ({'reply': {'hinted_sql': self.sql + ' SELECT 1;'}}, 'exact allowed hint comment'),
            ({'negative_status': '200'}, 'did not reject'),
            ({'disabled_applied': True}, 'disabled control applied'),
            ({'disabled_bad_notice': True}, 'erroneous hints'),
            ({'rows': lambda rows: rows[::-1]}, 'typed results differ'),
            ({'rows': lambda rows: rows[1:]}, 'typed results differ'),
            ({'rows': lambda rows: [b'\x1f1.00', *rows[1:]]}, 'typed results differ'),
            ({'column': b'amount\x1ftext'}, 'typed results differ'),
        ]):
            with self.subTest(message=message, i=i):
                self.calls.clear()
                self.changes = changes
                out = self.rejects(message, f'failed-{i}', '--execute')
                self.assertEqual(self.calls[-1], 'postgres stop')
                evidence = json.loads((out / 'evidence.json').read_bytes())
                self.assertEqual(evidence['status'], 'failed')
                self.assertTrue(evidence['postgres_stopped_and_scratch_removed'])
                if 'advisor start' in self.calls:
                    self.assertTrue(evidence['advisor_stopped'])
                else:
                    self.assertNotIn('negative HTTP', self.calls)

    def test_mock_replay_rejects_wrong_edges_pk_probes_loops_workers_and_serial(self):
        self.make_pack('job-imdb', '1a')

        def probe(plan):
            for _ in range(3):
                plan = plan['Plans'][0]
            return plan['Plans'][1]

        for i, (change, message) in enumerate([
            (lambda p: p['Plans'].reverse(), 'directed hints'),
            (lambda p: p['Plans'][1].update({'Parent Relationship': 'Outer'}), 'outer/inner'),
            (lambda p: probe(p).update({'Scan Direction': 'Backward'}), 'forward PK'),
            (lambda p: probe(p).update({'Index Cond': '(it.id = 1)'}), 'outer alias'),
            (lambda p: probe(p).update({'Actual Loops': 0}), 'did not execute'),
            (lambda p: probe(p).pop('Actual Loops'), 'did not execute'),
            (lambda p: p.update({'Workers Planned': 2, 'Workers Launched': 1}), 'worker shortfall'),
            (lambda p: p.update({'Workers Planned': 1, 'Workers Launched': 1}), 'ran parallel'),
        ]):
            with self.subTest(message=message):
                self.changes = {'plan': change}
                self.rejects(message, f'bad-plan-{i}', '--execute')
                self.assertEqual(self.calls[-2:], ['advisor stop', 'postgres stop'])

    def test_sigterm_unwinds_and_does_not_publish_partial_http_artifact(self):
        self.changes = {'http_interrupt': True}
        self.rejects('', 'interrupted', '--execute', status=143)
        output = self.root / 'interrupted'
        evidence = json.loads((output / 'evidence.json').read_bytes())
        self.assertEqual(evidence['status'], 'interrupted')
        self.assertTrue(evidence['advisor_stopped'] and evidence['postgres_stopped_and_scratch_removed'])
        self.assertFalse((output / 'upload-response.json').exists())
        self.assertEqual(self.calls[-2:], ['advisor stop', 'postgres stop'])

    def test_cleanup_error_prevents_a_pass(self):
        self.changes = {'cleanup_error': True}
        out = self.rejects('shutdown failure', 'cleanup', '--execute')
        evidence = json.loads((out / 'evidence.json').read_bytes())
        self.assertEqual(evidence['status'], 'failed')
        self.assertTrue(evidence['advisor_stopped'])
        self.assertFalse(evidence['postgres_stopped_and_scratch_removed'])


class AdvisorCleanupTest(unittest.TestCase):
    def test_unresponsive_advisor_is_killed_and_reaped_without_a_pass(self):
        process = MagicMock()
        process.__enter__.return_value = process
        process.poll.return_value = None
        process.wait.side_effect = [subprocess.TimeoutExpired('advisor', 35), -signal.SIGKILL]
        with patch('web_check.subprocess.Popen', return_value=process), \
                patch('web_check.select.select', return_value=([process.stderr], [], [])), \
                patch('web_check.os.read', return_value=b'planning-only advisor listening on http://127.0.0.1:1\n'):
            with self.assertRaisesRegex(RuntimeError, 'did not complete shutdown'):
                with advisor(Path('advisor')) as address:
                    self.assertEqual(address, 'http://127.0.0.1:1')
        process.kill.assert_called_once()
        self.assertEqual([call.kwargs['timeout'] for call in process.wait.call_args_list], [35, 5])


if __name__ == '__main__':
    unittest.main()
