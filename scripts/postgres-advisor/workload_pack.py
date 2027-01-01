"""Inventory advisor coverage and verify private PG19 workload packs offline."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess

from benchmark_inputs import check_export, digest
from pg19 import fixture
from workload_capture import (
    DEMOS, DEMO_VARIANT, DIAGNOSTIC, PACKS, TPCH_COUNTS, VARIANT, dataset, source_inputs,
    source_row_counts, sql_checksum, workload,
)

BASELINE = '81ba0a8234508eca9ed9895c0f251e927f2e5fbc'
SERIAL_HINT = 'Set(max_parallel_workers_per_gather 0)'
MAX_RELATIONS = 8
WORKER_TIMEOUT = 8  # Match the HTTP advisor's worker deadline.
PHYSICAL_STATUSES = ('full_physical', 'partial_physical')
STATUSES = (*PHYSICAL_STATUSES, 'logical_only', 'relation_limit', 'rejected', 'timeout', 'native_error')
NATIVE_STATUSES = ('ok', 'explain_error', 'explain_timeout')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def is_sha(value, digits=64):
    return isinstance(value, str) and re.fullmatch(f'[0-9a-f]{{{digits}}}', value) is not None


def pack_file(root, record, expected):
    path = root / expected
    require(record['path'] == expected and path.is_file() and path.resolve() == path,
            f'expected regular pack file {expected}')
    require(digest(path) == record['sha256'], f'checksum mismatch: {expected}')
    return path


def check_sql_evidence(manifest, sqls, suite, scale):
    native = manifest['native_explain']
    require(native.keys() == sqls.keys(), 'incomplete native EXPLAIN evidence')
    hashes = {query: sql_checksum(sql) for query, (sql, _) in sqls.items()}
    for query, outcome in native.items():
        require(isinstance(outcome, dict) and outcome.get('sql_sha256') == hashes[query],
                f'capture SQL checksum mismatch: {query}')
        require(outcome.get('status') in NATIVE_STATUSES, f'wrong native EXPLAIN status: {query}')
    diagnostic = DIAGNOSTIC[suite]
    require(manifest['diagnostic_result'] == {
        'query': diagnostic, 'rows': 1 if suite == 'job' else 10,
        'verified_against': 'duckdb-sf1' if scale == '1' else 'pinned-slt',
        'sql_sha256': hashes[diagnostic],
    }, 'missing or mismatched diagnostic result evidence')
    expected_demos = {query: {'status': 'matched-duckdb', 'sql_sha256': hashes[query]}
                      for query in DEMOS if query in sqls}
    require(manifest['demo_results'] == expected_demos, 'missing or mismatched demo result evidence')


def checked_capture(root, manifest, sqls):
    pack_id = manifest['pack_id']
    require(pack_id in PACKS, 'unknown pack identity')
    suite, scale, _ = PACKS[pack_id]
    generator = manifest['generator']
    revision = None
    if scale == '1':
        require(isinstance(generator, dict) and generator['recipe'] == 'duckdb-tpch-dbgen-sf1'
                and generator['duckdb_version'] and is_sha(generator['extension_sha256']),
                'missing separate SF1 generator provenance')
        revision = f"duckdb-dbgen:{generator['extension_sha256']}"
    else:
        require(generator is None, 'pinned fixture unexpectedly has generator provenance')
    identity, case = dataset(pack_id, revision)
    require(manifest['dataset'] == identity, 'dataset suite, scale or revision mismatch')
    pg19 = manifest['pg19']
    require(pg19['revision'] == fixture.REVISION and pg19['version_num'] == 190000
            and set(pg19['binary_sha256']) == {'postgres', 'initdb', 'pg_isready', 'psql'}
            and all(map(is_sha, pg19['binary_sha256'].values())), 'wrong PG19 toolchain')
    require(manifest['cleanup_verified'] is True, 'capture cleanup not verified')
    check_sql_evidence(manifest, sqls, suite, scale)
    source = manifest['inputs']
    require(source.keys() == case.keys.keys(), 'wrong input table inventory')
    counts = {table: item['rows'] for table, item in source.items()}
    for table, item in source.items():
        require(type(item['rows']) is int and item['rows'] > 0 and is_sha(item['sha256'])
                and (scale == '1' or item['sha256'] == case.hashes[table]),
                f'input row count or pin mismatch: {table}')
    if scale:
        require(counts == dict(zip(sorted(case.keys), TPCH_COUNTS[scale])), 'input row count does not match scale')
    require(manifest['catalog']['format_version'] == 2, 'expected format-2 catalog')
    snapshot = pack_file(root, manifest['catalog'], 'catalog.json').read_bytes()
    bundle = json.loads(snapshot)
    check_export(bundle, case.keys)
    indexes = {}
    for relation in bundle['relations']:
        table = relation['name']
        index, = relation['indexes']
        columns = case.keys[table].split(', ')
        require(relation['schema'] == 'public' and relation['kind'] == 'r'
                and counts[table] / 2 <= relation['rows'] <= counts[table] * 2,
                f'catalog row estimate does not match input scale: {table}')
        require(index['name'] == table + '_pkey' and index['method'] == 'btree'
                and index['ready'] and index['live'] and index['immediate']
                and not index['predicate'] and not index['expressions'] and not index['includes']
                and [key['column'] for key in index['keys']] == columns,
                f'wrong PK index inventory: {table}')
        indexes[table] = {'name': index['name'], 'columns': columns}
    return snapshot, indexes


def scan_count(tree):
    if tree['kind'] == 'scan':
        return 1
    require(tree['kind'] == 'join', 'unknown advisor tree node')
    return scan_count(tree['outer']) + scan_count(tree['inner'])


def advise(binary, sql, snapshot, version, *, timeout=WORKER_TIMEOUT, baseline=False):
    request = b'{"sql":' + json.dumps(sql).encode() + b',"catalog":' + snapshot + b'}'
    try:
        response = json.loads(subprocess.run([binary, '--upload-worker'], input=request,
                                             capture_output=True, check=True, timeout=timeout).stdout)
    except subprocess.TimeoutExpired:
        return 'timeout', 'worker_deadline', None
    if 'code' in response:
        code = response['code']
        status = {'relation_limit': 'relation_limit', 'planning_timeout': 'timeout'}.get(code, 'rejected')
        return status, f"{code}: {response['message']}", None
    require(response['catalog_version'] == f'upload-{version}' and response['original_sql'] == sql,
            'advisor response did not match the request')
    physical = response['physical']
    count = scan_count(response['join_tree'])
    require(1 <= count <= MAX_RELATIONS, 'advisor exceeded the relation limit')
    directives = response['hints']
    if baseline and physical['status'] == 'selected':
        require(directives and directives[-1] == SERIAL_HINT, 'missing baseline serial hint')
        directives = directives[:-1]
    hints = Counter(hint.split('(', 1)[0] for hint in directives)
    if physical['status'] == 'selected':
        require(hints['SeqScan'] + hints['IndexScan'] == count
                and hints['HashJoin'] + hints['NestLoop'] == count - 1
                and hints['Leading'] == int(count > 1)
                and sum(hints.values()) == 2 * count - 1 + int(count > 1),
                'selected plan is missing or has extra physical hints')
        scope = physical.get('scope', 'full')  # The baseline advisor did not emit scope.
        if scope == 'join_subtree':
            reason = physical.get('root_unsupported_reason')
            require(count >= 2 and isinstance(reason, str) and bool(reason),
                    'join-subtree choice lacks a join or full-query fallback reason')
            return 'partial_physical', reason, count
        require(scope == 'full', 'unknown selected physical scope')
        require('root_unsupported_reason' not in physical, 'full physical choice has a subtree reason')
        return 'full_physical', None, count
    require('scope' not in physical, 'unexpected scope for nonselected physical decision')
    require(hints == (Counter({'Leading': 1}) if count > 1 else Counter()),
            'fallback unexpectedly contains physical hints')
    if physical['status'] == 'unsupported':
        return 'logical_only', physical['reason'], count
    require(physical['status'] == 'budget_exhausted', 'unknown physical decision')
    return 'logical_only', f"physical_budget_exhausted: {physical['limit']}", count


def coverage(records):
    return {
        'canonical': dict(Counter(c['status'] for c in records if c['variant'] == VARIANT)),
        'variants': dict(Counter(c['status'] for c in records if c['variant'] == DEMO_VARIANT)),
        'diagnostics': dict(Counter(c['status'] for c in records if c['diagnostic'])),
    }


def check(root, manifest=None):
    root = root.resolve(strict=True)
    if manifest is None:
        path = root / 'manifest.json'
        require(path.is_file() and not path.is_symlink(), 'expected a complete pack manifest')
        manifest = json.loads(path.read_bytes())
    sqls = workload(manifest['pack_id'])
    _, indexes = checked_capture(root, manifest, sqls)
    require(manifest['manifest_version'] == 1 and manifest['sql_variant'] == VARIANT
            and manifest['max_relations'] == MAX_RELATIONS
            and manifest['worker_timeout_seconds'] == WORKER_TIMEOUT
            and is_sha(manifest['repo_commit'], 40) and is_sha(manifest['advisor_sha256'])
            and manifest['pk_indexes'] == indexes,
            'manifest version, advisor or PK inventory mismatch')
    cases = {case['id']: case for case in manifest['cases']}
    require(len(cases) == len(manifest['cases']) and cases.keys() == sqls.keys(),
            'incomplete or duplicate query inventory')
    for query_id, case in cases.items():
        sql, source_hash = sqls[query_id]
        path = pack_file(root, case['sql'], f'sql/{query_id}.sql')
        variant = DEMO_VARIANT if query_id in DEMOS else VARIANT
        require(path.read_bytes() == sql.encode() and case['source_sha256'] == source_hash
                and case['variant'] == variant, f'SQL is not the pinned variant: {query_id}')
        diagnostic = query_id == DIAGNOSTIC[manifest['dataset']['suite']] or query_id in DEMOS
        require(case['diagnostic'] is diagnostic, f'incorrect diagnostic flag: {query_id}')
        status, reason, count = case['status'], case['reason'], case['relations']
        native = manifest['native_explain'][query_id]['status']
        require(status in STATUSES
                and ((status == 'full_physical' and reason is None)
                     or (status != 'full_physical' and isinstance(reason, str) and bool(reason)))
                and ((type(count) is int and 1 <= count <= MAX_RELATIONS)
                     if status in (*PHYSICAL_STATUSES, 'logical_only', 'native_error') else count is None)
                and (status not in PHYSICAL_STATUSES or native == 'ok')
                and (status != 'partial_physical' or count >= 2)
                and (status != 'native_error' or native != 'ok'),
                f'incorrect coverage record: {query_id}')
    require(manifest['coverage'] == coverage(manifest['cases']), 'incorrect split coverage counts')
    require(any(case['status'] == 'full_physical' for case in cases.values()),
            'no full-physical demo cases in this pack')
    return manifest


def check_sources(manifest, cache, sf1, duckdb):
    identity, case, files, generator = source_inputs(manifest['pack_id'], cache, sf1)
    source = manifest['inputs']
    require(identity == manifest['dataset'] and generator == manifest['generator']
            and case.hashes == {table: record['sha256'] for table, record in source.items()},
            'local fixture is not the pack source')
    require(source_row_counts(duckdb, files) == {table: record['rows'] for table, record in source.items()},
            'local fixture row counts do not match the pack')


def assemble(root, binary, commit):
    root = fixture.external_path(root).resolve(strict=True)
    require(root.stat().st_uid == os.geteuid() and root.stat().st_mode & 0o077 == 0,
            'assemble requires a private, owner-only pack directory')
    require(is_sha(commit, 40), 'use the full Git commit of the advisor build')
    require(not (root / 'manifest.json').exists(), 'pack is already complete')
    manifest = json.loads((root / 'capture.json').read_bytes())
    sqls = workload(manifest['pack_id'])
    snapshot, indexes = checked_capture(root, manifest, sqls)
    version = manifest['catalog']['sha256']
    query_dir = root / 'sql'
    query_dir.mkdir(exist_ok=True)
    require(query_dir.resolve() == query_dir, 'refusing symlinked SQL directory')
    records = []
    for query_id, (sql, source_hash) in sqls.items():
        path = query_dir / f'{query_id}.sql'
        data = sql.encode()
        if path.is_file() and not path.is_symlink():
            require(path.read_bytes() == data, f'partial pack has different SQL: {query_id}')
        else:
            with path.open('xb') as stream:
                stream.write(data)
        status, reason, count = advise(binary, sql, snapshot, version, baseline=commit == BASELINE)
        native = manifest['native_explain'][query_id]['status']
        if status in PHYSICAL_STATUSES and native != 'ok':
            status, reason = 'native_error', native
        records.append({'id': query_id, 'status': status, 'reason': reason, 'relations': count,
                        'variant': DEMO_VARIANT if query_id in DEMOS else VARIANT,
                        'diagnostic': query_id == manifest['diagnostic_result']['query'] or query_id in DEMOS,
                        'source_sha256': source_hash,
                        'sql': {'path': f'sql/{query_id}.sql', 'sha256': sql_checksum(sql)}})
    manifest.update(manifest_version=1, sql_variant=VARIANT, repo_commit=commit, advisor_sha256=digest(binary),
                    max_relations=MAX_RELATIONS, worker_timeout_seconds=WORKER_TIMEOUT,
                    pk_indexes=indexes, cases=records, coverage=coverage(records))
    check(root, manifest)
    pending = root / 'manifest.pending'
    with pending.open('x') as stream:
        stream.write(json.dumps(manifest, sort_keys=True, indent=2) + '\n')
    pending.rename(root / 'manifest.json')
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    build = commands.add_parser('assemble')
    build.add_argument('pack', type=Path)
    build.add_argument('--advisor', type=Path, required=True)
    build.add_argument('--repo-commit', required=True, help='full Git commit used to build --advisor')
    verify = commands.add_parser('check')
    verify.add_argument('pack', type=Path)
    verify.add_argument('--cache', type=Path)
    verify.add_argument('--sf1-source', type=Path)
    verify.add_argument('--duckdb', default='duckdb')
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.command == 'assemble':
            manifest = assemble(args.pack, args.advisor.resolve(strict=True), args.repo_commit)
        else:
            manifest = check(args.pack)
            if args.cache is not None or args.sf1_source is not None:
                sf1 = manifest['dataset']['scale_factor'] == '1'
                require((sf1 and args.sf1_source is not None and args.cache is None)
                        or (not sf1 and args.cache is not None and args.sf1_source is None),
                        'pass only the input source for this pack')
                check_sources(manifest, args.cache, args.sf1_source, args.duckdb)
        counts = json.dumps(manifest['coverage'], sort_keys=True)
        print(f"{manifest['pack_id']}: {counts}; manifest sha256={digest(args.pack / 'manifest.json')}")
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        parser.exit(1, f'pack verification failed: {error}\n')


if __name__ == '__main__':
    main()
