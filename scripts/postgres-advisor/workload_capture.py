"""Capture analyzed, PK-only PG19 catalogs for private demo workload packs."""

import argparse
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess

from benchmark_inputs import DF, HERE, cases, digest, inputs, load
from pg19 import fixture

PACKS = {'job-imdb': ('job', None, 113), 'tpch-sf0.1': ('tpch', '0.1', 22),
         'tpch-sf1': ('tpch', '1', 22)}
DIAGNOSTIC = {'job': '1a', 'tpch': 'q3'}
VARIANT = 'datafusion-results-slt'
DEMO_VARIANT = 'tpch-demo'
DEMOS = ('demo-promo-join-count',)
TPCH_COUNTS = {
    '0.1': (15000, 600572, 25, 150000, 20000, 80000, 5, 1000),
    '1': (150000, 6001215, 25, 1500000, 200000, 800000, 5, 10000),
}


def dataset(pack_id, sf1_revision=None):
    suite, scale, _ = PACKS[pack_id]
    case = next(case for case in cases() if case.suite == suite)
    revision = sf1_revision if scale == '1' else case.revision
    return {'suite': suite, 'scale_factor': scale, 'revision': revision}, case


def workload(pack_id):
    suite, _, count = PACKS[pack_id]
    records = {}
    for path in sorted((DF / f'tests/slt/{suite}/results').glob('*.slt')):
        source = path.read_bytes()
        headers = list(re.finditer(rb'^query [A-Z]+\n', source, re.M))
        if len(headers) != 1 or source.count(b'\n----\n') != 1:
            raise ValueError(f'expected one result query in {path}')
        sql = source[headers[0].end():].split(b'\n----\n', 1)[0].strip().decode()
        if not re.match(r'(?i)(select|with)\s', sql) or not sql.endswith(';'):
            raise ValueError(f'expected SELECT variant in {path}')
        records[path.stem] = (sql, hashlib.sha256(source).hexdigest())
    if len(records) != count or DIAGNOSTIC[suite] not in records:
        raise ValueError(f'incomplete {suite} workload')
    if suite == 'tpch':
        for query_id in DEMOS:
            source = (HERE / DEMO_VARIANT / f'{query_id}.sql').read_bytes()
            records[query_id] = (source.strip().decode(), hashlib.sha256(source).hexdigest())
    return records


def sql_checksum(sql):
    return hashlib.sha256(sql.encode()).hexdigest()


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def duck(duckdb, sql, *, timeout=60):
    return fixture.run(duckdb, '-init', '/dev/null', '-no-agent', '-batch', '-bail',
                       '-list', '-noheader', '-separator', '|', '-c',
                       'SET autoinstall_known_extensions=false; SET threads=2; ' + sql,
                       capture=True, timeout=timeout).splitlines()


def source_row_counts(duckdb, files):
    return {table: int(duck(duckdb, f'SELECT num_rows FROM parquet_file_metadata({sql_literal(path)});')[0])
            for table, path in files.items()}


def source_inputs(pack_id, cache, sf1):
    identity, case = dataset(pack_id)
    if identity['scale_factor'] != '1':
        return identity, case, inputs(cache, case), None
    if sf1 is None:
        raise ValueError('SF1 requires a separate --sf1-source with generator evidence')
    generator = {
        'duckdb_version': (sf1 / 'generator.version').read_text().strip(),
        'extension_sha256': digest(sf1 / 'tpch.duckdb_extension'),
        'recipe': 'duckdb-tpch-dbgen-sf1',
    }
    identity['revision'] = f"duckdb-dbgen:{generator['extension_sha256']}"
    lines = (sf1 / 'tables.sha256').read_text().splitlines()
    hashes = {Path(name).stem: sha for sha, name in map(str.split, lines)}
    if len(lines) != len(hashes) or hashes.keys() != case.keys.keys():
        raise ValueError('unexpected SF1 source table inventory')
    files = {table: sf1 / 'parquet' / f'{table}.parquet' for table in hashes}
    for table, path in files.items():
        if digest(path) != hashes[table]:
            raise ValueError(f'SF1 input checksum mismatch: {table}')
    return identity, replace(case, hashes=hashes), files, generator


def checked_toolchain(prefix):
    source = fixture.build_source(prefix)

    def git(*args):
        return fixture.run('git', '--no-optional-locks', '-C', source, *args,
                           capture=True, timeout=10).splitlines()

    if (git('rev-parse', 'HEAD', 'REL_19_0^{commit}') != [fixture.REVISION] * 2
            or git('status', '--porcelain')):
        raise ValueError('expected a clean pinned PG19 source checkout')
    return {'revision': fixture.REVISION, 'version_num': 190000,
            'binary_sha256': {name: digest(prefix / 'bin' / name)
                              for name in ('postgres', 'initdb', 'pg_isready', 'psql')}}


def read_only_sql(sql, *, seconds=5):
    return (f"BEGIN READ ONLY; SET LOCAL statement_timeout='{seconds}s'; "
            f'SET LOCAL max_parallel_workers_per_gather=0;\n{sql}\nROLLBACK;')


def capture(pack_id, work, cache, sf1, prefix, duckdb):
    fixture.local_only()
    work = fixture.external_path(work).resolve(strict=True)
    if work.stat().st_uid != os.geteuid() or work.stat().st_mode & 0o077:
        raise ValueError('use an owner-only work directory')
    pg19 = checked_toolchain(prefix)
    identity, case, files, generator = source_inputs(pack_id, cache, sf1)
    sqls = workload(pack_id)
    diagnostic = DIAGNOSTIC[case.suite]
    if sqls[diagnostic][0] != case.sql:
        raise ValueError('benchmark diagnostic SQL variant differs from pack')
    expected = case.expected
    row_counts = source_row_counts(duckdb, files)
    scale = identity['scale_factor']
    if scale and row_counts != dict(zip(sorted(files), TPCH_COUNTS[scale])):
        raise ValueError(f'TPC-H source row counts do not match SF{scale}: {row_counts}')
    views = '\n'.join(f'CREATE VIEW {table} AS SELECT * FROM read_parquet({sql_literal(path)});'
                      for table, path in files.items())
    demo_expected = {query: duck(duckdb, views + '\n' + sqls[query][0], timeout=40)
                     for query in DEMOS if query in sqls}
    if scale == '1':
        expected = duck(duckdb, views + '\n' + case.sql, timeout=40)
        if len(expected) != 10:
            raise ValueError('expected ten Q3 results from independent SF1 engine')
    root = work / pack_id
    root.mkdir(mode=0o700)
    native = {}
    with fixture.cluster(prefix, client_timeout=15, scratch_dir=work) as psql:
        snapshot = load(psql, case, files, duckdb, scratch_dir=work)
        for table, count in row_counts.items():
            if psql(read_only_sql(f'SELECT count(*) FROM {table};', seconds=90), timeout=100) != [str(count)]:
                raise ValueError(f'PostgreSQL row count differs from source: {table}')
        with (root / 'native.log').open('w') as log:
            for query_id, (sql, _) in sqls.items():
                log.write(f'{query_id}\n')
                log.flush()
                status = 'ok'
                try:
                    psql(read_only_sql('EXPLAIN (COSTS OFF, SUMMARY OFF) ' + sql), stderr=log)
                except subprocess.CalledProcessError:
                    status = 'explain_error'
                except subprocess.TimeoutExpired:
                    status = 'explain_timeout'
                native[query_id] = {'status': status, 'sql_sha256': sql_checksum(sql)}
        result = psql(read_only_sql(case.sql, seconds=45), timeout=55)
        if result != expected:
            raise ValueError(f'{diagnostic} result does not match the separate expected rows')
        for query, rows in demo_expected.items():
            if psql(read_only_sql(sqls[query][0], seconds=45), timeout=55) != rows:
                raise ValueError(f'{query} result does not match DuckDB')
    # The context verifies shutdown and scratch removal before the capture appears.
    (root / 'catalog.json').write_bytes(snapshot)
    record = {
        'pack_id': pack_id, 'dataset': identity, 'generator': generator, 'pg19': pg19,
        'catalog': {'path': 'catalog.json', 'sha256': digest(root / 'catalog.json'), 'format_version': 2},
        'inputs': {table: {'sha256': case.hashes[table], 'rows': row_counts[table]} for table in files},
        'native_explain': native,
        'demo_results': {query: {'status': 'matched-duckdb', 'sql_sha256': sql_checksum(sqls[query][0])}
                         for query in demo_expected},
        'diagnostic_result': {'query': diagnostic, 'rows': len(result), 'verified_against':
                              'duckdb-sf1' if scale == '1' else 'pinned-slt',
                              'sql_sha256': sql_checksum(case.sql)},
        'cleanup_verified': True,
    }
    (root / 'capture.json').write_text(json.dumps(record, sort_keys=True, indent=2) + '\n')
    print(f'{pack_id}: captured {len(files)} analyzed tables, matched {diagnostic} and verified cleanup')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('pack_id', choices=PACKS)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--prefix', type=Path, required=True)
    parser.add_argument('--cache', type=Path)
    parser.add_argument('--sf1-source', type=Path)
    parser.add_argument('--duckdb', default='duckdb')
    args = parser.parse_args()
    if args.pack_id != 'tpch-sf1' and args.cache is None:
        parser.error('--cache is required for pinned JOB and SF0.1 inputs')

    def interrupted(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    os.umask(0o077)
    try:
        capture(args.pack_id, args.work, args.cache, args.sf1_source, args.prefix, args.duckdb)
    except (ValueError, OSError, subprocess.SubprocessError, KeyboardInterrupt) as error:
        parser.exit(1, f'capture failed: {error}\n')


if __name__ == '__main__':
    main()
