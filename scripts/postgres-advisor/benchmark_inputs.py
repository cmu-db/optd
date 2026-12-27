"""Trusted inputs for the two primary-key-only PG19 comparisons."""

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

from pg19 import fixture

HERE = Path(__file__).resolve().parent
DF = fixture.REPO / 'optd/connectors/datafusion'
EXPORT = (HERE / 'export.sql').read_text()


@dataclass(frozen=True)
class Case:
    suite: str
    revision: str
    sql: str
    expected: list
    bindings: dict
    schema: str
    keys: dict
    hashes: dict


def cases():
    job = (HERE.parent / 'job_schema_duckdb.sql').read_text()
    tpch = (DF / 'scripts/tpch_postgres_schema.sql').read_text()
    indexes = (DF / 'scripts/tpch_postgres_indexes.sql').read_text()
    for suite, query, revision, pin, schema, count in [
        ('job', '1a', '51a5d2387a6a63ebbf80fde95d2db597edf345e5',
         '2f6c4c88d96ea0d1251072f95ae499c9fdbfef749f4d03e66b3719fce98c95a5', job, 21),
        ('tpch', 'q3', '3d3bbd2ad937afea3add733e7e179faaf085425f',
         '0d679050aa8054de74c9c4c32001e85c8288cce6a418c7b8508e7b4ca694368d', tpch, 8),
    ]:
        source = (DF / f'tests/slt/{suite}/results/{query}.slt').read_bytes()
        if hashlib.sha256(source).hexdigest() != pin:
            raise ValueError(f'changed {query} SLT')
        sql, rows = re.split(r'^query \w+\n', source.decode(), flags=re.M)[1].split('----\n')
        tables = re.findall(r'CREATE TABLE (\w+) \(', schema)
        if suite == 'job':
            bindings = {a: t for t, a in re.findall(r'([a-z_]+) AS ([a-z_]+)', sql)}
            keys = dict.fromkeys(tables, 'id')
            schema = schema.replace(' PRIMARY KEY', '')
            expected = [rows.strip().replace('\t', '|')]
        else:
            bindings = {t: t for t in ('customer', 'orders', 'lineitem')}
            keys = dict(re.findall(r'ALTER TABLE (\w+) ADD PRIMARY KEY \(([a-z_, ]+)\);', indexes))
            expected = [line.replace(' ', '|') for line in rows.splitlines()]
        manifest = (HERE.parent / f'{suite}.sha256').read_text()
        hashes = {Path(name).stem: sha for sha, name in map(str.split, manifest.splitlines())}
        if len(keys) != count or set(tables) != keys.keys() or keys.keys() != hashes.keys():
            raise ValueError(f'incomplete {suite} inventory')
        yield Case(suite, revision, sql.strip(), expected, bindings,
                   schema.replace(');', ') WITH (autovacuum_enabled=false);'), keys, hashes)


def digest(path):
    sha = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            sha.update(block)
    return sha.hexdigest()


def inputs(cache, case):
    files = {}
    for table, expected in case.hashes.items():
        path = cache / case.suite / case.revision / f'{table}.parquet'
        if digest(path) != expected:
            raise ValueError(f'wrong Parquet checksum: {path}')
        files[table] = path
    return files


def check_export(bundle, keys):
    relations = bundle['relations']
    if (bundle['format_version'] != 2 or bundle['source']['postgres_version'] != 190000
            or bundle['source']['schema'] != 'public' or len(relations) != len(keys)
            or {r['name'] for r in relations} != keys.keys()):
        raise ValueError('expected a complete PG19 format-2 snapshot')
    for table in relations:
        index, = table['indexes']
        pk, = [c for c in table['constraints'] if c['kind'] == 'p']
        if (table['rows'] <= 0 or not any(c['null_frac'] is not None for c in table['columns'])
                or pk['columns'] != keys[table['name']].split(', ') or pk['name'] != index['name']
                or not index['valid'] or not index['unique']):
            raise ValueError(f"expected analyzed PK-only table: {table['name']}")


def load(psql, case, files, duckdb, *, scratch_dir=Path('/tmp')):
    def setup(sql, timeout=60):
        with tempfile.TemporaryFile() as stream:
            try:
                return psql(sql, stderr=stream, timeout=timeout)
            except subprocess.CalledProcessError as error:
                stream.seek(0)
                message = stream.read().decode(errors='replace')
                if 'statement timeout' in message:
                    raise TimeoutError(message) from error
                raise ValueError(message) from error

    setup(case.schema)
    with tempfile.TemporaryDirectory(dir=scratch_dir) as stage:
        csv = Path(stage) / 'rows.csv'
        csv_sql = str(csv).replace("'", "''")
        for table, path in files.items():
            source = str(path).replace("'", "''")
            subprocess.run([duckdb, '-init', '/dev/null', '-no-agent', '-c',
                            'SET autoinstall_known_extensions=false; SET threads=4; '
                            f"COPY (SELECT * FROM read_parquet('{source}')) "
                            f"TO '{csv_sql}' (FORMAT CSV, HEADER false)"], check=True, timeout=600)
            setup("SET statement_timeout='600s'; SET maintenance_work_mem='512MB';\n"
                  f"COPY {table} FROM '{csv_sql}' WITH (FORMAT CSV);\n"
                  f'ALTER TABLE {table} ADD PRIMARY KEY ({case.keys[table]});', timeout=1215)
            csv.unlink()
    setup("SET statement_timeout='300s'; ANALYZE " + ', '.join(files) + ';', timeout=315)
    snapshot, = setup('\\set export_schema public\n' + EXPORT)
    check_export(json.loads(snapshot), case.keys)
    return snapshot.encode()


def advise(binary, case, snapshot):
    version = hashlib.sha256(snapshot).hexdigest()
    request = json.dumps([{'dataset_id': 'private', 'sql': case.sql}, version]).encode()
    proc = subprocess.run([binary, '--worker'], input=request + b'\n' + snapshot,
                          capture_output=True, check=True, timeout=8)
    response = json.loads(proc.stdout)
    if response.get('code') == 'planning_timeout':
        raise TimeoutError(response['message'])
    if 'code' in response:
        raise ValueError(f'advisor rejected query: {response}')
    if response['catalog_version'] != version or response['original_sql'] != case.sql:
        raise ValueError('advisor response belongs to a different snapshot or query')
    return response
