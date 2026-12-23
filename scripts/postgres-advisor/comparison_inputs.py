"""Bind one canonical upload comparison to independently approved local inputs."""

from dataclasses import dataclass, replace
from hashlib import sha256
import json
import os
from pathlib import Path

from benchmark_inputs import Case, check_export, digest
from pg19 import fixture
from workload_capture import PACKS, VARIANT, checked_toolchain, dataset, source_inputs
from workload_pack import check, is_sha, pack_file, require

BASELINE = '81ba0a8234508eca9ed9895c0f251e927f2e5fbc'
PG_TOOLS = ('postgres', 'psql', 'initdb', 'pg_isready')
ROLES = {'advisor', 'hint_library', 'duckdb', 'curl', *PG_TOOLS}
ROOTS = {'pack', 'data', 'advisor_source', 'pg_source', 'pg_prefix'}
QUERIES = {
    'job': {
        '1a': ('supported', {'ct': 'company_type', 'it': 'info_type', 'mc': 'movie_companies',
                             'mi_idx': 'movie_info_idx', 't': 'title'}),
        '2a': ('supported', {'cn': 'company_name', 'k': 'keyword', 'mc': 'movie_companies',
                             'mk': 'movie_keyword', 't': 'title'}),
        '6a': ('holdout', {'ci': 'cast_info', 'k': 'keyword', 'mk': 'movie_keyword',
                           'n': 'name', 't': 'title'}),
    },
    'tpch': {
        'q3': ('fallback', {t: t for t in ('customer', 'lineitem', 'orders')}),
        'q14': ('fallback', {'lineitem': 'lineitem', 'part': 'part'}),
    },
}


@dataclass(frozen=True)
class Verified:
    """The sole fixture and query allowed to reach replay."""

    prefix: Path
    tools: dict[str, Path]
    case: Case
    files: dict[str, Path]
    manifest: dict
    catalog: bytes
    record: dict


def checked_path(path, *, directory=False, private=False):
    path = Path(path)
    require(path.is_absolute() and path.resolve() == path and (path.is_dir() if directory else path.is_file()),
            f'expected a canonical, nonsymlink {"directory" if directory else "regular file"}: {path}')
    if private:
        info = path.stat()
        require(info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0,
                f'expected an owner-only path: {path}')
    return path


def verify(pack_id, case_id, output):
    suite, scale, _ = PACKS[pack_id]
    role, bindings = QUERIES[suite][case_id]
    config = Path(os.environ.get('XDG_CONFIG_HOME') or Path.home() / '.config') / 'optd'
    checked_path(config, directory=True, private=True)
    approved = checked_path(config / 'upload-comparison.json', private=True).read_bytes()
    profile = json.loads(approved)
    require(isinstance(profile, dict) and profile.get('pack_id') == pack_id,
            'pack does not match the independent approval')
    require(isinstance(profile.get('roots'), dict) and profile['roots'].keys() == ROOTS
            and isinstance(profile.get('roles'), dict) and profile['roles'].keys() == ROLES,
            'approval must name the exact roots and executable roles')
    roots = {name: checked_path(path, directory=True) for name, path in profile['roots'].items()}
    tools = {role: checked_path(pin['path']) for role, pin in profile['roles'].items()}
    identities = [(stat.st_dev, stat.st_ino) for stat in (path.stat() for path in tools.values())]
    require(len(set(identities)) == len(ROLES), 'executable roles must be distinct files')

    checked_path(output.parent, directory=True, private=True)
    protected = {*roots.values(), config, *(path.parent for path in tools.values())}
    require(fixture.external_path(output) == output and not output.exists()
            and not any(output.is_relative_to(root) for root in protected)
            and not any(os.path.lexists(parent / '.git') for parent in output.parents),
            'output must be new and outside the checkout, approval, inputs, sources and installs')

    for name, path in tools.items():
        checksum = profile['roles'][name]['sha256']
        require(is_sha(checksum) and digest(path) == checksum, f'wrong digest for executable role {name}')
        if name != 'hint_library':
            require(os.access(path, os.X_OK), f'executable role {name} is not executable')
    prefix = roots['pg_prefix']
    require(all(tools[name] == prefix / 'bin' / name for name in PG_TOOLS)
            and fixture.build_source(prefix) == roots['pg_source'], 'PG19 install is not bound to the approved roots')

    raw = checked_path(roots['pack'] / 'manifest.json').read_bytes()
    manifest_sha = sha256(raw).hexdigest()
    require(manifest_sha == profile['manifest_sha256'], 'pack manifest differs from the independent approval')
    manifest = json.loads(raw)
    require(manifest['pack_id'] == pack_id and manifest['repo_commit'] == BASELINE
            and manifest['advisor_sha256'] == profile['roles']['advisor']['sha256'],
            'pack does not match the baseline advisor or selected dataset')
    check(roots['pack'], manifest)
    catalog = pack_file(roots['pack'], manifest['catalog'], 'catalog.json').read_bytes()
    entry, = [entry for entry in manifest['cases'] if entry['id'] == case_id]
    expected_scope = 'leading_only' if role == 'fallback' else 'full'
    require(entry['variant'] == VARIANT and manifest['native_explain'][case_id]['status'] == 'ok'
            and entry['status'] == ('logical_only' if role == 'fallback' else 'full_physical'),
            'case lacks canonical native EXPLAIN and expected baseline coverage')
    sql = pack_file(roots['pack'], entry['sql'], f'sql/{case_id}.sql').read_bytes().decode()

    data = roots['data']
    _, case = dataset(pack_id)
    if scale == '1':
        for name in ('generator.version', 'tpch.duckdb_extension', 'tables.sha256'):
            checked_path(data / name)
        parquet = data / 'parquet'
    else:
        parquet = data / suite / case.revision
    for table in case.keys:
        checked_path(parquet / f'{table}.parquet')
    identity, case, files, generator = source_inputs(pack_id, data, data if scale == '1' else None)
    require(identity == manifest['dataset'] and generator == manifest['generator']
            and case.hashes == {table: pin['sha256'] for table, pin in manifest['inputs'].items()},
            'reload inputs differ from the approved pack')
    require(manifest['pg19'] == checked_toolchain(prefix), 'PG19 install differs from the approved pack')
    source = roots['advisor_source']
    require(fixture.run('git', '--no-optional-locks', '-C', source, 'rev-parse', 'HEAD',
                        capture=True, timeout=10).strip() == BASELINE
            and not fixture.run('git', '--no-optional-locks', '-C', source, 'status', '--porcelain',
                                capture=True, timeout=10), 'advisor source must be clean at the baseline revision')
    record = {'approval_sha256': sha256(approved).hexdigest(), 'advisor_revision': BASELINE,
              'roots': profile['roots'], 'roles': profile['roles'], 'pg19': manifest['pg19'],
              'pack_id': pack_id, 'manifest_sha256': manifest_sha, 'dataset': identity,
              'case_id': case_id, 'case_role': role, 'expected_scope': expected_scope,
              'catalog_sha256': manifest['catalog']['sha256'], 'sql_sha256': entry['sql']['sha256'],
              'pk_indexes': manifest['pk_indexes'], 'inputs': manifest['inputs'], 'generator': generator}
    return Verified(prefix, tools, replace(case, sql=sql, bindings=bindings), files, manifest, catalog, record)


def verify_reload(psql, snapshot, verified):
    def identity(data):
        catalog = json.loads(data)
        check_export(catalog, verified.case.keys)
        tables = {}
        for relation in catalog['relations']:
            index, = relation['indexes']
            tables[relation['name']] = (
                relation['schema'], relation['kind'],
                {key: value for key, value in index.items()
                 if key in ('name', 'definition', 'method', 'keys', 'predicate', 'expressions',
                            'includes', 'ready', 'live', 'immediate')},
                [[column[key] for key in ('name', 'formatted_type', 'not_null', 'collation')]
                 for column in relation['columns']],
            )
        return (catalog['settings'], [catalog['source'][k] for k in
                ('postgres_version', 'schema', 'encoding', 'collate', 'ctype')], tables)

    require(identity(snapshot) == identity(verified.catalog), 'reload changed schema, primary indexes or settings')
    query = ' UNION ALL '.join(f"SELECT '{table}', count(*) FROM public.{table}" for table in verified.case.keys)
    counts = {table: int(count) for table, count in
              (row.split('|') for row in psql("SET statement_timeout='90s';\n" + query + ';', timeout=100))}
    require(counts == {table: pin['rows'] for table, pin in verified.manifest['inputs'].items()},
            'reload row counts differ from the approved pack')
    return counts
