#!/usr/bin/env python3
"""Resumable local benchmark against an explicitly dedicated PostgreSQL database."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]


def digest(data):
    return hashlib.sha256(data).hexdigest()


def write_json(path, value):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w') as file:
        json.dump(value, file, indent=2)
        file.write('\n')
        file.flush()
        os.fsync(file.fileno())
    tmp.replace(path)


SUITES = {'job': (r'\d+[a-z]', 113), 'tpch': (r'q\d+', 22)}


def workload(suite):
    pattern, expected = SUITES[suite]
    queries = {}
    for path in sorted((ROOT / f'optd/connectors/datafusion/tests/slt/{suite}/explain_flat').glob('*.slt')):
        if re.fullmatch(pattern, path.stem):
            queries[path.stem] = path.read_text().split("SELECT explain_flat('", 1)[1].split("');\n----", 1)[0].replace("''", "'")
    if len(queries) != expected:
        raise SystemExit(f'Expected {expected} {suite} queries, got {len(queries)}')
    return queries


def api(port, route, body=None, token=None):
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    request = urllib.request.Request(f'http://127.0.0.1:{port}/api/{route}', data=body, headers=headers)
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=75) as response:
        return json.load(response)


def psql(sql, timeout):
    # libpq environment controls the connection; credentials are never recorded.
    return subprocess.run(['psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-f', '-'],
                          input=sql, text=True, capture_output=True, timeout=timeout, check=True)


def measure(sql, timeout, hinted, schema):
    start = time.monotonic()
    try:
        result = psql(f'''LOAD 'pg_hint_plan';
BEGIN READ ONLY;
SET LOCAL search_path = "{schema}", pg_catalog;
SET LOCAL statement_timeout = '{timeout}s';
SET LOCAL pg_hint_plan.enable_hint = {'on' if hinted else 'off'};
SET LOCAL pg_hint_plan.debug_print = {'on' if hinted else 'off'};
SET LOCAL pg_hint_plan.message_level = notice;
EXPLAIN (ANALYZE, BUFFERS, SETTINGS, VERBOSE, FORMAT JSON)
{sql.rstrip().removesuffix(';')};
ROLLBACK;
''', timeout + 15)
        return {'status': 'ok', 'wall_ms': (time.monotonic() - start) * 1000,
                'explain': json.loads(result.stdout), 'diagnostics': result.stderr}
    except subprocess.TimeoutExpired:
        return {'status': 'client_timeout', 'wall_ms': (time.monotonic() - start) * 1000}
    except subprocess.CalledProcessError as error:
        return {'status': 'postgres_error', 'diagnostics': error.stderr,
                'wall_ms': (time.monotonic() - start) * 1000}
    except ValueError as error:
        return {'status': 'invalid_explain', 'error': str(error)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--suite', choices=SUITES, default='job')
    parser.add_argument('--schema', default='public')
    parser.add_argument('--metadata', required=True, type=Path, help='Local schema export (not copied into output)')
    parser.add_argument('--advisor-bin', required=True, type=Path, help='Binary identity; run this binary on the selected port')
    parser.add_argument('--port', type=int, default=7432)
    parser.add_argument('--timeout', type=int, default=300, help='Per PostgreSQL statement, seconds')
    parser.add_argument('--repetitions', type=int, default=3)
    parser.add_argument('--query', action='append', help='Query ID; repeat to select a subset')
    parser.add_argument('--dedicated-fixture', action='store_true', help='Confirm PostgreSQL is an owned benchmark fixture')
    args = parser.parse_args()
    if not args.dedicated_fixture or os.environ.get('GITHUB_ACTIONS') is not None:
        parser.error('Requires an explicitly owned local benchmark fixture; never run in Actions')
    if not (1 <= args.timeout <= 86400 and 1 <= args.repetitions <= 100 and 1 <= args.port <= 65535):
        parser.error('Invalid timeout, repetitions, or port')
    if os.environ.get('PGDATABASE') != 'advisor' or os.environ.get('PGHOST') not in ('localhost', '127.0.0.1') or not os.environ.get('PGPORT'):
        parser.error('Set PGDATABASE=advisor, loopback PGHOST, and explicit PGPORT (use a tunnel only if you own the fixture)')
    if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}', args.schema):
        parser.error('Expected a simple lowercase schema name')
    queries = workload(args.suite)
    if args.query:
        if not set(args.query) <= queries.keys():
            parser.error('Unknown query ID for selected suite')
        queries = {key: sql for key, sql in queries.items() if key in args.query}
    metadata = args.metadata.read_bytes()
    bundle = json.loads(metadata)
    source = bundle.get('source', {})
    if source.get('schema') != args.schema or source.get('database') != 'advisor':
        parser.error('Export must be from the selected schema in the advisor database')
    server = json.loads(psql("SELECT json_build_object('version',version(),'settings',(SELECT json_object_agg(name,setting) FROM pg_settings WHERE category LIKE 'Query Tuning%' OR name IN ('shared_buffers','work_mem','jit','max_worker_processes','max_connections')), 'hint_version',(SELECT extversion FROM pg_extension WHERE extname='pg_hint_plan'));", 30).stdout)
    if not server['hint_version']:
        parser.error('Install pg_hint_plan in the owned fixture')
    manifest = {'format': 1, 'runner_sha256': digest(Path(__file__).read_bytes()),
                'advisor_binary_sha256': digest(args.advisor_bin.read_bytes()), 'metadata_sha256': digest(metadata),
                'queries': {key: digest(sql.encode()) for key, sql in queries.items()}, 'server': server,
                'timeout_s': args.timeout, 'repetitions': args.repetitions, 'suite': args.suite, 'schema': args.schema,
                'host': platform.node(), 'platform': platform.platform(),
                'cpu_affinity': sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else None}
    args.output.mkdir(parents=True, exist_ok=True)
    # Exclusive lock releases even on Ctrl-C; one writer owns the evidence.
    import fcntl
    with (args.output / '.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args, manifest, queries, metadata)


def run(args, manifest, queries, metadata):
    path = args.output / 'manifest.json'
    if path.exists() and json.loads(path.read_text()) != manifest:
        raise SystemExit('Run manifest changed; choose a new output directory')
    if not path.exists():
        write_json(path, manifest)
    dataset = None
    for query_i, (key, sql) in enumerate(queries.items()):
        directory = args.output / key
        directory.mkdir(exist_ok=True)
        plan_path = directory / 'optd.json'
        if not plan_path.exists():
            if dataset is None:
                token = api(args.port, 'session')['token']
                dataset = api(args.port, 'catalogs/import', metadata, token)['dataset']['id']
            start = time.monotonic()
            try:
                plan = api(args.port, 'optimize', json.dumps({'dataset_id': dataset, 'sql': sql}).encode(), token)
                hints = plan['hints']
                expected = f'/*+ {" ".join(hints)} */\n{sql}' if hints else sql
                if any('/*' in hint or '*/' in hint for hint in hints):
                    raise SystemExit(f'{key}: invalid hint comment delimiters')
                if plan['original_sql'] != sql or plan['hinted_sql'] != ('' if plan.get('hint_error') else expected):
                    raise SystemExit(f'{key}: advisor did not preserve the original SQL')
                write_json(plan_path, {'status': 'ok', 'wall_ms': (time.monotonic() - start) * 1000, 'response': plan})
            except urllib.error.HTTPError as error:
                if error.code not in (422, 503):
                    raise
                write_json(plan_path, {'status': 'advisor_error', 'http_status': error.code, 'response': json.load(error)})
        plan = json.loads(plan_path.read_text())
        hinted = plan['response'].get('hinted_sql') if plan['status'] == 'ok' else None
        has_hints = bool(hinted and plan['response'].get('hints'))
        # Alternate variant order deterministically to reduce order/cache bias.
        for repeat in range(1, args.repetitions + 1):
            variants = [('native', sql), ('hinted', hinted if has_hints else None)]
            if (query_i + repeat) % 2 == 0:
                variants.reverse()
            for name, text in variants:
                record = directory / f'{name}-{repeat:03}.json'
                if record.exists():
                    continue
                result = measure(text, args.timeout, name == 'hinted', args.schema) if text else {'status': 'no_hints'}
                result['recorded_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                write_json(record, result)
                print(f'{key} {name} #{repeat}: {result["status"]}', flush=True)


if __name__ == '__main__':
    main()
