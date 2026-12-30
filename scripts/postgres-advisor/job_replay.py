"""Replay JOB on an already provisioned local PG19 fixture. See job_replay.md."""

import argparse
from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import select
from statistics import median
import subprocess
import time

from benchmark_inputs import EXPORT, cases, check_export, digest
from benchmark_plans import JOINS, shape, used_hints, variants
from check_job_plans import job_queries, plan, verify
from comparison_replay import arm_scripts, check_directed, check_execution, hint_blocks, typed_rows
from pg19 import fixture
from web_check import literal, require, walk
from workload_capture import sql_checksum

ARMS = ('native', 'full')
# Positions determine the starting arm even when only a subset runs.
JOB_ORDER_V1 = tuple('''
1a 3c 4b 32b 2a 6a 29a 16b 31a 28b 16a 11b 11d 30b 5a 22b 3a 23b 13a 28a
6b 6d 9b 8b 3b 15a 8c 20b 14c 14a 17d 11a 31c 6e 12a 31b 29c 17a 30c 24a
10a 1d 17f 15d 20c 12b 1b 26b 2c 6c 7c 26c 19a 27c 8a 22d 12c 4a 30a 17c
6f 33b 33c 25c 10c 28c 23a 9c 22a 18c 27a 18b 5b 9a 21a 25b 21b 27b 13c 5c
33a 9d 29b 16d 26a 19b 16c 2b 14b 19d 13d 8d 11c 21c 17e 1c 4c 25a 15c 32a
22c 13b 23c 15b 7b 18a 24b 7a 2d 17b 10b 19c 20a
'''.split())
SETTINGS = dict(effective_cache_size='96GB', effective_io_concurrency='200',
                maintenance_io_concurrency='200', max_parallel_workers='64',
                max_parallel_workers_per_gather='16', random_page_cost='1.1', work_mem='129MB', geqo='off')
PREFLIGHT = dict(jit='off', shared_buffers='32GB', max_worker_processes='64',
                 default_statistics_target='500', temp_file_limit='-1')
BEGIN = 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n'
ERRORS = (ValueError, KeyError, IndexError, TypeError, OSError, subprocess.SubprocessError)


def jobs(names=()):
    template = next(cases())
    queries = job_queries()
    indices = {name: i for i, name in enumerate(JOB_ORDER_V1)}
    require(len(indices) == len(JOB_ORDER_V1) and indices.keys() == queries.keys(),
            'job-v1 must contain every JOB ID exactly once')
    names = names or JOB_ORDER_V1
    require(len(set(names)) == len(names) and set(names) <= queries.keys(), 'duplicate or unknown JOB ID')
    for name in names:
        sql = queries[name]
        tables = sql.split(' FROM ')[1].split(' WHERE ')[0].split(',')
        bindings = {alias: table for table, alias in (part.strip().split(' AS ') for part in tables)}
        require(len(bindings) == len(tables) and set(bindings.values()) <= template.keys.keys(),
                f'invalid JOB bindings: {name}')
        yield name, indices[name], replace(template, sql=sql, bindings=bindings, expected=[])


def schedule(index):
    for number in range(5):
        for arm in ARMS if (index + number) % 2 == 0 else reversed(ARMS):
            yield number, arm
        if number == 0:
            yield number, 'disabled'


def summarize(attempts):
    statuses = {a['arm']: a['status'] for a in attempts}
    summary = dict(attempts=attempts, arms=statuses)
    if any(a['status'] == 'answer_mismatch' for a in attempts):
        return dict(summary, status='quarantined')
    if statuses.get('disabled') != 'ok':
        return dict(summary, status='disabled_failed')
    if len({a['arm'] for a in attempts if a['status'] == 'ok'}) < 2:
        return dict(summary, status='uncorroborated')
    medians = {}
    for arm in ARMS:
        valid = [a for a in attempts if a['arm'] == arm and a['status'] == 'ok']
        if [a['round'] for a in valid] != list(range(5)):
            return dict(summary, status='incomplete')
        medians[arm] = median(a['execution_ms'] for a in valid[2:])
    return dict(summary, status='paired', median_ms=medians)


def validate_plan(document, case, hints):
    plan = document['Plan']
    require(SETTINGS.items() <= document['Settings'].items(), 'EXPLAIN profile mismatch')
    check_execution(plan)
    joins = 0
    cache_keys = []
    for node in walk(plan):
        kind = node['Node Type']
        if kind in JOINS:
            require(node.get('Join Type') == 'Inner', 'expected an inner JOB join')
            joins += 1
        if kind in ('Seq Scan', 'Index Scan', 'Index Only Scan', 'Bitmap Heap Scan', 'Tid Scan', 'Tid Range Scan'):
            require('Alias' in node and 'Relation Name' in node, 'missing JOB table scan binding')
        else:
            require('Alias' not in node and 'Relation Name' not in node and
                    (not kind.endswith(' Scan') or kind == 'Bitmap Index Scan'), 'unexpected JOB scan')
        if kind == 'Memoize':
            cache_keys.append(node['Cache Key'])
        if kind in ('Gather', 'Gather Merge'):
            planned, launched = node.get('Workers Planned'), node.get('Workers Launched')
            require(type(planned) is type(launched) is int and 1 <= planned == launched <= 16,
                    'invalid Gather workers')
    require(joins == len(case.bindings) - 1, 'incomplete JOB join tree')
    # Even the unhinted arms must scan exactly the expected public relations.
    methods = hints or []
    where = re.sub(r"'(?:''|[^'])*'", '', case.sql.split(' WHERE ')[1])
    equalities = {frozenset(pair) for pair in re.findall(r'(\w+\.\w+)\s*=\s*(\w+\.\w+)', where)}
    check_directed(plan, methods, methods, case.bindings, probe_equalities=equalities)
    return shape(plan), cache_keys


class StatementTimeout(Exception):
    pass


def attempt(execute, folder, case, library, hints, record):
    arm = record['arm']
    prefix = f"{record['round']}-{arm}"
    query = case.sql if arm == 'native' else f"/*+ {' '.join(hints)} */\n{case.sql}"
    explain = 'EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON'
    control = record['round'] == 0
    explain += ', SUMMARY OFF)' if control else ')'
    results, plan, marker, null = arm_scripts(query, None if arm == 'native' else library,
                                              enabled=arm == 'full', explain=explain, session=execute.session)

    def run(stage, script):
        record['stage'] = stage
        path = folder / f'{prefix}.{stage}.stderr'
        rows = execute(script, path)
        if stage == 'plan' and len(rows) == 1:
            (folder / f'{prefix}.plan.json').write_bytes(rows[0])
        notes = path.read_text()
        blocks = hint_blocks(notes)
        if arm == 'full':
            require(len(blocks) == 1 and used_hints(notes, hints), f'{stage}: missing or wrong applied hints')
        else:
            require(not blocks, f'{stage}: unexpected hint diagnostics')
        return rows

    columns, rows = typed_rows(run('results', results), marker, null)
    require(len(rows) == 1, 'expected one aggregate row')
    record['answer'] = sha256(json.dumps([columns, rows]).encode()).hexdigest()
    raw, = run('plan', plan)
    document, = json.loads(raw)
    observed = validate_plan(document, case, hints if arm == 'full' else None)
    if not control:
        for key in ('Execution', 'Planning'):
            value = document[key + ' Time']
            require(type(value) in (int, float) and math.isfinite(value) and
                    (value > 0 if key == 'Execution' else value >= 0), f'invalid {key} Time')
            record[key.lower() + '_ms'] = value
    return observed


def run_case(execute, folder, case, library, hints, index):
    attempts, shapes, retired = [], {}, set()
    answers = set()
    for number, arm in schedule(index):
        if arm in retired:
            continue
        record = dict(round=number, arm=arm, status='ok')
        attempts.append(record)
        try:
            observed = attempt(execute, folder, case, library, hints, record)
            baseline = 'native' if arm == 'disabled' else arm
            if shapes.setdefault(baseline, observed) != observed:
                record['status'] = 'shape_mismatch'
        except StatementTimeout:
            record['status'] = 'statement_timeout'
        except subprocess.TimeoutExpired:
            record['status'] = 'client_timeout'
        except ERRORS as error:
            record.update(status='error', error=str(error))
        if 'answer' in record:
            answers.add(record['answer'])
        if len(answers) > 1:
            record['status'] = 'answer_mismatch'
            break
        if record['status'] != 'ok':
            if arm == 'disabled':
                break
            retired.add(arm)
    return summarize(attempts)


def connection(args):
    fixture.local_only()
    for name in (args.database, args.role):
        require(re.fullmatch('[a-zA-Z_][a-zA-Z_0-9-]*', name), 'expected a simple database and role')
    require(args.socket.is_absolute() and ',' not in str(args.socket) and
            (args.socket / f'.s.PGSQL.{args.port}').is_socket(), 'expected a local Unix socket')
    return [args.psql, '--host', str(args.socket), '--port', str(args.port), '--username', args.role,
            '--dbname', args.database, '--no-psqlrc', '--no-password', '--quiet', '--no-align',
            '--tuples-only', '--set=ON_ERROR_STOP=1', '--record-separator-zero', '--file=-']


def preflight(command, database, catalog):
    check_export(catalog, next(cases()).keys)
    for table in catalog['relations']:
        index, = table['indexes']
        require(table['schema'] == 'public' and table['kind'] == 'r' and index['method'] == 'btree'
                and index['kind'] == 'i' and index['ready'] and index['live'] and index['immediate']
                and not index['predicate'] and not index['expressions'] and not index['includes']
                and [key['column'] for key in index['keys']] == ['id'], 'invalid PK inventory')
    require(catalog['source']['database'] == database, 'catalog database mismatch')
    checks = [f"current_setting('{key}') = '{value}'" for key, value in {**PREFLIGHT, **SETTINGS}.items()
              if key != 'geqo']
    checks += [f"current_setting('{key}') NOT LIKE '%pg_hint_plan%'" for key in
               ('shared_preload_libraries', 'session_preload_libraries', 'local_preload_libraries')]
    checks += ['inet_server_addr() IS NULL', "current_setting('listen_addresses') = ''",
               "current_schema() = 'public'", f'current_database() = {literal(database)}']
    sql = "\\set export_schema public\nSELECT " + ' AND '.join(checks) + ';\n' + EXPORT
    output = subprocess.run(command, input=sql.encode(), capture_output=True, timeout=60, check=True).stdout
    ok, raw = output.removesuffix(b'\0').split(b'\0')
    require(ok == b't', 'wrong server or PostgreSQL profile')
    live = json.loads(raw)
    live['source']['collected_at'] = catalog['source']['collected_at']
    require(live == catalog, 'catalog does not match provisioned fixture')


class LocalAttempt:
    def __init__(self, command, exporter, database, token, visibility):
        self.command, self.exporter = command, exporter
        require(re.fullmatch('[0-9A-F]+-[0-9A-F]+-[0-9]+', token) and re.fullmatch('[0-9:,]+', visibility),
                'invalid exported snapshot')
        self.session = (BEGIN + f"SET TRANSACTION SNAPSHOT '{token}';\n"
                        "SET LOCAL statement_timeout='300s';\nSET LOCAL geqo=off;\n"
                        f"SELECT 1 / (current_database()={literal(database)} AND pg_current_snapshot()::text='{visibility}'"
                        " AND current_schema()='public' AND inet_server_addr() IS NULL)::int;\n")

    def __call__(self, script, path):
        require(self.exporter.poll() is None, 'snapshot exporter closed')
        with path.open('wb') as stream:
            proc = subprocess.run(self.command, input=script.encode(), stdout=subprocess.PIPE,
                                  stderr=stream, timeout=330)
        require(self.exporter.poll() is None, 'snapshot exporter closed')
        rows = proc.stdout.removesuffix(b'\0').split(b'\0')
        require(rows[0] == b'1', 'snapshot import not confirmed')
        if proc.returncode:
            line = script.count('\n') - 1
            timeout = rf'^psql:<stdin>:{line}: ERROR: +canceling statement due to statement timeout$'
            errors = [msg for msg in path.read_text().splitlines() if re.search(r': (ERROR|FATAL|PANIC):', msg)]
            if proc.returncode == 3 and len(errors) == 1 and re.fullmatch(timeout, errors[0]):
                raise StatementTimeout
            raise ValueError(f'psql failed ({proc.returncode})')
        return rows[1:]


@contextmanager
def snapshot(command, database, folder):
    with (folder / 'exporter.stderr').open('wb') as stream, subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stream) as proc:
        try:
            proc.stdin.write((BEGIN + 'SELECT current_database(), pg_export_snapshot(), pg_current_snapshot();\n'
                              '\\echo ready\n').encode())
            proc.stdin.flush()
            deadline = time.monotonic() + 30
            raw = bytearray()
            while b'\0' not in raw:
                remaining = max(0, deadline - time.monotonic())
                require(select.select([proc.stdout], [], [], remaining)[0], 'snapshot exporter timed out')
                chunk = os.read(proc.stdout.fileno(), 65536)
                require(chunk, 'snapshot exporter closed')
                raw.extend(chunk)
            db, token, visibility = raw.split(b'\0')[0].decode().split('|')
            require(db == database, 'wrong snapshot database')
            yield LocalAttempt(command, proc, database, token, visibility)
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()


def checked_hints(case, catalog, version, code, response):
    require(code == 0, f"planner failed: {response.get('code', 'worker_failed')}")
    require(verify(response, case.sql, version, 'dphyp', catalog) == 'full', 'not a full selection')
    comparisons = response['physical']['comparisons']
    require(type(comparisons) is int and comparisons > 0, 'expected positive physical comparisons')
    pk_names = {r['name']: r['indexes'][0]['name'] for r in catalog['relations']}
    hints = variants(case, response, pk_names=pk_names)['fixed']
    require(hints and hints == response['hints'], 'expected exact full hints')
    return hints


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('binary', 'catalog', 'library', 'psql', 'socket', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--role', required=True)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--query', action='append', help='JOB ID; repeat in execution order (default: job-v1)')
    args = parser.parse_args(argv)
    try:
        selected = list(jobs(args.query))
        args.binary = args.binary.resolve(strict=True)
        args.psql = args.psql.resolve(strict=True)
        require(args.library.is_absolute(), 'expected an absolute library path')
        args.library = args.library.resolve(strict=True)
        command = connection(args)
        require(args.catalog.stat().st_size <= 32 * 1024 * 1024, 'catalog exceeds 32 MiB')
        raw = args.catalog.read_bytes()
        catalog, version = json.loads(raw), sha256(raw).hexdigest()
        preflight(command, args.database, catalog)
        identity = dict(catalog=version, planner=digest(args.binary), psql=digest(args.psql),
                        library=digest(args.library), schedule='job-v1', queries=[name for name, _, _ in selected])
        root = fixture.external_path(args.output)
        root.mkdir(mode=0o700)
        (root / 'identity.json').write_text(json.dumps(identity, indent=2))
    except ERRORS as error:
        parser.error(str(error))
    failed = False
    for name, index, case in selected:
        folder = root / name
        folder.mkdir()
        report = dict(query=name, index=index, sql_sha256=sql_checksum(case.sql), status='planner_error')
        try:
            start = time.monotonic()
            code, response = plan(args.binary, args.catalog, case.sql, greedy=False, measured=True)
            report['advisor_ms'] = 1000 * (time.monotonic() - start)
            (folder / 'advice.json').write_text(json.dumps(response, indent=2))
            hints = checked_hints(case, catalog, version, code, response)
            report['status'] = 'fixture_error'
            with snapshot(command, args.database, folder) as execute:
                report.update(run_case(execute, folder, case, args.library, hints, index))
        except ERRORS as error:
            report['error'] = str(error)
        (folder / 'report.json').write_text(json.dumps(report, indent=2, allow_nan=False))
        failed |= report['status'] != 'paired'
        print(name, report['status'], report.get('median_ms', ''), flush=True)
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
