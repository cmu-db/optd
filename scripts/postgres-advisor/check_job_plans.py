"""Check JOB hint exports offline. Synthetic metadata tests coverage, not plan quality."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

from workload_capture import workload


SCRIPTS = Path(__file__).resolve().parents[1]
TESTS = SCRIPTS.parent / 'optd/connectors/datafusion/tests'
MEASURED_FLAGS = (
    '--estimate-missing-index-heights',
    '--bidirectional-index-probes',
    '--reverse-spilling-hash-builds',
)
PROCESS_TIMEOUT_SECONDS = 310

# Set Linux hard limits in a separate process before exec. Unlike preexec_fn,
# this is also safe when a caller has threads.
MEASURED_LAUNCHER = """
import json
import os
import resource
import sys

try:
    memory = 4 * 1024**3
    resource.setrlimit(resource.RLIMIT_AS, (memory, memory))
    resource.setrlimit(resource.RLIMIT_CPU, (305, 305))
    os.execv(sys.argv[1], sys.argv[1:])
except (OSError, ValueError):
    print(json.dumps({'code': 'measured_planner_start_failed'}))
    sys.exit(1)
"""


def synthetic_catalog():
    bundle = json.loads((TESTS / 'advisor_http/pg19.json').read_bytes())
    template = bundle['relations'].pop()
    schema = (SCRIPTS / 'job_schema_duckdb.sql').read_text()
    for table, body in re.findall(r'CREATE TABLE (\w+) \(\n(.*?)\n\);', schema, re.S):
        columns = []
        for i, line in enumerate(body.splitlines(), 1):
            name, sql_type, *_ = line.rstrip(',').split()
            kind = sql_type.split('(')[0]
            oid, typ = {'integer': (23, 'int4'), 'text': (25, 'text'), 'varchar': (1043, 'varchar')}[kind]
            columns.append(dict(template['columns'][0], name=name, attnum=i, type_oid=oid,
                                type_name=typ, formatted_type=sql_type, not_null='NOT NULL' in line,
                                typmod=int(sql_type[8:-1]) + 4 if kind == 'varchar' else -1,
                                avg_width=4 if kind == 'integer' else 24))
        bundle['relations'].append(dict(template, name=table, columns=columns, indexes=[]))
    if len(bundle['relations']) != 21:
        raise ValueError('expected the 21-table JOB schema')
    return json.dumps(bundle).encode()


def scan_hint(scan, name, relation):
    if scan['parallel_aware'] is not False:
        raise ValueError('expected a serial scan')
    if scan['method'] == 'Sequential' and 'index' not in scan:
        return f'SeqScan({name})'
    if scan['method'] != 'BTree' or scan['index_only'] is not False:
        raise ValueError('unsupported scan method')
    index = scan['index']
    if (not index or '/*' in index or '*/' in index or not index.isprintable()
            or not any(i['name'] == index and i['method'] == 'btree' and i['kind'] == 'i'
                       and i['valid'] and i['ready'] and i['live'] and i['unique']
                       and i['predicate'] is None and i['expressions'] is None
                       for i in relation['indexes'])):
        raise ValueError('invalid index for physical scan')
    quoted = index.replace('"', '""')
    return f'IndexScan({name} "{quoted}")'


def verify(response, sql, digest, search, catalog):
    """Check both hint arms against the directed physical plan and catalog indexes."""
    physical = response.get('physical', {})
    if physical.get('status') != 'selected' or physical.get('scope') != 'full':
        return 'fallback'
    bindings = [part.strip().split(' AS ') for part in sql.split(' FROM ')[1].split(' WHERE ')[0].split(',')]
    schema = catalog['source']['schema']
    relations = {r['name']: r for r in catalog['relations'] if r['schema'] == schema}
    seen = set()
    methods = []

    def visit(node, tree, alias=None):
        kind = node['kind']
        if kind == 'rename':
            # The display plan exposes the SQL alias only in the rename title.
            match = re.fullmatch(r'ρ Rename\((\w+)\)', node['title'])
            if alias is not None or not match:
                raise ValueError('invalid physical rename')
            return visit(node['input'], tree, match[1])
        if kind in ('output', 'aggregation', 'projection', 'map', 'selection'):
            return visit(node['input'], tree, alias)
        if kind != tree['kind']:
            raise ValueError('physical tree shape mismatch')
        if kind == 'scan':
            binding = tree['binding']
            index = binding['occurrence']
            table = node['table_name']
            alias = alias or table
            if (type(index) is not int or index in seen or not 0 <= index < len(bindings)
                    or table not in relations or bindings[index] != [table, alias]
                    or binding != dict(occurrence=index, query_block=0, schema=schema,
                                       table=table, alias=alias)):
                raise ValueError('scan binding mismatch')
            seen.add(index)
            name = f'"{alias}"'
            methods.append(scan_hint(node, name, relations[table]))
            return name, name
        if kind != 'join' or alias is not None or node['join_type'] != 'Inner':
            raise ValueError('unexpected physical operator')
        left, outer = visit(node['outer'], tree['outer'])
        right, inner = visit(node['inner'], tree['inner'])
        aliases = f'{outer} {inner}'
        method = {'Hash': 'HashJoin', 'NestedLoop': 'NestLoop'}[node['method']]
        methods.append(f'{method}({aliases})')
        return f'({left} {right})', aliases

    leading, _ = visit(physical['plan'], response['join_tree'])
    hints = [f'Leading({leading})', *methods]
    if (len(seen) != len(bindings) or response['hints'] != hints or response['original_sql'] != sql
            or response['catalog_version'] != digest or response['search'] != search
            or response['order_only_sql'] != f"/*+ {hints[0]} */\n{sql}"
            or response['hinted_sql'] != f"/*+ {' '.join(hints)} */\n{sql}"):
        raise ValueError('incomplete or mismatched hint export')
    return 'full'


def plan(binary, catalog, sql, greedy, *, measured=False):
    """Run an explicit planner file, without executable lookup on PATH."""
    if measured and greedy:
        raise ValueError('measured planning requires native DPhyp, not greedy')
    if measured and sys.platform != 'linux':
        raise ValueError('measured planning requires Linux hard resource limits')
    cmd = [str(Path(binary).resolve(strict=True)), catalog]
    env = None
    if measured:
        env = dict(os.environ, RAYON_NUM_THREADS='2', TOKIO_WORKER_THREADS='2')
        cmd = [sys.executable, '-I', '-c', MEASURED_LAUNCHER, *cmd, *MEASURED_FLAGS]
    elif greedy:
        cmd.append('--greedy')

    deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, env=env) as proc:
        try:
            data = sql.encode()
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    timeout = remaining if measured else min(0.25, remaining)
                    stdout, _ = proc.communicate(data, timeout=timeout)
                    if proc.returncode < 0 or (proc.returncode and not stdout):
                        return proc.returncode, {'code': 'worker_failed'}
                    return proc.returncode, json.loads(stdout)
                except subprocess.TimeoutExpired:
                    data = None
                    if measured or (remaining := deadline - time.monotonic()) <= 0:
                        break
                    # Only smoke mode samples RSS. Bound the sample by the same deadline.
                    try:
                        rss = subprocess.run(['ps', '-o', 'rss=', '-p', str(proc.pid)],
                                             capture_output=True, timeout=min(2, remaining)).stdout.strip()
                    except subprocess.TimeoutExpired:
                        continue
                    if rss and int(rss) > 4 * 1024 * 1024:
                        return 1, {'code': 'rss_exhausted'}
            return 1, {'code': 'process_timeout'}
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def job_queries(names=()):
    """Return the canonical benchmark SQL, without inserting a newline at EOF."""
    queries = workload('job-imdb')
    names = set(names)
    unknown = names - queries.keys()
    if unknown:
        raise ValueError(f'unknown JOB queries: {", ".join(sorted(unknown))}')
    return {name: sql for name, (sql, _) in queries.items() if not names or name in names}


def check(binary, catalog, greedy, queries=(), *, measured=False):
    statements = job_queries(queries)
    if catalog.stat().st_size > 32 * 1024 * 1024:
        raise ValueError('catalog exceeds 32 MiB')
    raw = catalog.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    bundle = json.loads(raw)
    search = 'greedy' if greedy else 'dphyp'
    print('search', search, 'measured', measured, 'catalog_sha256', digest, flush=True)
    counts = collections.Counter()
    for name, sql in statements.items():
        try:
            returncode, response = plan(binary, catalog, sql, greedy, measured=measured)
            if returncode:
                status = 'error:' + response.get('code', 'worker_failed')
            else:
                status = verify(response, sql, digest, search, bundle)
            print(name, status, response.get('physical', {}).get('comparisons', '-'), flush=True)
        except (ValueError, KeyError, TypeError, IndexError, subprocess.TimeoutExpired) as error:
            status = 'error'
            print(name, status, str(error), flush=True)
        counts[status] += 1
    print('summary', dict(counts))
    return counts['full'] != len(statements)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--greedy', action='store_true', help='separate heuristic arm; default is DPhyp')
    mode.add_argument('--measured', action='store_true', help='enable the three physical opt-ins with Linux hard limits')
    parser.add_argument('--query', action='append', default=[], metavar='NAME', help='check one JOB query; repeat for more')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--catalog', type=Path)
    source.add_argument('--synthetic', action='store_true')
    args = parser.parse_args()
    if args.measured and sys.platform != 'linux':
        parser.error('--measured requires Linux hard resource limits')
    if args.catalog:
        return check(args.binary, args.catalog, args.greedy, args.query, measured=args.measured)
    with tempfile.TemporaryDirectory() as temp:
        catalog = Path(temp) / 'synthetic.json'
        catalog.write_bytes(synthetic_catalog())
        return check(args.binary, catalog, args.greedy, args.query, measured=args.measured)


if __name__ == '__main__':
    raise SystemExit(main())
