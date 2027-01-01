"""Verify baseline upload advice and its actual PostgreSQL execution."""

from collections import Counter
from decimal import Decimal
from hashlib import sha256
import json
import re
import secrets

from benchmark_inputs import digest
from benchmark_plans import IDENT, JOINS, inspect, shape, used_hints, variants
from web_check import EXPLAIN, atomic_output, literal, post_upload, require, walk, write_bytes
from workload_pack import SERIAL_HINT

SEPARATOR = '\x1f'
SECTIONS = ['used hint:', 'not used hint:', 'duplication hint:', 'error hint:']


def checked_hints(reply, verified):
    case = verified.case
    require(reply['original_sql'] == case.sql and reply['history']['enabled'] is False
            and reply['catalog_version'] == 'upload-' + sha256(verified.catalog.strip(b' \r\n\t')).hexdigest(),
            'upload reply changed the SQL or catalog, or enabled history')
    physical = reply['physical']
    hints = reply['hints']
    full = verified.record['expected_scope'] == 'full'
    if full:
        require(physical['status'] == 'selected' and physical.get('scope', 'full') == 'full'
                and 'root_unsupported_reason' not in physical
                and isinstance(physical.get('plan'), dict) and physical['plan']
                and isinstance(hints, list) and hints and hints[-1] == SERIAL_HINT,
                'expected a full physical plan with the serial hint')
    else:
        reason = physical.get('reason')
        require(physical['status'] == 'unsupported' and 'scope' not in physical and 'plan' not in physical
                and 'root_unsupported_reason' not in physical and isinstance(reason, str) and reason
                and isinstance(hints, list) and len(hints) == 1,
                'expected an explicit Leading-only fallback')
    shape_hints = hints[:-1] if full else hints
    names = {table: pk['name'] for table, pk in verified.manifest['pk_indexes'].items()}
    arms = variants(case, dict(reply, hints=shape_hints), pk_names=names)
    require(arms['fixed' if full else 'leading'] == shape_hints, 'upload hints do not match the required scope')
    require(reply['hinted_sql'] == '/*+ ' + ' '.join(hints) + ' */\n' + case.sql,
            'upload SQL is not the canonical query with the exact allowed hint comment')
    return shape_hints


def typed_rows(records, marker, null):
    stop = records.index(marker)
    columns = [line.decode().split(SEPARATOR) for line in records[:stop]]
    require(columns and all(len(column) == 2 and all(column) for column in columns),
            'invalid PostgreSQL column names or types')
    rows = []
    for record in records[stop + 1:]:
        values = record.split(SEPARATOR.encode())
        require(len(values) == len(columns), 'ambiguous PostgreSQL result delimiter')
        row = []
        for value, (_, kind) in zip(values, columns):
            if value == null:
                row.append(None)
            elif kind == 'numeric' or kind.startswith('numeric('):
                # Remove insignificant zeros without applying the Decimal context's rounding.
                text = format(Decimal(value.decode()), 'f')
                row.append(text.rstrip('0').rstrip('.') if '.' in text else text)
            else:
                row.append(value.decode())
        rows.append(json.dumps(row, ensure_ascii=False, separators=(',', ':')))
    return columns, rows


def same_results(native, observed, *, ordered):
    native_columns, native_rows = native
    columns, rows = observed
    return columns == native_columns and (rows == native_rows if ordered else Counter(rows) == Counter(native_rows))


def hint_blocks(notes):
    chunks = notes.split('pg_hint_plan:\n')[1:]
    blocks = []
    for chunk in chunks:
        lines = chunk.split('\n\n', 1)[0].splitlines()
        require(lines and lines[0] == SECTIONS[0] and [line for line in lines if line in SECTIONS] == SECTIONS,
                'ambiguous hint diagnostics')
        end = lines.index(SECTIONS[1])
        require(lines[end:] == SECTIONS[1:], 'hint diagnostics contain unused, duplicate, or erroneous hints')
        blocks.append(lines[1:end])
    require(notes.count('pg_hint_plan:') == len(chunks)
            and sum(line.strip() in SECTIONS for line in notes.splitlines()) == len(chunks) * len(SECTIONS),
            'ambiguous hint diagnostics')
    return blocks


def verify_diagnostics(folder, arm, *, hints=None):
    checksums = {}
    for name, statement in [('results', 'SELECT'), ('plan', 'EXPLAIN')]:
        path = folder / f'{arm}.{name}.stderr'
        raw = path.read_bytes()
        notes = raw.decode()
        blocks = hint_blocks(notes)
        if hints is None:
            require(not any(blocks), f'disabled control applied hints during {statement}')
        elif blocks or statement == 'EXPLAIN':
            require(used_hints(notes, hints), f'upload {statement} did not report the exact applied hints')
        checksums[path.name] = sha256(raw).hexdigest()
    return checksums


def check_execution(plan):
    for node in walk(plan):
        if node['Node Type'].endswith(' Scan') or node['Node Type'] in JOINS:
            loops = node.get('Actual Loops')
            require(type(loops) is int and loops > 0, 'a scan or join did not execute')
        if 'Workers Planned' in node:
            require(node.get('Workers Launched') == node['Workers Planned'], 'parallel worker shortfall')


def check_directed(plan, shape_hints, hints, bindings, *, probe_equalities=None):
    missing, _ = inspect(plan, shape_hints, bindings)
    require(not missing, f'executed plan does not match directed hints: {missing}')
    nodes = list(walk(plan))
    aliases = Counter(n['Alias'] for n in nodes if 'Alias' in n)
    require(aliases == Counter(bindings.keys()) and
            all(n.get('Schema') == 'public' for n in nodes if 'Alias' in n), 'unexpected scan bindings')
    if SERIAL_HINT in hints:
        require(not any(n.get('Parallel Aware') or 'Workers Planned' in n or
                        n['Node Type'] in ('Gather', 'Gather Merge') for n in nodes), 'advertised serial plan ran parallel')
    indexes = dict(re.fullmatch(rf'IndexScan\({IDENT} {IDENT}\)', hint).groups()
                   for hint in shape_hints if hint.startswith('IndexScan('))

    def visit(node, outer):
        alias = node.get('Alias')
        if alias in indexes:
            condition = node.get('Index Cond', '')
            require(condition and node.get('Scan Direction') == 'Forward', 'expected a forward PK index condition')
            if probe_equalities is not None:
                probe = re.fullmatch(rf'\({re.escape(alias)}\.id = (\w+)\.(\w+)\)', condition)
                require(probe and probe[1] in outer and
                        frozenset((f'{alias}.id', f'{probe[1]}.{probe[2]}')) in probe_equalities,
                        'expected a PK equality with a visible outer column from the query')
                return
            without_literals = re.sub(r"'(?:''|[^'])*'", '', condition)
            require(not outer or any(re.search(rf'(?<![\w."])(?:"{a}"|{a})\s*\.', without_literals) for a in outer),
                    'inner PK probe did not reference an outer alias')
        children = node.get('Plans', [])
        if node['Node Type'] in JOINS:
            left, right = children
            require((left.get('Parent Relationship'), right.get('Parent Relationship')) == ('Outer', 'Inner'),
                    'incorrect outer/inner plan edges')
            visible = {n['Alias'] for n in walk(left) if 'Alias' in n} if node['Node Type'] == 'Nested Loop' else set()
            visit(left, outer)
            visit(right, outer | visible)
        else:
            for child in children:
                visit(child, outer)

    visit(plan, set())


def arm_scripts(query, library=None, *, enabled=True, explain=EXPLAIN,
                session="SET statement_timeout='45s';\nBEGIN READ ONLY;\n"):
    """Build separate typed SELECT and actual-plan scripts for the same session settings."""
    if library is not None:
        session = (f'LOAD {literal(library)};\n' + session
                   + f'SET LOCAL pg_hint_plan.enable_hint={"on" if enabled else "off"};\n'
                   + 'SET LOCAL pg_hint_plan.debug_print=on;\nSET LOCAL pg_hint_plan.message_level=notice;\n')
    marker, null = ('columns_' + secrets.token_hex(16), 'null_' + secrets.token_hex(16))
    describe = query.rstrip().removesuffix(';')
    script = (session + f"\\pset fieldsep '{SEPARATOR}'\n\\pset null '{null}'\n{describe}\n\\gdesc\n"
              + f"SELECT '{marker}';\n{query}\nROLLBACK;\n")
    return script, session + explain + '\n' + query + '\nROLLBACK;\n', marker.encode(), null.encode()


def run_arm(psql, folder, arm, query, library=None, *, enabled=True):
    script, explain_script, marker, null = arm_scripts(query, library, enabled=enabled)
    with atomic_output(folder / f'{arm}.results.stderr') as staged, staged.open('wb') as stream:
        records = psql(script, stderr=stream, raw=True)
    results = typed_rows(records, marker, null)
    notes = folder / f'{arm}.plan.stderr'
    with atomic_output(notes) as staged, staged.open('wb') as stream:
        raw, = psql(explain_script, stderr=stream, raw=True)
    write_bytes(folder / f'{arm}.plan.json', raw)
    explain, = json.loads(raw)
    plan = explain['Plan']
    check_execution(plan)
    return results, plan


def compare(psql, folder, address, verified, evidence):
    query, catalog = verified.case.sql, verified.catalog
    for label, sql in [('negative', '/*+ SeqScan(x) */\n' + query), ('upload', query)]:
        request, response = (folder / f'{label}-request.json', folder / f'{label}-response.json')
        status = post_upload(address, request, response, sql, catalog, curl=verified.tools['curl'])
        evidence[label] = {'http_status': int(status), 'request_sha256': digest(request),
                           'response_sha256': digest(response)}
        reply = json.loads(response.read_bytes())
        if label == 'negative':
            require(status == '422' and reply.get('code') == 'existing_hints' and 'hinted_sql' not in reply
                    and reply['history']['enabled'] is False, 'advisor did not reject the pre-hinted upload')
        else:
            require(status == '200', f'upload returned HTTP {status}')
    shape_hints = checked_hints(reply, verified)
    hints, hinted = reply['hints'], reply['hinted_sql']
    evidence.update(physical_scope=verified.record['expected_scope'], hints=hints,
                    physical_reason=reply['physical'].get('reason'), catalog_version=reply['catalog_version'])
    write_bytes(folder / 'hinted.sql', hinted.encode())
    library = verified.tools['hint_library']
    native, native_plan = run_arm(psql, folder, 'native', query)
    uploaded, upload_plan = run_arm(psql, folder, 'upload', hinted, library)
    evidence['upload']['diagnostics_sha256'] = verify_diagnostics(folder, 'upload', hints=hints)
    check_directed(upload_plan, shape_hints, hints, verified.case.bindings)
    disabled, disabled_plan = run_arm(psql, folder, 'disabled', hinted, library, enabled=False)
    disabled_diagnostics = verify_diagnostics(folder, 'disabled')
    ordered = verified.record['case_id'] == 'q3'
    require(same_results(native, uploaded, ordered=ordered), 'upload typed results differ from native')
    require(same_results(native, disabled, ordered=ordered), 'disabled typed results differ from native')
    columns, rows = native
    evidence['results'] = {'equal': True, 'ordered': ordered, 'columns': columns, 'rows': len(rows),
                           'sha256': sha256(json.dumps([columns, rows if ordered else sorted(rows)]).encode()).hexdigest()}
    evidence['plans'] = {arm: digest(folder / f'{arm}.plan.json') for arm in ('native', 'upload', 'disabled')}
    evidence['upload_shape_matches_native'] = shape(upload_plan) == shape(native_plan)
    evidence['disabled_control'] = {'results_equal': True, 'hints_used': False,
                                    'diagnostics_sha256': disabled_diagnostics,
                                    'shape_matches_upload': shape(disabled_plan) == shape(upload_plan)}
