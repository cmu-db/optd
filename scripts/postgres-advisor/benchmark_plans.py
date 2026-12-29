"""Validate A4 hint syntax, pg_hint_plan diagnostics and actual EXPLAIN trees."""

import json
import re
import subprocess
import tempfile

IDENT = r'"([a-z_][a-z_0-9]*)"'
JOINS = {'Hash Join': 'HashJoin', 'Nested Loop': 'NestLoop', 'Merge Join': 'MergeJoin'}
SHAPE = ('Node Type', 'Join Type', 'Strategy', 'Partial Mode', 'Parallel Aware',
         'Workers Planned', 'Relation Name', 'Alias', 'Index Name', 'Index Cond',
         'Scan Direction', 'Parent Relationship',
         'Hash Cond', 'Merge Cond', 'Join Filter', 'Filter', 'Sort Key', 'Group Key')


def variants(case, response, *, pk_names=None):
    if case.suite == 'tpch' and response['physical']['status'] != 'unsupported':
        raise ValueError('Q3 must be an unsupported physical fallback control')
    return validate_hints(case, response, pk_names=pk_names)


def validate_hints(case, response, *, pk_names=None):
    """Check directed and physical hints independent of the historical pilot's Q3 policy."""
    hints = response['hints']
    status = response['physical']['status']
    if status not in ('selected', 'unsupported', 'budget_exhausted'):
        raise ValueError('unknown physical decision')
    arms = {'native': [], 'leading': None, 'fixed': None}
    if hints == []:
        return arms
    aliases = case.bindings
    if (not isinstance(hints, list) or len(hints) > 2 * len(aliases)
            or not all(isinstance(h, str) and len(h) <= 512 for h in hints)):
        raise ValueError('expected bounded advisor hints')
    leading = hints[0]
    tree = re.sub(IDENT, '#', leading)
    while '(# #)' in tree:
        tree = tree.replace('(# #)', '#')
    if (tree != 'Leading(#)' or '#' in leading
            or sorted(re.findall(IDENT, leading)) != sorted(aliases)):
        raise ValueError('expected one directed Leading tree')
    arms['leading'] = [leading]
    if len(hints) == 1:
        return arms
    scans = []
    groups = set()
    for hint in hints[1:]:
        names = re.findall(IDENT, hint)
        if re.fullmatch(rf'SeqScan\({IDENT}\)', hint):
            scans.append(names[0])
        elif re.fullmatch(rf'IndexScan\({IDENT} {IDENT}\)', hint):
            table = aliases.get(names[0])
            index = pk_names.get(table) if pk_names is not None else f'{table}_pkey'
            if table is None or names[1] != index:
                raise ValueError('unexpected primary key')
            scans.append(names[0])
        elif (re.fullmatch(rf'(?:HashJoin|NestLoop)\({IDENT}(?: {IDENT})+\)', hint)
              and set(names) <= aliases.keys() and len(set(names)) == len(names)):
            groups.add(frozenset(names))
        else:
            raise ValueError(f'unsupported advisor hint: {hint!r}')
    if status != 'selected' or sorted(scans) != sorted(aliases) or len(groups) != len(aliases) - 1:
        raise ValueError('inconsistent physical hints')
    arms['fixed'] = hints
    return arms


def used_hints(notices, hints):
    if not hints:
        return True
    blocks = notices.split('pg_hint_plan:\nused hint:\n')[1:]
    # pg_hint_plan sorts join relation sets, but preserves directed Leading trees.
    expected = []
    for hint in hints:
        method = hint.split('(')[0]
        if method in JOINS.values():
            hint = method + '(' + ' '.join(sorted(re.findall(IDENT, hint))) + ')'
        expected.append(hint.replace('"', ''))
    expected.sort()
    for block in blocks:
        used, marker, rest = block.partition('not used hint:\nduplication hint:\nerror hint:')
        if not marker or sorted(used.splitlines()) != expected or rest.split('\n\n')[0].strip():
            return False
    return bool(blocks)


def shape(node):
    return [{k: node[k] for k in SHAPE if k in node}, *map(shape, node.get('Plans', []))]


def inspect(plan, hints, bindings):
    observed = set()
    workers = []
    scans = {}

    def visit(node):
        kind = node['Node Type']
        if 'Workers Planned' in node:
            workers.append([node['Workers Planned'], node.get('Workers Launched')])
        if 'Alias' in node:
            alias = node['Alias']
            scans[alias] = node.get('Relation Name')
            if kind == 'Seq Scan':
                observed.add(f'SeqScan("{alias}")')
            if kind == 'Index Scan':
                observed.add(f'IndexScan("{alias}" "{node["Index Name"]}")')
            return f'"{alias}"'
        children = [visit(child) for child in node.get('Plans', [])]
        if len(children) == 1:
            return children[0]
        if kind not in JOINS or len(children) != 2:
            return '?'
        order = f'({children[0]} {children[1]})'
        observed.add((JOINS[kind], frozenset(re.findall(IDENT, order))))
        return order

    observed.add(f'Leading({visit(plan)})')
    missing = []
    for hint in hints:
        method = hint.split('(')[0]
        key = (method, frozenset(re.findall(IDENT, hint))) if method in JOINS.values() else hint
        if key not in observed:
            missing.append(hint)
    if scans != bindings:
        missing.append('relation bindings')
    return missing, workers


def attempt(psql, library, case, hints, phase, planned=None):
    explain = {'plan': 'EXPLAIN (VERBOSE, SETTINGS, FORMAT JSON)', 'verify': '', 'warmup': '',
               'trial': 'EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON)'}
    enabled = 'on' if hints else 'off'
    comment = '/*+ ' + ' '.join(hints) + ' */' if hints else ''
    sql = f"""LOAD '{str(library).replace("'", "''")}';
BEGIN READ ONLY;
SET LOCAL statement_timeout='45s';
SET LOCAL pg_hint_plan.enable_hint={enabled};
SET LOCAL pg_hint_plan.debug_print={enabled};
SET LOCAL pg_hint_plan.message_level=notice;
{explain[phase]}
{comment}
{case.sql}
ROLLBACK;
"""
    with tempfile.TemporaryFile() as stream:
        try:
            rows = psql(sql, stderr=stream)
        except subprocess.CalledProcessError:
            rows = None
        stream.seek(0)
        notices = stream.read().decode(errors='replace')
    record = {'status': 'ok', 'diagnostics': notices}
    if rows is None:
        record['status'] = 'timeout' if 'statement timeout' in notices else 'error'
        return record
    record['used'] = used_hints(notices, hints)
    if not record['used']:
        record['status'] = 'ignored_hint'
    if not explain[phase]:
        record['rows'] = rows
        if rows != case.expected:
            record['status'] = 'result_mismatch'
        return record
    document, = json.loads(rows[0])
    node = document['Plan']
    record['explain'] = document
    record['unmatched'], record['workers'] = inspect(node, hints, case.bindings)
    if record['unmatched'] or (planned is not None and shape(node) != planned):
        record['status'] = 'plan_mismatch'
    if phase == 'trial':
        record['worker_shortfall'] = any(launched is None or launched < requested
                                         for requested, launched in record['workers'])
        if record['worker_shortfall'] and record['status'] == 'ok':
            record['status'] = 'worker_shortfall'
    return record
