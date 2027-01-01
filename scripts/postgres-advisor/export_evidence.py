"""Project a reviewed, single-case PG19 evidence envelope to offline web JSON."""

import argparse
from dataclasses import replace
import hashlib
import json
import math
from pathlib import Path
from statistics import median

from benchmark_plans import JOINS, shape, used_hints, validate_hints
from comparison_replay import check_directed, hint_blocks
from web_check import SERIAL_HINT, walk
from workload_capture import dataset, sql_checksum, workload
from workload_pack import is_sha, require

CASES = {'job-imdb': '11c', 'tpch-sf0.1': 'q3', 'tpch-sf1': 'q3'}
JOB = {'cn': 'company_name', 'ct': 'company_type', 'k': 'keyword', 'lt': 'link_type',
       'mc': 'movie_companies', 'mk': 'movie_keyword', 'ml': 'movie_link', 't': 'title'}
ARMS = ('native', 'leading', 'fixed')
EXCLUSIONS = ('timeout', 'worker_shortfall', 'plan_mismatch', 'ignored_hint',
              'result_mismatch', 'error', 'missing')
OPERATORS = {'Seq Scan', 'Index Scan', 'Index Only Scan', 'Hash Join', 'Nested Loop',
             'Merge Join', 'Hash', 'Aggregate', 'Sort', 'Incremental Sort', 'Gather',
             'Gather Merge', 'Materialize', 'Memoize', 'Limit', 'Result'}


def number(value):
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
            'invalid measurement')
    return value


def project_plan(root, bindings):
    nodes = []

    def visit(node, depth):
        require(len(nodes) < 512 and depth <= 64, 'oversized PG plan')
        operator = node['Node Type']
        alias, index = node.get('Alias'), node.get('Index Name')
        require(operator in OPERATORS, 'unsupported PG operator')
        if operator.endswith(' Scan'):
            require(alias in bindings and node['Relation Name'] == bindings[alias], 'unexpected scan')
        else:
            require(alias is None, 'unexpected alias')
        if operator in ('Index Scan', 'Index Only Scan'):
            require(index == bindings[alias] + '_pkey', 'unexpected index')
        else:
            require(index is None, 'unexpected index')
        children = node.get('Plans', [])
        arity = 0 if alias else 2 if operator in JOINS else 1
        require(isinstance(children, list) and len(children) == arity, 'unexpected PG children')
        current = dict(id=len(nodes), operator=operator, alias=alias, index=index,
                       plan_rows=number(node['Plan Rows']) if 'Plan Rows' in node else None,
                       actual_rows=number(node['Actual Rows']), actual_loops=number(node['Actual Loops']))
        nodes.append(current)
        current['children'] = [visit(child, depth + 1) for child in children]
        return current['id']

    return dict(root_id=visit(root, 1), nodes=nodes)


def unique_keys(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'duplicate JSON field')
    return result


def protocol(data):
    source = data['protocol']
    control, warmup = source['control_slot'], source['warmup_slots']
    measured, minimum = source['measurement_slots'], source['minimum_matched']
    require(isinstance(warmup, list) and isinstance(measured, list)
            and type(minimum) is int and 0 < minimum <= len(measured) <= 100,
            'invalid sample protocol')
    namespace = source.get('warmup_namespace')
    require(all(type(n) is int for n in warmup + measured), 'invalid slot ID')
    if data['pack_id'] == 'job-imdb':
        require(namespace == 'shared' and type(control) is int and control == 0
                and warmup == [1] and measured == [2, 3, 4] and minimum == 3,
                'unexpected JOB protocol')
    else:
        require(namespace == 'separate' and control is None and warmup == [1, 2]
                and measured == [1, 2, 3, 4, 5, 6] and minimum == 6, 'unexpected Q3 protocol')
    return dict(control_slot=control, warmup_namespace=namespace, warmup_slots=warmup,
                measurement_slots=measured, minimum_matched=minimum)


def checked_advice(data, case):
    advice, report = data['advice'], data['report']
    upload = data['case_id'] == 'q3'
    sql = advice['original_sql']
    require(sql in (case.sql, case.sql + '\n') and data['sql_sha256'] == sql_checksum(sql),
            'noncanonical SQL or changed bytes')
    version = ('upload-' if upload else '') + data['catalog_sha256']
    require(advice['catalog_version'] == version
            and data['planner_kind'] == ('advisor' if upload else 'benchmark'), 'advice identity mismatch')
    scope = advice['physical']['scope']
    require(scope == ('join_subtree' if upload else 'full'), 'inconsistent physical advice')
    requested = advice['hints']
    if upload:
        require(requested[-1:] == [SERIAL_HINT], 'expected a serial Q3 upload')
    methods = requested[:-1] if upload else requested
    checked = validate_hints(case, dict(advice, hints=methods))
    require(checked['fixed'] == methods, 'expected physical hints')
    hints = {'native': [], 'fixed': requested}
    require(report['arms'] == hints and report['skipped'] == {'leading': 'not_run'},
            'unexpected benchmark hints')
    comment, _, body = advice['hinted_sql'].partition('\n')
    require(body == sql and comment == '/*+ ' + ' '.join(requested) + ' */',
            'unexpected hint comment or SQL')
    require(report['parity'] == ('typed_receipt' if upload else 'result_check'), 'missing result parity')
    return hints, methods, comment


def measurements(report, slots, hints, methods, bindings):
    require(len(report['rounds']) == len(slots), 'incomplete measurement slots')
    matched, excluded = [], []
    samples, shapes = {}, {}
    for index, batch in zip(slots, report['rounds']):
        require(type(batch['slot']) is int and batch['slot'] == index
                and batch.keys() <= {'slot', *hints}, 'unexpected slot or trial arm')
        statuses = [batch[name]['status'] if name in batch else 'missing' for name in hints]
        require(all(s == 'ok' or s in EXCLUSIONS for s in statuses), 'invalid trial status')
        if any(s != 'ok' for s in statuses):
            excluded.append(dict(round=index, reason=next(s for s in statuses if s != 'ok')))
            continue
        for name in hints:
            trial = batch[name]
            blocks = hint_blocks(trial['diagnostics'])
            require(used_hints(trial['diagnostics'], hints[name]) if hints[name] else not any(blocks),
                    'unexpected hint usage')
            document, = trial['explain']
            plan = document['Plan']
            number(document['Execution Time'])
            projected = project_plan(plan, bindings)
            check_directed(plan, methods if name == 'fixed' else [], hints[name], bindings)
            require(all(n.get('Workers Planned') == n.get('Workers Launched')
                        for n in walk(plan)), 'worker shortfall')
            signature = shape(plan)
            require(shapes.setdefault(name, signature) == signature, 'plan drift')
            samples.setdefault(name, projected)
        matched.append((index, batch))
    return matched, excluded, samples


def export(raw, expected_sha256):
    require(hashlib.sha256(raw).hexdigest() == expected_sha256, 'source digest mismatch')
    data = json.loads(raw, object_pairs_hook=unique_keys)
    require(type(data['version']) is int and data['version'] == 1 and data['batch_status'] == 'complete'
            and is_sha(data['source_manifest_sha256']), 'expected a verified completed batch')
    pack, query = data['pack_id'], data['case_id']
    require(pack in CASES and query == CASES[pack], 'unexpected case')
    _, case = dataset(pack)
    if pack == 'job-imdb':
        case = replace(case, bindings=JOB, sql=workload(pack)[query][0])
    require(data['pg_version'] == '19.0' and is_sha(data['catalog_sha256'])
            and is_sha(data['planner_sha256']), 'invalid provenance')
    provenance = {key: data[key] for key in ('sql_sha256', 'catalog_sha256', 'planner_sha256',
                                             'planner_kind', 'pg_version')}
    provenance['source_sha256'] = expected_sha256
    provenance['protocol'] = protocol(data)
    hints, methods, comment = checked_advice(data, case)
    slots = provenance['protocol']['measurement_slots']
    matched, excluded, samples = measurements(data['report'], slots, hints, methods, case.bindings)
    enough = len(matched) >= provenance['protocol']['minimum_matched']
    arms = {}
    for name in ARMS:
        status = 'not_run' if name == 'leading' else 'measured' if enough else 'unverified'
        trials = []
        if status == 'measured':
            trials = [dict(round=i, execution_ms=batch[name]['explain'][0]['Execution Time'])
                      for i, batch in matched]
        arm = dict(status=status, matched_rounds=len(trials), trials=trials,
                   execution_median_ms=None, hint_comment=None, sample_round=None, pg_plan=None)
        if status == 'measured':
            elapsed = median(t['execution_ms'] for t in trials)
            arm.update(execution_median_ms=number(elapsed), hint_comment=comment if name == 'fixed' else None,
                       sample_round=matched[0][0], pg_plan=samples[name])
        arms[name] = arm
    noise = data.get('noise', 'unknown')
    require(noise in ('quiet', 'noisy', 'unknown'), 'invalid noise flag')
    return dict(version=1, pack_id=pack, case_id=query, provenance=provenance, noise=noise,
                selected=dict(scope=data['advice']['physical']['scope'], plan_dag=None),
                arms=arms, excluded_rounds=excluded)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    parser.add_argument('--sha256', required=True, help='independently reviewed envelope digest')
    args = parser.parse_args()
    try:
        result = export(args.source.read_bytes(), args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
        parser.error('invalid or unverified historical evidence')
    print(json.dumps(result, allow_nan=False, sort_keys=True))


if __name__ == '__main__':
    main()
