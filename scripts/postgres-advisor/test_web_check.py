"""Offline checks of the PG19 web probe's upload contract."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import web_check as web


HINTS = ['Leading(("e" "l"))', 'SeqScan("e")', 'IndexScan("l" "probe_lookup_pkey")',
         'NestLoop("e" "l")']
FULL = {'status': 'selected', 'scope': 'full', 'plan': {'kind': 'join'}}
SUBTREE = dict(FULL, scope='join_subtree', root_unsupported_reason='sort')
UNSUPPORTED = {'status': 'unsupported', 'reason': 'non-equality join'}


class WebProbeTest(unittest.TestCase):
    def setUp(self):
        self.probe = replace(web.job_case(), sql=web.PROBE, bindings=web.BINDINGS)
        self.sorted = replace(self.probe, sql=web.SORTED_PROBE)
        self.fallback = replace(self.probe, sql=web.FALLBACK)

    def test_probe_scopes(self):
        for case, physical in [(self.probe, FULL), (self.sorted, SUBTREE)]:
            self.assertEqual(web.checked_hints(case, dict(physical=physical, hints=HINTS)), HINTS)
        reply = dict(physical=UNSUPPORTED, hints=HINTS[:1])
        self.assertEqual(web.checked_hints(self.fallback, reply), HINTS[:1])
        with self.assertRaises(ValueError):
            web.checked_hints(self.sorted, reply)

    def test_postgres_can_choose_workers_without_changing_hints(self):
        scan = {'Node Type': 'Seq Scan', 'Alias': 't', 'Relation Name': 't', 'Parallel Aware': True}
        gather = {'Node Type': 'Gather', 'Workers Planned': 3, 'Workers Launched': 2,
                  'Parallel Aware': False, 'Plans': [scan]}
        self.assertEqual(web.check_plan(gather, ['SeqScan("t")'], {'t': 't'}),
                         {'gathers': [[3, 2]], 'parallel_aware': ['Seq Scan']})

    def test_sorted_probe_rejects_full_plan_claim(self):
        with self.assertRaisesRegex(ValueError, 'scope'):
            web.checked_hints(self.sorted, dict(physical=FULL, hints=HINTS))

    def exercise_sorted(self, condition, loops):
        outer = {'Node Type': 'Seq Scan', 'Alias': 'e', 'Relation Name': 'probe_event',
                 'Parent Relationship': 'Outer', 'Actual Rows': 4, 'Actual Loops': 2}
        inner = {'Node Type': 'Index Scan', 'Alias': 'l', 'Relation Name': 'probe_lookup',
                 'Parent Relationship': 'Inner', 'Index Name': 'probe_lookup_pkey',
                 'Index Cond': condition, 'Actual Loops': loops}
        join = {'Node Type': 'Nested Loop', 'Plans': [outer, inner]}
        plan = {'Node Type': 'Gather Merge', 'Workers Planned': 2, 'Workers Launched': 1,
                'Plans': [{'Node Type': 'Sort', 'Plans': [join]}]}
        for node in web.walk(plan):
            node['Parallel Aware'] = node is outer
        hinted = '/*+ ' + ' '.join(HINTS) + ' */\n' + web.SORTED_PROBE
        reply = dict(physical=SUBTREE, hints=HINTS, hinted_sql=hinted)
        with TemporaryDirectory() as tmp, patch('web_check.submit', return_value=reply), \
                patch('web_check.used_hints', return_value=True), \
                patch('web_check.execute', return_value=(web.PROBE_ROWS, plan, '')) as execute:
            web.exercise(None, '', Path(tmp) / 'sorted', replace(self.sorted, expected=web.PROBE_ROWS), b'{}', None)
            self.assertEqual(execute.call_count, 2)

    def test_sorted_probe_checks_parameterized_index_loops(self):
        self.exercise_sorted('(l.id = e.lookup_id)', 8)
        for condition, loops in [('(l.id = 10)', 8), ('(l.id = e.lookup_id)', 1)]:
            with self.subTest(condition=condition, loops=loops), self.assertRaisesRegex(ValueError, 'outer-key'):
                self.exercise_sorted(condition, loops)

    def test_mismatched_advice(self):
        for case, physical, hints in [
            (self.probe, SUBTREE, HINTS),
            (self.sorted, dict(SUBTREE, root_unsupported_reason=''), HINTS),
            (self.sorted, dict(SUBTREE, plan={'kind': 'sort'}), HINTS),
            (self.sorted, SUBTREE, HINTS[:-1]),
            (self.sorted, SUBTREE, HINTS[:3] + ['HashJoin("e" "l")']),
            (self.sorted, SUBTREE, HINTS + ['Set(max_parallel_workers_per_gather 0)']),
            (self.probe, FULL, HINTS + ['Set(max_parallel_workers_per_gather 2)']),
            (self.probe, FULL, HINTS + ['Parallel(e 2 hard)']),
            (self.sorted, SUBTREE, ['Leading(("l" "e"))'] + HINTS[1:]),
            (self.fallback, dict(UNSUPPORTED, scope='join_subtree'), HINTS[:1]),
            (self.fallback, UNSUPPORTED, HINTS),
        ]:
            with self.subTest(physical=physical, hints=hints), self.assertRaises(ValueError):
                web.checked_hints(case, dict(physical=physical, hints=hints))
