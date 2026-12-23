"""Offline checks of the PG19 web probe's upload contract."""

from dataclasses import replace
import unittest

import web_check as web


HINTS = ['Leading(("e" "l"))', 'SeqScan("e")', 'IndexScan("l" "probe_lookup_pkey")',
         'NestLoop("e" "l")', web.SERIAL_HINT]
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
            self.assertEqual(web.checked_hints(case, dict(physical=physical, hints=HINTS)), HINTS[:-1])
        reply = dict(physical=UNSUPPORTED, hints=HINTS[:1])
        self.assertEqual(web.checked_hints(self.fallback, reply), HINTS[:1])
        with self.assertRaises(ValueError):
            web.checked_hints(self.sorted, reply)

    def test_sorted_probe_rejects_full_plan_claim(self):
        with self.assertRaisesRegex(ValueError, 'scope'):
            web.checked_hints(self.sorted, dict(physical=FULL, hints=HINTS))

    def test_mismatched_advice(self):
        for case, physical, hints in [
            (self.probe, SUBTREE, HINTS),
            (self.sorted, dict(SUBTREE, root_unsupported_reason=''), HINTS),
            (self.sorted, dict(SUBTREE, plan={'kind': 'sort'}), HINTS),
            (self.sorted, SUBTREE, HINTS[:-1]),
            (self.sorted, SUBTREE, HINTS[:3] + ['HashJoin("e" "l")', web.SERIAL_HINT]),
            (self.sorted, SUBTREE, ['Leading(("l" "e"))'] + HINTS[1:]),
            (self.fallback, dict(UNSUPPORTED, scope='join_subtree'), HINTS[:1]),
            (self.fallback, UNSUPPORTED, HINTS),
        ]:
            with self.subTest(physical=physical, hints=hints), self.assertRaises(ValueError):
                web.checked_hints(case, dict(physical=physical, hints=hints))
