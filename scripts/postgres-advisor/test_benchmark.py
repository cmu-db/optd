import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('advisor_benchmark', Path(__file__).with_name('benchmark.py'))
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


class BenchmarkTest(unittest.TestCase):
    def test_suite_registry(self):
        self.assertEqual(len(benchmark.workload('job')), 113)
        self.assertEqual(len(benchmark.workload('tpch')), 22)

    def test_interruption_preserves_completed_variants(self):
        with TemporaryDirectory() as temp:
            args = SimpleNamespace(output=Path(temp), port=7432, repetitions=2, timeout=30, schema='public')
            sql = 'SELECT * FROM t'
            hinted = f'/*+ SeqScan(t) */\n{sql}'
            plan = {'original_sql': sql, 'hinted_sql': hinted, 'hints': ['SeqScan(t)']}
            with patch.object(benchmark, 'api', side_effect=[{'token': 'secret'}, {'dataset': {'id': 'private'}}, plan]) as api:
                with patch.object(benchmark, 'measure', side_effect=[{'status': 'ok'}, KeyboardInterrupt]):
                    with self.assertRaises(KeyboardInterrupt):
                        benchmark.run(args, {}, {'1a': sql}, b'export')
                self.assertEqual(api.call_count, 3)
            with patch.object(benchmark, 'api') as api:
                with patch.object(benchmark, 'measure', return_value={'status': 'ok'}) as measure:
                    benchmark.run(args, {}, {'1a': sql}, b'export')
                    self.assertEqual(measure.call_count, 3)
                api.assert_not_called()
            self.assertEqual(len(list((args.output / '1a').glob('*.json'))), 5)
            self.assertEqual(json.loads((args.output / '1a' / 'native-001.json').read_text())['status'], 'ok')
            with self.assertRaisesRegex(SystemExit, 'manifest changed'):
                benchmark.run(args, {'different': True}, {'1a': sql}, b'export')


if __name__ == '__main__':
    unittest.main()
