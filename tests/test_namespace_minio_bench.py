import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('minio_bench', Path(__file__).resolve().parents[1]/'scripts/bench-namespace-minio.py')
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class RequestAccounting(unittest.TestCase):
    def test_root_conflicts_are_distinct_from_reads_and_immutable_uploads(self):
        def event(method, category, status, client):
            return dict(method=method, category=category, status=status, client=client, seconds=.01)
        rows = [event('GET', 'root', 304, 0), event('PUT', 'root', 200, 0),
                event('PUT', 'root', 412, 1), event('PUT', 'revision', 200, 1),
                event('PUT', 'page', 200, 1)]
        result = bench.summarize(rows)
        self.assertEqual(result['requests'], 5)
        self.assertEqual(result['root_put_attempts'], 2)
        self.assertEqual(result['root_put_applied'], 1)
        self.assertEqual(result['root_put_conflicts'], 1)
        self.assertEqual(result['detail']['GET root 304'], 1)
        self.assertEqual(result['by_client']['1']['root_conflicts'], 1)
        self.assertEqual(sum(v['requests'] for v in result['by_client'].values()), 5)
