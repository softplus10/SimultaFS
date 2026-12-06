import importlib.util
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location('namespace_bench',Path(__file__).resolve().parents[1]/'scripts/bench-namespace-contention.py')
bench=importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)

class RequestClassification(unittest.TestCase):
    def test_sdk_query_parameters_do_not_hide_root_requests(self):
        for method in ['GetObject','PutObject','HeadObject']:
            self.assertEqual(bench.s3_category('/bucket/test/namespace/root?x-id='+method),'root')
        self.assertEqual(bench.s3_category('/bucket/test/namespace/pages/id?x-id=PutObject'),'page')
        self.assertEqual(bench.s3_category('/bucket/test/namespace/objects/key.id?x-id=GetObject'),'revision')
        self.assertEqual(bench.s3_category('/bucket/test/header?x-id=GetObject'),'other')
