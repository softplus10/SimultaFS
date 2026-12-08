"""Aggregate-only profiler regressions; no credentials or network access."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    'directory_drive_bench', Path(__file__).resolve().parents[1]/'scripts/bench-directory-drive.py')
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class DriveLogTests(unittest.TestCase):
    def test_large_directory_payload_wraps_byte_without_changing_size(self):
        self.assertEqual(bench.file_bytes(299, 4096), bytes([43])*4096)

    def test_s3_accounting_keeps_wire_bytes_and_conflicts_separate(self):
        events = [dict(method='PUT', category='page', status=200, seconds=.2,
                       upload_bytes=3072, response_bytes=0),
                  dict(method='PUT', category='root', status=412, seconds=.1,
                       upload_bytes=400, response_bytes=80),
                  dict(method='GET', category='page', status=200, seconds=.3,
                       upload_bytes=0, response_bytes=3072)]
        summary = bench.s3_aggregate(events)
        self.assertEqual(summary['requests'], 3)
        self.assertEqual(summary['upload_bytes'], 3472)
        self.assertEqual(summary['response_bytes'], 3152)
        self.assertEqual(summary['detail']['PUT root 412'], 1)

    def test_pairs_interleaved_responses_without_publishing_headers_or_object_ids(self):
        messages = [
            ('00', 'HTTP REQUEST (req 0x1)'),
            ('00', 'GET /drive/v3/files/private-object-id?alt=media HTTP/1.1\r\nAuthorization: XXXX\r\n'),
            ('01', 'HTTP REQUEST (req 0x2)'),
            ('01', 'PATCH /drive/v3/files/private-object-id HTTP/1.1\r\nAuthorization: XXXX\r\n'),
            ('02', 'HTTP RESPONSE (req 0x2)'),
            ('02', 'HTTP/1.1 200 OK\r\nContent-Length: 0\r\n'),
            ('03', 'HTTP RESPONSE (req 0x1)'),
            ('03', 'HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\n'),
            ('04', 'HTTP REQUEST (req 0x3)'),
            ('04', 'POST /token HTTP/1.1\r\nAuthorization: XXXX\r\n'),
            ('05', 'HTTP RESPONSE (req 0x3)'),
            ('05', 'HTTP/1.1 200 OK\r\n'),
            ('06', 'HTTP REQUEST (req 0x4)'),
            ('06', 'POST /drive/v3/files HTTP/1.1\r\n'),
            ('07', 'HTTP RESPONSE (req 0x4)'),
            ('07', 'HTTP/1.1 429 Too Many Requests\r\n'),
        ]
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory)/'headers.jsonl'
            log.write_text('\n'.join(json.dumps(dict(time=f'2026-12-06T00:00:{t}Z', msg=m))
                                     for t, m in messages))
            events = bench.drive_events(log)
        drive = [event for event in events if event['category'] != 'other']
        summary = bench.aggregate(drive)
        self.assertEqual(summary['requests'], 3)
        self.assertEqual(summary['methods'], {'GET download': 1, 'PATCH file': 1, 'POST create': 1})
        self.assertEqual(summary['statuses'], {'200': 1, '206': 1, '429': 1})
        self.assertEqual(summary['request_seconds'], 5)
        self.assertNotIn('private-object-id', json.dumps(events))
        self.assertNotIn('Authorization', json.dumps(events))
        self.assertNotIn('0x1', json.dumps(summary))


if __name__ == '__main__':
    unittest.main()
