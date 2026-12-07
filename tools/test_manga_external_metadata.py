import csv
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

import httpx
import manga_external_metadata as meta


class FakeTime:
    def __init__(self): self.now = 0
    def clock(self): return self.now
    def sleep(self, value): self.now += value


class MetadataTest(unittest.TestCase):
    def test_bangumi_rate_floor_and_retry(self):
        ticks = FakeTime(); starts = []
        def response(request):
            starts.append(ticks.now)
            return httpx.Response(429 if len(starts) == 1 else 200,
                                  headers={'retry-after': '3'}, json={'id': 1})
        with httpx.Client(transport=httpx.MockTransport(response)) as client:
            api = meta.LimitedClient('bgm', client, ticks.clock, ticks.sleep)
            api.request('GET', 'https://example.invalid/1')
            api.request('GET', 'https://example.invalid/2')
        self.assertGreaterEqual(starts[1] - starts[0], 3)
        self.assertGreaterEqual(starts[2] - starts[1], 1.0)
        self.assertAlmostEqual(starts[2] - starts[1], 1.05)

    def test_cached_subject_is_not_requested_and_duplicate_ids_only_once(self):
        with tempfile.TemporaryDirectory() as root:
            db = meta.open_cache(Path(root) / 'cache.sqlite')
            meta.store(db, 'bgm', 1, 200, {'id': 1, 'tags': []})
            rows = [{'id': str(i), 'rt': {'bgm': {'id': value}}} for i, value in enumerate([1, 2, 2])]
            calls = []
            def response(request):
                calls.append(str(request.url)); return httpx.Response(200, json={'id': 2, 'tags': []})
            with httpx.Client(transport=httpx.MockTransport(response)) as client, redirect_stdout(io.StringIO()):
                result = meta.collect(rows, db, 'bgm', client)
            self.assertEqual(len(calls), 1)
            self.assertEqual(result['requested'], 1)
            self.assertEqual(result['available'], 2)
            db.close()

    def test_vocabulary_keeps_low_confidence_words_but_counts_qualified_separately(self):
        with tempfile.TemporaryDirectory() as root:
            db = meta.open_cache(Path(root) / 'cache.sqlite')
            meta.store(db, 'al', 1, 200, {'id': 1, 'genres': ['Fantasy'], 'tags': [{'name': 'Magic', 'rank': 60}, {'name': 'Low', 'rank': 59}]})
            meta.store(db, 'bgm', 2, 200, {'id': 2, 'tags': [{'name': '魔幻', 'count': 3}, {'name': '低票', 'count': 2}]})
            rows = [{'rt': {'al': {'id': 1}, 'bgm': {'id': 2}}}, {'rt': {'al': {'id': 1}}}]
            path = Path(root) / 'words.csv'; meta.frequencies(db, rows, path)
            with path.open(encoding='utf-8-sig') as file:
                words = {r['word']: r for r in csv.DictReader(file)}
            self.assertEqual(words['Fantasy']['qualified_catalog_works'], '2')
            self.assertEqual(words['Magic']['qualified_catalog_works'], '2')
            self.assertEqual(words['Low']['qualified_catalog_works'], '0')
            self.assertEqual(words['魔幻']['qualified_subjects'], '1')
            self.assertEqual(words['低票']['qualified_subjects'], '0')
            db.close()


if __name__ == '__main__': unittest.main()
