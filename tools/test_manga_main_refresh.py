import gzip
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import manga_main_refresh as m


class MangaRefreshTest(unittest.TestCase):
    def test_sweep_fetches_one_page_at_a_time(self):
        first = {"total": 100, "list": [{"popular": 10}] * 50}
        last = {"total": 100, "list": [{"popular": 0}] * 50}
        with patch.object(m, "copy", side_effect=[first, last]) as fetch:
            rows = m.sweep({}, 100, 0, 60)
            self.assertEqual(next(rows)["popular"], 10)
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(len(list(rows)), 99)
            self.assertEqual(fetch.call_count, 2)

    def test_refresh_and_build_only_reuse_identical_parts(self):
        now = m.day_no(m.today())

        def listing(endpoint, offset=0, **params):
            if params.get("free_type") != 1:
                return {"list": []}
            return {"total": 1000, "list": [
                {"path_word": str(i), "name": f"作品{i}", "popular": i}
                for i in range(offset, offset + 50)]}

        built = []

        def builder(work):
            built.append(tuple(json.loads(gzip.decompress((work / name).read_bytes()))
                               for name in ("index.json.gz", "snapshots.json.gz")))

        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"DRY_DIR": tmp}), \
             patch.object(m, "copy", listing), patch.object(m, "build_app_db", builder), \
             patch.object(m, "PART_LIMIT", 10), patch.object(m, "PART_BYTES", 1024), \
             patch.object(sys, "argv", ["refresh", "--min-pop", "0", "--detail-min", "0",
                                        "--rating-min", "0", "--skip-themes"]):
            root = Path(tmp)
            m.write_gzip(root / "state.json.gz", {"works": {
                "gone": {"last": now - 65}, "999": {"al": ["旧名"], "last": now - 1}}})
            m.write_gzip(root / "snapshots.json.gz",
                         {"days": [now - 401, now - 3, now - 2, now - 1],
                          "rows": {"gone": "50,1", "999": [100, 40, None, 20], "missing": "1"}})
            m.main()
            m.build_only()
            self.assertEqual(built[0], built[1])
            idx, snap = built[0]
            self.assertEqual(len(idx["items"]), 1000)
            self.assertEqual(idx["items"][0]["p"], 0)
            self.assertEqual(idx["items"][-1]["wd"][:2], [839, 859])
            self.assertEqual(idx["items"][-1]["al"], ["旧名"])
            self.assertEqual(snap["rows"]["999"], "140,,20,839")
            self.assertEqual(snap["rows"]["gone"], "51")
            self.assertNotIn("missing", snap["rows"])
            state, _ = m.load("state.json.gz", root / "loaded.gz")
            self.assertNotIn("gone", state["works"])
            self.assertEqual(len(state["works"]), 1000)
            # Same-day retries replace the last counter, including when a
            # previously multipart file is now under the threshold.
            with patch.object(m, "PART_LIMIT", 1 << 20):
                m.main()
            self.assertEqual(built[2][0], idx)
            self.assertEqual(built[2][1]["rows"]["999"], "140,,20,839")
            m.build_only()
            self.assertEqual(built[3], built[2])
