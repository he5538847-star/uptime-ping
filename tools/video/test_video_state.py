import base64
import gzip
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
import video_crawl as c


class VideoStateTest(unittest.TestCase):
    def test_single_file_to_parts_and_back(self):
        row = {"src": "missav", "id": "a.b", "title": "示例", "tags": ["标签"],
               "h": [[20100, 4, 2]], "jh": [[20100, 6]], "fh": [[20101, 5]], "extra": {"x": 1}}
        original = {"cursors": {"x": {"p": 8}}, "items": {"missav:a.b": row}, "streams": {}, "items.extra": 3}
        files = {c.PATH: gzip.compress(json.dumps(original).encode())}
        blobs, writes = {}, []

        def read(request):
            path = request.url.path.split(c.REPO + "/")[1]
            raw = blobs.get(path.removeprefix("git/blobs/")) if path.startswith("git/blobs/") else files.get(path.removeprefix("contents/"))
            return httpx.Response(404) if raw is None else httpx.Response(200, content=raw)

        def gh(method, body=None, path=None):
            if method == "GET":
                return None, "old" if path in files else None
            writes.append((method, path))
            if method == "DELETE":
                del files[path]
                return
            sha = str(len(writes))
            blobs[sha] = files[path] = base64.b64decode(body["content"])
            return {"content": {"sha": sha}}

        client = httpx.Client
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"DATA_TOKEN": "mock"}), \
             patch.object(c.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(read), **kw)), \
             patch.object(c, "gh", gh), patch.object(c, "PART_BYTES", 40), patch.object(c, "_release_memory"):
            data, _ = c.load()
            self.assertEqual(data, original)
            items = data.pop("items")
            data["cursors"]["x"]["p"] = 9
            c.save_state(Path(tmp) / "state.gz", items, data)
            self.assertEqual(writes[-1], ("PUT", c.PATH + ".parts"))
            self.assertGreater(len(writes), 2)
            # Simulate a subsequent partial upload. Read the published blobs.
            files[c.PATH + ".p0"] = b"unpublished"
            loaded, _ = c.load()
            self.assertEqual(loaded, dict(data, items=original["items"]))
            with patch.object(c, "PART_BYTES", 4096):
                c.save_state(Path(tmp) / "state.gz", items, data)
            self.assertNotIn(c.PATH + ".p1", files)
            self.assertEqual(writes[-1][0], "DELETE")
            manifest = json.loads(files[c.PATH + ".parts"])
            files[c.PATH + ".parts"] = json.dumps(dict(manifest, bytes=0)).encode()
            with self.assertRaisesRegex(ValueError, "incomplete"):
                c.load()
            files[c.PATH + ".parts"] = json.dumps(manifest).encode()
            blobs.clear()
            with self.assertRaises(httpx.HTTPStatusError):
                c.load()  # missing part must not silently load the obsolete single file

    def test_seed_round_trip_without_token(self):
        original = {"items": {"a:1": {"title": "旧记录", "h": [[1, 2, 3]]}}, "streams": {}}
        with tempfile.TemporaryDirectory() as tmp:
            seed, out = Path(tmp) / "seed.gz", Path(tmp) / "out.gz"
            seed.write_bytes(gzip.compress(json.dumps(original).encode()))
            with patch.dict(os.environ, {"DATA_TOKEN": "", "SEED": str(seed), "OUT": str(out)}):
                state, _ = c.load()
                c.save_state(Path(tmp) / "packed.gz", state.pop("items"), state)
            self.assertEqual(json.loads(gzip.decompress(out.read_bytes())), original)

    def test_422_is_logged_once_and_never_retried(self):
        response = httpx.Response(422, text="a" * 500 + "hidden", request=httpx.Request("PUT", "https://example.invalid"))
        with patch.dict(os.environ, {"DATA_TOKEN": "mock"}), patch.object(c, "_put_json_stream", return_value=response) as put, \
             patch.object(c.time, "sleep") as sleep, patch("sys.stderr", new_callable=io.StringIO) as err:
            with self.assertRaises(httpx.HTTPStatusError):
                c.gh("PUT", {})
            put.assert_called_once()
            sleep.assert_not_called()
            self.assertIn("a" * 500, err.getvalue())
            self.assertNotIn("hidden", err.getvalue())

    def test_packed_updates_survive_all_stages(self):
        items = c.PackedRows()
        for src in ("kanav", "missav"):
            c.upsert(items, {"src": src, "id": "1", "title": "ABC-001", "code": "ABC-001"},
                     {"id": src, "cat": "日本"}, lambda x, p, r: x.setdefault("rk", {}).update(week=2))
        page = 'class="item" video-title"><strong>ABC-001</strong>4.5分,由12人'
        with patch.object(c, "over", return_value=False), patch.object(c, "left", return_value=600), \
             patch.object(c, "_raw_detail", return_value={"title": "ok", "tags": ["示例"]}), \
             patch.object(c.time, "sleep"), patch.object(c.vr, "fetch", return_value=page), \
             patch.object(c.httpx, "post") as post, patch.dict(c.FANZA_PAT), patch.dict(c.source_observations):
            post.return_value.json.return_value = {"data": {"ppvContent": {"id": "1"}, "reviewSummary": {"total": 8}}}
            c.details(items, {}, only_src="missav")
            c.javdb(items)
            c.fanza(items)
        self.assertEqual(items["missav:1"]["tags"], ["示例"])
        self.assertNotIn("dt", items["kanav:1"])
        for x in items.values():
            self.assertEqual(x["rk"]["week"], 2)
            self.assertEqual(x["jh"], [[c.TODAY, 12]])
            self.assertEqual(x["fh"], [[c.TODAY, 8]])
