import base64
import json
import os
import unittest
from unittest.mock import patch

import httpx
import video_crawl as crawl


class StreamingUploadTest(unittest.TestCase):
    def test_contents_api_body_and_length_survive_streaming(self):
        encoded = base64.b64encode(bytes(range(256)) * 9000).decode()
        for metadata in ({}, {'message': '中文 "message"', 'sha': 'old'}):
            body = dict(metadata, content=encoded)
            with self.subTest(metadata=metadata):
                def put(url, *, headers, content, timeout):
                    chunks = list(content)
                    self.assertGreater(len(chunks), 3)
                    self.assertLessEqual(max(map(len, chunks[1:-1])), 1 << 20)
                    wire = b''.join(chunks)
                    self.assertEqual(int(headers['Content-Length']), len(wire))
                    self.assertEqual(headers['Content-Type'], 'application/json')
                    self.assertEqual(json.loads(wire), body)
                    return httpx.Response(200, json={'content': {'sha': 'new'}})
                with patch.object(crawl.httpx, 'put', side_effect=put):
                    crawl._put_json_stream('https://example.invalid', {}, body)

    def test_conflict_retries_with_fresh_sha_and_fresh_stream(self):
        bodies = []
        def put(url, *, headers, content, timeout):
            bodies.append(json.loads(b''.join(content)))
            return httpx.Response(409 if len(bodies) == 1 else 200,
                                  json={'content': {'sha': 'saved'}},
                                  request=httpx.Request('PUT', url))
        with patch.dict(os.environ, {'DATA_TOKEN': 'test-only'}), \
             patch.object(crawl.httpx, 'put', side_effect=put), \
             patch.object(crawl.httpx, 'get', return_value=httpx.Response(200, json={'sha': 'fresh'})), \
             patch.object(crawl.time, 'sleep'):
            result = crawl.gh('PUT', {'message': 'save', 'sha': 'old', 'content': 'YQ=='})
        self.assertEqual(result['content']['sha'], 'saved')
        self.assertEqual([b['sha'] for b in bodies], ['old', 'fresh'])
        self.assertEqual([b['content'] for b in bodies], ['YQ==', 'YQ=='])


if __name__ == '__main__':
    unittest.main()
