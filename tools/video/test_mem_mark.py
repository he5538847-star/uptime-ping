import io
import re
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import video_crawl as crawl


class MemMarkTest(unittest.TestCase):
    def setUp(self):
        crawl.mem_marks.clear()

    def test_mem_mark_returns_and_prints_positive_numbers(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rss_mb, peak_mb = crawl.mem_mark("start")
        self.assertGreater(rss_mb, 0)
        self.assertGreater(peak_mb, 0)
        line = buf.getvalue().strip()
        m = re.fullmatch(r"mem stage=start rss_mb=([0-9.]+) peak_mb=([0-9.]+)", line)
        self.assertIsNotNone(m, f"unexpected output: {line!r}")
        self.assertGreater(float(m.group(1)), 0)
        self.assertGreater(float(m.group(2)), 0)
        self.assertEqual(crawl.crawl_status({}, {})["mem"]["start"], peak_mb)

    def test_mem_mark_handles_unreadable_proc_status(self):
        buf = io.StringIO()
        with patch("builtins.open", side_effect=OSError("proc unavailable")), redirect_stdout(buf):
            rss_mb, peak_mb = crawl.mem_mark("fallback")
        self.assertEqual(rss_mb, 0.0)
        self.assertGreater(peak_mb, 0)
        line = buf.getvalue().strip()
        m = re.fullmatch(r"mem stage=fallback rss_mb=([0-9.]+) peak_mb=([0-9.]+)", line)
        self.assertIsNotNone(m, f"unexpected output: {line!r}")
        self.assertGreater(float(m.group(2)), 0)


if __name__ == "__main__":
    unittest.main()
