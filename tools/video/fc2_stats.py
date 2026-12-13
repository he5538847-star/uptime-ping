"""Read-only probe for MissAV FC2 list pagination and total item count."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import video_crawl as vc  # noqa: E402
import video_reader as vr  # noqa: E402


def _max_page(html):
    pages = [int(p) for p in re.findall(r"[?&]page=(\d+)", html)]
    return max(pages) if pages else 1


def probe_fc2():
    for path in vc.MISSAV_FC2_PATHS:
        try:
            html = vr.missav_fetch(path)
            items = vr.missav_list_parse(html)
        except Exception:  # noqa: BLE001
            continue
        if not items:
            continue
        total_pages = _max_page(html)
        per_page = len(items)
        last_count = per_page
        if total_pages > 1:
            try:
                last_html = vr.missav_fetch(f"{path}?page={total_pages}")
                last_items = vr.missav_list_parse(last_html)
                if last_items:
                    last_count = len(last_items)
            except Exception:  # noqa: BLE001
                pass
        total_items = (total_pages - 1) * per_page + last_count
        return {
            "path": path,
            "per_page": per_page,
            "total_pages": total_pages,
            "total_items": total_items,
            "sample_ids": [it["id"] for it in items[:3]],
        }
    return {"path": None, "total_pages": 0, "total_items": 0}


if __name__ == "__main__":
    print(json.dumps(probe_fc2(), ensure_ascii=False, indent=2))
