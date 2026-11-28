"""Daily 总推荐/周推荐 snapshot refresh for the private MangaIndex 轻小说 index.

Reads index + snapshots from the private data repo, re-reads the top N works (or all with --all),
appends today's snapshot, derives d7/d30, writes both back. Logs only counts (public repo).
env: DATA_TOKEN (contents write on the data repo), DATA_REPO.
"""
import argparse, base64, datetime as dt, gzip, html, json, os, re, sys, time
import urllib.request, urllib.error

REPO = os.environ.get("DATA_REPO", "he5538847-star/mangaindex-data")
BASE = "handoff/novel/"
HOST = "https://www.linovelib.com"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"


def gh(method, path, body=None):
    req = urllib.request.Request(f"https://api.github.com/repos/{REPO}/contents/{BASE}{path}", method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": "Bearer " + os.environ["DATA_TOKEN"],
                                          "Accept": "application/vnd.github+json", "User-Agent": "snap"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 404 and method == "GET":
            return None
        sys.exit(f"data repo {method} failed: HTTP {e.code}")


def load(name):
    meta = gh("GET", name)
    if not meta:
        return None, None
    raw = meta.get("content") and base64.b64decode(meta["content"])
    if not raw:  # >1MB files: fetch blob
        req = urllib.request.Request(meta["git_url"], headers={"Authorization": "Bearer " + os.environ["DATA_TOKEN"],
                                                               "Accept": "application/vnd.github.raw", "User-Agent": "snap"})
        raw = urllib.request.urlopen(req, timeout=120).read()
    return json.loads(gzip.decompress(raw)), meta["sha"]


def save(name, data, sha, msg):
    raw = gzip.compress(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode(), mtime=0)
    body = {"message": msg, "content": base64.b64encode(raw).decode()}
    if sha:
        body["sha"] = sha
    gh("PUT", name, body)


def fetch(nid):
    req = urllib.request.Request(f"{HOST}/novel/{nid}.html", headers={
        "User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9", "Accept": "text/html", "Referer": HOST + "/"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode("utf8", "replace")


def nums(page):
    if "<title>出现错误" in page[:4000] or 'class="book-name"' not in page:
        return None
    i = page.find('class="nums"')
    seg = page[i:i + 600]
    def num(name):
        m = re.search(name + r"：\s*([0-9.]+)\s*(万)?", seg)
        return int(float(m.group(1)) * (10000 if m.group(2) else 1)) if m else None
    upd = re.search(r"最后更新：\s*([0-9-]{10})", seg)
    st = re.search(r'class="state">([^<]*)', page)
    return {"rec_total": num("总推荐"), "rec_week": num("周推荐"), "words": num("字数"),
            "updated": upd.group(1) if upd else None, "status": html.unescape(st.group(1)).strip() if st else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=800)
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--gap", type=float, default=2.5)
    ap.add_argument("--budget-min", type=float, default=330)
    a = ap.parse_args()
    index, isha = load("linovelib_index.json.gz")
    snaps, ssha = load("linovelib_snapshots.json.gz")
    snaps = snaps or {}
    items = {x["id"]: x for x in index["items"]}
    if a.all:
        ids = sorted(items, key=int)
    else:
        by_total = sorted(items.values(), key=lambda x: -(x.get("rec_total") or 0))
        by_week = sorted(items.values(), key=lambda x: -(x.get("rec_week") or 0))
        ids, seen = [], set()
        for x in [y for pair in zip(by_total, by_week) for y in pair]:
            if x["id"] not in seen:
                seen.add(x["id"]); ids.append(x["id"])
            if len(ids) >= a.top:
                break
    start, ok, fail = time.time(), 0, 0
    for nid in ids:
        if time.time() - start > a.budget_min * 60:
            break
        try:
            got = nums(fetch(nid))
        except Exception:
            got = None
        if got and got["rec_total"] is not None:
            items[nid].update({k: v for k, v in got.items() if v is not None}); ok += 1
        else:
            fail += 1
            if fail > 50 and fail > ok:
                print("too many failures, stopping early"); break
        time.sleep(a.gap)
    today = dt.date.today()
    cut = (today - dt.timedelta(days=120)).isoformat()
    for x in items.values():
        if x.get("rec_total") is None:
            continue
        s = snaps.setdefault(x["id"], {})
        s[today.isoformat()] = [x["rec_total"], x.get("rec_week")]
        for d in [d for d in s if d < cut]:
            del s[d]
        for key, days in (("d7", 7), ("d30", 30)):
            ref = (today - dt.timedelta(days=days)).isoformat()
            old = [d for d in s if d <= ref]
            x[key] = x["rec_total"] - s[max(old)][0] if old else None
    index["items"] = sorted(items.values(), key=lambda x: int(x["id"]))
    index["snapshot"] = today.isoformat()
    save("linovelib_snapshots.json.gz", snaps, ssha, "novel snapshot")
    save("linovelib_index.json.gz", index, isha, "novel index refresh")
    print(f"refreshed {ok} ok, {fail} failed, {len(items)} works, {round((time.time()-start)/60)} min")


if __name__ == "__main__":
    main()
