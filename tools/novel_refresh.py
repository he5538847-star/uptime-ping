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


MHOST = "https://www.bilinovel.com"
MUA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
METRICS = ("favs", "rec_total", "flowers", "rating_count", "eggs")
WINDOWS = (1, 3, 7, 15, 30, 90, 180, 365)
DAILY_DAYS, KEEP_DAYS = 90, 400  # daily points for 90 days, then one per ISO week, up to 400 days


def fetch(nid):
    req = urllib.request.Request(f"{MHOST}/novel/{nid}.html", headers={
        "User-Agent": MUA, "Accept-Language": "zh-CN,zh;q=0.9", "Accept": "text/html", "Referer": MHOST + "/"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode("utf8", "replace")


def parse_mobile(page, nid):
    """bilinovel.com mobile work page: metadata + every public counter (收藏/推荐/鲜花/臭鸡蛋/评分)."""
    if "<title>出现错误" in page[:4000]:
        return None
    m = re.search(r'<h1 class="book-title">(.*?)</h1>', page, re.S)
    if not m:
        return None
    def t(x):
        return html.unescape(re.sub(r"<[^>]+>", "", x or "")).strip()
    def num(pat):
        x = re.search(pat, page)
        if not x:
            return None
        v = float(x.group(1)) * (10000 if (x.lastindex or 0) > 1 and x.group(2) else 1)
        return int(v) if v.is_integer() or v > 100 else v
    author = re.search(r'class="authorname"><a[^>]*>([^<]*)', page)
    ill = re.search(r'class="illname"><a[^>]*><ruby>([^<]*)', page)
    meta2 = re.search(r'([0-9.]+)\s*万?字<span class="char-pipe">\|</span>([^<]*)(?:<span class="char-pipe">\|</span>([^<]*))?</p>', page)
    words = re.search(r'([0-9.]+)\s*(万)?字<span class="char-pipe">', page)
    tags = [t(x) for x in re.findall(r'<em class="tag-small red"><a[^>]*>(.*?)</a>', page)]
    pub = [t(x) for x in re.findall(r'<em class="tag-small orange"><a[^>]*>(.*?)</a>', page)]
    reg = [t(x) for x in re.findall(r'<em class="tag-small gray"><a[^>]*>(.*?)</a>', page)]
    extra = t(meta2.group(3)) if meta2 and meta2.group(3) else ""
    intro = re.search(r'<content>(.*?)</content>', page, re.S)
    upd = re.search(r'最后更新</strong><span class="char-dot">·</span>([0-9-]{10})', page)
    cover = re.search(r'<meta property="og:image" content="([^"]+)"', page)
    rating = re.search(r'<div class="score-num">([0-9.]+)</div>', page)
    return {
        "id": str(nid), "title": t(m.group(1)), "author": t(author.group(1)) if author else "",
        "illustrator": t(ill.group(1)) if ill else "",
        "status": t(meta2.group(2)) if meta2 else "",
        "labels": [x for x in pub + reg + ([extra] if extra else []) if x], "tags": tags,
        "words": int(float(words.group(1)) * (10000 if words.group(2) else 1)) if words else None,
        "favs": num(r'([0-9]+) 人收藏'), "rec_total": num(r'([0-9]+) 次推荐'),
        "rec_week": num(r'本周<span class="recomm-ticket-cnt">([0-9]+)</span>'),
        "flowers": num(r'<span class="month-ticket-cnt">([0-9]+)</span>'),
        "eggs": num(r'<span class="reward-week-cnt">([0-9]+)</span>'),
        "rating": float(rating.group(1)) if rating else None,
        "rating_count": num(r'<em>([0-9]+) 人评分</em>'),
        "updated": upd.group(1) if upd else None,
        "intro": re.sub(r"\n\s*\n+", "\n", t(re.sub(r"<br\s*/?>", "\n", intro.group(1))))[:600] if intro else "",
        "cover": (cover.group(1) if cover else "").replace("www.bilinovel.com", "www.linovelib.com"),
        "category": " ".join(reg + pub),
    }


def windows(x, s, today):
    """x["win"][metric][days] = counter gained since the newest snapshot at least `days` old."""
    win = {}
    for i, m in enumerate(METRICS):
        if x.get(m) is None:
            continue
        for d in WINDOWS:
            ref = (today - dt.timedelta(days=d)).isoformat()
            old = [k for k in s if k <= ref and len(s[k]) > i and s[k][i] is not None]
            if old:
                win.setdefault(m, {})[str(d)] = x[m] - s[max(old)][i]
    return win


COVER_SHARD = 500   # covers live in handoff/novel/covers/<id//500>.json.gz as {id: [mime, base64]}


def cover_pass(ids, budget_s, limit, gap):
    """Mirror small cover thumbnails into the data repo; Render's IP is blocked by the image CDN."""
    shards, dirty, done = {}, set(), 0
    start = time.time()
    for nid in ids:
        if done >= limit or time.time() - start > budget_s:
            break
        k = int(nid) // COVER_SHARD
        if k not in shards:
            data, sha = load(f"covers/{k}.json.gz")
            shards[k] = [data or {}, sha]
        if nid in shards[k][0]:
            continue
        n = int(nid)
        for host in (MHOST, "https://www.linovelib.com"):
            try:
                req = urllib.request.Request(f"{host}/files/article/image/{n // 1000}/{n}/{n}s.jpg",
                                             headers={"User-Agent": MUA, "Referer": host + "/"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    mime, raw = r.headers.get("content-type", "").split(";")[0], r.read()
                if mime.startswith("image/") and 500 < len(raw) <= 120_000:
                    shards[k][0][nid] = [mime, base64.b64encode(raw).decode()]
                    dirty.add(k); done += 1
                    break
            except Exception:
                continue
        time.sleep(gap)
    for k in dirty:
        save(f"covers/{k}.json.gz", shards[k][0], shards[k][1], "novel covers")
    return done


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=800)
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--gap", type=float, default=2.5)
    ap.add_argument("--budget-min", type=float, default=330)
    ap.add_argument("--discover", type=int, default=150)
    ap.add_argument("--max-id", type=int, default=5800)
    ap.add_argument("--covers", type=int, default=1500)
    a = ap.parse_args()
    index, isha = load("linovelib_index.json.gz")
    snaps, ssha = load("linovelib_snapshots.json.gz")
    snaps = snaps or {}
    items = {x["id"]: x for x in index["items"]}
    if a.all:
        ids = sorted(items, key=int)
    else:
        by_total = sorted(items.values(), key=lambda x: -((x.get("favs") or 0) + (x.get("rec_total") or 0)))
        by_week = sorted(items.values(), key=lambda x: -(x.get("rec_week") or 0))
        ids, seen = [], set()
        for x in [y for pair in zip(by_total, by_week) for y in pair]:
            if x["id"] not in seen:
                seen.add(x["id"]); ids.append(x["id"])
            if len(ids) >= a.top:
                break
    if a.all:  # also discover new works past the highest known id
        top = max(map(int, items)) if items else 0
        ids = [str(i) for i in range(1, max(top + 1 + a.discover, a.max_id))]
    start, ok, fail, miss = time.time(), 0, 0, 0
    for nid in ids:
        if time.time() - start > a.budget_min * 60:
            break
        try:
            got = parse_mobile(fetch(nid), nid)
        except Exception:
            got = None
            fail += 1
            if fail > 50 and fail > ok:
                print("too many failures, stopping early"); break
        if got:
            items[nid] = dict(items.get(nid, {}), **{k: v for k, v in got.items() if v not in (None, "")}); ok += 1
        elif nid in items and a.all:
            miss += 1
        time.sleep(a.gap)
    today = dt.date.today()
    cut = (today - dt.timedelta(days=KEEP_DAYS)).isoformat()
    daily = (today - dt.timedelta(days=DAILY_DAYS)).isoformat()
    for x in items.values():
        s = snaps.setdefault(x["id"], {})
        if x.get("rec_total") is not None:
            s[today.isoformat()] = [x.get(m) for m in METRICS]
        weeks = {}
        for d in sorted(s):
            if d < cut:
                del s[d]
            elif d < daily:  # compact: keep the last point of each ISO week
                wk = dt.date.fromisoformat(d).isocalendar()[:2]
                if wk in weeks:
                    del s[weeks[wk]]
                weeks[wk] = d
        x["win"] = windows(x, s, today)
        x.pop("d7", None); x.pop("d30", None)
    index["items"] = sorted(items.values(), key=lambda x: int(x["id"]))
    index["snapshot"] = today.isoformat()
    starts = [min(v) for v in snaps.values() if v]
    index["history_start"] = min(starts) if starts else today.isoformat()
    save("linovelib_snapshots.json.gz", snaps, ssha, "novel snapshot")
    save("linovelib_index.json.gz", index, isha, "novel index refresh")
    left = a.budget_min * 60 - (time.time() - start) - 300
    popular = sorted(items.values(), key=lambda x: -((x.get("favs") or 0) + (x.get("rec_total") or 0)))
    covers = cover_pass([x["id"] for x in popular], left, a.covers, 1.0) if left > 60 else 0
    print(f"covers +{covers}")
    print(f"refreshed {ok} ok, {fail} failed, {miss} gone, {len(items)} works, {round((time.time()-start)/60)} min")


if __name__ == "__main__":
    main()
