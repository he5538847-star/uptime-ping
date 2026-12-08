"""Crawl the 视频 index (runs on GitHub Actions, never on Render).

Keeps its state in handoff/video/video_state.json.gz in the private data repo:
  items: {uid: {src,id,title,code,cover,duration,date,tags,actresses,maker,director,label,cat,chan,
                views,likes,like_pct,h:[[day,views,likes]],js:{score,n},jh:[[day,n]],seen,first}}
  streams: {hanime_id: {q: url}} short-lived hanime MP4 urls (token ~11h, refreshed every run)
Re-uses video_reader's parsers and content filters (same rules as the live tab).
Logs stay quiet: counts only, no titles or URLs.

Full catalogs: list heads every run, then each site's back catalog continues from saved cursors (per-site caps,
SRC_CAP).  After the crawl the web app's SQLite (video_db.build) is written to handoff/video/video.sqlite.gz.
In-site playback is off: no hanime token refresh unless VIDEO_STREAMS=1.

env: DATA_TOKEN (contents:write on the data repo), DATA_REPO, VIDEO_MIN_GAP (default 2),
     BUDGET_MIN (default 55), JAVDB_CAP (default 250), DETAIL_CAP (default 250), BACKFILL_PAGES, VIDEO_MAX_ITEMS,
     VIDEO_SRC_CAP (json per-site caps)
"""
import base64
import gzip
import json
import os
import re
import sys
import threading
import time
from urllib.parse import quote, urlencode

os.environ.setdefault("VIDEO_MIN_GAP", "1.05")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import httpx  # noqa: E402
import video_reader as vr  # noqa: E402
from video_index import code_of as norm_code  # noqa: E402

REPO = os.environ.get("DATA_REPO", "he5538847-star/mangaindex-data")
PATH = "handoff/video/video_state.json.gz"         # crawler state (full catalog, cursors); the app never reads it
LEGACY = "handoff/video/video_index.json.gz"        # old app-read index: frozen, only used to seed the first run
T0 = time.time()
# minus a reserve for building + uploading the SQLite after the crawl (the job has a hard 75 min timeout)
BUDGET = float(os.environ.get("BUDGET_MIN", "55")) * 60 - float(os.environ.get("DB_RESERVE_MIN", "9")) * 60
TODAY = int(time.time() // 86400)
CODE = re.compile(r"\b([A-Z]{2,6})-?(\d{2,5})\b")
stats = {}
source_observations = {}
_last_failure = threading.local()


def left():
    return BUDGET - (time.time() - T0)


def over(frac):
    """stage budget: True once `frac` of the run's time is used (lists .35, details .5, streams .6, javdb .85)."""
    return time.time() - T0 > BUDGET * frac


def bump(k, n=1):
    stats[k] = stats.get(k, 0) + n


def _put_json_stream(url, headers, body):
    """Stream JSON, including base64 from disk, without materializing a full state."""
    from pathlib import Path
    content = body["content"]
    file = None if isinstance(content, str) else Path(content)
    content_bytes = 4 * ((file.stat().st_size + 2) // 3) if file else len(content)
    metadata = {k: v for k, v in body.items() if k != "content"}
    prefix = json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))[:-1]
    prefix = (prefix + ("," if metadata else "") + '\"content\":\"').encode()
    def chunks():
        yield prefix
        if file:
            with file.open("rb") as source:
                # Multiple of 3: padding appears only in the final base64 chunk.
                while raw := source.read(3 * (1 << 18)):
                    yield base64.b64encode(raw)
        else:
            for offset in range(0, len(content), 1 << 20):
                yield content[offset:offset + (1 << 20)].encode("ascii")
        yield b'\"}'
    return httpx.put(url, headers=headers | {
        "Content-Type": "application/json",
        "Content-Length": str(len(prefix) + content_bytes + 2),
    }, content=chunks(), timeout=300)


def gh(method, body=None, path=None, raw_path=None):
    tok = os.environ["DATA_TOKEN"]
    h = {"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"}
    url = f"https://api.github.com/repos/{REPO}/contents/{raw_path or path or PATH}"
    if method == "GET" and path:
        meta = httpx.get(url, headers=h, timeout=60)
        return None, (meta.json().get("sha") if meta.status_code == 200 else None)
    if method == "GET":
        r = httpx.get(url, headers=h | {"Accept": "application/vnd.github.raw"}, timeout=120, follow_redirects=True)
        meta = httpx.get(url, headers=h, timeout=60)
        sha = meta.json().get("sha") if meta.status_code == 200 else None
        return (r.content if r.status_code == 200 else None), sha
    # 12-03: GitHub often answers 409 (sha moved) or 502/504 on big PUTs; a failure here used to kill the run
    # after an hour of crawling. Retry with a fresh sha and backoff.
    for attempt in range(6):
        try:
            r = _put_json_stream(url, h, body)
        except httpx.HTTPError:
            r = None
        if r is not None and r.status_code < 300:
            return r.json()
        if r is not None and r.status_code not in (409, 422, 500, 502, 503, 504):
            r.raise_for_status()
        time.sleep(5 * (attempt + 1))
        meta = httpx.get(url, headers=h, timeout=60)
        if meta.status_code == 200:
            body = dict(body, sha=meta.json().get("sha"))
        else:
            body = {k: v for k, v in body.items() if k != "sha"}
    r.raise_for_status() if r is not None else None
    raise RuntimeError("PUT failed after retries")


PART_BYTES = 8 << 20    # Bound base64 + HTTP JSON copies as well as Contents API payload size.


def artifact_size(artifact):
    from pathlib import Path
    return len(artifact) if isinstance(artifact, (bytes, bytearray)) else Path(artifact).stat().st_size


def artifact_parts(artifact):
    """Keep at most one compressed part in RAM; support old byte callers."""
    if isinstance(artifact, (bytes, bytearray)):
        for i in range(max(1, (len(artifact) + PART_BYTES - 1) // PART_BYTES)):
            yield i, artifact[i * PART_BYTES:(i + 1) * PART_BYTES]
    else:
        from pathlib import Path
        with Path(artifact).open("rb") as file:
            i = 0
            while True:
                chunk = file.read(PART_BYTES)
                if not chunk and i:
                    break
                yield i, chunk
                if not chunk:
                    break
                i += 1


def put_parts(gz, msg):
    """Upload the db as DB_PATH.p0, .p1 ... then DB_PATH.parts (the app downloads all parts once the manifest
    changes, so a half-finished upload is never read). Old extra parts are deleted afterwards."""
    parts = []
    for i, chunk in artifact_parts(gz):
        name = f"{DB_PATH}.p{i}"
        _, osha = gh("GET", path=name)
        body = {"message": f"{msg} part {i}", "content": base64.b64encode(chunk).decode()}
        if osha:
            body["sha"] = osha
        parts.append({"name": name.rsplit("/", 1)[1], "sha": gh("PUT", body, path=name)["content"]["sha"]})
        del body
        _release_memory()
    man = json.dumps({"parts": parts, "bytes": artifact_size(gz), "built": int(time.time())}).encode()
    _, msha = gh("GET", path=DB_PATH + ".parts")
    body = {"message": msg, "content": base64.b64encode(man).decode()}
    if msha:
        body["sha"] = msha
    gh("PUT", body, path=DB_PATH + ".parts")
    for i in range(len(parts), len(parts) + 20):
        _, osha = gh("GET", path=f"{DB_PATH}.p{i}")
        if not osha:
            break
        tok = os.environ["DATA_TOKEN"]
        httpx.request("DELETE", f"https://api.github.com/repos/{REPO}/contents/{DB_PATH}.p{i}", timeout=60,
                      headers={"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"},
                      json={"message": "drop old db part", "sha": osha})


def _load_state(file):
    import ijson
    # Match json.loads' shared field-name storage: ijson otherwise allocates
    # every key again for every catalog row (hundreds of MiB at this scale).
    keys, values = {}, {}
    shared_fields = {"src", "tags", "actresses", "maker", "director", "label", "cat", "chan", "date"}
    def compact(value):
        if isinstance(value, str) and len(value) <= 96:
            if len(values) < 65536:
                return values.setdefault(value, value)
            return values.get(value, value)
        return value
    class SharedKeys(dict):
        __slots__ = ()
        def __setitem__(self, key, value):
            key = keys.setdefault(key, key) if len(keys) < 1024 else keys.get(key, key)
            super().__setitem__(key, compact(value) if key in shared_fields else value)
    with gzip.GzipFile(fileobj=file, mode="rb") as unpacked:
        data = next(ijson.items(unpacked, "", use_float=True, map_type=SharedKeys))
    # ijson attaches arrays before filling them. Share their immutable strings
    # only AFTER parsing is complete, retaining the actual list and all values.
    history_ints = {}
    def small_int(value):
        if isinstance(value, int):
            if len(history_ints) < 65536:
                return history_ints.setdefault(value, value)
            return history_ints.get(value, value)
        return value
    for row in data.get("items", {}).values():
        for history in ("h", "jh", "fh"):
            if isinstance(row.get(history), list):
                row[history] = [tuple(small_int(v) for v in point) for point in row[history]]
        for field in ("tags", "actresses", "chan"):
            array = row.get(field)
            if isinstance(array, list):
                for i, value in enumerate(array):
                    array[i] = compact(value)
    values.clear()
    return data


def load():
    if not os.environ.get("DATA_TOKEN"):
        seed = os.environ.get("SEED")
        if not seed:
            return {"items": {}, "streams": {}}, None
        with open(seed, "rb") as file:
            return _load_state(file), None
    import tempfile
    headers = {"Authorization": "Bearer " + os.environ["DATA_TOKEN"], "Accept": "application/vnd.github.raw"}
    root = f"https://api.github.com/repos/{REPO}/contents/"
    with httpx.Client(headers=headers, timeout=120, follow_redirects=True) as client:
        metadata = client.get(root + PATH, headers={"Accept": "application/vnd.github+json"})
        sha = metadata.json().get("sha") if metadata.status_code == 200 else None
        for path in (PATH, LEGACY):
            with client.stream("GET", root + path) as response, tempfile.TemporaryFile() as file:
                if response.status_code != 200:
                    continue
                for chunk in response.iter_bytes(1 << 20):
                    file.write(chunk)
                file.seek(0)
                if file.read(2) != b"\x1f\x8b":
                    continue
                file.seek(0)
                return _load_state(file), sha
    return {"items": {}, "streams": {}}, sha


def snap(x):
    """daily snapshot for 120 days, weekly after, 400 days kept."""
    if not (x.get("views") or x.get("likes") or x.get("h")):
        return  # no counters on this source: nothing to chart
    h = [p for p in x.get("h") or [] if p[0] >= TODAY - 400]
    row = [TODAY, x.get("views") or 0, x.get("likes") or 0]
    if h and h[-1][0] == TODAY:
        h[-1] = row
    else:
        h.append(row)
    out = []
    for p in h:
        if p[0] < TODAY - 120 and out and out[-1][0] // 7 == p[0] // 7 and out[-1][0] < TODAY - 120:
            out[-1] = p
        else:
            out.append(p)
    x["h"] = out


def _unq(v):
    from urllib.parse import unquote
    return unquote(v) if isinstance(v, str) and "%" in v else v


def upsert(items, it, chan):
    uid = f"{it['src']}:{it['id']}"
    x = items.get(uid) or {"first": TODAY}
    for k in ("src", "id", "title", "cover", "duration", "date", "author", "maker"):
        if it.get(k):
            x[k] = _unq(it[k])
    if it.get("code"):
        x["code"] = norm_code(it["code"]) or it["code"]
    if it.get("actresses") and not x.get("actresses"):
        x["actresses"] = it["actresses"]
    if it.get("views"):
        x["views"] = max(it["views"], x.get("views") or 0)
    if it.get("like"):
        try:
            x["like_pct"] = float(str(it["like"]).strip("%"))
        except ValueError:
            pass
    if it.get("vertical"):
        x["vertical"] = True
    x["chan"] = sorted(set(x.get("chan") or []) | {chan["id"]})
    x["cat"] = chan["cat"]
    if it.get("tags") and not x.get("tags"):
        x["tags"] = it["tags"]
    if not x.get("code"):
        c = norm_code(x.get("title")) if x["src"] in ("missav", "kanav") else ""
        if c:
            x["code"] = c
    x["seen"] = TODAY
    items[uid] = x
    return x


_backoff = {}


def safe(fn, *a):
    _last_failure.value = None
    try:
        r = fn(*a)
        _backoff.clear()
        return r
    except Exception as e:  # noqa: BLE001
        _last_failure.value = {"at": int(time.time()), "kind": type(e.__cause__ or e).__name__}
        m = re.search(r"([\w.-]+) (\d{3})$", str(e))
        if m:
            _last_failure.value["http_status"] = int(m.group(2))
        bump("err:" + (f"{m.group(1)}:{m.group(2)}" if m else type(e).__name__))
        if m and m.group(2) in ("403", "429"):          # the site is pushing back: wait 30s, 60s, 120s... (max 5 min)
            n = _backoff[m.group(1)] = _backoff.get(m.group(1), 0) + 1
            bump("backoff:" + m.group(1))
            time.sleep(min(300, 30 * 2 ** (n - 1)))
        return None


class CatalogPage(list):
    def __init__(self, result):
        super().__init__(result.get("items") or [])
        self.raw_count = result.get("raw_count", len(self))


def missav_page(sort, page, genre=""):
    return CatalogPage(vr.missav_search("", genre, sort, page) or {})


MISSAV_FC2_PATHS = ("/cn/fc2", "/cn/fc2-ppv", "/cn/amateur/fc2", "/cn/dm/fc2")


def _missav_path_page(path, page=1):
    full = f"{path}?page={page}" if page > 1 else path
    html = vr.missav_fetch(full)
    raw = vr.missav_list_parse(html)
    if not raw and any(marker in html.lower() for marker in ("cf-chl-", "just a moment", "checking your browser")):
        raise vr.SourceError("missav challenge page")
    if 'class="thumbnail group"' in html and not raw:
        raise vr.SourceError("missav list parse failed")
    items = [i for i in raw if not vr.TITLE_BANNED.search(i["title"])]
    return CatalogPage({"items": items, "raw_count": len(raw)})


def missav_fc2_path():
    """Probe candidate FC2 list paths and return the first one that parses items."""
    for path in MISSAV_FC2_PATHS:
        got = safe(_missav_path_page, path, 1)
        if got and getattr(got, "raw_count", len(got)):
            return path
    return None


def missav_genres():
    """Discover real site partitions; preserve the existing genre exclusion rules."""
    from urllib.parse import unquote
    html = vr.missav_fetch("/cn/genres")
    words = set(unquote(x) for x in re.findall(r'/cn/genres/([^"?<>]+)', html))
    return sorted(w for w in words if w not in vr.MISSAV_BANNED_GENRES)


def _pagers():
    """(key, host, fetch(page) -> list of items, channel, extra(x, page, rank)) for every list we walk.
    The first pager of each source walks its full catalog (newest first); the others only refresh rankings."""
    out = []
    for ch in vr.CHANNELS:
        src = ch["src"]
        if src == "hanime":
            for g in [g for g in vr.HANIME_GENRES if g != "新番預告"]:
                for sort in ("new", "views", "week"):
                    out.append((f"hanime:{g}:{sort}", "hanime", sort == "new",
                                lambda p, g=g, sort=sort: (vr.hanime_search("", g, sort, p) or {}).get("items") or [],
                                ch, lambda x, p, r, g=g: x.setdefault("genre", g)))
        elif src == "missav":
            for sort in ("new", "views", "month", "week", "day", "like"):
                def ext(x, p, r, sort=sort):
                    if sort != "new":
                        x.setdefault("rk", {})[sort] = (p - 1) * 12 + r + 1
                        x.setdefault("rkd", {})[sort] = TODAY
                out.append((f"missav:{sort}", "missav", sort == "new",
                            lambda p, sort=sort: missav_page(sort, p), ch, ext))
            # The global list returns repeated, nonempty pages at its deep end.
            # Genre partitions reach older works without bypassing content filters.
            for genre in safe(missav_genres) or []:
                out.append(("missav:genre:" + genre, "missav", True,
                            lambda p, g=genre: missav_page("new", p, g), ch, None))
            fc2_path = missav_fc2_path()
            if fc2_path:
                out.append(("missav:fc2", "missav", True,
                            lambda p, path=fc2_path: _missav_path_page(path, p), ch, None))
        elif src == "pinse":
            for sort in ("new", "views", "like", ""):
                out.append((f"pinse:{sort}", "pinse", sort == "new",
                            lambda p, sort=sort: (vr.pinse_search("", sort, p) or {}).get("items") or [], ch, None))
        elif src == "xsj":
            for sec in vr.XSJ_SECTIONS:
                out.append((f"xsj:{sec}", "xsj", True,
                            lambda p, sec=sec: (vr.xsj_search(sec, "", p) or {}).get("items") or [], ch, None))
        elif src == "kanav":
            out.append((f"kanav:{ch['section']}", "kanav", True,
                        lambda p, s=ch["section"]: (vr.kanav_search(s, "", "", p) or {}).get("items") or [], ch, None))
        else:
            out.append((f"{src}:{ch['section']}", src, True,
                        lambda p, src=src, s=ch["section"]: (vr.typecho_search(src, s, "", p) or {}).get("items") or [],
                        ch, None))
    return out


MAX_ITEMS = int(os.environ.get("VIDEO_MAX_ITEMS", "200000"))
# per-site catalog caps (the full catalogs are 300k+; this keeps the prebuilt db ~100k titles / <50 MB gz)
SRC_CAP = {"hanime": 30000, "missav": 70000, "kanav": 60000, "mrds": 25000, "cg51": 15000, "pinse": 25000, "xsj": 15000}
SRC_CAP.update(json.loads(os.environ.get("VIDEO_SRC_CAP", "{}")))
SRC_CAP_DEFAULT = 10000


class CatalogBudget:
    """Count the same eligible identities as prepare(), without retaining full rows.

    VIDEO_MAX_ITEMS remains a limit on distinct published works, not source aliases.
    A separate raw-row ceiling is the sum of the unchanged per-source caps.
    """
    priority = {"missav": 0, "kanav": 1, "xsj": 2, "mrds": 3, "cg51": 4, "pinse": 5, "hanime": 6}

    def __init__(self, items):
        import video_index as vi
        self.vi, self.codes, self.titles, self.count = vi, set(), {}, 0
        for x in sorted(items.values(), key=lambda x: self.priority.get(x["src"], 9)):
            self.add(x)

    def add(self, x):
        vi = self.vi
        if not vi.allowed(x):
            return
        code = vi.code_of(x.get("code"))
        if not code and (x["src"] in ("missav", "xsj") or x["src"] == "kanav" and any(c in ("kanav-1", "kanav-2", "kanav-3") for c in x.get("chan") or [])):
            code = vi.code_of(x.get("title"))
        if code:
            if code not in self.codes:
                self.codes.add(code); self.count += 1
            return
        title = vi.title_key(x)
        if not title:
            self.count += 1
            return
        old = self.titles.get(title)
        rank = self.priority.get(x["src"], 9)
        if old is None:
            self.titles[title] = (rank, 1); self.count += 1
        elif rank == old[0]:
            self.titles[title] = (rank, old[1] + 1); self.count += 1
        elif rank < old[0]:
            self.count += 1 - old[1]; self.titles[title] = (rank, 1)


def crawl_lists(items, cursors):
    """Full catalog, incrementally.  Per list: head pages until two pages bring nothing new (new uploads, fresh
    counters), then the catalog walkers continue from their saved cursor into the back catalog until the list ends
    (empty or repeated page) or the item cap is hit.  One thread per site; the per-host throttle keeps ~1 req/s."""
    import concurrent.futures as cf
    head = int(os.environ.get("LIST_PAGES", "6"))
    deep = int(os.environ.get("BACKFILL_PAGES", "4000"))
    lock = threading.Lock()
    budget = CatalogBudget(items)
    raw_ceiling = max(len(items), sum(SRC_CAP.values()))
    per_src = {}
    for k in items:
        per_src[k.split(":", 1)[0]] = per_src.get(k.split(":", 1)[0], 0) + 1
    by_host = {}
    for pg in _pagers():
        by_host.setdefault(pg[1], []).append(pg)

    def page(fetch, p, cursor):
        for attempt in range(3):
            r = safe(fetch, p)
            if r is not None:
                cursor["last_success"] = int(time.time())
                return r
            cursor["last_error"] = (getattr(_last_failure, "value", None) or {"at": int(time.time()), "kind": "request_failed"})
            if attempt < 2:
                time.sleep(2 ** attempt * 2)
        return None

    def take(key, fetch, ch, ext, p):
        c = cursors.setdefault(key, {"p": head + 1, "done": False})
        got = page(fetch, p, c)
        if got is None:
            return None, 0
        new = 0
        with lock:
            for rank, it in enumerate(got):
                if not it.get("id"):
                    continue
                if f"{it['src']}:{it['id']}" not in items:
                    if budget.count >= MAX_ITEMS or len(items) >= raw_ceiling or per_src.get(it["src"], 0) >= SRC_CAP.get(it["src"], SRC_CAP_DEFAULT):
                        continue
                    budget.add(dict(it, chan=sorted(set(it.get("chan") or []) | {ch["id"]})))
                    new += 1
                    per_src[it["src"]] = per_src.get(it["src"], 0) + 1
                x = upsert(items, it, ch)
                if ext:
                    ext(x, p, rank)
            bump(key.split(":")[0], len(got))
            if new:
                c["last_new_item"] = int(time.time())
        return got, new

    def run(host, pgs):
        for key, _h, walker, fetch, ch, ext in pgs:          # 1) heads
            if key.startswith("missav:genre:"):
                continue
            quiet = 0
            for p in range(1, head + 1):
                if over(.3):
                    return
                got, new = take(key, fetch, ch, ext, p)
                if not got:
                    break
                quiet = quiet + 1 if not new else 0
                if quiet >= 2 and walker:
                    break
        # 2) back catalog: the site's sections take turns page by page, up to the per-site cap
        if host == "missav":
            for pg in pgs:
                c = cursors.setdefault(pg[0], {"p": 1 if pg[0].startswith("missav:genre:") else head + 1, "done": False})
                if c.get("done") and c.get("done_reason") != "three_empty_pages":
                    c.update(done=False, empty=0)
                    c.pop("end", None)
        walk = [pg for pg in pgs if pg[2] and not cursors.setdefault(pg[0], {"p": head + 1, "done": False}).get("done")]
        state = {pg[0]: {"prev": None, "fails": 0} for pg in walk}
        cap = SRC_CAP.get(host, SRC_CAP_DEFAULT)
        for _ in range(deep):
            if not walk:
                return
            for pg in list(walk):
                key, fetch, ch, ext = pg[0], pg[3], pg[4], pg[5]
                if over(.55):
                    return
                if per_src.get(host, 0) >= cap or budget.count >= MAX_ITEMS or len(items) >= raw_ceiling:
                    return
                c, s_ = cursors[key], state[key]
                got, _new = take(key, fetch, ch, ext, c["p"])
                if got is None:
                    s_["fails"] += 1
                    if s_["fails"] >= 5:
                        walk.remove(pg)
                    continue
                s_["fails"] = 0
                ids = [g.get("id") for g in got]
                raw_count = getattr(got, "raw_count", len(got))
                if not raw_count:
                    c["empty"] = c.get("empty", 0) + 1
                    if c["empty"] >= 3:
                        c.update(done=True, end=c["p"], done_reason="three_empty_pages")
                        bump(f"catalog_done:{key}")
                        walk.remove(pg)
                    else:
                        c["p"] += 1
                    continue
                c["empty"] = 0
                if ids and ids == s_["prev"]:
                    c["last_error"] = {"at": int(time.time()), "kind": "repeated_nonempty_page"}
                    bump("catalog_repeat:" + key)
                    walk.remove(pg)  # retry this page next run; never call it exhausted
                    continue
                s_["prev"] = ids
                c["p"] += 1

    with cf.ThreadPoolExecutor(max_workers=len(by_host)) as ex:
        list(ex.map(lambda kv: run(*kv), by_host.items()))


def _apply_detail(x, d, streams):
    x["dt"] = TODAY
    if d.get("banned"):
        x["banned"] = True
        return
    x["desc"] = d.get("desc") or ""
    if not x.get("cover") and d.get("cover"):
        x["cover"] = vr.img(d["cover"])
    for k in ("tags", "actresses", "maker", "director", "label", "jp_title", "localized_title"):
        if d.get(k):
            x[k] = d[k]
    if d.get("code"):
        x["code"] = norm_code(d["code"]) or x.get("code", "")
    if d.get("views"):
        x["views"] = max(d["views"], x.get("views") or 0)
    if d.get("likes"):
        x["likes"] = max(d["likes"], x.get("likes") or 0)
    if x["src"] == "hanime" and d.get("_sources"):
        streams[x["id"]] = {"exp": _exp(d["_sources"]), **d["_sources"]}
        bump("stream")
    bump("detail")


def details(items, streams):
    """One worker per source (the per-host throttle keeps each site at ~1 req/s), all sources in parallel.
    Tags come from detail pages, so every item gets one; re-check every 30 days for new tags/counters."""
    import concurrent.futures as cf
    cap = int(os.environ.get("DETAIL_CAP", "5000"))  # per source per run
    by = {}
    for x in items.values():
        if x["src"] in ("missav", "hanime", "kanav", "mrds", "cg51", "pinse", "xsj") and not x.get("banned") \
                and ((not x.get("tags") and x.get("tag_checked", 0) < TODAY - 7) or not x.get("dt") or x["dt"] < TODAY - 30 or not x.get("description_checked")
                     or (x["src"] == "missav" and not x.get("localized_detail_checked"))
                     or (x["src"] == "cg51" and not x.get("cover"))) \
                and (not x.get("detail_retry") or x["detail_retry"] <= TODAY):
            by.setdefault(x["src"], []).append(x)

    def work(src, todo):
        todo.sort(key=lambda x: (not (src == "cg51" and not x.get("cover")), bool(x.get("tags")), bool(x.get("tag_checked")), bool(x.get("desc")), bool(x.get("dt")), bool(x.get("description_checked")) and (src != "missav" or bool(x.get("localized_detail_checked"))),
                                 x.get("detail_retry", 0), -(x.get("views") or 0)))
        fails = 0
        for x in todo[:cap]:
            if over(.72) or fails >= 15:
                if fails >= 15:
                    bump(f"detail_blocked:{src}")
                return
            if src == "hanime":
                vr._cache.pop("hd:" + x["id"], None)
            d = safe(_raw_detail, src, x["id"])
            if d is None or (not d.get("title") and not d.get("banned")):
                error = getattr(_last_failure, "value", None) or {"at": int(time.time()), "kind": "empty_detail"}
                source_observations.setdefault(src, {})["last_error"] = dict(error, stage="detail")
                attempts = x["detail_attempts"] = min(5, x.get("detail_attempts", 0) + 1)
                x["detail_retry"] = TODAY + min(14, 2 ** (attempts - 1))
                fails += 1
                continue
            fails = 0
            x.pop("detail_attempts", None)
            x.pop("detail_retry", None)
            source_observations.setdefault(src, {})["last_detail_success"] = int(time.time())
            x["tag_checked"] = TODAY
            x["description_checked"] = True
            if src == "missav":
                x["localized_detail_checked"] = True
            _apply_detail(x, d, streams)
    with cf.ThreadPoolExecutor(max_workers=len(by) or 1) as ex:
        list(ex.map(lambda kv: work(*kv), by.items()))


def _raw_detail(src, vid):
    return {"hanime": vr.hanime_detail, "missav": vr.missav_detail, "kanav": vr.kanav_detail,
            "pinse": vr.pinse_detail, "xsj": vr.xsj_detail}.get(
        src, lambda v: vr.typecho_detail(src, v))(vid)


def _exp(sources):
    for u in sources.values():
        m = re.search(r",(\d{10})", u)
        if m:
            return int(m.group(1))
    return 0


def hanime_streams(items, streams, until=.8):
    """refresh MP4 tokens of the most-watched / newest hanime titles (token lives ~11h)."""
    cap = int(os.environ.get("STREAM_CAP", "3000"))
    now = time.time()
    hs = [x for x in items.values() if x["src"] == "hanime" and not x.get("banned")]
    hs.sort(key=lambda x: -(x.get("views") or 0))
    new = sorted(hs, key=lambda x: -int(x["id"]))[:80]
    want = list({x["id"]: x for x in hs[:cap] + new}.values())
    fails = 0
    for x in want:
        if fails >= 10:
            bump("stream_blocked")
            break
        if over(until):
            break
        s = streams.get(x["id"])
        if s and s.get("exp", 0) - now > 6 * 3600:
            continue
        vr._cache.pop("hd:" + x["id"], None)
        d = safe(vr.hanime_detail, x["id"])
        if d and d.get("_sources"):
            fails = 0
            streams[x["id"]] = {"exp": _exp(d["_sources"]), **d["_sources"]}
            bump("stream")
        else:
            fails += 1
    for k in [k for k, v in streams.items() if v.get("exp", 0) < now]:
        streams.pop(k)


JAVDB = os.environ.get("JAVDB_HOST", "https://javdb.com")


def javdb(items):
    cap = int(os.environ.get("JAVDB_CAP", "600"))
    codes = {}
    for x in items.values():
        if x.get("code") and not x.get("banned"):
            codes.setdefault(x["code"], []).append(x)
    def stale(xs):
        j = xs[0].get("js") or {}
        return TODAY - (j.get("d") or 0)
    order = sorted(codes, key=lambda c: (-min(stale(codes[c]), 30), -max(x.get("views") or 0 for x in codes[c])))
    done, fails = 0, 0
    for c in order:
        if fails >= 6:  # blocked (403/Cloudflare) this run: stop, FANZA still runs
            bump("javdb_blocked")
            break
        if done >= cap or over(.88):
            break
        if stale(codes[c]) < 3:
            break
        done += 1
        time.sleep(float(os.environ.get("JAVDB_GAP", "1.5")))
        page = safe(vr.fetch, f"{JAVDB}/search?" + urlencode({"q": c, "f": "all"}))
        if page is None:
            fails += 1
            continue
        fails = 0
        hit = None
        for blk in page.split('class="item"')[1:]:
            t = re.search(r'video-title">\s*<strong>([^<]+)</strong>', blk)
            ck = lambda v: norm_code(v).replace("FC2-PPV", "FC2")
            if t and ck(t.group(1).strip()) == ck(c):
                s = re.search(r"([\d.]+)分,\s*由(\d+)人", blk)
                hit = {"score": float(s.group(1)), "n": int(s.group(2))} if s else {"score": None, "n": 0}
                v = re.search(r'href="(/v/[A-Za-z0-9]+)"', blk)
                if v:
                    hit["u"] = v.group(1)
                break
        rec = (hit or {"score": None, "n": 0}) | {"d": TODAY, "m": bool(hit)}
        for x in codes[c]:
            x["js"] = rec
            if hit and hit.get("n"):
                jh = [p for p in x.get("jh") or [] if p[0] >= TODAY - 400 and p[0] != TODAY]
                jh.append([TODAY, hit["n"]])
                x["jh"] = jh
        bump("javdb_hit" if hit else "javdb_miss")


FANZA_GQL = os.environ.get("FANZA_GQL", "https://api.video.dmm.co.jp/graphql")


FANZA_PAT = {}  # prefix -> cid template learned from confirmed hits, persisted in the index


def fanza_ids(code):
    p, n = code.lower().rsplit("-", 1)
    p = p.replace("-", "")
    n = int(n)
    tpl = ["{p}{n5}", "1{p}{n5}", "{p}{n3}", "118{p}{n5}", "118{p}{n3}", "h_1472{p}{n5}", "h_086{p}{n5}", "13{p}{n5}", "84{p}{n5}"]
    known = FANZA_PAT.get(p)
    order = ([known] if known else []) + [t for t in tpl if t != known]
    return [(t, t.format(p=p, n5=f"{n:05d}", n3=f"{n:03d}")) for t in order]


def _overlap(a, b):
    a, b = set(re.sub(r"\W", "", a or "")), set(re.sub(r"\W", "", b or ""))
    return len(a & b) / max(1, min(len(a), len(b)))


def fanza(items):
    """FANZA user reviews (average ★ of 5, total) by 番号, via the public GraphQL used by video.dmm.co.jp.
    A cid only counts when FANZA has a content for it (high-confidence match)."""
    cap = int(os.environ.get("FANZA_CAP", "1200"))
    codes = {}
    for x in items.values():
        if x.get("code") and not x.get("banned") and x["src"] in ("missav", "kanav") and not x["code"].startswith("FC2"):
            codes.setdefault(x["code"], []).append(x)
    order = sorted(codes, key=lambda c: (TODAY - ((codes[c][0].get("fz") or {}).get("d") or 0) < 7
                                         and not ((codes[c][0].get("fz") or {}).get("m") and "g" not in codes[c][0]["fz"]),
                                         -max(x.get("views") or 0 for x in codes[c]) - ((codes[c][0].get("js") or {}).get("n") or 0)))
    done = 0
    for c in order:
        if done >= cap or left() < 60:
            break
        f0 = codes[c][0].get("fz") or {}
        if TODAY - (f0.get("d") or 0) < 7 and not (f0.get("m") and "g" not in f0):  # backfill genres once
            break
        done += 1
        known = (codes[c][0].get("fz") or {}).get("cid")
        rec = {"d": TODAY, "m": False}
        jp = next((x.get("jp_title") for x in codes[c] if x.get("jp_title")), "")
        acts = {a for x in codes[c] for a in x.get("actresses") or []}
        for tpl, cid in ([(None, known)] if known else fanza_ids(c)):
            time.sleep(float(os.environ.get("FANZA_GAP", "0.4")))
            try:
                r = httpx.post(FANZA_GQL, timeout=20, headers={"User-Agent": vr.UA, "Origin": "https://video.dmm.co.jp"},
                               json={"query": "query($id:ID!){ppvContent(id:$id){id title genres{name} actresses{name} maker{name}} reviewSummary(contentId:$id){average total}}",
                                     "variables": {"id": cid}})
                d = (r.json() or {}).get("data") or {}
            except Exception:  # noqa: BLE001
                bump("fanza_err")
                break
            if d.get("ppvContent"):
                ft = d["ppvContent"].get("title") or ""
                # confirm the cid is the same film: Japanese title overlap, or an actress name in the title
                if jp and _overlap(jp, ft) < 0.4 and not any(a in ft for a in acts):
                    bump("fanza_reject")
                    continue
                if tpl:
                    FANZA_PAT[c.lower().rsplit("-", 1)[0].replace("-", "")] = tpl
                rs = d.get("reviewSummary") or {}
                pc = d["ppvContent"]
                rec = {"d": TODAY, "m": True, "cid": cid, "score": rs.get("average"), "n": rs.get("total") or 0,
                       "g": [g["name"] for g in pc.get("genres") or [] if g.get("name")][:25],
                       "a": [a["name"] for a in pc.get("actresses") or [] if a.get("name")][:8],
                       "mk": (pc.get("maker") or {}).get("name") or ""}
                break
        for x in codes[c]:
            x["fz"] = rec
            if rec.get("n"):
                fh = [p for p in x.get("fh") or [] if p[0] >= TODAY - 400 and p[0] != TODAY]
                fh.append([TODAY, rec["n"]])
                x["fh"] = fh
        bump("fanza_hit" if rec["m"] else "fanza_miss")


DB_PATH = "handoff/video/video.sqlite.gz"


def _release_memory():
    import gc
    gc.collect()
    # Linux/glibc retains free buffers from HTTP JSON/base64 serialization.
    # Return those pages before the next large phase where supported.
    import ctypes
    trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
    if trim is not None:
        trim(0)


def crawl_status(items, cursors):
    sources = {}
    for x in items.values():
        row = sources.setdefault(x["src"], {"raw_count": 0, "tagged": 0})
        row["raw_count"] += 1
        row["tagged"] += bool(x.get("tags"))
    for src, row in sources.items():
        row["tagged_ratio"] = row["tagged"] / row["raw_count"] if row["raw_count"] else 0
        row["cursors"] = {k: v.copy() for k, v in cursors.items() if k.split(":", 1)[0] == src}
        detail = source_observations.get(src, {})
        row["last_detail_success"] = detail.get("last_detail_success")
        row["last_success"] = max([c.get("last_success", 0) for c in row["cursors"].values()] + [detail.get("last_detail_success", 0)]) or None
        row["last_new_item"] = max((c.get("last_new_item", 0) for c in row["cursors"].values()), default=0) or None
        row["last_error"] = max([c["last_error"] for c in row["cursors"].values() if c.get("last_error")] + ([detail["last_error"]] if detail.get("last_error") else []), key=lambda x: x["at"], default=None)
    return {"snapshot_at": int(time.time()), "sources": sources, "raw_total": len(items),
            "limits": {"total": MAX_ITEMS, "missav": SRC_CAP["missav"], "detail_per_source": int(os.environ.get("DETAIL_CAP", "5000"))}}


def log_memory(stage):
    import resource
    rss = int(open("/proc/self/statm").read().split()[1]) * os.sysconf("SC_PAGE_SIZE") if os.path.exists("/proc/self/statm") else None
    print("memory_stage", json.dumps({"stage": stage, "rss_bytes": rss, "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}), flush=True)


def build_db(items, status=None, *, output=None):
    """prebuilt SQLite for the web app (video_db): the app never loads the crawler JSON."""
    import shutil
    import tempfile
    from pathlib import Path
    import video_db

    with tempfile.TemporaryDirectory() as work:
        db = Path(work) / "video.sqlite"
        stats = video_db.build(items, db, consume=True)
        if stats["items"] > MAX_ITEMS:
            raise RuntimeError("validated catalog exceeds VIDEO_MAX_ITEMS")
        import sqlite3
        with sqlite3.connect(db) as con:
            if con.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise RuntimeError("catalog quick_check failed")
            if status is not None:
                status["total"] = stats["items"]
                status["indexed_sources"] = dict(con.execute("SELECT substr(uid,1,instr(uid,':')-1),count(DISTINCT rid) FROM alias GROUP BY 1"))
                tagged = dict(con.execute("SELECT substr(a.uid,1,instr(a.uid,':')-1),count(DISTINCT a.rid) FROM alias a WHERE EXISTS(SELECT 1 FROM f WHERE f.rid=a.rid AND facet='tags') GROUP BY 1"))
                status["jp_total"] = con.execute("SELECT count(*) FROM f WHERE facet='source_group' AND val='jp'").fetchone()[0]
                for src, row in status["sources"].items():
                    row["raw_tagged_ratio"] = row.pop("tagged_ratio")
                    row["count"] = status["indexed_sources"].get(src, 0)
                    row["indexed_tagged"] = tagged.get(src, 0)
                    row["tagged_ratio"] = tagged.get(src, 0) / row["count"] if row["count"] else 0
                con.execute("INSERT OR REPLACE INTO meta VALUES('crawl_status',?)", (json.dumps(status,ensure_ascii=False,separators=(",",":")),))
        log_memory("built")
        # The state has already been saved; release it before compression and
        # base64 uploads, which otherwise overlap the entire catalog in RAM.
        items.clear()
        _release_memory()
        compressed = Path(output) if output is not None else db.with_suffix(".sqlite.gz")
        with db.open("rb") as src, gzip.open(compressed, "wb", compresslevel=6) as dest:
            shutil.copyfileobj(src, dest, length=1 << 20)
        return (compressed if output is not None else compressed.read_bytes()), stats


def main():
    mode = os.environ.get("VIDEO_CRAWL_MODE", "")
    if mode not in ("", "missav-details"):
        raise ValueError("unknown VIDEO_CRAWL_MODE")
    data, sha = load()
    items, streams = data.get("items", {}), data.get("streams", {})
    log_memory("loaded")
    source_observations.clear()
    source_observations.update(data.get("source_diagnostics") or {})
    FANZA_PAT.update(data.get("fanza_pat") or {})
    cursors = data.get("cursors") or {}
    # a list marked finished is re-checked every 3 days from where it stopped (sites keep growing; a single bad
    # page used to end missav:new at p845 for good)
    for k, c in cursors.items():
        if c.get("done") and TODAY - c.get("checked", 0) >= 3:
            c.update(done=False, checked=TODAY)
            bump("catalog_reopen:" + k)
    play = os.environ.get("VIDEO_STREAMS") == "1"   # in-site playback is off: no token refresh
    if play:
        hanime_streams(items, streams, .25)
    else:
        streams = {}
    if mode != "missav-details":
        crawl_lists(items, cursors)
    log_memory("lists")
    details({k: x for k, x in items.items() if x["src"] == "missav"} if mode == "missav-details" else items, streams)
    log_memory("details")
    if play:
        hanime_streams(items, streams, .8)
    else:
        streams = {}
    if mode != "missav-details":
        javdb(items)
        fanza(items)
    for x in items.values():
        snap(x)
    # catalog items are walked once, so "unseen" no longer means gone; banned ones are dropped
    for k in [k for k, x in items.items() if x.get("banned")]:
        items.pop(k)
    # Parsed list/detail caches are no longer used after crawling. Release
    # them before state serialization, rather than carrying them into uploads.
    vr._cache.clear()
    import textmatch
    textmatch.simplify.cache_clear()
    _release_memory()
    import tempfile
    from pathlib import Path
    import shutil
    with tempfile.TemporaryDirectory(prefix="video-state-") as state_work:
        packed = Path(state_work) / "state.json.gz"
        with gzip.open(packed, "wb") as writer:
            encoder = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
            state = {"items": items, "streams": streams, "fanza_pat": FANZA_PAT, "cursors": cursors, "source_diagnostics": source_observations, "built": int(time.time())}
            for chunk in encoder.iterencode(state):
                writer.write(chunk.encode())
        print("items", len(items), "streams", len(streams), json.dumps(stats, sort_keys=True), flush=True)
        if os.environ.get("DATA_TOKEN"):
            body = {"message": "video index", "content": packed}
            if sha:
                body["sha"] = sha
            gh("PUT", body)
        else:
            shutil.copyfile(packed, os.environ.get("OUT", "/tmp/video_index.json.gz"))
    _release_memory()
    status = crawl_status(items, cursors)
    log_memory("before_build")
    with tempfile.TemporaryDirectory(prefix="video-artifact-") as artifact_work:
        gz, st = build_db(items, status, output=Path(artifact_work) / "video.sqlite.gz")
        log_memory("compressed")
        print("db", json.dumps(st), "gz_bytes", artifact_size(gz), flush=True)
        if os.environ.get("DATA_TOKEN"):
            put_parts(gz, f"video db {st['items']}")
        else:
            shutil.copyfile(gz, os.environ.get("DB_OUT", "/tmp/video.sqlite.gz"))



if __name__ == "__main__":
    try:
        main()
    finally:
        import resource
        print("peak_rss_kib", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, flush=True)
