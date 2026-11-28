"""Crawl the 视频 index (runs on GitHub Actions, never on Render).

Builds handoff/video/video_index.json.gz in the private data repo:
  items: {uid: {src,id,title,code,cover,duration,date,tags,actresses,maker,director,label,cat,chan,
                views,likes,like_pct,h:[[day,views,likes]],js:{score,n},jh:[[day,n]],seen,first}}
  streams: {hanime_id: {q: url}} short-lived hanime MP4 urls (token ~11h, refreshed every run)
Re-uses video_reader's parsers and content filters (same rules as the live tab).
Logs stay quiet: counts only, no titles or URLs.

env: DATA_TOKEN (contents:write on the data repo), DATA_REPO, VIDEO_MIN_GAP (default 2),
     BUDGET_MIN (default 55), JAVDB_CAP (default 250), DETAIL_CAP (default 250)
"""
import base64
import gzip
import json
import os
import re
import sys
import time
from urllib.parse import quote, urlencode

os.environ.setdefault("VIDEO_MIN_GAP", "2")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import httpx  # noqa: E402
import video_reader as vr  # noqa: E402

REPO = os.environ.get("DATA_REPO", "he5538847-star/mangaindex-data")
PATH = "handoff/video/video_index.json.gz"
T0 = time.time()
BUDGET = float(os.environ.get("BUDGET_MIN", "55")) * 60
TODAY = int(time.time() // 86400)
CODE = re.compile(r"\b([A-Z]{2,6})-?(\d{2,5})\b")
stats = {}


def left():
    return BUDGET - (time.time() - T0)


def over(frac):
    """stage budget: True once `frac` of the run's time is used (lists .35, details .5, streams .6, javdb .85)."""
    return time.time() - T0 > BUDGET * frac


def bump(k, n=1):
    stats[k] = stats.get(k, 0) + n


def gh(method, body=None):
    tok = os.environ["DATA_TOKEN"]
    h = {"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"}
    url = f"https://api.github.com/repos/{REPO}/contents/{PATH}"
    if method == "GET":
        r = httpx.get(url, headers=h | {"Accept": "application/vnd.github.raw"}, timeout=120, follow_redirects=True)
        meta = httpx.get(url, headers=h, timeout=60)
        sha = meta.json().get("sha") if meta.status_code == 200 else None
        return (r.content if r.status_code == 200 else None), sha
    r = httpx.put(url, headers=h, json=body, timeout=300)
    r.raise_for_status()


def load():
    if not os.environ.get("DATA_TOKEN"):
        seed = os.environ.get("SEED")  # local testing
        return (json.loads(gzip.decompress(open(seed, "rb").read())) if seed else {"items": {}, "streams": {}}), None
    raw, sha = gh("GET")
    if raw and raw[:2] == b"\x1f\x8b":
        return json.loads(gzip.decompress(raw)), sha
    return {"items": {}, "streams": {}}, sha


CODE2 = re.compile(r"(?<![A-Za-z0-9])(FC2[-_ ]?PPV|[A-Za-z]{2,6})[-_ ]?0*(\d{2,7})(?![0-9])", re.I)
NOT_CODE = {"HD", "FHD", "MP", "H", "X", "AV", "VR", "TOP", "NO", "PART", "EP", "VOL", "CH", "S", "PT", "THE", "CD", "BD", "DVD"}


def norm_code(s):
    for m in CODE2.finditer(s or ""):
        p = re.sub(r"[-_ ]", "-", m.group(1).upper())
        if p in NOT_CODE or (p.isalpha() and len(m.group(2)) > 5 and not p.startswith("FC2")):
            continue
        return f"{p}-{int(m.group(2)):03d}"
    return ""


def snap(x):
    """daily snapshot for 120 days, weekly after, 400 days kept."""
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


def safe(fn, *a):
    try:
        return fn(*a)
    except Exception as e:  # noqa: BLE001
        m = re.match(r"([\w.-]+) (\d{3})$", str(e))
        bump("err:" + (f"{m.group(1)}:{m.group(2)}" if m else type(e).__name__))
        return None


def crawl_lists(items):
    pages = int(os.environ.get("LIST_PAGES", "6"))
    for ch in vr.CHANNELS:
        src = ch["src"]
        if src == "hanime":
            for g in [g for g in vr.HANIME_GENRES if g != "新番預告"]:
                for sort in ("views", "new", "week"):
                    for p in range(1, pages + 1):
                        if over(.45):
                            return
                        r = safe(vr.hanime_search, "", g, sort, p)
                        if not r:
                            break
                        for it in r["items"]:
                            x = upsert(items, it, ch)
                            x.setdefault("genre", g)
                        bump("hanime", len(r["items"]))
                        if not r["has_more"]:
                            break
        elif src == "missav":
            for sort in ("new", "views", "month", "week", "day", "like"):
                for p in range(1, pages + 3):
                    if over(.45):
                        return
                    r = safe(vr.missav_search, "", "", sort, p)
                    if not r:
                        break
                    for rank, it in enumerate(r["items"]):
                        x = upsert(items, it, ch)
                        if sort in ("day", "week", "month", "views", "like"):
                            x.setdefault("rk", {})[sort] = (p - 1) * 12 + rank + 1
                            x.setdefault("rkd", {})[sort] = TODAY
                    bump("missav", len(r["items"]))
        elif src == "pinse":
            for sort in ("", "views", "like", "new"):
                for p in range(1, pages + 1):
                    if over(.45):
                        return
                    r = safe(vr.pinse_search, "", sort, p)
                    if not r:
                        break
                    for it in r["items"]:
                        upsert(items, it, ch)
                    bump("pinse", len(r["items"]))
        elif src == "xsj":
            for sec in vr.XSJ_SECTIONS:
                for p in range(1, max(2, pages // 2) + 1):
                    if over(.45):
                        return
                    r = safe(vr.xsj_search, sec, "", p)
                    if not r:
                        break
                    for it in r["items"]:
                        upsert(items, it, ch)
                    bump("xsj", len(r["items"]))
        elif src == "kanav":
            for p in range(1, pages * 2 + 1):
                if over(.45):
                    return
                r = safe(vr.kanav_search, ch["section"], "", "", p)
                if not r:
                    break
                for it in r["items"]:
                    upsert(items, it, ch)
                bump("kanav", len(r["items"]))
        else:
            for p in range(1, pages + 1):
                if over(.45):
                    return
                r = safe(vr.typecho_search, src, ch["section"], "", p)
                if not r:
                    break
                for it in r["items"]:
                    upsert(items, it, ch)
                bump(src, len(r["items"]))


def _apply_detail(x, d, streams):
    x["dt"] = TODAY
    if d.get("banned"):
        x["banned"] = True
        return
    for k in ("tags", "actresses", "maker", "director", "label", "jp_title", "desc"):
        if d.get(k):
            x[k] = d[k] if k != "desc" else d[k][:300]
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
    cap = int(os.environ.get("DETAIL_CAP", "1500"))  # per source per run
    by = {}
    for x in items.values():
        if x["src"] in ("missav", "hanime", "kanav", "mrds", "cg51", "pinse", "xsj") and not x.get("banned") \
                and (not x.get("dt") or x["dt"] < TODAY - 30):
            by.setdefault(x["src"], []).append(x)

    def work(src, todo):
        todo.sort(key=lambda x: (bool(x.get("dt")), -(x.get("views") or 0) - (1e9 if x.get("first") == TODAY else 0)))
        fails = 0
        for x in todo[:cap]:
            if over(.72) or fails >= 15:
                if fails >= 15:
                    bump(f"detail_blocked:{src}")
                return
            if src == "hanime":
                vr._cache.pop("hd:" + x["id"], None)
            d = safe(_raw_detail, src, x["id"])
            if d is None:
                fails += 1
                continue
            fails = 0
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


def main():
    data, sha = load()
    items, streams = data.get("items", {}), data.get("streams", {})
    FANZA_PAT.update(data.get("fanza_pat") or {})
    hanime_streams(items, streams, .25)  # playback first: tokens expiring within 6h
    crawl_lists(items)
    details(items, streams)
    hanime_streams(items, streams, .8)
    javdb(items)
    fanza(items)
    for x in items.values():
        snap(x)
    # forget items unseen for 400 days
    for k in [k for k, x in items.items() if x.get("seen", TODAY) < TODAY - 400]:
        items.pop(k)
    out = gzip.compress(json.dumps({"items": items, "streams": streams, "fanza_pat": FANZA_PAT, "built": int(time.time())},
                                   ensure_ascii=False, separators=(",", ":")).encode())
    print("items", len(items), "streams", len(streams), json.dumps(stats, sort_keys=True))
    if os.environ.get("DATA_TOKEN"):
        body = {"message": "video index", "content": base64.b64encode(out).decode()}
        if sha:
            body["sha"] = sha
        gh("PUT", body)
    else:
        open(os.environ.get("OUT", "/tmp/video_index.json.gz"), "wb").write(out)


if __name__ == "__main__":
    main()
