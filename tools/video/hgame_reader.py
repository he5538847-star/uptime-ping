"""H游戏 catalog: link-out index of 绅游巴士 (gamebus001.cc).

- No files are hosted and no download links are stored: every card links out to
  https://gamebus001.cc/product/<id>.
- The index is built by tools/gamebus_crawl.py (public list API sorted by 热度,
  then per-game details), stored in the private data repo and fetched at runtime
  with EXTERNAL_POP_TOKEN, the same way as the 全网热度 / 轻小说 indexes.
- Quality score = Bayesian-smoothed like rate (likes per 1000 views, prior 10k views) x log10(views)^2,
  so a game needs both a good like rate and real traffic to rank high.
- Filters: 公告 posts, BL, AI-generated games (AI汉化 is fine), and real-person
  leak/偷拍 items are removed. Drawn-minor tags only get a `minor` flag
  (kept in catalog/search, never used for recommendations).
"""
import gzip
import json
import logging
import math
import os
import re
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import httpx

import remote_data
import textmatch
import social_store

SOURCE = "Gamebus"
LABEL = "绅游巴士"
LOG = logging.getLogger("uvicorn.error")
UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148"
IMAGE_HOSTS = ("image.gamebus001.cc",)
IMAGE_PATH = re.compile(r"/[A-Za-z0-9_./-]{1,300}\.(?:jpg|jpeg|png|webp|gif)")
MAX_IMAGE = 8 * 1024 * 1024
GAME_ID = re.compile(r"[1-9][0-9]{0,6}")

BL_TAGS = {"BL", "耽美", "男同", "腐向", "BL向", "男男"}
BL_TITLE = re.compile(r"耽美|男同|腐向|(?<![A-Za-z])BL(?![A-Za-z])|男男")
AI_MADE = re.compile(r"AI\s*(?:生成|绘|作画|画|制作|CG|图|美术|立绘|女友生成)|AIGC|AI换脸|AI脱衣", re.I)
REAL_TAGS = {"真人", "真人动态", "麻豆", "国产", "主播", "女主播", "直播"}
LEAK = re.compile(r"偷拍|偷录|盗摄|监控|针孔|泄露|泄密|流出|曝光|前男友|前女友|报复|迷奸|下药|迷晕|吃瓜|黑料|"
                  r"[\u4e00-\u9fa5]{2,6}(?:大学|中学|高中|学院)")
MINOR_TAGS = {"萝莉", "正太", "雌小鬼", "小学生", "幼女"}
SKIP_CATEGORIES = {"公告"}


def host():
    return (os.environ.get("GAMEBUS_HOST") or "https://gamebus001.cc").rstrip("/")


def link(gid):
    return f"{host()}/product/{int(gid)}"


def blocked(x):
    """True if a game must never be shown (公告 / BL / AI-made / real-person leak)."""
    if (x.get("category") or "") in SKIP_CATEGORIES:
        return True
    tags = set(x.get("tags") or [])
    title = x.get("title") or ""
    text = " ".join([title, x.get("orig") or "", " ".join(tags)])
    if tags & BL_TAGS or BL_TITLE.search(title):
        return True
    if AI_MADE.search(text):
        return True
    if tags & REAL_TAGS and LEAK.search(text + " " + (x.get("intro") or "")):
        return True
    return False


def is_minor(x):
    return bool(set(x.get("tags") or []) & MINOR_TAGS)


def _prepare(items):
    rows = [dict(x) for x in items if not blocked(x)]
    views = sum(x.get("views") or 0 for x in rows) or 1
    prior = (sum(x.get("likes") or 0 for x in rows) / views) if rows else 0.003
    m = float(os.environ.get("HGAME_PRIOR_VIEWS", "10000"))
    for x in rows:
        v, lk = x.get("views") or 0, x.get("likes") or 0
        rate = (lk + m * prior) / (v + m) * 1000
        x["rate"] = round(lk / v * 1000, 2) if v else 0.0
        x["score"] = round(rate * math.log10(v + 10) ** 2, 3)
        x["minor"] = is_minor(x)
    xsite_prepare(rows)
    return rows


# ---------- 全网 (cross-site) numbers: DLsite / VNDB / Steam, matched by tools/hgame_xsite.py ----------
# Combined rating (0-10): vote-weighted mean of DLsite ★x2, VNDB rating/10, Steam positive%x10,
# Bayesian-smoothed toward X_PRIOR with weight X_PRIOR_N so a handful of votes can't top the list.
# 全网热度: per-mille share of each source's catalog-wide total, summed over sources
# (绅游巴士 likes, DLsite sales+收藏, VNDB votes, Steam reviews) - being big on more sites counts more.
# 全网综合 = log10(1 + 100 x 热度) x combined rating (7.0 when no external rating yet).
X_PRIOR, X_PRIOR_N = 7.0, 20
XSRC = {"gamebus": "绅游巴士", "dlsite": "DLsite", "vndb": "VNDB", "steam": "Steam"}
_XT = {}


def _xcounts(x):
    xs = x.get("xs") or {}
    out = {"gamebus": x.get("likes") or 0}
    if "dlsite" in xs:
        out["dlsite"] = (xs["dlsite"].get("dl") or 0) + (xs["dlsite"].get("wish") or 0)
    if "vndb" in xs:
        out["vndb"] = xs["vndb"].get("votes") or 0
    if "steam" in xs:
        out["steam"] = (xs["steam"].get("pos") or 0) + (xs["steam"].get("neg") or 0)
    return out


def _xrating(x):
    xs = x.get("xs") or {}
    parts = []
    if xs.get("dlsite", {}).get("n"):
        parts.append((xs["dlsite"]["star"] * 2, xs["dlsite"]["n"]))
    if xs.get("vndb", {}).get("votes"):
        parts.append((xs["vndb"]["rating"], xs["vndb"]["votes"]))
    st = xs.get("steam") or {}
    if (st.get("pos") or 0) + (st.get("neg") or 0):
        parts.append((st["pos"] / (st["pos"] + st["neg"]) * 10, st["pos"] + st["neg"]))
    n = sum(w for _, w in parts)
    if not n:
        return None, 0
    return round((sum(r * w for r, w in parts) + X_PRIOR * X_PRIOR_N) / (n + X_PRIOR_N), 2), n


def _xheat(counts):
    return round(sum(1000 * c / _XT[s] for s, c in counts.items() if _XT.get(s)), 4)


def _xscore(heat, rating):
    return round(math.log10(1 + 100 * heat) * (rating if rating is not None else X_PRIOR), 3)


def xsite_prepare(rows):
    tot = {}
    for x in rows:
        for s, c in _xcounts(x).items():
            tot[s] = tot.get(s, 0) + c
    _XT.clear()
    _XT.update(tot)
    for x in rows:
        x["x_rating"], x["x_rating_n"] = _xrating(x)
        x["xheat"] = _xheat(_xcounts(x))
        x["xscore"] = _xscore(x["xheat"], x["x_rating"])


def _series_at(series, day, today, current):
    if day >= today:
        return current
    got = None
    for p in series or []:
        if p[0] <= day:
            got = p[1:]
    return got


def xsite_window(x, rng, today):
    """Per-source count gains inside the window, or None if 绅游巴士's own history is too short.
    External sources that started being tracked later count from their first snapshot."""
    cur = _xcounts(x)
    if rng is None:
        dl = (x.get("xs") or {}).get("dlsite")
        if dl:
            cur.update(dlsite_sales=dl.get("dl") or 0, dlsite_wish=dl.get("wish") or 0, dlsite_n=dl.get("n") or 0)
        return cur
    d = window_delta(x, None, today, rng=rng)
    if d is None:
        return None
    out = {"gamebus": d[1]}
    start, end = rng
    xs, xh = x.get("xs") or {}, x.get("xh") or {}
    cd = _created_day(x)
    for s in ("dlsite", "vndb", "steam"):
        if s not in xs:
            continue
        now_row = {"dlsite": [xs[s].get("dl") or 0, xs[s].get("wish") or 0, xs[s].get("n") or 0],
                   "vndb": [xs[s].get("votes") or 0], "steam": [cur.get("steam", 0)]}[s]
        top = _series_at(xh.get(s), end, today, now_row)
        if cd is not None and cd >= start:
            base = [0] * len(now_row)
        else:
            base = _series_at(xh.get(s), start, today, now_row) or (xh.get(s) or [[0, *now_row]])[0][1:]
        if top is None:
            continue
        g = [max(0, a - b) for a, b in zip(top, base)]
        out[s] = g[0] + g[1] if s == "dlsite" else g[0]
        if s == "dlsite":
            out["dlsite_sales"], out["dlsite_wish"], out["dlsite_n"] = g
    return out


# ---------- index ----------
_INDEX_FILE = Path(os.environ.get("HGAME_INDEX_FILE", "/tmp/hgame_index.json.gz"))
_index = {"items": [], "loaded": 0.0, "next": 0.0}
_index_lock = threading.Lock()


def _apply(data):
    _index.update(items=_prepare(data.get("items", [])), loaded=time.time())
    return True


_remote = remote_data.RemoteFile("hgame", "handoff/hgame/gamebus_index.json.gz", _INDEX_FILE, on_load=_apply,
                                 path_env="HGAME_INDEX_PATH", check_env="HGAME_INDEX_REFRESH", check_every=900)


def index():
    """Never block a request on the remote data fetch: refresh in the background, serve what we have."""
    if _remote.local != Path(_INDEX_FILE) or not _index.get("loaded"):
        if _remote.local != Path(_INDEX_FILE) or _remote.value is not None:
            _remote.local, _remote.loaded_mtime = Path(_INDEX_FILE), None
    _remote.get()
    return _index["items"]


def popular_min():
    try:
        return int(os.environ.get("HGAME_POPULAR_MIN_VIEWS", "3000"))
    except ValueError:
        return 3000


# ---------- search (same controls as the manga hub: multi-field query, tag include/exclude,
# loose/strict exclusion, facets, metric + time window ranking, direction) ----------
def _norm(s):
    return re.sub(r"[\s·・:：,，.。!！?？~～\-—_()（）\[\]【】「」『』|/]", "", (s or "").lower())


WINDOWS = {"all": None, "1": 1, "3": 3, "7": 7, "15": 15, "30": 30, "90": 90, "180": 180, "365": 365}
CUSTOM = re.compile(r"(\d{4}-\d{2}-\d{2})~(\d{4}-\d{2}-\d{2})")
METRICS = ("score", "views", "likes", "new", "site_likes", "site_favs", "site_rating", "site_rating_count")
SITE_METRICS = {"site_likes", "site_favs", "site_rating", "site_rating_count"}
# 全网 metrics. Count metrics are window deltas; rating metrics rank by the current rating among games
# that got new votes inside the window (累计: all games that have that rating).
X_METRICS = {"xscore", "xheat", "x_rating", "dl_sales", "dl_wish", "dl_rating", "vndb_rating", "steam_rating"}
METRICS = METRICS + tuple(sorted(X_METRICS))
RATING_PRIOR = (3.5, 3)  # Bayesian mean / weight for 本站评价 so 1 vote of 5★ doesn't top the chart


def _created_day(x):
    try:
        return int(time.mktime(time.strptime(x.get("created") or "", "%Y-%m-%d")) // 86400)
    except ValueError:
        return None


def _day(s):
    return int(time.mktime(time.strptime(s, "%Y-%m-%d")) // 86400)


def window_range(window, today=None):
    """(start_day, end_day) inclusive-ish day numbers, or None for 累计.
    Accepts "all", "1".."365" (last N days) or "YYYY-MM-DD~YYYY-MM-DD" (自定义)."""
    today = int(time.time() // 86400) if today is None else today
    w = str(window or "all")
    if w in WINDOWS:
        return None if WINDOWS[w] is None else (today - WINDOWS[w], today)
    m = CUSTOM.fullmatch(w)
    if not m:
        return None
    try:
        a, b = sorted((_day(m.group(1)), _day(m.group(2))))
    except ValueError:
        return None
    return a, min(b, today)


def _at(x, day, today):
    """(views, likes) as of `day`: the latest snapshot on/before it, or current if day is today+."""
    if day >= today:
        return x.get("views") or 0, x.get("likes") or 0
    got = None
    for d, v, lk in x.get("h") or []:
        if d <= day:
            got = (v, lk)
    return got


def window_delta(x, days, today=None, rng=None):
    """(views, likes) gained in the window, or None if history is too short to say.
    `days` = last N days (None = 累计); or pass rng=(start_day, end_day) for 自定义."""
    today = int(time.time() // 86400) if today is None else today
    if rng is None:
        if days is None:
            return x.get("views") or 0, x.get("likes") or 0
        rng = (today - days, today)
    start, end = rng
    cd = _created_day(x)
    if cd is not None and cd > end:
        return None
    top = _at(x, end, today)
    if top is None:
        return None
    base = (0, 0) if cd is not None and cd >= start else _at(x, start, today)
    if base is None:
        return None
    return max(0, top[0] - base[0]), max(0, top[1] - base[1])


def _wscore(v, lk, prior, m):
    return ((lk + m * prior) / (v + m) * 1000) * math.log10(v + 10) ** 2


def _query_ok(x, terms, negs):
    hay = _norm(" ".join([x.get("title") or "", x.get("orig") or "", " ".join(x.get("tags") or []),
                          x.get("category") or "", x.get("device") or ""]))
    intro = _norm(x.get("intro"))
    rank = 0
    for t in terms:
        if textmatch.ascii_short(t):
            if textmatch.ascii_word(x.get("title"), t) or textmatch.ascii_word(x.get("orig"), t):
                continue
            if textmatch.ascii_word(" ".join(x.get("tags") or []), t):
                rank = max(rank, 1); continue
            return None
        if t in _norm(x.get("title")):
            continue
        if t in hay:
            rank = max(rank, 1)
        elif t in intro:
            rank = max(rank, 2)
        else:
            return None
    if any(n in hay for n in negs):
        return None
    return rank


def _split(v):
    if isinstance(v, (list, tuple, set)):
        return [str(t).strip() for t in v if str(t).strip()]
    return [t.strip() for t in (v or "").split(",") if t.strip()]


def search(q="", inc="", exc="", mode="loose", category="", device="", window="all", metric="score",
           direction="desc", popular=True, max_views=0, hide=(), only=None, page=1, size=24, items=None, today=None,
           tag="", social_data=None, now=None):
    items = index() if items is None else _prepare(items)
    inc, exc = _split(inc) + _split(tag), set(_split(exc))
    words = [w for w in re.split(r"\s+", q or "") if w]
    terms = [_norm(w) for w in words if not w.startswith("-") and _norm(w)]
    negs = [_norm(w[1:]) for w in words if w.startswith("-") and _norm(w[1:])]
    hide = {str(h) for h in hide}
    only = {str(o) for o in only} if only is not None else None
    if only is not None:
        popular = False
    metric = metric if metric in METRICS else "score"
    site = metric in SITE_METRICS
    if site:
        popular = False
        social_data = social_snapshot() if social_data is None else social_data
        now = int(time.time()) if now is None else now
    if today is None:
        today = int((now or time.time()) // 86400)
    rng = window_range(window, today)
    floor = popular_min() if popular and not terms else 0
    m = float(os.environ.get("HGAME_PRIOR_VIEWS", "10000"))
    prior = (sum(x.get("likes") or 0 for x in items) / (sum(x.get("views") or 0 for x in items) or 1)) or 0.003
    rows, missing = [], 0
    for x in items:
        if str(x.get("id")) in hide or (only is not None and str(x.get("id")) not in only):
            continue
        if floor and (x.get("views") or 0) < floor:
            continue
        if max_views and (x.get("views") or 0) >= max_views:
            continue
        tags = set(x.get("tags") or [])
        known = "tags" in x
        if inc and not all(t in tags for t in inc):
            continue
        if exc:
            if mode == "strict" and not known:
                continue
            if tags & exc:
                continue
        if category and (x.get("category") or "") != category:
            continue
        if device and device not in (x.get("device") or "").split(","):
            continue
        rank = _query_ok(x, terms, negs) if (terms or negs) else 0
        if rank is None:
            continue
        if site:
            slk, sfv, rsum, rcnt = site_window(social_data.get(str(x.get("id")), {}), rng, now)
            if not {"site_likes": slk, "site_favs": sfv}.get(metric, rcnt):
                continue
            mu, w = RATING_PRIOR
            val = {"site_likes": slk, "site_favs": sfv, "site_rating_count": rcnt,
                   "site_rating": round((rsum + mu * w) / (rcnt + w), 3)}[metric]
            rows.append((rank, val, x, slk, sfv))
            continue
        if metric in X_METRICS:
            g = xsite_window(x, rng, today)
            if g is None:
                missing += 1
                continue
            val = _xmetric(x, metric, g)
            if val is None:
                continue
            rows.append((rank, val, x, g.get("gamebus", 0), g.get("dlsite", 0)))
            continue
        d = window_delta(x, None, today, rng=rng) if rng else window_delta(x, None, today)
        if d is None:
            missing += 1
            continue
        v, lk = d
        val = {"views": v, "likes": lk, "score": round(_wscore(v, lk, prior, m), 3),
               "new": _created_day(x) or 0}[metric]
        rows.append((rank, val, x, v, lk))
    facets = {"tags": {}, "category": {}, "device": {}}
    for _, _, x, _, _ in rows:
        for t in x.get("tags") or []:
            facets["tags"][t] = facets["tags"].get(t, 0) + 1
        c = x.get("category") or ""
        if c:
            facets["category"][c] = facets["category"].get(c, 0) + 1
        for dv in (x.get("device") or "").split(","):
            if dv:
                facets["device"][dv] = facets["device"].get(dv, 0) + 1
    facets = {k: sorted(v.items(), key=lambda p: -p[1])[:60] for k, v in facets.items()}
    sign = -1 if direction != "asc" else 1
    rows.sort(key=lambda r: (r[0], sign * r[1], -(r[2].get("hot") or 0)))
    total = len(rows)
    page = max(1, int(page))
    out = []
    for _, val, x, v, lk in rows[(page - 1) * size: page * size]:
        out.append(dict(x, window_views=v, window_likes=lk, value=val))
    return {"total": total, "page": page, "size": size, "items": out, "facets": facets,
            "window": str(window), "metric": metric, "history_short": missing}


def tag_counts(items=None):
    items = index() if items is None else _prepare(items)
    counts = {}
    for x in items:
        for t in x.get("tags") or []:
            counts[t] = counts.get(t, 0) + 1
    return sorted(counts.items(), key=lambda p: -p[1])


def get(gid, items=None):
    items = index() if items is None else _prepare(items)
    return next((x for x in items if str(x.get("id")) == str(gid)), None)


# ---------- site-own 点赞 / 收藏 / 评价 (per user, timestamped, stored next to user data) ----------
SOCIAL_FILE = "hgame_social.json"
_social = {"data": None, "sha": None}
_social_lock = threading.Lock()
KINDS = ("like", "fav")


def _social_load():
    import users
    if _social["data"] is None:
        raw, sha = users._get(SOCIAL_FILE)
        _social.update(data=json.loads(raw) if raw else {}, sha=sha)
    return _social["data"]


def _social_save(msg):
    _store.changed(msg)          # write-behind: saved with other taps by the next flush


_store = social_store.Store(__name__, SOCIAL_FILE, _social_lock, _social_load)


def social_snapshot():
    """Shared read-only view (cached per change)."""
    return _store.snapshot()


def social(gid, uid=None, data=None):
    d = (social_snapshot() if data is None else data).get(str(gid), {})
    rates = d.get("rate", {})
    avg = round(sum(r[0] for r in rates.values()) / len(rates), 2) if rates else None
    return {"site_likes": len(d.get("like", {})), "site_favs": len(d.get("fav", {})),
            "site_rating": avg, "site_rating_count": len(rates),
            "liked": bool(uid and uid in d.get("like", {})), "faved": bool(uid and uid in d.get("fav", {})),
            "my_rating": (rates.get(uid) or [None])[0] if uid else None}


def toggle(gid, uid, kind, on, now=None):
    if kind not in KINDS:
        raise ValueError("kind")
    with _social_lock:
        m = _social_load().setdefault(str(gid), {}).setdefault(kind, {})
        if on:
            m.setdefault(uid, int(now or time.time()))
        else:
            m.pop(uid, None)
        _social_save(f"hgame {kind}")
    return social(gid, uid)


def rate(gid, uid, stars, now=None):
    with _social_lock:
        m = _social_load().setdefault(str(gid), {}).setdefault("rate", {})
        if stars:
            m[uid] = [max(1, min(5, int(stars))), int(now or time.time())]
        else:
            m.pop(uid, None)
        _social_save("hgame rating")
    return social(gid, uid)


def mine(uid, kind, data=None):
    data = social_snapshot() if data is None else data
    return [k for k, v in data.items() if uid in v.get(kind, {})]


def xlinks(x):
    xm = x.get("xm") or {}
    out = {}
    if xm.get("dlsite"):
        out["dlsite"] = f"https://www.dlsite.com/maniax/work/=/product_id/{xm['dlsite']}.html"
    if xm.get("vndb"):
        out["vndb"] = f"https://vndb.org/{xm['vndb']}"
    if xm.get("steam"):
        out["steam"] = f"https://store.steampowered.com/app/{int(xm['steam'])}/"
    return out


def _xmetric(x, metric, g):
    xs = x.get("xs") or {}
    if metric == "xheat":
        return _xheat({s: g[s] for s in XSRC if s in g}) or None
    if metric == "xscore":
        h = _xheat({s: g[s] for s in XSRC if s in g})
        return _xscore(h, x.get("x_rating")) if h else None
    if metric == "x_rating":
        return x.get("x_rating") if x.get("x_rating") is not None and any(g.get(s) for s in ("dlsite", "vndb", "steam")) else None
    if metric in ("dl_sales", "dl_wish", "dl_rating"):
        if "dlsite" not in xs:
            return None
        if metric == "dl_sales":
            return g.get("dlsite_sales", 0) or None
        if metric == "dl_wish":
            return g.get("dlsite_wish", 0) or None
        n = xs["dlsite"].get("n") or 0
        return round((xs["dlsite"]["star"] * n + 3.5 * 10) / (n + 10), 3) if n and g.get("dlsite_n", n) else None
    if metric == "vndb_rating":
        v = xs.get("vndb") or {}
        return round((v["rating"] * v["votes"] + X_PRIOR * 10) / (v["votes"] + 10), 3) if v.get("votes") and g.get("vndb") else None
    if metric == "steam_rating":
        st = xs.get("steam") or {}
        n = (st.get("pos") or 0) + (st.get("neg") or 0)
        return round((st["pos"] + 0.7 * 10) / (n + 10) * 100, 2) if n and g.get("steam") else None
    return None


def site_window(d, rng, now):
    """Site-own counts inside the window: (likes, favs, rating_sum, rating_count).
    rng = None (累计), an int N (last N days) or (start_day, end_day)."""
    if rng is None:
        lo, hi = 0, float("inf")
    elif isinstance(rng, int):
        lo, hi = now - rng * 86400, float("inf")
    else:
        lo, hi = rng[0] * 86400, (rng[1] + 1) * 86400
        if rng[1] >= now // 86400:
            lo, hi = now - (now // 86400 - rng[0]) * 86400, float("inf")
    ok = lambda t: lo <= t < hi
    lk = sum(1 for t in d.get("like", {}).values() if ok(t))
    fv = sum(1 for t in d.get("fav", {}).values() if ok(t))
    rs = [r[0] for r in d.get("rate", {}).values() if ok(r[1])]
    return lk, fv, sum(rs), len(rs)


# ---------- covers ----------
def check_image_url(url):
    p = urlsplit(url or "")
    if p.scheme != "https" or p.hostname not in IMAGE_HOSTS or p.query or p.fragment \
            or ".." in p.path or not IMAGE_PATH.fullmatch(p.path):
        raise ValueError("image url not allowed")
    return url


class ImageUnavailable(Exception):
    pass


def fetch_image(url):
    check_image_url(url)
    try:
        r = httpx.get(url, headers={"User-Agent": UA, "Referer": host() + "/"}, timeout=20)
    except httpx.HTTPError as exc:
        raise ImageUnavailable() from exc
    mime = r.headers.get("content-type", "").split(";")[0]
    if r.status_code != 200 or not mime.startswith("image/") or len(r.content) > MAX_IMAGE:
        raise ImageUnavailable()
    return r.content, mime
