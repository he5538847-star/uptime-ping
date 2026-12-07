"""视频 index as a prebuilt SQLite file (full catalogs: 50k-100k items on a 512 MB box).

Actions (tools/video_crawl.py) crawls the source sites, then `build()` runs video_index.prepare() (taxonomy, dedupe,
ratings, heat) and writes everything the web app needs into one SQLite file:
  v      one row per merged title: filter columns + card JSON + detail JSON + the slim record for custom windows
  f      (facet, value, rid) rows: tags / 女优 / 厂牌 / 导演 / 上传者 / 站点 / 分类 / 频道 / 时长 / 中字
  m      precomputed (window, rid) metric values for every standard window (24h .. 累计)
  alias  every source uid (incl. merged duplicates) -> rid
  meta   built time, rating calibration, totals
The app downloads it (remote_data, sha check), opens it read-only and answers searches with SQL; nothing but a
small page cache stays in RAM.  Search semantics, facet counts and sort order match video_index.search().
Playback is not done in-site: every card links to its source page ("origin").
"""
import gzip
import json
import logging
import os
import shutil
import sqlite3
import threading
import time
from pathlib import Path

import hgame_reader as hg
import remote_data
import video_index as vi
import video_reader as vr

LOG = logging.getLogger("uvicorn.error")
WINDOWS = ("all", "1", "3", "7", "15", "30", "90", "180", "365")
MCOLS = ("score", "heat", "rating", "likes", "new", "views")   # precomputed per window
FACETS = vi.FACETS
SCHEMA = """
CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE v(rid INTEGER PRIMARY KEY, uid TEXT, src TEXT, xscore REAL, hay TEXT, title_n TEXT, codes TEXT,
               rel TEXT, card TEXT, detail TEXT, mx TEXT, description TEXT NOT NULL,
               description_n TEXT NOT NULL, tags_n TEXT NOT NULL);
CREATE TABLE video_lookup(rid INTEGER PRIMARY KEY, hay TEXT NOT NULL, title_n TEXT NOT NULL, codes TEXT NOT NULL);
CREATE INDEX video_lookup_codes ON video_lookup(codes);
CREATE VIRTUAL TABLE video_fts USING fts5(title, description, tags, tokenize='trigram');
CREATE TRIGGER video_fts_insert AFTER INSERT ON v BEGIN
    INSERT INTO video_lookup VALUES(new.rid, new.hay, new.title_n, new.codes);
    INSERT INTO video_fts(rowid, title, description, tags)
    VALUES(new.rid, new.title_n, new.description_n || char(10) || new.description, new.tags_n);
END;
CREATE TRIGGER video_fts_delete AFTER DELETE ON v BEGIN
    DELETE FROM video_lookup WHERE rid=old.rid;
    DELETE FROM video_fts WHERE rowid=old.rid;
END;
CREATE TRIGGER video_fts_update AFTER UPDATE OF rid, hay, title_n, codes, description, description_n, tags_n ON v BEGIN
    DELETE FROM video_lookup WHERE rid=old.rid;
    INSERT INTO video_lookup VALUES(new.rid, new.hay, new.title_n, new.codes);
    DELETE FROM video_fts WHERE rowid=old.rid;
    INSERT INTO video_fts(rowid, title, description, tags)
    VALUES(new.rid, new.title_n,
        CASE WHEN new.description<>old.description AND new.description_n=old.description_n THEN new.description
             ELSE new.description_n || char(10) || new.description END, new.tags_n);
END;
CREATE TABLE f(facet TEXT, val TEXT, rid INTEGER);
CREATE TABLE inferred_tag(
    tag TEXT NOT NULL, rid INTEGER NOT NULL, source TEXT NOT NULL DEFAULT 'inferred',
    PRIMARY KEY(tag,rid)
) WITHOUT ROWID;
CREATE INDEX inferred_tag_rid ON inferred_tag(rid,tag);
CREATE TABLE m(w TEXT, rid INTEGER, score REAL, score_w, heat REAL, heat_w, rating REAL, rating_w, likes REAL, likes_w,
               new REAL, new_w, views REAL, views_w, PRIMARY KEY(w, rid)) WITHOUT ROWID;
CREATE TABLE alias(uid TEXT PRIMARY KEY, rid INTEGER) WITHOUT ROWID;
"""
INDEXES = """
CREATE INDEX f_fv ON f(facet, val, rid);
CREATE INDEX f_fr ON f(facet, rid, val);
CREATE INDEX v_date ON v(substr(json_extract(card,'$.date'),1,10));
"""


def origin(src, vid):
    """the source page a card opens (new tab)."""
    vid = str(vid)
    if src == "hanime":
        return f"{vr.HANIME_HOST}/watch?v={vid}"
    if src == "missav":
        return f"{vr.MISSAV_HOSTS[0] if vr.MISSAV_HOSTS else 'https://missav123.com'}/cn/{vid}"
    if src in ("mrds", "cg51"):
        return f"{vr.family(src)[0]}/archives/{vid}/"
    if src == "kanav":
        return f"{vr.KANAV_HOST}/index.php/vod/play/id/{vid}/sid/1/nid/1.html"
    if src == "pinse":
        return f"{vr.PINSE_HOST}/v/{vid}"
    if src == "xsj":
        return f"{vr.XSJ_HOST}/index.php/vod/play/id/{vid}/sid/1/nid/1.html"
    return ""


def _mx(x):
    """the numbers _metric() needs, for custom windows and 本站★ merges (no text)."""
    keep = ("uid", "src", "id", "views", "likes", "h", "jh", "fh", "js", "fz", "like_pct", "date", "views_all",
            "created_day", "x_rating", "x_rating_n", "xheat", "xscore")
    out = {k: x[k] for k in keep if x.get(k) not in (None, "", [], {})}
    out["_alt_rows"] = [{k: a[k] for k in keep if a.get(k) not in (None, "", [], {})} for a in x.get("_alt_rows", [])]
    return out


def _j(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"))


SOURCE_GROUPS = {"missav,kanav": "jp", "hanime,mrds,cg51,pinse,xsj": "other"}
DOMESTIC_CATEGORIES = ("国产", "国产AV", "国产传媒")
KANAV_DOMESTIC_CHANNELS = ("kanav-4", "kanav-30", "kanav-32")


def _group_sql(prefix=""):
    domestic = ", ".join(map(repr, DOMESTIC_CATEGORIES))
    channels = ", ".join(map(repr, KANAV_DOMESTIC_CHANNELS))
    return (f"CASE WHEN {prefix}src='missav' OR ({prefix}src='kanav' AND "
            f"coalesce(json_extract({prefix}card,'$.cat'),'') NOT IN ({domestic}) "
            f"AND NOT EXISTS(SELECT 1 FROM f WHERE f.rid={prefix}rid AND f.facet='chan' AND f.val IN ({channels}))) "
            "THEN 'jp' ELSE 'other' END")

def _bigrams(value):
    return " ".join(dict.fromkeys(value[i:i + 2].encode("utf8").hex() for i in range(len(value) - 1)))

def ensure_bigram_search(path):
    with sqlite3.connect(str(path), timeout=30) as con:
        if con.execute("SELECT 1 FROM meta WHERE k='search_bigrams'").fetchone():
            return
        columns = {row[1] for row in con.execute("PRAGMA table_info(v)")}
        if "description_n" not in columns:
            return
        con.execute("PRAGMA cache_size=-8192")
        con.execute("PRAGMA temp_store=FILE")
        con.execute("BEGIN IMMEDIATE")
        if con.execute("SELECT 1 FROM meta WHERE k='search_bigrams'").fetchone():
            return
        con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS video_bi USING fts5(g,content='',detail=none)")
        rows = con.execute("SELECT rid,hay,description_n FROM v")
        con.executemany("INSERT INTO video_bi(rowid,g) VALUES(?,?)",
                        ((rid, _bigrams(hay + "\n" + desc)) for rid,hay,desc in rows))
        con.execute("INSERT INTO video_bi(video_bi) VALUES('optimize')")
        con.execute("INSERT INTO meta VALUES('search_bigrams','true')")

def ensure_source_groups(path):
    """Backfill locally cached catalog artifacts, including older producer versions."""
    try:
        with sqlite3.connect(str(path), timeout=30) as con:
            if con.execute("SELECT 1 FROM meta WHERE k='source_groups'").fetchone():
                return
            con.execute("DELETE FROM f WHERE facet='source_group'")
            con.execute(f"INSERT INTO f SELECT 'source_group', {_group_sql('v.')}, v.rid FROM v")
            con.execute("INSERT INTO meta VALUES('source_groups','true')")
    except sqlite3.Error:
        LOG.warning("Video source groups could not be cached for %s", path)

def build(raw_items, path, built=None, now=None, *, consume=False):
    """raw crawler items -> SQLite file at `path`. Returns stats."""
    now = int(now or time.time())
    today = now // 86400
    keep = vi.hanime_stream
    vi.hanime_stream = lambda *a, **k: {}   # no in-site playback; never load the legacy JSON index here
    try:
        result = _build(raw_items, path, built, now, today, consume=consume)
        ensure_source_groups(path)
        ensure_bigram_search(path)
        result["bytes"] = Path(path).stat().st_size
        return result
    finally:
        vi.hanime_stream = keep


_INFERRED_SYNONYMS = {
    "不戴胸围": ("不戴胸围", "不戴胸罩", "不穿胸罩", "不穿奶罩", "ノーブラ"),
}


def _inferred_tags(rows):
    labels = set()
    for row in rows:
        text = " ".join((row.get("title") or "", row.get("desc") or ""))
        search_text = vi.qnorm(text)
        for label, variants in _INFERRED_SYNONYMS.items():
            if any(vi.qnorm(v) in search_text for v in variants):
                labels.add(label)
        if vi.re.search(r"\bno[\s-]+bra\b", text, vi.re.I):
            labels.add("不戴胸围")
    return sorted(labels)


def _build(raw_items, path, built, now, today, *, consume=False):
    if consume:
        # The source snapshot is already persisted. Discard rows rejected by
        # the EXISTING prepare() predicate before allocating normalized rows.
        # This changes allocation order only, never the content policy.
        for uid in list(raw_items):
            row = raw_items[uid]
            probe = row if row.get("src") else dict(row, src=uid.split(":", 1)[0])
            if not vi.allowed(probe):
                del raw_items[uid]
        import gc, ctypes
        gc.collect()
        trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
        if trim is not None:
            trim(0)
    xs = vi.prepare(raw_items, copy_rows=not consume, search_fields=False, compact=consume)
    history_ready = any(len(x.get("h") or []) > 1 for x in xs)
    if consume:
        raw_items.clear()
    path = Path(path)
    path.unlink(missing_ok=True)
    con = sqlite3.connect(path)
    con.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA page_size=4096; PRAGMA cache_size=-8192; PRAGMA temp_store=FILE;" + SCHEMA)
    rngs = {w: hg.window_range(w, today) for w in WINDOWS}
    vrows, frows, mrows, arows = [], [], [], []
    for rid, x in enumerate(xs, 1):
        if consume:
            vi.finish_row(x)
        vi._relevance_fields(x)
        card = vi._card(dict(x, _alt_rows=x.get("_alt_rows", [])))
        card.pop("playable", None)
        card["origin"] = origin(x["src"], x["id"])
        descriptions = list(dict.fromkeys(row["desc"] for row in [x, *x.get("_alt_rows", [])] if row.get("desc")))
        description = "\n".join(descriptions)
        det = vi.detail_card(x)
        det["desc"] = descriptions[0] if descriptions else ""
        inferred = _inferred_tags([x, *x.get("_alt_rows", [])])
        con.executemany("INSERT INTO inferred_tag(tag,rid) VALUES(?,?)", ((tag, rid) for tag in inferred))
        det["inferred_tags"] = inferred
        for b in det.get("breakdown", []):
            if b.get("s"):
                b["origin"] = origin(b["s"], b["id"])
        det = {k: v for k, v in det.items() if k not in card or k == "breakdown"}
        det.pop("playable", None)
        rel = {"p": sorted(x["_people"]), "c": sorted(x["_codes"]), "t": x.get("title") or "",
               "g": x.get("tags") or [], "o": x.get("orig") or ""}
        vrows.append((rid, x["uid"], x["src"], x.get("xscore") or 0, x["_hay"], x["_title"],
                      " ".join(sorted(x["_codes"])), _j(rel), _j(card), _j(det), _j(_mx(x)), description,
                      "\n".join(vi.qnorm(d) for d in descriptions), "\n".join(vi.qnorm(t) for t in x["tags"])))
        for fct in FACETS:
            for val in dict.fromkeys(vi._fval(x, fct)):
                frows.append((fct, str(val), rid))
        arows.append((x["uid"], rid))
        for a in x.get("alts", []):
            arows.append((f"{a['src']}:{a['id']}", rid))
        for w, rng in rngs.items():
            row, keep = [w, rid], False
            for mc in MCOLS:
                v, wv = vi._metric(x, mc, rng, today, {}, now)
                row += [v, wv]
                keep = keep or v is not None or wv == "missing"
            if keep:
                mrows.append(tuple(row))
        for key in ("_hay", "_title", "_people", "_codes"):
            x.pop(key, None)
        if len(vrows) >= 500:
            _flush(con, vrows, frows, mrows, arows)
        if consume:
            xs[rid - 1] = None
    _flush(con, vrows, frows, mrows, arows)
    con.executescript(INDEXES)
    con.execute("INSERT INTO video_fts(video_fts) VALUES('optimize')")
    meta = {"built": built or now, "today": today, "bias": vi._BIAS, "xt": vi._XT, "count": len(xs),
            "description_fts": True, "video_lookup": True, "inferred_tags": True, "history_ready": history_ready}
    con.executemany("INSERT INTO meta VALUES(?,?)", [(k, _j(v)) for k, v in meta.items()])
    con.commit()
    con.execute("ANALYZE")
    con.commit()
    con.execute("VACUUM")
    con.close()
    return {"items": len(xs), "bytes": path.stat().st_size}


def _flush(con, vrows, frows, mrows, arows):
    con.executemany("INSERT INTO v VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", vrows)
    con.executemany("INSERT INTO f VALUES(?,?,?)", frows)
    con.executemany(f"INSERT INTO m VALUES({','.join('?' * (2 + 2 * len(MCOLS)))})", mrows)
    con.executemany("INSERT OR IGNORE INTO alias VALUES(?,?)", arows)
    for r in (vrows, frows, mrows, arows):
        r.clear()


# ---------- runtime ----------
_FILE = Path(os.environ.get("VIDEO_DB_GZ", "/tmp/video.sqlite.gz"))
_state = {"path": None, "meta": {}, "loaded": 0.0}
_tl = threading.local()


def _open_gz(path):
    """remote_data parse hook: gunzip next to the download, swap in atomically, return the db path."""
    dst = Path(str(path).replace(".gz", "")).with_suffix(f".{int(time.time() * 1000)}.sqlite")
    with gzip.open(path, "rb") as src, open(dst, "wb") as out:
        shutil.copyfileobj(src, out, 1 << 20)
    con = sqlite3.connect(f"file:{dst}?mode=ro", uri=True)
    meta = {k: json.loads(v) for k, v in con.execute("SELECT k, v FROM meta")}
    con.close()
    return {"path": str(dst), "meta": meta}


def _apply(val):
    old = _state.get("path")
    _state.update(path=val["path"], meta=val["meta"], loaded=time.time())
    vi._BIAS.clear()
    vi._BIAS.update(val["meta"].get("bias") or {})
    vi._XT.clear()
    vi._XT.update(val["meta"].get("xt") or {})
    if old and old != val["path"]:
        threading.Timer(120, lambda: Path(old).unlink(missing_ok=True)).start()  # in-flight queries finish first
    return True


_remote = remote_data.RemoteFile("video_db", "handoff/video/video.sqlite.gz", str(_FILE), parse=_open_gz,
                                 on_load=_apply, path_env="VIDEO_DB_PATH", check_env="VIDEO_INDEX_REFRESH",
                                 check_every=900, limit=400 << 20)


def ready():
    _remote.get()
    return bool(_state["path"])


def index():
    """warm hook (section_api.warm): starts the download; returns the item count."""
    ready()
    return _state["meta"].get("count", 0)


def use(path):
    """tests / local: point the runtime at a built file."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    meta = {k: json.loads(v) for k, v in con.execute("SELECT k, v FROM meta")}
    con.close()
    _state["path"] = None
    _apply({"path": str(path), "meta": meta})


def _con():
    p = _state["path"]
    c = getattr(_tl, "con", None)
    if c is None or getattr(_tl, "p", None) != p:
        if c is not None:
            c.close()
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, check_same_thread=False)
        c.execute("PRAGMA cache_size=-1500")      # 1.5 MB page cache per worker thread (OS page cache does the rest)
        c.execute("PRAGMA temp_store=MEMORY")
        _tl.con, _tl.p = c, p
    return c


def meta():
    ready()
    return _state["meta"]


def get(uid):
    """full detail for a source uid (any merged duplicate resolves to its title), or None."""
    if not ready():
        return None
    c = _con()
    r = c.execute("SELECT v.uid, card, detail FROM alias JOIN v USING(rid) WHERE alias.uid=?", (uid,)).fetchone()
    if not r:
        return None
    return json.loads(r[1]) | json.loads(r[2])


def tag_counts():
    if not ready():
        return []
    return _con().execute("SELECT val, count(*) n FROM f WHERE facet='tags' GROUP BY val ORDER BY n DESC LIMIT 400").fetchall()


def _cond_text(terms, negs, qcode):
    """SQL superset of video_index.relevance(): any synonym in the haystack, or one title bigram (fuzzy tier)."""
    where, args = [], []
    per = []
    for t in terms:
        alts = []
        for v in vi._variants(t):
            alts.append("instr(hay, ?)>0")
            args.append(v)
        if len(t) >= 3:
            for g in {t[i:i + 2] for i in range(len(t) - 1)}:
                alts.append("instr(title_n, ?)>0")
                args.append(g)
        per.append("(" + " OR ".join(alts) + ")")
    if per:
        where.append("(" + " AND ".join(per) + ")")
    if qcode:
        where = ["(instr(codes, ?)>0" + (" OR " + where[0] if where else "") + ")"]
        args = [qcode] + args
    for n in negs:
        where.append("instr(hay, ?)=0")
        args.append(n)
    return where, args


def search(q="", inc=(), exc=(), mode="loose", facets=None, window="all", metric="xscore", direction="desc",
           hide=(), only=None, page=1, size=24, social_data=None, now=None):
    if not ready():
        return {"total": 0, "page": 1, "size": size, "items": [], "facets": {f: [] for f in FACETS},
                "window": str(window), "metric": metric, "history_short": 0, "loading": True}
    now = int(time.time()) if now is None else now
    today = now // 86400
    m = _state["meta"]
    std = str(window or "all") in WINDOWS
    rng = hg.window_range(window, today)
    metric = {"favorites": "favs", "quality": "rating", "xscore": "score", "xheat": "heat",
              "x_rating": "rating", "src_likes": "likes"}.get(metric, metric)
    metric = metric if metric in vi.METRICS else "score"
    words = [w for w in vi.re.split(r"\s+", q or "") if w]
    pos = [w for w in words if not w.startswith("-")]
    terms = [vi.qnorm(w) for w in pos if vi.qnorm(w)]
    negs = [vi.qnorm(w[1:]) for w in words if w.startswith("-") and vi.qnorm(w[1:])]
    qcode = vi.code_of(" ".join(pos)) if pos else ""
    if qcode and vi.qnorm(qcode) == vi.qnorm(" ".join(pos)).lstrip("0"):
        terms = []
    elif qcode and not vi.re.fullmatch(r"[A-Za-z0-9 _-]+", " ".join(pos)):
        qcode = ""
    phrase = vi.qnorm(" ".join(pos)) if len(terms) > 1 else (terms[0] if terms else "")
    inc = [vi.ntag(t) for t in inc if vi.ntag(t)]
    exc = sorted({vi.ntag(t) for t in exc} - {""})
    facets = {k: list(v) for k, v in (facets or {}).items() if k in FACETS and v}
    c = _con()
    c.execute("DROP TABLE IF EXISTS temp.b")
    c.execute("CREATE TEMP TABLE b(rid INTEGER PRIMARY KEY)")
    where, args = [], []
    for t in inc:
        where.append("rid IN (SELECT rid FROM f WHERE facet='tags' AND val=?)")
        args.append(t)
    if exc:
        where.append(f"rid NOT IN (SELECT rid FROM f WHERE facet='tags' AND val IN ({','.join('?' * len(exc))}))")
        args += exc
    if mode == "strict" and exc:
        where.append("rid IN (SELECT rid FROM f WHERE facet='tags')")
    tw, ta = _cond_text(terms, negs, qcode)
    where += tw
    args += ta
    hide = set(hide or ())
    rel = {}
    sql_where = (" WHERE " + " AND ".join(where)) if where else ""
    if terms or qcode or hide or only is not None:
        keep = []
        cols = "rid, uid, hay, title_n, rel" if (terms or qcode) else "rid, uid, '', '', ''"
        for rid, uid, hay, title_n, rj in c.execute(f"SELECT {cols} FROM v{sql_where}", args):
            if uid in hide or (only is not None and uid not in only):
                continue
            if terms or qcode:
                r = json.loads(rj)
                x = {"_hay": hay, "_title": title_n, "_people": set(r["p"]), "_codes": set(r["c"]),
                     "title": r["t"], "tags": r["g"], "orig": r["o"]}
                tier = vi.relevance(x, qcode, phrase, terms)
                if tier is None:
                    continue
                rel[rid] = tier
            keep.append((rid,))
        c.executemany("INSERT INTO b VALUES(?)", keep)
    else:
        c.execute(f"INSERT INTO b SELECT rid FROM v{sql_where}", args)
    # facet selections
    sel = {}
    for k, vals in facets.items():
        name = f"s_{k}"
        c.execute(f"DROP TABLE IF EXISTS temp.{name}")
        c.execute(f"CREATE TEMP TABLE {name}(rid INTEGER PRIMARY KEY)")
        c.execute(f"INSERT OR IGNORE INTO {name} SELECT f.rid FROM f JOIN b ON b.rid=f.rid "
                  f"WHERE facet=? AND val IN ({','.join('?' * len(vals))})", [k] + [str(v) for v in vals])
        sel[k] = name
    counts = {}
    for fct in FACETS:
        joins = " ".join(f"JOIN {t} ON {t}.rid=f.rid" for k, t in sel.items() if k != fct)
        counts[fct] = [list(r) for r in c.execute(
            f"SELECT val, count(*) n FROM f JOIN b ON b.rid=f.rid {joins} WHERE facet=? GROUP BY val "
            f"ORDER BY n DESC LIMIT 80", (fct,))]
    joins = " ".join(f"JOIN {t} ON {t}.rid=b.rid" for t in sel.values())
    mk = metric if metric in MCOLS else None
    social_data = social_data if social_data is not None else {}
    rows, missing = [], 0
    if std and mk:
        q_ = (f"SELECT b.rid, v.uid, v.xscore, m.{mk}, m.{mk}_w FROM b {joins} JOIN v ON v.rid=b.rid "
              f"LEFT JOIN m ON m.w=? AND m.rid=b.rid")
        fetched = c.execute(q_, (str(window or "all"),)).fetchall()
    else:
        fetched = [(rid, uid, xs, None, None) for rid, uid, xs in
                   c.execute(f"SELECT b.rid, v.uid, v.xscore FROM b {joins} JOIN v ON v.rid=b.rid")]
    site_only = metric in vi.SITE or metric == "favs"
    if site_only or metric in ("rating", "likes") or not std or not mk:
        # numbers that depend on 本站 votes or on a custom window: recompute from the slim record
        if site_only:
            fetched = [(rid, uid, xs, None, None) for rid, uid, xs, *_ in fetched]
            need = [r for r in fetched if r[1] in social_data]
        else:
            need = [r for r in fetched if not (std and mk) or r[1] in social_data]
        if need:
            mx = {}
            for i in range(0, len(need), 900):
                part = [r[0] for r in need[i:i + 900]]
                mx.update({rid: json.loads(s) for rid, s in
                           c.execute(f"SELECT rid, mx FROM v WHERE rid IN ({','.join('?' * len(part))})", part)})
            redo = {}
            for rid, uid, xs, _v, _w in need:
                x = mx[rid]
                x.setdefault("_alt_rows", [])
                x["views_all"] = x.get("views_all") or 0
                redo[rid] = vi._metric(x, metric, rng, today, social_data, now)
            fetched = [(rid, uid, xs) + redo[rid] if rid in redo else (rid, uid, xs, v, w)
                       for rid, uid, xs, v, w in fetched]
    for rid, uid, xs, val, wv in fetched:
        if val is None:
            if wv == "missing":
                missing += 1
            if rid not in rel:
                continue
            val, wv = None, None
        rows.append((val, rid, xs, wv))
    sign = -1 if direction != "asc" else 1
    rows.sort(key=lambda r: (rel.get(r[1], 0), r[0] is None, sign * (r[0] or 0), -(r[2] or 0)))
    page = max(1, int(page))
    cut = rows[(page - 1) * size: page * size]
    cards = {}
    if cut:
        ids = [r[1] for r in cut]
        cards = {rid: json.loads(s) for rid, s in
                 c.execute(f"SELECT rid, card FROM v WHERE rid IN ({','.join('?' * len(ids))})", ids)}
    out = [dict(cards[rid], value=v, window_value=wv, match=rel.get(rid)) for v, rid, _x, wv in cut]
    return {"total": len(rows), "page": page, "size": size, "items": out, "facets": counts,
            "window": str(window), "metric": metric, "history_short": missing,
            "indexed": m.get("count", 0), "built": m.get("built", 0), "history_ready": m.get("history_ready", False)}
