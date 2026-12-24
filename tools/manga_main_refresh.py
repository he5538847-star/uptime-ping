"""Daily snapshot of the 拷贝 (热辣漫画) catalog for MangaIndex 正经漫画 + 全网评分 matching.

Writes to the private data repo (handoff/manga_main/):
  index.json.gz      compact work list (+ precomputed window deltas of 人气, ratings per site)
  snapshots.json.gz  per-work 人气 history (daily 120 days, then weekly, kept 400 days), delta-coded
  state.json.gz      crawl bookkeeping (detail/rating fetch times, rating matches incl. misses)
Logs counts only (this repo is public). env: DATA_TOKEN, DATA_REPO, COPY_HOST.
"""
import argparse, base64, datetime as dt, gzip, json, os, re, sys, time
import urllib.request, urllib.error, urllib.parse
import shutil, tempfile
from pathlib import Path

REPO = os.environ.get("DATA_REPO", "he5538847-star/mangaindex-data")
BASE = "handoff/manga_main/"
HOST = os.environ.get("COPY_HOST", "https://www.manga2025.com").rstrip("/")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
WINDOWS = (1, 3, 7, 15, 30, 90, 180, 365)
DAILY_DAYS, KEEP_DAYS = 120, 400
REGIONS = {0: "日本", 1: "韩国", 2: "欧美", 3: "中国", 4: "其他"}
STATUS = {0: "连载中", 1: "已完结", 2: "短篇"}
# not drawn manga / never shown
DROP_THEMES = {"zhenren", "zazhifuzengxiezhenji"}
T2S = {}


PART_BYTES = 8 << 20
PART_LIMIT = 30 << 20


# ---------------------------------------------------------------- data repo
def gh(method, path, body=None):
    if os.environ.get("DRY_DIR"):  # local test: the data repo is a folder
        f = os.path.join(os.environ["DRY_DIR"], path)
        if method == "GET":
            return {"sha": "x", "git_url": "file://" + f} if os.path.exists(f) else None
        if method == "DELETE":
            if os.path.exists(f):
                os.remove(f)
            return {}
        Path(f).write_bytes(base64.b64decode(body["content"]))
        return {"content": {"sha": "x"}}
    req = urllib.request.Request(f"https://api.github.com/repos/{REPO}/contents/{BASE}{path}", method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": "Bearer " + os.environ["DATA_TOKEN"],
                                          "Accept": "application/vnd.github+json", "User-Agent": "snap"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=300) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404 and method == "GET":
                return None
            if attempt == 3 or e.code not in (409, 500, 502, 503):
                sys.exit(f"data repo {method} failed: HTTP {e.code}")
        except Exception:
            if attempt == 3:
                sys.exit(f"data repo {method} failed")
        time.sleep(10 * (attempt + 1))


def _open_raw(url):
    if url.startswith("file://"):
        return open(url[7:], "rb")
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + os.environ["DATA_TOKEN"],
                                               "Accept": "application/vnd.github.raw", "User-Agent": "snap"})
    return urllib.request.urlopen(req, timeout=300)


def _iter_parts(src):
    if isinstance(src, (bytes, bytearray)):
        for i in range(max(1, (len(src) + PART_BYTES - 1) // PART_BYTES)):
            yield i, src[i * PART_BYTES:(i + 1) * PART_BYTES]
    else:
        with open(src, "rb") as fh:
            i = 0
            while True:
                chunk = fh.read(PART_BYTES)
                if not chunk and i:
                    break
                yield i, chunk
                if not chunk:
                    break
                i += 1


def put_parts(name, src, msg):
    parts = []
    for i, chunk in _iter_parts(src):
        part = f"{name}.p{i}"
        old = gh("GET", part)
        body = {"message": f"{msg} part {i}", "content": base64.b64encode(chunk).decode()}
        if old:
            body["sha"] = old["sha"]
        res = gh("PUT", part, body)
        parts.append({"name": part.rsplit("/", 1)[-1], "sha": res["content"]["sha"]})
        del body, chunk
    total = len(src) if isinstance(src, (bytes, bytearray)) else os.path.getsize(src)
    man = json.dumps({"parts": parts, "bytes": total, "built": int(time.time())}).encode()
    old_man = gh("GET", name + ".parts")
    body = {"message": msg, "content": base64.b64encode(man).decode()}
    if old_man:
        body["sha"] = old_man["sha"]
    gh("PUT", name + ".parts", body)
    i = len(parts)
    while True:
        old = gh("GET", f"{name}.p{i}")
        if not old:
            break
        gh("DELETE", f"{name}.p{i}", {"message": f"{msg} drop old part {i}", "sha": old["sha"]})
        i += 1
    return total, len(parts)


def download(name, path):
    """Spool compressed data once. Build-only runs need no Python catalog at all."""
    manifest = gh("GET", name + ".parts")
    if manifest:
        url = manifest["git_url"]
        with _open_raw(url) as source:
            man = json.load(source)
        with path.open("wb") as dest:
            for part in man["parts"]:
                part_url = (os.path.join(os.path.dirname(url), part["name"]) if url.startswith("file://")
                            else f"https://api.github.com/repos/{REPO}/git/blobs/{part['sha']}")
                with _open_raw(part_url) as source:
                    shutil.copyfileobj(source, dest, 1 << 20)
            if dest.tell() != man["bytes"]:
                raise ValueError(f"incomplete {name}")
        return None
    meta = gh("GET", name)
    if meta:
        with _open_raw(meta["git_url"]) as source, path.open("wb") as dest:
            shutil.copyfileobj(source, dest, 1 << 20)
        return meta["sha"]
    return None


def load(name, path):
    sha = download(name, path)
    if not path.exists():
        return None, None
    with gzip.open(path, "rb") as source:
        try:
            import ijson
        except ImportError:  # standalone runs without the video crawler's dependencies
            return json.load(source), sha
        keys = {}
        class SharedKeys(dict):
            __slots__ = ()
            def __setitem__(self, key, value):
                key = keys.setdefault(key, key) if len(keys) < 256 else keys.get(key, key)
                super().__setitem__(key, value)
        return next(ijson.items(source, "", use_float=True, map_type=SharedKeys)), sha


def write_gzip(path, data):
    import io
    with gzip.GzipFile(path, "wb", mtime=0) as gz, io.TextIOWrapper(gz, encoding="utf-8") as writer:
        json.dump(data, writer, ensure_ascii=False, separators=(",", ":"))


def upload(name, path, sha, msg):
    size = path.stat().st_size
    # Once a manifest exists, readers will prefer it even if the file shrinks.
    if size > PART_LIMIT or gh("GET", name + ".parts"):
        put_parts(name, path, msg)
    else:
        sha = sha or (gh("GET", name) or {}).get("sha")
        body = {"message": msg, "content": base64.b64encode(path.read_bytes()).decode()}
        if sha:
            body["sha"] = sha
        gh("PUT", name, body)
    return size


# ---------------------------------------------------------------- http
_last = {}
FAILS = {"copy": 0, "bgm": 0, "anilist": 0, "jikan": 0}


def http(kind, url, gap, body=None, headers=None, tries=4):
    for attempt in range(tries):
        wait = _last.get(kind, 0) + gap - time.time()
        if wait > 0:
            time.sleep(wait)
        _last[kind] = time.time()
        h = {"User-Agent": UA, "Accept": "application/json"}
        h.update(headers or {})
        req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers=h,
                                     method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code == 429:
                time.sleep(int(e.headers.get("Retry-After") or 30) + 1)
        except Exception:
            pass
        time.sleep(3 * (attempt + 1))
    FAILS[kind] = FAILS.get(kind, 0) + 1
    return None


def copy(path, **params):
    params["platform"] = 3
    d = http("copy", f"{HOST}/api/v3/{path}?{urllib.parse.urlencode(params)}", GAP,
             headers={"platform": "3", "Referer": HOST + "/"})
    return (d or {}).get("results") if isinstance(d, dict) and d.get("code") == 200 else None


# ---------------------------------------------------------------- text
def t2s(s):
    return "".join(T2S.get(c, c) for c in s or "")


JP = {a: b for a, b in (p for p in """栄荣 沢泽 浜滨 桜樱 斉齐 辺边 広广 円圆 県县 竜龙 亜亚 恵惠 徳德 芸艺 鉄铁 単单 実实 拡扩 歳岁 姫姬 剣剑 黒黑 読读 様样 闘斗 戦战 伝传 権权 薬药 楽乐 気气 関关 険险 隣邻 両两 図图 囲围 団团 売卖 続续 総总 庁厅 撃击 絵绘 渋涩 滝泷 瀬濑 嶋岛 島岛 蔵藏 塚冢 﨑崎 髙高 邉边 邊边 渕渊 淵渊 稲稻 弐贰 帰归 転转 軽轻 覚觉 悪恶 亀龟 労劳 当当 応应 歩步 涙泪 満满 湾湾 猟猎 獣兽 発发 砕碎 穏稳 窓窗 粋粹 経经 継继 緑绿 縄绳 縦纵 蛍萤 衛卫 覇霸 譲让 豊丰 賛赞 践践 鎮镇 顕显 騒骚 験验 髪发 鶏鸡 黙默 齢龄 厳严 営营 嘆叹 国国 圧压 壊坏 奥奥 嬢娘 寝寝 専专 対对 将将 巻卷 帯带 弾弹 従从 恋恋 悩恼 懐怀 戯戏 抜拔 拝拜 拠据 挙举 捜搜 揺摇 摂摄 斎斋 暁晓 暦历 曽曾 桟栈 検检 楼楼 歓欢 歴历 殴殴 殻壳 浄净 渇渴 渉涉 渓溪 湿湿 滞滞 漢汉 灯灯 炉炉 焼烧 犠牺 狭狭 献献 畳叠 盗盗 称称 穂穗 窃窃 粛肃 縁缘 繊纤 繋系 聴听 脳脑 臓脏 舗铺 荘庄 薫薰 蛮蛮 装装 覧览 観观 訳译 証证 誉誉 謡谣 辞辞 遅迟 郷乡 酔醉 醸酿 釈释 鉱矿 銭钱 鋭锐 鋳铸 錬炼 録录 陥陷 随随 隠隐 雑杂 霊灵 頻频 頼赖 顔颜 類类 駆驱 駅驿 髄髓 魚鱼 恒恒 誠诚 竜龙 亮亮 沢泽 学学 声声 児儿 隆隆 晴晴""".split())}  # 新字体 -> 简体 (names)
PUNCT = re.compile(r"[\s·・:：,，.。!！?？~～\-—_()（）\[\]【】「」『』〈〉《》|/\\'\"“”‘’&＆♡♥☆★〜…]")
BRACKET = re.compile(r"[\[【(（].*?[\]】)）]")


def norm(s):
    s = t2s(s or "")
    s = "".join(JP.get(c, c) for c in s)
    return PUNCT.sub("", s.lower())


def title_keys(names):
    out = set()
    for n in names:
        for v in (n, BRACKET.sub("", n or "")):
            k = norm(v)
            if len(k) >= 2:
                out.add(k)
    return out


def author_keys(names):
    out = set()
    for n in names:
        for part in re.split(r"[,，、/／&＆×xX;；]|\s{2,}", n or ""):
            part = BRACKET.sub("", part)
            k = norm(part)
            if len(k) >= 2:
                out.add(k)
    return out


# ---------------------------------------------------------------- 拷贝 sweeps
def sweep(params, limit_items, min_pop, budget_s):
    """Listing pages ordered by 人气 until limit / popularity floor / time budget."""
    count, offset, t0 = 0, 0, time.time()
    while count < limit_items and time.time() - t0 < budget_s:
        r = copy("comics", limit=50, offset=offset, ordering="-popular", **params)
        if r is None:
            r = copy("comics", limit=50, offset=offset, ordering="-popular", **params)
            if r is None:
                break
        page = r.get("list") or []
        if not page:
            break
        yield from page
        count += len(page)
        offset += 50
        if offset >= r.get("total", 0) or (page[-1].get("popular") or 0) < min_pop:
            break


def names(xs):
    return [str(x.get("name") or "").strip() for x in xs or [] if isinstance(x, dict) and x.get("name")]


# ---------------------------------------------------------------- ratings
def infobox_values(ib, keys):
    out = []
    for e in ib or []:
        if not isinstance(e, dict) or not any(k in str(e.get("key", "")) for k in keys):
            continue
        v = e.get("value")
        if isinstance(v, list):
            out += [str(x.get("v") or "") for x in v if isinstance(x, dict)]
        else:
            out.append(str(v or ""))
    return out


def match_bgm(w):
    titles = title_keys([w["t"]] + w.get("al", []))
    authors = author_keys(w.get("au", []))
    if not authors:
        return None, "noauthor"
    best = None
    queries = [w["t"]] + [a for a in w.get("al", []) if re.search(r"[\u3040-\u30ff]", a)][:1] + w.get("al", [])[:2]
    done = set()
    for q in queries:
        if norm(q) in done or len(norm(q)) < 2:
            continue
        done.add(norm(q))
        d = http("bgm", "https://api.bgm.tv/v0/search/subjects?limit=10", 1.1,
                 body={"keyword": q, "filter": {"type": [1]}},
                 headers={"User-Agent": "he5538847-star/mangaindex (private catalog)", "Content-Type": "application/json"})
        if d is None:
            return None, "error"
        for s in d.get("data") or []:
            if not s.get("series") and re.search(r"\(\d+\)|（\d+）|\d+$", s.get("name") or ""):
                continue  # single volume entries
            ib = s.get("infobox") or []
            snames = title_keys([s.get("name"), s.get("name_cn")] + infobox_values(ib, ("别名", "中文名")))
            sauth = author_keys(infobox_values(ib, ("作者", "作画", "原作", "漫画", "脚本", "原案")))
            if not (titles & snames) or not (authors & sauth):
                continue
            r = s.get("rating") or {}
            col = s.get("collection") or {}
            cand = {"id": s["id"], "s": r.get("score") or None, "n": r.get("total") or 0,
                    "c": sum(v for v in col.values() if isinstance(v, int)), "name": s.get("name") or "",
                    "auth": sorted(sauth), "series": bool(s.get("series"))}
            if best is None or (cand["series"], cand["n"]) > (best["series"], best["n"]):
                best = cand
        if best:
            break
    return best, None


ANI_Q = """query($s:String){Page(perPage:8){media(search:$s,type:MANGA){id idMal title{native romaji english} synonyms
 meanScore popularity favourites staff(perPage:10){nodes{name{native full alternative}}}}}}"""


def match_anilist(w, bgm):
    titles = title_keys([w["t"]] + w.get("al", []) + ([bgm["name"]] if bgm else []))
    authors = author_keys(w.get("au", []) + (bgm["auth"] if bgm else []))
    queries = [bgm["name"]] if bgm and bgm.get("name") else []
    queries += [a for a in w.get("al", []) if re.search(r"[\u3040-\u30ff\uac00-\ud7af]", a)][:1]
    queries += [w["t"]]
    seen = set()
    for q in queries:
        if q in seen:
            continue
        seen.add(q)
        d = http("anilist", "https://graphql.anilist.co", 2.2, body={"query": ANI_Q, "variables": {"s": q}},
                 headers={"Content-Type": "application/json"})
        if d is None:
            return None, "error"
        for m in ((d.get("data") or {}).get("Page") or {}).get("media") or []:
            t = m.get("title") or {}
            mnames = title_keys([t.get("native"), t.get("romaji"), t.get("english")] + (m.get("synonyms") or []))
            staff = []
            for n in (m.get("staff") or {}).get("nodes") or []:
                nm = n.get("name") or {}
                staff += [nm.get("native") or ""] + (nm.get("alternative") or [])
            if titles & mnames and authors & author_keys(staff):
                return {"id": m["id"], "mal": m.get("idMal"), "s": (m.get("meanScore") or 0) / 10 or None,
                        "n": m.get("popularity") or 0, "f": m.get("favourites") or 0}, None
    return None, None


def jikan(mal_id):
    d = http("jikan", f"https://api.jikan.moe/v4/manga/{mal_id}", 1.2, tries=2)
    d = (d or {}).get("data") or {}
    if not d:
        return None
    return {"id": mal_id, "s": d.get("score") or None, "n": d.get("scored_by") or 0, "m": d.get("members") or 0}


def global_scores(items):
    """全网评分: each site's score shrunk toward that site's mean (more votes = trust it more), turned into a
    z-score against that site's spread, averaged with log(votes) weights, mapped back to a 10-point scale.
    A work needs >= 30 total votes; otherwise no 全网评分 (a wrong score is worse than none)."""
    import math
    sites = ("bgm", "al", "mal")
    stats = {}
    for k in sites:
        vals = [(x["rt"][k]["s"], x["rt"][k]["n"]) for x in items if x.get("rt", {}).get(k, {}).get("s") and x["rt"][k]["n"] >= 5]
        if len(vals) < 20:
            stats[k] = None
            continue
        mu = sum(s for s, _ in vals) / len(vals)
        sd = (sum((s - mu) ** 2 for s, _ in vals) / len(vals)) ** .5 or 1
        stats[k] = (mu, sd)
    for x in items:
        x.pop("xs", None), x.pop("xn", None)
        num = den = votes = 0
        for k in sites:
            r = (x.get("rt") or {}).get(k)
            if not r or not r.get("s") or not stats.get(k) or r["n"] < 5:
                continue
            mu, sd = stats[k]
            shr = (r["s"] * r["n"] + mu * 50) / (r["n"] + 50)
            wgt = math.log1p(r["n"])
            num += wgt * (shr - mu) / sd
            den += wgt
            votes += r["n"]
        if den and votes >= 30:
            x["xs"] = round(7.0 + 1.2 * num / den, 2)
            x["xn"] = votes


# ---------------------------------------------------------------- snapshots
def today():
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).date()


def day_no(d):
    return (d - dt.date(1970, 1, 1)).days


def decode_row(enc, length):
    if isinstance(enc, str):
        enc = (int(v) if v else None for v in enc.split(","))
    vals, last = [], None
    for v in enc:
        if v is None:
            vals.append(None)
            continue
        last = v if last is None else last + v
        vals.append(last)
    vals += [None] * (length - len(vals))
    return vals


def encode_row(vals):
    enc, last = [], None
    for v in vals:
        if v is None:
            enc.append("")
        else:
            enc.append(str(v if last is None else v - last))
            last = v
    return ",".join(enc).rstrip(",")


def kept_columns(days, now):
    keep = []
    seen_weeks = set()
    for i in range(len(days) - 1, -1, -1):
        age = now - days[i]
        if age > KEEP_DAYS:
            continue
        if age > DAILY_DAYS:
            wk = days[i] // 7
            if wk in seen_weeks:
                continue
            seen_weeks.add(wk)
        keep.append(i)
    return sorted(keep)


def window_deltas(days, vals, now):
    """人气 gained in each window: latest - newest point at or before (now - n). None if history too short."""
    if not vals or vals[-1] is None:
        return None
    cur = vals[-1]
    out = []
    for n in WINDOWS:
        base = None
        for d, v in zip(days, vals):
            if d <= now - n and v is not None:
                base = v
        out.append(None if base is None else max(0, cur - base))
    return out


# ---------------------------------------------------------------- main
def main():
    global GAP
    ap = argparse.ArgumentParser()
    ap.add_argument("--free-max", type=int, default=45000)
    ap.add_argument("--adult-max", type=int, default=15000)
    ap.add_argument("--min-pop", type=int, default=300)
    ap.add_argument("--gap", type=float, default=0.8)
    ap.add_argument("--detail-min", type=float, default=60)
    ap.add_argument("--rating-min", type=float, default=120)
    ap.add_argument("--skip-themes", action="store_true")
    a = ap.parse_args()
    GAP = a.gap
    with Path(__file__).with_name("t2s.json").open(encoding="utf8") as source:
        T2S.update(json.load(source))
    started = time.time()
    with tempfile.TemporaryDirectory(prefix="mmb_") as directory:
        work = Path(directory)
        count, rated, days, date, files = refresh(a, work)
        # refresh() has returned. Neither uploads nor the builder subprocess
        # overlap the in-memory state, snapshot rows or full index.
        release_memory()
        size = sum(upload(name, path, sha, f"manga_main {label} {date}") for name, path, sha, label in files)
        release_memory()
        build_app_db(work)
    print(f"saved: {count} works, {rated} with 全网评分, {days} snapshot days, "
          f"{size // 1024} KB, {int(time.time() - started)} s")


def release_memory():
    import ctypes, gc
    gc.collect()
    trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
    if trim is not None:
        trim(0)


def refresh(a, work):
    now_d = today()
    now = day_no(now_d)
    state_path, snap_path, idx_path = (work / name for name in ("state.json.gz", "snapshots.json.gz", "index.json.gz"))
    state, state_sha = load("state.json.gz", state_path)
    state = state or {"works": {}}
    idx_sha = (gh("GET", "index_full_hold.json.gz") or {}).get("sha")
    works = state["works"]

    # 1) 人气 sweeps: 免费 (一般向) and 收费 (情色级) lists are separate on 拷贝
    seen = {}
    for ft, cap in ((1, a.free_max), (2, a.adult_max)):
        for x in sweep({"free_type": ft}, cap, a.min_pop, 3600):
            pw = x.get("path_word")
            if not pw or pw in seen:
                continue
            seen[pw] = 1
            w = works.setdefault(pw, {})
            w.update(t=str(x.get("name") or pw)[:200], au=names(x.get("author"))[:6], c=x.get("cover") or "",
                     p=int(x.get("popular") or 0), u=str(x.get("datetime_updated") or "")[:10], ad=int(ft == 2), last=now)
    print(f"sweep: {len(seen)} works ({sum(1 for p in seen if works[p]['ad'])} 成人)")
    if len(seen) < 1000:
        sys.exit("sweep too small, keeping previous data")

    # 2) region lists (日本 is the default; the others are small)
    for code in (1, 2, 3, 4):
        for x in sweep({"region": code}, 20000, a.min_pop, 900):
            if x.get("path_word") in seen:
                works[x["path_word"]]["rg"] = code
    # 3) theme membership (tags), only down to the popularity floor of what we index
    if not a.skip_themes:
        th = copy("theme/comic/count", limit=200) or {}
        themes = [(t["path_word"], t["name"]) for t in th.get("list") or [] if t.get("path_word")]
        if themes:
            tagmap = {}
            floor = min(works[p]["p"] for p in seen)
            for pw_t, name in themes:
                tag = pw_t if pw_t in DROP_THEMES else t2s(name)
                for x in sweep({"theme": pw_t}, 60000, floor, 600):
                    if x.get("path_word") in seen:
                        tagmap.setdefault(x["path_word"], []).append(tag)
            for pw in seen:
                works[pw]["tg"] = tagmap.get(pw, works[pw].get("tg", []) if not tagmap else [])
            print(f"themes: {len(themes)} themes, {len(tagmap)} tagged works")
            del tagmap

    # 4) details (aliases, status, region check, 情色级 flag), never-fetched + most popular first, refresh every 45 days
    order = sorted(seen, key=lambda p: (works[p].get("dt", 0) > now - 45, "dt" in works[p], -works[p]["p"]))
    n_det, t0 = 0, time.time()
    for pw in order:
        if time.time() - t0 > a.detail_min * 60:
            break
        w = works[pw]
        if w.get("dt", 0) > now - 45:
            break
        r = copy(f"comic2/{pw}")
        n_det += 1
        if r is None:
            w["dt"] = now - 30  # retry in ~2 weeks (removed/merged works answer without results)
            continue
        c = r.get("comic") or {}
        al = [s.strip() for s in str(c.get("alias") or "").split(",") if s.strip()]
        uniq = []
        for s in al:
            if s != w["t"] and s not in uniq:
                uniq.append(s)
        w["al"] = uniq[:8]
        st = (c.get("status") or {}).get("value")
        w["st"] = st if st in STATUS else None
        rg = (c.get("region") or {}).get("value")
        if rg in REGIONS:
            w["rg"] = rg
        rs = (c.get("restrict") or {}).get("value")
        if isinstance(rs, int):
            w["rs"] = rs
        w["dt"] = now
    print(f"details: {n_det}")

    # 5) 全网评分 matching (Bangumi -> AniList -> MAL via AniList's MAL id), strict title+author, recheck 30 days
    order = sorted([p for p in seen if not works[p]["ad"] and works[p].get("au")],
                   key=lambda p: (works[p].get("rt_at", 0) > now - 30, works[p].get("rt_at", 0), -works[p]["p"]))
    n_rt = hits = 0
    t0 = time.time()
    for pw in order:
        if time.time() - t0 > a.rating_min * 60:
            break
        w = works[pw]
        if w.get("rt_at", 0) > now - 30:
            break
        if "dt" not in w:
            continue  # wait for aliases first
        bgm, err = match_bgm(w)
        if err == "error":
            break
        al, err2 = match_anilist(w, bgm)
        rt = {}
        if bgm:
            rt["bgm"] = {k: bgm[k] for k in ("id", "s", "n", "c")}
        if al:
            rt["al"] = {k: al[k] for k in ("id", "s", "n", "f")}
            if al.get("mal") and FAILS["jikan"] < 5:
                m = jikan(al["mal"])
                if m:
                    rt["mal"] = m
        w["rt"] = rt
        w["rt_at"] = now
        n_rt += 1
        hits += bool(rt)
    print(f"ratings: {n_rt} checked, {hits} matched; failures {json.dumps(FAILS)}")

    del order
    # 6) Keep snapshots delta-coded. Only one work's history is expanded
    # at a time, including on same-day retries and for works absent today.
    snap, snap_sha = load("snapshots.json.gz", snap_path)
    snap = snap or {}
    all_days = snap.get("days") or []
    if not all_days or all_days[-1] != now:
        all_days.append(now)
    keep = kept_columns(all_days, now)
    days = [all_days[i] for i in keep]
    rows = snap.get("rows") or {}
    for pw in list(rows):
        if pw in seen:
            continue
        if pw in works and works[pw].get("last", 0) > now - KEEP_DAYS:
            vals = decode_row(rows[pw], len(all_days))
            enc = encode_row(vals[i] for i in keep)
            if enc:
                rows[pw] = enc
                continue
        del rows[pw]

    for pw in [p for p, w in works.items() if w.get("last", 0) < now - 60]:
        works.pop(pw)
    write_gzip(state_path, state)

    items = []
    for pw in seen:
        w = works.pop(pw)
        vals = decode_row(rows.get(pw, []), len(all_days))
        vals[-1] = w["p"]
        vals = [vals[i] for i in keep]
        rows[pw] = encode_row(vals)
        x = {"id": pw, "t": w["t"], "au": w.get("au", []), "c": w.get("c", ""), "p": w["p"], "u": w.get("u", ""),
             "ad": w["ad"], "tg": w.get("tg", []), "rg": REGIONS.get(w.get("rg", 0), "日本")}
        for k in ("al", "st", "rs", "rt"):
            if w.get(k) not in (None, [], {}):
                x[k] = w[k]
        x["st"] = STATUS.get(x.get("st")) if x.get("st") is not None else None
        x["wd"] = window_deltas(days, vals, now)
        items.append(x)
    del seen, works, state
    write_gzip(snap_path, {"days": days, "rows": rows})
    del snap, rows
    global_scores(items)
    hist = dt.date(1970, 1, 1) + dt.timedelta(days=days[0]) if days else now_d
    idx = {"v": 1, "day": str(now_d), "history_start": str(hist), "windows": list(WINDOWS), "items": items}
    write_gzip(idx_path, idx)
    rated = sum(1 for x in items if x.get("xs"))
    files = [("index_full_hold.json.gz", idx_path, idx_sha, "index"),
             ("snapshots.json.gz", snap_path, snap_sha, "snapshots"),
             ("state.json.gz", state_path, state_sha, "state")]
    return len(items), rated, len(days), now_d, files


# ---------------------------------------------------------------- app SQLite
BUILDER = ("upload_windows.py", "latest_publication.py", "manga_main_reader.py", "remote_data.py", "minor_guard.py", "textmatch.py", "video_t2s.json",
           "minor_tags.json", "blocked_works.json")


def build_app_db(d):
    """The app no longer loads index.json.gz (OOM on the 512 MB instance, 2026-11-28): it queries a prebuilt
    SQLite. Build it with the app's own builder (handoff/manga_main/builder/) and upload manga_main.sqlite.gz."""
    import subprocess
    for f in BUILDER:
        meta = gh("GET", "builder/" + f)
        if not meta:
            continue
        with _open_raw(meta["git_url"]) as source, (d / f).open("wb") as dest:
            shutil.copyfileobj(source, dest)
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "httpx"], check=False, capture_output=True)
    subprocess.run([sys.executable, "manga_main_reader.py", "build", "index.json.gz", "snapshots.json.gz",
                    "manga_main.sqlite"], cwd=d, check=True)
    gz_path = os.path.join(d, "manga_main.sqlite.gz")
    with open(os.path.join(d, "manga_main.sqlite"), "rb") as src, gzip.GzipFile(gz_path, "wb", compresslevel=9, mtime=0) as dst:
        while buf := src.read(1 << 20):
            dst.write(buf)
    nbytes, nparts = put_parts("manga_main.sqlite.gz", gz_path, "manga_main: prebuilt SQLite")
    print(f"app SQLite: {nbytes // 1024} KB in {nparts} parts")


def build_only():
    with tempfile.TemporaryDirectory(prefix="mmb_") as directory:
        work = Path(directory)
        download("index_full_hold.json.gz", work / "index.json.gz")
        if not (work / "index.json.gz").exists():
            raise RuntimeError("held full catalog missing")
        download("snapshots.json.gz", work / "snapshots.json.gz")
        if not (work / "snapshots.json.gz").exists():
            write_gzip(work / "snapshots.json.gz", {})
        build_app_db(work)


GAP = 0.8
if __name__ == "__main__":
    sys.stdout.reconfigure(line_buffering=True)
    if "--build-only" in sys.argv:
        build_only()
    else:
        main()
