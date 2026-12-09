"""Video catalog sources for the 视频 tab.

Sources: hanime1 (H动画, MP4 proxied by us), MissAV (JAV catalog, HLS played by the
client directly), 每日大赛 / 51吃瓜 (only whitelisted sections, HLS played by client).

Content rules (agreed with the owner 2026-11-27/28):
- hanime: no AI生成, no Cosplay (real person).  Every hanime query carries an allowed genre.
- MissAV: drop 偷拍 / 自拍-leak / AI genres.  素人, 女高中生, NTR stay.
- 每日大赛 / 51cg: only whitelisted sections; a post that is ALSO filed under any
  forbidden section is dropped; titles with 萝莉 or AI(短剧/换脸/裸舞/生成…) are dropped.
Stream URLs carry expiring tokens: they are extracted at play time, never stored.
"""
from __future__ import annotations

import html
import os
import re
import threading
import time
from urllib.parse import quote, urlencode, urlsplit

import httpx

UA = os.environ.get("VIDEO_UA", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

HANIME_HOST = os.environ.get("HANIME_HOST", "https://hanimeone.me").rstrip("/")
HANIME_FALLBACK_HOSTS = [
    h.strip().rstrip("/")
    for h in os.environ.get("HANIME_FALLBACK_HOSTS", "https://hanime1.me").split(",")
    if h.strip()
]
HANIME_HOSTS = list(dict.fromkeys(h for h in [HANIME_HOST, *HANIME_FALLBACK_HOSTS] if h))
MISSAV_HOSTS = [h.rstrip("/") for h in os.environ.get(
    "MISSAV_HOSTS", "https://www.missav2.one,https://missav123.com,https://www.missav8.net,https://www.missav9.net"
).split(",") if h.strip()]
MRDS_HOST = os.environ.get("MRDS_HOST", "https://www.mrds66.com").rstrip("/")
KANAV_HOST = os.environ.get("KANAV_HOST", "https://kanav.ad").rstrip("/")
KANAV_SECTIONS = {"1": "中文字幕", "2": "日韩有码", "3": "日韩无码", "4": "国产AV", "20": "动漫番剧", "30": "自拍泄密", "32": "主播录制"}
KANAV_OK_LABELS = {"中文字幕", "日韩有码", "日韩无码", "国产AV", "动漫番剧", "里番", "泡面番", "Motion Anime",
                   "3D动画", "同人作品", "自拍泄密", "流出自拍", "主播录制"}
SELFSHOT_BANNED = re.compile(r"偷拍|偷录|监控|针孔|泄露|曝光|前男友|前女友|分手|报复|迷奸|下药|迷晕|醉酒|喝醉|睡着|真名|吃瓜|黑料|萝莉|蘿莉|AI|[\u4e00-\u9fff]{1,8}(大学|大學|中学|中學|学院|學院|高中|职高|技校)|探花|约炮|搭讪|搭訕|换脸|脱衣", re.I)
PINSE_HOST = os.environ.get("PINSE_HOST", "https://91pinse.com").rstrip("/")
PINSE_SORTS = {"": "score", "views": "view", "like": "like", "new": "last"}
XSJ_HOST = os.environ.get("XSJ_HOST", "https://51xsj.cc").rstrip("/")
# 51xsj (天美影院) studio sections; 萝莉社 (10) and 猛料原创 (15, 吃瓜/leak) are left out
XSJ_SECTIONS = {"1": "麻豆", "2": "91制片厂", "3": "天美", "4": "蜜桃", "5": "皇家华人", "6": "星空", "7": "精东",
                "8": "性视界", "9": "草莓", "11": "兔子先生", "12": "杏吧", "13": "HongKongDoll", "14": "糖心Vlog",
                "16": "其它传媒", "17": "SA国际"}
CG51_HOST = os.environ.get("CG51_HOST", "https://51cg1.com").rstrip("/")

HANIME_GENRES = ["裏番", "泡麵番", "Motion Anime", "3DCG", "2.5D", "2D動畫", "MMD", "新番預告"]
HANIME_BANNED_GENRES = {"AI生成", "Cosplay"}
HANIME_SORTS = {"date": "最新上市", "new": "最新上傳", "views": "觀看次數", "like": "讚好比例",
                "day": "本日排行", "week": "本週排行", "month": "本月排行"}

MISSAV_BANNED_GENRES = {"偷拍", "自拍", "AI", "AI换脸", "AI生成", "AI高清", "偷窥"}
MISSAV_SORTS = {"date": "released_at", "new": "published_at", "views": "views", "like": "saved",
                "day": "today_views", "week": "weekly_views", "month": "monthly_views"}

# Typecho family (每日大赛 / 51cg): whitelisted sections and the forbidden ones.
MRDS_SECTIONS = {"jdsj": "AV看片", "omjp": "欧美精品", "smdh": "动漫之家", "dypd": "影视国漫",
                 "hjds": "混剪PMV", "tgds": "原创投稿", "blyp": "必撸大赛"}
MRDS_FORBIDDEN = {"反差泄密", "网红黑料", "热搜吃瓜", "校园学生", "全网参赛", "猎奇重口", "明星大赛", "AI剧场"}
CG51_SECTIONS = {"ysyl": "成人视频", "yczq": "原创博主", "51djc": "51原创短剧", "gcjq": "国产视频",
                 "whhj": "网黄合集", "jpll": "软萌甜妹"}
CG51_FORBIDDEN = {"探花精选", "探花系列", "必看大瓜", "吃瓜新闻", "海外吃瓜", "吃瓜榜单", "吃瓜看戏",
                  "热门大瓜", "人人吃瓜", "竞技吃瓜", "瓜友点播", "网红黑料", "明星爆料", "学生校园", "领导干部",
                  "AI短剧", "AI成人短剧", "伦理道德", "擦边撩骚"}
TITLE_BANNED = re.compile(r"萝莉|蘿莉|AI\s*(短剧|短劇|换脸|換臉|裸舞|生成|剧场|劇場|成人|女友|美女)|换脸|換臉|偷拍|泄露|泄密|吃瓜", re.I)

# The 视频 tab: category -> channels (src, section)
CHANNELS = [
    {"id": "kanav-20", "cat": "动漫", "name": "KanAV番剧", "src": "kanav", "section": "20"},
    {"id": "anime", "cat": "动漫", "name": "Hanime", "src": "hanime", "section": ""},
    {"id": "mrds-smdh", "cat": "动漫", "name": "动漫之家", "src": "mrds", "section": "smdh"},
    {"id": "jav", "cat": "日本AV", "name": "MissAV", "src": "missav", "section": ""},
    {"id": "kanav-1", "cat": "日本AV", "name": "中文字幕", "src": "kanav", "section": "1"},
    {"id": "kanav-2", "cat": "日本AV", "name": "日韩有码", "src": "kanav", "section": "2"},
    {"id": "kanav-3", "cat": "日本AV", "name": "日韩无码", "src": "kanav", "section": "3"},
    {"id": "mrds-jdsj", "cat": "日本AV", "name": "AV看片", "src": "mrds", "section": "jdsj"},
    {"id": "cg-gcjq", "cat": "国产", "name": "国产视频", "src": "cg51", "section": "gcjq"},
    {"id": "cg-ysyl", "cat": "国产", "name": "成人视频", "src": "cg51", "section": "ysyl"},
    {"id": "cg-yczq", "cat": "国产", "name": "原创博主", "src": "cg51", "section": "yczq"},
    {"id": "kanav-4", "cat": "国产", "name": "国产AV", "src": "kanav", "section": "4"},
    {"id": "kanav-30", "cat": "国产", "name": "自拍", "src": "kanav", "section": "30"},
    {"id": "kanav-32", "cat": "国产", "name": "主播", "src": "kanav", "section": "32"},
    {"id": "mrds-tgds", "cat": "国产", "name": "原创投稿", "src": "mrds", "section": "tgds"},
    {"id": "mrds-blyp", "cat": "国产", "name": "必撸大赛", "src": "mrds", "section": "blyp"},
    {"id": "cg-whhj", "cat": "国产", "name": "网黄合集", "src": "cg51", "section": "whhj"},
    {"id": "cg-jpll", "cat": "国产", "name": "软萌甜妹", "src": "cg51", "section": "jpll"},
    {"id": "cg-51djc", "cat": "国产", "name": "原创短剧", "src": "cg51", "section": "51djc"},
    {"id": "pinse", "cat": "国产", "name": "91拼色", "src": "pinse", "section": ""},
    {"id": "xsj", "cat": "国产", "name": "国产传媒", "src": "xsj", "section": ""},
    {"id": "mrds-omjp", "cat": "欧美", "name": "欧美精品", "src": "mrds", "section": "omjp"},
    {"id": "mrds-dypd", "cat": "影视", "name": "影视国漫", "src": "mrds", "section": "dypd"},
    {"id": "mrds-hjds", "cat": "影视", "name": "混剪PMV", "src": "mrds", "section": "hjds"},
]
CHANNEL_BY_ID = {c["id"]: c for c in CHANNELS}

# Image AES key for the Typecho family covers (from their public zzz.js decryptImage)
_IMG_KEY = b"f5d965df75336270"
_IMG_IV = b"97b60394abc2fbe1"

IMG_PROXY_HOSTS = {"cdn-image.fplayer.cc", "vdownload.hembed.com", "pic.mmgbaa.cn", "d.surrit.com", "fourhoi.com"}


class SourceError(Exception):
    def __init__(self, message="", *, http_status=None):
        super().__init__(message)
        self.http_status = http_status


# ---------------------------------------------------------------- http + cache
_lock = threading.Lock()
_last: dict[str, float] = {}
_cache: dict[str, tuple[float, object]] = {}
_client = None
MIN_GAP = float(os.environ.get("VIDEO_MIN_GAP", "1.0"))


def client():
    global _client
    if _client is None:
        _client = httpx.Client(timeout=20, follow_redirects=True, headers={"User-Agent": UA,
                               "Accept-Language": "zh-CN,zh;q=0.9"})
    return _client


def cached(key, ttl, fn):
    hit = _cache.get(key)
    now = time.time()
    if hit and now - hit[0] < ttl:
        return hit[1]
    value = fn()
    if len(_cache) > 2000:
        for k in sorted(_cache, key=lambda k: _cache[k][0])[:500]:
            _cache.pop(k, None)
    _cache[key] = (now, value)
    return value


def fetch(url, referer=None):
    host = urlsplit(url).netloc
    with _lock:
        wait = _last.get(host, 0) + MIN_GAP - time.time()
        _last[host] = max(time.time(), _last.get(host, 0) + MIN_GAP)
    if wait > 0:
        time.sleep(min(wait, 5))
    headers = {"Referer": referer} if referer else {}
    r = client().get(url, headers=headers)
    if r.status_code != 200:
        raise SourceError(f"{host} {r.status_code}", http_status=r.status_code)
    return r.text


def text(s):
    return html.unescape(html.unescape(re.sub(r"<[^>]+>", "", s or ""))).strip()


_META_ATTR = re.compile(r"""([\w:-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')""")


def _page_description(page):
    """Read publisher-provided description metadata when the detail page has it."""
    fields = {}
    for tag in re.findall(r"""<meta\b(?:[^>"']|"[^"]*"|'[^']*')*>""", page, re.I):
        attrs = {k.lower(): a or b for k, a, b in _META_ATTR.findall(tag)}
        key = (attrs.get("property") or attrs.get("name") or "").lower()
        if key in ("og:description", "description") and attrs.get("content"):
            fields.setdefault(key, text(attrs["content"]))
    return fields.get("og:description") or fields.get("description") or ""


def img(url):
    if not url:
        return ""
    host = urlsplit(url).netloc
    if host in IMG_PROXY_HOSTS and host != "d.surrit.com":
        return "/api/video/img?" + urlencode({"u": url})
    return url


def parse_count(s):
    s = (s or "").replace(",", "").strip()
    m = re.search(r"([\d.]+)\s*(萬|万|億|亿|k|K)?", s)
    if not m:
        return 0
    n = float(m.group(1))
    mult = {"萬": 1e4, "万": 1e4, "億": 1e8, "亿": 1e8, "k": 1e3, "K": 1e3}.get(m.group(2) or "", 1)
    return int(n * mult)


# ---------------------------------------------------------------- hanime
_hanime_host = HANIME_HOSTS[0] if HANIME_HOSTS else HANIME_HOST


def _is_403(err: SourceError) -> bool:
    if err.http_status is not None:
        return err.http_status == 403
    return str(err).rstrip().endswith(" 403")


def hanime_fetch(path):
    global _hanime_host
    hosts = [h for h in [_hanime_host, *(h for h in HANIME_HOSTS if h != _hanime_host)] if h]
    first_err = None
    for h in hosts:
        try:
            page = fetch(h + path)
            _hanime_host = h
            return page, h
        except SourceError as e:
            if not _is_403(e):
                raise
            if first_err is None:
                first_err = e
    raise first_err


def hanime_list_parse(page_html):
    items = []
    for block in re.split(r'<div title="', page_html)[1:]:
        m = re.search(r'href="https?://[^/"]+/watch\?v=(\d+)"', block)
        if not m:
            continue
        title = html.unescape(block.split('"', 1)[0])
        cover = re.search(r'class="main-thumb" src="([^"]+)"', block)
        dur = re.search(r'class="duration">\s*([\d:]+)', block)
        stats = re.findall(r'class="stat-item">\s*(?:<i[^>]*>[^<]*</i>)?\s*([^<]+?)\s*</div>', block)
        views = next((parse_count(s) for s in stats if "次" in s), 0)
        like = next((s.strip() for s in stats if "%" in s), "")
        when = re.search(r'subtitle-time">(?:&nbsp;)?•?\s*([^<]+)<', block)
        author = re.search(r'class="subtitle">\s*<a[^>]*>\s*([^<]+?)\s*</a>', block)
        items.append({"src": "hanime", "id": m.group(1), "title": title,
                      "cover": img(cover.group(1) if cover else ""), "duration": dur.group(1) if dur else "",
                      "views": views, "like": like, "date": text(when.group(1)) if when else "",
                      "author": author.group(1) if author else "", "tags": []})
    if not items:  # 裏番-style vertical cover cards
        seen = set()
        for m in re.finditer(r'href="https?://[^/"]+/watch\?v=(\d+)"\s*>\s*<div class="home-rows-videos-div(.*?)</a>', page_html, re.S):
            if m.group(1) in seen:
                continue
            seen.add(m.group(1))
            cover = re.search(r'<img[^>]*src="([^"]+)"', m.group(2))
            title = re.search(r'home-rows-videos-title">\s*(.*?)\s*</div>', m.group(2), re.S)
            items.append({"src": "hanime", "id": m.group(1), "title": text(title.group(1)) if title else m.group(1),
                          "cover": img(cover.group(1) if cover else ""), "tags": [], "vertical": True})
    return items


def hanime_search(q="", genre="", sort="", page=1):
    if genre not in HANIME_GENRES:
        genre = "裏番"  # never query without an allowed genre (keeps AI生成/Cosplay out)
    params = {"query": q, "genre": genre}
    if sort in HANIME_SORTS:
        params["sort"] = HANIME_SORTS[sort]
    if page > 1:
        params["page"] = page
    path = "/search?" + urlencode(params)
    items = cached("h:" + path, 600, lambda: hanime_list_parse(hanime_fetch(path)[0]))
    return {"items": items, "has_more": len(items) >= 20}


def hanime_detail_parse(page, vid, host=None):
    def meta(p):
        m = re.search(r'<meta property="%s" content="([^"]*)"' % re.escape(p), page)
        return html.unescape(m.group(1)) if m else ""
    title = re.sub(r"\s*-\s*Hanime1\.me$", "", meta("og:title"))
    views = re.search(r"(?:觀看次數|观看次数)：([^&<]+)&nbsp;&nbsp;([\d-]+)", page)
    tags = [text(t) .lstrip("#").strip() for t in re.findall(r'class="single-video-tag"[^>]*>(.*?)</div>', page, re.S)]
    tags = [re.sub(r"\(\d+\)$", "", t.replace("\xa0", "")).strip() for t in tags if t]
    sources = {}
    for url, size in re.findall(r'<source src="([^"]+)" type="video/mp4" size="(\d+)"', page):
        sources[size] = html.unescape(url)
    desc = _page_description(page)
    genre = ""
    gm = re.search(r'genre=([^"&]+)"[^>]*>\s*([^<]+)<', page)
    banned = any(t in HANIME_BANNED_GENRES for t in tags) or "AI生成" in page[:4000]
    origin_host = (host or _hanime_host or HANIME_HOST).rstrip("/")
    return {"src": "hanime", "id": vid, "title": title, "cover": img(meta("og:image")),
            "views": parse_count(views.group(1)) if views else 0, "date": views.group(2) if views else "",
            "tags": tags, "desc": desc, "duration": meta("og:video:duration"), "banned": banned,
            "_sources": sources, "origin": f"{origin_host}/watch?v={vid}"}


def hanime_detail(vid):
    if not re.fullmatch(r"\d{1,9}", vid or ""):
        raise SourceError("bad id")
    path = f"/watch?v={vid}"
    def load():
        page, host = hanime_fetch(path)
        return hanime_detail_parse(page, vid, host=host)
    return cached("hd:" + vid, 900, load)


# ---------------------------------------------------------------- missav
_missav_host = [MISSAV_HOSTS[0] if MISSAV_HOSTS else "https://www.missav2.one"]


def missav_fetch(path):
    hosts = [_missav_host[0]] + [h for h in MISSAV_HOSTS if h != _missav_host[0]]
    last = None
    for h in hosts:
        try:
            page = fetch(h + path)
            if "MissAV" not in page[:20000] and "missav" not in page[:20000].lower():
                raise SourceError("not missav")
            _missav_host[0] = h
            return page
        except Exception as e:  # noqa: BLE001 - mirror failover
            last = e
    raise SourceError(f"missav mirrors down: {last}") from last


def missav_list_parse(page):
    items, seen = [], set()
    for block in page.split('class="thumbnail group"')[1:]:
        m = re.search(r'<a href="https?://[^"]+/cn/([a-z0-9-]+)" alt="([^"]+)"', block)
        if not m or m.group(1) in seen:
            continue
        code = m.group(1)
        seen.add(code)
        cover = re.search(r'data-src="(https://[^"]+cover-[^"]+)"', block)
        dur = re.search(r'text-xs text-nord5[^>]*>\s*([\d:]+)\s*<', block)
        t = re.search(r'class="text-secondary group-hover:text-primary"[^>]*>(.*?)</a>', block, re.S)
        items.append({"src": "missav", "id": code, "title": text(t.group(1)) if t else code.upper(),
                      "code": code.upper(), "cover": f"https://d.surrit.com/{code}/cover-t.jpg",
                      "duration": dur.group(1) if dur else "", "tags": []})
    return items


def missav_search(q="", genre="", sort="", page=1):
    params = {}
    if sort in MISSAV_SORTS:
        params["sort"] = MISSAV_SORTS[sort]
    if page > 1:
        params["page"] = page
    if genre and genre in MISSAV_BANNED_GENRES:
        return {"items": [], "has_more": False}
    if q:
        path = "/cn/search/" + quote(q)
    elif genre:
        path = "/cn/genres/" + quote(genre)
    else:
        path = "/cn/new" if sort in ("", "new") else "/cn/release"
    path += ("?" + urlencode(params)) if params else ""
    def parse():
        html = missav_fetch(path)
        items = missav_list_parse(html)
        if not items and any(marker in html.lower() for marker in ("cf-chl-", "just a moment", "checking your browser")):
            raise SourceError("missav challenge page")
        if 'class="thumbnail group"' in html and not items:
            raise SourceError("missav list parse failed")
        return items
    raw = cached("m:" + path, 600, parse)
    items = [i for i in raw if not TITLE_BANNED.search(i["title"])]
    return {"items": items, "raw_count": len(raw), "has_more": len(raw) >= 12}


def unpack_packer(src):
    m = re.search(r"\}\('(.*?)',(\d+),(\d+),'(.*?)'\.split\('\|'\)", src, re.S)
    if not m:
        return ""
    p, a, c, k = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4).split("|")

    def base(n):
        digits = "0123456789abcdefghijklmnopqrstuvwxyz"
        if n == 0:
            return "0"
        s = ""
        while n:
            s = digits[n % a] + s
            n //= a
        return s
    table = {base(i): (k[i] if i < len(k) and k[i] else base(i)) for i in range(c)}
    return re.sub(r"\b\w+\b", lambda w: table.get(w.group(0), w.group(0)), p).replace("\\'", "'")


def missav_detail_parse(page, code):
    def field(*labels):
        for label in labels:
            m = re.search(r"<span[^>]*>\s*" + re.escape(label) + r"\s*[:：]\s*</span>(.*?)</div>", page, re.S)
            if m:
                return m.group(1)
        return ""
    def links(label):
        return [text(x) for x in re.findall(r"<a [^>]*>(.*?)</a>", field(label), re.S)]
    og = re.search(r'<meta property="og:title" content="([^"]*)"', page)
    cover = re.search(r'<meta property="og:image" content="([^"]*)"', page)
    date = re.search(r'<time datetime="[^"]*" class="font-medium">([^<]+)</time>', field("发行日期") or page)
    genres = links("类型")
    localized_title = text(field("中文标题", "中文標題", "中文片名")) or (html.unescape(og.group(1)) if og else "")
    japanese_title = text(field("日文标题", "日文標題", "原标题", "原標題", "标题", "標題"))
    description = text(field("中文简介", "中文簡介", "简介", "簡介", "剧情简介", "劇情簡介")) or _page_description(page)
    if description in (localized_title, japanese_title):
        description = ""
    unpacked = unpack_packer(page[page.find("eval(function(p,a,c,k,e,d)"):] if "eval(function(p,a,c,k,e,d)" in page else "")
    streams = dict(re.findall(r"(\w+)='(https://[^']+\.m3u8)'", unpacked))
    return {"src": "missav", "id": code, "code": text(field("番号")) or code.upper(),
            "title": html.unescape(og.group(1)) if og else code.upper(),
            "jp_title": japanese_title, "localized_title": localized_title, "desc": description, "cover": f"https://d.surrit.com/{code}/cover-n.jpg",
            "date": date.group(1) if date else "", "actresses": links("女优"), "tags": genres,
            "maker": ", ".join(links("发行商")), "director": ", ".join(links("导演")),
            "label": ", ".join(links("标籤")),
            "banned": any(g in MISSAV_BANNED_GENRES for g in genres),
            "_hls": streams.get("source") or next(iter(streams.values()), ""),
            "origin": f"{_missav_host[0]}/cn/{code}"}


def missav_detail(code):
    if not re.fullmatch(r"[a-z0-9-]{2,60}", code or ""):
        raise SourceError("bad id")
    return cached("md:" + code, 900, lambda: missav_detail_parse(missav_fetch("/cn/" + code), code))


# ---------------------------------------------------------------- 每日大赛 / 51cg (Typecho family)
def family(src):
    if src == "mrds":
        return MRDS_HOST, MRDS_SECTIONS, MRDS_FORBIDDEN
    if src == "cg51":
        return CG51_HOST, CG51_SECTIONS, CG51_FORBIDDEN
    raise SourceError("bad src")


def post_allowed(title, cats, forbidden):
    return not TITLE_BANNED.search(title or "") and not (set(cats) & forbidden)


def typecho_list_parse(page, src):
    _, _, forbidden = family(src)
    items = []
    for m in re.finditer(r'<a href="(?:https?://[^/"]+)?/archives/(\d+)/"\s*>\s*<div class="post-card"(.*?)</a>', page, re.S):
        block = m.group(2)
        cover = re.search(r"loadBannerDirect\('([^']+)'", block) or re.search(r'x-bg-loader-url="([^"]+)"', block)
        title = re.search(r'post-card-title"[^>]*>(.*?)</h2>', block, re.S)
        date = re.search(r'datePublished" content="([^"]+)"', block)
        cats = re.search(r'datePublished"[^>]*>[^<]*</span>\s*<span>([^<]*)</span>', block)
        catlist = [c.strip() for c in (cats.group(1) if cats else "").split(",") if c.strip()]
        t = text(title.group(1)) if title else ""
        if not t or not post_allowed(t, catlist, forbidden):
            continue
        items.append({"src": src, "id": m.group(1), "title": t, "cover": img(cover.group(1) if cover else ""),
                      "date": (date.group(1) if date else "")[:10], "tags": catlist})
    return items


def typecho_search(src, section, q="", page=1):
    host, sections, _ = family(src)
    if q:
        path = f"/search/{quote(q)}/" + (f"{page}/" if page > 1 else "")
    else:
        if section not in sections:
            raise SourceError("section not allowed")
        path = f"/category/{section}/" + (f"{page}/" if page > 1 else "")
    items = cached(f"t:{src}:{path}", 600, lambda: typecho_list_parse(fetch(host + path), src))
    if q and section in sections:
        # search hits must still carry the channel's whitelisted section
        items = [i for i in items if sections[section] in i["tags"]]
    return {"items": items, "has_more": len(items) >= 5}


def typecho_detail_parse(page, src, pid):
    _, sections, forbidden = family(src)
    title = re.search(r'<meta property="og:title" content="([^"]*)"', page)
    t = html.unescape(title.group(1)) if title else ""
    t = re.sub(r"\s*-\s*(每日大赛|51吃瓜网)$", "", t)
    cats = [text(c) for c in re.findall(r'<a [^>]*href="[^"]*/category/[^"/]+/"[^>]*rel="tag"[^>]*>(.*?)</a>', page)]
    if not cats:
        cats = [text(c) for c in re.findall(r'itemprop="articleSection"[^>]*>(.*?)<', page)]
    tags = []
    for tn in re.findall(r'data-video_tag_name="([^"]*)"', page):
        tags += [x for x in html.unescape(tn).split(",") if x]
    videos = [u.replace("\\/", "/") for u in re.findall(r'"video":\{"url":"([^"]+)"', page)]
    date = re.search(r'article:published_time" content="([^"]+)"', page)
    whitelisted = bool(set(cats) & set(sections.values())) if cats else True
    return {"src": src, "id": pid, "title": t, "tags": list(dict.fromkeys(tags))[:20], "cats": cats,
            "date": (date.group(1) if date else "")[:10], "desc": _page_description(page),
            "banned": (not post_allowed(t, cats, forbidden)) or not whitelisted,
            "_hls_list": videos, "origin": f"{family(src)[0]}/archives/{pid}/"}


def typecho_detail(src, pid):
    if not re.fullmatch(r"\d{1,9}", pid or ""):
        raise SourceError("bad id")
    host = family(src)[0]
    return cached(f"td:{src}:{pid}", 600, lambda: typecho_detail_parse(fetch(f"{host}/archives/{pid}/"), src, pid))


def decrypt_image(data: bytes) -> bytes:
    if data[:3] == b"\xff\xd8\xff" or data[:4] == b"\x89PNG" or data[:4] == b"RIFF":
        return data
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    usable = len(data) // 16 * 16
    d = Cipher(algorithms.AES(_IMG_KEY), modes.CBC(_IMG_IV)).decryptor()
    out = d.update(data[:usable]) + d.finalize()
    pad = out[-1] if out else 0
    return out[:-pad] if 0 < pad <= 16 else out


# ---------------------------------------------------------------- KanAV (maccms)
KANAV_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Version/18.0 Mobile Safari/604.1"


def kanav_fetch(url):
    host = urlsplit(url).netloc
    with _lock:
        wait = _last.get(host, 0) + MIN_GAP - time.time()
        _last[host] = max(time.time(), _last.get(host, 0) + MIN_GAP)
    if wait > 0:
        time.sleep(min(wait, 5))
    r = client().get(url, headers={"User-Agent": KANAV_UA})
    if r.status_code != 200:
        raise SourceError(f"{host} {r.status_code}", http_status=r.status_code)
    return r.text


def kanav_list_parse(page, section=""):
    items, seen = [], set()
    for m in re.finditer(r'<div class="video-item">(.*?)</div>\s*<div class="entry-title">(.*?)</div>', page, re.S):
        a, b = m.group(1), m.group(2)
        pid = re.search(r"/vod/play/id/(\d+)/", a)
        if not pid or pid.group(1) in seen:
            continue
        label = re.search(r'model-view-left">([^<]*)<', a)
        label = label.group(1).strip() if label else ""
        if label and not label.endswith("Views") and label not in KANAV_OK_LABELS:
            continue
        title = re.search(r"<a [^>]*>(.*?)</a>", b, re.S)
        t = text(title.group(1)) if title else ""
        if not t or TITLE_BANNED.search(t):
            continue
        if (section in ("30", "32") or label in ("自拍泄密", "流出自拍", "主播录制")) and SELFSHOT_BANNED.search(t):
            continue
        seen.add(pid.group(1))
        cover = re.search(r'data-original="([^"]+)"', a)
        dur = re.search(r'class="model-view">([^<]*)<', a)
        date = re.search(r"(\d{4}) / (\d{1,2}) / (\d{1,2})", b)
        items.append({"src": "kanav", "id": pid.group(1), "title": t, "cover": img(cover.group(1) if cover else ""),
                      "duration": (dur.group(1).strip() if dur else ""),
                      "views": parse_count(label) if label.endswith("Views") else 0,
                      "date": "-".join(x.zfill(2) for x in date.groups()) if date else "",
                      "tags": [label] if label and not label.endswith("Views") else []})
    return items


def kanav_search(section, q="", sort="", page=1):
    if section not in KANAV_SECTIONS:
        raise SourceError("section not allowed")
    if q:
        params = {"wd": q, "type": section}
        if page > 1:
            params["page"] = page
        url = f"{KANAV_HOST}/index.php/vod/search.html?" + urlencode(params)
    else:
        url = f"{KANAV_HOST}/index.php/vod/type/id/{section}" + (f"/page/{page}" if page > 1 else "") + ".html"
    items = cached("k:" + url, 600, lambda: kanav_list_parse(kanav_fetch(url), section))
    return {"items": items, "has_more": len(items) >= 12}


def kanav_detail_parse(page, pid):
    import base64
    import json
    from urllib.parse import unquote
    m = re.search(r"player_aaaa=(\{.*?\})</script>", page, re.S)
    if not m:
        raise SourceError("no player")
    j = json.loads(m.group(1))
    url = j.get("url", "")
    enc = str(j.get("encrypt", "0"))
    if enc == "1":
        url = unquote(url)
    elif enc == "2":
        url = unquote(base64.b64decode(url + "=" * (-len(url) % 4)).decode("utf-8", "ignore"))
    vd = j.get("vod_data") or {}
    title = vd.get("vod_name") or ""
    crumbs = [text(x) for x in re.findall(r'href="/index.php/vod/type/id/\d+\.html"[^>]*>([^<]{1,12})</a>', page)]
    forbidden = {"自拍泄密", "探花约炮", "主播录制", "吃瓜爆料", "流出自拍", "自拍流出"}
    cover = re.search(r'<meta property="og:image" content="([^"]+)"', page)
    return {"src": "kanav", "id": pid, "title": title, "actresses": [x for x in (vd.get("vod_actor") or "").split(",") if x],
            "tags": [x for x in (vd.get("vod_class") or "").split(",") if x],
            "desc": text(vd.get("vod_content") or "") or _page_description(page), "cover": img(cover.group(1)) if cover else "",
            "banned": bool(TITLE_BANNED.search(title)) or (j.get("type_id") in (21, 22, 30, 31, 32)),
            "_hls": url if url.startswith("https://") else "", "origin": f"{KANAV_HOST}/index.php/vod/play/id/{pid}/sid/1/nid/1.html"}


def kanav_detail(pid):
    if not re.fullmatch(r"\d{1,9}", pid or ""):
        raise SourceError("bad id")
    url = f"{KANAV_HOST}/index.php/vod/play/id/{pid}/sid/1/nid/1.html"
    return cached("kd:" + pid, 600, lambda: kanav_detail_parse(kanav_fetch(url), pid))


# ---------------------------------------------------------------- 91拼色 (amateur uploads: strict self-shot blocklist on every title)
def pinse_list_parse(page):
    items = []
    for blk in page.split('<article class="video-card')[1:]:
        m = re.search(r'href="/v/(\d+)"', blk)
        t = re.search(r'class="video-card-title"[^>]*>(.*?)</a>', blk, re.S)
        if not m or not t:
            continue
        title = text(t.group(1))
        if not title or TITLE_BANNED.search(title) or SELFSHOT_BANNED.search(title):
            continue
        cover = re.search(r'<img src="([^"]+)"', blk)
        dur = re.search(r'video-duration">([^<]+)<', blk)
        author = re.search(r'href="/v/author/([^"]+)"', blk)
        meta = re.search(r'</a>\s*<span>(\d+)</span>\s*<span>([^<]*)</span>', blk)
        items.append({"src": "pinse", "id": m.group(1), "title": title, "cover": img(cover.group(1) if cover else ""),
                      "duration": dur.group(1).strip() if dur else "", "author": text(author.group(1)) if author else "",
                      "views": int(meta.group(1)) if meta else 0, "tags": []})
    return items


def pinse_search(q="", sort="", page=1):
    params = {"sort": PINSE_SORTS.get(sort, "score")}
    if q:
        params["keyword"] = q
    if page > 1:
        params["page"] = page
    url = f"{PINSE_HOST}/v/?" + urlencode(params)
    items = cached("p:" + url, 600, lambda: pinse_list_parse(fetch(url)))
    return {"items": items, "has_more": len(items) >= 12}


def pinse_detail_parse(page, pid):
    import json
    ld = {}
    for blob in re.findall(r'<script type="application/ld\+json">(.*?)</script>', page, re.S):
        try:
            j = json.loads(blob)
        except ValueError:
            continue
        if j.get("@type") == "VideoObject":
            ld = j
    title = ld.get("name") or ""
    stats = {s.get("interactionType", {}).get("@type"): s.get("userInteractionCount", 0)
             for s in ld.get("interactionStatistic") or []}
    banned = bool(TITLE_BANNED.search(title) or SELFSHOT_BANNED.search(title))
    return {"src": "pinse", "id": pid, "title": title, "cover": img((ld.get("thumbnailUrl") or [""])[0]),
            "views": stats.get("WatchAction", 0), "likes": stats.get("LikeAction", 0),
            "date": (ld.get("uploadDate") or "")[:10], "author": (ld.get("author") or {}).get("name", ""),
            "tags": [], "desc": text(ld.get("description") or "") or _page_description(page),
            "banned": banned, "origin": f"{PINSE_HOST}/v/{pid}"}


def pinse_detail(pid):
    if not re.fullmatch(r"\d{1,9}", pid or ""):
        raise SourceError("bad id")
    return cached("pd:" + pid, 900, lambda: pinse_detail_parse(fetch(f"{PINSE_HOST}/v/{pid}"), pid))


def pinse_stream(pid):
    """The m3u8 comes from a same-origin POST that needs the page's csrftoken cookie."""
    with httpx.Client(timeout=20, follow_redirects=True, headers={"User-Agent": UA}) as c:
        c.get(f"{PINSE_HOST}/v/{pid}")
        tok = c.cookies.get("csrftoken") or ""
        r = c.post(f"{PINSE_HOST}/api/videos/{pid}/playback", headers={
            "X-Requested-With": "XMLHttpRequest", "X-CSRFToken": tok, "Referer": f"{PINSE_HOST}/v/{pid}", "Origin": PINSE_HOST})
        if r.status_code != 200:
            raise SourceError(f"pinse {r.status_code}")
        u = (r.json() or {}).get("url") or ""
        return u if u.startswith("https://") else ""


# ---------------------------------------------------------------- 51xsj 国产传媒 (maccms, studio = section)
def xsj_list_parse(page, section=""):
    items, seen = [], set()
    for blk in page.split('class="box-item"')[1:]:
        m = re.search(r'/vod/play/id/(\d+)/', blk)
        t = re.search(r'class="movie-name"[^>]*title="([^"]+)"', blk)
        if not m or not t or m.group(1) in seen:
            continue
        title = html.unescape(t.group(1))
        if TITLE_BANNED.search(title) or SELFSHOT_BANNED.search(title):
            continue
        seen.add(m.group(1))
        cover = re.search(r'<img src="([^"]+)"', blk)
        date = re.search(r'(\d{4}-\d{2}-\d{2})', blk)
        parts = [p.strip() for p in re.split(r"[・·]", title) if p.strip()]
        actress = parts[-1] if len(parts) >= 3 and len(parts[-1]) <= 6 else ""
        code = next((p for p in parts if re.fullmatch(r"[A-Za-z]{2,6}-?\d{2,5}", p)), "")
        items.append({"src": "xsj", "id": m.group(1), "title": title, "cover": cover.group(1) if cover else "",
                      "date": date.group(1) if date else "", "maker": XSJ_SECTIONS.get(section, ""),
                      "actresses": [actress] if actress else [], "code": code.upper(), "tags": []})
    return items


def xsj_search(section="", q="", page=1):
    if q:
        url = f"{XSJ_HOST}/index.php/vod/search.html?" + urlencode({"wd": q} | ({"page": page} if page > 1 else {}))
    else:
        if section not in XSJ_SECTIONS:
            section = "3"
        url = f"{XSJ_HOST}/index.php/vod/type/id/{section}" + (f"/page/{page}" if page > 1 else "") + ".html"
    items = cached("x:" + url, 600, lambda: xsj_list_parse(fetch(url), section))
    return {"items": items, "has_more": len(items) >= 20}


def xsj_detail_parse(page, pid):
    import json
    m = re.search(r"player_aaaa=(\{.*?\})</script>", page, re.S)
    if not m:
        raise SourceError("no player")
    j = json.loads(m.group(1))
    vd = j.get("vod_data") or {}
    title = vd.get("vod_name") or ""
    url = j.get("url") or ""
    return {"src": "xsj", "id": pid, "title": title, "tags": [], "maker": vd.get("vod_class") or "",
            "desc": text(vd.get("vod_content") or "") or _page_description(page),
            "banned": bool(TITLE_BANNED.search(title) or SELFSHOT_BANNED.search(title)) or "萝莉" in (vd.get("vod_class") or "")
            or "猛料" in (vd.get("vod_class") or ""),
            "_hls": url if url.startswith("https://") else "", "origin": f"{XSJ_HOST}/index.php/vod/play/id/{pid}/sid/1/nid/1.html"}


def xsj_detail(pid):
    if not re.fullmatch(r"\d{1,9}", pid or ""):
        raise SourceError("bad id")
    url = f"{XSJ_HOST}/index.php/vod/play/id/{pid}/sid/1/nid/1.html"
    return cached("xd:" + pid, 600, lambda: xsj_detail_parse(fetch(url), pid))


# ---------------------------------------------------------------- public API
def list_channel(channel_id, q="", genre="", sort="", page=1):
    ch = CHANNEL_BY_ID.get(channel_id)
    if not ch:
        raise SourceError("unknown channel")
    page = max(1, min(int(page or 1), 500))
    if ch["src"] == "hanime":
        return hanime_search(q, genre, sort, page)
    if ch["src"] == "missav":
        return missav_search(q, genre, sort, page)
    if ch["src"] == "kanav":
        return kanav_search(ch["section"], q, sort, page)
    if ch["src"] == "pinse":
        return pinse_search(q, sort, page)
    if ch["src"] == "xsj":
        return xsj_search(genre if genre in XSJ_SECTIONS else "", q, page)
    return typecho_search(ch["src"], ch["section"], q, page)


def detail(src, vid):
    if src == "hanime":
        d = hanime_detail(vid)
    elif src == "missav":
        d = missav_detail(vid)
    elif src == "kanav":
        d = kanav_detail(vid)
    elif src in ("mrds", "cg51"):
        d = typecho_detail(src, vid)
    elif src == "pinse":
        d = pinse_detail(vid)
    elif src == "xsj":
        d = xsj_detail(vid)
    else:
        raise SourceError("bad src")
    if d.get("banned"):
        raise SourceError("filtered")
    return d


def public(d):
    return {k: v for k, v in d.items() if not k.startswith("_")}


def play_info(src, vid):
    d = detail(src, vid)
    if src == "hanime":
        sources = d.get("_sources") or {}
        qualities = [q for q in ("1080", "720", "480") if q in sources]
        return {"type": "mp4", "qualities": qualities,
                "url": f"/api/video/stream?id={vid}&q={qualities[0] if qualities else '720'}",
                "origin": d["origin"]}
    if src in ("missav", "kanav", "xsj"):
        return {"type": "hls", "url": d.get("_hls", ""), "origin": d["origin"]}
    if src == "pinse":
        try:
            u = pinse_stream(vid)
        except (SourceError, httpx.HTTPError, ValueError):
            u = ""
        return {"type": "hls", "url": u, "origin": d["origin"]}
    return {"type": "hls", "urls": d.get("_hls_list", []), "url": (d.get("_hls_list") or [""])[0],
            "origin": d["origin"]}


def hanime_stream_url(vid, q):
    # re-extract when the cached token is older than 10 minutes
    _cache.pop("hd:" + vid, None) if time.time() - _cache.get("hd:" + vid, (0,))[0] > 600 else None
    d = detail("hanime", vid)
    sources = d.get("_sources") or {}
    return sources.get(q) or sources.get("720") or next(iter(sources.values()), "")
