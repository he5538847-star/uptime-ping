"""视频 index: search / facets / 全网评分 / time-window rankings over the crawled catalog.

The catalog is built on GitHub Actions by tools/video_crawl.py and stored in the private
data repo (handoff/video/video_index.json.gz); the app fetches it every 3h with
EXTERNAL_POP_TOKEN, like the H游戏 / 轻小说 indexes.  Same controls as the manga hub:
multi-field query (-词 excludes), tri-state tags (loose/strict), facets with live counts,
metric x window (24h..1年/累计/自定义) and site-own 点赞/收藏/评价 per window.

Cross-site dedupe: entries that share a 番号 are merged into one card (alts = other sources).
全网评分 (0-10): vote-weighted mean of JavDB ★x2, FANZA ★x2 (n votes each) and hanime (讚好%)^2 x10
(weight views/20000, max 100), Bayesian-smoothed toward 7.0 with weight 20.
全网热度: per-mille share of each source's catalog total (KanAV/hanime/91拼色 views, JavDB/FANZA votes).
全网综合 = log10(1 + 100 x 热度) x 全网评分.
"""
import gzip
import json
import logging
import math
import os
import re
import threading
import time
import unicodedata
import zlib
from collections.abc import MutableMapping
from pathlib import Path

import httpx

import remote_data
import social_store

import hgame_reader as hg
import video_reader as vr
import textmatch

LOG = logging.getLogger("uvicorn.error")
UID = re.compile(r"(hanime|missav|kanav|mrds|cg51|pinse|xsj):[a-z0-9-]{1,60}")
X_PRIOR, X_PRIOR_N = 7.0, 20
SRC_LABEL = {"missav": "MissAV", "kanav": "KanAV", "hanime": "Hanime", "mrds": "每日大赛", "cg51": "51CG", "pinse": "91拼色", "xsj": "国产传媒", "javdb": "JavDB", "fanza": "FANZA"}
BL = re.compile(r"(?<![A-Za-z])BL(?![A-Za-z])|耽美|男同|腐向|ゲイ|gay", re.I)
# unified tag taxonomy: traditional / synonym -> one label
TAG_MAP = {"中文字幕": "中字", "中文": "中字", "字幕": "中字", "巨乳": "巨乳", "爆乳": "巨乳", "美乳": "美乳",
           "人妻": "人妻", "熟女": "熟女", "素人": "素人", "女子校生": "女高中生", "女高中生": "女高中生", "学生服": "制服",
           "制服": "制服", "校服": "制服", "OL": "OL", "痴漢": "痴汉", "痴汉": "痴汉", "寝取り・寝取られ": "NTR",
           "寝取られ": "NTR", "NTR": "NTR", "ntr": "NTR", "綁縛": "捆绑", "捆绑": "捆绑", "緊縛": "捆绑",
           "單體作品": "单体", "单体作品": "单体", "无码": "无码", "無碼": "无码", "无码流出": "无码", "有码": "有码",
           "肛交": "肛交", "中出": "中出", "中出し": "中出", "內射": "中出", "内射": "中出", "口交": "口交", "フェラ": "口交",
           "後宮": "后宫", "后宫": "后宫", "觸手": "触手", "触手": "触手", "純愛": "纯爱", "纯爱": "纯爱", "強制": "强制",
           "姐姐": "姐姐", "妹妹": "妹妹", "眼鏡": "眼镜", "眼镜": "眼镜", "黑皮": "黑皮", "褐色": "黑皮", "貧乳": "贫乳",
           "贫乳": "贫乳", "美少女": "美少女", "女僕": "女仆", "女仆": "女仆", "护士": "护士", "護士": "护士",
           "教師": "教师", "女教师": "教师", "女教師": "教师", "角色扮演": "角色扮演", "Cosplay": "角色扮演",
           "高清": "", "HD": "", "4K": "4K", "VR": "VR", "裏番": "里番", "里番": "里番", "泡麵番": "泡面番",
           "泡面番": "泡面番", "3DCG": "3D", "3D动画": "3D", "3D動畫": "3D", "2.5D": "2.5D", "MMD": "MMD",
           "2D動畫": "2D动画", "動畫": "动画"}


# FANZA genre (ja) -> our taxonomy; unmapped FANZA genres are dropped instead of leaking Japanese labels
FANZA_GENRE = {"巨乳": "巨乳", "超乳": "巨乳", "美乳": "美乳", "貧乳・微乳": "贫乳", "人妻・主婦": "人妻", "熟女": "熟女",
               "素人": "素人", "女子校生": "女高中生", "制服": "制服", "OL": "OL", "痴漢": "痴汉", "寝取り・寝取られ・NTR": "NTR",
               "寝取り・寝取られ": "NTR", "緊縛": "捆绑", "拘束": "捆绑", "SM": "SM", "単体作品": "单体", "中出し": "中出",
               "フェラ": "口交", "アナル": "肛交", "アナルセックス": "肛交", "潮吹き": "潮吹", "痴女": "痴女", "美少女": "美少女",
               "ナース・看護婦": "护士", "女教師": "教师", "メイド": "女仆", "コスプレ": "角色扮演", "メガネ": "眼镜",
               "黒ギャル": "黑皮", "ギャル": "辣妹", "姉・妹": "姐妹", "近親相姦": "近亲", "レズビアン": "百合", "レズ": "百合",
               "3P・4P": "多P", "乱交": "乱交", "スレンダー": "苗条", "パイパン": "白虎", "騎乗位": "骑乘位", "顔射": "颜射",
               "ぶっかけ": "颜射", "手コキ": "手交", "パイズリ": "乳交", "足コキ": "足交", "淫乱・ハード系": "淫乱",
               "ドキュメンタリー": "纪实", "アイドル・芸能人": "偶像", "企画": "企划", "盗撮・のぞき": "", "VR専用": "VR",
               "4K": "4K", "ハイビジョン": "", "独占配信": "", "ギリモザ": "", "デジモ": "", "サンプル動画": "", "お母さん": "母亲",
               "義母": "母亲", "バニーガール": "兔女郎", "水着": "泳装", "ランジェリー": "内衣", "ストッキング": "丝袜",
               "パンスト・タイツ": "丝袜", "ミニスカ": "短裙", "競泳・スクール水着": "泳装", "女上司": "女上司", "家庭教師": "教师",
               "温泉": "温泉", "出張": "出差", "不倫": "出轨", "辱め": "凌辱", "凌辱": "凌辱", "逆ナン": "搭讪", "ナンパ": "搭讪",
               "放尿・お漏らし": "放尿", "M男": "M男", "童貞": "处男", "日焼け": "黑皮", "長身": "高个", "ミニ系": "娇小", "小柄": "娇小", "輪姦・集団レイプ": "轮奸", "集団レイプ・輪姦": "轮奸", "レイプ": "强奸", "催眠・洗脳": "催眠", "野外・露出": "露出", "バック": "后入", "アクメ・オーガズム": "高潮", "おもちゃ": "玩具", "イラマチオ": "口交", "電マ": "玩具", "バイブ": "玩具", "キス・接吻": "接吻", "痙攣": "高潮"}
# keywords in the (繁->简) title -> tag.  Most sources ship no tags at all, titles are dense and
# descriptive; only unambiguous multi-character words are used.
TITLE_KW = [("轮奸", "轮奸"), ("轮姦", "轮奸"), ("轮操", "轮奸"), ("被轮", "轮奸"), ("gangbang", "轮奸"), ("集团强奸", "轮奸"),
            ("群交", "多P"), ("群p", "多P"), ("4p", "多P"), ("5p", "多P"), ("强奸", "强奸"), ("强暴", "强奸"), ("迷奸", "迷奸"),
            ("催眠", "催眠"), ("露出", "露出"), ("野战", "露出"), ("车震", "车震"), ("直播", ""), ("中文字幕", "中字"), ("中字", "中字"), ("巨乳", "巨乳"), ("爆乳", "巨乳"), ("大奶", "巨乳"), ("波霸", "巨乳"),
            ("美乳", "美乳"), ("贫乳", "贫乳"), ("人妻", "人妻"), ("少妇", "人妻"), ("熟女", "熟女"), ("岳母", "熟女"),
            ("寝取", "NTR"), ("绿帽", "NTR"), ("ntr", "NTR"), ("出轨", "出轨"), ("偷情", "出轨"), ("痴汉", "痴汉"),
            ("口交", "口交"), ("深喉", "口交"), ("乳交", "乳交"), ("足交", "足交"), ("手交", "手交"), ("肛交", "肛交"),
            ("后入", "后入"), ("骑乘", "骑乘位"), ("中出", "中出"), ("内射", "中出"), ("颜射", "颜射"), ("潮吹", "潮吹"),
            ("潮喷", "潮吹"), ("自慰", "自慰"), ("调教", "调教"), ("捆绑", "捆绑"), ("紧缚", "捆绑"), ("黑丝", "黑丝"),
            ("白丝", "白丝"), ("丝袜", "丝袜"), ("制服", "制服"), ("护士", "护士"), ("女仆", "女仆"), ("老师", "教师"),
            ("教师", "教师"), ("空姐", "空姐"), ("ol", ""), ("御姐", "御姐"), ("萌妹", "甜妹"), ("甜妹", "甜妹"),
            ("cos", "角色扮演"), ("角色扮演", "角色扮演"), ("白虎", "白虎"), ("美臀", "美臀"), ("肥臀", "美臀"),
            ("美腿", "美腿"), ("足控", "足控"), ("3p", "多P"), ("多p", "多P"), ("群p", "多P"), ("乱交", "乱交"),
            ("les", "百合"), ("百合", "百合"), ("触手", "触手"), ("后宫", "后宫"), ("纯爱", "纯爱"), ("无码", "无码"),
            ("无修正", "无码"), ("短剧", "短剧"), ("pmv", "PMV"), ("混剪", "PMV"), ("国漫", "国漫"), ("3d", "3D"),
            ("vr", "VR"), ("女上司", "女上司"), ("姐姐", "姐姐"), ("继母", "母亲"), ("温泉", "温泉"), ("按摩", "按摩"),
            ("偶像", "偶像"), ("首次下海", "下海"), ("下海", "下海"), ("初体验", "初体验"), ("处女", "初体验"),
            ("jk", "女高中生"), ("嫂子", "人妻"), ("妻子", "人妻"), ("淫妻", "人妻"), ("女大学生", "女大学生"),
            ("受虐", "调教"), ("吞精", "吞精"), ("口爆", "口爆")]
_KW_ASCII = re.compile(r"[a-z0-9]+")


_3D_GENRE = {"3DCG", "3D", "MMD", "2.5D", "3D动画", "3D動畫"}
_3D_KW = re.compile(r"(?<![a-z0-9])(3d|3dcg|mmd|koikatsu|vam|blender|sfm|honey ?select|daz|unreal|ue5|cgi)(?![a-z0-9])|3d动|3d动画|恋活|恋爱活动|渲染", re.I)


def anime_cat(x):
    """动漫 split: 里番 (2D OVA / 泡面番 / motion anime) vs 3D (3DCG/MMD/Koikatsu...). Source genre first, then title."""
    g = t2s(x.get("genre") or "")
    if g in _3D_GENRE:
        return "3D"
    if g in ("2D动画", "Motion Anime", "里番", "泡面番"):
        return "3D" if _3D_KW.search(t2s(x.get("title") or "")) else "里番"
    if any(t in ("3D", "3DCG", "MMD") for t in x.get("tags") or []):
        return "3D"
    return "3D" if _3D_KW.search(t2s(x.get("title") or "")) else "里番"


def title_tags(title):
    t = t2s(title or "").lower()
    words = set(_KW_ASCII.findall(t))
    out = []
    for k, tag in TITLE_KW:
        if not tag:
            continue
        if k.isascii():
            if k in words:
                out.append(tag)
        elif k in t:
            out.append(tag)
    return out


_T2S = json.loads((Path(__file__).with_name("video_t2s.json")).read_text(encoding="utf8")) \
    if Path(__file__).with_name("video_t2s.json").exists() else {}
_T2S_TABLE = str.maketrans(_T2S)
_CODE_PATTERN = r"(FC2[-_\s]*PPV|[A-Z]{2,6})[-_\s]*0*([0-9]{2,7})"
CODE_RE = re.compile(r"(?<![A-Za-z0-9])" + _CODE_PATTERN + r"(?![0-9])", re.I | re.ASCII)
_CODE_QUERY_RE = re.compile(_CODE_PATTERN, re.I | re.ASCII)
_CODE_DASHES = str.maketrans(dict.fromkeys("‐‑‒–—−", "-"))
NOT_CODE = {"HD", "FHD", "MP", "H", "X", "AV", "VR", "TOP", "NO", "PART", "EP", "VOL", "CH", "S", "PT", "THE", "CD", "BD", "DVD"}
# query synonyms: any of these finds the others (applied after 繁->简)
SYNONYMS = [{"人妻", "少妇", "人夫"}, {"中字", "中文字幕", "中文"}, {"无码", "無碼", "无修正", "uncensored"},
            {"ntr", "寝取", "寝取られ", "绿帽", "牛头人"}, {"巨乳", "爆乳", "大奶", "大胸"}, {"贫乳", "平胸", "微乳"},
            {"女高中生", "女子校生", "jk"}, {"制服", "学生服", "校服"}, {"痴汉", "痴漢"}, {"中出", "内射", "內射", "中出し"},
            {"口交", "フェラ", "吹箫"}, {"熟女", "熟妇"}, {"里番", "裏番", "h动画"}, {"女仆", "女僕", "メイド"},
            {"教师", "女教师", "老师"}, {"轮奸", "輪姦", "轮姦", "gangbang", "被轮"}, {"多p", "群交", "群p", "3p"}, {"护士", "ナース"}, {"捆绑", "緊縛", "紧缚", "sm"}, {"黑丝", "黑丝袜"}]
_SYN = {}
for g in SYNONYMS:
    for w in g:
        _SYN[w] = sorted(g)


def t2s(s):
    return (s or "").translate(_T2S_TABLE)


def qnorm(s):
    return hg._norm(textmatch.simplify(s))


def _code_text(s):
    return unicodedata.normalize("NFKC", s or "").translate(_CODE_DASHES)


def query_code(s):
    """Normalize a query consisting entirely of a catalog code."""
    value = _code_text(s).strip()
    return code_of(value) if _CODE_QUERY_RE.fullmatch(value) else ""


def code_of(s):
    """番号 from free text: 'ssni888' / 'SSNI 00888' / '[中字]SSNI-888-C' -> 'SSNI-888'; FC2-PPV-1234567."""
    for m in CODE_RE.finditer(_code_text(s)):
        p = "FC2-PPV" if m.group(1).upper().startswith("FC2") else m.group(1).upper()
        if p in NOT_CODE or (p.isalpha() and len(m.group(2)) > 5 and not p.startswith("FC2")):
            continue
        return f"{p}-{int(m.group(2)):03d}"
    return ""


NOISE_TAGS = {"1080p", "720p", "480p", "4k", "4K", "60fps", "高画质", "HD", "今日吃瓜", "每日大赛", "add", "remove", "新增", "刪除", "删除", ""}


SECTION_NAMES = set(vr.MRDS_SECTIONS.values()) | set(vr.CG51_SECTIONS.values()) | set(vr.KANAV_SECTIONS.values()) \
    | set(vr.KANAV_OK_LABELS) | {"51原创", "日本AV", "国产", "欧美", "动漫", "影视", "里番"}


_TAG_MAP_S = {}


def ntag(t):
    t = t2s((t or "").strip().lstrip("#"))
    t = {"日韩无码": "无码", "日韩有码": "有码", "混剪PMV": "PMV", "51原创短剧": "短剧",
         "欧美精品": "欧美", "妹": "妹妹", "姐": "姐姐", "母": "母亲", "JK": "女高中生", "jk": "女高中生", "脚交": "足交",
         "背后位": "后入", "母女丼": "母女", "姐妹丼": "姐妹",
         "輪姦": "轮奸", "轮姦": "轮奸", "轮奸": "轮奸", "集団レイプ": "轮奸", "群交": "多P", "群P": "多P", "3P": "多P", "4P": "多P",
         "强姦": "强奸", "強姦": "强奸", "レイプ": "强奸"}.get(t, t)
    if t in SECTION_NAMES and t not in TAG_MAP:
        return ""
    t = TAG_MAP.get(t, _TAG_MAP_S.get(t, t))
    return "" if t in NOISE_TAGS else t


for _k, _v in list(TAG_MAP.items()):
    _TAG_MAP_S[t2s(_k)] = _v


def allowed(x):
    t = x.get("title") or ""
    if x.get("banned") or vr.TITLE_BANNED.search(t) or BL.search(t):
        return False
    tags = set(x.get("tags") or [])
    if x.get("src") == "hanime" and tags & vr.HANIME_BANNED_GENRES:
        return False
    if x.get("src") == "missav" and tags & vr.MISSAV_BANNED_GENRES:
        return False
    if (x.get("src") in ("pinse", "xsj") or any(c in ("kanav-30", "kanav-32") for c in x.get("chan") or [])) \
            and vr.SELFSHOT_BANNED.search(t):
        return False
    if tags & {"BL", "耽美", "男同", "偷拍", "AI生成", "AI换脸", "探花", "约炮", "吃瓜"}:
        return False
    return True


SRC_CAP = 500        # a source's votes count at most this much, so one huge source can't drown the others
_BIAS = {}           # per-source vote-weighted catalog mean on the 0-10 scale (recomputed in prepare)


def _rating(parts):
    """parts: [(source, raw 0-10, votes)].  Each source is re-centred on its own catalog mean
    (JavDB, FANZA and Hanime grade on different curves), weights are capped, then smoothed to X_PRIOR."""
    num = den = 0.0
    n_all = 0
    for s, r, w in parts:
        adj = min(10.0, max(0.0, r - _BIAS.get(s, X_PRIOR) + X_PRIOR))
        ew = min(w, SRC_CAP)
        num += adj * ew
        den += ew
        n_all += w
    if not den:
        return None, 0
    return round((num + X_PRIOR * X_PRIOR_N) / (den + X_PRIOR_N), 2), int(n_all)


def _parts(x):
    parts = []
    rows = [x] + x.get("_alt_rows", [])
    j = next((m["js"] for m in rows if (m.get("js") or {}).get("score") and m["js"].get("n")), None)
    if j:
        parts.append(("javdb", j["score"] * 2, j["n"]))
    f = next((m["fz"] for m in rows if (m.get("fz") or {}).get("score") and m["fz"].get("n")), None)
    if f:
        parts.append(("fanza", f["score"] * 2, f["n"]))
    for m in rows:
        if m.get("src") == "hanime" and m.get("like_pct"):
            # 讚好% sits in 85-100 for most titles; square it so 95% -> 9.0, 85% -> 7.2.  Votes unknown:
            # use views/20000 (max 100) as the evidence weight.
            parts.append(("hanime", (m["like_pct"] / 100) ** 2 * 10, min(100, (m.get("views") or 0) / 20000)))
    return parts


def _calibrate(rows):
    acc = {}
    for x in rows:
        for s, r, w in _parts(x):
            a = acc.setdefault(s, [0.0, 0.0, 0])
            a[0] += r  # unweighted: the typical title's grade, not the blockbusters'
            a[1] += 1
            a[2] += 1
    _BIAS.clear()
    for s, (num, den, k) in acc.items():
        if k >= 30 and den:  # enough titles to know the source's curve
            _BIAS[s] = num / den


def _counts(x):
    out = {}
    for m in [x] + x.get("_alt_rows", []):
        if m.get("src") in ("kanav", "hanime", "pinse") and m.get("views"):
            out[m["src"]] = out.get(m["src"], 0) + m["views"]
    j = x.get("js") or {}
    if j.get("n"):
        out["javdb"] = j["n"]
    f = x.get("fz") or {}
    if f.get("n"):
        out["fanza"] = f["n"]
    return out


_XT = {}


HEAT_CAP = 50.0  # per-mille: one viral source can't carry the whole 全网热度


def _heat(counts):
    return round(sum(min(HEAT_CAP, 1000 * c / _XT[s]) for s, c in counts.items() if _XT.get(s)), 4)


def _xscore(heat, rating):
    return round(math.log10(1 + 100 * heat) * (rating if rating is not None else X_PRIOR), 3)


def _sub(x):
    hay = " ".join([x.get("title") or "", " ".join(x.get("tags") or []), " ".join(x.get("chan") or [])])
    return "中文字幕" in hay or "中字" in hay or "kanav-1" in hay or bool(re.search(r"-c\b|-uc\b", x.get("id") or ""))


def _dur_min(d):
    p = [int(v) for v in re.findall(r"\d+", d or "")]
    if not p:
        return 0
    if len(p) == 3:
        return p[0] * 60 + p[1]
    if len(p) == 2:
        return p[0]
    return p[0] // 60 if p[0] > 300 else p[0]


def _dur_bucket(m):
    if not m:
        return ""
    return "<10分" if m < 10 else "10-30分" if m < 30 else "30-60分" if m < 60 else "60-120分" if m < 120 else "120分+"


def _day(s):
    try:
        return int(time.mktime(time.strptime((s or "")[:10], "%Y-%m-%d")) // 86400)
    except ValueError:
        return None


def title_key(x):
    """Cross-site key for items without 番号 (anime / 国产 reposts): 繁->简, brackets and punctuation removed.
    Only long, specific titles qualify so two different works never collapse."""
    if x["src"] not in ("hanime", "kanav", "mrds", "cg51", "pinse"):
        return ""
    t = re.sub(r"[\[【(（「『].*?[\]】)）」』]", "", t2s(x.get("title") or ""))
    t = re.sub(r"中文字幕|无修正|无码|高清|字幕版|完整版", "", t)
    k = hg._norm(t)
    return k if len(k) >= 8 else ""


class PackedRows(MutableMapping):
    """Ordered crawler catalog. Reads are detached, so write edited rows back by key."""
    def __init__(self):
        self._rows = {}

    def __getitem__(self, uid):
        return json.loads(zlib.decompress(self._rows[uid]))

    def __setitem__(self, uid, row):
        raw = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()
        self._rows[uid] = zlib.compress(raw, 1)

    def json_items(self):
        for uid, packed in self._rows.items():
            yield uid, zlib.decompress(packed)

    def __delitem__(self, uid):
        del self._rows[uid]

    def __contains__(self, uid):
        return uid in self._rows

    def __iter__(self):
        return iter(self._rows)

    def __len__(self):
        return len(self._rows)

    def clear(self):
        self._rows.clear()


def prepare(raw_items, *, copy_rows=True, search_fields=True, compact=False):
    # Stable source order, sorting only keys. A consuming build transfers one
    # row at a time into the packed output, including any merged aliases.
    pri = {"missav": 0, "kanav": 1, "xsj": 2, "mrds": 3, "cg51": 4, "pinse": 5, "hanime": 6}
    by_code, by_title = {}, {}
    consume = compact and not copy_rows and not search_fields
    out = PackedRows() if consume else {}
    order = sorted(raw_items, key=lambda uid: pri.get(raw_items[uid].get("src", uid.split(":", 1)[0]), 9))
    for uid in order:
        x = raw_items.pop(uid) if consume else raw_items[uid]
        x = dict(x) if copy_rows else x
        x["uid"] = uid
        x.setdefault("src", uid.split(":", 1)[0])
        x.setdefault("id", uid.split(":", 1)[1])
        if not allowed(x):
            continue
        x["tags"] = list(dict.fromkeys(t for t in (ntag(t) for t in x.get("tags") or []) if t))
        if x.get("author") and "%" in x["author"]:
            from urllib.parse import unquote
            x["author"] = unquote(x["author"])
        x["tags"] = list(dict.fromkeys(x["tags"] + title_tags(x.get("title"))))
        if x.get("cat") == "动漫":
            x["cat"] = anime_cat(x)
        fz = x.get("fz") or {}
        if fz.get("g"):
            x["tags"] = list(dict.fromkeys(x["tags"] + [t for t in (FANZA_GENRE.get(g, "") for g in fz["g"]) if t]))
        if fz.get("a") and not x.get("actresses"):
            x["actresses"] = fz["a"]
        if fz.get("mk") and not x.get("maker"):
            x["maker"] = fz["mk"]
        code = code_of(x.get("code"))
        if not code and (x["src"] in ("missav", "xsj") or x["src"] == "kanav"
                         and any(c in ("kanav-1", "kanav-2", "kanav-3") for c in x.get("chan") or [])):
            code = code_of(x.get("title"))
        x["code"] = code
        tk = title_key(x) if not code else None
        parent = by_code.get(code) if code else by_title.get(tk) if tk else None
        p = out[parent] if parent is not None else None
        if p is not None and (code or p["src"] != x["src"]):
            p.setdefault("_alt_rows", []).append(x)
            p["tags"] = list(dict.fromkeys(p["tags"] + x["tags"]))
            p["chan"] = sorted(set(p.get("chan") or []) | set(x.get("chan") or []))
            if not p.get("actresses") and x.get("actresses"):
                p["actresses"] = x["actresses"]
            out[parent] = p
            continue
        if code:
            by_code[code] = uid
        elif tk:
            by_title.setdefault(tk, uid)
        out[uid] = x
    del by_code, by_title, order
    out = out.values() if consume else list(out.values())
    if search_fields:
        for x in out:
            _relevance_fields(x)
    tot = {}
    for x in out:
        for source, count in _counts(x).items():
            tot[source] = tot.get(source, 0) + count
    _XT.clear()
    _XT.update(tot)
    _calibrate(out)
    if not compact:
        for x in out:
            finish_row(x)
    return out


def finish_row(x):
    """Allocate derived fields only for the row being written by consuming builds."""
    x["alts"] = [{"src": a["src"], "id": a["id"]} for a in x.get("_alt_rows", [])]
    x["sites"] = [x["src"]] + [a["src"] for a in x.get("_alt_rows", [])]
    x["has_sub"] = _sub(x) or any(_sub(a) for a in x.get("_alt_rows", []))
    x["dur_min"] = _dur_min(x.get("duration"))
    x["created_day"] = _day(x.get("date")) or x.get("first")
    x["views_all"] = sum(m.get("views") or 0 for m in [x] + x.get("_alt_rows", []))
    x["x_rating"], x["x_rating_n"] = _rating(_parts(x))
    x["xheat"] = _heat(_counts(x))
    x["xscore"] = _xscore(x["xheat"], x["x_rating"])


# ---------- load ----------
_FILE = Path(os.environ.get("VIDEO_INDEX_FILE", "/tmp/video_index.json.gz"))
_idx = {"items": [], "by": {}, "streams": {}, "loaded": 0.0, "next": 0.0, "built": 0}
_lock = threading.Lock()


def load_data(data):
    items = prepare(data.get("items", {}))
    by = {}
    for x in items:
        by[x["uid"]] = x
        for a in x["alts"]:
            by[f"{a['src']}:{a['id']}"] = x
    _idx.update(items=items, by=by, streams=data.get("streams", {}), built=data.get("built", 0))


def _apply(data):
    load_data(data)
    _idx["loaded"] = time.time()
    return True


_remote = None   # the web app reads video_db (prebuilt SQLite); this JSON loader is only for tools/local runs


def index():
    """Legacy in-memory index (whole crawler JSON). Not used by the app any more: 50k+ items would not fit in 512 MB.
    Registered lazily so remote_data's warm-up never downloads it."""
    global _remote
    if _remote is None:
        _remote = remote_data.RemoteFile("video", "handoff/video/video_index.json.gz", str(_FILE),
                                         parse=remote_data.read_gzip_json, on_load=_apply, path_env="VIDEO_INDEX_PATH",
                                         check_env="VIDEO_INDEX_REFRESH", check_every=900)
    _remote.get()
    return _idx["items"]


def get(uid):
    index()
    return _idx["by"].get(uid)


def hanime_stream(vid, q="720"):
    index()
    s = _idx["streams"].get(str(vid)) or {}
    if s.get("exp", 0) < time.time() + 300:
        return {}
    return {k: v for k, v in s.items() if k != "exp" and str(v).startswith("https://vdownload.hembed.com/")}


# ---------- windows ----------
def _at(h, day, today, current):
    if day >= today:
        return current
    got = None
    for p in h or []:
        if p[0] <= day:
            got = p[1]
    return got


def window_views(x, rng, today):
    """views gained across all merged sources, or None if no source has history for the window."""
    if rng is None:
        return x["views_all"]
    start, end = rng
    tot, known = 0, False
    for m in [x] + x.get("_alt_rows", []):
        if not m.get("views"):
            continue
        h = [[p[0], p[1]] for p in m.get("h") or []]
        top = _at(h, end, today, m.get("views") or 0)
        cd = _day(m.get("date"))
        base = 0 if cd is not None and cd >= start else _at(h, start, today, m.get("views") or 0)
        if top is None or base is None:
            continue
        known = True
        tot += max(0, top - base)
    return tot if known else None


def window_votes(x, rng, today):
    j = x.get("js") or {}
    if not j.get("n"):
        return 0 if rng is not None else 0
    if rng is None:
        return j["n"]
    jh = x.get("jh") or []
    top = _at(jh, rng[1], today, j["n"])
    base = _at(jh, rng[0], today, j["n"])
    if top is None or base is None:
        return None
    return max(0, top - base)


def window_series(rec, hist, rng, today):
    n = (rec or {}).get("n") or 0
    if not n:
        return 0
    if rng is None:
        return n
    top, base = _at(hist, rng[1], today, n), _at(hist, rng[0], today, n)
    return None if top is None or base is None else max(0, top - base)


# ---------- search ----------
# merged site-wide sort keys (the short sort menu); per-source metrics stay for detail / power use
MERGED = {"score": "综合", "heat": "热度", "rating": "评分", "likes": "点赞", "favs": "收藏", "new": "最新"}
METRICS = ("score", "heat", "rating", "likes", "favs", "xscore", "xheat", "x_rating", "views", "src_likes", "javdb_rating", "javdb_votes", "fanza_rating", "fanza_votes",
           "hanime_like", "new",
           "site_likes", "site_favs", "site_rating", "site_rating_count")
SITE = {"site_likes", "site_favs", "site_rating", "site_rating_count"}
FACETS = ("tags", "actresses", "maker", "director", "author", "src", "cat", "chan", "dur", "has_sub")


def _hay(x):
    if "_hay" in x:
        return x["_hay"]
    return qnorm(" ".join([x.get("title") or "", x.get("jp_title") or "", x.get("code") or "", x.get("id") or "",
                              " ".join(x.get("actresses") or []), x.get("maker") or "", x.get("label") or "",
                              x.get("director") or "", " ".join(x.get("tags") or []), x.get("author") or ""]))


def _relevance_fields(x):
    rows = [x] + x.get("_alt_rows", [])
    x["_hay"] = qnorm(" ".join(" ".join([m.get("title") or "", m.get("localized_title") or "", m.get("jp_title") or "", m.get("code") or "", m.get("id") or "",
                                         " ".join(m.get("actresses") or []), m.get("maker") or "", m.get("label") or "",
                                         m.get("director") or "", " ".join(m.get("tags") or []), m.get("author") or ""])
                               for m in rows) + " " + " ".join(x.get("tags") or []))
    x["_title"] = " ".join(qnorm(m.get(field)) for m in rows for field in ("title", "localized_title", "jp_title"))
    people = set()
    for m in rows:
        people |= {qnorm(a) for a in m.get("actresses") or []}
        for k in ("maker", "director", "label", "author"):
            people |= {qnorm(v) for v in re.split(r"[,，、]", m.get(k) or "")}
    people.discard("")
    x["_people"] = people
    x["_codes"] = {m.get("code") for m in rows if m.get("code")}


def _variants(term):
    return [qnorm(v) for v in _SYN.get(term, [])] or [term]


def _bigram_hit(term, title):
    grams = [term[i:i + 2] for i in range(len(term) - 1)]
    return grams and sum(g in title for g in grams) / len(grams) >= 0.75


def relevance(x, qcode, phrase, terms):
    """0 番号 exact · 1 女优/厂牌/导演/上传者 exact · 2 title phrase · 3 all terms in title ·
    4 all terms anywhere (tags/desc/synonyms) · 5 fuzzy (bigram overlap) · None = no match."""
    if qcode and qcode in x["_codes"]:
        return 0
    if not terms:
        return None if qcode else 4
    short = [t for t in terms if textmatch.ascii_short(t)]
    if short and not textmatch.all_words([x.get("title"), " ".join(map(str, x.get("tags") or [])), x.get("orig")], short):
        return None
    if all(t in x["_people"] for t in terms):
        return 1
    if phrase and phrase in x["_title"]:
        return 2
    if all(any(v in x["_title"] for v in _variants(t)) for t in terms):
        return 3
    if all(any(v in x["_hay"] for v in _variants(t)) for t in terms):
        return 4
    if all(len(t) >= 3 and _bigram_hit(t, x["_title"]) for t in terms):
        return 5
    return None


def _fval(x, f):
    if f == "tags":
        return x.get("tags") or []
    if f == "actresses":
        return x.get("actresses") or []
    if f == "author":
        return [x["author"]] if x.get("author") else []
    if f in ("maker", "director"):
        return [v.strip() for v in (x.get(f) or "").split(",") if v.strip()]
    if f == "src":
        return x["sites"]
    if f == "cat":
        return [x.get("cat")] if x.get("cat") else []
    if f == "chan":
        return x.get("chan") or []
    if f == "dur":
        b = _dur_bucket(x["dur_min"])
        return [b] if b else []
    if f == "has_sub":
        return ["有中字"] if x.get("has_sub") else []
    return []


def search(q="", inc=(), exc=(), mode="loose", facets=None, window="all", metric="xscore", direction="desc",
           hide=(), only=None, page=1, size=24, items=None, social_data=None, now=None):
    items = index() if items is None else items
    now = int(time.time()) if now is None else now
    today = now // 86400
    rng = hg.window_range(window, today)
    metric = {"favorites": "favs", "quality": "rating"}.get(metric, metric)
    metric = metric if metric in METRICS else "score"
    words = [w for w in re.split(r"\s+", q or "") if w]
    pos = [w for w in words if not w.startswith("-")]
    terms = [qnorm(w) for w in pos if qnorm(w)]
    negs = [qnorm(w[1:]) for w in words if w.startswith("-") and qnorm(w[1:])]
    qcode = code_of(" ".join(pos)) if pos else ""
    if qcode and qnorm(qcode) == qnorm(" ".join(pos)).lstrip("0"):
        terms = []  # the whole query is a 番号: exact match only
    elif qcode and not re.fullmatch(r"[A-Za-z0-9 _-]+", " ".join(pos)):
        qcode = ""
    phrase = qnorm(" ".join(pos)) if len(terms) > 1 else (terms[0] if terms else "")
    rel = {}
    inc, exc = [ntag(t) for t in inc], {ntag(t) for t in exc}
    facets = {k: v for k, v in (facets or {}).items() if k in FACETS and v}
    hide = set(hide)
    only = set(only) if only is not None else None
    if metric in SITE or metric in ("rating", "likes", "favs"):
        social_data = social_snapshot() if social_data is None else social_data
    rows, missing = [], 0
    base = []
    for x in items:
        if x["uid"] in hide or (only is not None and x["uid"] not in only):
            continue
        tags = set(x.get("tags") or [])
        if inc and not all(t in tags for t in inc):
            continue
        if exc and (tags & exc or (mode == "strict" and not tags)):
            continue
        if terms or negs or qcode:
            if "_hay" not in x:
                _relevance_fields(x)
            if any(n in x["_hay"] for n in negs):
                continue
            if terms or qcode:
                r = relevance(x, qcode, phrase, terms)
                if r is None:
                    continue
                rel[x["uid"]] = r
        base.append(x)
    counts = {f: {} for f in FACETS}
    for x in base:
        # facet counts: each facet counted with all OTHER facets applied (live counts)
        fv = {f: _fval(x, f) for f in FACETS}
        ok = {f: (not facets.get(f)) or bool(set(fv[f]) & set(facets[f])) for f in FACETS}
        for f in FACETS:
            if all(ok[g] for g in FACETS if g != f):
                for v in fv[f]:
                    counts[f][v] = counts[f].get(v, 0) + 1
        if not all(ok.values()):
            continue
        val, wv = _metric(x, metric, rng, today, social_data, now)
        if val is None:
            if wv == "missing":
                missing += 1
            if x["uid"] not in rel:
                continue
            val, wv = None, None  # a search hit stays visible, after the ranked ones
        rows.append((val, x, wv))
    sign = -1 if direction != "asc" else 1
    live = set(_idx.get("streams") or {}) if items is _idx.get("items") else None
    dead = (lambda x: x["src"] == "hanime" and not x.get("_alt_rows") and x["id"] not in live) if live else (lambda x: False)
    rows.sort(key=lambda r: (rel.get(r[1]["uid"], 0), dead(r[1]), r[0] is None, sign * (r[0] or 0), -(r[1].get("xscore") or 0)))
    page = max(1, int(page))
    out = [dict(_card(x), value=v, window_value=wv, match=rel.get(x["uid"])) for v, x, wv in rows[(page - 1) * size: page * size]]
    fc = {f: sorted(c.items(), key=lambda p: -p[1])[:80] for f, c in counts.items()}
    return {"total": len(rows), "page": page, "size": size, "items": out, "facets": fc,
            "window": str(window), "metric": metric, "history_short": missing}


def _metric(x, metric, rng, today, social_data, now):
    if metric in ("score", "heat"):
        return _metric(x, "xscore" if metric == "score" else "xheat", rng, today, social_data, now)
    if metric in ("rating", "likes", "favs"):
        lk, fv, rs, rc = hg.site_window(social_data.get(x["uid"], {}), rng, now)
        if metric == "rating":
            base, bw = _metric(x, "x_rating", rng, today, social_data, now)
            if not rc:
                return base, bw
            # 本站★ (1-5) joins as one more calibrated source, same smoothing as 全网评分
            parts = _parts(x) if base is not None else []
            parts.append(("site", rs / rc * 2, rc))
            v, n = _rating(parts)
            return v, n
        src_v, src_w = _metric(x, "src_likes", rng, today, social_data, now) if metric == "likes" else (None, None)
        site_v = lk if metric == "likes" else fv
        tot = (src_v or 0) + (site_v or 0)
        if not tot:
            return None, src_w if src_w == "missing" else None
        return tot, tot
    if metric in SITE:
        lk, fv, rs, rc = hg.site_window(social_data.get(x["uid"], {}), rng, now)
        v = {"site_likes": lk, "site_favs": fv, "site_rating_count": rc}.get(metric, rc)
        if not v:
            return None, None
        if metric == "site_rating":
            mu, w = hg.RATING_PRIOR
            return round((rs + mu * w) / (rc + w), 3), rc
        return v, v
    if metric == "new":
        cd = x.get("created_day") or 0
        if rng is not None and not (rng[0] <= cd <= rng[1]):
            return None, None
        return cd, None
    wv = window_views(x, rng, today)
    vt = window_votes(x, rng, today)
    if metric == "views":
        if wv is None:
            return None, "missing"
        return (wv or None), wv
    if metric in ("fanza_rating", "fanza_votes"):
        f = x.get("fz") or {}
        fv = window_series(f, x.get("fh"), rng, today)
        if not f.get("n"):
            return None, None
        if fv is None:
            return None, "missing"
        if metric == "fanza_votes":
            return (fv or None), fv
        if rng is not None and not fv:
            return None, None
        return round((f["score"] * f["n"] + 3.6 * 10) / (f["n"] + 10), 3), fv
    if metric == "src_likes":
        lk = [m for m in [x] + x.get("_alt_rows", []) if m.get("likes")]
        if not lk:
            return None, None
        tot = 0
        for m in lk:
            g = window_series({"n": m["likes"]}, [[p[0], p[2]] for p in m.get("h") or [] if len(p) > 2], rng, today)
            if g is None:
                return None, "missing"
            tot += g
        return (tot or None), tot
    if metric == "javdb_votes":
        if vt is None:
            return None, "missing"
        return (vt or None), vt
    if metric == "javdb_rating":
        j = x.get("js") or {}
        if not j.get("n") or (rng is not None and not vt):
            return None, None
        return round((j["score"] * j["n"] + 3.8 * 10) / (j["n"] + 10), 3), vt
    if metric == "hanime_like":
        if x["src"] != "hanime" or not x.get("like_pct") or (rng is not None and not wv):
            return None, None
        return x["like_pct"], wv
    if metric == "x_rating":
        if x.get("x_rating") is None or (rng is not None and not (wv or vt)):
            return None, None
        return x["x_rating"], x.get("x_rating_n")
    c = {}
    if rng is None:
        c = _counts(x)
    else:
        if wv is None and vt is None:
            return None, "missing"
        for m in [x] + x.get("_alt_rows", []):
            if m.get("src") in ("kanav", "hanime", "pinse"):
                g = window_views(dict(m, _alt_rows=[], views_all=m.get("views") or 0), rng, today)
                if g:
                    c[m["src"]] = c.get(m["src"], 0) + g
        if vt:
            c["javdb"] = vt
        fv = window_series(x.get("fz"), x.get("fh"), rng, today)
        if fv:
            c["fanza"] = fv
    h = _heat(c)
    if not h:
        # 累计: sources without any counter (每日大赛/51CG/国产传媒) still list, after everything with data
        return (0, 0) if rng is None else (None, None)
    return (h if metric == "xheat" else _xscore(h, x.get("x_rating"))), h


def _cover(x):
    return vr.img(x.get("cover") or "") if "hembed" not in (x.get("cover") or "") else x["cover"]


def _card(x):
    j = x.get("js") or {}
    return {"uid": x["uid"], "src": x["src"], "id": x["id"], "title": x.get("title") or "", "code": x.get("code") or "",
            "cover": _cover(x), "duration": x.get("duration") or "", "date": x.get("date") or "",
            "tags": (x.get("tags") or [])[:12], "actresses": (x.get("actresses") or [])[:6], "maker": x.get("maker") or "",
            "cat": x.get("cat") or "", "sites": x["sites"], "alts": x["alts"], "has_sub": x["has_sub"],
            "views": x["views_all"], "like_pct": x.get("like_pct"), "javdb": j.get("score"), "javdb_n": j.get("n") or 0,
            "fanza": (x.get("fz") or {}).get("score"), "fanza_n": (x.get("fz") or {}).get("n") or 0,
            "author": x.get("author") or "",
            "x_rating": x.get("x_rating"), "x_rating_n": x.get("x_rating_n"), "xheat": x.get("xheat"),
            "xscore": x.get("xscore"), "vertical": bool(x.get("vertical")),
            "playable": x["src"] != "hanime" or bool(hanime_stream(x["id"]))}


def detail_card(x):
    c = _card(x)
    j = x.get("js") or {}
    br = []
    if j.get("n"):
        br.append({"src": "JavDB", "rating": j["score"], "scale": 5, "votes": j["n"],
                   "url": "https://javdb.com" + j["u"] if j.get("u") else ""})
    f = x.get("fz") or {}
    if f.get("n"):
        br.append({"src": "FANZA", "rating": f["score"], "scale": 5, "votes": f["n"],
                   "url": f"https://video.dmm.co.jp/av/content/?id={f['cid']}" if f.get("cid") else ""})
    for m in [x] + x.get("_alt_rows", []):
        br.append({"src": SRC_LABEL.get(m["src"], m["src"]), "views": m.get("views") or 0,
                   "like_pct": m.get("like_pct"), "id": m["id"], "s": m["src"]})
    c |= {"breakdown": br, "director": x.get("director") or "", "label": x.get("label") or "",
          "jp_title": x.get("jp_title") or "", "localized_title": x.get("localized_title") or "", "desc": x.get("desc") or ""}
    return c


def tag_counts():
    c = {}
    for x in index():
        for t in x.get("tags") or []:
            c[t] = c.get(t, 0) + 1
    return sorted(c.items(), key=lambda p: -p[1])


# ---------- site-own 点赞 / 收藏 / 评价 (users/video_social.json) ----------
SOCIAL_FILE = "video_social.json"
_social = {"data": None, "sha": None}
_social_lock = threading.Lock()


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


def social(uid_item, user=None, data=None):
    return hg.social(uid_item, user, data=social_snapshot() if data is None else data)


def toggle(uid_item, user, kind, on, now=None):
    with _social_lock:
        m = _social_load().setdefault(uid_item, {}).setdefault(kind, {})
        if on:
            m.setdefault(user, int(now or time.time()))
        else:
            m.pop(user, None)
        _social_save(f"video {kind}")
    return social(uid_item, user)


def rate(uid_item, user, stars, now=None):
    with _social_lock:
        m = _social_load().setdefault(uid_item, {}).setdefault("rate", {})
        if stars:
            m[user] = [max(1, min(5, int(stars))), int(now or time.time())]
        else:
            m.pop(user, None)
        _social_save("video rating")
    return social(uid_item, user)


def mine(user, kind):
    return [k for k, v in social_snapshot().items() if user in v.get(kind, {})]
