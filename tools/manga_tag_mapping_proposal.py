"""Export a review-only mapping draft from observed words; never labels catalog works."""
import argparse
import csv
import json
from pathlib import Path
import sqlite3
from opencc import OpenCC
import re
import html

simplify = OpenCC('t2s').convert

def key(word): return re.sub(r'[\W_]+', '', simplify(word).casefold())

ALIASES = {
 '节操': ['Ecchi','Nudity','Erotica','Erotic','Hentai','工口','福利','卖肉','卖肉向','后宫向卖肉','肉番','R15','R18','エロ','エッチ','お色気'],
 '后宫': ['Harem','后宫向','后宫向卖肉','ハーレム'],
 '爱情': ['Romance','恋爱','恋爱向','ラブコメ','恋愛'],
 '校园': ['School','学校','学园','学園','校园生活'],
 '百合': ['Yuri','Girls Love','GirlsLove','百合向','ガールズラブ'],
 '奇幻': ['Fantasy','幻想','ファンタジー'],
 '魔幻': ['Magic','魔法'],
 '欢乐向': ['Comedy','喜剧','コメディ'],
 '搞笑': ['Slapstick','ギャグ'],
 '冒险': ['Adventure','冒险向','冒険'],
 '科幻': ['Sci-Fi','Science Fiction','SF','サイエンスフィクション'],
 '生活': ['Slice of Life','日常','日常系','生活向'],
 '治愈': ['Iyashikei','治愈系','癒し'],
 '萌系': ['Moe','Cute Girls Doing Cute Things','CGDCT','萌','萌向'],
 '神鬼': ['Supernatural','Ghost','Ghosts','神怪','灵异','妖怪'],
 '悬疑': ['Mystery','ミステリー'],
 '惊悚': ['Thriller','スリラー'],
 '恐怖': ['Horror','ホラー'],
 '格斗': ['Martial Arts','格斗技','格鬥','武术'],
 '竞技': ['Sports','Sport','体育','运动','スポーツ'],
 '音乐舞蹈': ['Music','Dancing','Dance','音乐','舞蹈','音楽'],
 '职场': ['Workplace','Office','工作','職場','职场生活'],
 '侦探': ['Detective','侦探推理','探偵'],
 '美食': ['Cooking','Food','料理','グルメ'],
 '四格': ['4-koma','4koma','Four Panel','Four-panel','四コマ','4コマ'],
 '异世界': ['Isekai','異世界'],
 '穿越': ['Time Travel','时间旅行','时空穿越'],
 '转生': ['Reincarnation','転生','转生异世界'],
 '重生': ['重生流'],
 '性转换': ['Gender Bending','Gender Swap','Gender Bender','性转','性轉換','性転換','TSF'],
 '机战': ['Mecha','巨大机器人','机器人','ロボット'],
 '战争': ['War','Military','军事','戦争'],
 '历史': ['Historical','History','歴史'],
 '都市': ['Urban','都市生活'],
 '生存': ['Survival','Battle Royale','大逃杀','生存游戏'],
 '武侠': ['Wuxia','武俠'],
 '仙侠': ['Cultivation','Xianxia','修仙'],
 '励志': ['Inspirational','成长励志'],
 '东方': ['Touhou','Touhou Project','东方Project','东方project','東方Project'],
 '舰娘': ['Kantai Collection','KanColle','舰队Collection','艦これ'],
 'FATE': ['Fate','Fate系列','Fate Series'],
 'LoveLive': ['Love Live','ラブライブ','LoveLive系列'],
 '宅系': ['Otaku Culture','御宅','宅文化'],
 'TL': ['Teens Love','ティーンズラブ'],
}
REVIEW = {
 'Action': (['格斗','热血'], 'Action 不一定是格斗或热血，需人工指定'),
 'Drama': (['生活'], 'Drama 范围很广，没有直接对等的拷贝标签'),
 'Psychological': (['悬疑'], '心理题材不一定是悬疑，需人工指定'),
 'Crossdressing': (['伪娘'], 'Crossdressing 不区分角色性别，不能直接等同伪娘'),
 'Gore': (['惊悚','恐怖'], '血腥不必然等于惊悚或恐怖'),
 'Ero Guro': (['节操','惊悚'], '色情猎奇组合词，请确认目标标签'),
 '猎奇': (['惊悚'], '猎奇并非都属于惊悚'),
 'Full Color': (['彩色'], '版本属性：外站全彩条目未必与当前拷贝版本一致'),
 'Uncensored': (['无修正'], '版本属性：不能只凭作品层面元数据确认当前版本'),
 'Light Novel': (['轻小说'], '需区分轻小说本体与漫画改编'),
 'Webtoon': (['长条'], '需确认当前拷贝采用的排版版本'),
 'Type-Moon': (['FATE'], '型月还包含非 Fate 作品'),
}


def propose(vocabulary, catalog, destination):
    destination=Path(destination);destination.mkdir(parents=True,exist_ok=True)
    con=sqlite3.connect(f'file:{catalog}?mode=ro',uri=True)
    counts=dict(con.execute('SELECT j.value,count(*) FROM w JOIN json_each(w.tg) j GROUP BY j.value'));con.close()
    aliases={key(t):{t} for t in counts}
    for target, words in ALIASES.items():
        if target not in counts:continue
        for word in words:aliases.setdefault(key(word),set()).add(target)
    uncertain={key(word):(targets,note) for word,(targets,note) in REVIEW.items()}
    rows=[];mappings=[]
    with open(vocabulary,encoding='utf-8-sig') as file:
        for row in csv.DictReader(file):
            word=row['word']; normalized=key(word);targets=sorted(aliases.get(normalized,()))
            candidates,note=uncertain.get(normalized,([],''))
            if normalized in uncertain:
                targets=[];state='需确认'
            elif targets:
                state='建议映射';note='明确词义对照；仍需整表确认后才启用'
            else:
                state='不映射';note='没有可靠的固定标签对照；保留原标签'
            rows.append(dict(source=row['source'],kind=row['kind'],external_word=word,subjects=row['subjects'],catalog_works=row['catalog_works'],qualified_catalog_works=row['qualified_catalog_works'],copy_tags=' / '.join(targets),review_candidates=' / '.join(t for t in candidates if t in counts),state=state,note=note))
            mappings.append(dict(source=row['source'],kind=row['kind'],word=word,tags=targets,proposal_candidates=[t for t in candidates if t in counts],note=note))
    with (destination/'external-to-copy-mapping.csv').open('w',newline='',encoding='utf-8-sig') as file:
        writer=csv.DictWriter(file,fieldnames=list(rows[0]) if rows else ['source','kind','external_word']);writer.writeheader();writer.writerows(rows)
    config={'version':1,'approved':False,'native_tags':sorted(counts),'rules':{'anilist_genre':'present','anilist_tag_rank_min':60,'bangumi_tag_votes_min':3},'mappings':mappings}
    (destination/'manga-tag-mapping.review.json').write_text(json.dumps(config,ensure_ascii=False,indent=2))
    lines=['# 外站词 → 拷贝固定标签：待确认映射','', '尚未启用推断。`需确认` 项默认不映射；年份、作者名、地区等没有对应固定标签的词不推断。完整词表（含未映射词）见 CSV。','', '| 拷贝标签 | 原作品数 | 建议映射的实际外站词 | 待确认候选词 |','|---|---:|---|---|']
    for tag in sorted(counts,key=lambda t:(-counts[t],t)):
        matched=[f"{r['source']}:{r['external_word']}（{r['qualified_catalog_works']}）" for r in rows if tag in r['copy_tags'].split(' / ')]
        ambiguous=[f"{r['source']}:{r['external_word']}" for r in rows if tag in r['review_candidates'].split(' / ')]
        clean=lambda value: html.escape(value).replace('|','\\|').replace('\n',' ')
        lines.append('| '+tag+' | '+str(counts[tag])+' | '+clean('、'.join(matched) or '暂无可靠对照')+' | '+clean('、'.join(ambiguous) or '—')+' |')
    lines+=['','括号数字为该外站词达到阈值的目录作品数，存在词间重叠，不能相加当作新增推断数。最终每标签新增数将在确认映射并应用后计算。']
    (destination/'mapping-review.md').write_text('\n'.join(lines))
    return {'external_words':len(rows),'native_labels':len(counts),'proposed_words':sum(bool(r['copy_tags']) for r in rows),'review_words':sum(r['state']=='需确认' for r in rows)}


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--vocabulary',required=True);p.add_argument('--catalog',required=True);p.add_argument('--output',required=True);a=p.parse_args();print(json.dumps(propose(a.vocabulary,a.catalog,a.output),ensure_ascii=False))
