"""Build-only inferred tags and recommendations. Native rows/labels/ad are immutable."""
import collections
import hashlib
import heapq
import json
import math
from pathlib import Path
import re
import sqlite3
import time

from opencc import OpenCC

SIMPLIFY = OpenCC('t2s').convert
SERIES_RELATIONS = {'PREQUEL', 'SEQUEL', 'PARENT', 'SIDE_STORY', 'SPIN_OFF', 'ALTERNATIVE', 'SUMMARY', 'COMPILATION', 'ADAPTATION'}


def norm(value):
    return re.sub(r'[\W_]+', '', SIMPLIFY(value or '').casefold())


class UnionFind:
    def __init__(self): self.parent = {}
    def find(self, value):
        self.parent.setdefault(value, value)
        root = value
        while self.parent[root] != root: root = self.parent[root]
        while self.parent[value] != value:
            parent = self.parent[value]
            self.parent[value] = root
            value = parent
        return root
    def union(self, first, second): self.parent[self.find(first)] = self.find(second)


def load_mapping(path, native_tags):
    raw = Path(path).read_bytes(); data = json.loads(raw)
    if data.get('approved') is not True:
        raise ValueError('External-word mapping requires user confirmation before inference/build')
    mapping = {}
    for row in data.get('mappings', []):
        tags = tuple(dict.fromkeys(row.get('tags') or []))
        unknown = set(tags) - set(native_tags)
        if unknown: raise ValueError('Mapping contains non-Copy labels: ' + ','.join(sorted(unknown)))
        key = row['source'], row['kind'], row['word']
        if key in mapping: raise ValueError('Duplicate external mapping word: ' + repr(key))
        if tags: mapping[key] = tags
    return mapping, hashlib.sha256(raw).hexdigest()


def evidence(item, provider, mapping):
    out = collections.defaultdict(list)
    fields = [('genre', word, None) for word in item.get('genres') or []] if provider == 'al' else []
    for tag in item.get('tags') or []:
        value = int(tag.get('rank' if provider == 'al' else 'count') or 0)
        if value >= (60 if provider == 'al' else 3): fields.append(('tag', tag['name'], value))
    for kind, word, value in fields:
        for target in mapping.get((provider, kind, word), ()):
            out[target].append({'provider': provider, 'kind': kind, 'word': word, 'value': value,
                                'media_id': item['id'], 'source': 'inferred'})
    return dict(out)


def _series_keys(work):
    keys = set()
    for title in [work['t'], *work['al']]:
        stem = re.sub(r'(?:第[0-9一二三四五六七八九十百]+[部卷季章]|[前外后後续續]传|番外篇?|续篇|續篇|\b(?:part|vol(?:ume)?|season)\s*\d+).*$', '', title, flags=re.I)
        key = norm(stem)
        if len(key) >= 4:
            keys.update((author, key) for author in work['authors'])
    return keys


def _feature_rows(con):
    works = []
    for pid, title, authors, tags, aliases, rt, popular in con.execute('SELECT id,t,au,tg,al,rt,p FROM w ORDER BY id'):
        work = {'id': pid, 't': title or '', 'authors': frozenset(n for n in (norm(x) for x in json.loads(authors or '[]') if x) if n),
                'native': frozenset(json.loads(tags or '[]')), 'al': json.loads(aliases or '[]'), 'rt': json.loads(rt or '{}'),
                'popular': popular or 0, 'inferred': {}, 'bgm_tags': frozenset(), 'recommendations': []}
        works.append(work)
    return works


def build(db_path, cache_path, mapping_path, *, per_work=20, progress=None):
    started = time.monotonic()
    con = sqlite3.connect(db_path)
    con.execute('PRAGMA cache_size=-8192'); con.execute('PRAGMA temp_store=FILE')
    def native_digest():
        digest = hashlib.sha256()
        for row in con.execute('SELECT id,tg,ad FROM w ORDER BY id'):
            digest.update(json.dumps(row,ensure_ascii=False,separators=(',',':')).encode())
        return digest.hexdigest()
    native_sha = native_digest()
    works = _feature_rows(con)
    native_tags = sorted({t for work in works for t in work['native']})
    try:
        mapping, mapping_sha = load_mapping(mapping_path, native_tags)
    except Exception:
        con.close()
        raise
    by_external = {provider: collections.defaultdict(list) for provider in ('al', 'bgm')}
    by_id = {}
    for i, work in enumerate(works):
        by_id[work['id']] = i
        for provider in by_external:
            media_id = (work['rt'].get(provider) or {}).get('id')
            if media_id: by_external[provider][int(media_id)].append(i)
    series = UnionFind()
    cache = sqlite3.connect(f'file:{cache_path}?mode=ro', uri=True)
    for provider, media_id, raw in cache.execute('SELECT provider,id,data FROM external WHERE status=200'):
        if media_id not in by_external.get(provider, {}): continue
        item = json.loads(raw); item['id'] = media_id; hits = evidence(item, provider, mapping)
        if provider == 'bgm' and item.get('series_entry'):
            series.union('bgm:' + str(media_id), 'bgm:' + str(item['series_entry']))
        if provider == 'al':
            node = 'al:' + str(media_id)
            for edge in (item.get('relations') or {}).get('edges') or []:
                if edge.get('relationType') in SERIES_RELATIONS and (edge.get('node') or {}).get('id'):
                    series.union(node, 'al:' + str(edge['node']['id']))
            recs = sorted((x for x in (item.get('recommendations') or {}).get('nodes') or [] if (x.get('mediaRecommendation') or {}).get('id')),
                          key=lambda x: -(x.get('rating') or 0))[:25]
        for index in by_external[provider][media_id]:
            work = works[index]
            for tag, proofs in hits.items(): work['inferred'].setdefault(tag, []).extend(proofs)
            if provider == 'al': work['recommendations'] = recs
            else:
                work['bgm_tags'] = frozenset(norm(t['name']) for t in item.get('tags') or [] if int(t.get('count') or 0) >= 3)
    cache.close()
    author_index, bgm_index = collections.defaultdict(set), collections.defaultdict(set)
    family_index = {}
    for i, work in enumerate(works):
        work['tags'] = work['native'] | set(work['inferred'])
        work['series'] = {}
        for provider in ('al', 'bgm'):
            media_id = (work['rt'].get(provider) or {}).get('id')
            if media_id: work['series'][provider] = series.find(provider + ':' + str(media_id))
        for key in _series_keys(work):
            if key in family_index: series.union('work:' + work['id'], 'work:' + works[family_index[key]]['id'])
            else: family_index[key] = i
        for author in work['authors']: author_index[author].add(i)
        for tag in work['bgm_tags']: bgm_index[tag].add(i)
    for work in works: work['family'] = series.find('work:' + work['id'])
    con.executescript('''
      DROP TABLE IF EXISTS inferred_tag; DROP TABLE IF EXISTS tag_membership; DROP TABLE IF EXISTS similar;
      CREATE TABLE inferred_tag(work_id TEXT,tag TEXT,source TEXT NOT NULL CHECK(source='inferred'),evidence TEXT NOT NULL,PRIMARY KEY(work_id,tag));
      CREATE INDEX inferred_tag_label ON inferred_tag(tag,work_id);
      CREATE TABLE tag_membership(work_id TEXT,tag TEXT,native INTEGER,inferred INTEGER,PRIMARY KEY(work_id,tag));
      CREATE INDEX tag_membership_label ON tag_membership(tag,work_id,native);
      CREATE TABLE similar(work_id TEXT,rank INTEGER,other_id TEXT,source TEXT,score REAL,reason TEXT,PRIMARY KEY(work_id,rank)) WITHOUT ROWID;
    ''')
    membership, inferred_rows = [], []
    for work in works:
        for tag in sorted(work['tags']): membership.append((work['id'], tag, int(tag in work['native']), int(tag in work['inferred'])))
        for tag, proofs in sorted(work['inferred'].items()):
            inferred_rows.append((work['id'], tag, 'inferred', json.dumps(proofs, ensure_ascii=False, separators=(',', ':'))))
        if len(membership) >= 1000:
            con.executemany('INSERT INTO tag_membership VALUES(?,?,?,?)', membership); membership.clear()
            con.executemany('INSERT INTO inferred_tag VALUES(?,?,?,?)', inferred_rows); inferred_rows.clear()
    con.executemany('INSERT INTO tag_membership VALUES(?,?,?,?)', membership)
    con.executemany('INSERT INTO inferred_tag VALUES(?,?,?,?)', inferred_rows)
    del membership, inferred_rows
    labels = sorted({t for work in works for t in work['tags']}); positions = {t: i for i, t in enumerate(labels)}
    for work in works: work['mask'] = sum(1 << positions[t] for t in work['tags'])
    groups = collections.defaultdict(list)
    for i, work in enumerate(works): groups[work['mask']].append(i)
    for group in groups.values(): group.sort(key=lambda i: (works[i]['popular'], works[i]['id']), reverse=True)
    # Exact tag-only top pool: score each distinct label set once, then retain
    # only the best small set of rows. Author/Bangumi boosts are added separately.
    pools = {}
    for mask in groups:
        ordered = sorted((((mask & other).bit_count() / (mask | other).bit_count() if mask | other else 0,
                            works[indexes[0]]['popular'], other) for other, indexes in groups.items()), reverse=True)
        heap = []
        for score, popular, other in ordered:
            if len(heap) >= 128 and score < heap[0][0]: break
            if len(heap) >= 128 and score == heap[0][0] and popular < heap[0][1]: continue
            for i in groups[other][:128]:
                entry = (score, works[i]['popular'], works[i]['id'], i)
                if len(heap) < 128: heapq.heappush(heap, entry)
                elif entry > heap[0]: heapq.heapreplace(heap, entry)
                else: break
        pools[mask] = [row[3] for row in heap]
    def same_series(a, b):
        return a['id'] == b['id'] or a['family'] == b['family'] or any(a['series'].get(p) == b['series'].get(p) for p in a['series'] if p in b['series'])
    batch = []
    for number, work in enumerate(works, 1):
        picked, seen = [], set()
        for rec in work['recommendations']:
            for i in by_external['al'].get(int(rec['mediaRecommendation']['id']), ()):
                other = works[i]
                if i in seen or same_series(work, other): continue
                seen.add(i); picked.append((other['id'], 'anilist', float(rec.get('rating') or 0), 'AniList 用户推荐'))
                if len(picked) >= per_work: break
            if len(picked) >= per_work: break
        pool = set(pools[work['mask']])
        if sum(not same_series(work, works[i]) for i in pool) < per_work:
            pool.update(i for _, _, _, i in heapq.nlargest(128,
                        (((work['mask'] & other['mask']).bit_count() / (work['mask'] | other['mask']).bit_count() if work['mask'] | other['mask'] else 0,
                          other['popular'], other['id'], i) for i, other in enumerate(works) if not same_series(work, other))))
        for author in work['authors']: pool.update(author_index[author])
        for tag in work['bgm_tags']: pool.update(bgm_index[tag])
        scored = []
        for i in pool:
            other = works[i]
            if i in seen or same_series(work, other): continue
            shared = work['tags'] & other['tags']; union = work['tags'] | other['tags']
            common_author = bool(work['authors'] & other['authors'])
            bgm_common = work['bgm_tags'] & other['bgm_tags']; bgm_union = work['bgm_tags'] | other['bgm_tags']
            score = .65 * (len(shared) / len(union) if union else 0) + .25 * common_author + .10 * (len(bgm_common) / len(bgm_union) if bgm_union else 0)
            if common_author: reason = '同作者'
            elif shared: reason = '共同标签：' + '·'.join(sorted(shared)[:3])
            elif bgm_common: reason = 'Bangumi 共同标签：' + '·'.join(sorted(bgm_common)[:3])
            else: reason = '目录热度补足'
            scored.append((score, other['popular'], other['id'], reason))
        for score, _, pid, reason in heapq.nlargest(per_work - len(picked), scored):
            picked.append((pid, 'weighted' if score > 0 else 'fallback', score, reason))
        for rank, (pid, source, score, reason) in enumerate(picked, 1): batch.append((work['id'], rank, pid, source, round(score, 6), reason))
        if len(batch) >= 500:
            con.executemany('INSERT INTO similar VALUES(?,?,?,?,?,?)', batch); batch.clear()
        if progress and number % 1000 == 0: progress(number, len(works))
    con.executemany('INSERT INTO similar VALUES(?,?,?,?,?,?)', batch)
    if native_digest() != native_sha: raise RuntimeError('Native labels or ad changed during enrichment')
    result = {'native_sha256': native_sha, 'mapping_sha': mapping_sha, 'works': len(works), 'tag_labels': len(labels), 'native_tags': native_tags, 'similar_rows': con.execute('SELECT count(*) FROM similar').fetchone()[0],
              'inferred_pairs': con.execute('SELECT count(*) FROM inferred_tag').fetchone()[0], 'seconds': round(time.monotonic() - started, 2)}
    con.execute('INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)', ('enrichment', json.dumps(result)))
    con.commit(); con.execute('ANALYZE'); con.close()
    return result


def prepare(db_path, *, mapping_path=None, cache_path=None, data_loader=None):
    """Daily builder hook. A non-approved/missing mapping performs no inference."""
    import os
    import httpx
    import manga_external_metadata as metadata
    mapping_path = Path(mapping_path or os.environ.get('MANGA_TAG_MAPPING') or Path(__file__).with_name('manga_tag_mapping.json'))
    if not mapping_path.exists() or json.loads(mapping_path.read_text()).get('approved') is not True:
        return {'pending_mapping_confirmation': True}
    with sqlite3.connect(f'file:{db_path}?mode=ro', uri=True) as checked:
        allowed = {row[0] for row in checked.execute('SELECT DISTINCT j.value FROM w JOIN json_each(w.tg) j')}
    load_mapping(mapping_path, allowed)  # Reject mistakes before any source requests.
    cache_path = Path(cache_path or os.environ.get('MANGA_EXTERNAL_CACHE') or
                      ('/opt/crawl/cache/manga-external/cache.sqlite' if Path('/opt/crawl/cache/manga-external').exists()
                       else Path.home()/'.cache/mangaindex/manga-external.sqlite'))
    rows = metadata.catalog(db_path); con = metadata.open_cache(cache_path)
    for provider in ('al', 'bgm'):
        if not con.execute('SELECT 1 FROM external WHERE provider=? LIMIT 1', (provider,)).fetchone() and data_loader:
            payload, _ = data_loader('external/' + provider + '.json.gz')
            if payload:
                for item in payload.get('items', []): metadata.store(con, provider, item['id'], 200, item)
                for media_id in payload.get('unavailable', []): metadata.store(con, provider, media_id, 404)
                del payload
        with httpx.Client(timeout=40, headers={'User-Agent': metadata.USER_AGENT}) as client:
            result = metadata.collect(rows, con, provider, client)
        if result['requested'] and os.environ.get('DATA_TOKEN'):
            path = cache_path.with_name(provider + '.json.gz')
            metadata.export_cache(con, provider, path)
            metadata.publish(path, provider, os.environ.get('DATA_REPO', 'he5538847-star/mangaindex-data'))
    con.close(); del rows
    import gc, ctypes
    gc.collect()
    trim = getattr(ctypes.CDLL(None), 'malloc_trim', None)
    if trim is not None: trim(0)
    return build(db_path, cache_path, mapping_path, progress=lambda n, total: print('similar_build', n, total, flush=True))


def audit(db_path, destination, seed=20261207):
    """Human review exports; inference must already have an approved mapping."""
    import csv
    import random
    destination = Path(destination); destination.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    counts = []
    for tag, native, inferred, overlap, total in con.execute('SELECT tag,sum(native),sum(inferred),sum(native*inferred),count(*) FROM tag_membership GROUP BY tag ORDER BY tag'):
        counts.append(dict(tag=tag, original=native, inferred=inferred, overlap=overlap, added=inferred-overlap, merged=total))
    with (destination/'inferred-counts.csv').open('w', newline='', encoding='utf-8-sig') as file:
        writer=csv.DictWriter(file, fieldnames=['tag','original','inferred','overlap','added','merged']);writer.writeheader();writer.writerows(counts)
    def samples(tag, size):
        rows = con.execute('SELECT w.id,w.t,it.evidence FROM inferred_tag it JOIN w ON w.id=it.work_id JOIN tag_membership tm ON tm.work_id=it.work_id AND tm.tag=it.tag WHERE it.tag=? AND tm.native=0 ORDER BY w.id', (tag,)).fetchall()
        return [dict(tag=tag,id=pid,title=title,evidence=proof) for pid,title,proof in random.Random(str(seed)+tag).sample(rows,min(size,len(rows)))]
    for name, sample in [('jiecao-sample-30.csv', samples('节操',30)),('largest-5-tags-sample-50.csv',sum((samples(row['tag'],10) for row in sorted(counts,key=lambda row:(-row['added'],row['tag']))[:5]),[]))]:
        with (destination/name).open('w', newline='', encoding='utf-8-sig') as file:
            writer=csv.DictWriter(file, fieldnames=['tag','id','title','evidence']);writer.writeheader();writer.writerows(sample)
    with (destination/'wangguoleyuan-similar-20.csv').open('w', newline='', encoding='utf-8-sig') as file:
        writer=csv.writer(file);writer.writerow(['rank','id','title','source','reason','score'])
        writer.writerows(con.execute('SELECT s.rank,w.id,w.t,s.source,s.reason,s.score FROM similar s JOIN w ON w.id=s.other_id WHERE s.work_id=? ORDER BY s.rank LIMIT 20',('wangguoleyuan',)))
    con.close();return counts


if __name__=='__main__':
    import argparse
    import resource
    parser=argparse.ArgumentParser();parser.add_argument('--db',required=True);parser.add_argument('--cache',required=True);parser.add_argument('--mapping',required=True);parser.add_argument('--audit-dir')
    args=parser.parse_args()
    try:
        print(json.dumps(build(args.db,args.cache,args.mapping,progress=lambda n,total: print('similar_build',n,total,flush=True)),ensure_ascii=False),flush=True)
        if args.audit_dir:audit(args.db,args.audit_dir)
    finally:print('peak_rss_kib',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,flush=True)
