"""Resumable external metadata cache; collection never applies inferred labels."""
import argparse
import base64
import collections
import csv
import gzip
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time

import httpx

ANILIST_QUERY = '''query($ids:[Int]){Page(perPage:50){media(id_in:$ids,type:MANGA){id genres tags{name rank} recommendations(perPage:25,sort:RATING_DESC){nodes{rating mediaRecommendation{id}}} relations{edges{relationType node{id}}}}}}'''
USER_AGENT = 'he5538847-star/MangaIndex metadata audit (github.com/he5538847-star)'


def catalog(path):
    if str(path).endswith(('.sqlite', '.db')):
        con = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
        try:
            return [{'id': pid, 'rt': json.loads(rt or '{}')} for pid, rt in con.execute('SELECT id,rt FROM w')]
        finally:
            con.close()
    with (gzip.open(path, 'rt') if str(path).endswith('.gz') else open(path)) as file:
        data = json.load(file)
    return data.get('items', []) if isinstance(data, dict) else data


def open_cache(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=60)
    con.executescript('PRAGMA journal_mode=WAL; PRAGMA cache_size=-2048; CREATE TABLE IF NOT EXISTS external(provider TEXT,id INTEGER,status INTEGER,data TEXT,checked INTEGER,error TEXT,PRIMARY KEY(provider,id));')
    return con


def store(con, provider, media_id, status, data=None, error=''):
    checked = int((data or {}).get('_checked') or time.time())
    con.execute('INSERT OR REPLACE INTO external VALUES(?,?,?,?,?,?)',
                (provider, media_id, status, json.dumps(data, ensure_ascii=False, separators=(',', ':')) if data is not None else None, checked, error))
    con.commit()


class LimitedClient:
    def __init__(self, provider, client, clock=time.monotonic, sleep=time.sleep):
        self.provider, self.client, self.clock, self.sleep = provider, client, clock, sleep
        self.gap = 1.05 if provider == 'bgm' else 2.2
        self.last = -1000000

    def request(self, method, url, **kwargs):
        for attempt in range(5):
            self.sleep(max(0, self.last + self.gap - self.clock()))
            self.last = self.clock()
            try:
                response = self.client.request(method, url, **kwargs)
            except httpx.HTTPError:
                if attempt == 4:
                    raise
                self.sleep(min(60, 2 ** attempt * 3))
                continue
            if response.status_code == 429:
                retry = response.headers.get('retry-after', '60')
                try: delay = float(retry)
                except ValueError:
                    from email.utils import parsedate_to_datetime
                    try: delay = parsedate_to_datetime(retry).timestamp() - time.time()
                    except (ValueError, TypeError): delay = 60
                self.sleep(max(1, delay))
                continue
            if response.status_code >= 500 and attempt < 4:
                self.sleep(min(60, 2 ** attempt * 3))
                continue
            if self.provider == 'al' and response.headers.get('x-ratelimit-remaining') == '0':
                reset = response.headers.get('x-ratelimit-reset', '')
                self.sleep(max(1, int(reset) - int(time.time()) + 1) if reset.isdigit() else 60)
            return response
        raise RuntimeError('rate limit retry budget exhausted')


def collect(rows, con, provider, client, limit=None):
    ids = sorted({int((x.get('rt') or {}).get(provider, {}).get('id')) for x in rows if (x.get('rt') or {}).get(provider, {}).get('id')})
    # Bangumi is fetched only when absent. AniList recommendations may refresh
    # once daily; keep their original fetched timestamp when importing a cache.
    cutoff = int(time.time()) - int(os.environ.get('MANGA_AL_CACHE_MAX_AGE', '86400')) if provider == 'al' else 0
    cached = {r[0] for r in con.execute('SELECT id FROM external WHERE provider=? AND status IN (200,404) AND checked>=?', (provider, cutoff))}
    todo = [media_id for media_id in ids if media_id not in cached]
    if limit is not None:
        todo = todo[:limit]
    api = LimitedClient(provider, client)
    print(json.dumps({'provider': provider, 'unique_ids': len(ids), 'cached': len(cached), 'missing': len(todo)}), flush=True)
    if provider == 'bgm':
        for n, media_id in enumerate(todo, 1):
            try:
                r = api.request('GET', f'https://api.bgm.tv/v0/subjects/{media_id}')
                if r.status_code == 200:
                    item = r.json()
                    compact = {k: item.get(k) for k in ('name', 'name_cn', 'tags', 'series', 'series_entry')}
                    compact['id'] = media_id
                    store(con, provider, media_id, 200, compact)
                else:
                    store(con, provider, media_id, r.status_code, error='HTTP ' + str(r.status_code))
                    if r.status_code in (401, 403):
                        raise RuntimeError(f'Bangumi access blocked HTTP {r.status_code}')
            except (httpx.HTTPError, ValueError) as exc:
                store(con, provider, media_id, 0, error=type(exc).__name__)
            if n % 50 == 0 or n == len(todo):
                print(json.dumps({'provider': provider, 'completed': n, 'remaining': len(todo) - n}), flush=True)
    else:
        for offset in range(0, len(todo), 50):
            batch = todo[offset:offset + 50]
            r = api.request('POST', 'https://graphql.anilist.co', json={'query': ANILIST_QUERY, 'variables': {'ids': batch}})
            r.raise_for_status()
            body = r.json()
            if body.get('errors'):
                raise RuntimeError(json.dumps(body['errors'], ensure_ascii=False))
            media = ((body.get('data') or {}).get('Page') or {}).get('media') or []
            found = {int(item['id']): item for item in media}
            for media_id in batch:
                store(con, provider, media_id, 200 if media_id in found else 404, found.get(media_id))
            print(json.dumps({'provider': provider, 'completed': min(offset + 50, len(todo)), 'remaining': max(0, len(todo) - offset - 50)}), flush=True)
    return {'provider': provider, 'requested': len(todo), 'available': con.execute('SELECT count(*) FROM external WHERE provider=? AND status=200', (provider,)).fetchone()[0]}


def export_cache(con, provider, path):
    with gzip.open(path, 'wt') as file:
        file.write('{"version":2,"provider":' + json.dumps(provider) + ',"items":[')
        first = True
        for media_id, data, checked in con.execute('SELECT id,data,checked FROM external WHERE provider=? AND status=200 ORDER BY id', (provider,)):
            if not first:
                file.write(',')
            first = False
            item = json.loads(data)
            item['id'] = media_id
            item['_checked'] = checked
            json.dump(item, file, ensure_ascii=False, separators=(',', ':'))
        file.write('],"unavailable":' + json.dumps([r[0] for r in con.execute('SELECT id FROM external WHERE provider=? AND status=404 ORDER BY id', (provider,))]) + '}')


def import_cache(con, path):
    with gzip.open(path, 'rt') as file:
        data = json.load(file)
    for item in data['items']:
        store(con, data['provider'], item['id'], 200, item)
    for media_id in data.get('unavailable', []):
        store(con, data['provider'], media_id, 404)


def frequencies(con, rows, path):
    counts = collections.Counter()
    for x in rows:
        for provider in ('al', 'bgm'):
            media_id = ((x.get('rt') or {}).get(provider) or {}).get('id')
            if media_id:
                counts[provider, int(media_id)] += 1
    words = {}
    for provider, media_id, raw in con.execute('SELECT provider,id,data FROM external WHERE status=200'):
        if not counts[provider, media_id]: continue
        item = json.loads(raw)
        fields = [('genre', word, True, 0) for word in item.get('genres') or []] if provider == 'al' else []
        for tag in item.get('tags') or []:
            value = int(tag.get('rank' if provider == 'al' else 'count') or 0)
            fields.append(('tag', tag['name'], value >= (60 if provider == 'al' else 3), value))
        for kind, word, qualified, value in fields:
            key = provider, kind, word
            record = words.setdefault(key, [0, 0, 0, 0, 0])
            record[0] += 1
            record[1] += counts[provider, media_id]
            record[2] += bool(qualified)
            record[3] += counts[provider, media_id] if qualified else 0
            record[4] += value
    with open(path, 'w', newline='', encoding='utf-8-sig') as file:
        writer = csv.writer(file)
        writer.writerow(['source', 'kind', 'word', 'subjects', 'catalog_works', 'qualified_subjects', 'qualified_catalog_works', 'rank_or_votes_sum'])
        for key, values in sorted(words.items(), key=lambda p: (p[0][0], p[0][1], -p[1][1], p[0][2])):
            writer.writerow([*key, *values])
    return len(words)


def publish(path, provider, repo):
    token = os.environ['DATA_TOKEN']
    url = f'https://api.github.com/repos/{repo}/contents/handoff/manga_main/external/{provider}.json.gz'
    headers = {'Authorization': 'Bearer ' + token, 'Accept': 'application/vnd.github+json'}
    with httpx.Client(timeout=120, headers=headers) as client:
        old = client.get(url)
        body = {'message': f'manga external {provider} metadata cache', 'content': base64.b64encode(Path(path).read_bytes()).decode()}
        if old.status_code == 200:
            body['sha'] = old.json()['sha']
        elif old.status_code != 404:
            old.raise_for_status()
        response = client.put(url, json=body)
        response.raise_for_status()
        print('published_cache', provider, response.json()['commit']['sha'], flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--catalog', required=True)
    parser.add_argument('--cache', required=True)
    parser.add_argument('--provider', choices=['al', 'bgm'])
    parser.add_argument('--limit', type=int)
    parser.add_argument('--import-cache')
    parser.add_argument('--export-cache')
    parser.add_argument('--frequencies')
    parser.add_argument('--publish-repo')
    args = parser.parse_args()
    rows = catalog(args.catalog)
    con = open_cache(args.cache)
    if args.import_cache:
        import_cache(con, args.import_cache)
    if args.provider:
        with httpx.Client(timeout=40, headers={'User-Agent': USER_AGENT}) as client:
            print('collection_result', json.dumps(collect(rows, con, args.provider, client, args.limit)), flush=True)
    if args.export_cache:
        export_cache(con, args.provider, args.export_cache)
        if args.publish_repo:
            publish(args.export_cache, args.provider, args.publish_repo)
    if args.frequencies:
        print('vocabulary_words', frequencies(con, rows, args.frequencies), flush=True)


if __name__ == '__main__':
    main()
