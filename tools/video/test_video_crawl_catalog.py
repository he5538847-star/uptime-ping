import unittest
from unittest.mock import patch
import os
import httpx
import video_crawl as c


class CatalogRecoveryTest(unittest.TestCase):
    def run_pages(self, pages, cursor=None):
        cursor = cursor if cursor is not None else {"p": 7, "done": False}
        cursors = {"missav:new": cursor}
        def fetch(p):
            value = pages[min(p-7, len(pages)-1)]
            if isinstance(value, Exception): raise value
            return value
        ch = {"id":"missav", "src":"missav", "cat":"日本", "name":"MissAV"}
        with patch.object(c, '_pagers', return_value=[('missav:new','missav',True,fetch,ch,None)]), \
             patch.object(c, 'over', return_value=False), patch.object(c.time,'sleep'), \
             patch.dict(os.environ, {'LIST_PAGES':'0','BACKFILL_PAGES':'6'}):
            c.crawl_lists({}, cursors)
        return cursor

    def test_repeated_nonempty_pages_do_not_finish_catalog(self):
        item = {'src':'missav','id':'abc-001','title':'ABC-001'}
        row = self.run_pages([[item]])
        self.assertFalse(row['done'])
        self.assertEqual(row['last_error']['kind'], 'repeated_nonempty_page')

    def test_only_three_real_empty_pages_finish_catalog(self):
        row = self.run_pages([[],[],[]])
        self.assertTrue(row['done']);self.assertEqual(row['p'],9)
        self.assertEqual(row['done_reason'],'three_empty_pages')

    def test_filtered_empty_page_is_not_raw_empty(self):
        row = self.run_pages([c.CatalogPage({'items':[], 'raw_count':12})])
        self.assertFalse(row['done']);self.assertEqual(row['empty'],0)

    def test_legacy_repeat_done_reopens_and_timeout_keeps_cursor(self):
        row = self.run_pages([httpx.ReadTimeout('secret URL must not appear')], {'p':7,'done':True,'end':7})
        self.assertFalse(row['done']);self.assertEqual(row['p'],7)
        self.assertEqual(row['last_error']['kind'],'ReadTimeout')
        self.assertNotIn('secret',str(row))

    def test_untagged_detail_precedes_existing_description(self):
        rows = {'a':{'src':'missav','id':'a','title':'a','desc':'already has description'},
                'b':{'src':'missav','id':'b','title':'b','tags':['a']}}
        calls=[]
        def detail(src, vid):
            calls.append(vid);return {'title':vid,'tags':['tag']}
        with patch.object(c,'_raw_detail',side_effect=detail),patch.object(c,'over',return_value=False), \
             patch.dict(os.environ,{'DETAIL_CAP':'1'}):c.details(rows,{})
        self.assertEqual(calls,['a'])

    def test_total_budget_counts_published_works_not_source_aliases(self):
        import video_index as vi
        rows={
            'missav:abc-001':{'src':'missav','id':'abc-001','code':'ABC-001','title':'ABC-001'},
            'kanav:1':{'src':'kanav','id':'1','code':'ABC-001','title':'ABC-001'},
            'mrds:1':{'src':'mrds','id':'1','title':'这是一个足够长的共同标题'},
            'cg51:1':{'src':'cg51','id':'1','title':'这是一个足够长的共同标题'},
        }
        self.assertEqual(c.CatalogBudget(rows).count,len(vi.prepare(rows)))
        budget=c.CatalogBudget(rows)
        budget.add({'src':'missav','id':'abc-002','code':'ABC-002','title':'ABC-002'})
        self.assertEqual(budget.count,len(vi.prepare(rows))+1)

    def test_streamed_loader_preserves_lists_and_filter_inputs(self):
        import io,gzip,json,video_index as vi
        original={'items':{'cg51:1':{'src':'cg51','id':'1','title':'ordinary','tags':['吃瓜'],'actresses':['name'],'chan':['cg51-gcjq']},'missav:abc-001':{'src':'missav','id':'abc-001','title':'ABC-001','tags':['制服'],'actresses':['A','B'],'chan':['missav'],'h':[[20000,42,5],[20001,45,5]]}}}
        loaded=c._load_state(io.BytesIO(gzip.compress(json.dumps(original).encode())))
        self.assertEqual(json.loads(json.dumps(loaded)),original)
        self.assertFalse(vi.allowed(loaded['items']['cg51:1']))
        self.assertEqual(loaded['items']['missav:abc-001']['tags'],['制服'])

    def test_consuming_build_keeps_existing_policy_and_cardinality(self):
        import video_db as db, tempfile, pathlib
        rows={'missav:abc-001':{'src':'missav','id':'abc-001','title':'ABC-001','tags':['制服']},'cg51:bad':{'src':'cg51','id':'bad','title':'ordinary','tags':['吃瓜']}}
        import video_index as vi
        expected=len(vi.prepare(rows))
        with tempfile.TemporaryDirectory() as tmp:
            result=db.build(rows,pathlib.Path(tmp)/'catalog.sqlite',consume=True)
        self.assertEqual(result['items'],expected)
        self.assertEqual(rows,{})

    def test_consuming_build_is_sql_equivalent_to_regular_build(self):
        import video_db as db, tempfile, pathlib, sqlite3, copy
        rows={'missav:abc-001':{'src':'missav','id':'abc-001','title':'ABC-001','code':'ABC-001','tags':['制服'],'views':100,'h':[[20790,90,0],[20794,100,0]]},'kanav:1':{'src':'kanav','id':'1','title':'ABC-001','code':'ABC-001','tags':['丝袜'],'views':50,'chan':['kanav-1']},'cg51:bad':{'src':'cg51','id':'bad','title':'ordinary','tags':['吃瓜']},'hanime:2':{'src':'hanime','id':'2','title':'an independent long title','views':1000,'like_pct':95,'genre':'裏番','cat':'动漫'}}
        with tempfile.TemporaryDirectory() as tmp:
            paths=[pathlib.Path(tmp)/'normal.sqlite',pathlib.Path(tmp)/'consumed.sqlite']
            for consume,path in zip((False,True),paths):db.build(copy.deepcopy(rows),path,now=1796648836,consume=consume)
            cons=[sqlite3.connect(p) for p in paths]
            for table in ('v','f','m','alias','meta','inferred_tag'):
                self.assertEqual(sorted(cons[0].execute('SELECT * FROM '+table).fetchall()),sorted(cons[1].execute('SELECT * FROM '+table).fetchall()),table)
            for con in cons:con.close()

    def test_challenge_is_not_an_empty_catalog_page(self):
        import video_reader as reader
        with patch.object(reader,'missav_fetch',return_value='<title>MissAV Just a moment</title>cf-chl-test'):
            with self.assertRaises(reader.SourceError):reader.missav_search('', '', 'new', 99887)

    def test_invalid_crawl_mode_does_not_load_or_publish(self):
        with patch.dict(os.environ,{'VIDEO_CRAWL_MODE':'typo'}),patch.object(c,'load') as load:
            with self.assertRaises(ValueError):c.main()
            load.assert_not_called()

    def test_detail_errors_reach_status_without_sensitive_messages(self):
        rows={'a':{'src':'missav','id':'a','title':'ABC-001'}}
        with patch.dict(c.source_observations,{},clear=True),patch.object(c,'_raw_detail',side_effect=httpx.ReadTimeout('https://secret.example/?token=private')),patch.object(c,'over',return_value=False):
            c.details(rows,{})
            status=c.crawl_status(rows,{})
        error=status['sources']['missav']['last_error']
        self.assertEqual(error['kind'],'ReadTimeout')
        self.assertEqual(error['stage'],'detail')
        self.assertNotIn('private',str(status))
        self.assertNotIn('secret.example',str(status))

    def test_snapshot_reports_counts_and_unknown_success_honestly(self):
        with patch.dict(c.source_observations,{},clear=True):
            status=c.crawl_status({'a':{'src':'missav','tags':['x']},'b':{'src':'missav'}},{'missav:new':{'p':2012,'done':True}})
        row=status['sources']['missav']
        self.assertEqual(row['tagged_ratio'],.5);self.assertIsNone(row['last_success'])


if __name__=='__main__':unittest.main()
