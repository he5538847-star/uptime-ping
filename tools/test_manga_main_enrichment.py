import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import manga_external_metadata as cache
import manga_main_enrichment as feature


def database(path, rows):
    con=sqlite3.connect(path)
    con.executescript('CREATE TABLE w(id TEXT PRIMARY KEY,t TEXT,au TEXT,tg TEXT,al TEXT,rt TEXT,p INTEGER,ad INTEGER); CREATE TABLE meta(k TEXT PRIMARY KEY,v TEXT);')
    con.executemany('INSERT INTO w VALUES(?,?,?,?,?,?,?,?)', ((x['id'],x.get('t',x['id']),json.dumps(x.get('au',[])),json.dumps(x.get('tg',[])),json.dumps(x.get('al',[])),json.dumps(x.get('rt',{})),x.get('p',0),x.get('ad',0)) for x in rows))
    con.commit();con.close()


class EnrichmentTest(unittest.TestCase):
    def test_thresholds_provenance_overlap_and_immutable_native_rows(self):
        with tempfile.TemporaryDirectory() as root:
            db=Path(root)/'works.sqlite';external=Path(root)/'cache.sqlite';config=Path(root)/'map.json'
            rows=[{'id':'native','tg':['节操'],'rt':{'al':{'id':1}},'ad':1}, {'id':'added','tg':['校园'],'rt':{'al':{'id':2},'bgm':{'id':3}}}, {'id':'low','tg':[],'rt':{'al':{'id':4},'bgm':{'id':5}}}]
            database(db,rows);con=sqlite3.connect(db);before=con.execute('SELECT * FROM w ORDER BY id').fetchall();con.close()
            ext=cache.open_cache(external)
            for pid,genres,tags in [(1,['Ecchi'],[]),(2,[],[{'name':'Nudity','rank':60}]),(4,[],[{'name':'Nudity','rank':59}])]:cache.store(ext,'al',pid,200,{'id':pid,'genres':genres,'tags':tags})
            for pid,votes in [(3,3),(5,2)]:cache.store(ext,'bgm',pid,200,{'id':pid,'tags':[{'name':'卖肉','count':votes}]})
            ext.close()
            config.write_text(json.dumps({'approved':True,'mappings':[{'source':'al','kind':'genre','word':'Ecchi','tags':['节操']},{'source':'al','kind':'tag','word':'Nudity','tags':['节操']},{'source':'bgm','kind':'tag','word':'卖肉','tags':['节操']}]}))
            feature.build(db,external,config)
            con=sqlite3.connect(db)
            self.assertEqual(before,con.execute('SELECT * FROM w ORDER BY id').fetchall())
            self.assertEqual(con.execute("SELECT sum(native),sum(inferred*(1-native)),sum(native*inferred),count(*) FROM tag_membership WHERE tag='节操'").fetchone(),(1,1,1,2))
            self.assertEqual(con.execute("SELECT work_id,source FROM inferred_tag ORDER BY work_id").fetchall(),[('added','inferred'),('native','inferred')])
            proofs=json.loads(con.execute("SELECT evidence FROM inferred_tag WHERE work_id='added'").fetchone()[0]);self.assertEqual({p['provider'] for p in proofs},{'al','bgm'})
            self.assertTrue(all(p['source']=='inferred' for p in proofs));con.close()

    def test_no_inference_before_approval_or_unknown_target(self):
        with tempfile.TemporaryDirectory() as root:
            config=Path(root)/'map.json'
            config.write_text(json.dumps({'approved':False,'mappings':[]}))
            with self.assertRaisesRegex(ValueError,'confirmation'):feature.load_mapping(config,{'节操'})
            config.write_text(json.dumps({'approved':True,'mappings':[{'source':'al','kind':'genre','word':'Ecchi','tags':['invented']}]}))
            with self.assertRaisesRegex(ValueError,'non-Copy'):feature.load_mapping(config,{'节操'})

    def test_unapproved_builder_hook_does_not_read_catalog_or_call_external_apis(self):
        with tempfile.TemporaryDirectory() as root:
            config=Path(root)/'map.json';config.write_text(json.dumps({'approved':False,'mappings':[]}))
            with patch.object(cache,'collect',side_effect=AssertionError('must wait for approval')):
                result=feature.prepare(Path(root)/'not-created.sqlite',mapping_path=config,cache_path=Path(root)/'cache.sqlite')
            self.assertEqual(result,{'pending_mapping_confirmation':True})
            self.assertFalse((Path(root)/'not-created.sqlite').exists())
            self.assertFalse((Path(root)/'cache.sqlite').exists())

    def test_anilist_priority_unmapped_dropped_series_excluded_and_author_outside_pool(self):
        with tempfile.TemporaryDirectory() as root:
            db=Path(root)/'works.sqlite';external=Path(root)/'cache.sqlite';config=Path(root)/'map.json'
            rows=[{'id':'target','t':'Original','au':['A'],'tg':['节操'],'rt':{'al':{'id':1}}}, {'id':'sequel','t':'Sequel','au':['A'],'tg':['节操'],'rt':{'al':{'id':2}},'p':999999}, {'id':'alrec','t':'Recommended','tg':['校园'],'rt':{'al':{'id':3}}}, {'id':'author','t':'Another story','au':['A'],'tg':['节操'],'p':-1}]
            rows += [{'id':f'other{i:03}','t':f'Unrelated {i}','tg':['节操'],'p':1000-i} for i in range(200)]
            database(db,rows);ext=cache.open_cache(external)
            cache.store(ext,'al',1,200,{'id':1,'relations':{'edges':[{'relationType':'SEQUEL','node':{'id':2}}]},'recommendations':{'nodes':[{'rating':100,'mediaRecommendation':{'id':2}},{'rating':90,'mediaRecommendation':{'id':999}},{'rating':80,'mediaRecommendation':{'id':3}}]}});ext.close()
            config.write_text(json.dumps({'approved':True,'mappings':[]}));feature.build(db,external,config)
            con=sqlite3.connect(db);ranking=con.execute("SELECT other_id,source,reason FROM similar WHERE work_id='target' ORDER BY rank").fetchall();con.close()
            self.assertEqual(len(ranking),20);self.assertEqual(ranking[0],('alrec','anilist','AniList 用户推荐'))
            self.assertEqual(ranking[1],('author','weighted','同作者'))
            self.assertNotIn('target',[x[0] for x in ranking]);self.assertNotIn('sequel',[x[0] for x in ranking]);self.assertEqual(len({x[0] for x in ranking}),20)


if __name__=='__main__':unittest.main()
