import os
import unittest
from unittest.mock import patch
from starlette.applications import Starlette
from starlette.testclient import TestClient
import kis_watch
import kis_watch_rules as rules

def row(id='S-test',code='005930',price=1,op='ge'):
    return {'id':id,'code':code,'name':'test','op':op,'price':price}

class SyncTests(unittest.TestCase):
    def setUp(self):
        self.env=patch.dict(os.environ,{'KIS_WATCH_API_TOKEN':'x'*32},clear=False)
        self.env.start()
        self.client=TestClient(Starlette(routes=kis_watch.watch_routes()))
        self.h={'Authorization':'Bearer '+'x'*32}
        kis_watch._next_allowed=0
    def tearDown(self):self.env.stop()
    def test_validation(self):
        self.assertEqual(rules.normalize_rules({'schema_version':1,'rules':[]}),{})
        self.assertEqual(rules.normalize_rules({'schema_version':1,'rules':[row()]}),{'005930':[{'id':'S-test','op':'ge','price':1}]})
        for data in ([row(price=0)],[row(price=True)],[row(),row(id='other')],[row(),row(code='000660')],[row(id=str(i),code=f'{i:06}') for i in range(31)]):
            with self.assertRaises(ValueError):rules.normalize_rules({'schema_version':1,'rules':data})
    def test_auth(self):
        with patch.object(rules,'fetch_rules') as f:
            self.assertEqual(self.client.post('/watch/v1/sync',json={'market':'J'}).status_code,401)
            f.assert_not_called()
    def test_empty(self):
        with patch.object(rules,'fetch_rules',return_value={}),patch.object(kis_watch.kis_client,'multi_quote') as quote:
            res=self.client.post('/watch/v1/sync',json={'market':'NX'},headers=self.h)
            self.assertEqual(res.status_code,200);self.assertEqual(res.json()['quotes'],[]);quote.assert_not_called()
    def test_snapshot(self):
        data=rules.normalize_rules({'schema_version':1,'rules':[row()]})
        raw={'output':[{'inter_shrn_iscd':'005930','inter2_prpr':'100','inter_kor_isnm':'test'}],'retrieved_at':'test'}
        with patch.object(rules,'fetch_rules',return_value=data),patch.object(kis_watch.kis_client,'multi_quote',return_value=raw) as quote:
            res=self.client.post('/watch/v1/sync',json={'market':'NX'},headers=self.h)
            self.assertEqual(res.status_code,200);self.assertEqual(res.json()['watch_rules'],data);self.assertEqual(res.json()['quotes'][0]['price'],100);quote.assert_called_once_with(['005930'],'NX')
    def test_failure_closed(self):
        with patch.object(rules,'fetch_rules',side_effect=rules.RuleSourceError('secret-should-not-leak')),patch.object(kis_watch.kis_client,'multi_quote') as quote:
            res=self.client.post('/watch/v1/sync',json={'market':'J'},headers=self.h)
            self.assertEqual(res.status_code,503);self.assertNotIn('secret',res.text);quote.assert_not_called()
    def test_invalid_request(self):
        with patch.object(rules,'fetch_rules') as f:
            for p in ({'market':'UN'},{'market':'J','stock_codes':['005930']},{}):
                self.assertEqual(self.client.post('/watch/v1/sync',json=p,headers=self.h).status_code,400)
            f.assert_not_called()
if __name__=='__main__':unittest.main()
