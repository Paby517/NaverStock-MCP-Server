import unittest, os
from unittest.mock import patch
from datetime import datetime,timezone
from starlette.applications import Starlette
from starlette.testclient import TestClient
import mts_jobs as j
NOW=datetime(2026,12,26,tzinfo=timezone.utc)
def row(**kw):
    return dict(id="T1",type="watchlist_add",code="005930",name="삼성전자",expires_at="2026-12-27T00:00:00+00:00",group="테스트",**{})|kw
def payload(*rows):return dict(schema_version=1,jobs=list(rows))
class Tests(unittest.TestCase):
    def test_valid_and_expired(self):
        self.assertEqual(j.normalize(payload(row()),NOW),[row()])
        self.assertEqual(j.normalize(payload(row(expires_at="2026-12-25T00:00:00+00:00")),NOW),[])
        memo=row(type="memo_replace");del memo["group"];memo["memo"]="테스트"
        self.assertEqual(j.normalize(payload(memo),NOW),[memo])
    def test_replace_requires_nonempty_new_text(self):
        memo=row(type="memo_replace");del memo["group"];memo["memo"]="새 메모\n두 번째 줄"
        self.assertEqual(j.normalize(payload(memo),NOW),[memo])
        for change in [dict(memo=""),dict(memo="   "),dict(type="memo_append")]:
            with self.assertRaises(ValueError):j.normalize(payload(memo|change),NOW)
    def test_reject(self):
        for p in [payload(row(type="order")),payload(row(code="bad")),payload(row(),row()),payload(row(group="")),payload(row(expires_at="2026-12-27")),payload(row(extra="x"))]:
            with self.assertRaises(ValueError):j.normalize(p,NOW)
    def test_api(self):
        client=TestClient(Starlette(routes=j.routes()))
        with patch.dict(os.environ,{"KIS_WATCH_API_TOKEN":"x"*32}),patch.object(j,"fetch_jobs",return_value=[]):
            self.assertEqual(client.get(j.PATH).status_code,401)
            r=client.get(j.PATH,headers={"Authorization":"Bearer "+"x"*32});self.assertEqual(r.json(),{"status":"ok","jobs":[]})
        with patch.dict(os.environ,{"KIS_WATCH_API_TOKEN":"x"*32}),patch.object(j,"fetch_jobs",side_effect=ValueError("private")):
            r=client.get(j.PATH,headers={"Authorization":"Bearer "+"x"*32});self.assertEqual(r.status_code,503);self.assertNotIn("private",r.text)
    def test_receipts(self):
        client=TestClient(Starlette(routes=j.routes()))
        with patch.dict(os.environ,{"KIS_WATCH_API_TOKEN":"x"*32,"KIS_MTS_RECEIPTS_GITHUB_TOKEN":""}):
            hdr={"Authorization":"Bearer "+"x"*32}
            self.assertEqual(client.post(j.RECEIPT_PATH,json={"id":"T1","result":"confirmed"}).status_code,401)
            self.assertEqual(client.post(j.RECEIPT_PATH,headers=hdr,json={"id":"T1","result":"confirmed"}).status_code,503)
            self.assertEqual(client.post(j.RECEIPT_PATH,headers=hdr,json={"id":"T1","result":"order"}).status_code,400)
    def test_xpath_label(self):
        with self.assertRaises(ValueError):j.normalize(payload(row(name="x' or '")),NOW)
if __name__=="__main__":unittest.main()
