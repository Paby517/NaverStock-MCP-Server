"""Offline tests. No KIS credentials, requests, trades or account access."""
import os
import json
import unittest
from unittest.mock import patch

from starlette.applications import Starlette
from starlette.testclient import TestClient

import kis_client
import kis_watch

TOKEN = "test_only_" + "Z" * 40
HEADERS = {"Authorization": "Bearer " + TOKEN}
ROUTE = kis_watch.PATH
BODY = {"market": "J", "stock_codes": ["005930", "000660"]}
RAW = {
    "retrieved_at": "2026-12-25T21:39:53+09:00",
    "output": [
        {"inter_shrn_iscd": "000660", "inter_kor_isnm": "SK하이닉스", "inter2_prpr": "1175000"},
        {"inter_shrn_iscd": "005930", "inter_kor_isnm": "삼성전자", "inter2_prpr": "183900",
         "ignore_me": "test secret"},
        {"inter_shrn_iscd": "999999", "inter2_prpr": "999"},
    ],
}


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {kis_watch.TOKEN_ENV: TOKEN}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.mock = patch("kis_client.multi_quote", return_value=RAW)
        self.call = self.mock.start()
        self.addCleanup(self.mock.stop)
        kis_watch._next_allowed = 0
        kis_watch._in_flight = False
        self.client = TestClient(Starlette(routes=kis_watch.watch_routes()))
        self.addCleanup(self.client.close)

    def post(self, body=BODY, headers=HEADERS):
        return self.client.post(ROUTE, content=json.dumps(body), headers={**headers, "Content-Type": "application/json"})

    def test_correct_data_and_order(self):
        r = self.post()
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers["cache-control"], "no-store")
        self.call.assert_called_once_with(BODY["stock_codes"], "J")
        result = r.json()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["quotes"], [
            {"code": "005930", "name": "삼성전자", "price": 183900, "status": "ok"},
            {"code": "000660", "name": "SK하이닉스", "price": 1175000, "status": "ok"},
        ])
        self.assertIsNone(result["quote_timestamp"])
        self.assertFalse(result["freshness_verified"])
        self.assertNotIn("test secret", r.text)
        self.assertNotIn("999999", r.text)

    def test_nxt(self):
        r = self.post({"market": "NX", "stock_codes": BODY["stock_codes"]})
        self.assertEqual(r.json()["market"], "NX")
        self.call.assert_called_once_with(BODY["stock_codes"], "NX")

    def test_missing_or_wrong_auth(self):
        for headers in ({}, {"Authorization": "Bearer " + "X" * 40}):
            self.assertEqual(self.post(headers=headers).status_code, 401)
        self.call.assert_not_called()

    def test_token_in_query_not_accepted(self):
        r = self.client.post(ROUTE + "?token=" + TOKEN, json=BODY)
        self.assertEqual(r.status_code, 401)
        self.call.assert_not_called()

    def test_disabled_or_reused_key(self):
        for env in ({kis_watch.TOKEN_ENV: ""}, {kis_watch.TOKEN_ENV: "short"},
                    {kis_watch.TOKEN_ENV: TOKEN, "KIS_APP_SECRET": TOKEN}):
            with patch.dict(os.environ, env):
                self.assertEqual(self.post().status_code, 503)
        self.call.assert_not_called()

    def test_invalid_body(self):
        bad = [None, [], {}, {"market": "UN", "stock_codes": ["005930"]},
               {"market": "J", "stock_codes": []}, {"market": "J", "stock_codes": ["005930"] * 31},
               {"market": "J", "stock_codes": ["005930"] * 2},
               {"market": "J", "stock_codes": [5930]},
               {"market": "J", "stock_codes": ["00593"]},
               {"market": "J", "stock_codes": ["005930"], "order": True}]
        for body in bad:
            with self.subTest(body=body):
                self.assertEqual(self.post(body).status_code, 400)
        self.call.assert_not_called()

    def test_maximum_30(self):
        codes = [str(i).zfill(6) for i in range(1, 31)]
        self.call.return_value = {"retrieved_at": RAW["retrieved_at"],
            "output": [{"inter_shrn_iscd": code, "inter2_prpr": "100"} for code in codes]}
        r = self.post({"market": "J", "stock_codes": codes})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(len(r.json()["quotes"]), 30)
        self.call.assert_called_once_with(codes, "J")

    def test_partial_invalid_row_no_zero_price(self):
        self.call.return_value = {"retrieved_at": RAW["retrieved_at"], "output": [
            RAW["output"][0], {"inter_shrn_iscd": "005930", "inter2_prpr": "0"}]}
        r = self.post()
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["status"], "partial")
        self.assertEqual(r.json()["quotes"][0], {"code": "005930", "status": "error", "error": "invalid_price"})

    def test_duplicate_and_missing_rows(self):
        self.call.return_value = {"retrieved_at": RAW["retrieved_at"], "output": [RAW["output"][0]] * 2}
        r = self.post()
        self.assertEqual(r.status_code, 502)
        self.assertEqual([q["error"] for q in r.json()["quotes"]], ["missing_quote", "duplicate_quote"])

    def test_provider_error_no_secret(self):
        self.call.side_effect = kis_client.KISError("private error with secret")
        r = self.post()
        self.assertEqual(r.status_code, 502)
        self.assertNotIn("private", r.text)

    def test_rate_limit(self):
        self.assertEqual(self.post().status_code, 200)
        r = self.post()
        self.assertEqual(r.status_code, 429)
        self.assertEqual(r.headers["retry-after"], "2")
        self.call.assert_called_once()

    def test_content_size_type_and_method(self):
        self.assertEqual(self.client.get(ROUTE, headers=HEADERS).status_code, 405)
        self.assertEqual(self.client.post(ROUTE, headers=HEADERS, content="{}").status_code, 415)
        r = self.client.post(ROUTE, headers={**HEADERS, "Content-Type": "application/json"},
                             content=b"x" * (kis_watch.MAX_BODY + 1))
        self.assertEqual(r.status_code, 413)
        self.call.assert_not_called()


class IntegrationTests(unittest.TestCase):
    def test_app_health_and_existing_routes(self):
        import server
        from dart_auth import build_app
        env = {
            "DART_MCP_BASE_URL": "https://example.test",
            "DART_MCP_LOGIN_SECRET": "D" * 40, "DART_MCP_CLIENT_SECRET": "E" * 40,
            "KIS_MCP_LOGIN_SECRET": "K" * 40, "KIS_MCP_CLIENT_SECRET": "L" * 40,
        }
        with patch.dict(os.environ, env, clear=True):
            app = build_app(server.mcp)
            with TestClient(app, base_url="https://example.test") as client:
                self.assertEqual(client.get("/").json()["status"], "ok")
                self.assertEqual(client.post(ROUTE, json=BODY).status_code, 503)
                self.assertEqual(client.get("/.well-known/oauth-protected-resource/kis/mcp").status_code, 200)
                self.assertEqual(client.get("/.well-known/oauth-protected-resource/dart/mcp").status_code, 200)
                self.assertEqual(client.post("/kis/mcp", json={}).status_code, 401)
                self.assertEqual(client.post("/dart/mcp", json={}).status_code, 401)
                # Existing public Naver MCP still answers an initialize request.
                init = client.post("/mcp", headers={"Accept": "application/json, text/event-stream"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                          "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                                     "clientInfo": {"name": "offline-test", "version": "1"}}})
                self.assertEqual(init.status_code, 200)
                self.assertIn("serverInfo", init.text)
                with patch.dict(os.environ, {kis_watch.TOKEN_ENV: TOKEN}), patch(
                    "kis_client.multi_quote", return_value=RAW
                ):
                    kis_watch._next_allowed = 0
                    self.assertEqual(client.post(ROUTE, json=BODY, headers=HEADERS).status_code, 200)


if __name__ == "__main__":
    unittest.main()
