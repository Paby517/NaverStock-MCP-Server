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


class CalendarTests(unittest.TestCase):
    DATE = "2026-12-28"
    PATH = kis_watch.CALENDAR_PATH

    def setUp(self):
        self.env = patch.dict(os.environ, {kis_watch.TOKEN_ENV: TOKEN}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.date = patch("kis_watch.calendar_date", return_value=self.DATE)
        self.today = self.date.start()
        self.addCleanup(self.date.stop)
        self.rows = {"output": [
            {"bass_dt": "20261227", "opnd_yn": "N"},
            {"bass_dt": "20261228", "opnd_yn": "Y", "private": "not returned"},
        ]}
        self.patcher = patch("kis_client.holiday", return_value=self.rows)
        self.call = self.patcher.start()
        self.addCleanup(self.patcher.stop)
        kis_watch._calendar_cache = None
        kis_watch._calendar_in_flight = False
        kis_watch._calendar_failed_date = None
        kis_watch._calendar_retry_at = 0
        self.client = TestClient(Starlette(routes=kis_watch.watch_routes()))
        self.addCleanup(self.client.close)

    def get(self, headers=HEADERS, suffix=""):
        return self.client.get(self.PATH + suffix, headers=headers)

    def test_open_and_cache(self):
        first = self.get()
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.headers["cache-control"], "no-store")
        result = first.json()
        self.assertEqual(result["date"], self.DATE)
        self.assertIs(result["is_open"], True)
        self.assertIs(result["session_hours_verified"], False)
        self.assertIs(result["cached"], False)
        self.assertNotIn("private", first.text)
        second = self.get()
        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.json(), {**result, "cached": True})
        self.call.assert_called_once_with(self.DATE)

    def test_closed_and_cache(self):
        self.today.return_value = "2026-12-31"
        self.call.return_value = {"output": [{"bass_dt": "20261231", "opnd_yn": "N"}]}
        self.assertIs(self.get().json()["is_open"], False)
        self.assertIs(self.get().json()["cached"], True)
        self.call.assert_called_once_with("2026-12-31")

    def test_new_day_rechecks(self):
        self.assertIs(self.get().json()["is_open"], True)
        self.today.return_value = "2026-12-31"
        self.call.return_value = {"output": [{"bass_dt": "20261231", "opnd_yn": "N"}]}
        r = self.get()
        self.assertIs(r.json()["is_open"], False)
        self.assertIs(r.json()["cached"], False)
        self.assertEqual(self.call.call_count, 2)

    def test_missing_wrong_duplicate_auth(self):
        self.assertEqual(self.get(headers={}).status_code, 401)
        self.assertEqual(self.get(headers={"Authorization": "Bearer " + "X" * 40}).status_code, 401)
        r = self.client.get(self.PATH, headers=[("Authorization", "Bearer " + TOKEN),
                                               ("Authorization", "Bearer " + TOKEN)])
        self.assertEqual(r.status_code, 401)
        self.call.assert_not_called()

    def test_disabled_or_reused_token(self):
        for env in ({kis_watch.TOKEN_ENV: ""}, {kis_watch.TOKEN_ENV: TOKEN, "KIS_APP_KEY": TOKEN}):
            with patch.dict(os.environ, env):
                self.assertEqual(self.get().status_code, 503)
        self.call.assert_not_called()

    def test_only_today_and_get(self):
        self.assertEqual(self.get(suffix="?date=2026-12-31").status_code, 400)
        self.assertEqual(self.get(headers={}, suffix="?token="+TOKEN).status_code, 401)
        self.assertEqual(self.client.post(self.PATH, headers=HEADERS).status_code, 405)
        self.assertEqual(self.client.head(self.PATH, headers=HEADERS).status_code, 405)
        self.call.assert_not_called()

    def test_malformed_or_ambiguous_response_is_not_open(self):
        bad = [None, {}, {"output": {}}, {"output": []},
               {"output": [{"bass_dt": "20261227", "opnd_yn": "Y"}]},
               {"output": [{"bass_dt": "20261228", "opnd_yn": "?"}]},
               {"output": [{"bass_dt": "20261228", "opnd_yn": True}]},
               {"output": [{"bass_dt": "20261228", "opnd_yn": "Y"}]*2}]
        for raw in bad:
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    kis_watch.normalize_calendar(raw, self.DATE)
        self.call.return_value = bad[-1]
        r = self.get()
        self.assertEqual(r.status_code, 502)
        self.assertNotIn("is_open", r.json())
        self.assertIsNone(kis_watch._calendar_cache)

    def test_failure_cooldown_and_recovery(self):
        self.call.side_effect = kis_client.KISError("private secret")
        start = self.get()
        self.assertEqual(start.status_code, 502)
        self.assertEqual(start.headers["retry-after"], "300")
        self.assertNotIn("private", start.text)
        self.assertNotIn("is_open", start.json())
        retry = self.get()
        self.assertEqual(retry.status_code, 429)
        self.assertGreater(int(retry.headers["retry-after"]), 0)
        self.call.assert_called_once()
        kis_watch._calendar_retry_at = 0
        self.call.side_effect = None
        self.assertIs(self.get().json()["is_open"], True)
        self.assertEqual(self.call.call_count, 2)

    def test_yesterday_cache_not_used_on_failure(self):
        self.assertEqual(self.get().status_code, 200)
        self.today.return_value = "2026-12-29"
        self.call.side_effect = kis_client.KISError("unavailable")
        r = self.get()
        self.assertEqual(r.status_code, 502)
        self.assertNotIn("is_open", r.json())

    def test_inflight_no_duplicate(self):
        kis_watch._calendar_in_flight = True
        try:
            self.assertEqual(self.get().status_code, 429)
            self.call.assert_not_called()
        finally:
            kis_watch._calendar_in_flight = False

    def test_date_rollover_during_lookup(self):
        self.today.side_effect = ["2026-12-28", "2026-12-29"]
        self.assertEqual(self.get().status_code, 503)
        self.assertIsNone(kis_watch._calendar_cache)

    def test_kis_request_mapping(self):
        self.patcher.stop()
        # Use fake credentials only; intercept all upstream calls.
        with patch("kis_client.credentials", return_value=("fake-key", "fake-secret")), patch(
            "kis_client.token", return_value="fake-access"
        ), patch("kis_client.safe_request", return_value=({"rt_cd": "0", **self.rows}, "")) as call:
            result = kis_client.holiday(self.DATE)
        self.assertEqual(result["output"], self.rows["output"])
        args, kwargs = call.call_args
        self.assertEqual(args, ("GET", "/uapi/domestic-stock/v1/quotations/chk-holiday"))
        self.assertEqual(kwargs["params"], {"BASS_DT": "20261228", "CTX_AREA_FK": "", "CTX_AREA_NK": ""})
        self.assertEqual(kwargs["headers"]["tr_id"], "CTCA0903R")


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
                self.assertEqual(client.get(kis_watch.CALENDAR_PATH).status_code, 503)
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
                    with patch("kis_watch.calendar_date", return_value="2026-12-31"), patch(
                        "kis_client.holiday", return_value={"output":[{"bass_dt":"20261231","opnd_yn":"N"}]}
                    ):
                        kis_watch._calendar_cache = None
                        kis_watch._calendar_failed_date = None
                        self.assertEqual(client.get(kis_watch.CALENDAR_PATH).status_code, 401)
                        self.assertIs(client.get(kis_watch.CALENDAR_PATH, headers=HEADERS).json()["is_open"], False)


if __name__ == "__main__":
    unittest.main()
