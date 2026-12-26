"""Personal Automate price-lookup endpoint. No orders, account data or alert storage."""
import hmac
import json
import os
import re
import threading
import time
from datetime import datetime
from math import ceil

from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse
from starlette.routing import Route

import kis_client
import kis_watch_rules

PATH = "/watch/v1/quotes"
CALENDAR_PATH = "/watch/v1/calendar"
SYNC_PATH = "/watch/v1/sync"
CALENDAR_RETRY = 300
TOKEN_ENV = "KIS_WATCH_API_TOKEN"
MAX_BODY = 8192
MIN_INTERVAL = 2.0
TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{32,256}")
CODE_RE = re.compile(r"[0-9A-Z]{6}")
OTHER_SECRETS = (
    "KIS_APP_KEY", "KIS_APP_SECRET", "KIS_MCP_LOGIN_SECRET",
    "KIS_MCP_CLIENT_SECRET", "DART_MCP_LOGIN_SECRET", "DART_MCP_CLIENT_SECRET",
    "DART_API_KEY", "KIS_HTS_ID", "KIS_WATCH_RULES_GITHUB_TOKEN",
)
_lock = threading.Lock()
_in_flight = False
_next_allowed = 0.0
_calendar_lock = threading.Lock()
_calendar_cache = None
_calendar_in_flight = False
_calendar_failed_date = None
_calendar_retry_at = 0.0


def response(body, status=200, headers=None):
    return JSONResponse(body, status_code=status, headers={
        "Cache-Control": "no-store", **(headers or {}),
    })


def error(code, status, headers=None):
    return response({"status": "error", "error": code}, status, headers)


def configured_token():
    token = os.getenv(TOKEN_ENV, "")
    if not TOKEN_RE.fullmatch(token) or any(
        token == os.getenv(name) for name in OTHER_SECRETS
    ):
        return None
    return token


def validate(payload):
    if not isinstance(payload, dict) or set(payload) != {"market", "stock_codes"}:
        raise ValueError
    market, codes = payload["market"], payload["stock_codes"]
    if market not in ("J", "NX") or not isinstance(codes, list) or not 1 <= len(codes) <= 30:
        raise ValueError
    if any(not isinstance(c, str) or not CODE_RE.fullmatch(c) for c in codes):
        raise ValueError
    if len(set(codes)) != len(codes):
        raise ValueError
    return market, codes


def normalize(raw, market, codes):
    """Only requested codes and documented/tested price fields leave the server."""
    rows = raw.get("output") if isinstance(raw, dict) else None
    retrieved = raw.get("retrieved_at") if isinstance(raw, dict) else None
    if not isinstance(rows, list) or not isinstance(retrieved, str):
        raise ValueError
    by_code = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        code = row.get("inter_shrn_iscd")
        if isinstance(code, str) and code in codes:
            by_code.setdefault(code, []).append(row)
    quotes = []
    for code in codes:
        matches = by_code.get(code, [])
        if len(matches) != 1:
            quotes.append({"code": code, "status": "error",
                           "error": "duplicate_quote" if matches else "missing_quote"})
            continue
        row = matches[0]
        price = row.get("inter2_prpr")
        # Reject missing, zero, negative, malformed or implausibly long fields;
        # never turn a failed quote into a zero-price alert.
        if not isinstance(price, str) or not re.fullmatch(r"[0-9]{1,12}", price) or int(price) <= 0:
            quotes.append({"code": code, "status": "error", "error": "invalid_price"})
            continue
        name = row.get("inter_kor_isnm")
        quotes.append({"code": code, "status": "ok", "price": int(price),
                       "name": name if isinstance(name, str) else None})
    count = sum(q["status"] == "ok" for q in quotes)
    return {
        "status": "ok" if count == len(codes) else "partial" if count else "error",
        "source": "KIS Open API", "market": market, "retrieved_at": retrieved,
        # This KIS batch response lacks a verified last-trade timestamp.
        # Retrieval time is NOT a last-trade time, nor proof of a live session.
        "quote_timestamp": None, "freshness_verified": False,
        "quotes": quotes,
    }, 200 if count else 502


def lookup(market, codes):
    # Single authenticated caller at a time; rate guard applies only to this
    # new route, not the existing MCP. Keep the lock out of network I/O.
    global _in_flight, _next_allowed
    with _lock:
        now = time.monotonic()
        if _in_flight or now < _next_allowed:
            return error("rate_limited", 429, {"Retry-After": "2"})
        _in_flight = True
        _next_allowed = now + MIN_INTERVAL
    try:
        data, status = normalize(kis_client.multi_quote(codes, market), market, codes)
        return response(data, status)
    except (kis_client.KISError, ValueError):
        # Upstream errors can contain private details. Do not echo them.
        return error("upstream_unavailable", 502)
    finally:
        with _lock:
            _in_flight = False


def auth_error(request: Request):
    token = configured_token()
    if token is None:
        return error("watch_api_disabled", 503)
    auth = request.headers.getlist("authorization")
    if (len(auth) != 1 or not auth[0].startswith("Bearer ")
            or not TOKEN_RE.fullmatch(auth[0][7:])
            or not hmac.compare_digest(auth[0][7:], token)):
        return error("unauthorized", 401, {"WWW-Authenticate": "Bearer"})
    return None


async def quotes(request: Request):
    denied = auth_error(request)
    if denied is not None:
        return denied
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
        return error("unsupported_media_type", 415)
    if request.headers.get("content-encoding", "identity").lower() != "identity":
        return error("unsupported_content_encoding", 415)
    body = bytearray()
    try:
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY:
                return error("request_too_large", 413)
            body.extend(chunk)
        market, codes = validate(json.loads(body))
    except (ValueError, UnicodeError, RecursionError, ClientDisconnect):
        return error("invalid_request", 400)
    return await run_in_threadpool(lookup, market, codes)


def calendar_date():
    return datetime.now(kis_client.KST).date().isoformat()


def normalize_calendar(raw, date):
    """Require exactly one matching date and an explicit open/closed flag."""
    rows = raw.get("output") if isinstance(raw, dict) else None
    if not isinstance(rows, list):
        raise ValueError
    matches = [row for row in rows if isinstance(row, dict)
               and row.get("bass_dt") == date.replace("-", "")]
    if len(matches) != 1 or matches[0].get("opnd_yn") not in ("Y", "N"):
        raise ValueError
    return {
        "status": "ok", "source": "KIS Open API", "date": date,
        "is_open": matches[0]["opnd_yn"] == "Y",
        "checked_at": datetime.now(kis_client.KST).isoformat(),
        # Open-day flags do not identify live sessions, special opening hours,
        # or the NXT eligibility of any individual security.
        "session_hours_verified": False,
    }


def calendar_lookup():
    global _calendar_cache, _calendar_in_flight
    global _calendar_failed_date, _calendar_retry_at
    date = calendar_date()
    with _calendar_lock:
        if _calendar_cache is not None and _calendar_cache["date"] == date:
            return response({**_calendar_cache, "cached": True})
        if _calendar_in_flight:
            return error("calendar_busy", 429, {"Retry-After": "60"})
        now = time.monotonic()
        if _calendar_failed_date == date and now < _calendar_retry_at:
            remaining = max(1, ceil(_calendar_retry_at - now))
            return error("calendar_cooldown", 429, {"Retry-After": str(remaining)})
        _calendar_in_flight = True
    try:
        data = normalize_calendar(kis_client.holiday(date), date)
        if calendar_date() != date:
            # Never authorize the new trading date using yesterday's response.
            return error("calendar_date_changed", 503, {"Retry-After": "60"})
        with _calendar_lock:
            _calendar_cache = data
            _calendar_failed_date = None
            _calendar_retry_at = 0
        return response({**data, "cached": False})
    except (kis_client.KISError, ValueError):
        with _calendar_lock:
            _calendar_failed_date = date
            _calendar_retry_at = time.monotonic() + CALENDAR_RETRY
        return error("calendar_unavailable", 502, {"Retry-After": str(CALENDAR_RETRY)})
    finally:
        with _calendar_lock:
            _calendar_in_flight = False


async def calendar(request: Request):
    denied = auth_error(request)
    if denied is not None:
        return denied
    # Only the server's current KST date is supported, not arbitrary dates.
    if request.method != "GET":
        return error("method_not_allowed", 405, {"Allow": "GET"})
    if request.query_params:
        return error("invalid_request", 400)
    return await run_in_threadpool(calendar_lookup)


def sync_lookup(market):
    try:
        rules = kis_watch_rules.fetch_rules()
    except kis_watch_rules.RuleSourceError:
        return error("rules_source_unavailable", 503, {"Retry-After":"60"})
    if not rules:
        return response({"status":"ok","market":market,"watch_rules":{},"quotes":[]})
    result = lookup(market,list(rules))
    if result.status_code != 200:
        return result
    payload = json.loads(result.body)
    payload["watch_rules"] = rules
    return response(payload)


async def sync(request: Request):
    denied=auth_error(request)
    if denied is not None:return denied
    if request.headers.get("content-type","").split(";",1)[0].strip().lower()!="application/json":
        return error("unsupported_media_type",415)
    if request.headers.get("content-encoding","identity").lower()!="identity":
        return error("unsupported_content_encoding",415)
    body=bytearray()
    try:
        async for chunk in request.stream():
            if len(body)+len(chunk)>MAX_BODY:return error("request_too_large",413)
            body.extend(chunk)
        payload=json.loads(body)
        if not isinstance(payload,dict) or set(payload)!={"market"} or payload["market"] not in ("J","NX"):
            raise ValueError
    except (ValueError,UnicodeError,RecursionError,ClientDisconnect):
        return error("invalid_request",400)
    return await run_in_threadpool(sync_lookup,payload["market"])


def watch_routes():
    from mts_jobs import routes as mts_routes
    return [Route(PATH, quotes, methods=["POST"]),
            Route(CALENDAR_PATH, calendar, methods=["GET"]),
            Route(SYNC_PATH, sync, methods=["POST"])] + mts_routes()
