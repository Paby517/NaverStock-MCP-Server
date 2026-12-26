"""Read-only authenticated command ingress; no trading or account actions."""
import json, os, re
import httpx
from datetime import datetime, timezone
from starlette.concurrency import run_in_threadpool
from starlette.routing import Route
import kis_watch

PATH = "/mts/v1/jobs"
MAX_BYTES = 65536
MAX_JOBS = 100
ID = re.compile(r"[A-Za-z0-9_-]{1,80}")
CODE = re.compile(r"[0-9A-Z]{6}")
REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")

def text_field(v, maxlen):
    return isinstance(v,str) and 1 <= len(v) <= maxlen and bool(v.strip()) and all(ord(c)>=32 or c=="\n" for c in v)

def normalize(payload, now=None):
    now = now or datetime.now(timezone.utc)
    if not isinstance(payload,dict) or set(payload)!={"schema_version","jobs"} or type(payload["schema_version"]) is not int or payload["schema_version"]!=1 or not isinstance(payload["jobs"],list) or len(payload["jobs"])>MAX_JOBS:
        raise ValueError("invalid_queue")
    ids=set(); valid=[]
    for row in payload["jobs"]:
        if not isinstance(row,dict): raise ValueError("invalid_job")
        kind=row.get("type")
        fields={"id","type","code","name","expires_at"}|({"group"} if kind=="watchlist_add" else {"memo"} if kind=="memo_append" else set())
        if kind not in ("watchlist_add","memo_append") or set(row)!=fields: raise ValueError("invalid_job")
        if not isinstance(row["id"],str) or not ID.fullmatch(row["id"]) or row["id"] in ids or not isinstance(row["code"],str) or not CODE.fullmatch(row["code"]) or not text_field(row["name"],100): raise ValueError("invalid_job")
        ids.add(row["id"])
        if kind=="watchlist_add" and not text_field(row["group"],80): raise ValueError("invalid_group")
        if kind=="memo_append" and not text_field(row["memo"],1000):raise ValueError("invalid_memo")
        if not isinstance(row["expires_at"],str):raise ValueError("invalid_expiry")
        expires=datetime.fromisoformat(row["expires_at"])
        if expires.tzinfo is None:raise ValueError("invalid_expiry")
        if expires>now:valid.append(row.copy())
    return valid

def fetch_jobs():
    repo=os.getenv("KIS_WATCH_RULES_REPO","")
    token=os.getenv("KIS_WATCH_RULES_GITHUB_TOKEN","")
    if not REPO.fullmatch(repo) or not token or "\r" in token or "\n" in token:raise ValueError("invalid_source")
    with httpx.Client(timeout=8,follow_redirects=False,trust_env=False) as c:
        with c.stream("GET",f"https://api.github.com/repos/{repo}/contents/mts_jobs.json",params={"ref":"main"},headers={"Authorization":f"Bearer {token}","Accept":"application/vnd.github.raw+json","X-GitHub-Api-Version":"2022-11-28"}) as r:
            if r.status_code!=200:raise ValueError("source_unavailable")
            body=bytearray()
            for chunk in r.iter_bytes():
                if len(body)+len(chunk)>MAX_BYTES:raise ValueError("too_large")
                body.extend(chunk)
    return normalize(json.loads(body))
def lookup():
    try:return kis_watch.response({"status":"ok","jobs":fetch_jobs()})
    except (ValueError,TypeError,OverflowError,httpx.HTTPError,RecursionError):return kis_watch.error("jobs_source_unavailable",503,{"Retry-After":"180"})
async def jobs(request):
    denied=kis_watch.auth_error(request)
    if denied is not None:return denied
    if request.query_params:return kis_watch.error("invalid_request",400)
    return await run_in_threadpool(lookup)
def routes():return [Route(PATH,jobs,methods=["GET"])]
