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
# These fields are interpolated in quoted XPath literals on the phone.
LABEL = re.compile(r"[^\x00-\x1f\x7f\x22\x27]+")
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
        fields={"id","type","code","name","expires_at"}|({"group"} if kind=="watchlist_add" else {"memo"} if kind=="memo_replace" else set())
        if kind not in ("watchlist_add","memo_replace") or set(row)!=fields: raise ValueError("invalid_job")
        if not isinstance(row["id"],str) or not ID.fullmatch(row["id"]) or row["id"] in ids or not isinstance(row["code"],str) or not CODE.fullmatch(row["code"]) or (not text_field(row["name"],100) or not LABEL.fullmatch(row["name"])): raise ValueError("invalid_job")
        ids.add(row["id"])
        if kind=="watchlist_add" and (not text_field(row["group"],80) or not LABEL.fullmatch(row["group"])): raise ValueError("invalid_group")
        if kind=="memo_replace" and not text_field(row["memo"],1000):raise ValueError("invalid_memo")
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

# Optional return channel: dedicated, narrowly scoped credential; never widen the watch read token.
RECEIPT_PATH="/mts/v1/receipt"
RESULTS_FILE="mts_receipts.json"
RESULTS={"confirmed","already_selected","review"}
def validate_receipt(row):
    if not isinstance(row,dict) or set(row)!={"id","result"} or not isinstance(row["id"],str) or not ID.fullmatch(row["id"]) or row["result"] not in RESULTS:
        raise ValueError("invalid_receipt")
    return row
def write_receipt(row):
    import base64
    repo=os.getenv("KIS_WATCH_RULES_REPO","")
    token=os.getenv("KIS_MTS_RECEIPTS_GITHUB_TOKEN","")
    if not REPO.fullmatch(repo) or not token or "\r" in token or "\n" in token:return kis_watch.error("receipt_channel_unconfigured",503)
    u=f"https://api.github.com/repos/{repo}/contents/{RESULTS_FILE}"
    hdr={"Authorization":f"Bearer {token}","Accept":"application/vnd.github+json","X-GitHub-Api-Version":"2022-11-28"}
    try:
        with httpx.Client(timeout=8,follow_redirects=False,trust_env=False) as c:
            for _ in range(2):
                r=c.get(u,params={"ref":"main"},headers=hdr)
                if r.status_code!=200:return kis_watch.error("receipt_store_unavailable",503)
                if len(r.content)>4*MAX_BYTES:return kis_watch.error("receipt_store_invalid",503)
                obj=r.json();data=json.loads(base64.b64decode(obj["content"]))
                if data.get("schema_version")!=1 or not isinstance(data.get("results"),dict):return kis_watch.error("receipt_store_invalid",503)
                existing=data["results"].get(row["id"])
                if existing is not None:
                    if existing.get("result")==row["result"]:return kis_watch.response({"status":"ok"})
                    return kis_watch.error("receipt_conflict",409)
                data["results"][row["id"]]={"result":row["result"],"at":datetime.now(timezone.utc).isoformat()}
                body=json.dumps(data,ensure_ascii=False,separators=(",",":")).encode()
                if len(body)>MAX_BYTES:return kis_watch.error("receipt_store_full",503)
                put=c.put(u,headers=hdr,json={"message":"Record MTS job result","content":base64.b64encode(body).decode(),"sha":obj["sha"],"branch":"main"})
                if put.status_code==200:return kis_watch.response({"status":"ok"})
                if put.status_code!=409:break
    except (httpx.HTTPError,ValueError,TypeError,KeyError,RecursionError):pass
    return kis_watch.error("receipt_store_unavailable",503)
async def receipt(request):
    from starlette.requests import ClientDisconnect
    denied=kis_watch.auth_error(request)
    if denied is not None:return denied
    if request.query_params or request.headers.get("content-type","").split(";")[0].strip().lower()!="application/json":return kis_watch.error("invalid_request",400)
    b=bytearray()
    try:
        async for chunk in request.stream():
            if len(b)+len(chunk)>1024:return kis_watch.error("request_too_large",413)
            b.extend(chunk)
        row=validate_receipt(json.loads(b))
    except (ValueError,TypeError,RecursionError,ClientDisconnect):return kis_watch.error("invalid_request",400)
    return await run_in_threadpool(write_receipt,row)
def routes():return [Route(PATH,jobs,methods=["GET"]),Route(RECEIPT_PATH,receipt,methods=["POST"])]
