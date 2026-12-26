"""Read-only, private watch condition source; never stores orders or account data."""
import json
import os
import re
import httpx

CONFIG_PATH = "watch_rules.json"
REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
CODE_RE = re.compile(r"[0-9A-Z]{6}")
ID_RE = re.compile(r"[A-Za-z0-9_-]{1,80}")
MAX_CONFIG = 65536
MAX_RULES = 300
MAX_STOCKS = 30

class RuleSourceError(Exception):
    pass

def normalize_rules(payload):
    if (not isinstance(payload, dict) or set(payload) != {"schema_version","rules"}
        or type(payload["schema_version"]) is not int or payload["schema_version"] != 1
        or not isinstance(payload["rules"], list) or len(payload["rules"]) > MAX_RULES):
        raise ValueError("invalid_rules")
    ids, conditions, grouped = set(), set(), {}
    for row in payload["rules"]:
        if not isinstance(row, dict) or set(row) != {"id","code","name","op","price"}:
            raise ValueError("invalid_rule")
        rid, code, name, op, price = (row[k] for k in ("id","code","name","op","price"))
        if (not isinstance(rid,str) or not ID_RE.fullmatch(rid) or rid in ids
            or not isinstance(code,str) or not CODE_RE.fullmatch(code)
            or not isinstance(name,str) or not 1<=len(name)<=100
            or op not in ("le","ge") or type(price) is not int or not 1<=price<=999999999999):
            raise ValueError("invalid_rule")
        condition=(code,op,price)
        if condition in conditions:raise ValueError("duplicate_rule")
        ids.add(rid);conditions.add(condition)
        grouped.setdefault(code,[]).append({"id":rid,"op":op,"price":price})
        if len(grouped)>MAX_STOCKS:raise ValueError("too_many_stocks")
    return grouped

def fetch_rules():
    repo=os.getenv("KIS_WATCH_RULES_REPO","")
    token=os.getenv("KIS_WATCH_RULES_GITHUB_TOKEN","")
    if not REPO_RE.fullmatch(repo) or not token or "\n" in token or "\r" in token:
        raise RuleSourceError("rules_source_not_configured")
    try:
        # No stale-cache fallback: a rule deleted upstream must not continue to alert.
        with httpx.Client(timeout=8,follow_redirects=False,trust_env=False) as client:
            with client.stream("GET",f"https://api.github.com/repos/{repo}/contents/{CONFIG_PATH}",
                params={"ref":"main"}, headers={"Authorization":f"Bearer {token}",
                "Accept":"application/vnd.github.raw+json","X-GitHub-Api-Version":"2022-11-28"}) as res:
                if res.status_code!=200:raise RuleSourceError("rules_source_unavailable")
                body=bytearray()
                for chunk in res.iter_bytes():
                    if len(body)+len(chunk)>MAX_CONFIG:raise RuleSourceError("rules_source_invalid")
                    body.extend(chunk)
        return normalize_rules(json.loads(body))
    except (httpx.HTTPError,ValueError,UnicodeError,RecursionError) as exc:
        raise RuleSourceError("rules_source_unavailable") from None
