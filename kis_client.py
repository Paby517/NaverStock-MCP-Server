"""Read-only KIS real-environment REST client; never sends orders."""
import os, re, time, threading, logging
from datetime import datetime, timezone, timedelta
import httpx

BASE = "https://openapi.koreainvestment.com:9443"
# httpx INFO request URLs can contain the HTS identifier; never log them.
logging.getLogger("httpx").setLevel(logging.WARNING)
KST = timezone(timedelta(hours=9))
LOCK = threading.Lock()
_token = ""
_expiry = 0
_last_attempt = 0
ENDPOINTS = {
    "quote": ("inquire-price", "FHKST01010100"),
    "index": ("inquire-index-price", "FHPUP02100000"),
    "investor": ("inquire-investor-daily-by-market", "FHPTJ04040000"),
    "daily": ("inquire-daily-itemchartprice", "FHKST03010100"),
    "minute": ("inquire-time-dailychartprice", "FHKST03010230"),
    "watch_groups": ("intstock-grouplist", "HHKCM113004C7"),
    "watch_stocks": ("intstock-stocklist-by-group", "HHKCM113004C6"),
    "multi_quote": ("intstock-multprice", "FHKST11300006"),
    "holiday": ("chk-holiday", "CTCA0903R"),
}

class KISError(Exception):
    pass

def credentials():
    key, secret = os.getenv("KIS_APP_KEY",""), os.getenv("KIS_APP_SECRET","")
    if not key or not secret:
        raise KISError("KIS credentials not configured")
    return key, secret

def safe_request(method, path, **kwargs):
    try:
        with httpx.Client(timeout=15, follow_redirects=False, trust_env=False) as c:
            res = c.request(method, BASE + path, **kwargs)
        if not 200 <= res.status_code < 300:
            raise KISError(f"KIS HTTP {res.status_code}")
        data = res.json()
        if not isinstance(data, dict):
            raise KISError("Invalid KIS response")
        return data, res.headers.get("tr_cont","")
    except (httpx.HTTPError, ValueError):
        raise KISError("KIS connection or response error") from None

def token():
    global _token, _expiry, _last_attempt
    with LOCK:
        now = time.time()
        if _token and _expiry > now + 60:
            return _token
        if now - _last_attempt < 60:
            raise KISError("KIS token issuance cooldown; retry after one minute")
        _last_attempt = now
        key, secret = credentials()
        data, _ = safe_request("POST","/oauth2/tokenP",json={
            "grant_type":"client_credentials","appkey":key,"appsecret":secret})
        value = data.get("access_token")
        if not isinstance(value,str) or not value:
            raise KISError("KIS token issuance failed")
        expiries = []
        try:
            ttl = int(data["expires_in"])
            if ttl > 0: expiries.append(now + ttl)
        except (TypeError, ValueError, KeyError): pass
        try:
            expires = datetime.strptime(data["access_token_token_expired"],"%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp()
            expiries.append(expires)
        except (TypeError, ValueError, KeyError): pass
        if not expiries or min(expiries) <= now:
            raise KISError("KIS token expiration invalid")
        _token, _expiry = value, min(expiries)
        return _token

def without_hts_id(value, hts_id):
    if isinstance(value, dict):
        return {k:without_hts_id(v,hts_id) for k,v in value.items()
                if k.lower().replace("_","") not in ("userid","htsid")}
    if isinstance(value,list):
        return [without_hts_id(v,hts_id) for v in value]
    if isinstance(value,str) and hts_id and value==hts_id:
        return "[redacted]"
    return value

def diagnostic(message, params):
    # Never return arbitrary upstream messages: they can echo personal IDs or credentials.
    if not isinstance(message,str): return ""
    upper=message.upper()
    if "TIME LIMIT" in upper or "시간" in message and any(x in message for x in ("제한","조회가능","서비스 가능","가능시간","이용가능")):
        return " (TIME_LIMIT: service time restriction)"
    if "INPUT FIELD NOT FOUND" in upper or "MISSING REQUIRED" in upper:
        field=re.search(r"\[([A-Z0-9_]{1,48})\]",upper)
        allowed=set(params)|{"USER_ID","TYPE","FID_ETC_CLS_CODE","INTER_GRP_CODE","DATA_RANK","INTER_GRP_NAME","HTS_KOR_ISNM","CNTG_CLS_CODE"}
        return " (MISSING_FIELD"+(": "+field.group(1) if field and field.group(1) in allowed else "")+")"
    if ("USER" in upper or "HTS" in upper or "사용자" in message or "아이디" in message) and (any(x in upper for x in ("INVALID","MISMATCH","NOT FOUND","UNREGISTERED")) or any(x in message for x in ("불일치","없습니다","오류","확인","등록","잘못"))):
        return " (USER_ID_REJECTED: verify HTS ID and API registration)"
    if "권한" in message or "PERMISSION" in upper or "NOT AUTHORIZED" in upper:
        return " (PERMISSION_REJECTED)"
    if "INVALID INPUT" in upper or "입력값" in message or "입력오류" in message:
        return " (INVALID_INPUT)"
    if "NO DATA" in upper or "조회된 데이터가 없" in message:
        return " (NO_DATA)"
    return " (unclassified upstream message)"

def lookup(endpoint, params):
    global _token, _expiry
    key, secret = credentials()
    route, tr = ENDPOINTS[endpoint]
    for attempt in range(2):
        access = token()
        data, cont = safe_request("GET","/uapi/domestic-stock/v1/quotations/"+route,params=params,
            headers={"authorization":"Bearer "+access,"appkey":key,"appsecret":secret,"tr_id":tr,"custtype":"P"})
        if str(data.get("rt_cd")) == "0":
            # Only documented market data fields; never expose auth response/headers.
            return {"source":"KIS Open API","tr_id":tr,"query":{k:v for k,v in params.items() if k!="USER_ID"},
                "retrieved_at":datetime.now(KST).isoformat(),"continuation":cont if cont in ("","F","M","D","E") else "",
                **{k:without_hts_id(data[k],params.get("USER_ID")) for k in ("output","output1","output2","output3") if k in data}}
        code = data.get("msg_cd","")
        if code == "EGW00123" and attempt == 0:
            with LOCK:
                if _token == access: _token, _expiry = "", 0
            continue
        raise KISError("KIS API error: "+(code if isinstance(code,str) and re.fullmatch(r"[A-Z0-9]{1,16}",code) else "UNKNOWN")+diagnostic(data.get("msg1"),params))
    raise KISError("KIS lookup failed")

def stock_params(stock_code, market):
    if not re.fullmatch(r"[0-9]{6}",stock_code) or market not in ("J","NX","UN"):
        raise ValueError("stock_code: six digits; market: J, NX or UN")
    return {"FID_COND_MRKT_DIV_CODE":market,"FID_INPUT_ISCD":stock_code}

def date_value(value):
    return datetime.strptime(value,"%Y-%m-%d").strftime("%Y%m%d")

def quote(stock_code, market="J"):
    return lookup("quote",stock_params(stock_code,market))

def index(market):
    code = {"KOSPI":"0001","KOSDAQ":"1001","KOSPI200":"2001"}.get(market)
    if not code: raise ValueError("market: KOSPI, KOSDAQ, KOSPI200")
    return lookup("index",{"FID_COND_MRKT_DIV_CODE":"U","FID_INPUT_ISCD":code})

def investor(market, date):
    pair = {"KOSPI":("0001","KSP"),"KOSDAQ":("1001","KSQ")}.get(market)
    if not pair: raise ValueError("market: KOSPI, KOSDAQ")
    d = date_value(date)
    return lookup("investor",{"FID_COND_MRKT_DIV_CODE":"U","FID_INPUT_ISCD":pair[0],
        "FID_INPUT_DATE_1":d,"FID_INPUT_ISCD_1":pair[1],"FID_INPUT_DATE_2":d,"FID_INPUT_ISCD_2":pair[0]})

def daily(stock_code, start, end, market="J", adjusted=True):
    a,b = date_value(start),date_value(end)
    if a>b: raise ValueError("start must precede end")
    return lookup("daily",{**stock_params(stock_code,market),"FID_INPUT_DATE_1":a,
        "FID_INPUT_DATE_2":b,"FID_PERIOD_DIV_CODE":"D","FID_ORG_ADJ_PRC":"0" if adjusted else "1"})

def minute(stock_code, date, end_time="153000", market="J"):
    if not re.fullmatch(r"[0-9]{6}",end_time): raise ValueError("end_time: HHMMSS")
    datetime.strptime(end_time,"%H%M%S")
    return lookup("minute",{**stock_params(stock_code,market),"FID_INPUT_DATE_1":date_value(date),
        "FID_INPUT_HOUR_1":end_time,"FID_PW_DATA_INCU_YN":"N","FID_FAKE_TICK_INCU_YN":""})

def watch_user():
    value=os.getenv("KIS_HTS_ID","").strip()
    if not value: raise KISError("KIS_HTS_ID not configured in Render")
    return value

def watch_groups():
    return lookup("watch_groups",{"TYPE":"1","FID_ETC_CLS_CODE":"00","USER_ID":watch_user()})

def watch_stocks(group_code):
    if not re.fullmatch(r"[0-9]{3}",group_code):
        raise ValueError("group_code: three digits from kis_watchlist_groups")
    return lookup("watch_stocks",{"TYPE":"1","USER_ID":watch_user(),"INTER_GRP_CODE":group_code,
        "FID_ETC_CLS_CODE":"4","DATA_RANK":"","INTER_GRP_NAME":"","HTS_KOR_ISNM":"","CNTG_CLS_CODE":""})

def multi_quote(stock_codes, market="J"):
    if not 1<=len(stock_codes)<=30 or len(set(stock_codes))!=len(stock_codes):
        raise ValueError("Provide 1 to 30 distinct stock codes")
    if market not in ("J","NX"): raise ValueError("market: J or NX")
    params={}
    for i,code in enumerate(stock_codes,1):
        if not re.fullmatch(r"[0-9A-Z]{6}",code):
            raise ValueError("Each stock code must be six uppercase alphanumeric characters")
        params[f"FID_COND_MRKT_DIV_CODE_{i}"]=market
        params[f"FID_INPUT_ISCD_{i}"]=code
    return lookup("multi_quote",params)


def holiday(date):
    """Domestic open-day calendar. Caller must cache and limit requests."""
    return lookup("holiday", {"BASS_DT": date_value(date),
                              "CTX_AREA_FK": "", "CTX_AREA_NK": ""})
