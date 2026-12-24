"""Read-only OpenDART client, independent of MCP transport.

Never expose this client through an unauthenticated public endpoint.
DART_API_KEY is read from the server environment and never returned.
"""
import io
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from xml.etree import ElementTree as ET

BASE = "https://opendart.fss.or.kr/api/"
MAX_DOWNLOAD = 40 * 1024 * 1024
MAX_XML = 64 * 1024 * 1024
KST = timezone(timedelta(hours=9))

class DartError(Exception):
    pass

def _get(path, params=None):
    key = os.environ.get("DART_API_KEY", "").strip()
    if not re.fullmatch(r"[A-Za-z0-9]{40}", key):
        raise DartError("DART_API_KEY is missing or invalid")
    query = urllib.parse.urlencode({"crtfc_key": key, **(params or {})})
    try:
        with urllib.request.urlopen(BASE + path + "?" + query, timeout=35) as response:
            data = response.read(MAX_DOWNLOAD + 1)
    except urllib.error.HTTPError as exc:
        raise DartError(f"OpenDART HTTP error {exc.code}") from None
    except (OSError, ValueError):
        raise DartError("OpenDART connection failed") from None
    if len(data) > MAX_DOWNLOAD:
        raise DartError("OpenDART response exceeds size limit")
    return data

def _check(result, allow_empty=False):
    status = result.get("status")
    if status == "000" or (allow_empty and status == "013"):
        return result
    raise DartError(f"OpenDART status {status if isinstance(status, str) and re.fullmatch(r'[0-9]{3}', status) else 'unknown'}")

def _json(path, params=None, allow_empty=False):
    try:
        result = json.loads(_get(path, params))
    except (ValueError, UnicodeError):
        raise DartError("Invalid OpenDART JSON response") from None
    if not isinstance(result, dict):
        raise DartError("Invalid OpenDART response shape")
    return _check(result, allow_empty)

def _zip_xml(path, params=None):
    raw = _get(path, params)
    if not zipfile.is_zipfile(io.BytesIO(raw)):
        try:
            root = ET.fromstring(raw)
            status = root.findtext("status")
        except ET.ParseError:
            status = None
        raise DartError(f"OpenDART archive unavailable (status {status if status and re.fullmatch(r'[0-9]{3}', status) else 'unknown'})")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            members = [m for m in archive.infolist() if not m.is_dir() and m.filename.lower().endswith(".xml")]
            if len(members) > 200 or sum(m.file_size for m in members) > MAX_XML:
                raise DartError("OpenDART archive exceeds XML limits")
            return [(m.filename, archive.read(m)) for m in members]
    except (zipfile.BadZipFile, RuntimeError, OSError):
        raise DartError("Invalid OpenDART archive") from None

def _corp_code(code):
    if not re.fullmatch(r"\d{8}", str(code)):
        raise ValueError("corp_code must be 8 digits")
    return str(code)

def _date(value):
    return date.fromisoformat(value).strftime("%Y%m%d")

@lru_cache(maxsize=2)
def _corporations(day):
    files = _zip_xml("corpCode.xml")
    if len(files) != 1:
        raise DartError("Unexpected company-code archive")
    root = ET.fromstring(files[0][1])
    return tuple({k: x.findtext(k, "").strip() for k in ("corp_code", "corp_name", "stock_code", "modify_date")} for x in root.findall("list"))

def search_company(query, limit=20):
    query = query.strip()
    if not query or not 1 <= limit <= 100:
        raise ValueError("Nonempty query and limit 1-100 required")
    rows = _corporations(datetime.now(KST).date().isoformat())
    matches = [r for r in rows if query.casefold() in r["corp_name"].casefold() or query == r["stock_code"] or query == r["corp_code"]]
    matches.sort(key=lambda r: (query not in (r["corp_name"], r["stock_code"], r["corp_code"]), not bool(r["stock_code"]), r["corp_name"]))
    return {"total": len(matches), "results": matches[:limit]}

def company_profile(corp_code):
    return _json("company.json", {"corp_code": _corp_code(corp_code)})

def list_disclosures(corp_code, start, end, page=1, page_size=100, filing_type=None):
    start, end = _date(start), _date(end)
    if start > end or page < 1 or not 1 <= page_size <= 100:
        raise ValueError("Invalid date range or pagination")
    params = {"corp_code": _corp_code(corp_code), "bgn_de": start, "end_de": end, "page_no": page, "page_count": page_size, "last_reprt_at": "N", "sort": "date", "sort_mth": "desc"}
    if filing_type:
        if filing_type not in tuple("ABCDEFGHIJ"):
            raise ValueError("Invalid filing type")
        params["pblntf_ty"] = filing_type
    return _json("list.json", params, allow_empty=True)

def financial_statements(corp_code, year, report_code="11011", fs_div="CFS"):
    if not 2015 <= int(year) <= 2100 or report_code not in ("11011","11012","11013","11014") or fs_div not in ("CFS","OFS"):
        raise ValueError("Invalid year, report code, or statement basis")
    return _json("fnlttSinglAcntAll.json", {"corp_code": _corp_code(corp_code), "bsns_year": str(year), "reprt_code": report_code, "fs_div": fs_div}, allow_empty=True)

def _document(receipt):
    if not re.fullmatch(r"\d{14}", receipt):
        raise ValueError("Receipt number must contain 14 digits")
    return _zip_xml("document.xml", {"rcept_no": receipt})

def document_index(receipt):
    files = _document(receipt)
    return {"receipt": receipt, "files": [{"name": name, "bytes": len(raw)} for name, raw in files]}

def document_page(receipt, filename, offset=0, limit=20000):
    if offset < 0 or not 1 <= limit <= 40000:
        raise ValueError("Invalid offset or limit")
    files = _document(receipt)
    raw = next((raw for name, raw in files if name == filename), None)
    if raw is None:
        raise DartError("Requested XML member not present")
    # XML structure and table boundaries are retained, not flattened or summarized.
    for enc in ("utf-8-sig", "cp949", "utf-16"):
        try:
            content = raw.decode(enc)
            break
        except UnicodeError:
            continue
    else:
        raise DartError("Unknown document encoding")
    return {"receipt": receipt, "filename": filename, "format": "xml", "total_characters": len(content), "offset": offset, "text": content[offset:offset+limit], "next_offset": offset+limit if offset+limit < len(content) else None}
