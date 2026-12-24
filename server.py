#!/usr/bin/env python3
"""Korean Stock Remote MCP Server — 네이버 증권 기반 한국 주식 데이터 원격 MCP 서버

원본(stdio 방식, agent504330-ux/mcp-korean-stock)을 claude.ai 커스텀 커넥터에서
쓸 수 있도록 Streamable HTTP 트랜스포트로 개조한 버전입니다.

- 공개 인터넷에 배포한 뒤 claude.ai 설정 > 커넥터 > 커스텀 커넥터 추가에서
  URL(예: https://<your-host>/mcp)을 등록하면 모바일/데스크톱/웹에 동기화됩니다.
- 데이터 출처: 네이버 증권 모바일 API. 컨센서스는 네이버 증권 종목분석 탭이 쓰는 WiseReport(FnGuide).
  개인 용도로만 사용하세요.
- 인증 없음(authless), 읽기 전용(GET 요청만). 외부로 데이터를 보내지 않습니다.

도구:
  - stock_price          : 종목 현재가
  - stock_detail         : 상세 정보 (시가/고가/저가/거래량/시총/PER/PBR/컨센서스 등)
  - stock_search         : 종목명으로 종목코드 검색
  - market_index         : KOSPI/KOSDAQ 지수
  - stock_news           : 종목 관련 최신 뉴스
  - stock_investor_trend : 일별 투자자 수급 (외국인/기관/개인 순매수)
  - stock_financials     : 실적 추이 (분기/연간, 가장 가까운 1개 기간의 컨센서스 추정 포함)
  - stock_consensus      : 컨센서스 (추정 3개 기간, 추정치 추이, 어닝서프라이즈, 추정기관수)
  - stock_compare        : 여러 종목 밸류에이션·수익성 비교 (스크리닝용, 최대 50종목, 선행PER 3개년)
"""

import html
import json
import os
import re
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from mcp.server.fastmcp import FastMCP
from starlette.requests import Request
from starlette.responses import JSONResponse

NAVER_STOCK_API = "https://m.stock.naver.com/api"
NAVER_POLLING_API = "https://polling.finance.naver.com/api/realtime/domestic/stock"
NAVER_CHART_API = "https://api.stock.naver.com/chart/domestic/item"
NAVER_SEARCH_API = "https://ac.stock.naver.com/ac"
# 네이버 증권 종목분석 → 컨센서스 탭이 iframe으로 띄우는 WiseReport 페이지(데이터 FnGuide)의 JSON.
WISEREPORT_CONSENSUS_API = "https://navercomp.wisereport.co.kr/v3/company/ajax/c1050001_data.aspx"
# 같은 WiseReport의 기업현황 페이지(HTML). 추정기관수는 컨센서스 JSON엔 없고 이 페이지에만 있다.
WISEREPORT_COMPANY_PAGE = "https://navercomp.wisereport.co.kr/v2/company/c1010001.aspx"
KST = timezone(timedelta(hours=9))
USER_AGENT = "Mozilla/5.0 (Macintosh; Apple Silicon) MCP-Korean-Stock/1.0"

# 호스팅 환경(Render, Cloud Run 등)은 PORT 환경변수로 포트를 지정합니다.
PORT = int(os.environ.get("PORT", "8000"))

# stateless_http=True: 각 요청을 독립 처리 → 서버리스/다중 인스턴스 호스팅에 안정적.
mcp = FastMCP("korean-stock", host="0.0.0.0", port=PORT, stateless_http=True)


def _fetch(url: str):
    """네이버 API에 GET 요청을 보내고 JSON을 파싱합니다. 실패 시 {'error': ...} 반환."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode())
    except Exception as e:  # noqa: BLE001 - 어떤 실패든 호출자에게 메시지로 전달
        return {"error": str(e)}


def _fmt_datetime(raw):
    """'202609221911' -> '2026-09-22 19:11'. 형식이 다르면 원본을 그대로 둔다."""
    text = str(raw or "").strip()
    if text.isdigit() and len(text) in (12, 14):
        return f"{text[:4]}-{text[4:6]}-{text[6:8]} {text[8:10]}:{text[10:12]}"
    return text


def _fmt_traded(value):
    """시세의 localTradedAt '2026-09-23T20:00:00+09:00' → '2026-09-23 20:00'. 없으면 ''.

    조회 시각만 적으면 휴장일·주말에 받은 값이 오늘 시세처럼 읽힌다 — 2026-09-24(추석 연휴)
    조회의 현재가·전일대비는 9/23 20:00(애프터마켓 마감) 체결이었다.
    """
    text = str(value or "")
    return f"{text[:10]} {text[11:16]}" if len(text) >= 16 and text[10] == "T" else text


def _to_int(text):
    """'-1,088,039' / '+1,379,866' 형태의 문자열을 정수로. 변환 불가면 None."""
    if not isinstance(text, str):
        return None
    try:
        return int(text.replace(",", "").replace("+", "").strip())
    except ValueError:
        return None


def _fetch_quotes(codes):
    """여러 종목의 실시간 시세를 한 요청으로 받는다 → ({종목코드: 시세}, 조회 시각).

    한 응답이라 모든 종목이 같은 시점 가격이고, 시총도 그 가격으로 계산돼 있다.
    없는 코드·상장폐지 코드는 응답에서 조용히 빠지므로 호출자가 누락을 확인해야 한다.
    소문자 코드(0126z0)도 빠지므로 대문자로 보낸다 — 응답 키도 대문자다. basic API는 소문자도 받았다.
    """
    joined = urllib.parse.quote(",".join(c.upper() for c in codes), safe=",")
    data = _fetch(f"{NAVER_POLLING_API}/{joined}")
    if not isinstance(data, dict) or "error" in data:
        return {}, ""
    quotes = {q.get("itemCode"): q for q in data.get("datas") or []}
    return quotes, _fmt_datetime(data.get("time"))


# 네이버 현재가는 KRX 시세다. 2026-09-14 KRX 애프터마켓(16:00~20:00 실시간 매매)이 열린 뒤로는
# 정규장이 끝나도 20:00까지 움직이고, 20:00 이후의 '종가'도 애프터마켓 종가다 — 2026-09-22
# 삼성전자는 정규장 종가 276,500원, 네이버 종가 277,500원(애프터마켓 종가). 전일대비는 다음 날
# 기준가인 정규장 종가 대비다. ETF·ETN은 애프터마켓에서 거래되지 않아 그 시간에 장 마감으로 나온다.
# 세션 값은 네이버 프런트엔드 코드와 같은 이름이다.
_BASIS_CAVEAT = {
    "정규장 실시간": "",
    "애프터마켓 실시간": "20:00까지 바뀌며 정규장 종가(15:30)와 다를 수 있습니다",
    "장 마감 후 마지막 체결가": "애프터마켓에서 거래된 종목은 애프터마켓 종가(20:00)라 정규장 종가(15:30)와 다를 수 있습니다",
}


def _price_basis(quote):
    """현재가가 어느 시세인지 — _BASIS_CAVEAT의 키, 모르는 상태면 원래 값을 그대로."""
    session, status = quote.get("marketSessionType"), quote.get("marketStatus")
    if status == "OPEN" and session == "regularMarket":
        return "정규장 실시간"
    if status == "OPEN" and session == "afterMarket":
        return "애프터마켓 실시간"
    if status in ("CLOSE", "PREOPEN") or session == "preMarket":
        return "장 마감 후 마지막 체결가"
    return f"확인되지 않은 시장 상태 (marketStatus={status}, marketSessionType={session})"


def _with_caveat(basis):
    caveat = _BASIS_CAVEAT.get(basis)
    return f"{basis} — {caveat}" if caveat else basis


def _trading_dates(code):
    """최근 20일 안의 거래일 목록('YYYYMMDD', 오래된 순). 연휴가 길어도 직전 거래일이 들어온다."""
    today = datetime.now(KST)
    days = _fetch(f"{NAVER_CHART_API}/{code}/day?startDateTime={today - timedelta(days=20):%Y%m%d}0000"
                  f"&endDateTime={today:%Y%m%d}2359")
    return [d.get("localDate", "") for d in days] if isinstance(days, list) else []


_SESSION_END = {}


def _regular_session_end(date):
    """그날 정규장이 끝난 시각 'HHMM'. 평소 15:30, 수능일처럼 장이 한 시간 늦게 열리고 닫히는 날은 16:30.

    평소 15:20~15:30은 종가 단일가 매매라 분봉이 없다(2026-09-17~23, 4종목 모두 15:19 다음 15:30).
    그 사이에 늘 거래되는 삼성전자 분봉이 있으면 연속매매가 이어진 날이다. 15:30으로 고정하면
    수능일(2026-11-19 예정)엔 장중 15:30 가격을 정규장 종가로 적게 된다.
    """
    if date not in _SESSION_END:
        bars = _fetch(f"{NAVER_CHART_API}/005930/minute?startDateTime={date}1521&endDateTime={date}1529")
        if not isinstance(bars, list):
            return "1530"  # 조회 실패는 저장하지 않고 평소 시각으로 본다
        _SESSION_END[date] = "1630" if bars else "1530"
    return _SESSION_END[date]


def _regular_close_on(code, date):
    """그날 정규장 종가(정수), 모르면 None. 분봉은 KRX 단독이라 종가 단일가 봉(마감 시각 이후 첫 봉)이 정규장 종가다.

    현재가·일봉 종가는 애프터마켓 종가라 쓸 수 없다. 2026-09-23 삼성전자 285,500원·SK하이닉스
    1,862,000원으로 뉴스의 정규장 종가와 일치했다(현재가는 286,500원·1,863,000원).
    종가 단일가가 연장되는 날(VI)은 그 봉이 15:32에 찍힌다 — 2026-11-09~13 60종목 360건 중 6건(삼성생명 11/09:
    15:19 240,500원 다음 15:32 237,000원 = 다음 날 기준가). 마감 시각까지만 받으면 15:19 가격을 종가로 썼다
    (2026-10-12 CI의 삼성전자 10/08 264,500원 vs 기준가 262,000원도 이것으로 보인다). 그래서 장후 시간외 종가(15:40~)가
    시작되기 전(마감 + 9분)까지 받고, 마지막 봉이 마감 시각보다 이르면(연장 중이라 아직 체결 전 등) 모른다고 본다.
    """
    end = _regular_session_end(date)
    limit = f"{end[:2]}{int(end[2:]) + 9:02d}"
    bars = _fetch(f"{NAVER_CHART_API}/{code}/minute?startDateTime={date}0900&endDateTime={date}{limit}")
    if not isinstance(bars, list) or not bars or str(bars[-1].get("localDateTime", ""))[8:12] < end:
        return None
    price = bars[-1].get("currentPrice")
    return int(price) if isinstance(price, (int, float)) else None


def _regular_close(code):
    """가장 최근 거래일의 정규장 종가 → (가격, 'YYYY-MM-DD'), 없으면 None.

    개장 전에 그날 봉이 먼저 생겨도 정규장 봉이 없으면 직전 거래일로 넘어간다.
    """
    for date in reversed(_trading_dates(code)[-2:]):
        price = _regular_close_on(code, date)
        if price:
            return price, f"{date[:4]}-{date[4:6]}-{date[6:8]}"
    return None


@mcp.tool()
def stock_price(code: str) -> str:
    """한국 주식 현재가를 조회합니다. 종목코드(예: 005930=삼성전자, 039440=에스티아이)를 입력하세요.
    정규장이 끝나도 KRX 애프터마켓(16:00~20:00) 동안 현재가가 움직이므로 가격 기준을 함께 표시하고,
    정규장 밖에서는 정규장 종가도 따로 보여줍니다."""
    quotes, fetched_at = _fetch_quotes([code])
    data = quotes.get(code.upper())  # 응답 코드는 대문자다(0126z0 → 0126Z0)
    if not data:
        return f"종목코드 {code} 조회 실패"

    name = data.get("stockName", code)
    price = data.get("closePrice", "N/A")
    change = data.get("compareToPreviousClosePrice", "N/A")
    ratio = data.get("fluctuationsRatio", "N/A")
    direction = data.get("compareToPreviousPrice", {}).get("text", "")

    lines = [
        f"{name} ({code})",
        f"현재가: {price}원",
        f"전일대비: {change}원 ({ratio}%) {direction}",
    ]
    basis = _price_basis(data)
    # 장중엔 그날 종가가 아직 없다. 그 밖의 시간엔 현재가가 애프터마켓 가격이라 정규장 종가를 따로 준다.
    if basis != "정규장 실시간":
        regular = _regular_close(code)
        if regular:
            lines.append(f"정규장 종가: {regular[0]:,}원 ({regular[1]})")
    traded = _fmt_traded(data.get("localTradedAt"))
    when = f"마지막 체결 {traded} / 조회 {fetched_at}" if traded else f"조회 {fetched_at}"
    lines.append(f"가격 기준: {_with_caveat(basis)} ({when})")
    return "\n".join(lines)


@mcp.tool()
def stock_detail(code: str) -> str:
    """한국 주식 상세 정보를 조회합니다 (시가/고가/저가/거래량/시총/PER/PBR/배당수익률 등)."""
    data = _fetch(f"{NAVER_STOCK_API}/stock/{code}/integration")
    if not data or "error" in data:
        return f"종목코드 {code} 상세 조회 실패"

    name = data.get("stockName", code)
    infos = {item["key"]: item["value"] for item in data.get("totalInfos", [])}

    lines = [f"{name} ({code}) 상세 정보", ""]
    field_order = [
        "전일", "시가", "고가", "저가", "거래량", "대금",
        "시총", "외인소진율", "52주 최고", "52주 최저",
        "PER", "EPS", "추정PER", "추정EPS", "PBR", "BPS",
        "배당수익률", "주당배당금",
    ]
    for key in field_order:
        if key in infos:
            lines.append(f"{key}: {infos[key]}")

    # 컨센서스는 애널리스트 커버리지가 있는 종목만 제공된다(소형주는 null).
    consensus = data.get("consensusInfo")
    if consensus:
        target = consensus.get("priceTargetMean")
        recomm = consensus.get("recommMean")
        created = consensus.get("createDate", "")
        lines.append("")
        lines.append(f"[컨센서스 {created} 기준]")
        if target:
            lines.append(f"목표주가 평균: {target}원")
        if recomm:
            lines.append(f"투자의견 평균: {recomm}")

    # 이 표의 시세는 기준이 섞여 있다(2026-09-23 삼성전자: 시가 282,500·저가 280,750은 NXT 체결,
    # KRX는 284,500·281,000). 시총·PER·PBR은 조회 시점 가격이라 저녁엔 애프터마켓 가격 기준이다.
    quotes, fetched_at = _fetch_quotes([code])
    quote = quotes.get(code.upper())
    if quote:
        traded = _fmt_traded(quote.get("localTradedAt"))
        lines.append("")
        lines.append(f"[시세 기준 — 조회 {fetched_at}]")
        lines.append(f"시총·PER·PBR 기준 가격: {_with_caveat(_price_basis(quote))}"
                     + (f" (마지막 체결 {traded})" if traded else ""))
        lines.append("시가·고가·저가·거래량·대금: KRX+NXT 통합 / 전일: 정규장 종가")
        # NXT 거래 종목은 52주 밴드가 KRX 일봉 범위보다 넓다(2026-09-24: 삼성전자 380,000 vs
        # KRX 일봉 최고 374,500, 리노공업·이오테크닉스·SK하이닉스도). NXT 없는 4종목은 같았다.
        lines.append("52주 최고·최저: NXT 거래 종목은 KRX+NXT 통합이라 KRX 단독 범위보다 넓을 수 있음")
        # 외인소진율은 한도 대비 비율이라 한도 있는 종목은 보유율과 다르고(한국전력 51.49% = 보유율
        # 20.60% ÷ 한도 40%), 하루 늦게 갱신된다(9/24 조회 값이 9/22 기준, 수급 표는 9/23까지).
        lines.append("외인소진율: 외국인 한도 대비 비율(한도 없는 종목은 보유율)이고 하루 늦은 값일 수 있음 — "
                     "최신 보유율은 stock_investor_trend")

    return "\n".join(lines)


@mcp.tool()
def stock_search(query: str) -> str:
    """종목명으로 종목코드를 검색합니다. 한글 종목명(예: 삼성전자, 에스티아이)을 입력하세요."""
    encoded = urllib.parse.quote(query)
    data = _fetch(f"{NAVER_SEARCH_API}?q={encoded}&target=stock&st=ac")
    if not data or "error" in data:
        return f"'{query}' 검색 실패"

    # 검색은 해외 종목(애플 AAPL 등)도 돌려주지만 이 서버의 다른 도구는 국내 시세만 조회한다.
    everything = data.get("items", [])
    items = [i for i in everything if i.get("nationCode", "KOR") == "KOR"]
    foreign = len(everything) - len(items)
    if not items:
        extra = f" (해외 종목 {foreign}개는 제외 — 이 서버는 국내 종목만 조회합니다)" if foreign else ""
        return f"'{query}'에 해당하는 국내 종목을 찾지 못했습니다{extra}"

    lines = [f"'{query}' 검색 결과:", ""]
    for item in items[:10]:
        code = item.get("code", "")
        name = item.get("name", "")
        market = item.get("typeName", "")
        lines.append(f"  {name} ({code}) [{market}]")
    if foreign:
        lines.append("")
        lines.append(f"(해외 종목 {foreign}개는 제외했습니다 — 이 서버는 국내 종목만 조회합니다)")

    return "\n".join(lines)


@mcp.tool()
def market_index(market: str = "KOSPI") -> str:
    """KOSPI 또는 KOSDAQ 지수를 조회합니다."""
    market_map = {
        "KOSPI": "KOSPI",
        "KOSDAQ": "KOSDAQ",
        "코스피": "KOSPI",
        "코스닥": "KOSDAQ",
    }
    market_code = market_map.get(market.upper(), market.upper())

    data = _fetch(f"{NAVER_STOCK_API}/index/{market_code}/basic")
    if not data or "error" in data:
        return f"{market} 지수 조회 실패"

    name = data.get("stockName", market_code)
    price = data.get("closePrice", "N/A")
    change = data.get("compareToPreviousClosePrice", "N/A")
    ratio = data.get("fluctuationsRatio", "N/A")
    direction = data.get("compareToPreviousPrice", {}).get("text", "")
    # 날짜가 없으면 휴장일·주말에 받은 지수가 오늘 값처럼 읽힌다(2026-09-24 추석 연휴: 9/23 값).
    traded = _fmt_traded(data.get("localTradedAt"))
    status = {"OPEN": "장중", "CLOSE": "장 마감"}.get(data.get("marketStatus"), data.get("marketStatus") or "")

    return (
        f"{name}\n"
        f"현재: {price}\n"
        f"전일대비: {change} ({ratio}%) {direction}"
        + (f"\n기준: {traded}" + (f" ({status})" if status else "") if traded else "")
    )


@mcp.tool()
def stock_news(code: str) -> str:
    """특정 종목의 최신 뉴스를 조회합니다. 종목코드를 입력하세요."""
    data = _fetch(f"{NAVER_STOCK_API}/news/stock/{code}?page=1&pageSize=5")
    if not data or (isinstance(data, dict) and "error" in data):
        return f"종목코드 {code} 뉴스 조회 실패"

    all_items = []
    if isinstance(data, list):
        for group in data:
            if isinstance(group, dict):
                all_items.extend(group.get("items", []))
    else:
        all_items = data.get("items", [])

    if not all_items:
        return f"종목 {code} 관련 뉴스가 없습니다"

    lines = [f"종목 {code} 최신 뉴스:", ""]
    for item in all_items[:5]:
        if isinstance(item, dict):
            # 제목은 HTML 엔티티째 온다(&quot;박스피에 지쳤다&quot;). 긴 제목의 '...' 절단은 네이버가
            # 한 것이라(titleFull도 같은 값) 복원할 수 없다.
            title = html.unescape(item.get("title", item.get("tit", "")))
            source = item.get("officeName", item.get("office", ""))
            date = _fmt_datetime(item.get("datetime", item.get("dt", "")))
            lines.append(f"  - {title} ({source}, {date})")

    return "\n".join(lines) if len(lines) > 2 else f"종목 {code} 뉴스 파싱 실패"


@mcp.tool()
def stock_investor_trend(code: str, days: int = 10) -> str:
    """종목의 일별 투자자 수급(외국인/기관/개인 순매수 수량)을 조회합니다. days는 조회할 거래일 수(기본 10, 최대 60)."""
    days = max(1, min(days, 60))
    data = _fetch(f"{NAVER_STOCK_API}/stock/{code}/trend?pageSize={days}")
    if not data or (isinstance(data, dict) and "error" in data):
        return f"종목코드 {code} 수급 조회 실패"
    if not isinstance(data, list) or not data:
        return f"종목 {code} 수급 데이터가 없습니다"

    lines = [
        f"종목 {code} 투자자 수급 — 최근 {len(data)}거래일",
        "단위: 주 (+순매수 / -순매도)",
        # 네이버 일별 종가는 그날 마지막 체결가다 — 2026-09-22 삼성전자 277,500원(애프터마켓 종가),
        # 정규장 종가 276,500원.
        "종가: 그날 마지막 체결가 — 애프터마켓(16:00~20:00)에서 거래된 날은 애프터마켓 종가라 정규장 종가와 다를 수 있습니다",
        "",
    ]
    totals = {"foreignerPureBuyQuant": 0, "organPureBuyQuant": 0, "individualPureBuyQuant": 0}
    labels = (
        ("foreignerPureBuyQuant", "외국인"),
        ("organPureBuyQuant", "기관"),
        ("individualPureBuyQuant", "개인"),
    )
    for item in data:
        date = item.get("bizdate", "")
        date = f"{date[:4]}-{date[4:6]}-{date[6:8]}" if len(date) == 8 else date
        # 한글/숫자 혼합 표는 폭이 어긋나 열을 오독할 수 있어 레이블 방식으로 출력한다.
        parts = [f"{date}  종가 {item.get('closePrice', '-')}"]
        for key, label in labels:
            raw = item.get(key, "-")
            parts.append(f"{label} {raw}")
            value = _to_int(raw)
            if value is not None:
                totals[key] += value
        lines.append(" | ".join(parts))

    lines.append("")
    lines.append(
        f"기간 합계 — 외국인: {totals['foreignerPureBuyQuant']:+,} / "
        f"기관: {totals['organPureBuyQuant']:+,} / "
        f"개인: {totals['individualPureBuyQuant']:+,}"
    )
    hold_ratio = data[0].get("foreignerHoldRatio")
    if hold_ratio:
        lines.append(f"외국인 보유율: {hold_ratio} ({data[0].get('bizdate', '')} 기준)")

    return "\n".join(lines)


# 네이버 응답에는 단위 메타가 없어 지표별 단위를 여기서 명시한다.
# (검증: 삼성전자 2026.03 매출액 1,338,734 = 133.9조 → 억원)
_FINANCE_UNITS = {
    "매출액": "억원", "영업이익": "억원", "당기순이익": "억원",
    "지배주주순이익": "억원", "비지배주주순이익": "억원",
    "영업이익률": "%", "순이익률": "%", "ROE": "%",
    "부채비율": "%", "당좌비율": "%", "유보율": "%",
    "EPS": "원", "BPS": "원", "주당배당금": "원",
    "PER": "배", "PBR": "배",
}


_PERIOD_MAP = {
    "QUARTER": "quarter", "분기": "quarter", "Q": "quarter",
    "ANNUAL": "annual", "연간": "annual", "YEAR": "annual", "A": "annual",
}


@mcp.tool()
def stock_financials(code: str, period: str = "quarter") -> str:
    """종목의 실적 추이를 조회합니다 (매출액/영업이익/순이익/이익률/ROE/EPS 등). period는 quarter(분기) 또는 annual(연간). 기간 뒤 (E)는 컨센서스 추정치인데 가장 가까운 1개 기간뿐입니다 — 그 뒤 연도·분기의 추정과 추정치 변화는 stock_consensus로 보세요."""
    period_code = _PERIOD_MAP.get(period.upper(), period.lower())
    if period_code not in ("quarter", "annual"):
        return f"period는 quarter 또는 annual이어야 합니다 (입력: {period})"

    data = _fetch(f"{NAVER_STOCK_API}/stock/{code}/finance/{period_code}")
    if not data or "error" in data:
        return f"종목코드 {code} 실적 조회 실패"

    finance = data.get("financeInfo") or {}
    titles = finance.get("trTitleList") or []
    rows = finance.get("rowList") or []
    if not titles or not rows:
        return f"종목 {code} 실적 데이터가 없습니다"

    label = "분기" if period_code == "quarter" else "연간"
    headers = [f"{t.get('title', '')}{'(E)' if t.get('isConsensus') == 'Y' else ''}" for t in titles]
    keys = [t.get("key") for t in titles]

    lines = [
        f"종목 {code} 실적 추이 ({label})",
        # 모바일 API는 추정 열을 1개만 준다(2026-09-25, 15종목 모두 연간·분기 각 1개).
        "(E) = 컨센서스 추정치 — 가장 가까운 1개 기간만 있음, 그 뒤 추정은 stock_consensus / '-' = 데이터 없음",
        "",
        "기간: " + " | ".join(headers),
        "",
    ]
    eps_row = next(((r.get("columns") or {}) for r in rows if r.get("title") == "EPS"), {})
    losses = False
    for row in rows:
        title = row.get("title", "")
        columns = row.get("columns") or {}
        # columns는 키 순서가 뒤섞여 있으므로 반드시 trTitleList 순서로 읽는다.
        values = [str((columns.get(k) or {}).get("value", "-")) for k in keys]
        if title == "PER":
            # 음수 PER은 거꾸로 읽혀 '적자(원래 값)'으로 쓴다(stock_consensus·stock_compare와 같다, 사용자 결정
            # 2026-09-25) — 롯데케미칼 연간은 적자가 33배 커진 해에 −128.33 → −1.50. 분기 PER은 최근 4분기
            # 합산 EPS 기준이라 그 분기 EPS 부호로는 판정하지 않는다(2026.03 분기 EPS +1,160원인데 PER −1.92).
            for n, k in enumerate(keys):
                eps_loss = period_code == "annual" and _negative((eps_row.get(k) or {}).get("value"))
                if _negative(values[n]) or eps_loss:
                    values[n], losses = _labeled(values[n], "적자"), True
        unit = _FINANCE_UNITS.get(title)
        suffix = f" ({unit})" if unit else ""
        lines.append(f"{title}{suffix}: " + " | ".join(values))

    notes = []
    if period_code == "quarter":
        # 20종목 모두 2025.12 분기의 PER·ROE가 2025 연간 값과 같고 EPS·영업이익률은 달랐다(2026-09-25).
        # PER = 분기 말 종가 ÷ 최근 4분기 EPS 합 — 롯데케미칼 2026.03 80,600 ÷ −42,002 = −1.92, 삼성전자 13.51.
        notes.append("분기 PER·ROE는 최근 4분기 합산(TTM) 기준입니다(PER = 분기 말 주가 ÷ 최근 4분기 EPS 합). "
                     "EPS·이익률 등 나머지는 그 분기 값이라, 분기 EPS가 흑자여도 최근 4분기가 적자면 PER은 적자로 나옵니다.")
    if losses:
        notes.append("PER은 음수(적자)면 `적자`로 적고 괄호에 원래 값을 남깁니다 — 음수 PER은 크기가 적자 규모에 "
                     "반비례해, 그 크기나 변화로 적자폭을 판단하면 거꾸로 읽힙니다. 적자폭은 EPS·순이익으로 보세요.")
    return "\n".join(lines) + ("\n\n" + "\n".join(f"> {n}" for n in notes) if notes else "")


# ── 컨센서스 ─────────────────────────────────────────────────────
# 모바일 API(finance/annual·quarter)는 추정 열을 가장 가까운 1개 기간만 준다. 네이버 증권 종목분석 →
# 컨센서스 탭은 WiseReport 페이지를 iframe으로 띄우는데, 그 페이지의 JSON엔 추정 3개 기간이 있다.
# 같은 컨센서스다 — 2026-09-25 삼성전자 2026E 매출액 7,370,706억·영업이익 3,876,962억·EPS 47,922원이
# 모바일 API와 일치. 토큰·Referer 없이 받아진다. flag 2 = 실적·추정 표, 1 = 추이를 볼 수 있는 기간,
# 4 = 추이, 5 = 어닝서프라이즈. 우선주·ETF·상장폐지·없는 코드는 빈 목록이다(우선주에 보통주 값을 주는
# 모바일 API와 다르다).
_CNS_COLUMNS = [
    ("SALES", "매출액"), ("YOY", "YoY(%)"), ("OP", "영업이익"), ("NP", "순이익"), ("EPS", "EPS"),
    ("BPS", "BPS"), ("PER", "PER"), ("PBR", "PBR"), ("ROE", "ROE(%)"), ("EV", "EV/EBITDA"),
]
# 어닝서프라이즈 계정. 순이익은 위 표의 순이익과 같은 기준이다(삼성전자 2025 442,610억 = 지배주주).
_CNS_SURPRISE = [("121000", "매출액"), ("121500", "영업이익"), ("122700", "순이익")]
_CNS_SURPRISE_KEYS = ("FY_2", "FY_1", "FY0")  # 실적이 나온 최근 3개 결산기, 오래된 순
_CNS_TREND_COLUMNS = ("1주전", "1개월전", "3개월전", "1년전")


def _consensus_url(code, flag, frq, **params):
    query = urllib.parse.urlencode({"flag": flag, "cmp_cd": code, "finGubun": "MAIN", "frq": frq, **params})
    return f"{WISEREPORT_CONSENSUS_API}?{query}"


def _cns_number(value, name):
    """추이 표 숫자 → 컨센서스 탭과 같은 자릿수(억원 소수 한 자리, 원 정수, 배·%·점수 소수 둘째 자리).

    값이 없으면 '-'. 1년 전 추정이 없던 기간은 null이 아니라 0.0으로 온다(삼성전자 2027.06 매출액).
    """
    if not isinstance(value, (int, float)) or value == 0:
        return "-"
    digits = 1 if "(억원)" in name else 0 if "(원)" in name else 2
    return f"{value:,.{digits}f}"


def _fmt_yyyymmdd(text):
    text = str(text or "")
    return f"{text[:4]}-{text[4:6]}-{text[6:8]}" if len(text) == 8 and text.isdigit() else text


def _why(data):
    """조회 실패 이유 — 'timed out'(응답 없음, 잠시 뒤 다시)과 'HTTP Error 404'(주소 변경)를 가려 읽게 한다.

    WiseReport는 GitHub Actions 러너 IP에서 가끔 응답을 멈춘다(2026-09-25 CI 5회 중 2회, 타임아웃만).
    """
    return str(data.get("error"))[:80] if isinstance(data, dict) and "error" in data else "응답 형식이 다름"


def _analyst_count(code):
    """FnGuide 추정기관수 → (곳 수, None), 실패하면 (None, 이유).

    기업현황 페이지의 '투자의견 컨센서스' 표 마지막 칸이다. 이름과 달리 연도별 EPS 추정 기관 수가 아니라 최근
    3개월 안에 투자의견을 낸 증권사 수다 — 2026-09-27 시총 상위 173종목 모두 같은 페이지 '제공처별 투자의견'
    표의 투자의견 있는 행 수와 같았다. 투자의견 없이 추정치만 낸 보고서는 세지 않아 케이씨·싸이맥스·케이엔제이는
    추정치가 있는데 칸이 비어 있고, 투자의견이 하나도 없는 종목은 칸 대신 '의견이 없습니다' 행이 온다(에스티아이).
    우선주 코드엔 보통주 페이지가 온다.
    """
    request = urllib.request.Request(f"{WISEREPORT_COMPANY_PAGE}?cmp_cd={code}", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=10) as resp:
            page = resp.read().decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001 - 실패 이유를 호출자에게 그대로 전달
        return None, str(e)[:80]
    start = page.find('id="cTB15"')
    end = page.find("</table>", start)
    cells = [re.sub(r"<[^>]+>|&nbsp;|\s", "", c) for c in re.findall(r"<td[^>]*>(.*?)</td>", page[start:end], re.S)] \
        if 0 <= start < end else []
    last = cells[-1] if cells else None
    if last is not None and last.isdigit():
        return int(last), None
    if last == "" or (last and "의견이없습니다" in last):
        return 0, None
    return None, "응답 형식이 다름"


def _negative(value):
    """표의 문자열('-14.34', '-4,199')이든 추이의 숫자(-14.337)든 음수인가."""
    number = value if isinstance(value, (int, float)) else _num(value or "-")
    return number is not None and number < 0


def _labeled(cell, label):
    """음수라 배수로서 뜻이 없는 칸 → '적자(-14.34)'·'자본잠식(-67.45)'. 원래 값이 숫자가 아니면 라벨만."""
    return f"{label}({cell})" if _num(cell) is not None else label


def _yoy_by_year(rows):
    """연간 표 행 간격이 12개월이 아니면(6개월 결산 리츠 등) YoY를 1년 전 같은 결산기 대비로 다시 계산한다.

    원본 YoY엔 직전 결산기 대비가 섞여 있다(2026-09-25 6개월 결산 리츠 5종목 모두 — 한화리츠 2025.10은
    1년 전 대비 56.41%, 2026.04는 직전 결산기 대비 3.50%이고 1년 전 대비는 7.53%). 12개월 간격이면
    직전 = 1년 전이라 원본이 맞는다. → (행별 YoY 문자열, 화면과 다른 칸) 또는 간격이 12개월이면 None.
    """
    try:
        months = [int(r["YYMM"][:4]) * 12 + int(r["YYMM"][5:7]) for r in rows]
    except (KeyError, TypeError, ValueError):
        return None
    if all(b - a == 12 for a, b in zip(months, months[1:])):
        return None
    sales = {m: _num(r.get("SALES") or "-") for m, r in zip(months, rows)}
    values, differ = [], []
    for m, r in zip(months, rows):
        now, before, shown = sales[m], sales.get(m - 12), _num(r.get("YOY") or "-")
        if now is None or not before:
            values.append("-")  # 1년 전 결산기가 표에 없다
            continue
        ratio = (now / before - 1) * 100
        tolerance = (0.05 / before + now * 0.05 / before ** 2) * 100 + 0.006  # 표의 매출액이 소수 한 자리
        if shown is not None and abs(shown - ratio) <= tolerance:
            values.append(r["YOY"])
        else:
            values.append(f"{ratio:.2f}✎")
            if shown is not None:
                differ.append(f"{r.get('YYMM', '')} {shown:.2f}%")
    return values, differ


@mcp.tool()
def stock_consensus(code: str, period: str = "annual", brief: bool = False) -> str:
    """종목의 애널리스트 컨센서스(FnGuide)를 조회합니다 — 네이버 증권 종목분석 → 컨센서스 탭과 같은 데이터.
    period는 annual(연간, 기본) 또는 quarter(분기).
    ① 실적·추정 표: 최근 실적 4개 기간 + 추정 3개 기간(연간이면 예: 2026·2027·2028년) — 매출액·YoY·
       영업이익·순이익·EPS·BPS·PER·PBR·ROE·EV/EBITDA
    ② 컨센서스 추이: 추정 기간마다 기준일·1주·1개월·3개월·1년 전의 추정치(상향·하향 확인)
    ③ 어닝서프라이즈: 최근 3개 결산기의 실적과 발표 전 추정치(매출액·영업이익·순이익)
    머리에 추정기관수(최근 3개월 안에 투자의견을 낸 증권사 수)를 적습니다.
    brief=True면 ②·③을 빼고 ①과 필요한 각주만 돌려줍니다(종목당 약 1/3 분량) — 여러 종목의 추정치를 볼 때 쓰세요.
    여러 종목의 선행PER(3개년) 비교는 stock_compare가 한 표로 줍니다.
    stock_financials의 추정은 가장 가까운 1개 기간뿐이라 그 뒤 추정은 이 도구로 보세요.
    목표주가·투자의견 평균은 stock_detail에 있습니다."""
    period_code = _PERIOD_MAP.get(period.upper(), period.lower())
    if period_code not in ("quarter", "annual"):
        return f"period는 annual 또는 quarter여야 합니다 (입력: {period})"
    frq = 0 if period_code == "annual" else 1

    table = _fetch(_consensus_url(code, 2, frq))
    if not isinstance(table, dict) or "error" in table:
        return f"종목코드 {code} 컨센서스 조회 실패 ({_why(table)})"
    rows = table.get("JsonData") or []
    if not rows:
        return (f"종목 {code} 컨센서스 데이터가 없습니다 — 우선주·ETF·상장폐지·없는 코드는 제공되지 않습니다"
                " (우선주는 보통주 코드로 조회하세요)")

    # 추이는 실적이 나온 기간 뒤만 본다. 기간 목록엔 표보다 먼 추정이 있을 때가 있다(삼성전자 분기 표는
    # 2027.03까지, 추이는 2027.06까지).
    last_actual = max((r.get("YYMM", "")[:7].replace(".", "") for r in rows if "(A)" in r.get("YYMM", "")),
                      default="")
    listed = _fetch(_consensus_url(code, 1, frq))
    listed_ok = isinstance(listed, dict) and "error" not in listed
    periods = [p["YYMM"] for p in (listed.get("JsonData") or []) if isinstance(p, dict)
               and p.get("YYMM") and p["YYMM"] > last_actual] if listed_ok else []
    # brief는 추이를 싣지 않지만 기간별 기준일(추이 응답의 날짜)은 머리와 PER 기준 주가에 쓰므로 기간 전부 받는다 —
    # 기준일이 기간마다 다를 수 있어 첫 기간만으로는 모른다(아래 period_dates).
    with ThreadPoolExecutor(max_workers=8) as pool:
        count_job = pool.submit(_analyst_count, code)
        trend_jobs = [pool.submit(_fetch, _consensus_url(code, 4, frq, yymm=p)) for p in periods]
        surprise_jobs = [] if brief else [pool.submit(_fetch, _consensus_url(code, 5, frq, acc_cd=acc))
                                          for acc, _ in _CNS_SURPRISE]
    trends = [job.result() for job in trend_jobs]
    surprises = [job.result() for job in surprise_jobs]
    analysts, analysts_error = count_job.result()

    label = "연간" if frq == 0 else "분기"
    # 추이 기준일은 기간마다 다를 수 있다 — 추정 갱신이 멈춘 기간은 그날에 남는다. 2026-11-16 삼성전자 분기: 2026.09(E)만
    # 2026-10-02, 2026.12(E)·2027.03(E)는 2026-11-13(PER × EPS가 2026.09(E)만 276,022, 나머지는 11/13 정규장 종가
    # 206,000). 첫 기간 날짜를 표 전체에 쓰면 머리가 틀리고, 그날 가격으로 다른 기간을 검산해 '맞지 않습니다'를 잘못
    # 붙이거나(그날 분봉이 남아 있을 때) 가격을 못 적었다(분봉은 약 6거래일만 남는다). 머리·기준 주가는 가장 최근 날짜로.
    period_dates = {f"{p[:4]}.{p[4:]}(E)": t["JsonData"][0].get("DT") for p, t in zip(periods, trends)
                    if isinstance(t, dict) and t.get("JsonData") and t["JsonData"][0].get("DT")}
    latest = max(period_dates.values(), default=None)
    lines = [
        f"종목 {code} 컨센서스 ({label}) — FnGuide" + (f", 기준일 {_fmt_yyyymmdd(latest)}" if latest else ""),
        "출처: 네이버 증권 종목분석 → 컨센서스 (WiseReport). (A) = 실적, (E) = 컨센서스 추정치, '-' = 값 없음",
    ]
    bases = sorted({r.get("MAIN") for r in rows if r.get("MAIN")})
    if len(bases) == 1:
        lines.append(f"재무 기준: {bases[0]}")
    estimates = [r for r in rows if "(E)" in r.get("YYMM", "")]
    has_estimates = any(r.get(k) for r in estimates for k, _ in _CNS_COLUMNS)
    # 추정치가 있는데 0곳이면 투자의견 없이 추정치만 낸 보고서에서 나온 것이다(케이씨: 1개월 안에 생긴 추정 하나).
    if analysts_error:
        lines.append(f"추정기관수: 조회 실패 ({analysts_error})")
    elif analysts == 0 and has_estimates:
        lines.append("추정기관수: 0곳 — 최근 3개월 투자의견을 낸 증권사가 없어, 이 추정치를 낸 기관 수는 알 수 없습니다")
    else:
        lines.append(f"추정기관수: {analysts}곳 (최근 3개월 투자의견 기준 — 각주)")

    lines += ["", "[실적·추정]", "| 기간 | " + " | ".join(n for _, n in _CNS_COLUMNS) + " |",
              "|" + "------|" * (len(_CNS_COLUMNS) + 1)]
    cycle = _yoy_by_year(rows) if frq == 0 else None
    per_at, pbr_at, roe_at = ([k for k, _ in _CNS_COLUMNS].index(key) for key in ("PER", "PBR", "ROE"))
    losses = impaired = False
    for index, r in enumerate(rows):
        # 재무 기준이 기간마다 다르면(별도 → 연결 전환 등) 기간 옆에 적는다.
        basis = f" {r['MAIN']}" if len(bases) > 1 and r.get("MAIN") else ""
        cells = [cycle[0][index] if cycle and k == "YOY" else str(r.get(k) or "-") for k, _ in _CNS_COLUMNS]
        # 적자면 PER을 '적자(원래 값)'으로 쓴다 — 사용자 결정(2026-09-25). 음수 PER은 배수로서 뜻이 없고 크기가
        # 적자 규모에 반비례해 거꾸로 읽힌다(롯데케미칼 2027E: EPS −1,366 → −5,638로 적자가 4배 커지는 동안
        # PER은 −46.04 → −10.68로 0에 가까워졌다). 괄호의 원래 값은 네이버 화면 대조용이다.
        if _negative(r.get("PER")) or _negative(r.get("EPS")):
            cells[per_at], losses = _labeled(cells[per_at], "적자"), True
        # 자본잠식(BPS 음수)이면 PBR·ROE도 같은 식으로 — 보로노이 2027E BPS −2,184원 → PBR −67.45, 그리고 적자
        # (순이익 −660억)를 음수 자본으로 나눠 ROE가 +851.61%로 나온다. 실적(A) 행은 원본이 PBR을 비워 둔다
        # (씨엠티엑스 2024 BPS −8,811원).
        if _negative(r.get("PBR")) or _negative(r.get("BPS")):
            cells[pbr_at], impaired = _labeled(cells[pbr_at], "자본잠식"), True
        if _negative(r.get("BPS")):
            cells[roe_at] = _labeled(cells[roe_at], "자본잠식")
        lines.append(f"| {r.get('YYMM', '')}{basis} | " + " | ".join(cells) + " |")
    if not has_estimates:
        lines += ["", "현재 컨센서스 추정치가 없습니다."]

    trend_lines = []
    # brief는 추이를 싣지 않는다(기간별 기준일을 알려고만 받았다).
    for p, t in zip(periods, [] if brief else trends):
        name = f"{p[:4]}.{p[4:]}(E)"
        items = t.get("JsonData") if isinstance(t, dict) and "error" not in t else None
        if items is None:
            trend_lines += ["", f"{name} 조회 실패 ({_why(t)})"]
            continue
        # 투자의견(점수)은 기간과 상관없이 같은 종목 값이라(2026-09-27 12종목 모두 기간마다 같았다) 추정 유무를 볼 때
        # 뺀다 — 빼지 않으면 추정이 없는 기간(저스템 2028년)이 투자의견 한 행짜리 표로 나왔다.
        if all(_cns_number(i.get("VAL1"), "") == "-" for i in items
               if not str(i.get("ACC_NM", "")).startswith("투자의견")):
            continue  # 기준일 추정치가 없는 기간
        trend_lines += ["", f"{name} — 기준일 {_fmt_yyyymmdd(items[0].get('DT'))}",
                        f"| 항목 | {_fmt_yyyymmdd(items[0].get('DT'))} | " + " | ".join(_CNS_TREND_COLUMNS) + " |",
                        "|" + "------|" * (len(_CNS_TREND_COLUMNS) + 2)]
        eps = next((i for i in items if str(i.get("ACC_NM", "")).startswith("EPS")), {})
        bps = next((i for i in items if str(i.get("ACC_NM", "")).startswith("BPS")), {})
        for i in items:
            acc = i.get("ACC_NM", "")
            cells = [_cns_number(i.get(f"VAL{n}"), acc) for n in range(1, 6)]
            if acc.startswith("PER"):  # 표와 같이 그 시점 EPS가 음수면 '적자(원래 값)'
                for n in range(1, 6):
                    if _negative(i.get(f"VAL{n}")) or _negative(eps.get(f"VAL{n}")):
                        cells[n - 1], losses = _labeled(cells[n - 1], "적자"), True
            if acc.startswith("PBR"):  # 그 시점 BPS가 음수면 '자본잠식(원래 값)'
                for n in range(1, 6):
                    if _negative(i.get(f"VAL{n}")) or _negative(bps.get(f"VAL{n}")):
                        cells[n - 1], impaired = _labeled(cells[n - 1], "자본잠식"), True
            if acc.startswith("ROE"):  # 자본이 음수면 ROE 부호가 뒤집힌다(적자인데 양수)
                for n in range(1, 6):
                    if _negative(bps.get(f"VAL{n}")):
                        cells[n - 1], impaired = _labeled(cells[n - 1], "자본잠식"), True
            if any(c != "-" for c in cells):  # 분기 추이의 ROE처럼 전부 빈 항목은 뺀다
                trend_lines.append(f"| {acc} | " + " | ".join(cells) + " |")
    if not listed_ok and not brief:
        trend_lines += ["", f"추이 기간 목록 조회 실패 ({_why(listed)})"]
    if trend_lines:
        lines += ["", "[컨센서스 추이] 기준일 추정치와 그 전 시점의 추정치 — 상향·하향 확인용"] + trend_lines

    parsed, failed = [], []
    for (_, account), s in zip(_CNS_SURPRISE, surprises):
        data = s.get("tableData") if isinstance(s, dict) and "error" not in s else None
        if not isinstance(data, dict):
            failed.append(f"{account} ({_why(s)})")
            continue
        found = data.get("tableData") or []
        parsed.append((account, (data.get("tableHeaderData") or [{}])[0],
                       next((x for x in found if "(A)" in str(x.get("QTR"))), {}),
                       {x.get("QTR"): x for x in found if "(E)" in str(x.get("QTR"))}))
    # 발표직전·3개월전… (분기는 발표직전·1개월전…) — 응답 순서대로 열을 만들고 계정마다 같은 이름으로 채운다.
    heads = next((list(e) for *_, e in parsed if e), [])
    # 서프라이즈 %는 표의 실적·추정으로 직접 계산한다. FnGuide가 주는 %는 세 가지로 어긋난다(2026-09-25,
    # 45종목 2,951칸): ① 추정이 음수인 칸은 발표직전 외 열이 실적 ÷ 추정 − 1이라 부호가 반대다(150칸 —
    # LG에너지솔루션 2025/12 분기 영업이익 적자 −214 → −1,220이 +469%) ② 같은 칸의 발표직전 열은
    # (실적 − 추정) ÷ |추정|이다(56칸) ③ 발표직전 %가 표의 추정과 안 맞는다(9칸 — 삼성바이오로직스 2025
    # 매출액 실적 45,570 > 추정 44,363인데 −9.44%). 화면과 다른 칸은 ✎로 표시하고 ③은 화면 값을 남긴다.
    # 매출액 실적이 위 표의 같은 결산기와 크게 다르면 두 표의 매출액이 다른 것이다 — SK스퀘어 2025는 서프라이즈
    # 14,115.2억(DART 영업수익과 같다) vs 위 표 104,555.5억(영업수익 + 지분법이익 90,440.3억). 잠정치·확정치 차이는
    # 대개 1% 안이다(2026-09-27 시총 상위 519종목 1,470칸 중 5% 넘는 칸 49개 — 재작성·분할·금융사 영업수익 등).
    surprise_lines, differ, flipped, revenue_gaps = [], [], False, []
    actual_rows = [r for r in rows if "(A)" in r.get("YYMM", "")]
    for key in _CNS_SURPRISE_KEYS:
        for account, header, actual, est in parsed:
            if not any(e.get(key) for e in est.values()):
                continue  # 발표 전 추정이 없던 결산기는 비교할 게 없다
            period_name = header.get(f"CNS_{key}", key)
            date = actual.get(f"{key}_S")
            real = _num(actual.get(key) or "-")
            if account == "매출액" and real:
                # 결산기 이름은 연간 '2025', 분기 '2025/12' — 한 해에 실적 행이 둘인 6개월 결산은 짝을 못 정해 건너뛴다.
                prefix = str(period_name).replace("/", ".")
                same = [r for r in actual_rows if r["YYMM"].startswith(prefix)]
                table_sales = _num(same[0].get("SALES") or "-") if len(same) == 1 else None
                if table_sales and abs(table_sales / real - 1) > 0.05:
                    revenue_gaps.append(f"{period_name} {actual.get(key)} vs {same[0]['SALES']}")
            cells = [(actual.get(key) or "-") + (f" ({date})" if actual.get(key) and date else "")]
            for head in heads:
                e = est.get(head) or {}
                value, shown = e.get(key), e.get(f"{key}_S")
                guess = _num(value or "-")
                if real is None or not guess:
                    cells.append(value or "-")
                    continue
                ratio = (real - guess) / abs(guess) * 100
                # 표의 값이 소수 한 자리(억원)라 생기는 오차 + %의 반올림.
                tolerance = (0.05 / abs(guess) + abs(real) * 0.05 / guess ** 2) * 100 + 0.006
                mark = ""
                if isinstance(shown, (int, float)) and abs(shown - ratio) > tolerance:
                    mark = "✎"
                    if abs(shown + ratio) <= tolerance:
                        flipped = True
                    else:  # 부호만 반대인 게 아니면 화면 값을 적어 둔다
                        differ.append(f"{period_name} {account} {head} {shown:+.2f}%")
                cells.append(f"{value} ({ratio:+.2f}%{mark})")
            surprise_lines.append(f"| {period_name} | {account} | " + " | ".join(cells) + " |")
    if surprise_lines:
        lines += ["", "[어닝서프라이즈] 실적과 발표 전 추정치 — 괄호는 서프라이즈(%) = (실적 − 추정) ÷ |추정|",
                  "| 결산기 | 항목 | 실적 (발표일) | " + " | ".join(heads) + " |",
                  "|" + "------|" * (len(heads) + 3)] + surprise_lines
    if failed:
        lines += ["", f"어닝서프라이즈 조회 실패: {', '.join(failed)}"]

    notes = [
        "단위 — 매출액·영업이익·순이익: 억원, EPS·BPS: 원, PER·PBR·EV/EBITDA: 배, YoY·ROE: %. "
        "IFRS 연결 회사의 순이익·BPS·ROE는 지배주주 기준입니다.",
    ]
    if losses:
        notes.append("PER은 EPS가 음수(적자)면 `적자`로 적고 괄호에 원래 값(네이버 화면의 음수 PER)을 남깁니다. "
                     "괄호 숫자는 화면 대조용일 뿐입니다 — 음수 PER의 크기는 적자 규모에 반비례하고 주가 변동도 섞여서, "
                     "그 크기나 변화로 적자폭을 판단하면 거꾸로 읽힙니다. 적자폭은 EPS·순이익으로 보세요.")
    if impaired:
        notes.append("PBR·ROE는 BPS가 음수(자본잠식)면 `자본잠식`으로 적고 괄호에 원래 값을 남깁니다 — 자본이 음수면 "
                     "두 값 모두 뜻이 없습니다(적자를 음수 자본으로 나눠 ROE가 큰 양수로 나오기도 합니다).")
    # 음수 EV/EBITDA는 둘 중 하나다 — EBITDA 적자(한국전력 2022 영업이익 −326,552억), 또는 영업이익은 흑자인데
    # EV가 음수(다우데이타 2025 영업이익 15,999억, EV/EBITDA −18.53). 표만으론 어느 쪽인지 못 가려 값은 둔다.
    if any(_negative(r.get("EV")) for r in rows):
        notes.append("EV/EBITDA가 음수인 칸은 EBITDA가 적자이거나 EV(시가총액 + 순차입금)가 음수(순현금이 시가총액보다 "
                     "큼)인 경우라, 배수로 비교하면 안 됩니다.")
    # (E)의 PER·PBR은 기준일 정규장 종가 ÷ EPS·BPS다 — 2026-09-27 시총 상위 109종목 중 108개에서 추이의 PER × EPS가
    # 분봉의 정규장 종가와 같았다(삼성전자 2026-09-23 285,500 ÷ 47,922 = 5.96, 애프터마켓 종가 286,500이면 5.98).
    # 가격을 적어 두면 현재가로 계산하는 stock_compare와 왜 다른지 보인다. 기준일이 오늘이고 정규장이 안 끝났으면
    # 분봉 마지막 값은 종가가 아니라 적지 않는다. (A)는 결산기 말 종가다 — 2024년 53,200 ÷ 4,950 = 10.75.
    base_price, unmatched = None, ""
    if latest and has_estimates:
        now = datetime.now(KST)
        if latest < f"{now:%Y%m%d}" or f"{now:%H%M}" >= _regular_session_end(latest):
            base_price = _regular_close_on(code, latest)
    # 기준일이 그보다 이른 기간(추정 갱신이 멈춘 기간)은 PER·PBR도 그날 주가 기준이라 검산에서 빼고 각주로 밝힌다.
    stale = [(r["YYMM"], period_dates[r["YYMM"]]) for r in estimates
             if latest and period_dates.get(r.get("YYMM"), latest) < latest and (r.get("PER") or r.get("PBR"))]
    stale_note = (" 추정치 갱신이 멈춘 기간은 PER·PBR도 그 기간의 기준일 주가 기준입니다 — "
                  + ", ".join(f"{name} {_fmt_yyyymmdd(day)}" for name, day in stale)
                  + " (끝난 결산기의 추정이 실적 발표 전후로 멈춘 경우 등)." if stale else "")
    # 나머지 한 종목 SK스퀘어는 (E) PER·PBR이 이 가격 ÷ EPS·BPS보다 1% 높다 — PER × 순이익 ÷ 주가로 역산한 주식 수
    # (1억 3,332만 주)가 순이익 ÷ EPS의 주식 수(1억 3,198만 주)와 다르다(FnGuide 원본). 가격만 적으면 검산이 안 맞으니
    # 그런 칸이 있으면 밝힌다. 허용 오차는 PER·PBR 소수 둘째 자리와 EPS·BPS 원 단위 반올림.
    for r in [r for r in estimates if r["YYMM"] not in dict(stale)] if base_price else []:
        for multiple, per_share in (("PER", "EPS"), ("PBR", "BPS")):
            shown, value = _num(r.get(multiple) or "-"), _num(r.get(per_share) or "-")
            if shown is not None and value and not unmatched \
                    and abs(shown - base_price / value) > 0.005 + base_price * 0.5 / value ** 2 + 1e-9:
                unmatched = (f" 다만 이 종목은 (E) PER·PBR이 그 가격 ÷ EPS·BPS와 맞지 않습니다({r['YYMM']} {multiple} "
                             f"{r[multiple]}, {base_price:,} ÷ {r[per_share]} = {base_price / value:.2f}) — FnGuide 원본 "
                             "값을 그대로 두었습니다.")
    price_basis = (f"기준일({_fmt_yyyymmdd(latest)}) 정규장 종가 {base_price:,}원" if base_price
                   else "기준일 정규장 종가")
    if frq == 0:
        notes.append(f"PER·PBR — (A)는 그 결산기 말 주가, (E)는 {price_basis} 기준입니다.{stale_note}{unmatched} "
                     "stock_compare의 선행PER(3개년)은 조회 시점 현재가로 계산해, 가격이 이와 다르면 값도 다릅니다.")
    else:
        # 분기 값은 분기 하나로 계산한다 — 2026.09(E) PER 20.97 = 285,500 ÷ 분기 EPS 13,616,
        # 2026.06(A) ROE 13.72% = 분기 순이익 712,695억 ÷ 평균 지배주주 자본 5,195,148억.
        # stock_financials(모바일 API)의 분기 PER·ROE는 최근 4분기 합산이다 — 삼성전자 2026.06 PER이 여기 31.16,
        # 그쪽 14.98(334,000 ÷ 최근 4분기 EPS 22,358).
        notes.append("분기의 PER·ROE·EV/EBITDA는 그 분기 실적 하나로 계산한 값이라(연환산 아님) 연간 값과 "
                     f"비교하면 안 됩니다. (E)의 PER·PBR은 {price_basis} 기준입니다.{stale_note}{unmatched} stock_financials의 "
                     "분기 PER·ROE는 최근 4분기 합산(TTM) 기준이라 이 표와 값이 다릅니다.")
    if cycle:
        # 6개월 결산이면 PER = 결산기 말 종가 ÷ 6개월 EPS다 — 한화리츠 2026.04 5,970 ÷ 97 = 61.55(표 61.59).
        notes.append("결산 주기가 1년이 아닙니다(6개월 결산 리츠 등) — 표의 한 행이 한 결산기라 PER·ROE는 그 결산기 "
                     "실적 기준(연환산 아님)입니다. YoY는 1년 전 같은 결산기 대비로 다시 계산했습니다: 네이버 화면의 "
                     "YoY엔 직전 결산기 대비가 섞여 있어 다른 칸은 ✎"
                     + (f"(화면 값: {', '.join(cycle[1])})" if cycle[1] else "")
                     + ", 1년 전 결산기가 표에 없는 행은 비웠습니다.")
    # 영업이익이 매출액보다 크면 두 값의 기준이 어긋난 것이다. SK스퀘어는 지분법이익을 영업이익에 넣는데, 실적(A)
    # 매출액은 영업수익 + 지분법이익(2025: 14,115.2 + 90,440.3 = 104,555.5억, DART로 확인)이고 추정(E) 매출액은
    # 영업이익보다 작아(2026E 130,986억 vs 496,238억) 지분법이익이 다 들어 있지 않다 — 그래서 2026E YoY 25.28%나 매출액
    # 서프라이즈 −68.97%는 정의가 다른 값끼리 비교한 것이다(연간 (E)에선 2026-09-27 시총 상위 519종목 중 이 종목뿐).
    # 삼성바이오로직스 분기 2025.12(A)는 분할 재작성의 흔적이다 — 매출액 3,085.7억 < 영업이익 3,780.8억, 서프라이즈의
    # 그 분기 실적은 12,857.1억.
    op_over = []
    for r in rows:
        sales, op = _num(r.get("SALES") or "-"), _num(r.get("OP") or "-")
        if sales and sales > 0 and op is not None and op > sales:
            op_over.append(r.get("YYMM", ""))
    if op_over:
        notes.append(f"영업이익이 매출액보다 큰 기간이 있습니다({', '.join(op_over)}) — 영업이익에 매출액 밖의 이익이 "
                     "들어 있거나(지주·투자회사의 지분법이익 등) 실적이 재작성되며 기간끼리 기준이 달라진 경우라, 이 종목의 "
                     "매출액·YoY·매출액 서프라이즈는 그대로 비교하지 마세요.")
    if surprise_lines:
        # 삼성전자 2025 영업이익: 서프라이즈 실적 435,300억(2026/01/08 잠정 발표) vs 위 표 436,010.5억(확정).
        notes.append("어닝서프라이즈의 실적은 발표일 당시 값이라(잠정실적을 내는 회사는 잠정치) 위 표의 확정치와 "
                     "다를 수 있습니다.")
    if revenue_gaps:
        notes.append(f"어닝서프라이즈 매출액 실적이 위 표 (A)와 5% 넘게 다릅니다({'; '.join(revenue_gaps)} — 서프라이즈 vs "
                     "위 표). 잠정치가 크게 정정됐거나, 두 표의 매출액 정의가 다르거나(지주·투자회사의 지분법이익 포함 여부, "
                     "금융사의 영업수익 범위 등), 위 표가 나중에 재작성된(중단영업·분할·연결 범위 변경) 경우입니다.")
    if flipped or differ:
        notes.append("✎ = 네이버 화면과 서프라이즈 %가 다른 칸."
                     + (" 추정이 음수(적자)인 칸의 발표직전 외 열은 화면이 실적 ÷ 추정 − 1로 계산해 부호가 반대입니다."
                        if flipped else "")
                     + (f" 발표직전 %가 표의 추정과 맞지 않는 칸의 화면 값: {', '.join(differ)}" if differ else ""))
    if analysts is not None:
        notes.append("추정기관수(FnGuide)는 최근 3개월 안에 투자의견을 낸 증권사 수입니다 — 연도별 기관 수가 아니고(먼 "
                     "연도 추정일수록 더 적을 수 있음), 투자의견 없이 추정치만 낸 보고서는 세지 않습니다.")
    if brief:
        notes.append("brief=True라 컨센서스 추이·어닝서프라이즈는 뺐습니다(brief=False면 전체).")
    notes.append("목표주가·투자의견 평균은 stock_detail에 있습니다.")
    return "\n".join(lines) + "\n\n" + "\n".join(f"> {n}" for n in notes)


# ── 멀티 종목 비교 ────────────────────────────────────────────────
# 종목당 1회씩 부르면 호출 수가 종목 수만큼 늘고 컨텍스트도 그만큼 먹는다.
# 스크리닝은 표 하나로 끝나야 하므로 시세는 한 요청으로, 종목 상세·실적·컨센서스·추정기관수는 종목별로 병렬로 받는다.
_COMPARE_MAX = 50

# 정렬 기준 열 → (결과 키, 높은 순인가). 밸류에이션 배수는 낮은 순, 규모·수익성은 높은 순.
# 필터는 두지 않는다 — 행을 숨기면 조회 실패 행을 남기는 이유(누락을 알아채기)가 무너진다.
_SORT_KEYS = {
    "선행PER": ("fwd_per", False), "선행PER+1": ("fwd_per1", False), "선행PER+2": ("fwd_per2", False),
    "PER": ("per", False), "PBR": ("pbr", False),
    "시총": ("cap_won", True), "ROE(E)": ("roe", True), "OPM추정": ("opm_est", True), "OPM확정": ("opm_fixed", True),
}


def _num(value):
    """정렬용 숫자. '적자'·'-'처럼 숫자가 아니면 None."""
    try:
        return float(str(value).replace(",", ""))
    except ValueError:
        return None


def _strip_unit(text):
    """'12.29배' / '46.56%' → '12.29' / '46.56'. 값이 없으면 '-'."""
    if not isinstance(text, str):
        return "-"
    cleaned = text.replace("배", "").replace("%", "").replace("원", "").strip()
    return cleaned if cleaned and cleaned != "N/A" else "-"


def _fmt_cap(won):
    """시총(원) → '1,669조', '5.7조', '8,420억'. 값이 없으면 '-'."""
    if not won:
        return "-"
    jo = won / 1e12
    if jo >= 100:
        return f"{jo:,.0f}조"
    if jo >= 1:
        return f"{jo:,.1f}조"
    return f"{won / 1e8:,.0f}억"


def _annual_frame(finance):
    """finance/annual에서 (최근 확정 열, 추정 열, 열 목록, 행 맵)을 뽑는다."""
    info = (finance or {}).get("financeInfo") or {}
    titles = info.get("trTitleList") or []
    if not titles:
        return None, None, [], {}
    rows = {r.get("title"): (r.get("columns") or {}) for r in (info.get("rowList") or [])}
    est = [n for n, t in enumerate(titles) if t.get("isConsensus") == "Y"]
    est_idx = est[0] if est else None
    fixed_idx = (est[0] - 1) if est else len(titles) - 1
    return (fixed_idx if fixed_idx is not None and fixed_idx >= 0 else None), est_idx, titles, rows


def _frame_cell(rows, titles, idx, name):
    if idx is None or name not in rows:
        return "-"
    value = (rows[name].get(titles[idx].get("key")) or {}).get("value")
    return str(value) if value not in (None, "") else "-"


def _per(price, eps):
    """현재가 ÷ EPS. 적자(EPS 음수)면 '적자(-14.48)'처럼 계산값을 괄호에 남기고, 값이 없으면 '-'.

    음수 PER은 "10배 이하" 같은 필터를 숫자로는 통과하고, 크기 순서도 뜻이 없다
    (적자가 클수록 0에 가깝다 — 카카오게임즈 -7.55가 엘앤에프 -80.25보다 적자가 크다).
    괄호 값은 stock_consensus와 같은 표시다(사용자 결정 2026-09-25) — 정렬에선 숫자가 아니라 맨 아래로 간다.
    """
    price_val, eps_val = _to_int(price), _to_int(eps)
    if eps_val is not None and eps_val < 0:
        return f"적자({price_val / eps_val:.2f})" if price_val else "적자"
    if not price_val or not eps_val:
        return "-"
    return f"{price_val / eps_val:.2f}"


def _compare_one(code, quote):
    """한 종목의 비교용 지표. 시세가 없어도(없는·상장폐지 코드) 행은 남겨 스크리닝에서 누락을 알아채게 한다."""
    if not quote:
        return {"code": code, "failed": True}
    name = quote.get("stockName", code)
    # 우선주는 네이버가 EPS·추정EPS·BPS를 보통주 값으로 준다(2026-09-23 삼성전자우·현대차2우B 등
    # 10쌍 모두 일치). 응답에 우선주 표시가 없어 KRX 코드 규칙(보통주는 끝자리 0)과 이름의 '우'로
    # 가린다 — 이름만 보면 우리금융지주·대우건설 같은 보통주가 걸린다.
    preferred = not code.endswith("0") and "우" in name
    # WiseReport 컨센서스는 우선주 코드엔 빈 목록이라 보통주 코드(앞 다섯 자리 + 0)로 받는다 — 선행PER처럼
    # 우선주 현재가 ÷ 보통주 EPS가 된다. 추정기관수 페이지는 우선주 코드에도 보통주 값을 준다.
    consensus_code = code[:5] + "0" if preferred else code
    # 요청 4개를 동시에 보낸다 — Render(미국)에서 한국 서버까지 요청 하나가 약 1초라, 차례로 보내면 50종목이
    # 26초 걸렸다(2026-09-27, 8종목씩 7바퀴 × 바퀴당 약 3.5초).
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = [pool.submit(_fetch, f"{NAVER_STOCK_API}/stock/{code}/integration"),
                pool.submit(_fetch, f"{NAVER_STOCK_API}/stock/{code}/finance/annual"),
                pool.submit(_fetch, _consensus_url(consensus_code, 2, 0)),
                pool.submit(_analyst_count, consensus_code)]
    integration, finance, consensus, (analysts, _) = (job.result() for job in jobs)

    infos = {i["key"]: i["value"] for i in (integration.get("totalInfos") or [])} \
        if isinstance(integration, dict) else {}
    fixed_idx, est_idx, titles, rows = _annual_frame(finance if isinstance(finance, dict) else {})

    # 가격이 들어가는 열(시총·PER·선행PER·PBR)은 모두 표에 찍는 현재가로 계산한다. 종목 상세의
    # PER·PBR·시총도 현재가 기준이지만 요청이 따로라 가격이 어긋난다 — 2026-09-23 19시 애프터마켓
    # 중 시총 상위 140종목 중 24개가 1~2틱(GS는 0.9%) 다른 가격 기준이었고, 삼성전자는 같은 현재가
    # 285,500원에 시총이 1,666조/1,669조로 갈렸다. 가격이 같을 땐 네이버 PER = 현재가 ÷ EPS
    # (99/99), PBR = 현재가 ÷ BPS(128/128)로 정확히 일치했다. 시총은 시세 응답의 값이 그 현재가 ×
    # 상장주식수다. finance 추정 열의 PER은 배치 시점 값(대개 전일 종가 기준)이라 옮겨 쓰면
    # 틀린다(케이씨텍: 12.46, 현재가 기준 13.48). 추정EPS는 integration에 없는 종목이 있어 finance
    # 추정 열로 보완하고 표시한다 — 두 출처가 다 있는 시총 상위 129종목에서 127개 일치, 2개는 1원 차.
    fwd_eps = _strip_unit(infos.get("추정EPS"))
    fallback = False
    if fwd_eps == "-":
        fwd_eps = _frame_cell(rows, titles, est_idx, "EPS")
        fallback = fwd_eps != "-"
    price = quote.get("closePrice", "-")
    fwd_per = _per(price, fwd_eps)
    # 후행 PER도 적자면 '적자'로 쓴다. 네이버는 적자면 PER을 N/A로 줘서 값 없음과 구분이 안 된다.
    per = _per(price, _strip_unit(infos.get("EPS")))
    price_val, bps = _to_int(price), _to_int(_strip_unit(infos.get("BPS")))
    pbr = f"{price_val / bps:.2f}" if price_val and bps and bps > 0 else _strip_unit(infos.get("PBR"))
    cap_won = _to_int(quote.get("marketValueFull"))
    # 선행PER+1·+2 = 현재가 ÷ 선행PER 다음 해·그다음 해 EPS(E). 모바일 API는 추정이 1개 기간뿐이라 stock_consensus와
    # 같은 WiseReport 표에서 연도로 짝을 찾는다(첫 추정은 두 출처가 같은 컨센서스다). 조회 실패는 값 없음('-')과
    # 가려 '?'로 둔다.
    later = ["?", "?"]
    wise_rows = consensus.get("JsonData") if isinstance(consensus, dict) and "error" not in consensus else None
    if isinstance(wise_rows, list):
        estimated = {r.get("YYMM", "")[:7]: r.get("EPS") for r in wise_rows if "(E)" in r.get("YYMM", "")}
        base = (titles[est_idx].get("title", "")[:7] if est_idx is not None else "") or min(estimated, default="")
        later = [_per(price, estimated.get(f"{int(base[:4]) + n}{base[4:]}")) if base else "-" for n in (1, 2)]

    return {
        "code": code,
        "failed": False,
        "name": name,
        "preferred": preferred,
        "price": price,
        "basis": _price_basis(quote),
        "traded": _fmt_traded(quote.get("localTradedAt")),
        "cap": _fmt_cap(cap_won),
        "cap_won": cap_won,
        "per": per,
        "fwd_per": fwd_per,
        "fwd_per1": later[0],
        "fwd_per2": later[1],
        "fwd_eps": fwd_eps,
        "analysts": "?" if analysts is None else str(analysts),
        # 선행PER이 숫자가 아니면(적자·값 없음) `*`를 달지 않는다.
        "fallback": fallback and fwd_per != "-" and not fwd_per.startswith("적자"),
        "pbr": pbr,
        "opm_fixed": _frame_cell(rows, titles, fixed_idx, "영업이익률"),
        "opm_est": _frame_cell(rows, titles, est_idx, "영업이익률"),
        "roe": _frame_cell(rows, titles, est_idx, "ROE"),
        "fixed_label": titles[fixed_idx].get("title", "") if fixed_idx is not None else "",
        "est_label": titles[est_idx].get("title", "") if est_idx is not None else "",
    }


@mcp.tool()
def stock_compare(codes: str, sort_by: str = "") -> str:
    """여러 종목의 밸류에이션·수익성을 한 표로 비교합니다 (스크리닝용).

    종목마다 stock_detail/stock_financials를 따로 부르는 대신 한 번에 받아옵니다.
    codes: 종목코드를 콤마로 구분 (예: "005930,000660,058470"). 최대 50개, 같은 코드는 한 번만 조회합니다.
    sort_by: 정렬 기준 열 (선택). 선행PER·선행PER+1·선행PER+2·PER·PBR은 낮은 순, 시총·ROE(E)·OPM추정·OPM확정은
        높은 순이고 적자·값 없음은 맨 아래로 갑니다. 비우면 입력 순서.
    반환 항목: 현재가·시총·PER·선행PER·EPS(E)·선행PER+1·선행PER+2(그다음 두 해 추정 EPS 기준)·PBR·
        영업이익률(최근 확정/추정)·ROE(E)·기관수(FnGuide 추정기관수 — 최근 3개월 투자의견을 낸 증권사 수).
    시총·PER·선행PER 3개·PBR은 모두 표의 현재가로 계산합니다(PER = 현재가 ÷ EPS, 선행PER = 현재가 ÷ EPS(E)).
    표 위에 현재가 기준(정규장 실시간 / 애프터마켓 / 장 마감)과 조회 시각을 표시합니다.
    PER·선행PER은 적자면 '적자(계산값)', 값이 없으면 '-'. 우선주(†)는 EPS·BPS가 보통주 값이라 배수가 낮게 나옵니다.
    """
    # 응답 코드가 대문자라 입력도 대문자로 맞춘다. 같은 코드는 한 번만 조회한다(두 줄로 나오고 한도만 먹었다).
    entered = [c.strip().upper() for c in codes.replace("\n", ",").replace(" ", ",").split(",") if c.strip()]
    requested = list(dict.fromkeys(entered))
    duplicates = [c for c in requested if entered.count(c) > 1]
    if not requested:
        return '종목코드를 하나 이상 입력하세요 (예: "005930,000660")'
    sort = sort_by.replace(" ", "").upper()
    sort = "ROE(E)" if sort == "ROE" else sort
    if sort and sort not in _SORT_KEYS:
        return f"sort_by는 {', '.join(_SORT_KEYS)} 중 하나여야 합니다 (입력: {sort_by})"

    targets = requested[:_COMPARE_MAX]
    omitted = requested[_COMPARE_MAX:]

    # 시세는 한 요청으로 받아 모든 행이 같은 시점 가격이 되게 한다.
    quotes, fetched_at = _fetch_quotes(targets)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_compare_one, targets, [quotes.get(c) for c in targets]))

    ok = [r for r in results if not r["failed"]]
    if sort:
        field, descending = _SORT_KEYS[sort]
        numeric = sorted((r for r in ok if _num(r[field]) is not None),
                         key=lambda r: _num(r[field]), reverse=descending)
        results = numeric + [r for r in ok if _num(r[field]) is None] + [r for r in results if r["failed"]]
    lines = [f"종목 비교 — {len(targets)}종목" + (f" (조회 {fetched_at})" if fetched_at else "")]
    # 기준은 대개 모든 행이 같다. 다르면(애프터마켓 중의 ETF 등) 소수 쪽만 종목명을 단다.
    bases = {}
    for r in ok:
        bases.setdefault(r["basis"], []).append(r["name"])
    if bases:
        main, *others = sorted(bases, key=lambda b: -len(bases[b]))
        lines.append(f"현재가 기준: {_with_caveat(main)}" + "".join(
            f". 단 {basis}: {', '.join(bases[basis])}" for basis in others))
    # 조회 시각만으로는 휴장일에 받은 표가 오늘 시세처럼 읽힌다. 체결일을 적고, 다른 날에 마지막으로
    # 체결된 종목(거래정지 등)은 따로 단다.
    dates = {}
    for r in ok:
        if r["traded"]:
            dates.setdefault(r["traded"][:10], []).append(r["name"])
    if dates:
        main_date = max(dates, key=lambda d: (len(dates[d]), d))
        lines.append(f"마지막 체결일: {main_date}" + "".join(
            f". 단 {d}: {', '.join(dates[d])}" for d in sorted(dates) if d != main_date))
    if sort:
        lines.append(f"정렬: {sort} {'높은' if _SORT_KEYS[sort][1] else '낮은'} 순 — 적자·값 없음·조회 실패는 맨 아래")
    lines += [
        "",
        "| 종목 | 현재가 | 시총 | PER | 선행PER | EPS(E) | 선행PER+1 | 선행PER+2 | PBR | OPM확정 | OPM추정 | ROE(E) | 기관수 |",
        "|" + "------|" * 13,
    ]
    for r in results:
        if r["failed"]:
            lines.append(f"| ({r['code']}) 조회 실패 |" + " - |" * 12)
            continue
        mark = "*" if r["fallback"] else ""
        pref = "†" if r["preferred"] else ""
        lines.append(
            f"| {r['name']}{pref} ({r['code']}) | {r['price']} | {r['cap']} | {r['per']} | "
            f"{r['fwd_per']}{mark} | {r['fwd_eps']} | {r['fwd_per1']} | {r['fwd_per2']} | {r['pbr']} | "
            f"{r['opm_fixed']} | {r['opm_est']} | {r['roe']} | {r['analysts']} |"
        )

    notes = [
        "단위 — 현재가·EPS(E): 원, PER·PBR: 배, OPM·ROE: %, 기관수: 곳. 시총·PER·선행PER 3개·PBR은 모두 표의 "
        "현재가로 계산했습니다(선행PER = 현재가 ÷ EPS(E)). PER·선행PER은 적자면 `적자`, 값이 없으면 `-`입니다."
    ]
    if any(str(r.get(key, "")).startswith("적자(") for r in ok for key in ("per", "fwd_per", "fwd_per1", "fwd_per2")):
        notes.append("`적자(…)`의 괄호 값은 현재가 ÷ EPS 계산값을 남긴 것뿐입니다 — 음수 PER은 크기가 적자 규모에 "
                     "반비례하고 주가 변동도 섞여서, 그 크기나 변화로 적자폭을 판단하면 거꾸로 읽힙니다. "
                     "적자폭은 `EPS(E)`로 보세요. 정렬에선 적자 행이 맨 아래로 갑니다.")

    fixed_labels = {r["fixed_label"] for r in ok if r["fixed_label"]}
    est_labels = {r["est_label"] for r in ok if r["est_label"]}
    if len(fixed_labels) == 1 and len(est_labels) == 1:
        est = est_labels.pop()
        notes.append(
            f"`OPM확정`은 {fixed_labels.pop()} 확정치, `OPM추정`·`EPS(E)`·`ROE(E)`는 {est} **컨센서스 추정치**, "
            f"`선행PER+1`·`선행PER+2`는 {int(est[:4]) + 1}{est[4:]}·{int(est[:4]) + 2}{est[4:]} 추정 EPS 기준입니다. "
            "확정치와 섞어 인용하지 마세요."
        )
    else:
        notes.append(
            "**결산기가 다른 종목이 섞여 있습니다** — `OPM확정`/`OPM추정`의 기준 연도가 종목마다 다르므로, "
            "비교 전에 stock_financials로 각 종목의 기준 연도를 확인하세요. "
            "`OPM추정`·`EPS(E)`·`ROE(E)`는 컨센서스 추정치이고, `선행PER+1`·`선행PER+2`는 각 종목 `EPS(E)` 연도의 "
            "다음 해·그다음 해 추정 EPS 기준입니다."
        )
    # 영업이익률이 100%를 넘으면 영업이익이 매출액보다 크다 — SK스퀘어 2026E 378.85%(영업이익 49.6조 vs 매출액 13.1조):
    # 지분법이익이 영업이익엔 들어 있는데 추정 매출액엔 다 들어 있지 않다(stock_consensus 각주와 같은 원인).
    over = [r["name"] for r in ok if any((_num(r[key]) or 0) > 100 for key in ("opm_fixed", "opm_est"))]
    if over:
        notes.append(f"`OPM확정`·`OPM추정`이 100%를 넘는 종목({', '.join(over)})은 영업이익이 매출액보다 큽니다 — 영업이익에 "
                     "매출액 밖의 이익이 들어 있거나(지주·투자회사의 지분법이익 등) 실적이 재작성되며 기준이 어긋난 경우라, "
                     "OPM을 다른 종목과 비교하지 마세요.")
    # 선행PER+1·+2의 EPS는 stock_consensus 표와 같은 값인데 그 표의 PER(E)는 기준일 정규장 종가 기준이라, 애프터마켓이나
    # 다음 날 장중엔 값이 갈린다(삼성전자 2027E: 285,500 ÷ 68,682 = 4.16 vs 현재가 286,500이면 4.17 — 2026-09-27 리뷰).
    notes.append("`선행PER+1`·`선행PER+2`의 EPS는 stock_consensus 표와 같은 FnGuide 추정치입니다. 그 표의 PER(E)는 "
                 "기준일 정규장 종가로 계산돼 있어 현재가가 그 가격과 다르면 값이 다릅니다.")
    notes.append("`기관수`는 FnGuide 추정기관수로, 최근 3개월 안에 투자의견을 낸 증권사 수입니다 — 연도별 기관 수가 "
                 "아니고(먼 연도 추정일수록 더 적을 수 있음) 투자의견 없이 추정치만 낸 보고서는 세지 않아, 0이어도 "
                 "추정치가 있을 수 있습니다.")
    unknown = [r["code"] for r in ok if "?" in (r["fwd_per1"], r["fwd_per2"], r["analysts"])]
    if unknown:
        notes.append(f"`?` = WiseReport(FnGuide) 조회 실패 — 잠시 뒤 다시 조회하세요: {', '.join(unknown)}")

    if any(r["fallback"] for r in ok):
        notes.append(
            "`*` 표시 종목은 종목 상세에 추정EPS가 없어 **실적표 추정 열의 EPS(E)**를 썼습니다. "
            "선행PER은 다른 행과 똑같이 현재가 ÷ EPS(E)입니다."
        )

    if any(r["preferred"] for r in ok):
        notes.append(
            "`†` 표시는 **우선주**입니다. EPS·EPS(E)·BPS가 보통주 값이라(네이버도 같은 방식) PER·선행PER 3개·PBR에 "
            "우선주 할인이 들어가 낮게 나옵니다(기관수도 보통주 값). 보통주나 다른 종목과 배수를 그대로 비교하지 마세요."
        )

    notes.append(
        "PER·EPS의 **후행 실적 반영 시점은 종목마다 다릅니다.** 종목 간 PER을 비교하기 전에 "
        "최근 분기 반영 여부를 확인하세요 — 미반영 종목의 낮은 PER은 이익 개선이 아니라 갱신 지연일 수 있습니다."
    )
    if duplicates:
        notes.append(f"두 번 이상 넣은 {len(duplicates)}종목({', '.join(duplicates)})은 한 번만 조회했습니다.")
    if omitted:
        notes.append(
            f"입력한 {len(requested)}종목 중 **앞 {_COMPARE_MAX}개만 조회**했습니다. "
            f"생략된 {len(omitted)}종목: {', '.join(omitted)} — 따로 조회하세요."
        )

    return "\n".join(lines) + "\n\n" + "\n".join(f"> {n}" for n in notes)


# 일봉 조회 및 기술적 지표 — 원천 KRX 차트와 통합 거래대금을 혼동하지 않는다.
_TECH_WINDOWS = (3, 5, 10, 20, 60, 120, 240)


def _chart_number(value):
    import math
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = float(str(value).replace(",", ""))
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) and result >= 0 else None


def _history_bars(code, days, include_today=True):
    if not re.fullmatch(r"[0-9A-Z]{6}", code.upper()):
        raise ValueError("종목코드는 영문/숫자 6자리여야 합니다.")
    if not 1 <= days <= 800:
        raise ValueError("days는 1~800 거래일이어야 합니다.")
    now = datetime.now(KST)
    end = now if include_today else now - timedelta(days=1)
    start = end - timedelta(days=days * 2 + 40)
    url = (f"{NAVER_CHART_API}/{code.upper()}/day?"
           f"startDateTime={start:%Y%m%d}0000&endDateTime={end:%Y%m%d}2359")
    data = _fetch(url)
    if not isinstance(data, list) or not data:
        raise ValueError("네이버 일봉 조회 실패 또는 데이터 없음")
    rows = {}
    rejected = 0
    for item in data:
        if not isinstance(item, dict):
            rejected += 1
            continue
        date = str(item.get("localDate", ""))
        try:
            parsed_date = datetime.strptime(date, "%Y%m%d").date()
        except ValueError:
            rejected += 1
            continue
        if parsed_date > end.date():
            continue
        o, h, l, c, v = [_chart_number(item.get(k)) for k in
                          ("openPrice", "highPrice", "lowPrice", "closePrice",
                           "accumulatedTradingVolume")]
        if (None in (o, h, l, c) or min(o, h, l, c) <= 0
                or not l <= min(o, c) <= max(o, c) <= h):
            rejected += 1
            continue
        row = {"date": parsed_date.isoformat(), "open": o, "high": h, "low": l,
               "close": c, "volume": v,
               # 네이버 일봉에서 미제공하는 값은 추정하지 않는다.
               "trading_value": _chart_number(item.get("accumulatedTradingValue"))}
        if date in rows and rows[date] != row:
            raise ValueError("동일 거래일의 일봉 값 상충")
        rows[date] = row
    # 잘못된 원천 행을 조용히 버리면 이동평균 기간이 왜곡된다.
    if rejected:
        raise ValueError(f"일봉 데이터 검증 실패 ({rejected}개 비정상 행)")
    bars = [rows[k] for k in sorted(rows)][-days:]
    if not bars:
        raise ValueError("유효 일봉 없음")
    today = now.date().isoformat()
    # 20:05 이후에도 원천 확정값 여부를 독립 검증하지 않았음을 명시한다.
    status = ("당일 봉 포함 — 장중/애프터마켓 변동 가능, 확정 여부 별도 확인"
              if bars[-1]["date"] == today else "과거 일봉 — 당일 봉 미포함")
    return bars, {"source": url, "price_basis": "네이버 국내 KRX 차트 일봉; 마지막 체결가 기준, 정규장 전용 아님",
                  "adjustment": "수정주가 적용 여부 미확인", "trading_value_scope": "원천 필드만 반환; 세션 범위 및 단위 미검증",
                  "queried_at_kst": now.isoformat(timespec="seconds"), "status": status,
                  "requested_days": days, "returned_days": len(bars)}


def _tech_round(x):
    return None if x is None else round(x, 4)


def _tech_avg(xs):
    return sum(xs) / len(xs) if xs else None


def _tech_ema(xs, n):
    if len(xs) < n:
        return []
    v = _tech_avg(xs[:n])
    out = [v]
    alpha = 2 / (n + 1)
    for x in xs[n:]:
        v += alpha * (x - v)
        out.append(v)
    return out


def _tech_wilder(xs, n=14):
    if len(xs) < n:
        return None
    v = _tech_avg(xs[:n])
    for x in xs[n:]:
        v = (v * (n - 1) + x) / n
    return v


def _technical_values(bars):
    import math
    cs = [b["close"] for b in bars]
    price = cs[-1]
    ma = {}
    for n in _TECH_WINDOWS:
        avg = _tech_avg(cs[-n:]) if len(cs) >= n else None
        prior = _tech_avg(cs[-n-5:-5]) if len(cs) >= n + 5 else None
        change = (avg / prior - 1) * 100 if avg is not None and prior else None
        ma[str(n)] = {
            "sma": _tech_round(avg),
            "distance_pct": _tech_round((price / avg - 1) * 100) if avg else None,
            "slope_5_sessions_pct": _tech_round(change),
            "direction": ("상승" if change > 0 else "하락" if change < 0 else "보합") if change is not None else None,
        }
    windows = {}
    for n in (5, 20, 60, 120, 240):
        if len(bars) < n:
            windows[str(n)] = None
            continue
        b = bars[-n:]
        high = max(x["high"] for x in b)
        low = min(x["low"] for x in b)
        windows[str(n)] = {"high": high, "low": low, "drawdown_from_high_pct": _tech_round((price / high - 1) * 100),
                           "range_position_pct": _tech_round((price-low)/(high-low)*100) if high > low else None}
    # 지지/저항 후보: 현재 봉을 제외한 최근 20거래일 고저, 이평선.
    prior = bars[-21:-1]
    mids = {f"SMA{n}": ma[str(n)]["sma"] for n in _TECH_WINDOWS if ma[str(n)]["sma"] is not None}
    if len(prior) == 20:
        mids.update({"prior_20d_high": max(b["high"] for b in prior),
                     "prior_20d_low": min(b["low"] for b in prior)})
    support = sorted(({"label": k, "price": v} for k, v in mids.items() if v < price), key=lambda b: b["price"], reverse=True)
    resistance = sorted(({"label": k, "price": v} for k, v in mids.items() if v > price), key=lambda b: b["price"])
    touches = [{"label": k, "price": v} for k, v in mids.items() if v == price]
    trend_ma = [ma[str(n)]["sma"] for n in (5, 20, 60, 120)]
    if any(x is None for x in trend_ma):
        alignment = "데이터 부족"
    elif all(a > b for a, b in zip(trend_ma, trend_ma[1:])):
        alignment = "정배열"
    elif all(a < b for a, b in zip(trend_ma, trend_ma[1:])):
        alignment = "역배열"
    else:
        alignment = "혼조"
    diffs = [b-a for a,b in zip(cs, cs[1:])]
    gain = _tech_wilder([max(x, 0) for x in diffs])
    loss = _tech_wilder([max(-x, 0) for x in diffs])
    rsi = None if gain is None or loss is None else (50 if gain == loss == 0 else 100 if loss == 0 else 100 - 100/(1+gain/loss))
    fast, slow = _tech_ema(cs, 12), _tech_ema(cs, 26)
    macds = [a-b for a,b in zip(fast[-len(slow):], slow)] if slow else []
    signal = _tech_ema(macds, 9)
    macd = {"line": _tech_round(macds[-1]) if macds else None,
            "signal": _tech_round(signal[-1]) if signal else None,
            "histogram": _tech_round(macds[-1]-signal[-1]) if signal else None}
    bb = None
    if len(cs) >= 20:
        avg = _tech_avg(cs[-20:])
        sd = math.sqrt(sum((x-avg)**2 for x in cs[-20:])/20)
        bb = {"middle": _tech_round(avg), "upper": _tech_round(avg+2*sd), "lower": _tech_round(avg-2*sd)}
    tr = [max(b["high"]-b["low"], abs(b["high"]-a["close"]), abs(b["low"]-a["close"]))
          for a,b in zip(bars, bars[1:])]
    vol = [b["volume"] for b in prior]
    vol_avg = _tech_avg(vol) if len(vol) == 20 and all(v is not None for v in vol) else None
    last = bars[-1]
    return {"reference_price": price, "moving_averages": ma,
            "alignment_5_20_60_120": alignment, "ranges": windows,
            "support_candidates": support[:3], "resistance_candidates": resistance[:3], "at_reference": touches,
            "volume": {"last": last["volume"], "previous_20d_average": _tech_round(vol_avg),
                       "ratio": _tech_round(last["volume"]/vol_avg) if last["volume"] is not None and vol_avg else None},
            "RSI14_Wilder": _tech_round(rsi), "MACD_12_26_9": macd, "Bollinger_20_2": bb,
            "ATR14_Wilder": _tech_round(_tech_wilder(tr)),
            "recent_candles": bars[-5:]}


@mcp.tool()
def stock_history(code: str, days: int = 60, include_today: bool = True) -> str:
    """국내 종목 최근 1~800거래일 일봉(날짜, 시가·고가·저가·종가, 거래량)을 시간순 JSON으로 조회합니다.
    네이버 KRX 차트 기준이며 당일 봉은 잠정값입니다. include_today=False는 오늘(한국시간) 봉을 제외합니다.
    거래대금은 원천 필드 제공 시만 반환(없으면 null), 세션 범위·단위 미검증. 수정주가 여부 미확인."""
    try:
        bars, meta = _history_bars(code, days, include_today)
        return json.dumps({"code": code.upper(), **meta, "bars": bars}, ensure_ascii=False, allow_nan=False)
    except ValueError as e:
        return json.dumps({"code": code, "error": str(e)}, ensure_ascii=False)


@mcp.tool()
def stock_technical(code: str, include_today: bool = True) -> str:
    """국내 종목 기술적 분석: 최근 최대 300거래일 KRX 일봉으로 3·5·10·20·60·120·240일 단순이평,
    이격률, 5거래일 대비 기울기, 배열, 최근 고저 위치·고점 대비 조정률, 지지/저항 후보,
    거래량/직전20일 평균, RSI14, MACD(12,26,9), 볼린저밴드(20,2), ATR14, 최근 5일 OHLCV를 계산합니다.
    기준가와 이평선은 같은 차트 원천으로 계산합니다. 당일 봉은 잠정값, include_today=False는 오늘 제외.
    수정주가 여부 미확인, 지지/저항은 기계적 후보일 뿐 확정 아니다. 신규 상장 등 데이터 부족 항목은 null."""
    try:
        bars, meta = _history_bars(code, 300, include_today)
        result = _technical_values(bars)
        return json.dumps({"code": code.upper(), "as_of": bars[-1]["date"], **meta, **result,
                           "notes": ["지지·저항은 이평선 및 직전 20일 고저에 기반한 후보, 매매 신호 아님",
                                     "당일 거래량 비율은 미완결 누계일 수 있음",
                                     "RSI/ATR은 Wilder, MACD는 SMA 초기화 EMA, BB는 모집단 표준편차",
                                     "분할/권리락 등 조정 여부 미확인: 장기 이평선은 HTS와 다를 수 있음"]},
                          ensure_ascii=False, allow_nan=False)
    except ValueError as e:
        return json.dumps({"code": code, "error": str(e)}, ensure_ascii=False)


# 호스팅 플랫폼의 헬스체크용 엔드포인트. MCP 자체는 /mcp 에서 동작합니다.
@mcp.custom_route("/", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "korean-stock-mcp", "mcp": "/mcp"})


if __name__ == "__main__":
    # Streamable HTTP 트랜스포트로 실행. MCP 엔드포인트: http://<host>:<port>/mcp
    from dart_auth import run
    run(mcp, PORT)