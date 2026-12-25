# 개인용 Automate 시세 조회 (v1)

기존 KIS MCP의 읽기 전용 복수 종목 시세 조회를 재사용한다. 주문, 계좌 조회,
관심종목 변경, 서버에 감시 목표 저장 또는 알림 전송은 하지 않는다.

## 배포 및 인증

- 기존 서비스에 **새 환경변수** `KIS_WATCH_API_TOKEN`을 추가한다.
- 기기/암호관리자에서 생성한 별도의 무작위 비밀값(권장 32바이트 이상의
  무작위 값; 예: 64자리 hex)을 사용한다. 영문 대소문자, 숫자, 하이픈,
  밑줄만 허용하며 길이는 32~256자이다. 실제 값을 GitHub, 채팅, URL,
  스크린샷, 공유 Automate 플로우에 넣지 않는다.
- KIS 앱키/앱시크릿, MCP 로그인·클라이언트 시크릿과 다른 값을 사용한다.
  기존 자격 증명 환경변수는 그대로 유지한다.
- 키가 없거나 형식이 잘못되거나 기존 비밀값을 재사용하면 신규 주소만 503.
- HTTPS만 사용하고 인증값은 Authorization 헤더에 넣는다.

## Request

`POST /watch/v1/quotes` (기존 MCP /kis/mcp와 별도)

Headers:
```
Content-Type: application/json
Authorization: Bearer YOUR_PRIVATE_WATCH_TOKEN
```

JSON:
```json
{"market":"J","stock_codes":["005930","000660"]}
```

- J = KRX, NX = NXT. 시장을 명시한다.
- 종목코드 1~30개, 중복 불가, 6자리 영문 대문자/숫자 문자열.
- 시장별로 따로 호출한다. 신규 경로에는 동시 요청 1개, 최소 2초 간격 제한.
  기존 MCP의 호출량과 별개인 앱 자체 제한이며 KIS의 공식 호출 한도를 대체하지 않는다.
- 정상 사용 예: 장중 30초 간격의 실제 감시 요청, 시장별 호출 간격 2초 이상.
  Render 무료 서비스의 재시작/절전, 네트워크 실패, API 제한에 대비한다.

## Response

아래는 형식 설명용 가상 응답이다.

```json
{
  "status":"ok",
  "source":"KIS Open API",
  "market":"J",
  "retrieved_at":"2026-12-25T21:39:53+09:00",
  "quote_timestamp":null,
  "freshness_verified":false,
  "quotes":[
    {"code":"005930","status":"ok","name":"삼성전자","price":100000},
    {"code":"000660","status":"ok","name":"SK하이닉스","price":200000}
  ]
}
```

- HTTP 200의 status=partial은 일부 조회 누락/오류이다. 각 행의 status 확인.
  오류 행은 price가 없으며 0으로 대체하지 않는다. 응답 순서는 요청 순서.
- 400 잘못된 입력, 401 인증 실패, 405 잘못된 HTTP 메서드,
  413 본문 크기 초과, 415 JSON 아님/지원하지 않는 인코딩,
  429 호출 과다(Retry-After: 2), 502 KIS 조회 실패/모든 행 실패,
  503 신규 API 미설정/비활성.
- 429/502/503/타임아웃 시 알림을 발송하지 않고 실패 상태를 표시한다.
  지수 백오프 등 재시도와 연속 실패 알림을 모바일 쪽에서 구현한다.
- retrieved_at은 서버의 수신 시각이지 체결 시각이 아니다. 기존 KIS 일괄
  응답에는 검증된 체결 시각이 없으므로 최신성 플래그는 항상 false.
  장마감/휴장 데이터나 일시적으로 오래된 시세일 수 있다. 가격 알림을
  실시간으로 보장하지 않으며, 장중·휴장·데이터 신선도 검증을 다음 단계로
  별도로 진행한다. 가격 조회가 실패하거나 불확실한 경우 주문을 실행하지 않는다.

## 검증

`python -m unittest -v test_kis_watch`

오프라인 모의 KIS 응답을 이용한다. 실제 API 키 없이 실행 가능하다.
기존 Naver MCP 초기화 및 DART/KIS OAuth 경로의 보호 상태도 검사한다.
실제 Render 배포 후에는 정상 키/틀린 키/키 누락/복수 종목 조회를 확인하고,
장중 실시간성 및 모바일 화면 꺼짐·네트워크 오류 등을 별도 검증한다.

## 국내 증시 개장일 확인

`GET /watch/v1/calendar` — 동일한 Authorization: Bearer 헤더 사용.
본문, 날짜 파라미터, 추가 인증키 없이 서버의 **현재 한국시간 날짜**만 조회한다.
기존 시세 경로의 입력·응답은 변경되지 않으며, 시세 경로 자체에 개장일
강제를 추가하지 않는다. Automate에서 개장일 확인을 먼저 수행해야 한다.

HTTP 200 예시(가상 응답):

```json
{"status":"ok","source":"KIS Open API","date":"2026-12-31","is_open":false,"checked_at":"2026-12-31T08:00:00+09:00","session_hours_verified":false,"cached":false}
```

- KIS 국내휴장일조회 CTCA0903R, GET /uapi/domestic-stock/v1/quotations/chk-holiday.
  요청 BASS_DT(YYYYMMDD), CTX_AREA_FK="", CTX_AREA_NK="".
- 응답 output 배열에서 bass_dt의 정확한 당일 일치 행 1개만 받아들인다.
  opnd_yn="Y"는 true, "N"은 false. 누락·충돌·불명확한 응답은 502.
- 성공 결과는 KST 날짜별로 프로세스 메모리에 저장하고 동시 호출은 한 개만 허용한다.
  실패 후 300초 동안 추가 KIS 호출을 금지하고 429/Retry-After를 반환한다.
  Render 재시작 시 서버 캐시는 사라지므로 Automate에서도 당일 성공 결과를
  재사용한다. 서버 재시작에 걸친 1일 1회 호출을 절대 보장하지는 않는다.
- 클라이언트는 HTTP 200, status=ok, date가 현재 KST 날짜와 일치하고
  is_open이 명시적인 true일 때만 시세 조회를 진행한다. false이면 다음
  평일 오전까지 대기한다. 오류/불확실할 때는 조회하지 않고 재시도한다.
- 개장일 여부는 특별 개장·종료시간, NXT 종목별 거래 가능 여부, 현재 세션
  및 가격의 최신성을 보장하지 않는다. 해당 기능은 별도 검증/처리가 필요하다.
- 배포 후 실제 개장·휴장 응답과 날짜 및 캐시를 확인한다. 오프라인 모의
  테스트는 실제 KIS 인증이나 운영 환경을 검증하지 않는다.
