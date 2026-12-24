"""Private, single-user KIS MCP OAuth gate. No KIS tools on public /mcp.
SDK handles OAuth request, client authentication, PKCE and token responses.
No refresh token or dynamic registration; 12-hour signed access tokens survive
a free-host restart. Rotate either secret to invalidate all access tokens.
"""
import base64
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import time
from contextlib import asynccontextmanager, AsyncExitStack
from urllib.parse import urlencode, urlsplit

import uvicorn
from cryptography.fernet import Fernet, InvalidToken
from mcp.server.fastmcp import FastMCP
from mcp.server.auth.provider import AccessToken, AuthorizationCode, AuthorizationParams, AuthorizeError, TokenError
from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from mcp.types import ToolAnnotations
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse
from starlette.routing import Route, Mount
import kis_client

CLIENT_ID = "olive-kis-mcp"
SCOPE = "kis:read"
DEFAULT_REDIRECT = "https://chatgpt.com/connector_platform_oauth_redirect"
KIS_PATH = "/mcp"
KIS_META = "/.well-known/oauth-protected-resource" + KIS_PATH
AUTH_META = "/.well-known/oauth-authorization-server/kis"
TTL = 12 * 60 * 60
LOGIN_TTL = 600

def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

def unb64(data):
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))

def equal(a, b):
    return hmac.compare_digest(a.encode(), b.encode())

class PersonalOAuth:
    def __init__(self, base, login_secret, client_secret, redirect):
        self.base = base.rstrip("/")
        self.audience = self.base + KIS_PATH
        self.login_secret = login_secret
        self.client_secret = client_secret
        self.redirect = redirect
        self.signing_key = hmac.digest(client_secret.encode(), b"kis-access-v1:" + login_secret.encode(), "sha256")
        # Login state must survive free-host restarts. Encrypt/authenticate the
        # ticket separately from access tokens and bind it to a browser cookie.
        self.ticket_cipher = Fernet(base64.urlsafe_b64encode(hmac.digest(self.signing_key,b"kis-login-ticket-v1","sha256")))
        self.nonce_key = hmac.digest(self.signing_key,b"kis-login-cookie-v1","sha256")
        self.used_tickets = {}
        self.codes = {}
        self.failures = []
        self.client = OAuthClientInformationFull(
            client_id=CLIENT_ID, client_secret=client_secret, redirect_uris=[redirect],
            token_endpoint_auth_method="client_secret_post", grant_types=["authorization_code"],
            response_types=["code"], scope=SCOPE,
        )

    def prune(self):
        now = time.time()
        self.used_tickets = {k: v for k, v in self.used_tickets.items() if v > now}
        self.codes = {k: v for k, v in self.codes.items() if v.expires_at > now}
        self.failures = [t for t in self.failures if t > now - 60]

    async def get_client(self, client_id):
        return self.client if client_id == CLIENT_ID else None

    async def register_client(self, client_info):
        raise NotImplementedError("Static client only")

    async def authorize(self, client, params):
        self.prune()
        if len(self.used_tickets) >= 100 or len(self.codes) >= 100:
            raise AuthorizeError("temporarily_unavailable", "Try again later")
        if params.resource not in (None, self.audience) or params.scopes not in (None, [], [SCOPE]):
            raise AuthorizeError("invalid_request", "Unsupported resource or scope")
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", params.code_challenge):
            raise AuthorizeError("invalid_request", "PKCE S256 is required")
        if str(params.redirect_uri) != self.redirect or client.client_id != CLIENT_ID:
            raise AuthorizeError("invalid_request", "Unsupported client or redirect")
        ticket = self.ticket_cipher.encrypt(params.model_dump_json().encode()).decode("ascii")
        if len(ticket)>3000:
            raise AuthorizeError("invalid_request", "Authorization request too long")
        return self.base + "/login?" + urlencode({"ticket":ticket})

    def ticket_id(self, ticket):
        return hashlib.sha256(ticket.encode()).hexdigest()

    def decode_ticket(self, ticket):
        if not isinstance(ticket,str) or not ticket or len(ticket)>3000:
            return None
        try:
            if self.ticket_id(ticket) in self.used_tickets:
                return None
            params = AuthorizationParams.model_validate_json(self.ticket_cipher.decrypt(ticket.encode("ascii"), ttl=LOGIN_TTL))
            if str(params.redirect_uri)!=self.redirect or params.resource not in (None,self.audience) or params.scopes not in (None,[],[SCOPE]) or not re.fullmatch(r"[A-Za-z0-9_-]{43}",params.code_challenge):
                return None
            return params
        except (InvalidToken,ValueError,TypeError,UnicodeError):
            return None

    def login_nonce(self,ticket):
        return b64(hmac.digest(self.nonce_key,ticket.encode(),"sha256"))

    async def load_authorization_code(self, client, authorization_code):
        self.prune()
        return self.codes.get(authorization_code)

    async def exchange_authorization_code(self, client, authorization_code):
        code = self.codes.pop(authorization_code.code, None)
        if code is None or code.expires_at <= time.time():
            raise TokenError("invalid_grant", "Expired or already used")
        claims = {"iss":self.base,"aud":self.audience,"sub":"owner","client_id":CLIENT_ID,
                  "scope":SCOPE,"exp":int(time.time()) + TTL,"jti":secrets.token_urlsafe(16)}
        payload = b64(json.dumps(claims, separators=(",",":")).encode())
        token = payload + "." + b64(hmac.digest(self.signing_key, payload.encode(), "sha256"))
        return OAuthToken(access_token=token, expires_in=TTL, scope=SCOPE)

    async def load_access_token(self, token):
        if len(token) > 4096:
            return None
        try:
            payload, signature = token.split(".")
            if not hmac.compare_digest(unb64(signature), hmac.digest(self.signing_key,payload.encode(),"sha256")):
                return None
            claims = json.loads(unb64(payload))
            if (claims["iss"], claims["aud"], claims["client_id"], claims["sub"], claims["scope"]) != (self.base,self.audience,CLIENT_ID,"owner",SCOPE):
                return None
            if type(claims["exp"]) is not int or claims["exp"] <= time.time():
                return None
            return AccessToken(token=token, client_id=CLIENT_ID, scopes=[SCOPE], expires_at=claims["exp"], resource=self.audience, subject="owner")
        except (ValueError, KeyError, TypeError, UnicodeError):
            return None

    async def load_refresh_token(self, client, refresh_token):
        return None

    async def exchange_refresh_token(self, client, refresh_token, scopes):
        raise TokenError("unsupported_grant_type", "Please reconnect")

    async def revoke_token(self, token):
        raise NotImplementedError("Rotate server secrets to revoke issued tokens")

    async def login(self, request:Request):
        self.prune()
        headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer","X-Frame-Options":"DENY",
                 "Content-Security-Policy":"default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"}
        if request.method == "GET":
            ticket=request.query_params.get("ticket","")
            params=self.decode_ticket(ticket)
            if params is None:
                return HTMLResponse("KIS-A01: Authorization session expired or unavailable. Start a new connection in ChatGPT.",status_code=400,headers=headers)
            nonce=self.login_nonce(ticket)
            page = '<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>올리브 KIS 인증</title><h1>올리브 KIS 읽기 전용 연결</h1><p>Render에서 설정한 KIS_MCP_LOGIN_SECRET을 입력하세요. KIS API 인증키는 입력하지 마세요.</p><form method="post" action="/kis/login"><input type="hidden" name="ticket" value="'+html.escape(ticket,quote=True)+'"><label>개인 연결 비밀번호 <input type="password" name="secret" required autocomplete="current-password"></label><button type="submit">연결 허용</button></form></html>'
            # Keep the real Origin on same-origin HTML form POSTs; no-referrer
            # can turn Origin into null. strict-origin also hides the ticket URL.
            # POST responses retain no-referrer for the OAuth callback redirect.
            response=HTMLResponse(page,headers={**headers,"Referrer-Policy":"strict-origin"})
            response.set_cookie("kis_login_nonce",nonce,max_age=LOGIN_TTL,secure=True,httponly=True,samesite="lax",path="/kis/login")
            return response
        if request.headers.get("origin") != self.base.removesuffix("/kis"):
            return HTMLResponse("Invalid origin",status_code=403,headers=headers)
        if len(self.failures)>=10:
            return HTMLResponse("Too many attempts. Try again later.",status_code=429,headers=headers)
        try:
            if int(request.headers.get("content-length","0"))>4096:
                return HTMLResponse("Invalid request",status_code=400,headers=headers)
            form=await request.form()
            ticket=form.get("ticket","")
            supplied=form.get("secret","")
            if isinstance(ticket,str) and len(ticket)<=3000 and self.ticket_id(ticket) in self.used_tickets:
                return HTMLResponse("KIS-A05: This login has already been approved. Return to the ChatGPT tab or start a new connection.",status_code=409,headers=headers)
            params=self.decode_ticket(ticket)
            nonce=request.cookies.get("kis_login_nonce","")
            # Distinguish user-actionable failures without exposing any token or secret.
            # Password mismatch is reported only after a valid ticket and nonce.
            problem = None
            if params is None:
                problem = "KIS-A01: Authorization session expired or unavailable. Start a new connection in ChatGPT."
            elif not nonce:
                problem = "KIS-A02: Login session cookie missing. Allow cookies for this site and reconnect in the same browser."
            elif not equal(nonce,self.login_nonce(ticket)):
                problem = "KIS-A03: Login session cookie does not match. Close old login tabs and reconnect."
            elif not isinstance(supplied,str) or not equal(supplied,self.login_secret):
                problem = "KIS-A04: Incorrect login password. Copy KIS_MCP_LOGIN_SECRET, not the client secret or API key."
            if problem:
                self.failures.append(time.time())
                return HTMLResponse(problem,status_code=403,headers=headers)
            if len(self.used_tickets)>=100 or len(self.codes)>=100:
                return HTMLResponse("Too many active authorizations. Try again later.",status_code=429,headers=headers)
            # Reject repeat submissions within this process. OAuth codes remain
            # single-use and fail closed if the code store is lost on restart.
            self.used_tickets[self.ticket_id(ticket)]=time.time()+LOGIN_TTL
            code=secrets.token_urlsafe(32)
            self.codes[code]=AuthorizationCode(code=code,scopes=[SCOPE],expires_at=time.time()+120,
                client_id=CLIENT_ID,code_challenge=params.code_challenge,redirect_uri=params.redirect_uri,
                redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,resource=self.audience,subject="owner")
            query={"code":code,"iss":self.base}
            if params.state is not None: query["state"]=params.state
            # Show approval before navigating, for mobile browsers that silently
            # fail to follow a cross-origin POST redirect. The exact registered
            # callback remains unchanged; never expose the value as page text.
            callback=self.redirect+"?"+urlencode(query)
            page=('<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">'
                  '<title>KIS 인증 승인 완료</title><h1>KIS 인증 승인 완료</h1>'
                  '<p>개인 연결 비밀번호가 확인되었습니다.</p>'
                  '<p>아래 링크를 2분 안에 한 번 눌러 ChatGPT 연결을 마무리하세요.</p>'
                  '<p><a rel="noreferrer" href="'+html.escape(callback,quote=True)+'">ChatGPT로 돌아가기</a></p>'
                  '<p>인증 코드를 재발급하려면 ChatGPT에서 새로 연결하세요.</p></html>')
            response=HTMLResponse(page,headers=headers)
            response.delete_cookie("kis_login_nonce",path="/kis/login",secure=True,httponly=True,samesite="lax")
            return response
        except (ValueError,TypeError):
            return HTMLResponse("Invalid authorization request",status_code=400,headers=headers)

def setup_kis():
    base=os.environ.get("DART_MCP_BASE_URL","").rstrip("/")
    secret=os.environ.get("KIS_MCP_LOGIN_SECRET","")
    client_secret=os.environ.get("KIS_MCP_CLIENT_SECRET","")
    redirect=os.environ.get("KIS_MCP_REDIRECT_URI",DEFAULT_REDIRECT)
    if not base or len(secret)<32 or len(client_secret)<32 or equal(secret,client_secret):
        return None
    if any(value in (secret, client_secret) for value in (os.getenv("DART_MCP_LOGIN_SECRET"),os.getenv("DART_MCP_CLIENT_SECRET"),os.getenv("KIS_APP_KEY"),os.getenv("KIS_APP_SECRET"))):
        return None
    uri=urlsplit(base)
    target=urlsplit(redirect)
    if uri.scheme!="https" or not uri.hostname or uri.path or uri.query or uri.fragment or uri.username or uri.password:
        return None
    if target.scheme!="https" or target.netloc!="chatgpt.com" or target.query or target.fragment or not (redirect==DEFAULT_REDIRECT or re.fullmatch(r"/connector/oauth/[A-Za-z0-9_-]+",target.path)):
        return None
    issuer=base+"/kis"
    p=PersonalOAuth(issuer,secret,client_secret,redirect)
    server=FastMCP("olive-kis",stateless_http=True,json_response=True,streamable_http_path="/mcp",
        transport_security=TransportSecuritySettings(allowed_hosts=[uri.netloc],allowed_origins=[base,"https://chatgpt.com"]),
        auth_server_provider=p,auth=AuthSettings(issuer_url=issuer,resource_server_url=p.audience,
            required_scopes=[SCOPE],client_registration_options=ClientRegistrationOptions(enabled=False,valid_scopes=[SCOPE],default_scopes=[SCOPE]),
            revocation_options=RevocationOptions(enabled=False)))
    annotation=ToolAnnotations(readOnlyHint=True,destructiveHint=False,idempotentHint=True,openWorldHint=True)

    @server.tool(annotations=annotation)
    def kis_stock_price(stock_code:str,market:str="J")->dict:
        """국내주식 현재가와 상태 원본. J=KRX, NX=NXT, UN=통합. 실계좌 API 조회 전용."""
        return kis_client.quote(stock_code,market)
    @server.tool(annotations=annotation)
    def kis_market_index(market:str)->dict:
        """KOSPI, KOSDAQ, KOSPI200 지수 현재값."""
        return kis_client.index(market)
    @server.tool(annotations=annotation)
    def kis_market_investor_daily(market:str,date:str)->dict:
        """KOSPI/KOSDAQ 시장별 투자자 일별 동향. YYYY-MM-DD."""
        return kis_client.investor(market,date)
    @server.tool(annotations=annotation)
    def kis_stock_daily_bars(stock_code:str,start:str,end:str,market:str="J",adjusted:bool=True)->dict:
        """일봉 한 페이지. 날짜 YYYY-MM-DD. 전체 기간 확보를 보장하지 않으므로 실제 반환 날짜 확인 후 분할 조회."""
        return kis_client.daily(stock_code,start,end,market,adjusted)
    @server.tool(annotations=annotation)
    def kis_stock_minute_bars(stock_code:str,date:str,end_time:str="153000",market:str="J")->dict:
        """과거 분봉 1페이지. YYYY-MM-DD, HHMMSS. 5분봉/3일치 완전성은 별도 집계 및 검증 필요."""
        return kis_client.minute(stock_code,date,end_time,market)

    @server.tool(annotations=annotation)
    def kis_watchlist_groups()->dict:
        """자신의 HTS 관심종목 그룹 목록 조회. Render에 KIS_HTS_ID 설정 필요. 변경하지 않음."""
        return kis_client.watch_groups()
    @server.tool(annotations=annotation)
    def kis_watchlist_stocks(group_code:str)->dict:
        """관심종목 그룹별 종목 조회. 그룹 목록에서 받은 3자리 group_code 사용. 변경하지 않음."""
        return kis_client.watch_stocks(group_code)
    @server.tool(annotations=annotation)
    def kis_multi_stock_price(stock_codes:list[str],market:str="J")->dict:
        """1~30개 국내주식 현재가 일괄 조회. J=KRX, NX=NXT. 관심종목 등록 또는 변경 아님."""
        return kis_client.multi_quote(stock_codes,market)

    @server.custom_route("/login",methods=["GET","POST"])
    async def login(request:Request):
        return await p.login(request)
    app=server.streamable_http_app()
    async def metadata(_request):
        return JSONResponse({"issuer":issuer,"authorization_endpoint":issuer+"/authorize",
            "token_endpoint":issuer+"/token","response_types_supported":["code"],
            "grant_types_supported":["authorization_code"],"token_endpoint_auth_methods_supported":["client_secret_post"],
            "code_challenge_methods_supported":["S256"],"authorization_response_iss_parameter_supported":True,
            "scopes_supported":[SCOPE]},headers={"Cache-Control":"no-store"})
    async def protected_metadata(_request):
        return JSONResponse({"resource":p.audience,"authorization_servers":[issuer],"scopes_supported":[SCOPE],
            "bearer_methods_supported":["header"]},headers={"Cache-Control":"no-store"})
    return app, metadata, protected_metadata
