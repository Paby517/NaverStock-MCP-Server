import os,hashlib,base64,urllib.parse,asyncio
from unittest.mock import patch
from starlette.testclient import TestClient
from mcp.server.fastmcp import FastMCP
from starlette.responses import JSONResponse
import dart_auth
BASE="https://naverstock-mcp-server.onrender.com"
os.environ.update(DART_MCP_BASE_URL=BASE,DART_MCP_LOGIN_SECRET="l"*48,DART_MCP_CLIENT_SECRET="s"*48)
nav=FastMCP("nav",host="0.0.0.0",stateless_http=True,json_response=True)
@nav.tool()
def naver_demo()->str: return "naver"
@nav.custom_route("/",methods=["GET"])
async def health(request): return JSONResponse({"status":"ok"})
def init():return {"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}
H={"accept":"application/json, text/event-stream","content-type":"application/json"}
with TestClient(dart_auth.build_app(nav),base_url=BASE) as c:
    assert c.get("/").json()["status"]=="ok"
    assert c.post("/mcp",json=init(),headers=H).status_code==200
    unauthorized=c.post("/dart/mcp",json=init(),headers=H)
    assert unauthorized.status_code==401,unauthorized.text
    assert "oauth-protected-resource/dart/mcp" in unauthorized.headers.get("www-authenticate","")
    assert c.get(dart_auth.DART_META).json()["resource"]==BASE+"/dart/mcp"
    assert c.get(dart_auth.AUTH_META).json()["authorization_response_iss_parameter_supported"]
    assert c.get(dart_auth.DART_META).json()["authorization_servers"] == [c.get(dart_auth.AUTH_META).json()["issuer"]]
    verifier="a"*64
    challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    params={"response_type":"code","client_id":dart_auth.CLIENT_ID,"redirect_uri":dart_auth.DEFAULT_REDIRECT,"scope":dart_auth.SCOPE,"code_challenge":challenge,"code_challenge_method":"S256","state":"teststate","resource":BASE+"/dart/mcp"}
    res=c.get("/authorize",params=params,follow_redirects=False)
    assert res.status_code==302,res.text
    ticket=urllib.parse.parse_qs(urllib.parse.urlsplit(res.headers["location"]).query)["ticket"][0]
    assert c.get(res.headers["location"]).status_code==200
    assert c.post("/dart/login",data={"ticket":ticket,"secret":"bad"},headers={"Origin":BASE},follow_redirects=False).status_code==403
    res=c.post("/dart/login",data={"ticket":ticket,"secret":"l"*48},headers={"Origin":BASE},follow_redirects=False)
    assert res.status_code==303,res.text
    qs=urllib.parse.parse_qs(urllib.parse.urlsplit(res.headers["location"]).query);assert qs["iss"]==[BASE] and qs["state"]==["teststate"]
    data={"grant_type":"authorization_code","client_id":dart_auth.CLIENT_ID,"client_secret":"s"*48,"code":qs["code"][0],"redirect_uri":dart_auth.DEFAULT_REDIRECT,"code_verifier":verifier,"resource":BASE+"/dart/mcp"}
    bad=c.post("/token",data={**data,"client_secret":"bad"});assert bad.status_code==401,bad.text
    bad=c.post("/token",data={**data,"code_verifier":"b"*64});assert bad.status_code==400,bad.text
    res=c.post("/token",data=data);assert res.status_code==200,res.text
    token=res.json()["access_token"]
    assert c.post("/token",data=data).status_code==400
    headers={**H,"authorization":"Bearer "+token}
    assert c.post("/dart/mcp",json=init(),headers=headers).status_code==200
    r=c.post("/dart/mcp",headers=headers,json={"jsonrpc":"2.0","id":2,"method":"tools/list"});assert r.status_code==200,r.text
    names={t["name"] for t in r.json()["result"]["tools"]};assert len(names)==6 and "naver_demo" not in names,names
    r=c.post("/mcp",headers=H,json={"jsonrpc":"2.0","id":2,"method":"tools/list"})
    assert {t["name"] for t in r.json()["result"]["tools"]}=={"naver_demo"}
    with patch("dart_client.company_profile",return_value={"status":"000","corp_name":"test"}):
        r=c.post("/dart/mcp",headers=headers,json={"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dart_company_profile","arguments":{"corp_code":"00126380"}}})
        assert r.status_code==200 and "test" in r.text and not r.json()["result"].get("isError"),r.text
    assert c.post("/dart/mcp",headers={**H,"authorization":"Bearer "+token+"x"},json=init()).status_code==401
print("OAuth + PKCE + separate MCP tool sets + mock DART test passed")
