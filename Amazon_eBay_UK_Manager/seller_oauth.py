"""Seller OAuth consent. Refresh token encrypted locally with Windows DPAPI."""
import os, time, secrets, base64, json, urllib.parse, urllib.request, threading
from bottle import route, request, response
from manager_runtime import diagnostic_span
LOCK=threading.RLock()
pending={}
tokens={}
callback_status={'state':'idle'}
SCOPE='https://api.ebay.com/oauth/api_scope '+ ' '.join('https://api.ebay.com/oauth/api_scope/'+x for x in ('sell.inventory','sell.account.readonly','sell.fulfillment','sell.analytics.readonly','sell.finances','sell.marketing.readonly','commerce.catalog.readonly','sell.stores.readonly','commerce.notification.subscription.readonly'))
# Windows DPAPI binds encrypted credentials to the current Windows user.
from pathlib import Path
import ctypes, hashlib
from ctypes import wintypes
TOKEN_FILE=Path(os.environ.get('LOCALAPPDATA',str(Path.home())))/'Amazon_eBay_UK_Manager_Config'/'seller-token.dpapi'
class Blob(ctypes.Structure):
    _fields_=[('cbData',wintypes.DWORD),('pbData',ctypes.POINTER(ctypes.c_ubyte))]
def dpapi(data,decrypt=False):
    buf=ctypes.create_string_buffer(data)
    src=Blob(len(data),ctypes.cast(buf,ctypes.POINTER(ctypes.c_ubyte))); dst=Blob()
    crypt=ctypes.windll.crypt32
    fn=crypt.CryptUnprotectData if decrypt else crypt.CryptProtectData
    if not fn(ctypes.byref(src),None,None,None,None,1,ctypes.byref(dst)):
        raise OSError('Windows credential encryption failed')
    try: return ctypes.string_at(dst.pbData,dst.cbData)
    finally: ctypes.windll.kernel32.LocalFree(ctypes.cast(dst.pbData,ctypes.c_void_p))
def fingerprint():
    return hashlib.sha256((os.getenv('EBAY_CLIENT_ID','')+'|'+SCOPE).encode()).hexdigest()
def persist():
    if os.name!='nt' or not tokens.get('refresh_token'): return
    try:
        TOKEN_FILE.parent.mkdir(parents=True,exist_ok=True)
        temp=TOKEN_FILE.with_suffix('.tmp')
        temp.write_bytes(dpapi(json.dumps({'key':fingerprint(),'refresh_token':tokens['refresh_token']}).encode()))
        os.replace(temp,TOKEN_FILE)
    except Exception:
        print('Could not save encrypted eBay credentials; session remains available.')
def restore():
    if os.name!='nt' or not TOKEN_FILE.exists(): return
    try:
        saved=json.loads(dpapi(TOKEN_FILE.read_bytes(),True))
        if saved['key']==fingerprint():
            tokens.update(refresh_token=saved['refresh_token'],expires_at=0)
    except Exception:
        print('Saved eBay credentials unavailable; reconnect to eBay.')
restore()
def config():
    vals=[os.getenv(k,'').strip() for k in ('EBAY_CLIENT_ID','EBAY_CLIENT_SECRET','EBAY_RUNAME')]
    if any(not v or v.startswith('YOUR_') for v in vals):
        raise ValueError('Configure App ID, Cert ID and RuName in local credentials.json.')
    return vals
def exchange(data):
    a,b,_=config()
    req=urllib.request.Request('https://api.ebay.com/identity/v1/oauth2/token',data=urllib.parse.urlencode(data).encode(),headers={'Authorization':'Basic '+base64.b64encode((a+':'+b).encode()).decode(),'Content-Type':'application/x-www-form-urlencoded'})
    with diagnostic_span('eBay seller OAuth token exchange and JSON decode'):
        with urllib.request.urlopen(req,timeout=60) as r: return json.load(r)
def accept(code,state):
    with LOCK:
        expires=pending.pop(state,0)
        if expires<time.time(): raise ValueError('Invalid or expired authorization state. Start again.')
        _,_,runame=config()
        result=exchange({'grant_type':'authorization_code','code':code,'redirect_uri':runame})
        tokens.clear(); tokens.update(result); tokens['expires_at']=time.time()+result['expires_in']-60; persist()
def access_token():
    with LOCK:
        if not tokens: raise ValueError('Connect to eBay first.')
        if time.time()>=tokens['expires_at']:
            result=exchange({'grant_type':'refresh_token','refresh_token':tokens['refresh_token'],'scope':SCOPE})
            tokens.update(result); tokens['expires_at']=time.time()+result['expires_in']-60; persist()
        return tokens['access_token']
def browser_auth(url,state):
    """Observe only the dedicated, user-authorized OAuth browser session."""
    def report(stage,error=None):
        with LOCK:
            if state in pending or callback_status.get('attempt')==state:
                callback_status.update(state=stage,error=error)
        print('eBay OAuth:',stage,flush=True)
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            browser=pw.chromium.launch(channel='msedge',headless=False)
            try:
                context=browser.new_context()
                page=context.new_page()
                report('browser_open')
                page.goto(url,wait_until='commit',timeout=60000)
                deadline=time.monotonic()+570
                while time.monotonic()<deadline:
                    with LOCK:
                        if callback_status.get('attempt')!=state: return
                        if state not in pending:
                            if callback_status.get('state')=='success': return
                            raise ValueError('Authorization session expired or cancelled.')
                    if not context.pages: raise ValueError('Authentication window closed before completion.')
                    for tab in context.pages:
                        u=urllib.parse.urlsplit(tab.url)
                        if u.scheme!='https' or u.hostname!='auth2.ebay.com' or u.path!='/oauth2/ThirdPartyAuthSucessFailure': continue
                        q=urllib.parse.parse_qs(u.query)
                        if q.get('state')!=[state]: raise ValueError('OAuth state mismatch. Start a fresh connection.')
                        if q.get('isAuthSuccessful')!=['true'] or not q.get('code'): raise ValueError('eBay authorization declined or incomplete.')
                        report('exchanging')
                        accept(q['code'][0],state)
                        report('verifying')
                        try:
                            req=urllib.request.Request('https://api.ebay.com/sell/inventory/v1/inventory_item?limit=1',headers={'Authorization':'Bearer '+access_token(),'Accept':'application/json'})
                            with diagnostic_span('eBay seller OAuth inventory verification'):
                                with urllib.request.urlopen(req,timeout=30) as result: json.load(result)
                        except Exception:
                            report('verification_failed','Connected, but inventory API verification failed. Use Verify inventory access.')
                            return
                        report('success')
                        return
                    page.wait_for_timeout(500)
                raise ValueError('Authentication timed out. Start again.')
            finally:
                browser.close()
    except Exception as exc:
        report('failed',str(exc) if isinstance(exc,ValueError) else 'Browser or token exchange failed. Check Edge installation and eBay credentials.')
    finally:
        with LOCK: pending.pop(state,None)

@route('/ebay-auth/<action>',method='POST')
def auth(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    try:
        if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'): raise ValueError('Local dashboard origin required.')
        with LOCK:
            if action in ('start','start_browser'):
                a,_,runame=config(); pending.clear(); callback_status.update(state='waiting',error=None); state=secrets.token_urlsafe(32); pending[state]=time.time()+600; callback_status['attempt']=state
                result={'url':'https://auth.ebay.com/oauth2/authorize?'+urllib.parse.urlencode({'client_id':a,'redirect_uri':runame,'response_type':'code','scope':SCOPE,'state':state})}
                if action=='start_browser':
                    threading.Thread(target=browser_auth,args=(result['url'],state),daemon=True).start()
                    result={'started':True}
            elif action=='finish':
                url=urllib.parse.urlsplit((request.json or {}).get('redirect_url',''))
                q=urllib.parse.parse_qs(url.query)
                if url.scheme not in ('https','http') or not q.get('code') or not q.get('state'): raise ValueError('Paste the full redirect URL containing code and state.')
                accept(q['code'][0],q['state'][0]); result={'connected':True}
            elif action=='status': result={'connected':bool(tokens),'expires_at':tokens.get('expires_at'),'callback':{k:v for k,v in callback_status.items() if k!='attempt'}}
            elif action=='disconnect': TOKEN_FILE.unlink(missing_ok=True); tokens.clear(); pending.clear(); callback_status.clear(); callback_status['state']='idle'; result={'connected':False}
            elif action=='verify':
                req=urllib.request.Request('https://api.ebay.com/sell/inventory/v1/inventory_item?limit=1',headers={'Authorization':'Bearer '+access_token(),'Accept':'application/json'})
                with diagnostic_span('eBay seller OAuth inventory access verification'):
                    with urllib.request.urlopen(req,timeout=60) as r: data=json.load(r)
                result={'connected':True,'inventory_total':data.get('total')}
            else: raise ValueError('Unknown action')
        return json.dumps(result)
    except Exception as e:
        response.status=400
        return json.dumps({'error':str(e) if isinstance(e,ValueError) else 'eBay authorization or API request failed. Check keyset, RuName and permissions.'})

def start_callback():
    """Loopback HTTPS listener for the registered localhost:5001 callback."""
    import ssl
    from http.server import HTTPServer, BaseHTTPRequestHandler
    from pathlib import Path
    from datetime import datetime, timedelta, timezone
    from cryptography import x509
    from cryptography.x509.oid import NameOID
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    folder=Path(os.environ['LOCALAPPDATA'])/'Amazon_eBay_UK_Manager_Config'
    folder.mkdir(exist_ok=True)
    cert=folder/'callback-cert.pem'; key=folder/'callback-key.pem'
    if not cert.exists() or not key.exists():
        private=rsa.generate_private_key(public_exponent=65537,key_size=2048)
        name=x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,'localhost')])
        now=datetime.now(timezone.utc)
        signed=(x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(private.public_key()).serial_number(x509.random_serial_number()).not_valid_before(now-timedelta(days=1)).not_valid_after(now+timedelta(days=365)).add_extension(x509.SubjectAlternativeName([x509.DNSName('localhost')]),critical=False).sign(private,hashes.SHA256()))
        key.write_bytes(private.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()))
        cert.write_bytes(signed.public_bytes(serialization.Encoding.PEM))
    class Callback(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_GET(self):
            parsed=urllib.parse.urlsplit(self.path)
            if parsed.path.rstrip('/')!='/ebay/callback':
                self.send_error(404); return
            q=urllib.parse.parse_qs(parsed.query)
            try:
                if not q.get('code') or not q.get('state'): raise ValueError('Authorization declined or incomplete')
                accept(q['code'][0],q['state'][0])
                callback_status.update(state='success',error=None)
                message='Successfully connected to eBay. Return to the manager tab.'
            except Exception as exc:
                callback_status.update(state='failed',error=str(exc) if isinstance(exc,ValueError) else 'Token exchange failed; verify RuName and credentials')
                message='Connection unsuccessful. Return to the manager and start again.'
            self.send_response(200); self.send_header('Content-Type','text/html; charset=utf-8'); self.send_header('Cache-Control','no-store'); self.send_header('Referrer-Policy','no-referrer'); self.end_headers()
            self.wfile.write(('<html><title>eBay connection</title><body><h2>'+message+'</h2><script>history.replaceState(null,"","/ebay/callback")</script></body></html>').encode())
    server=HTTPServer(('127.0.0.1',5001),Callback)
    ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(cert,key); server.socket=ctx.wrap_socket(server.socket,server_side=True)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    print('eBay HTTPS callback listening on localhost:5001')
try:
    start_callback()
except Exception as exc:
    print('Automatic eBay callback unavailable:',str(exc))
