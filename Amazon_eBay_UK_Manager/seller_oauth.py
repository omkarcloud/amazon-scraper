"""Seller OAuth consent. Tokens remain in memory for this local session."""
import os, time, secrets, base64, json, urllib.parse, urllib.request, threading
from bottle import route, request, response
LOCK=threading.RLock()
pending={}
tokens={}
SCOPE=' '.join('https://api.ebay.com/oauth/api_scope/'+x for x in ('sell.inventory','sell.account.readonly','sell.fulfillment'))
def config():
    vals=[os.getenv(k,'').strip() for k in ('EBAY_CLIENT_ID','EBAY_CLIENT_SECRET','EBAY_RUNAME')]
    if any(not v or v.startswith('YOUR_') for v in vals):
        raise ValueError('Configure App ID, Cert ID and RuName in local credentials.json.')
    return vals
def exchange(data):
    a,b,_=config()
    req=urllib.request.Request('https://api.ebay.com/identity/v1/oauth2/token',data=urllib.parse.urlencode(data).encode(),headers={'Authorization':'Basic '+base64.b64encode((a+':'+b).encode()).decode(),'Content-Type':'application/x-www-form-urlencoded'})
    with urllib.request.urlopen(req,timeout=60) as r: return json.load(r)
def accept(code,state):
    with LOCK:
        expires=pending.pop(state,0)
        if expires<time.time(): raise ValueError('Invalid or expired authorization state. Start again.')
        _,_,runame=config()
        result=exchange({'grant_type':'authorization_code','code':code,'redirect_uri':runame})
        tokens.clear(); tokens.update(result); tokens['expires_at']=time.time()+result['expires_in']-60
def access_token():
    with LOCK:
        if not tokens: raise ValueError('Connect to eBay first.')
        if time.time()>=tokens['expires_at']:
            result=exchange({'grant_type':'refresh_token','refresh_token':tokens['refresh_token'],'scope':SCOPE})
            tokens.update(result); tokens['expires_at']=time.time()+result['expires_in']-60
        return tokens['access_token']
@route('/ebay-auth/<action>',method='POST')
def auth(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    try:
        if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'): raise ValueError('Local dashboard origin required.')
        with LOCK:
            if action=='start':
                a,_,runame=config(); pending.clear(); state=secrets.token_urlsafe(32); pending[state]=time.time()+600
                result={'url':'https://auth.ebay.com/oauth2/authorize?'+urllib.parse.urlencode({'client_id':a,'redirect_uri':runame,'response_type':'code','scope':SCOPE,'state':state})}
            elif action=='finish':
                url=urllib.parse.urlsplit((request.json or {}).get('redirect_url',''))
                q=urllib.parse.parse_qs(url.query)
                if url.scheme not in ('https','http') or not q.get('code') or not q.get('state'): raise ValueError('Paste the full redirect URL containing code and state.')
                accept(q['code'][0],q['state'][0]); result={'connected':True}
            elif action=='status': result={'connected':bool(tokens),'expires_at':tokens.get('expires_at')}
            elif action=='disconnect': tokens.clear(); pending.clear(); result={'connected':False}
            elif action=='verify':
                req=urllib.request.Request('https://api.ebay.com/sell/inventory/v1/inventory_item?limit=1',headers={'Authorization':'Bearer '+access_token(),'Accept':'application/json'})
                with urllib.request.urlopen(req,timeout=60) as r: data=json.load(r)
                result={'connected':True,'inventory_total':data.get('total')}
            else: raise ValueError('Unknown action')
        return json.dumps(result)
    except Exception as e:
        response.status=400
        return json.dumps({'error':str(e) if isinstance(e,ValueError) else 'eBay authorization or API request failed. Check keyset, RuName and permissions.'})
