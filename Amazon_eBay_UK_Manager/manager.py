import os,json,gzip,time,re,base64,urllib.request,urllib.parse,threading,webbrowser
from pathlib import Path
from bottle import route,request,response,static_file,default_app
from cheroot import wsgi

# Extend the parser only inside this manager process; original scraper files stay intact.
from amazon import parsers as amazon_parsers
_original_details_rows = amazon_parsers._details_rows
def extended_details_rows(doc):
    out = _original_details_rows(doc)
    roots = doc.select('#productDetails_feature_div, #productDetails, #prodDetails, #productFactsDesktopExpander, #productOverview_feature_div, #productDetailsExpander, #productDetailsAccordion, [id^="productDetails_"], [id^="productFacts"]')
    excluded = {'asin','best_sellers_rank','customer_reviews','customer_reviews_rank','feedback'}
    def add(label,value):
        label=(label or '').strip().rstrip(':').strip()
        value=(value or '').strip()
        if label and value and len(label)<100 and amazon_parsers.snake(label) not in excluded:
            out.setdefault(label,value)
    for root in roots:
        for row in root.select('tr'):
            cells=row.find_all(['th','td'],recursive=False)
            if len(cells)==2: add(amazon_parsers.text(cells[0]),amazon_parsers.text(cells[1]))
        for grid in root.select('.a-fixed-left-grid'):
            cols=grid.select('.a-fixed-left-grid-col')
            if len(cols)==2: add(amazon_parsers.text(cols[0]),amazon_parsers.text(cols[1]))
        for dt in root.select('dt'):
            dd=dt.find_next_sibling('dd')
            if dd: add(amazon_parsers.text(dt),amazon_parsers.text(dd))
    return out
amazon_parsers._details_rows=extended_details_rows
_original_product_page=amazon_parsers.product_page
def extended_product_page(html_text,site):
    result=_original_product_page(html_text,site)
    doc=amazon_parsers.soup(html_text)
    info={}
    for name,selector in {'ingredients':'#ingredients, #ingredients_feature_div','safety_information':'#safetyInformation, #safetyInformation_feature_div','directions':'#directions, #directions_feature_div','important_information':'#importantInformation, #important-information','warranty_information':'#warranty, #warranty_feature_div'}.items():
        node=doc.select_one(selector)
        if node:
            value=amazon_parsers.text(node)
            if value: info[name]=value
    result['supplementary_information']=info
    return result
amazon_parsers.product_page=extended_product_page

import routes
import seller_oauth
import seller_operations
ROOT=Path(__file__).resolve().parent
DATA=Path(os.environ.get('EBAY_DATABASE_PATH') or str(ROOT/'data'/'ebay')).expanduser().resolve(); DATA.mkdir(parents=True,exist_ok=True)
print('eBay database folder:', DATA)
lock=threading.RLock(); token=None; expiry=0
BASE='https://api.ebay.com'; TAX='/commerce/taxonomy/v1'
def call(path,params=None):
    global token,expiry
    with lock:
        if not token or time.time()>=expiry:
            a=os.environ.get('EBAY_CLIENT_ID'); b=os.environ.get('EBAY_CLIENT_SECRET')
            if not a or not b: raise ValueError('Configure eBay Production credentials')
            req=urllib.request.Request(BASE+'/identity/v1/oauth2/token',data=urllib.parse.urlencode({'grant_type':'client_credentials','scope':'https://api.ebay.com/oauth/api_scope'}).encode(),headers={'Authorization':'Basic '+base64.b64encode((a+':'+b).encode()).decode(),'Content-Type':'application/x-www-form-urlencoded'})
            with urllib.request.urlopen(req,timeout=60) as r: t=json.load(r)
            token=t['access_token']; expiry=time.time()+t['expires_in']-120
    req=urllib.request.Request(BASE+path+('?' + urllib.parse.urlencode(params) if params else ''),headers={'Authorization':'Bearer '+token,'Accept':'application/json'})
    with urllib.request.urlopen(req,timeout=600) as r: b=r.read()
    return json.loads(gzip.decompress(b) if b.startswith(b'\x1f\x8b') else b)
def cached(name,loader,refresh=False):
    p=DATA/(name+'.json')
    with lock:
        if p.exists() and not refresh: return json.loads(p.read_text(encoding='utf-8'))
        d=loader(); tmp=p.with_suffix('.tmp'); tmp.write_text(json.dumps(d,ensure_ascii=False),encoding='utf-8'); tmp.replace(p); return d
def tree(refresh=False): return cached('metadata',lambda:call(TAX+'/get_default_category_tree_id',{'marketplace_id':'EBAY_GB'}),refresh)['categoryTreeId']
def tax(method='',params=None): return call(TAX+'/category_tree/'+str(tree())+('/'+method if method else ''),params)
def cid(v):
    v=str(v)
    if not v.isdigit(): raise ValueError('Invalid category ID')
    return v
def aspects(c):
    c=cid(c)
    def load():
        p=DATA/'uk_item_specifics.json'
        if p.exists():
            for item in json.loads(p.read_text(encoding='utf-8')).get('categoryAspects',[]):
                if str(item.get('category',{}).get('categoryId'))==c: return {'aspects':item['aspects']}
        return tax('get_item_aspects_for_category',{'category_id':c})
    return cached('aspects_'+c,load)
def conditions(c=None,refresh=False):
    c=cid(c) if c else None
    return cached('conditions_'+c if c else 'uk_condition_policies',lambda:call('/sell/metadata/v1/marketplace/EBAY_GB/get_item_condition_policies',{'filter':'categoryIds:{'+c+'}'} if c else None),refresh)
ALIASES={'Brand':'brand_name brand','Model':'model_name model_number item_model_number model','Unit Quantity':'unit_count','Unit Type':'unit_count_type','Item Weight':'item_weight product_weight','Features':'other_special_features_of_the_product special_feature special_features features','Location':'target_use_body_part body_part','Main Purpose':'benefits product_benefits','Material':'material_type material','MPN':'manufacturer_part_number part_number mpn','Type':'product_type item_form','Suitable For':'recommended_uses_for_product suitable_for','Colour':'colour color','Number of Items':'number_of_items','Size':'size size_name','Country of Origin':'country_of_origin','Number in Pack':'number_in_pack number_of_pieces'}
ALIASES.update({'Formulation':'item_form formulation','Skin Type':'skin_type','Main Purpose':'benefits product_benefits','Body Area':'target_use_body_part use_for body_part recommended_uses_for_product','Location':'target_use_body_part use_for body_part','Scent':'scent_name scent','Volume':'item_volume volume','Size':'size size_name package_size_name','Features':'other_special_features_of_the_product special_feature special_features features material_features material_type_free','Type':'item_type_name product_type item_form','Manufacturer':'manufacturer','UPC':'upc','EAN':'ean','Ingredients':'ingredients'})
def norm(s): return re.sub(r'[^a-z0-9]+','_',str(s).lower()).strip('_')
def attributes(p):
    a={}
    def walk(d):
        for k,v in d.items():
            if isinstance(v,dict): walk(v)
            elif isinstance(v,(str,int,float)) and str(v).strip(): a[norm(k)]=str(v).strip()
            elif isinstance(v,list) and all(isinstance(x,str) for x in v): a[norm(k)]=', '.join(v)
    for k in ('overview','details','identifiers','specifications','measurements','item_details','features_and_specs','additional_details','product_information'):
        if isinstance(p.get(k),dict): walk(p[k])
    if isinstance(p.get('brand'),dict) and p['brand'].get('name'): a['brand']=p['brand']['name']
    for k,v in p.items():
        if v is not None and (k.startswith('Spec: ') or norm(k) in ('item_weight','unit_count','number_of_items','size')): a[norm(k.removeprefix('Spec: '))]=str(v)
    return a
def mapping(p,schema):
    a=attributes(p); out={}; missing=[]; review=[]
    for asp in schema.get('aspects',[]):
        n=asp['localizedAspectName']; con=asp.get('aspectConstraint',{}); v=next((a[k] for k in [norm(n)]+ALIASES.get(n,'').split() if a.get(k)), '')
        if n=='Main Purpose' and re.fullmatch(r'[a-z]+(?:_[a-z]+)+',v): v=v.replace('_',' ').title()
        if n=='Volume': v=re.sub(r'(?i)millilit(?:re|er)s?', 'ml',v)
        if n=='Features' and con.get('itemToAspectCardinality')=='MULTI':
            v='|'.join(dict.fromkeys(a[k] for k in [norm(n)]+ALIASES[n].split() if a.get(k)))
        if n in ('Unit Quantity','Unit Type'):
            m=re.fullmatch(r'(\d+(?:\.\d+)?)\s*(.*)',a.get('unit_count',''))
            if m:
                if n=='Unit Quantity': v=m[1].removesuffix('.0')
                elif m[2].lower() in ('count','pieces','unit','units'): v='Unit'
                elif m[2].lower() in ('ml','millilitre','millilitres','milliliter','milliliters'): v='ml'
                elif m[2].lower() in ('g','gram','grams'): v='g'
        allowed={norm(x['localizedValue']):x['localizedValue'] for x in asp.get('aspectValues',[])}
        if v and con.get('aspectMode')=='SELECTION_ONLY':
            parts=[v] if norm(v) in allowed or con.get('itemToAspectCardinality')!='MULTI' else re.split(r'[,;|]',v)
            if all(norm(x) in allowed for x in parts): v='|'.join(allowed[norm(x)] for x in parts)
            else: review.append({'field':n,'value':v,'reason':'Not a permitted selection'}); v=''
        if v and con.get('aspectMaxLength') and len(v)>con['aspectMaxLength']: review.append({'field':n,'value':v,'reason':'Too long'}); v=''
        if v: out['C:'+n]=v
        elif con.get('aspectRequired'): missing.append(n)
    return {'mapped':out,'missing_required':missing,'review':review,'source_attributes':a}
@route('/manager')
def manager():
    result=static_file('manager.html',root=str(ROOT))
    result.set_header('Cache-Control','no-store, no-cache, must-revalidate')
    return result
@route('/ebay-manager/<action>',method='POST')
def endpoint(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    try:
        p=request.json or {}; c=p.get('category_id'); q=p.get('q','')
        if action=='status': d={x.name:x.stat().st_size for x in DATA.glob('*.json')}
        elif action=='tree': d={'categoryTreeId':tree(True)}
        elif action=='categories': d={'categoryTreeVersion':cached('uk_categories',lambda:tax(),True).get('categoryTreeVersion')}
        elif action=='aspects': d={'categories':len(cached('uk_item_specifics',lambda:tax('fetch_item_aspects'),True).get('categoryAspects',[]))}; [x.unlink() for x in DATA.glob('aspects_*.json')]
        elif action=='conditions': d={'categories':len(conditions(refresh=True).get('itemConditionPolicies',[]))}; [x.unlink() for x in DATA.glob('conditions_*.json')]
        elif action=='suggest': d=tax('get_category_suggestions',{'q':q})
        elif action=='map': d=mapping(p['product'],aspects(c)); d['conditions']=conditions(c); d['category_id']=cid(c)
        else: raise ValueError('Unknown action')
        return json.dumps(d,ensure_ascii=False)
    except Exception as e:
        response.status=400; return json.dumps({'error':str(e)})
if __name__=='__main__':
    server=wsgi.Server(('127.0.0.1',8001),default_app(),numthreads=8)
    threading.Timer(2,lambda:webbrowser.open('http://127.0.0.1:8001/manager')).start()
    try: server.start()
    except KeyboardInterrupt: server.stop()
