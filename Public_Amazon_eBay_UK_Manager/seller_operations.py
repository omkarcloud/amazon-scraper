"""Explicitly confirmed seller operations using eBay Sell REST APIs."""
import json, urllib.request, urllib.parse, urllib.error
from bottle import route,request,response
from seller_oauth import access_token
BASE='https://api.ebay.com/sell'
def api(method,path,body=None,params=None):
    url=BASE+path+('?' + urllib.parse.urlencode(params) if params else '')
    req=urllib.request.Request(url,method=method,data=json.dumps(body).encode() if body is not None else None,headers={'Authorization':'Bearer '+access_token(),'Content-Type':'application/json','Content-Language':'en-GB','Accept':'application/json'})
    with urllib.request.urlopen(req,timeout=90) as r:
        data=r.read()
        return json.loads(data) if data else {'success':True}
def ident(v):
    if not isinstance(v,str) or not v.strip(): raise ValueError('Identifier required')
    return urllib.parse.quote(v.strip(),safe='')
def quantity(v):
    if type(v) is not int or v<0: raise ValueError('Quantity must be a nonnegative integer')
    return v
def money(v):
    from decimal import Decimal
    x=Decimal(str(v))
    if not x.is_finite() or x<=0 or x!=x.quantize(Decimal('.01')): raise ValueError('Enter a positive GBP price with at most two decimals')
    return {'value':str(x.quantize(Decimal('.01'))),'currency':'GBP'}
def normalize_aspects(product):
    aspects=product.get('aspects',{})
    for name,values in aspects.items():
        if isinstance(values,str): values=[values]
        result=[]
        for value in values:
            value=str(value).strip()
            parts=value.split('|')
            if name.casefold()=='features':
                parts=[part for segment in parts for part in segment.split(',')]
            for part in parts:
                part=part.strip()
                if not part: continue
                if len(part)>65: raise ValueError(f'{name}: value exceeds 65 characters: {part}. Shorten this individual value before saving.')
                if part not in result: result.append(part)
        aspects[name]=result
    return product
def find_unpublished(sku):
    ident(sku)
    offers=[]; offset=0
    while True:
        try: page=api('GET','/inventory/v1/offer',params={'sku':sku,'marketplace_id':'EBAY_GB','limit':50,'offset':offset})
        except urllib.error.HTTPError as e:
            if e.code==404: return None
            raise
        batch=page.get('offers',[])
        offers.extend(o for o in batch if o.get('sku')==sku and o.get('marketplaceId')=='EBAY_GB')
        if not page.get('next') and offset+len(batch)>=page.get('total',0): break
        if not batch: break
        offset+=len(batch)
    if not offers: return None
    if len(offers)!=1 or offers[0].get('status')!='UNPUBLISHED' or offers[0].get('format')!='FIXED_PRICE':
        raise ValueError('SKU has an active or ambiguous offer; unpublished item update blocked')
    return offers[0]
@route('/seller/<action>',method='POST')
def seller(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    try:
        if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'): raise ValueError('Local dashboard origin required')
        p=request.json or {}; offset=max(0,int(p.get('offset',0))); page={'limit':50,'offset':offset}
        if action=='inventory': d=api('GET','/inventory/v1/inventory_item',params=page)
        elif action=='my_items':
            items=api('GET','/inventory/v1/inventory_item',params=page)
            rows=[]
            for item in items.get('inventoryItems',[]):
                sku=item['sku']; offers=[]; pos=0
                try:
                    while True:
                        result=api('GET','/inventory/v1/offer',params={'sku':sku,'marketplace_id':'EBAY_GB','limit':50,'offset':pos})
                        batch=result.get('offers',[]); offers.extend(batch); pos+=len(batch)
                        if not batch or (not result.get('next') and pos>=result.get('total',0)): break
                except urllib.error.HTTPError as e:
                    if e.code!=404: raise
                rows.extend({'item':item,'offer':o} for o in offers if o.get('marketplaceId')=='EBAY_GB')
            d={'rows':rows,'total':items.get('total',0),'next':items.get('next'),'offset':offset,'count':len(items.get('inventoryItems',[]))}
        elif action=='offers':
            sku=p.get('sku','')
            if not isinstance(sku,str) or not sku.strip() or len(sku.strip())>50: raise ValueError('Enter a valid SKU of up to 50 characters')
            d=api('GET','/inventory/v1/offer',params={'sku':sku.strip(),'marketplace_id':'EBAY_GB','limit':50,'offset':offset})
        elif action=='find_unpublished':
            o=find_unpublished(p['sku']); d={'found':bool(o),'offer':o}
        elif action=='get_offer': d=api('GET','/inventory/v1/offer/'+ident(p['offer_id']))
        elif action=='get_item': d=api('GET','/inventory/v1/inventory_item/'+ident(p['sku']))
        elif action=='orders':
            from datetime import datetime, timedelta, timezone
            days=int(p.get('days',90))
            if days not in (7,30,90): raise ValueError('Order period must be 7, 30 or 90 days')
            if days<90:
                since=(datetime.now(timezone.utc)-timedelta(days=days)).isoformat(timespec='milliseconds').replace('+00:00','Z')
                page['filter']='creationdate:['+since+'..]'
            d=api('GET','/fulfillment/v1/order',params=page)
        elif action=='order': d=api('GET','/fulfillment/v1/order/'+ident(p['order_id']))
        elif action=='policies':
            d={k:api('GET','/account/v1/'+k,params={'marketplace_id':'EBAY_GB'}) for k in ('payment_policy','return_policy','fulfillment_policy')}
            d['locations']=api('GET','/inventory/v1/location',params=page)
        else:
            if p.get('confirmed') is not True: raise ValueError('Explicit confirmation required')
            if action=='create':
                sku=ident(p['sku']); item=p['item']; offer=p['offer']
                if offer.get('marketplaceId')!='EBAY_GB' or offer.get('format')!='FIXED_PRICE': raise ValueError('UK fixed price offers only')
                offer['pricingSummary']={'price':money(offer['pricingSummary']['price']['value'])}
                offer['availableQuantity']=quantity(offer['availableQuantity'])
                offer['sku']=p['sku']
                item['availability']['shipToLocationAvailability']['quantity']=quantity(item['availability']['shipToLocationAvailability']['quantity'])
                # Avoid replacing an existing inventory item.
                try: api('GET','/inventory/v1/inventory_item/'+sku)
                except urllib.error.HTTPError as e:
                    if e.code!=404: raise
                else: raise ValueError('SKU already exists; use update operations')
                normalize_aspects(item['product'])
                api('PUT','/inventory/v1/inventory_item/'+sku,item)
                try: d=api('POST','/inventory/v1/offer',offer)
                except Exception as e: raise ValueError('Inventory item created but offer creation failed. Inspect SKU before retrying.') from e
            elif action in ('update_unpublished','revise_published'):
                sku=p['sku']; expected='PUBLISHED' if action=='revise_published' else 'UNPUBLISHED'
                found=api('GET','/inventory/v1/offer/'+ident(p['offer_id'])) if action=='revise_published' else find_unpublished(sku)
                if not found: raise ValueError('No existing unpublished UK item found for this SKU')
                oid=found['offerId']; path='/inventory/v1/offer/'+ident(oid)
                offer=api('GET',path)
                if offer.get('status')!=expected or offer.get('sku')!=sku or offer.get('marketplaceId')!='EBAY_GB' or offer.get('format')!='FIXED_PRICE': raise ValueError('Item status changed; update blocked')
                ipath='/inventory/v1/inventory_item/'+ident(sku)
                old=api('GET',ipath); changes=p['item']; requested=p['offer']
                if action=='revise_published' and (old.get('inventoryItemGroupKeys') or offer.get('listing',{}).get('listingId') is None): raise ValueError('Only single SKU active listings can be revised here')
                item={k:v for k,v in old.items() if k in ('availability','condition','conditionDescription','conditionDescriptors','packageWeightAndSize','product')}
                item['product']={**item.get('product',{}),**changes['product']}
                q=quantity(requested['availableQuantity'])
                item.setdefault('availability',{}).setdefault('shipToLocationAvailability',{})['quantity']=q
                body={k:v for k,v in offer.items() if k in ('availableQuantity','categoryId','charity','extendedProducerResponsibility','format','hideBuyerDetails','includeCatalogProductDetails','listingDescription','listingDuration','listingPolicies','lotSize','marketplaceId','merchantLocationKey','pricingSummary','quantityLimitPerBuyer','regulatory','secondaryCategoryId','storeCategoryNames','tax')}
                body.update({k:requested[k] for k in ('categoryId','merchantLocationKey','listingPolicies')})
                body['listingPolicies']={**offer.get('listingPolicies',{}),**requested['listingPolicies']}
                body['listingDescription']=item['product'].get('description',body.get('listingDescription',''))
                body['availableQuantity']=q
                body['pricingSummary']={**offer.get('pricingSummary',{}),'price':money(requested['pricingSummary']['price']['value'])}
                normalize_aspects(item['product'])
                api('PUT',ipath,item)
                try: api('PUT',path,body)
                except Exception as e: raise ValueError('Inventory information updated, but listing settings update failed. Review and retry update; do not create another item. '+str(e)) from e
                d={'offerId':oid,'sku':sku,'status':expected,'success':True}
            elif action in ('publish','delete_unpublished','end_listing'):
                path='/inventory/v1/offer/'+ident(p['offer_id'])
                o=api('GET',path)
                if o.get('marketplaceId')!='EBAY_GB': raise ValueError('UK items only')
                if action in ('publish','delete_unpublished') and o.get('status')!='UNPUBLISHED': raise ValueError('Only unpublished items allowed')
                if action=='end_listing' and o.get('status')!='PUBLISHED': raise ValueError('Only published items can be ended')
                if action=='publish': d=api('POST',path+'/publish')
                elif action=='delete_unpublished': d=api('DELETE',path)
                else: d=api('POST',path+'/withdraw')
            elif action=='update':
                offer=api('GET','/inventory/v1/offer/'+ident(p['offer_id']))
                if offer.get('marketplaceId')!='EBAY_GB': raise ValueError('UK offers only')
                update={'offerId':p['offer_id']}
                if p.get('price') not in (None,''): update['price']=money(p['price'])
                if p.get('quantity') is not None: update['availableQuantity']=quantity(p['quantity'])
                if len(update)==1: raise ValueError('Enter price or quantity')
                d=api('POST','/inventory/v1/bulk_update_price_quantity',{'requests':[{'sku':offer['sku'],'offers':[update]}]})
            elif action=='ship':
                body={'lineItems':p['line_items'],'shippingCarrierCode':p['carrier'],'trackingNumber':p['tracking']}
                if not body['lineItems'] or not body['tracking'] or not body['shippingCarrierCode']: raise ValueError('Actual shipment details required')
                d=api('POST','/fulfillment/v1/order/'+ident(p['order_id'])+'/shipping_fulfillment',body)
            else: raise ValueError('Unknown operation')
        return json.dumps(d,ensure_ascii=False)
    except urllib.error.HTTPError as e:
        response.status=502
        try: detail=json.loads(e.read())
        except Exception: detail={}
        return json.dumps({'error':'eBay HTTP '+str(e.code),'details':detail})
    except Exception as e:
        response.status=400; return json.dumps({'error':str(e)})
