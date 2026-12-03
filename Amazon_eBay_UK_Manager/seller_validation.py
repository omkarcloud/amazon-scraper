"""Seller request validation and normalisation, independent of eBay transport."""
import urllib.parse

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
# Exact identifiers and safety or regulatory information must not be shortened.
EXACT_FIELDS={'brand','model','mpn','ean','upc','isbn','gtin','manufacturer','manufacturer part number','part number','serial number','sku','unit quantity','unit type','size','volume','item weight','weight','item dimensions','dimensions','item length','item width','item height','item depth','length','width','height','depth','country of origin','number in pack','number of items'}
LIST_FIELDS={'features','main purpose','benefits','body area','suitable for','skin type'}
def shorten_value(value,limit):
    if len(value)<=limit: return value
    prefix=value[:limit]
    # Keep complete list entries and words where possible.
    if value[limit:limit+1] in (',',';'): return prefix.rstrip(' ,;')
    for delimiter in (', ', '; '):
        if delimiter in prefix: return prefix.rsplit(delimiter,1)[0].rstrip(' ,;')
    if not value[limit].isspace() and not prefix[-1].isspace() and ' ' in prefix:
        prefix=prefix.rsplit(' ',1)[0]
    return prefix.rstrip(' ,;')

def normalize_aspects(product,schema=None,adjustments=None):
    aspects=product.get('aspects',{})
    if not isinstance(aspects,dict): raise ValueError('Item specifics must be an object')
    rules={a['localizedAspectName'].casefold():a for a in (schema or {}).get('aspects',[])}
    result={}
    for name,values in aspects.items():
        if not isinstance(name,str) or not name.strip(): raise ValueError('Item specific name required')
        if isinstance(values,str): values=[values]
        if not isinstance(values,list) or not all(isinstance(value,str) for value in values): raise ValueError(f'{name}: item specific values must be text')
        original=list(values)
        key=name.casefold().strip()
        rule=rules.get(key,{})
        con=rule.get('aspectConstraint',{})
        limit=con.get('aspectMaxLength',65)
        if type(limit) is not int or limit<=0: limit=65
        protected=(key in EXACT_FIELDS or any(word in key for word in ('ingredient','allergen','warning','hazard','safety','compliance','dosage','expiry','expiration','certification','regulatory','identification')) or con.get('aspectDataType','STRING')!='STRING')
        selection=con.get('aspectMode')=='SELECTION_ONLY'
        cardinality=con.get('itemToAspectCardinality')
        multi=cardinality=='MULTI' or (schema is None and key=='features')
        allowed={a['localizedValue'].strip().casefold():a['localizedValue'] for a in rule.get('aspectValues',[])}
        parts=[part.strip() for value in values for part in value.split('|') if part.strip()]
        if multi and (selection or (not protected and key in LIST_FIELDS)):
            import re
            parts=[p.strip() for part in parts for p in ([part] if part.casefold() in allowed else re.split(r'[,;]',part)) if p.strip()]
        parts=list(dict.fromkeys(parts))
        if not multi and len(parts)>1:
            if protected or selection: raise ValueError(f'{name}: category permits one exact value; select the correct value')
            parts=[', '.join(parts)]
        cleaned=[]
        for part in parts:
            if selection:
                canonical=allowed.get(part.casefold())
                if canonical is None: raise ValueError(f'{name}: not a permitted eBay selection')
                part=canonical
            if len(part)>limit:
                if protected or selection: raise ValueError(f'{name}: exact or safety-critical value exceeds {limit} characters; verify the correct value')
                part=shorten_value(part,limit)
            if part and part not in cleaned: cleaned.append(part)
        if cleaned: result[name]=cleaned
        if adjustments is not None and original!=cleaned:
            adjustments.append({'field':name,'original':original,'values':cleaned,'limit':limit})
    product['aspects']=result
    return product
