"""Pure UK supplier identity and availability rules; no transport or persistence."""
import re
import urllib.parse

def sync_asin(value):
    value=str(value or '').strip()
    if re.fullmatch(r'[A-Za-z0-9]{10}',value): return value.upper()
    u=urllib.parse.urlparse(value)
    if u.scheme not in ('http','https') or u.hostname not in ('amazon.co.uk','www.amazon.co.uk'): return None
    m=re.search(r'/(?:dp|gp/product)/([A-Za-z0-9]{10})(?:/|$)',u.path,re.I)
    return m.group(1).upper() if m else None

def interpret_supplier(asin,d,checked):
    if d.get('asin')!=asin or not d.get('title'): raise ValueError('Amazon product identity not verified')
    a=d.get('availability') or {}
    label=str(a.get('text') or '').strip().lower()
    q=a.get('quantity_left')
    if type(q) is not int or q<0: q=None
    # Do not treat a generic "available" substring as proof of stock.
    negative=bool(re.search(r'\b(?:currently unavailable|out of stock|temporarily unavailable|not available)\b',label))
    positive=bool(re.search(r'\b(?:in stock|only [1-9][0-9]* left|usually ships)\b',label))
    status=False if a.get('is_in_stock') is False and negative and not (q is not None and q>0) else True if a.get('is_in_stock') is True and positive and not negative and q!=0 else None
    price=d.get('price') or {}
    return {'asin':asin,'inStock':status,'quantity':q,'price':price.get('amount') if price.get('currency')=='GBP' else None,'checked':checked,'text':label}

# Keep the actual supplier observation intact. The sales threshold is a separate policy.
AMAZON_MIN_STOCK = 6

def amazon_sale_eligible(observation):
    if observation.get('error'): return None
    status=observation.get('inStock')
    q=observation.get('quantity')
    if status is False:
        return False if q is None or (type(q) is int and q==0) else None
    if status is True and type(q) is int and q>0:
        return q>=AMAZON_MIN_STOCK
    return None
