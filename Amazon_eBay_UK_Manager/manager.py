import os,json,gzip,time,re,base64,urllib.request,urllib.parse,urllib.error,threading,webbrowser
from pathlib import Path
from bottle import route,request,response,static_file,default_app
from cheroot import wsgi

# Extend the parser only inside this manager process; original scraper files stay intact.
from amazon import parsers as amazon_parsers
_original_details_rows = amazon_parsers._details_rows
def modern_specification_rows(doc):
    # Both columns of Amazon's Product Information accordion are in the HTML,
    # even when collapsed. Read direct table cells, not combined row text.
    selector = '#productDetails_expanderTables_depthLeftSections tr, #productDetails_expanderTables_depthRightSections tr'
    rows = {}
    excluded = {'asin','best_sellers_rank','customer_reviews','customer_reviews_rank','feedback'}
    for row in doc.select(selector):
        cells=row.find_all(['th','td'],recursive=False)
        if len(cells)!=2: continue
        label=amazon_parsers.text(cells[0])
        value=amazon_parsers.text(cells[1])
        key=amazon_parsers.snake(label)
        if not key or key in excluded or not value: continue
        values=rows.setdefault(key,[])
        if value not in values: values.append(value)
    return rows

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
    # Prefer the dedicated product information tables over less-specific grids.
    for key,values in modern_specification_rows(doc).items():
        for label in list(out):
            if amazon_parsers.snake(label)==key: del out[label]
        out[key]=values[0]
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
    modern=modern_specification_rows(doc)
    result['specification_conflicts']={k:v for k,v in modern.items() if len(v)>1}
    return result
amazon_parsers.product_page=extended_product_page

import routes
import seller_oauth
import seller_operations
from product_mapping import ALIASES, norm, attributes, mapping
from supplier_rules import sync_asin, interpret_supplier, amazon_sale_eligible
from manager_runtime import RELEASE, database_readiness, event, diagnostic_begin, diagnostic_finish, diagnostic_span, diagnostic_record, diagnostic_setup
from manager_background import StockSyncBusy
@default_app().hook('before_request')
def begin_request_diagnostics():
    request.environ['manager.trace.token']=diagnostic_begin(request.headers.get('X-Manager-Trace'))

@default_app().hook('after_request')
def finish_request_diagnostics():
    trace_token=request.environ.pop('manager.trace.token',None)
    if trace_token is None: return
    # A route template contains no item IDs or query parameters.
    route_obj=request.environ.get('bottle.route')
    rule=getattr(route_obj,'rule','[unmatched]')
    result=diagnostic_finish(trace_token,request.method,rule,response.status_code)
    if result is not None:
        response.set_header('X-Manager-Trace',result['trace'])
        response.set_header('X-Manager-Diagnostic',json.dumps(result,separators=(',',':'),ensure_ascii=True))

ROOT=Path(__file__).resolve().parent
print('eBay API first mode: temporary memory cache; no bulk database required')
lock=threading.RLock(); token=None; expiry=0
BASE='https://api.ebay.com'; TAX='/commerce/taxonomy/v1'
def call(path,params=None):
    global token,expiry
    with lock:
        if not token or time.time()>=expiry:
            a=os.environ.get('EBAY_CLIENT_ID'); b=os.environ.get('EBAY_CLIENT_SECRET')
            if not a or not b: raise ValueError('Configure eBay Production credentials')
            req=urllib.request.Request(BASE+'/identity/v1/oauth2/token',data=urllib.parse.urlencode({'grant_type':'client_credentials','scope':'https://api.ebay.com/oauth/api_scope'}).encode(),headers={'Authorization':'Basic '+base64.b64encode((a+':'+b).encode()).decode(),'Content-Type':'application/x-www-form-urlencoded'})
            # Client credentials token acquisition is safe to retry on transport failures.
            for attempt in range(3):
                try:
                    with diagnostic_span('eBay application OAuth token request and JSON response'):
                        with urllib.request.urlopen(req,timeout=60) as r: t=json.load(r)
                    break
                except urllib.error.HTTPError:
                    raise
                except (urllib.error.URLError,TimeoutError):
                    if attempt==2: raise ValueError('eBay application authentication network request failed. Check DNS and internet connection.') from None
                    time.sleep(2**attempt)
            token=t['access_token']; expiry=time.time()+t['expires_in']-120
    req=urllib.request.Request(BASE+path+('?' + urllib.parse.urlencode(params) if params else ''),headers={'Authorization':'Bearer '+token,'Accept':'application/json'})
    for attempt in range(3):
        with lock: STATS['requests']+=1
        try:
            with diagnostic_span('eBay taxonomy transport'):
                with urllib.request.urlopen(req,timeout=60) as r: b=r.read()
            break
        except urllib.error.HTTPError as exc:
            with lock: STATS['errors']+=1
            if exc.code not in (429,500,502,503,504) or attempt==2: raise ValueError('eBay API HTTP '+str(exc.code)+'; retry later or check credentials and API limits.')
            delay=exc.headers.get('Retry-After','')
            time.sleep(min(30,int(delay)) if delay.isdigit() else 2**attempt)
        except (urllib.error.URLError,TimeoutError):
            with lock: STATS['errors']+=1
            if attempt==2: raise ValueError('eBay API network request failed. Check internet connection.')
            time.sleep(2**attempt)
    with diagnostic_span('eBay taxonomy JSON response'):
        return json.loads(gzip.decompress(b) if b.startswith(b'\x1f\x8b') else b)
CACHE={}
STATS={'requests':0,'cache_hits':0,'errors':0}
def cached(name,loader,refresh=False,ttl=86400):
    with lock:
        entry=CACHE.get(name)
        if entry and not refresh and time.monotonic()<entry[0]:
            STATS['cache_hits']+=1
            return entry[1]
        d=loader()
        if len(CACHE)>=256: CACHE.pop(next(iter(CACHE)))
        CACHE[name]=(time.monotonic()+ttl,d)
        return d
def tree(refresh=False): return cached('tree',lambda:call(TAX+'/get_default_category_tree_id',{'marketplace_id':'EBAY_GB'}),refresh)['categoryTreeId']
def tax(method='',params=None): return call(TAX+'/category_tree/'+str(tree())+('/'+method if method else ''),params)
def cid(v):
    v=str(v)
    if not v.isdigit(): raise ValueError('Invalid category ID')
    return v
def aspects(c,refresh=False):
    c=cid(c)
    return cached('aspects_'+c,lambda:tax('get_item_aspects_for_category',{'category_id':c}),refresh)
seller_operations.aspect_schema=aspects
def conditions(c,refresh=False):
    c=cid(c)
    return cached('conditions_'+c,lambda:call('/sell/metadata/v1/marketplace/EBAY_GB/get_item_condition_policies',{'filter':'categoryIds:{'+c+'}'}),refresh)
# API-free Temu capture: recovered V3 browser script.
TEMU_CONSOLE_SCRIPT="(() => {\n    const store = window.rawData?.store;\n    const g = store?.goods;\n    if (!g?.goodsId) {\n        console.error('Product data not found. Open a Temu product page and refresh.');\n        return;\n    }\n\n    const url = 'https://www.temu.com/goods.html?goods_id=' + String(g.goodsId);\n    const pageId = new URLSearchParams(location.search).get('goods_id')\n        || location.pathname.match(/-g-(\\d+)/)?.[1];\n    if (pageId && pageId !== String(g.goodsId)) {\n        console.error('Product data does not match the current page. Refresh and retry.');\n        return;\n    }\n\n    const arr = v => Array.isArray(v) ? v : [];\n    const unique = a => [...new Set(a.filter(Boolean))];\n    const isUrl = v => typeof v === 'string' && /^https?:\\/\\//i.test(v);\n    const currency = store.localInfo?.currency || null;\n    // The /100 conversion is verified for GBP in the supplied exports.\n    const money = n => currency === 'GBP' && typeof n === 'number' ? n / 100 : null;\n    const available = v => v === 1 || v === true ? true\n        : v === 0 || v === false ? false : null;\n    const pairs = (a, key, value) => Object.fromEntries(arr(a)\n        .filter(x => x && x[key] != null)\n        .map(x => [x[key], value(x)]));\n    const gallery = arr(g.gallery);\n    const galleryImages = unique(gallery.filter(x => x.type === 1)\n        .map(x => x.url).filter(isUrl));\n    const descriptionItems = arr(store.productDetail?.floorList)\n        .flatMap(f => arr(f.items));\n    const descriptionImages = unique(descriptionItems.map(x => x.url).filter(isUrl));\n    const videos = unique([g.video?.videoUrl,\n        ...gallery.flatMap(x => [x.videoUrl, x.video?.videoUrl])].filter(isUrl));\n    // Shipping uses the exact paths present in the supplied Temu source.\n    const richText = block => arr(block?.textRich)\n        .filter(x => x.type === 0 && typeof x.value === 'string')\n        .map(x => x.value).join('').trim();\n    const joinText = list => arr(list).map(x => x?.text)\n        .filter(x => typeof x === 'string' && x.trim()).join(' ').trim() || null;\n    const parseCost = text => {\n        if (!text) return {free: null, amount: null};\n        if (/^free$/i.test(text)) return {free: true, amount: 0};\n        if (currency === 'GBP') {\n            const match = text.match(/^£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)$/);\n            if (match) {\n                const amount = Number(match[1].replace(/,/g, ''));\n                return {free: amount === 0, amount};\n            }\n        }\n        return {free: null, amount: null};\n    };\n    const parseDelivery = d => {\n        if (!d || typeof d !== 'object') return null;\n        const summaries = arr(d.descList).flatMap(x => arr(x.descInfoList));\n        const methods = arr(d.shippingDetail).map(m => {\n            const costText = joinText(arr(m.table?.costsValue)\n                .flatMap(x => arr(x.ladderContent).length ? x.ladderContent : [x]));\n            const cost = parseCost(costText);\n            const period = joinText(m.table?.deliveryTimeValue);\n            const days = period?.match(/^(\\d+)\\s*(?:[-–—]\\s*(\\d+))?\\s*(business|working|calendar)?\\s*days?$/i);\n            const summary = summaries.filter(x => x.deliveryType === m.deliveryType)\n                .flatMap(x => arr(x.textRichList).flatMap(group => arr(group)))\n                .map(x => richText(x.richTextBlock) || x.text)\n                .filter(Boolean).join(' ') || null;\n            const dispatch = summary?.match(/\\bShips? earliest in[^.]+(?:\\.|$)/i)?.[0]?.trim() || null;\n            return {\n                method: m.name ?? null,\n                delivery_type: m.deliveryType ?? null,\n                shipping_cost_text: costText,\n                shipping_cost: cost.amount,\n                free_shipping: cost.free,\n                delivery_period: period,\n                delivery_min_days: days ? Number(days[1]) : null,\n                delivery_max_days: days ? Number(days[2] || days[1]) : null,\n                delivery_day_unit: days ? (days[3]?.toLowerCase() || null) : null,\n                fastest_delivery: m.content ?? null,\n                fastest_delivery_days: Number(m.content?.match(/\\b(\\d+)\\s+(?:business |working |calendar )?days?\\b/i)?.[1]) || null,\n                dispatch_period: dispatch,\n                shipping_conditions: arr(m.extInfoRich).map(richText).filter(Boolean).join(' ') || null,\n                delivery_summary: summary,\n                delivery_distribution: arr(m.timeDistributed).map(x => ({\n                    period: x.name ?? null, percentage_text: x.percentageStr ?? null\n                }))\n            };\n        });\n        return {\n            sku_id: d.skuId == null ? null : String(d.skuId),\n            title: d.title ?? null,\n            fastest_delivery_days: d.dayNum ?? null,\n            methods\n        };\n    };\n    const shipping = parseDelivery(store.delivery);\n    const standard = shipping?.methods.find(m => m.delivery_type === 1 || /^standard$/i.test(m.method || ''));\n    const express = shipping?.methods.find(m => m.delivery_type === 2 || /^express$/i.test(m.method || ''));\n    const collect = shipping?.methods.find(m => m.delivery_type === 4 || /^click & collect$/i.test(m.method || ''));\n    const guarantee = store.moduleMap?.deliveryGuaranteeModule?.data?.deliveryGuarantee;\n    const guaranteeText = arr(guarantee?.subTitleList).filter(x => x.shippingMethodText)\n        .map(x => x.shippingMethodText).join(' ') || null;\n    const skuShipping = id => {\n        const direct = parseDelivery(store.skuInfoMap?.[id]?.delivery);\n        if (direct && (!direct.sku_id || direct.sku_id === id)) return direct;\n        // A page-level estimate is usable for a SKU only if explicitly linked.\n        return shipping?.sku_id === id ? shipping : null;\n    };\n    // Minimum item quantity and basket policy, verified in both saved sources.\n    const minimumQuantityText = store.message?.minQuantityToast ?? null;\n    const minimumQuantityMatch = typeof minimumQuantityText === 'string'\n        ? minimumQuantityText.match(/\\bminimum quantity for this item is\\s+(\\d+)\\b/i) : null;\n    const minimumQuantity = minimumQuantityMatch ? Number(minimumQuantityMatch[1]) : null;\n    const orderThreshold = store.moduleMap?.orderThresholdTips?.data?.tipRich?.action?.content;\n    const minimumOrderPolicy = typeof orderThreshold?.content === 'string' ? orderThreshold.content : null;\n    const policyAmount = (pattern) => {\n        if (currency !== 'GBP' || !minimumOrderPolicy) return null;\n        const match = minimumOrderPolicy.match(pattern);\n        return match ? Number(match[1].replace(/,/g, '')) : null;\n    };\n    const firstOrderMinimum = policyAmount(/£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)\\s+for\\s+(?:the\\s+)?first order\\b/i);\n    const subsequentOrderMinimum = policyAmount(/£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)\\s+for\\s+(?:the\\s+)?subsequent orders?\\b/i);\n    const sellerExemption = minimumOrderPolicy?.match(/(?:excluding products shipped from sellers[^)]*)/i)?.[0] || null;\n\n    const variations = arr(store.sku)\n        .filter(s => String(s.goodsId) === String(g.goodsId))\n        .map(s => ({\n            sku_id: String(s.skuId),\n            price: money(s.salePrice),\n            original_price: money(s.normalPrice),\n            price_raw: s.salePrice ?? null,\n            original_price_raw: s.normalPrice ?? null,\n            stock_quantity: s.stockQuantity ?? null,\n            available: available(s.isOnsale),\n            purchase_limit: s.limitQuantity ?? null,\n            image: s.thumbUrl || null,\n            specifications: pairs(s.specs, 'specKey', x => x.specValue),\n            shipping: skuShipping(String(s.skuId))\n        }));\n\n    const product = {\n        platform: 'Temu',\n        product_id: String(g.goodsId),\n        title: g.goodsName || document.querySelector('#rightContent h1')?.textContent.trim() || null,\n        product_url: url,\n        currency,\n        minimum_price: money(g.minOnSalePrice),\n        maximum_price: money(g.maxOnSalePrice),\n        minimum_price_raw: g.minOnSalePrice ?? null,\n        maximum_price_raw: g.maxOnSalePrice ?? null,\n        available: available(g.isOnsale),\n        seller: store.mall?.mallData?.mallName ?? null,\n        category_id: g.catId ?? null,\n        units_sold: g.saleInfo?.goodsSoldTip ?? null,\n        rating: store.reviewStore?.showScore ?? null,\n        review_count: store.reviewStore?.reviewNum ?? null,\n        main_image: g.hdThumbUrl || galleryImages[0] || null,\n        gallery_images: galleryImages,\n        description_images: descriptionImages,\n        description_text: descriptionItems.map(x => x.text).filter(x => typeof x === 'string').join('\\n') || null,\n        product_video_urls: videos,\n        item_specifics: pairs(g.goodsProperty, 'key', x => arr(x.values).join(', ')),\n        minimum_order_quantity: minimumQuantity,\n        minimum_order_quantity_text: minimumQuantityText,\n        selected_quantity: Number.isInteger(store.qty) ? store.qty : null,\n        minimum_order_value_first_order: firstOrderMinimum,\n        minimum_order_value_subsequent_orders: subsequentOrderMinimum,\n        minimum_order_value_currency: currency,\n        minimum_order_policy: minimumOrderPolicy,\n        minimum_order_seller_exemption: sellerExemption,\n        minimum_order_value_applicable_to_current_checkout: null,\n        shipping_title: shipping?.title ?? null,\n        shipping_reference_sku: shipping?.sku_id ?? null,\n        free_shipping: standard?.free_shipping ?? null,\n        shipping_cost: standard?.shipping_cost ?? null,\n        shipping_cost_text: standard?.shipping_cost_text ?? null,\n        estimated_delivery: standard?.delivery_period ?? null,\n        delivery_min_days: standard?.delivery_min_days ?? null,\n        delivery_max_days: standard?.delivery_max_days ?? null,\n        delivery_day_unit: standard?.delivery_day_unit ?? null,\n        fastest_delivery_days: shipping?.fastest_delivery_days ?? null,\n        dispatch_period: standard?.dispatch_period ?? null,\n        shipping_conditions: standard?.shipping_conditions ?? null,\n        express_shipping_cost: express?.shipping_cost ?? null,\n        express_delivery_period: express?.delivery_period ?? null,\n        click_collect_free: collect?.free_shipping ?? null,\n        click_collect_delivery_period: collect?.delivery_period ?? null,\n        is_local_goods: available(g.isLocalGoods),\n        delivery_guarantee: guaranteeText,\n        shipping_methods: shipping?.methods ?? [],\n        total_gallery_images: galleryImages.length,\n        total_description_images: descriptionImages.length,\n        total_variations: variations.length,\n        variations,\n        extracted_at: new Date().toISOString()\n    };\n\n    const {variations: skuList, ...common} = product;\n    const skuColumns = ['sku_id','sku_price','sku_original_price','sku_price_raw',\n        'sku_original_price_raw','sku_stock_quantity','sku_available','sku_purchase_limit',\n        'sku_image','sku_specifications','sku_shipping_verified','sku_free_shipping',\n        'sku_shipping_cost','sku_estimated_delivery','sku_dispatch_period','sku_shipping_methods'];\n    const rows = (skuList.length ? skuList : [{}]).map(s => ({\n        ...common,\n        sku_id: s.sku_id,\n        sku_price: s.price,\n        sku_original_price: s.original_price,\n        sku_price_raw: s.price_raw,\n        sku_original_price_raw: s.original_price_raw,\n        sku_stock_quantity: s.stock_quantity,\n        sku_available: s.available,\n        sku_purchase_limit: s.purchase_limit,\n        sku_image: s.image,\n        sku_specifications: s.specifications,\n        sku_shipping_verified: s.sku_id ? !!s.shipping : null,\n        sku_free_shipping: s.shipping?.methods.find(m => m.delivery_type === 1)?.free_shipping ?? null,\n        sku_shipping_cost: s.shipping?.methods.find(m => m.delivery_type === 1)?.shipping_cost ?? null,\n        sku_estimated_delivery: s.shipping?.methods.find(m => m.delivery_type === 1)?.delivery_period ?? null,\n        sku_dispatch_period: s.shipping?.methods.find(m => m.delivery_type === 1)?.dispatch_period ?? null,\n        sku_shipping_methods: s.shipping?.methods ?? null\n    }));\n    const headers = [...Object.keys(common), ...skuColumns];\n    const csvCell = value => {\n        let str = value == null ? '' : typeof value === 'object'\n            ? JSON.stringify(value) : String(value);\n        // Prevent spreadsheet formula injection from untrusted text.\n        if (typeof value === 'string' && /^[\\s]*[=+\\-@]/.test(str)) str = \"'\" + str;\n        return '\"' + str.replace(/\"/g, '\"\"') + '\"';\n    };\n    const csv = [headers.map(csvCell).join(','),\n        ...rows.map(row => headers.map(h => csvCell(row[h])).join(','))].join('\\r\\n');\n    const json = JSON.stringify(product, null, 4);\n    const filename = `Temu_${product.product_id}`;\n    const download = (content, name, mime) => {\n        const blob = new Blob([content], {type: mime});\n        const objectUrl = URL.createObjectURL(blob);\n        const a = document.createElement('a');\n        a.href = objectUrl;\n        a.download = name;\n        document.body.appendChild(a);\n        a.click();\n        a.remove();\n        setTimeout(() => URL.revokeObjectURL(objectUrl), 3000);\n    };\n\n    window.temuProductData = product;\n    window.temuExportJSON = () => download(json, filename + '.json', 'application/json;charset=utf-8');\n    window.temuExportCSV = () => download('\\uFEFF' + csv, filename + '.csv', 'text/csv;charset=utf-8');\n    console.log('Product:', product);\n    console.table(variations);\n    console.table(product.shipping_methods);\n    window.temuShippingData = product.shipping_methods;\n    console.log('CSV rows:', rows.length);\n    window.temuExportJSON();\n    setTimeout(window.temuExportCSV, 1200);\n    console.log('JSON and CSV downloads requested. If blocked, run temuExportJSON() or temuExportCSV() separately.');\n})();"
TEMU_CAPTURE_SCRIPT="(() => {\n    const store = window.rawData?.store;\n    const g = store?.goods;\n    if (!g?.goodsId) {\n        throw Error('Product data not found. Open a Temu product page and refresh.');\n    }\n\n    const url = 'https://www.temu.com/goods.html?goods_id=' + String(g.goodsId);\n    const pageId = new URLSearchParams(location.search).get('goods_id')\n        || location.pathname.match(/-g-(\\d+)/)?.[1];\n    if (pageId && pageId !== String(g.goodsId)) {\n        throw Error('Product data does not match the current page. Refresh and retry.');\n    }\n\n    const arr = v => Array.isArray(v) ? v : [];\n    const unique = a => [...new Set(a.filter(Boolean))];\n    const isUrl = v => typeof v === 'string' && /^https?:\\/\\//i.test(v);\n    const currency = store.localInfo?.currency || null;\n    // The /100 conversion is verified for GBP in the supplied exports.\n    const money = n => currency === 'GBP' && typeof n === 'number' ? n / 100 : null;\n    const available = v => v === 1 || v === true ? true\n        : v === 0 || v === false ? false : null;\n    const pairs = (a, key, value) => Object.fromEntries(arr(a)\n        .filter(x => x && x[key] != null)\n        .map(x => [x[key], value(x)]));\n    const gallery = arr(g.gallery);\n    const galleryImages = unique(gallery.filter(x => x.type === 1)\n        .map(x => x.url).filter(isUrl));\n    const descriptionItems = arr(store.productDetail?.floorList)\n        .flatMap(f => arr(f.items));\n    const descriptionImages = unique(descriptionItems.map(x => x.url).filter(isUrl));\n    const videos = unique([g.video?.videoUrl,\n        ...gallery.flatMap(x => [x.videoUrl, x.video?.videoUrl])].filter(isUrl));\n    // Shipping uses the exact paths present in the supplied Temu source.\n    const richText = block => arr(block?.textRich)\n        .filter(x => x.type === 0 && typeof x.value === 'string')\n        .map(x => x.value).join('').trim();\n    const joinText = list => arr(list).map(x => x?.text)\n        .filter(x => typeof x === 'string' && x.trim()).join(' ').trim() || null;\n    const parseCost = text => {\n        if (!text) return {free: null, amount: null};\n        if (/^free$/i.test(text)) return {free: true, amount: 0};\n        if (currency === 'GBP') {\n            const match = text.match(/^£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)$/);\n            if (match) {\n                const amount = Number(match[1].replace(/,/g, ''));\n                return {free: amount === 0, amount};\n            }\n        }\n        return {free: null, amount: null};\n    };\n    const parseDelivery = d => {\n        if (!d || typeof d !== 'object') return null;\n        const summaries = arr(d.descList).flatMap(x => arr(x.descInfoList));\n        const methods = arr(d.shippingDetail).map(m => {\n            const costText = joinText(arr(m.table?.costsValue)\n                .flatMap(x => arr(x.ladderContent).length ? x.ladderContent : [x]));\n            const cost = parseCost(costText);\n            const period = joinText(m.table?.deliveryTimeValue);\n            const days = period?.match(/^(\\d+)\\s*(?:[-–—]\\s*(\\d+))?\\s*(business|working|calendar)?\\s*days?$/i);\n            const summary = summaries.filter(x => x.deliveryType === m.deliveryType)\n                .flatMap(x => arr(x.textRichList).flatMap(group => arr(group)))\n                .map(x => richText(x.richTextBlock) || x.text)\n                .filter(Boolean).join(' ') || null;\n            const dispatch = summary?.match(/\\bShips? earliest in[^.]+(?:\\.|$)/i)?.[0]?.trim() || null;\n            return {\n                method: m.name ?? null,\n                delivery_type: m.deliveryType ?? null,\n                shipping_cost_text: costText,\n                shipping_cost: cost.amount,\n                free_shipping: cost.free,\n                delivery_period: period,\n                delivery_min_days: days ? Number(days[1]) : null,\n                delivery_max_days: days ? Number(days[2] || days[1]) : null,\n                delivery_day_unit: days ? (days[3]?.toLowerCase() || null) : null,\n                fastest_delivery: m.content ?? null,\n                fastest_delivery_days: Number(m.content?.match(/\\b(\\d+)\\s+(?:business |working |calendar )?days?\\b/i)?.[1]) || null,\n                dispatch_period: dispatch,\n                shipping_conditions: arr(m.extInfoRich).map(richText).filter(Boolean).join(' ') || null,\n                delivery_summary: summary,\n                delivery_distribution: arr(m.timeDistributed).map(x => ({\n                    period: x.name ?? null, percentage_text: x.percentageStr ?? null\n                }))\n            };\n        });\n        return {\n            sku_id: d.skuId == null ? null : String(d.skuId),\n            title: d.title ?? null,\n            fastest_delivery_days: d.dayNum ?? null,\n            methods\n        };\n    };\n    const shipping = parseDelivery(store.delivery);\n    const standard = shipping?.methods.find(m => m.delivery_type === 1 || /^standard$/i.test(m.method || ''));\n    const express = shipping?.methods.find(m => m.delivery_type === 2 || /^express$/i.test(m.method || ''));\n    const collect = shipping?.methods.find(m => m.delivery_type === 4 || /^click & collect$/i.test(m.method || ''));\n    const guarantee = store.moduleMap?.deliveryGuaranteeModule?.data?.deliveryGuarantee;\n    const guaranteeText = arr(guarantee?.subTitleList).filter(x => x.shippingMethodText)\n        .map(x => x.shippingMethodText).join(' ') || null;\n    const skuShipping = id => {\n        const direct = parseDelivery(store.skuInfoMap?.[id]?.delivery);\n        if (direct && (!direct.sku_id || direct.sku_id === id)) return direct;\n        // A page-level estimate is usable for a SKU only if explicitly linked.\n        return shipping?.sku_id === id ? shipping : null;\n    };\n    // Minimum item quantity and basket policy, verified in both saved sources.\n    const minimumQuantityText = store.message?.minQuantityToast ?? null;\n    const minimumQuantityMatch = typeof minimumQuantityText === 'string'\n        ? minimumQuantityText.match(/\\bminimum quantity for this item is\\s+(\\d+)\\b/i) : null;\n    const minimumQuantity = minimumQuantityMatch ? Number(minimumQuantityMatch[1]) : null;\n    const orderThreshold = store.moduleMap?.orderThresholdTips?.data?.tipRich?.action?.content;\n    const minimumOrderPolicy = typeof orderThreshold?.content === 'string' ? orderThreshold.content : null;\n    const policyAmount = (pattern) => {\n        if (currency !== 'GBP' || !minimumOrderPolicy) return null;\n        const match = minimumOrderPolicy.match(pattern);\n        return match ? Number(match[1].replace(/,/g, '')) : null;\n    };\n    const firstOrderMinimum = policyAmount(/£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)\\s+for\\s+(?:the\\s+)?first order\\b/i);\n    const subsequentOrderMinimum = policyAmount(/£\\s*(\\d+(?:,\\d{3})*(?:\\.\\d{1,2})?)\\s+for\\s+(?:the\\s+)?subsequent orders?\\b/i);\n    const sellerExemption = minimumOrderPolicy?.match(/(?:excluding products shipped from sellers[^)]*)/i)?.[0] || null;\n\n    const variations = arr(store.sku)\n        .filter(s => String(s.goodsId) === String(g.goodsId))\n        .map(s => ({\n            sku_id: String(s.skuId),\n            price: money(s.salePrice),\n            original_price: money(s.normalPrice),\n            price_raw: s.salePrice ?? null,\n            original_price_raw: s.normalPrice ?? null,\n            stock_quantity: s.stockQuantity ?? null,\n            available: available(s.isOnsale),\n            purchase_limit: s.limitQuantity ?? null,\n            image: s.thumbUrl || null,\n            specifications: pairs(s.specs, 'specKey', x => x.specValue),\n            shipping: skuShipping(String(s.skuId))\n        }));\n\n    const product = {\n        platform: 'Temu',\n        product_id: String(g.goodsId),\n        title: g.goodsName || document.querySelector('#rightContent h1')?.textContent.trim() || null,\n        product_url: url,\n        currency,\n        minimum_price: money(g.minOnSalePrice),\n        maximum_price: money(g.maxOnSalePrice),\n        minimum_price_raw: g.minOnSalePrice ?? null,\n        maximum_price_raw: g.maxOnSalePrice ?? null,\n        available: available(g.isOnsale),\n        seller: store.mall?.mallData?.mallName ?? null,\n        category_id: g.catId ?? null,\n        units_sold: g.saleInfo?.goodsSoldTip ?? null,\n        rating: store.reviewStore?.showScore ?? null,\n        review_count: store.reviewStore?.reviewNum ?? null,\n        main_image: g.hdThumbUrl || galleryImages[0] || null,\n        gallery_images: galleryImages,\n        description_images: descriptionImages,\n        description_text: descriptionItems.map(x => x.text).filter(x => typeof x === 'string').join('\\n') || null,\n        product_video_urls: videos,\n        item_specifics: pairs(g.goodsProperty, 'key', x => arr(x.values).join(', ')),\n        minimum_order_quantity: minimumQuantity,\n        minimum_order_quantity_text: minimumQuantityText,\n        selected_quantity: Number.isInteger(store.qty) ? store.qty : null,\n        minimum_order_value_first_order: firstOrderMinimum,\n        minimum_order_value_subsequent_orders: subsequentOrderMinimum,\n        minimum_order_value_currency: currency,\n        minimum_order_policy: minimumOrderPolicy,\n        minimum_order_seller_exemption: sellerExemption,\n        minimum_order_value_applicable_to_current_checkout: null,\n        shipping_title: shipping?.title ?? null,\n        shipping_reference_sku: shipping?.sku_id ?? null,\n        free_shipping: standard?.free_shipping ?? null,\n        shipping_cost: standard?.shipping_cost ?? null,\n        shipping_cost_text: standard?.shipping_cost_text ?? null,\n        estimated_delivery: standard?.delivery_period ?? null,\n        delivery_min_days: standard?.delivery_min_days ?? null,\n        delivery_max_days: standard?.delivery_max_days ?? null,\n        delivery_day_unit: standard?.delivery_day_unit ?? null,\n        fastest_delivery_days: shipping?.fastest_delivery_days ?? null,\n        dispatch_period: standard?.dispatch_period ?? null,\n        shipping_conditions: standard?.shipping_conditions ?? null,\n        express_shipping_cost: express?.shipping_cost ?? null,\n        express_delivery_period: express?.delivery_period ?? null,\n        click_collect_free: collect?.free_shipping ?? null,\n        click_collect_delivery_period: collect?.delivery_period ?? null,\n        is_local_goods: available(g.isLocalGoods),\n        delivery_guarantee: guaranteeText,\n        shipping_methods: shipping?.methods ?? [],\n        total_gallery_images: galleryImages.length,\n        total_description_images: descriptionImages.length,\n        total_variations: variations.length,\n        variations,\n        extracted_at: new Date().toISOString()\n    };\n\n    return product;\n})();"
temu_browser_lock=threading.Lock()

def temu_product_id(value):
    if not isinstance(value,str) or len(value)>8192: raise ValueError('Enter a Temu product ID or product URL')
    value=value.strip()
    if re.fullmatch(r'[0-9]{1,20}',value): return value
    u=urllib.parse.urlsplit(value)
    if u.scheme!='https' or not u.hostname or not (u.hostname=='temu.com' or u.hostname.endswith('.temu.com')) or u.username or u.password or u.port not in (None,443):
        raise ValueError('Use an HTTPS Temu product link or numeric product ID')
    match=re.search(r'-g-([0-9]{1,20})\.html\Z',u.path,re.I)
    query=urllib.parse.parse_qs(u.query).get('goods_id',[])
    if len(query)>1 or (query and match and query[0]!=match[1]): raise ValueError('Ambiguous Temu product ID')
    ident=match[1] if match else query[0] if query else ''
    if not re.fullmatch(r'[0-9]{1,20}',ident): raise ValueError('Use a full Temu product URL containing the product ID; short links are not supported')
    return ident

def temu_request(product):
    # Ordinary visible Edge, no personal profile, no challenge bypass.
    from playwright.sync_api import sync_playwright
    with sync_playwright() as pw:
        browser=pw.chromium.launch(channel='msedge',headless=False)
        try:
            context=browser.new_context(locale='en-GB')
            page=context.new_page()
            page.goto('https://www.temu.com/uk/goods.html?goods_id='+product,wait_until='domcontentloaded',timeout=45000)
            if temu_product_id(page.url)!=product:
                raise ValueError('Temu did not open the requested product. Use the original console script on the correct page.')
            page.wait_for_function("id => String(window.rawData?.store?.goods?.goodsId || '') === id",arg=product,timeout=25000)
            if temu_product_id(page.url)!=product:
                raise ValueError('Temu product identity changed during capture')
            return page.evaluate(TEMU_CAPTURE_SCRIPT)
        finally:
            browser.close()

@route('/temu-extractor/<action>',method='POST')
def temu_extractor(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    try:
        p=request.json or {}
        if action=='script': return json.dumps({'script':TEMU_CONSOLE_SCRIPT})
        if action=='status': return json.dumps({'mode':'browser','requires_provider':False})
        if action!='details': raise ValueError('Unknown Temu action')
        if p.get('country','gb')!='gb' or p.get('provider','browser')!='browser':
            raise ValueError('Use the UK browser extractor; external providers are no longer supported')
        product=temu_product_id(p.get('product'))
        if not temu_browser_lock.acquire(blocking=False):
            raise ValueError('A Temu browser extraction is already running')
        try:
            data=temu_request(product)
        finally:
            temu_browser_lock.release()
        if not isinstance(data,dict) or str(data.get('product_id',''))!=product:
            raise ValueError('Product identity not verified on the Temu page')
        if not isinstance(data.get('title'),str) or not data['title'].strip():
            raise ValueError('Temu product title missing')
        if data.get('currency')!='GBP':
            raise ValueError('Temu page is not in GBP. Open the UK storefront and use the console script.')
        if temu_product_id(data.get('product_url'))!=product:
            raise ValueError('Returned product URL does not match requested ID')
        return json.dumps({'product':data,'country':'gb','provider':'browser','extracted_at':data.get('extracted_at') or datetime.now(timezone.utc).isoformat()},ensure_ascii=False)
    except ValueError as exc:
        response.status=400; return json.dumps({'error':str(exc)})
    except Exception:
        response.status=502
        return json.dumps({'error':'Local Edge capture could not read the product page. Check Edge and normal Temu page access, or use the original console script and import its JSON. No provider required.'})

@route('/manager')
def manager():
    result=static_file('manager.html',root=str(ROOT))
    result.set_header('Cache-Control','no-store, no-cache, must-revalidate')
    result.set_header('X-Content-Type-Options','nosniff')
    result.set_header('X-Frame-Options','DENY')
    result.set_header('Content-Security-Policy',"frame-ancestors 'none'; base-uri 'none'; object-src 'none'")
    result.set_header('Referrer-Policy','no-referrer')
    return result
@route('/manager-health')
def manager_health():
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    ready=database_readiness(DB)
    response.status=200 if ready else 503
    return json.dumps({'status':'ready' if ready else 'unavailable',
                       'database':'readable' if ready else 'unavailable',
                       'release':RELEASE})

@route('/ebay-manager/<action>',method='POST')
def endpoint(action):
    response.content_type='application/json'; response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    try:
        p=request.json or {}; c=p.get('category_id'); q=p.get('q','')
        if action=='status':
            with lock: d={'mode':'Live eBay API','cache_entries':len(CACHE),**STATS}
        elif action=='tree': d={'categoryTreeId':tree(True)}
        elif action=='categories':
            data=cached('category_tree',lambda:tax(),bool(p.get('refresh')),604800)
            d={'categoryTreeVersion':data.get('categoryTreeVersion'),'rootCategoryNode':data.get('rootCategoryNode')}
        elif action=='subtree': d=cached('subtree_'+cid(c),lambda:tax('get_category_subtree',{'category_id':cid(c)}),bool(p.get('refresh')))
        elif action=='aspects': d=aspects(c,True)
        elif action=='conditions': d=conditions(c,True)
        elif action=='refresh':
            with lock: CACHE.clear()
            d={'message':'Temporary cache cleared. Next request retrieves live eBay data.'}
        elif action=='suggest':
            q=str(q).strip()
            if not q: raise ValueError('Enter a product title or category search term.')
            d=cached('suggest_'+q.lower(),lambda:tax('get_category_suggestions',{'q':q}),bool(p.get('refresh')))
        elif action=='map': d=mapping(p['product'],aspects(c,bool(p.get('refresh')))); d['conditions']=conditions(c,bool(p.get('refresh'))); d['category_id']=cid(c)
        else: raise ValueError('Unknown action')
        return json.dumps(d,ensure_ascii=False)
    except Exception as e:
        response.status=400; return json.dumps({'error':str(e)})
# Fixed, read-only diagnostic requests. Never accept arbitrary URLs or methods.
API_PROBES={
    'taxonomy':('app',TAX+'/get_default_category_tree_id',{'marketplace_id':'EBAY_GB'}),
    'metadata':('app','/sell/metadata/v1/marketplace/EBAY_GB/get_item_condition_policies',{'filter':'categoryIds:{9355}'}),
    'inventory':('seller','/sell/inventory/v1/inventory_item',{'limit':1}),
    'feed':('seller','/sell/feed/v1/task',{'feed_type':'FX_LISTING','look_back_days':7,'limit':1}),
    'account':('seller','/sell/account/v1/fulfillment_policy',{'marketplace_id':'EBAY_GB'}),
    'fulfillment':('seller','/sell/fulfillment/v1/order',{'limit':1}),
    'analytics':('seller','/sell/analytics/v1/seller_standards_profile',{}),
    'marketing':('seller','/sell/marketing/v1/ad_campaign',{'limit':1}),
}
def probe_api(name):
    import xml.etree.ElementTree as ET
    started=time.monotonic()
    try:
        if name=='trading':
            body=b'<?xml version="1.0" encoding="utf-8"?><GetMyeBaySellingRequest xmlns="urn:ebay:apis:eBLBaseComponents"><ActiveList><Include>true</Include><Pagination><EntriesPerPage>1</EntriesPerPage><PageNumber>1</PageNumber></Pagination></ActiveList></GetMyeBaySellingRequest>'
            req=urllib.request.Request(BASE+'/ws/api.dll',data=body,headers={'X-EBAY-API-IAF-TOKEN':seller_oauth.access_token(),'X-EBAY-API-CALL-NAME':'GetMyeBaySelling','X-EBAY-API-SITEID':'3','X-EBAY-API-COMPATIBILITY-LEVEL':'1423','Content-Type':'text/xml'})
            with diagnostic_span('eBay Trading access probe and XML decode'):
                with urllib.request.urlopen(req,timeout=30) as res: root=ET.fromstring(res.read())
            ns={'e':'urn:ebay:apis:eBLBaseComponents'}
            ack=root.findtext('e:Ack',namespaces=ns)
            if ack not in ('Success','Warning'):
                codes=[x.text for x in root.findall('e:Errors/e:ErrorCode',ns)]
                return {'status':'failed','detail':'Trading API response: '+str(ack)+'; codes: '+', '.join(codes)}
        else:
            kind,path,params=API_PROBES[name]
            if kind=='app':
                call(path,params)
            else:
                req=urllib.request.Request(BASE+path+('?' + urllib.parse.urlencode(params) if params else ''),headers={'Authorization':'Bearer '+seller_oauth.access_token(),'Accept':'application/json','X-EBAY-C-MARKETPLACE-ID':'EBAY_GB'})
                with diagnostic_span('eBay seller access probe and JSON decode'):
                    with urllib.request.urlopen(req,timeout=30) as res: json.load(res)
        return {'status':'available','detail':'Read request successful','elapsed_ms':round((time.monotonic()-started)*1000)}
    except urllib.error.HTTPError as exc:
        detail='HTTP '+str(exc.code)
        try:
            payload=json.loads(exc.read())
            if isinstance(payload,dict):
                errors=payload.get('errors',[])
                messages=[]
                for err in errors if isinstance(errors,list) else []:
                    if isinstance(err,dict):
                        messages.append(str(err.get('errorId',''))+' '+str(err.get('longMessage') or err.get('message') or ''))
                if messages: detail+=' | '+'; '.join(messages)[:800]
                elif payload.get('error_description'): detail+=' | '+str(payload['error_description'])[:500]
        except Exception:
            pass
        return {'status':{401:'authentication_required',403:'access_denied',409:'conflict',429:'rate_limited'}.get(exc.code,'failed'),'detail':detail}
    except ValueError as exc:
        return {'status':'authentication_required' if 'Connect to eBay' in str(exc) else 'failed','detail':str(exc)}
    except (urllib.error.URLError,TimeoutError):
        return {'status':'network_error','detail':'Network request failed or timed out'}
    except Exception:
        return {'status':'failed','detail':'Unexpected API response; check endpoint requirements'}
@route('/ebay-access/<name>',method='POST')
def access_probe(name):
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403
        return json.dumps({'status':'access_denied','detail':'Local dashboard origin required'})
    if name not in API_PROBES and name!='trading':
        response.status=400
        return json.dumps({'status':'failed','detail':'Unknown diagnostic'})
    return json.dumps(probe_api(name))

# Local business data only; eBay reference data remains live.
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
DATA_DIR=Path(os.environ.get('LOCALAPPDATA',str(Path.home())))/'Amazon_eBay_UK_Manager_Data'
DATA_DIR.mkdir(parents=True,exist_ok=True)
diagnostic_setup(DATA_DIR)
DB=DATA_DIR/'business.sqlite3'
def db_connect():
    return sqlite3.connect(DB,timeout=15)
def init_db():
    with closing(db_connect()) as db, db:
        db.execute('CREATE TABLE IF NOT EXISTS catalogue (asin TEXT PRIMARY KEY, payload TEXT NOT NULL, updated TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS catalogue_state (id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL)')
        db.execute('INSERT OR IGNORE INTO catalogue_state VALUES (1,0)')
        db.execute('CREATE TABLE IF NOT EXISTS activity (id INTEGER PRIMARY KEY, created TEXT NOT NULL, message TEXT NOT NULL)')
init_db()
# Additive journal: existing catalogue and stock tables are not migrated or rewritten.
with closing(db_connect()) as db, db:
    db.execute('CREATE TABLE IF NOT EXISTS seller_hub_draft_jobs (sku TEXT PRIMARY KEY, payload TEXT NOT NULL)')
feed_lock=threading.Lock()
FEED_PATH='/sell/feed/v1/task'
DRAFT_COLUMNS=('Action','Custom label (SKU)','Category ID','Title','Condition ID','Item photo URL','Description','Format','Quantity','UPC','Start price')

def draft_feed_csv(sku,x):
    import csv, io, html
    from seller_validation import money
    if not re.fullmatch(r'(?:[A-Za-z0-9]{10}|TEMU-[0-9]{1,20}(?:-[0-9]{1,20})?)',sku): raise ValueError('Invalid product SKU')
    if x.get('archived') or x.get('listingId') or x.get('status','Draft').upper() not in ('DRAFT','UNPUBLISHED'):
        raise ValueError('Only editable unpublished products may become Seller Hub drafts')
    cat=str(x.get('category') or '')
    if not re.fullmatch(r'[0-9]{1,10}',cat) or str(x.get('mappedCategory') or '')!=cat:
        raise ValueError('Select and map the eBay category first')
    title=str(x.get('title') or '').strip()
    if not title or len(title)>80: raise ValueError('Enter a valid title of up to 80 characters')
    desc=str(x.get('description') or '').strip()
    if not desc: raise ValueError('Enter a product description')
    qty=str(x.get('qty','')).strip()
    if not re.fullmatch(r'[0-9]{1,9}',qty): raise ValueError('Enter a valid nonnegative quantity')
    if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,2})?',str(x.get('price','')).strip()): raise ValueError('Enter a valid GBP price with at most two decimal places')
    price=money(x.get('price'))['value']
    if len(price)>16: raise ValueError('Price exceeds feed limit')
    if x.get('source',{}).get('platform')=='Temu':
        if x.get('sourceApproved') is not True or int(qty)<=0: raise ValueError('Review the Temu supplier and actual fulfilment quantity first')
        source=x['source']
        if source.get('packConflict') and re.search(r'\b'+re.escape(str(source.get('originalPackCount')))+r'\b',title+' '+desc):
            raise ValueError('Resolve the original pack quantity conflict')
    if x.get('newAllowed') is not True: raise ValueError('Confirm New condition eligibility')
    mapped=x.get('mapped') or {}
    upc=str(mapped.get('C:UPC') or '')
    if not re.fullmatch(r'[0-9]{12}',upc): upc=''
    # Draft template does not document C: columns. Preserve specifics as escaped
    # descriptive text; the seller must complete the actual aspect fields in Seller Hub.
    desc=html.escape(desc).replace('\n','<br>')
    specifics=[]
    for k,v in mapped.items():
        if isinstance(k,str) and k.startswith('C:') and isinstance(v,str) and v.strip():
            specifics.append(html.escape(k[2:]+': '+v.replace('|',', ')))
    if specifics: desc+='<br><br>'+'<br>'.join(specifics)
    if len(desc)>32765: raise ValueError('Description exceeds draft template limit; shorten it before export')
    urls=[]
    for entry in x.get('d',{}).get('images',[]):
        if not isinstance(entry,dict): continue
        link=entry.get('link')
        if not isinstance(link,str): continue
        u=urllib.parse.urlsplit(link)
        host=u.hostname or ''
        amazon=any(host==h or host.endswith('.'+h) for h in ('media-amazon.com','ssl-images-amazon.com')) and '/images/I/' in u.path
        temu=x.get('d',{}).get('source')=='temu' and any(host==h or host.endswith('.'+h) for h in ('kwcdn.com','temucdn.com')) and re.match(r'^/(?:product|local-goods-img|goods-detail-img)/',u.path)
        if u.scheme=='https' and not u.username and not u.password and u.port in (None,443) and (amazon or temu):
            link=link.replace(' ','%20')
            if '|' not in link and len(link)<=2048 and link not in urls: urls.append(link)
    pictures='|'.join(urls[:12])
    if len(pictures)>2048:
        while urls and len('|'.join(urls[:12]))>2048: urls.pop(min(11,len(urls)-1))
        pictures='|'.join(urls[:12])
    row=('Draft',sku,cat,title,'1000',pictures,desc,'FixedPrice',qty if int(qty)>0 else '',upc,price)
    for v in row:
        if re.match(r'^[\s\x00-\x1f]*[=+@-]',v): raise ValueError('A feed field begins with a spreadsheet formula character; review it first')
    buf=io.StringIO(newline='')
    writer=csv.writer(buf)
    writer.writerow(DRAFT_COLUMNS)
    writer.writerow(row)
    return buf.getvalue()

class FeedNoRedirect(urllib.request.HTTPRedirectHandler):
    """Never forward seller credentials or resubmit feed requests to a redirect."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def feed_wire(method,path,body=None,content_type=None):
    # Fixed eBay host, bounded response, no redirects and no automatic retries.
    headers={'Authorization':'Bearer '+seller_oauth.access_token(),'X-EBAY-C-MARKETPLACE-ID':'EBAY_GB','Accept':'*/*'}
    if content_type: headers['Content-Type']=content_type
    req=urllib.request.Request(BASE+path,method=method,data=body,headers=headers)
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),FeedNoRedirect())
    with opener.open(req,timeout=90) as res:
        raw=res.read(10*1024*1024+1)
        if len(raw)>10*1024*1024: raise ValueError('Feed response exceeds 10 MB')
        return res.status,res.headers,raw

def feed_owner():
    root,ns=sync_trading('GetUser',{})
    name=root.findtext('e:User/e:UserID',namespaces=ns)
    if not name: raise ValueError('Connected seller identity could not be verified')
    return name

def feed_job(sku):
    with closing(db_connect()) as db:
        row=db.execute('SELECT payload FROM seller_hub_draft_jobs WHERE sku=?',(sku,)).fetchone()
        return json.loads(row[0]) if row else None

def save_feed_job(sku,job,new=False):
    job['updated']=datetime.now(timezone.utc).isoformat()
    with closing(db_connect()) as db, db:
        if new: db.execute('INSERT INTO seller_hub_draft_jobs VALUES (?,?)',(sku,json.dumps(job)))
        else: db.execute('UPDATE seller_hub_draft_jobs SET payload=? WHERE sku=?',(json.dumps(job),sku))

def public_feed_job(job):
    return {k:v for k,v in job.items() if k not in ('csv','seller')}

def feed_read_task(job):
    task=job.get('task_id')
    if not isinstance(task,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,150}',task): raise ValueError('No verified task ID; reconcile in Seller Hub Reports before any retry')
    status,_,raw=feed_wire('GET',FEED_PATH+'/'+task)
    result=json.loads(raw)
    if status!=200 or result.get('taskId')!=task or result.get('feedType')!='FX_LISTING': raise ValueError('Feed task identity not verified')
    return result

def feed_upload(sku,job):
    import secrets
    # The pending journal is committed before the potentially successful write.
    job['state']='upload_uncertain';job['message']='Upload outcome not verified; refresh task status before any further action'
    save_feed_job(sku,job)
    boundary='draft'+secrets.token_hex(16)
    content=('--'+boundary+'\r\nContent-Disposition: form-data; name="file"; filename="seller-hub-draft.csv"\r\nContent-Type: text/csv\r\n\r\n').encode()+job['csv'].encode('utf-8-sig')+('\r\n--'+boundary+'--\r\n').encode()
    status,_,_=feed_wire('POST',FEED_PATH+'/'+job['task_id']+'/upload_file',content,'multipart/form-data; boundary='+boundary)
    if status not in (200,202): raise ValueError('Upload acknowledgement not verified; refresh task status')
    job.update(state='submitted',message='CSV accepted for processing; draft creation not yet confirmed')
    save_feed_job(sku,job)

def guard_feed_publication(sku,publish):
    # Serialize the check and publication against draft task creation in this manager.
    with feed_lock:
        if feed_job(sku): raise ValueError('A Seller Hub draft submission exists for this SKU. Manage it in Seller Hub; reconcile before publishing another listing.')
        return publish()

seller_operations.feed_publication_guard=guard_feed_publication

@route('/seller-hub-drafts/<action>',method='POST')
def seller_hub_drafts(action):
    response.content_type='application/json';response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403;return json.dumps({'error':'Local dashboard origin required'})
    if not feed_lock.acquire(blocking=False):
        response.status=409;return json.dumps({'error':'Another draft operation is in progress'})
    try:
        p=request.json or {};sku=p.get('sku')
        if action=='history':
            with closing(db_connect()) as db:
                return json.dumps({'jobs':[public_feed_job(json.loads(row[0])) for row in db.execute('SELECT payload FROM seller_hub_draft_jobs')]})
        if not isinstance(sku,str) or not re.fullmatch(r'(?:[A-Za-z0-9]{10}|TEMU-[0-9]{1,20}(?:-[0-9]{1,20})?)',sku): raise ValueError('Invalid SKU')
        job=feed_job(sku)
        if action in ('preview','submit'):
            if job: raise ValueError('A draft task already exists for this SKU. Refresh its status; do not create a duplicate.')
            with closing(db_connect()) as db:
                rev=db.execute('SELECT revision FROM catalogue_state WHERE id=1').fetchone()[0]
                if type(p.get('revision')) is not int or p['revision']!=rev: raise ValueError('Catalogue changed; save and reload before generating draft')
                row=db.execute('SELECT payload FROM catalogue WHERE asin=?',(sku,)).fetchone()
                if not row: raise ValueError('Product not found in local catalogue')
                product=json.loads(row[0])
                snapshot=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                if snapshot and any(r.get('sku')==sku for r in json.loads(snapshot[0])): raise ValueError('SKU exists in active listing snapshot; review before creating a draft')
            csv_text=draft_feed_csv(sku,product)
            if action=='preview': return json.dumps({'csv':csv_text,'sku':sku,'message':'Draft CSV only; no eBay request sent'})
            if p.get('confirmed') is not True: raise ValueError('Explicit confirmation required')
            owner=feed_owner()
            # An existing Inventory API unpublished offer may coexist with this draft,
            # but an active/ambiguous offer must block creation.
            existing=seller_operations.find_unpublished(sku)
            if existing and p.get('allow_unpublished_offer') is not True: raise ValueError('Unpublished Inventory API offer exists; explicitly acknowledge it before creating a separate draft')
            if probe_api('feed').get('status')!='available': raise ValueError('Sell Feed permission check failed. Test Feed in API Access Centre.')
            job={'sku':sku,'seller':owner,'state':'create_uncertain','csv':csv_text,'message':'Task creation outcome not verified; do not resubmit'}
            save_feed_job(sku,job,new=True)
            code,headers,_=feed_wire('POST',FEED_PATH,json.dumps({'feedType':'FX_LISTING','schemaVersion':'1.0'}).encode(),'application/json')
            location=urllib.parse.urlsplit(headers.get('Location',''))
            task=location.path.rsplit('/',1)[-1]
            if code not in (200,201,202) or location.scheme!='https' or location.netloc!='api.ebay.com' or location.path!=FEED_PATH+'/'+task or not re.fullmatch(r'[A-Za-z0-9_-]{1,150}',task):
                raise ValueError('eBay task ID not verified; reconcile before resubmitting')
            job.update(task_id=task,state='task_created',message='Task created; waiting for upload eligibility')
            save_feed_job(sku,job)
            result=feed_read_task(job)
            if result.get('status')=='CREATED': feed_upload(sku,job)
            return json.dumps(public_feed_job(job))
        if action not in ('refresh','upload','result','manual_csv'): raise ValueError('Unknown draft action')
        if not job: raise ValueError('No saved draft task for this SKU')
        if feed_owner()!=job['seller']: raise ValueError('Connected seller does not match the original draft submission')
        if action=='manual_csv':
            if p.get('confirmed') is not True: raise ValueError('Confirm the draft is absent from Seller Hub and that you reviewed the Reports result')
            if job['state']=='manual_exported': return json.dumps({'csv':job['csv'],'sku':sku})
            # If createTask was uncertain and no ID was saved, this app could not have uploaded any CSV.
            if not (job['state']=='create_uncertain' and not job.get('task_id')):
                remote=feed_read_task(job)
                summary=remote.get('uploadSummary') or {}
                if remote.get('status') not in ('FAILED','COMPLETED','COMPLETED_WITH_ERROR') or type(summary.get('successCount')) is not int or summary['successCount']!=0 or type(summary.get('failureCount')) is not int or summary['failureCount']!=1:
                    raise ValueError('No verified failed single-row task; do not upload a duplicate manually')
            job.update(state='manual_exported',message='Manual draft CSV exported after reconciliation. Check Seller Hub before uploading; app resubmission remains blocked.')
            save_feed_job(sku,job)
            return json.dumps({'csv':job['csv'],'sku':sku})
        if action=='result':
            result=feed_read_task(job)
            if result.get('status') not in ('COMPLETED','COMPLETED_WITH_ERROR','FAILED'): raise ValueError('Result file not ready')
            code,headers,raw=feed_wire('GET',FEED_PATH+'/'+job['task_id']+'/download_result_file')
            if code!=200 or not raw: raise ValueError('Result file unavailable')
            mime=headers.get('Content-Type','').lower()
            ext='.zip' if raw.startswith(b'PK\x03\x04') else '.gz' if raw.startswith(b'\x1f\x8b') else '.csv' if 'csv' in mime else '.xml' if raw.lstrip().startswith(b'<') else '.bin'
            return json.dumps({'file':base64.b64encode(raw).decode(),'filename':'draft-result-'+job['task_id']+ext})
        result=feed_read_task(job)
        status=result.get('status')
        if action=='upload':
            if p.get('confirmed') is not True or job['state']!='task_created' or status!='CREATED': raise ValueError('Only a verified, not-yet-uploaded CREATED task can be uploaded')
            feed_upload(sku,job)
        else:
            summary=result.get('uploadSummary') or {}
            job['remote_status']=status
            job['upload_summary']={k:summary.get(k) for k in ('successCount','failureCount')}
            if job['state']=='manual_exported':
                save_feed_job(sku,job)
                return json.dumps(public_feed_job(job))
            if status=='COMPLETED' and type(summary.get('successCount')) is int and summary['successCount']==1 and type(summary.get('failureCount')) is int and summary['failureCount']==0:
                job.update(state='reported_success',message='eBay reports one successful row. Confirm the draft in Seller Hub; download the result file.')
            elif status in ('COMPLETED','COMPLETED_WITH_ERROR','FAILED'):
                job.update(state='needs_review',message='Task ended without verified single-row success. Download the result; do not resubmit automatically.')
            elif status=='CREATED' and job['state']=='task_created':
                job['message']='Task ready; select Continue draft upload'
            else: job['message']='Remote task status: '+str(status)+'; creation not verified'
            save_feed_job(sku,job)
        return json.dumps(public_feed_job(job))
    except urllib.error.HTTPError as exc:
        response.status=502;return json.dumps({'error':'eBay Feed HTTP '+str(exc.code)+'. Check API access and refresh any saved task; do not retry an uncertain upload.'})
    except (urllib.error.URLError,TimeoutError):
        response.status=502;return json.dumps({'error':'Feed request timed out or connection failed. Refresh any saved task; do not retry an uncertain upload.'})
    except ValueError as exc:
        response.status=400;return json.dumps({'error':str(exc)[:500] if not isinstance(exc,json.JSONDecodeError) else 'Invalid eBay response; reconcile task before retrying'})
    except Exception:
        response.status=502;return json.dumps({'error':'Draft operation could not be verified. Check saved task history before retrying.'})
    finally:
        feed_lock.release()

def backup_db():
    folder=DATA_DIR/'backups'; folder.mkdir(exist_ok=True)
    target=folder/(datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')+'.sqlite3')
    partial=target.with_suffix('.partial')
    try:
        with closing(db_connect()) as src, closing(sqlite3.connect(partial)) as dst:
            src.backup(dst)
            if dst.execute('PRAGMA quick_check').fetchall()!=[('ok',)]:
                raise sqlite3.DatabaseError('Backup integrity check failed')
        # Publish only a complete, checked file, after closing both handles (Windows safe).
        partial.replace(target)
    finally:
        partial.unlink(missing_ok=True)
    return target.name
@route('/local-data/<action>',method='POST')
def local_data(action):
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    try:
        # Read the full catalogue without Bottle's small JSON parser limit.
        if request.content_length > 100*1024*1024:
            raise ValueError('Catalogue request exceeds 100 MB')
        p=json.load(request.body)
        if not isinstance(p,dict): raise ValueError('Expected a JSON object')
        with closing(db_connect()) as db, db:
            if action=='load':
                db.execute('BEGIN')
                rev=db.execute('SELECT revision FROM catalogue_state WHERE id=1').fetchone()[0]
                return json.dumps({'revision':rev,'catalogue':{k:json.loads(v) for k,v in db.execute('SELECT asin,payload FROM catalogue')}})
            if action=='delete_products':
                skus=p.get('skus')
                scope=p.get('scope')
                if p.get('confirmed') is not True or scope not in ('selected','all_archives'):
                    raise ValueError('Explicit local deletion confirmation and scope required')
                if not isinstance(skus,list) or not 1<=len(skus)<=20000 or any(
                    not isinstance(k,str) or not re.fullmatch(r'(?:[A-Za-z0-9]{10}|TEMU-[0-9]{1,20}(?:-[0-9]{1,20})?)',k) for k in skus
                ) or len(set(skus))!=len(skus):
                    raise ValueError('Select valid, unique local product IDs')
                db.execute('BEGIN IMMEDIATE')
                rev=db.execute('SELECT revision FROM catalogue_state WHERE id=1').fetchone()[0]
                if type(p.get('revision')) is not int or p['revision']!=rev:
                    response.status=409; return json.dumps({'error':'Catalogue changed in another tab. Reload before deleting.'})
                records={k:json.loads(v) for k,v in db.execute('SELECT asin,payload FROM catalogue')}
                def published(x):
                    return str(x.get('status') or 'Draft').strip().upper()=='PUBLISHED' or bool(x.get('listingId'))
                if any(k not in records or published(records[k]) for k in skus):
                    raise ValueError('Selection changed or contains published products; reload before deleting')
                if scope=='all_archives' and set(skus)!={k for k,x in records.items() if x.get('archived') is True and not published(x)}:
                    raise ValueError('Archive selection changed; refresh before deleting all archives')
                # A checked backup is taken before any DELETE while the write reservation
                # prevents concurrent catalogue changes. No eBay or feed journal writes.
                backup=backup_db()
                db.executemany('DELETE FROM catalogue WHERE asin=?',[(k,) for k in skus])
                db.execute('UPDATE catalogue_state SET revision=revision+1 WHERE id=1')
                db.execute('INSERT INTO activity(created,message) VALUES (?,?)',
                           (datetime.now(timezone.utc).isoformat(),'Deleted '+str(len(skus))+' local product(s); backup '+backup+'; eBay unchanged'))
                return json.dumps({'revision':rev+1,'deleted':skus,'count':len(records)-len(skus),'backup':backup})
            if action=='save':
                data=p.get('catalogue')
                if not isinstance(data,dict) or len(data)>20000 or any(not re.fullmatch(r'(?:[A-Za-z0-9]{10}|TEMU-[0-9]{1,20}(?:-[0-9]{1,20})?)',k) or not isinstance(v,dict) for k,v in data.items()):
                    raise ValueError('Invalid catalogue data')
                db.execute('BEGIN IMMEDIATE')
                rev=db.execute('SELECT revision FROM catalogue_state WHERE id=1').fetchone()[0]
                if p.get('revision')!=rev:
                    response.status=409; return json.dumps({'error':'Catalogue changed in another tab. Reload before saving.'})
                now=datetime.now(timezone.utc).isoformat()
                db.execute('DELETE FROM catalogue')
                db.executemany('INSERT INTO catalogue VALUES (?,?,?)',[(k,json.dumps(v,ensure_ascii=False),now) for k,v in data.items()])
                db.execute('UPDATE catalogue_state SET revision=revision+1 WHERE id=1')
                return json.dumps({'revision':rev+1,'count':len(data)})
            if action=='activity':
                msg=str(p.get('message',''))[:2000]
                db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(datetime.now(timezone.utc).isoformat(),msg))
                return json.dumps({'saved':True})
            if action=='history':
                return json.dumps({'entries':db.execute('SELECT created,message FROM activity ORDER BY id DESC LIMIT 200').fetchall()})
            if action=='backup':
                return json.dumps({'backup':backup_db()})
            raise ValueError('Unknown local data action')
    except Exception as exc:
        response.status=400
        event('local_database_operation','failed')
        return json.dumps({'error':type(exc).__name__+': '+str(exc) if isinstance(exc,(ValueError,sqlite3.Error)) else 'Local database operation failed ('+type(exc).__name__+'); see server console'})


# Read-only Trading API listing snapshot, separate from Inventory API items.
with closing(db_connect()) as db, db:
    db.execute('CREATE TABLE IF NOT EXISTS ebay_listing_snapshot (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL, updated TEXT NOT NULL)')
listing_lock=threading.Lock()
def trading_active_page(page):
    import xml.etree.ElementTree as ET
    ns={'e':'urn:ebay:apis:eBLBaseComponents'}
    body=('<?xml version="1.0" encoding="utf-8"?><GetMyeBaySellingRequest xmlns="urn:ebay:apis:eBLBaseComponents"><ActiveList><Include>true</Include><Pagination><EntriesPerPage>100</EntriesPerPage><PageNumber>'+str(page)+'</PageNumber></Pagination></ActiveList></GetMyeBaySellingRequest>').encode()
    req=urllib.request.Request(BASE+'/ws/api.dll',data=body,headers={'X-EBAY-API-IAF-TOKEN':seller_oauth.access_token(),'X-EBAY-API-CALL-NAME':'GetMyeBaySelling','X-EBAY-API-SITEID':'3','X-EBAY-API-COMPATIBILITY-LEVEL':'1423','Content-Type':'text/xml'})
    with diagnostic_span('eBay Trading GetMyeBaySelling transport'):
        with urllib.request.urlopen(req,timeout=60) as res: raw=res.read()
    with diagnostic_span('eBay Trading GetMyeBaySelling XML decode'):
        root=ET.fromstring(raw)
    if root.findtext('e:Ack',namespaces=ns) not in ('Success','Warning'):
        codes=[x.text or '' for x in root.findall('e:Errors/e:ErrorCode',ns)]
        diagnostic_record('eBay Trading GetMyeBaySelling application response','rejected',','.join(c for c in codes if c.isdigit()) or 'unknown')
        raise ValueError('Trading API error: '+', '.join(codes))
    active=root.find('e:ActiveList',ns)
    if active is None: raise ValueError('Active listing response missing')
    rows=[]
    for item in active.findall('e:ItemArray/e:Item',ns):
        def val(path): return item.findtext('/'.join('e:'+x for x in path.split('/')),namespaces=ns)
        price=item.find('e:SellingStatus/e:CurrentPrice',ns)
        rows.append({'id':val('ItemID'),'sku':val('SKU'),'title':val('Title'),'price':price.text if price is not None else None,'currency':price.get('currencyID') if price is not None else None,'quantity':val('QuantityAvailable'),'listed_quantity':val('Quantity'),'sold':val('SellingStatus/QuantitySold'),'status':val('SellingStatus/ListingStatus') or 'Active','site':val('Site'),'category':val('PrimaryCategory/CategoryID'),'url':val('ListingDetails/ViewItemURL'),'published_at':val('ListingDetails/StartTime'),'variations':item.find('e:Variations',ns) is not None})
    pages=active.findtext('e:PaginationResult/e:TotalNumberOfPages',namespaces=ns)
    if pages is None: raise ValueError('Pagination information missing')
    return rows,int(pages)
with closing(db_connect()) as db, db:
    db.execute('CREATE TABLE IF NOT EXISTS listing_local (id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS ended_listing_archive (id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
def listing_detail(item_id):
    root,ns=end_read(sync_trading,'GetItem',{'DetailLevel':'ReturnAll','ItemID':item_id,'IncludeItemSpecifics':'true'})
    item=root.find('e:Item',ns)
    if item is None: raise ValueError('GetItem did not return a listing')
    if item.findtext('e:ItemID',namespaces=ns)!=item_id: raise ValueError('GetItem returned a different listing ID')
    def val(path): return item.findtext('/'.join('e:'+x for x in path.split('/')),namespaces=ns)
    return {'description':val('Description'),'title':val('Title'),'published_at':val('ListingDetails/StartTime'),'listing_type':val('ListingType'),'category':val('PrimaryCategory/CategoryID'),'site':val('Site'),'status':val('SellingStatus/ListingStatus'),'sold':val('SellingStatus/QuantitySold'),'specifics':{n.findtext('e:Name',namespaces=ns):[v.text for v in n.findall('e:Value',ns)] for n in item.findall('e:ItemSpecifics/e:NameValueList',ns) if n.findtext('e:Name',namespaces=ns)}}
def revise_listing_description(item_id, description, previous):
    current=listing_detail(item_id)
    if current.get('status')!='Active' or current.get('listing_type')!='FixedPriceItem':
        raise ValueError('Only active fixed price listings are supported here')
    if current.get('description')!=previous:
        raise ValueError('Live description changed; reopen editor before retrying')
    with closing(db_connect()) as db:
        row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
        journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(item_id,)).fetchone()
    matches=[x for x in json.loads(row[0]) if x.get('id')==item_id] if row else []
    if len(matches)!=1 or matches[0].get('variations'): raise ValueError('Refresh inventory; only active single-SKU listings are supported')
    if journal and json.loads(journal[0]).get('state') in ('pending','uncertain','temu_pending','temu_uncertain'):
        raise ValueError('Prior eBay write unverified; review Seller Hub')
    sku=str(matches[0].get('sku') or '')
    before,offer,_=listing_edit_state(item_id,sku)
    if offer:
        # Inventory-model listings cannot be revised using Trading API.
        # updateOffer is a complete replacement; never discard unrecognised fields.
        allowed={'availableQuantity','categoryId','charity','extendedProducerResponsibility','format','hideBuyerDetails','includeCatalogProductDetails','listingDescription','listingDuration','listingPolicies','lotSize','marketplaceId','merchantLocationKey','pricingSummary','quantityLimitPerBuyer','regulatory','secondaryCategoryId','storeCategoryNames','tax','sku'}
        if set(offer)-allowed-{'offerId','listing','status'}: raise ValueError('Offer contains unrecognised fields; cannot safely replace it')
        if not all(offer.get(k) is not None for k in ('sku','marketplaceId','format','categoryId','merchantLocationKey','pricingSummary','listingPolicies','listingDescription')): raise ValueError('Complete Inventory offer required before editing description')
        item=end_read(seller_operations.api,'GET','/inventory/v1/inventory_item/'+seller_operations.ident(sku))
        if item.get('inventoryItemGroupKeys'): raise ValueError('Grouped inventory requires manual review')
        path='/inventory/v1/offer/'+seller_operations.ident(offer['offerId'])
        body={k:v for k,v in offer.items() if k in allowed}
        body['listingDescription']=description
    latest,latest_offer,_=listing_edit_state(item_id,sku)
    if latest!=before or latest_offer!=offer or listing_detail(item_id).get('description')!=previous:
        raise ValueError('Listing changed during review; reopen editor')
    try:
        if offer: seller_operations.api('PUT',path,body)
        else: sync_trading('ReviseFixedPriceItem',{'Item':{'ItemID':item_id,'Description':description}})
    except Exception:
        # A rejected or lost response is not evidence that no update occurred.
        raise ValueError('Description revision not confirmed. Check Seller Hub before retrying.') from None
    try:
        after,after_offer,_=listing_edit_state(item_id,sku)
        detail=listing_detail(item_id)
        verified=after==before and detail.get('description')==description
        if offer:
            verified=verified and after_offer is not None and {k:v for k,v in after_offer.items() if k in allowed}==body
    except Exception:
        return {'accepted':True,'verified':False,'message':'eBay accepted revision but readback failed; reopen before retrying'}
    return {'accepted':True,'verified':verified,'detail':detail}
# Individual and bulk UI revisions share this single-listing, verified operation.
EDIT_POLICY_FIELDS={
    'paymentPolicyId':('payment_policy','paymentPolicies','SellerPaymentProfile','PaymentProfileID'),
    'returnPolicyId':('return_policy','returnPolicies','SellerReturnProfile','ReturnProfileID'),
    'fulfillmentPolicyId':('fulfillment_policy','fulfillmentPolicies','SellerShippingProfile','ShippingProfileID'),
}
def listing_edit_state(lid, sku):
    from decimal import Decimal
    live=end_read(sync_live_listing,lid)
    if live['sku']!=sku: raise ValueError('Listing SKU changed; refresh inventory')
    out,n=end_read(sync_trading,'GetUser',{})
    if not live['seller'] or out.findtext('e:User/e:UserID',namespaces=n)!=live['seller']: raise ValueError('Listing ownership not verified')
    out,n=end_read(sync_trading,'GetItem',{'ItemID':lid,'DetailLevel':'ReturnAll'})
    item=out.find('e:Item',n)
    if item is None or item.findtext('e:ItemID',namespaces=n)!=lid or (item.findtext('e:SKU',namespaces=n) or '')!=sku or item.findtext('e:Seller/e:UserID',namespaces=n)!=live['seller'] or item.findtext('e:SellingStatus/e:ListingStatus',namespaces=n)!='Active': raise ValueError('Live identity changed')
    price=item.find('e:SellingStatus/e:CurrentPrice',n)
    if price is None or price.get('currencyID')!='GBP': raise ValueError('Live GBP price unavailable')
    value=Decimal(price.text)
    if not value.is_finite() or value<=0: raise ValueError('Invalid live price')
    policies={key:item.findtext('e:SellerProfiles/e:'+profile+'/e:'+field,namespaces=n) for key,(_,_,profile,field) in EDIT_POLICY_FIELDS.items()}
    offer=end_read(sync_offer,lid,sku) if sku else None
    if offer:
        offer=end_read(seller_operations.api,'GET','/inventory/v1/offer/'+seller_operations.ident(offer['offerId']))
        if offer.get('sku')!=sku or offer.get('marketplaceId')!='EBAY_GB' or offer.get('status')!='PUBLISHED' or offer.get('format')!='FIXED_PRICE' or str((offer.get('listing') or {}).get('listingId'))!=lid: raise ValueError('Live REST offer identity changed')
        policies={key:(offer.get('listingPolicies') or {}).get(key) for key in EDIT_POLICY_FIELDS}
    return {'price':format(value,'.2f'),'quantity':live['quantity'],'policies':policies,'seller':live['seller'],'sku':sku},offer,item.find('e:ShippingServiceCostOverrideList',n) is not None

def listing_edit(action,p):
    from decimal import Decimal
    lid=str(p.get('id',''))
    if not re.fullmatch(r'[0-9]{9,15}',lid): raise ValueError('Invalid listing ID')
    if not stock_sync_lock.acquire(blocking=False): raise ValueError('Another stock operation is running; retry when finished')
    try:
        with listing_lock:
            with closing(db_connect()) as db:
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(lid,)).fetchone()
            matches=[x for x in json.loads(row[0]) if x.get('id')==lid] if row else []
            if len(matches)!=1 or matches[0].get('variations'): raise ValueError('Refresh inventory; only active single-SKU listings are supported')
            sku=str(matches[0].get('sku') or '')
            before,offer,shipping_override=listing_edit_state(lid,sku)
            if action=='edit_preview': return {'current':before,'route':'Inventory API' if offer else 'Trading API'}
            if p.get('confirmed') is not True: raise ValueError('Explicit confirmation required')
            previous=json.loads(journal[0]) if journal else {}
            if previous.get('state') in ('pending','uncertain','temu_pending','temu_uncertain'): raise ValueError('Prior eBay write unverified; review Seller Hub')
            changes=p.get('changes')
            if not isinstance(changes,dict) or not changes or not set(changes)<= {'price','quantity',*EDIT_POLICY_FIELDS}: raise ValueError('Invalid listing changes')
            expected=p.get('expected')
            if not isinstance(expected,dict) or expected.get('sku')!=sku or expected.get('price')!=before['price'] or expected.get('quantity')!=before['quantity'] or ('policies' in expected and expected['policies']!=before['policies']): raise ValueError('Live listing changed since review. Refresh and review again.')
            price=changes.get('price')
            if 'price' in changes:
                if not isinstance(price,str) or not re.fullmatch(r'[0-9]{1,6}(?:\.[0-9]{1,2})?',price) or not 0<Decimal(price)<=100000: raise ValueError('Enter a valid GBP price')
                price=format(Decimal(price),'.2f')
            target=changes.get('quantity')
            if 'quantity' in changes:
                if type(target) is not int or not 0<=target<=99999: raise ValueError('Enter a whole stock quantity between 0 and 99999')
                if target==0:
                    prefs,n=end_read(sync_trading,'GetUserPreferences',{'ShowOutOfStockControlPreference':'true'})
                    if prefs.findtext('e:OutOfStockControlPreference',namespaces=n)!='true': raise ValueError('Enable eBay out-of-stock control before setting quantity to zero')
            requested={k:changes[k] for k in EDIT_POLICY_FIELDS if k in changes}
            for k,value in requested.items():
                if not isinstance(value,str) or not re.fullmatch(r'[0-9]{1,20}',value): raise ValueError('Invalid business policy ID')
                endpoint,collection,_,_=EDIT_POLICY_FIELDS[k]
                data=seller_operations.api('GET','/account/v1/'+endpoint,params={'marketplace_id':'EBAY_GB'})
                if not any(str(v.get(k))==value and v.get('marketplaceId')=='EBAY_GB' for v in data.get(collection,[])): raise ValueError('Selected UK business policy no longer available')
            desired={**before,'policies':{**before['policies'],**requested}}
            if price is not None: desired['price']=price
            if target is not None: desired['quantity']=target
            if desired==before: return {'verified':True,'current':before,'message':'Already matches requested values; no write sent'}
            if offer:
                path='/inventory/v1/offer/'+seller_operations.ident(offer['offerId'])
                item=end_read(seller_operations.api,'GET','/inventory/v1/inventory_item/'+seller_operations.ident(sku))
                if item.get('inventoryItemGroupKeys'): raise ValueError('Grouped inventory requires manual review')
                availability=(item.get('availability') or {}).get('shipToLocationAvailability') or {}
                available=availability.get('quantity')
                if target is not None and (type(available) is not int or target>available):
                    raise ValueError('Requested quantity exceeds verified Inventory API stock. Increase total inventory first in Advanced tools or Seller Hub.')
                if requested:
                    # updateOffer is a replacement. Keep every writable existing field,
                    # and refuse unknown fields rather than silently removing them.
                    allowed={'availableQuantity','categoryId','charity','extendedProducerResponsibility','format','hideBuyerDetails','includeCatalogProductDetails','listingDescription','listingDuration','listingPolicies','lotSize','marketplaceId','merchantLocationKey','pricingSummary','quantityLimitPerBuyer','regulatory','secondaryCategoryId','storeCategoryNames','tax','sku'}
                    readonly={'offerId','listing','status'}
                    if set(offer)-allowed-readonly: raise ValueError('Offer contains unrecognised fields; policy revision requires Seller Hub to preserve them')
                    body={k:v for k,v in offer.items() if k in allowed}
                    body['listingPolicies']={**offer.get('listingPolicies',{}),**requested}
                    if price is not None: body['pricingSummary']={**offer.get('pricingSummary',{}),'price':{'currency':'GBP','value':price}}
                    if target is not None: body['availableQuantity']=target
                    def write(): seller_operations.api('PUT',path,body)
                else:
                    update={'offerId':offer['offerId']}
                    if price is not None: update['price']={'currency':'GBP','value':price}
                    if target is not None: update['availableQuantity']=target
                    def write():
                        d=seller_operations.api('POST','/inventory/v1/bulk_update_price_quantity',{'requests':[{'sku':sku,'offers':[update]}]})
                        replies=d.get('responses',[])
                        if len(replies)!=1 or int(replies[0].get('statusCode',0)) not in (200,204) or replies[0].get('errors'): raise ValueError('REST update not confirmed')
            else:
                if requested:
                    if shipping_override: raise ValueError('Listing has postage cost overrides; revise policies in Seller Hub to preserve them')
                    if not all(desired['policies'].values()): raise ValueError('All existing business policies must be known or explicitly selected')
                    profiles={profile:{field:desired['policies'][k]} for k,(_,_,profile,field) in EDIT_POLICY_FIELDS.items()}
                    fields={'ItemID':lid,'SellerProfiles':profiles}
                    if price is not None: fields['StartPrice']=price
                    if target is not None: fields['Quantity']=target
                    def write(): sync_trading('ReviseFixedPriceItem',{'Item':fields})
                else:
                    fields={'ItemID':lid}
                    if price is not None: fields['StartPrice']=price
                    if target is not None: fields['Quantity']=target
                    def write(): sync_trading('ReviseInventoryStatus',{'InventoryStatus':fields})
            latest,latest_offer,_=listing_edit_state(lid,sku)
            if latest!=before or latest_offer!=offer: raise ValueError('Listing changed before update; review again')
            entry={'state':'pending','sku':sku,'seller':before['seller'],'manual_edit':changes}
            sync_save(lid,entry)
            try:
                write()
                after,_,_=listing_edit_state(lid,sku)
                if after!=desired: raise ValueError('Live readback differs from requested revision')
                with closing(db_connect()) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                    rows=json.loads(row[0])
                    for x in rows:
                        if x.get('id')==lid: x.update(price=after['price'],quantity=after['quantity'])
                    db.execute('UPDATE ebay_listing_snapshot SET payload=? WHERE id=1',(json.dumps(rows),))
                    # Manual quantity decisions supersede any app-paused restoration.
                    record=previous if target is None and previous else {**entry,'state':'manual_verified'}
                    db.execute('INSERT OR REPLACE INTO stock_sync_journal VALUES (?,?)',(lid,json.dumps(record)))
                    db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(datetime.now(timezone.utc).isoformat(),'Verified listing revision '+lid))
                return {'verified':True,'current':after,'message':'eBay revision verified'}
            except Exception:
                entry['state']='uncertain';sync_save(lid,entry)
                raise ValueError('Listing update outcome uncertain. Check Seller Hub before retrying; automatic changes blocked.') from None
    finally:
        stock_sync_lock.release()

def refresh_active_inventory():
    if not listing_lock.acquire(blocking=False): raise ValueError('Import already running')
    try:
        rows,pages=trading_active_page(1)
        if pages>500: raise ValueError('Import exceeds 500 page safety limit')
        for page in range(2,pages+1):
            more,total=trading_active_page(page)
            if total!=pages: raise ValueError('Listing count changed during import; retry')
            rows.extend(more)
        if any(not x['id'] for x in rows) or len({x['id'] for x in rows})!=len(rows): raise ValueError('Incomplete or duplicate listing IDs; retry')
        now=datetime.now(timezone.utc).isoformat()
        with closing(db_connect()) as db, db: db.execute('INSERT OR REPLACE INTO ebay_listing_snapshot VALUES (1,?,?)',(json.dumps(rows),now))
        return {'rows':rows,'updated':now}
    finally: listing_lock.release()

@route('/existing-listings/<action>',method='POST')
def existing_listings(action):
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    try:
        if action in ('edit_preview','edit_apply'):
            return json.dumps(listing_edit(action,request.json or {}))
        if action=='revise_description':
            p=json.load(request.body)
            item_id=str(p.get('id',''))
            description=p.get('description')
            if not re.fullmatch(r'[0-9]{9,15}',item_id) or p.get('confirmed') is not True or not isinstance(description,str) or not description.strip() or len(description)>500000 or not isinstance(p.get('previous'),str): raise ValueError('Invalid or unconfirmed description revision')
            with closing(db_connect()) as db, db:
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
            if not row or not any(x.get('id')==item_id for x in json.loads(row[0])): raise ValueError('Listing must be imported first')
            with listing_lock:
                return json.dumps(revise_listing_description(item_id,description,p['previous']))
        if action in ('local','detail'):
            p=json.load(request.body)
            item_id=str(p.get('id',''))
            if not re.fullmatch(r'[0-9]{9,15}',item_id): raise ValueError('Invalid listing ID')
            with closing(db_connect()) as db, db:
                row=db.execute('SELECT payload FROM listing_local WHERE id=?',(item_id,)).fetchone()
                data=json.loads(row[0]) if row else {}
            if action=='detail': patch={'detail':listing_detail(item_id)}
            else:
                patch=p.get('patch',{})
                if not isinstance(patch,dict) or not set(patch)<= {'asin','supplier','fees'}: raise ValueError('Invalid local fields')
                if 'asin' in patch and patch['asin'] is not None and not re.fullmatch(r'[A-Z0-9]{10}',str(patch['asin'])): raise ValueError('Invalid ASIN')
            with closing(db_connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row=db.execute('SELECT payload FROM listing_local WHERE id=?',(item_id,)).fetchone()
                data=json.loads(row[0]) if row else {}
                data.update(patch)
                db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(item_id,json.dumps(data)))
            return json.dumps({'local':data})
        if action=='load':
            with closing(db_connect()) as db, db:
                row=db.execute('SELECT payload,updated FROM ebay_listing_snapshot WHERE id=1').fetchone()
                local={k:json.loads(v) for k,v in db.execute('SELECT id,payload FROM listing_local')}
                ended=[json.loads(v) for (v,) in db.execute('SELECT payload FROM ended_listing_archive')]
            return json.dumps({'rows':json.loads(row[0]) if row else [],'updated':row[1] if row else None,'local':local,'ended':ended})
        if action!='import': raise ValueError('Unknown listing action')
        return json.dumps(refresh_active_inventory())
    except Exception as exc:
        response.status=400
        return json.dumps({'error':str(exc) if isinstance(exc,(ValueError,sqlite3.Error,urllib.error.HTTPError)) else 'Listing import failed: '+type(exc).__name__})


# Opt-in quantity synchronisation. No EndItem, relist or publish operations.
# Persistent journal records only quantities changed by this feature.
with closing(db_connect()) as db, db:
    db.execute('CREATE TABLE IF NOT EXISTS stock_sync_journal (id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
stock_sync_lock=threading.Lock()

# All persistent tables must exist before the daily startup snapshot.
try:
    if not any((DATA_DIR/'backups').glob(datetime.now(timezone.utc).strftime('%Y%m%d')+'*.sqlite3')):
        backup_db()
except Exception:
    event('startup_backup','failed')
    print('Startup database backup failed; use manual backup in Settings.')

def sync_trading(name, fields):
    import xml.etree.ElementTree as ET
    ns='urn:ebay:apis:eBLBaseComponents'
    root=ET.Element(name+'Request',xmlns=ns)
    def add(parent, values):
        for key,value in values.items():
            child=ET.SubElement(parent,key)
            if isinstance(value,dict): add(child,value)
            else: child.text=str(value)
    # Match the documented GetItem request and the working inventory-import XML envelope.
    if name=='GetItem' and 'DetailLevel' in fields:
        fields={'DetailLevel':fields['DetailLevel'],**{k:v for k,v in fields.items() if k!='DetailLevel'}}
    add(root,fields)
    body=b'<?xml version="1.0" encoding="utf-8"?>'+ET.tostring(root,encoding='utf-8',short_empty_elements=False)
    with diagnostic_span('eBay Trading '+name+' authentication'):
        access_token=seller_oauth.access_token()
    req=urllib.request.Request(BASE+'/ws/api.dll',data=body,headers={'X-EBAY-API-IAF-TOKEN':access_token,'X-EBAY-API-CALL-NAME':name,'X-EBAY-API-SITEID':'3','X-EBAY-API-COMPATIBILITY-LEVEL':'1477','Content-Type':'text/xml'})
    with diagnostic_span('eBay Trading '+name+' transport'):
        with urllib.request.urlopen(req,timeout=45) as res: raw=res.read()
    with diagnostic_span('eBay Trading '+name+' XML decode'):
        out=ET.fromstring(raw)
    n={'e':ns}
    if out.findtext('e:Ack',namespaces=n) not in ('Success','Warning'):
        messages=[]
        codes=[]
        for error in out.findall('e:Errors',n):
            code=error.findtext('e:ErrorCode',namespaces=n) or 'unknown'
            if code.isdigit(): codes.append(code)
            short=error.findtext('e:ShortMessage',namespaces=n) or ''
            long=error.findtext('e:LongMessage',namespaces=n) or ''
            diagnostic=' '.join((short+' '+long).split())
            if access_token: diagnostic=diagnostic.replace(access_token,'[redacted]')
            messages.append(code+' '+diagnostic[:500])
        diagnostic_record('eBay Trading '+name+' application response','rejected',','.join(codes) or 'unknown')
        raise ValueError(name+' rejected: '+('; '.join(messages) if messages else 'eBay returned no error details'))
    diagnostic_record('eBay Trading '+name+' application response','completed')
    return out,n

def sync_live_listing(lid):
    out,n=sync_trading('GetItem',{'ItemID':lid,'DetailLevel':'ReturnAll'})
    item=out.find('e:Item',n)
    if item is None: raise ValueError('Listing not returned')
    def v(path): return item.findtext('/'.join('e:'+s for s in path.split('/')),namespaces=n)
    if v('ItemID')!=lid or v('Site')!='UK' or v('ListingType')!='FixedPriceItem' or v('ListingDuration')!='GTC' or v('SellingStatus/ListingStatus')!='Active' or item.find('e:Variations',n) is not None:
        raise ValueError('Only active UK single-SKU fixed-price GTC listings supported')
    total=v('Quantity'); sold=v('SellingStatus/QuantitySold')
    if total is None or sold is None or int(total)<int(sold): raise ValueError('Live quantity unavailable')
    return {'sku':v('SKU') or '', 'seller':v('Seller/UserID'), 'quantity':int(total)-int(sold),'tracking':v('InventoryTrackingMethod') or 'ItemID'}

def sync_offer(lid, sku):
    # Only use REST when the exact live listing ID is matched to a single UK offer.
    # Never fall back to Trading on REST transport/permission errors.
    if not sku: raise ValueError('Listing needs a SKU for safe routing')
    try: d=seller_operations.api('GET','/inventory/v1/offer',params={'sku':sku,'limit':50,'offset':0})
    except urllib.error.HTTPError as e:
        if e.code==404: return None
        raise
    offers=d.get('offers',[])
    if d.get('next') or int(d.get('total',len(offers)))>len(offers): raise ValueError('Ambiguous offers')
    if not offers: return None
    matches=[o for o in offers if str((o.get('listing') or {}).get('listingId'))==lid]
    if len(offers)!=1 or len(matches)!=1: raise ValueError('SKU has other or ambiguous REST offers; no automatic change')
    o=matches[0]
    if o.get('sku')!=sku or o.get('marketplaceId')!='EBAY_GB' or o.get('status')!='PUBLISHED' or o.get('format')!='FIXED_PRICE' or not o.get('offerId'): raise ValueError('REST offer not eligible')
    return o

def sync_supplier(asin,postal):
    params={'product':asin,'country':'UK'}
    if postal: params['postal_code']=postal
    req=urllib.request.Request('http://127.0.0.1:8001/products/details?'+urllib.parse.urlencode(params),headers={'Cache-Control':'no-cache','Accept':'application/json'})
    with diagnostic_span('Amazon UK product details transport'):
        with urllib.request.urlopen(req,timeout=120) as r: raw=r.read()
    with diagnostic_span('Amazon UK product details JSON and identity'):
        d=json.loads(raw)
        return interpret_supplier(asin,d,datetime.now(timezone.utc).isoformat())

def sync_save(lid, record):
    with closing(db_connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO stock_sync_journal VALUES (?,?)',(lid,json.dumps(record)))
        db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(datetime.now(timezone.utc).isoformat(),'Stock sync '+lid+': '+record.get('state','unknown')))

@route('/stock-sync/check',method='POST')
def stock_sync_check():
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    try:
        return run_stock_sync(request.json or {})
    except StockSyncBusy as exc:
        response.status=409
        response.set_header('Retry-After','1')
        return json.dumps({'error':str(exc),'code':'stock_sync_busy','stage':'not_started'})
    except Exception as exc:
        response.status=400
        return json.dumps({'error':str(exc)})

def run_stock_sync(p, *, source='manual'):
    if not stock_sync_lock.acquire(blocking=False):
        raise StockSyncBusy('Another stock synchronisation is running')
    try:
        lid=str(p.get('id','')); postal=str(p.get('postal','')).strip()
        from decimal import Decimal, ROUND_HALF_UP
        monitor_only=p.get('monitor_only',False)
        markup_mode='fixed'
        markup=p.get('price_markup')
        if markup is not None:
            if not isinstance(markup,str) or not re.fullmatch(r'[0-9]{1,4}(?:\.[0-9]{1,2})?',markup) or Decimal(markup)>1000: raise ValueError('Invalid Amazon GBP markup')
            markup=Decimal(markup)
        if type(monitor_only) is not bool: raise ValueError('Invalid monitoring mode')
        if p.get('confirmed') is not True or not re.fullmatch(r'[0-9]{9,15}',lid) or not re.fullmatch(r'[A-Za-z0-9 ]{0,10}',postal): raise ValueError('Invalid or unconfirmed stock sync')
        with closing(db_connect()) as db, db:
            row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
            local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
            journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(lid,)).fetchone()
        matches=[x for x in json.loads(row[0]) if x.get('id')==lid] if row else []
        if len(matches)!=1 or matches[0].get('variations') or str(matches[0].get('sku') or '').lower()=='stock': raise ValueError('Select an imported, non-variation, supplier-linked listing')
        item=matches[0]; data=json.loads(local[0]) if local else {}; record=json.loads(journal[0]) if journal else {}
        asin=sync_asin(data.get('asin') if 'asin' in data else item.get('sku'))
        if not asin or str(item.get('sku') or '').startswith('TEMU-'): raise ValueError('No verified Amazon link')
        # Per-listing markup is persisted in SQLite and bound to the supplier identity.
        if 'markup_override' in p:
            if monitor_only or markup is None: raise ValueError('Markup update requires automatic price mode')
            value=p['markup_override']
            mode=p.get('markup_mode','fixed')
            if mode not in ('fixed','percent'): raise ValueError('Invalid markup method')
            if value is not None and (not isinstance(value,str) or not re.fullmatch(r'[0-9]{1,4}(?:\.[0-9]{1,2})?',value) or Decimal(value)>1000): raise ValueError('Invalid individual markup; enter 0 to 1000 in pounds or percent')
            with closing(db_connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
                data=json.loads(row[0]) if row else {}
                if sync_asin(data.get('asin') if 'asin' in data else item.get('sku'))!=asin: raise ValueError('Supplier link changed')
                if value is None: data.pop('amazon_markup',None)
                else: data['amazon_markup']={'asin':asin,'value':format(Decimal(value),'.2f'),**({'mode':'percent'} if mode=='percent' else {})}
                db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(lid,json.dumps(data)))
        override=data.get('amazon_markup') or {}
        if markup is not None and override.get('asin')==asin:
            value=override.get('value')
            if isinstance(value,str) and re.fullmatch(r'[0-9]{1,4}(?:\.[0-9]{1,2})?',value) and Decimal(value)<=1000:
                markup_mode=override.get('mode','fixed')
                if markup_mode not in ('fixed','percent'): raise ValueError('Invalid saved markup method')
                markup=Decimal(value)
        first=sync_supplier(asin,postal)
        with closing(db_connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
            current=json.loads(row[0]) if row else {}
            if sync_asin(current.get('asin') if 'asin' in current else item.get('sku'))!=asin: raise ValueError('Amazon link changed')
            previous=current.get('supplier') or {}
            saved=dict(first)
            if first['price'] is None and previous.get('asin')==asin and previous.get('price') is not None:
                saved.update(price=previous['price'],priceStale=True)
            current['supplier']=saved
            db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(lid,json.dumps(current)))
        if record.get('state') in ('pending','uncertain','temu_pending','temu_uncertain'): return json.dumps({'status':'manual_review','message':'Prior write not verified. Review eBay before making further changes.'})
        eligible=amazon_sale_eligible(first)
        if eligible is None and (monitor_only or markup is None): return json.dumps({'status':'unknown','message':'Amazon availability or quantity relative to five cannot be verified; unchanged'})
        # Observation-only ends here, before any eBay API call or journal write.
        # The existing mutation path remains unchanged for confirmed automatic mode.
        if monitor_only:
            available=eligible is True
            return json.dumps({'status':'observed_in_stock' if available else 'observed_out_of_stock',
                               'message':('Amazon stock is six or more' if available else 'Amazon unavailable or five units or fewer; eBay out-of-stock threshold met')+'; monitor only, no eBay quantity changed.',
                               'price_available':first['price'] is not None, 'supplier_price':first['price'],
                               'supplier_quantity':first['quantity']})
        if markup is None and eligible is True and record.get('state')!='paused': return json.dumps({'status':'in_stock','message':'No change needed'})
        second=sync_supplier(asin,postal)
        if amazon_sale_eligible(second) is not eligible: return json.dumps({'status':'unknown','message':'Amazon stock threshold checks disagree; unchanged'})
        # Only reprice from two matching positive GBP observations; unknown stock
        # does not authorise a quantity change, but can still permit a price update.
        new_price=None
        if markup is not None:
            try:
                cost=Decimal(str(first['price'])); other=Decimal(str(second['price']))
                if cost.is_finite() and cost>0 and cost==other:
                    requested=cost*(1+markup/Decimal('100')) if markup_mode=='percent' else cost+markup
                    # £5 minimum gross margin above verified Amazon cost, even with a lower individual rule.
                    from decimal import ROUND_CEILING
                    floor=(cost+Decimal('5.00')).quantize(Decimal('.01'),rounding=ROUND_CEILING)
                    candidate=max(floor,requested.quantize(Decimal('.01'),rounding=ROUND_HALF_UP))
                    if 0<candidate<=100000: new_price=format(candidate,'.2f')
            except (ArithmeticError,ValueError,TypeError): pass
        if eligible is None and new_price is None: return json.dumps({'status':'unknown','message':'No verified supplier stock or price change; unchanged'})
        with listing_lock:
            live=sync_live_listing(lid)
            if live['sku']!=str(item.get('sku') or ''): raise ValueError('Live SKU differs from imported SKU')
            out,n=sync_trading('GetUser',{})
            seller=out.findtext('e:User/e:UserID',namespaces=n)
            if not seller or seller!=live['seller']: raise ValueError('Listing ownership not verified')
            offer=sync_offer(lid,live['sku'])
            before_price=None
            if new_price is not None:
                before_price,checked_offer,_=listing_edit_state(lid,live['sku'])
                if before_price['quantity']!=live['quantity'] or before_price['seller']!=seller or bool(checked_offer)!=bool(offer) or (offer and checked_offer['offerId']!=offer['offerId']): raise ValueError('Live listing changed during price check')
                if before_price['price']==new_price: new_price=None
            route_name='REST' if offer else 'Trading'
            if not offer and live['tracking']!='ItemID': raise ValueError('SKU-tracked legacy listing requires manual review')
            if record.get('state')=='paused' and any(record.get(k)!=v for k,v in {'seller':seller,'sku':live['sku'],'asin':asin,'route':route_name,'postal':postal}.items()): raise ValueError('Previously paused listing identity or supplier location changed')
            target=live['quantity']; original=live['quantity']
            next_state='unknown' if eligible is None else 'out_of_stock' if eligible is False else 'in_stock'
            if eligible is False and live['quantity']!=0:
                if record.get('state')=='paused': return json.dumps({'status':'manual_review','message':'Quantity changed since sync pause; unchanged'})
                target=0; next_state='paused'
            elif eligible is True and record.get('state')=='paused':
                if live['quantity']!=0: return json.dumps({'status':'manual_review','message':'Quantity manually changed; unchanged'})
                known=[q for q in (first['quantity'],second['quantity']) if q is not None]
                original=int(record['original'])
                target=min([original]+known) if len(known)==2 else 0
                if target<=0: return json.dumps({'status':'unknown','message':'Restock quantity uncertain; unchanged'})
                next_state='restored'
            quantity_changed=target!=live['quantity']
            if not quantity_changed and new_price is None:
                return json.dumps({'status':next_state,'message':'No change needed' if eligible is not None else 'Stock uncertain; unchanged','price_available':markup is None or (before_price is not None),'supplier_price':first['price'],'supplier_quantity':first['quantity']})
            if quantity_changed:
                prefs,n=sync_trading('GetUserPreferences',{'ShowOutOfStockControlPreference':'true'})
                if prefs.findtext('e:OutOfStockControlPreference',namespaces=n)!='true': raise ValueError('Enable eBay out-of-stock control in Selling Preferences first')
                if offer:
                    stock=seller_operations.api('GET','/inventory/v1/inventory_item/'+seller_operations.ident(live['sku']))
                    available=(stock.get('availability') or {}).get('shipToLocationAvailability',{}).get('quantity')
                    if type(available) is not int or available<target: raise ValueError('REST inventory quantity insufficient or unknown')
            # Read again immediately before the write. Journal first, so an interrupted
            # request cannot silently restore a listing or repeat an uncertain mutation.
            if sync_live_listing(lid)!=live: raise ValueError('Live listing changed during check')
            if new_price is not None:
                latest,_,_=listing_edit_state(lid,live['sku'])
                if latest!=before_price: raise ValueError('Live price or quantity changed during check')
            entry={'seller':seller,'sku':live['sku'],'asin':asin,'route':route_name,'postal':postal,'original':original,'target':target,'state':'pending','price':new_price}
            sync_save(lid,entry)
            try:
                if offer:
                    update={'offerId':offer['offerId']}
                    if quantity_changed: update['availableQuantity']=target
                    if new_price is not None: update['price']={'currency':'GBP','value':new_price}
                    d=seller_operations.api('POST','/inventory/v1/bulk_update_price_quantity',{'requests':[{'sku':live['sku'],'offers':[update]}]})
                    replies=d.get('responses',[])
                    if len(replies)!=1 or int(replies[0].get('statusCode',0)) not in (200,204) or replies[0].get('errors'): raise ValueError('REST quantity update not confirmed')
                else:
                    fields={'ItemID':lid}
                    if quantity_changed: fields['Quantity']=target
                    if new_price is not None: fields['StartPrice']=new_price
                    sync_trading('ReviseInventoryStatus',{'InventoryStatus':fields})
                after=sync_live_listing(lid)
                if after['quantity']!=target or after['seller']!=seller or after['sku']!=live['sku']: raise ValueError('Live quantity readback mismatch')
                if new_price is not None:
                    actual,_,_=listing_edit_state(lid,live['sku'])
                    if actual['price']!=new_price or actual['quantity']!=target or actual['policies']!=before_price['policies']: raise ValueError('Live price or policy readback mismatch')
                entry['state']=next_state if quantity_changed else record.get('state','price_verified')
                if not quantity_changed and record: entry={**record,'price':new_price}
                executed_at=datetime.now(timezone.utc).isoformat()
                change={'id':lid,'title':item.get('title') or lid,'executed_at':executed_at,'source':source,'supplier_price':first['price'],'supplier_quantity':first['quantity'],'previous_price':before_price['price'] if before_price else None,'new_price':new_price,'previous_quantity':live['quantity'],'new_quantity':target,'stock_status':'Out of stock' if target==0 else 'In stock','markup_mode':markup_mode,'markup':str(markup) if markup is not None else None,'price_changed':new_price is not None,'quantity_changed':quantity_changed}
                message='Verified eBay update | '+str(item.get('title') or lid)+' | '+lid+' | '+('Price £'+before_price['price']+' to £'+new_price+' | ' if new_price is not None else '')+('Quantity '+str(live['quantity'])+' to '+str(target)+' | ' if quantity_changed else '')+change['stock_status']
                # Keep the verified journal, dashboard snapshot and execution report atomic.
                # A failed local transaction leaves the pre-write pending journal intact.
                with closing(db_connect()) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                    rows=json.loads(row[0])
                    matches=[x for x in rows if x.get('id')==lid]
                    if len(matches)!=1: raise ValueError('Listing snapshot changed')
                    matches[0]['quantity']=target
                    if new_price is not None: matches[0]['price']=new_price
                    db.execute('UPDATE ebay_listing_snapshot SET payload=? WHERE id=1',(json.dumps(rows),))
                    db.execute('INSERT OR REPLACE INTO stock_sync_journal VALUES (?,?)',(lid,json.dumps(entry)))
                    local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
                    local_data=json.loads(local[0]) if local else {}
                    local_data['last_verified_stock_change']=change
                    if source=='background': local_data['last_verified_background_change']=change
                    db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(lid,json.dumps(local_data)))
                    db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(executed_at,'Stock sync '+lid+': '+entry['state']))
                    db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(executed_at,message))
                return json.dumps({'status':next_state,'quantity':target,'price_changed':new_price is not None,'price':new_price,'supplier_price':first['price'],'supplier_quantity':first['quantity'],'executed':change,'message':message})
            except Exception:
                entry['state']='uncertain'; sync_save(lid,entry)
                raise ValueError('Price or quantity write outcome uncertain; check Seller Hub. Automatic retries blocked.')
    finally:
        stock_sync_lock.release()


@route('/existing-listings/temu_apply',method='POST')
def temu_apply_listing():
    from decimal import Decimal, ROUND_HALF_UP
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    if not stock_sync_lock.acquire(blocking=False):
        response.status=409; return json.dumps({'error':'Another stock operation is running'})
    try:
        p=request.json or {}; lid=str(p.get('id',''))
        if p.get('confirmed') is not True or not re.fullmatch(r'[0-9]{9,15}',lid): raise ValueError('Explicit confirmation and listing ID required')
        with listing_lock:
            with closing(db_connect()) as db, db:
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
                journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(lid,)).fetchone()
            matches=[x for x in json.loads(row[0]) if x.get('id')==lid] if row else []
            if len(matches)!=1: raise ValueError('Refresh active listings before updating')
            sku=str(matches[0].get('sku') or '')
            if not re.fullmatch(r'TEMU-[0-9]{1,20}(?:-[0-9]{1,20})?',sku) or matches[0].get('variations'): raise ValueError('Exact single-SKU Temu listing required')
            sp=(json.loads(local[0]) if local else {}).get('supplier') or {}
            if journal and json.loads(journal[0]).get('state') in ('pending','uncertain','temu_pending','temu_uncertain'): raise ValueError('Previous write unverified; review Seller Hub')
            if sp.get('asin')!=sku or sp.get('platform')!='Temu' or sp.get('method')!='browser_extension' or sp.get('error') or sp.get('priceStale') or sp.get('checked')!=p.get('checked'): raise ValueError('Capture exact Temu listing again')
            checked=datetime.fromisoformat(sp['checked'].replace('Z','+00:00'))
            if not 0<=(datetime.now(timezone.utc)-checked).total_seconds()<=3600: raise ValueError('Capture expired; recheck in browser')
            if type(sp.get('price')) not in (int,float) or sp['price']<=0 or type(sp.get('inStock')) is not bool: raise ValueError('Verified price and stock status required')
            price=(Decimal(str(sp['price']))+Decimal('7')).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
            if not price.is_finite() or price<=7 or price>Decimal('100000'): raise ValueError('Invalid selling price')
            q=sp.get('quantity')
            if q is not None and (type(q) is not int or q<0 or (q>0)!=sp['inStock']): raise ValueError('Conflicting stock evidence')
            live=sync_live_listing(lid)
            if live['sku']!=sku: raise ValueError('Live SKU mismatch')
            out,n=sync_trading('GetUser',{})
            if not live['seller'] or out.findtext('e:User/e:UserID',namespaces=n)!=live['seller']: raise ValueError('Listing ownership not verified')
            offer=sync_offer(lid,sku)
            if not offer: raise ValueError('Traditional eBay listing: update manually in Seller Hub')
            item=seller_operations.api('GET','/inventory/v1/inventory_item/'+seller_operations.ident(sku))
            if item.get('inventoryItemGroupKeys'): raise ValueError('Grouped inventory requires manual review')
            target=0 if sp['inStock'] is False else min(3,q) if q is not None else None
            if target==0:
                prefs,n=sync_trading('GetUserPreferences',{'ShowOutOfStockControlPreference':'true'})
                if prefs.findtext('e:OutOfStockControlPreference',namespaces=n)!='true': raise ValueError('Enable eBay out-of-stock control before setting quantity to zero')
            if target is not None:
                available=(item.get('availability') or {}).get('shipToLocationAvailability',{}).get('quantity')
                if type(available) is not int or available<target: raise ValueError('eBay inventory quantity insufficient; review Seller Hub')
            if sync_live_listing(lid)!=live: raise ValueError('Listing changed during review')
            update={'offerId':offer['offerId'],'price':{'currency':'GBP','value':str(price)}}
            if target is not None: update['availableQuantity']=target
            entry={'state':'temu_pending','sku':sku,'seller':live['seller'],'price':str(price),'target':target}
            sync_save(lid,entry)
            try:
                result=seller_operations.api('POST','/inventory/v1/bulk_update_price_quantity',{'requests':[{'sku':sku,'offers':[update]}]})
                replies=result.get('responses',[])
                if len(replies)!=1 or int(replies[0].get('statusCode',0)) not in (200,204) or replies[0].get('errors'): raise ValueError('Update not confirmed')
                after=seller_operations.api('GET','/inventory/v1/offer/'+seller_operations.ident(offer['offerId']))
                actual=(after.get('pricingSummary') or {}).get('price') or {}
                if after.get('sku')!=sku or str((after.get('listing') or {}).get('listingId'))!=lid or actual.get('currency')!='GBP' or Decimal(str(actual.get('value')))!=price: raise ValueError('Price readback mismatch')
                current=sync_live_listing(lid)
                if current['sku']!=sku or current['seller']!=live['seller'] or (target is not None and current['quantity']!=target): raise ValueError('Stock readback mismatch')
                with closing(db_connect()) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                    rows=json.loads(row[0])
                    for x in rows:
                        if x.get('id')==lid: x.update(price=str(price),quantity=current['quantity'])
                    db.execute('UPDATE ebay_listing_snapshot SET payload=? WHERE id=1',(json.dumps(rows),))
                    entry['state']='temu_verified'
                    db.execute('INSERT OR REPLACE INTO stock_sync_journal VALUES (?,?)',(lid,json.dumps(entry)))
                return json.dumps({'verified':True,'price':str(price),'quantity':current['quantity']})
            except Exception:
                entry['state']='temu_uncertain'; sync_save(lid,entry)
                raise ValueError('Update outcome uncertain; check Seller Hub before any retry') from None
    except Exception as exc:
        response.status=400; return json.dumps({'error':str(exc)})
    finally:
        stock_sync_lock.release()

def end_dns_failure(exc):
    import socket
    reason=exc.reason if isinstance(exc,urllib.error.URLError) else exc
    return isinstance(reason,socket.gaierror)

def end_read(operation,*args):
    # Read checks only; never retry a mutation through this helper.
    for attempt in range(3):
        try:
            return operation(*args)
        except Exception as exc:
            if not end_dns_failure(exc) or attempt==2: raise
            time.sleep(attempt+1)

def verify_ended_item(lid,live,offer):
    out,n=end_read(sync_trading,'GetItem',{'ItemID':lid})
    item=out.find('e:Item',n)
    if item is None or item.findtext('e:ItemID',namespaces=n)!=lid or (item.findtext('e:SKU',namespaces=n) or '')!=live['sku'] or item.findtext('e:Seller/e:UserID',namespaces=n)!=live['seller']:
        raise ValueError('Ended listing identity or ownership not verified')
    if item.findtext('e:SellingStatus/e:ListingStatus',namespaces=n) not in ('Ended','Completed'):
        raise ValueError('Ended status not yet verified')
    if offer:
        after=end_read(seller_operations.api,'GET','/inventory/v1/offer/'+seller_operations.ident(offer['offerId']))
        if after.get('status')!='UNPUBLISHED': raise ValueError('Withdrawal not verified')

@route('/existing-listings/end_selected',method='POST')
def end_selected_listing():
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    if not stock_sync_lock.acquire(blocking=False):
        response.status=409; return json.dumps({'error':'Stock synchronisation is running; stop it first'})
    submitted=False; verified=False
    try:
        p=request.json or {}; lid=str(p.get('id',''))
        if p.get('confirmed') is not True or not re.fullmatch(r'[0-9]{9,15}',lid):
            raise ValueError('Explicit confirmation and a valid listing ID required')
        if p.get('reason') not in ('NotAvailable','LostOrBroken','Incorrect','OtherListingError'):
            raise ValueError('Select the actual reason for ending the listing')
        with listing_lock:
            with closing(db_connect()) as db, db:
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
            matches=[x for x in json.loads(row[0]) if x.get('id')==lid] if row else []
            if len(matches)!=1: raise ValueError('Listing must be imported first')
            if p.get('out_of_stock_only') is True:
                if p.get('reason')!='NotAvailable' or p.get('draft_only') is True or matches[0].get('variations') or str(matches[0].get('sku') or '').lower()=='stock':
                    raise ValueError('Only supplier-linked, single-SKU listings qualify for out-of-stock ending')
                postal=str(p.get('postal','')).strip()
                if not re.fullmatch(r'[A-Za-z0-9 ]{3,10}',postal): raise ValueError('Set a UK delivery postcode before ending out-of-stock listings')
                with closing(db_connect()) as db:
                    local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
                    journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(lid,)).fetchone()
                data=json.loads(local[0]) if local else {}
                if journal and json.loads(journal[0]).get('state') in ('pending','uncertain'): raise ValueError('Prior stock write unverified; review Seller Hub')
                asin=sync_asin(data.get('asin') if 'asin' in data else matches[0].get('sku'))
                previous=data.get('supplier') or {}
                if not asin or previous.get('asin')!=asin or previous.get('inStock') is not False or previous.get('error') or (previous.get('quantity') is not None and previous['quantity']!=0):
                    raise ValueError('No confirmed out-of-stock supplier observation')
                fresh=sync_supplier(asin,postal)
                with closing(db_connect()) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
                    data=json.loads(local[0]) if local else {}
                    if sync_asin(data.get('asin') if 'asin' in data else matches[0].get('sku'))!=asin: raise ValueError('Supplier link changed during check')
                    data['supplier']=fresh
                    db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(lid,json.dumps(data)))
                if fresh.get('inStock') is not False or fresh.get('error') or (fresh.get('quantity') is not None and fresh['quantity']!=0):
                    raise ValueError('Fresh supplier check did not confirm out of stock; listing left active')
            live=end_read(sync_live_listing,lid)
            if live['sku']!=str(matches[0].get('sku') or ''): raise ValueError('Live SKU changed; refresh first')
            out,n=end_read(sync_trading,'GetUser',{})
            if not live['seller'] or out.findtext('e:User/e:UserID',namespaces=n)!=live['seller']:
                raise ValueError('Listing ownership not verified')
            offer=end_read(sync_offer,lid,live['sku'])
            if p.get('draft_only') is True and not offer:
                raise ValueError('This traditional listing cannot be converted to an Inventory draft. Use End listing and relist from Seller Hub instead. No changes made.')
            if not offer and live['tracking']!='ItemID': raise ValueError('SKU-tracked legacy listing requires manual review')
            if offer:
                item=end_read(seller_operations.api,'GET','/inventory/v1/inventory_item/'+seller_operations.ident(live['sku']))
                if item.get('inventoryItemGroupKeys'): raise ValueError('Grouped inventory listing requires manual review')
            if end_read(sync_live_listing,lid)!=live: raise ValueError('Live listing changed; refresh first')
            submitted=True
            # Submit once. A transport error is not evidence the listing is still active.
            try:
                if offer:
                    path='/inventory/v1/offer/'+seller_operations.ident(offer['offerId'])
                    seller_operations.api('POST',path+'/withdraw')
                else:
                    sync_trading('EndFixedPriceItem',{'ItemID':lid,'EndingReason':p['reason']})
            except Exception as exc:
                if end_dns_failure(exc):
                    submitted=False
                    raise
                try:
                    verify_ended_item(lid,live,offer)
                    verified=True
                except Exception:
                    raise ValueError('End request outcome not verified. Check Seller Hub and refresh before retrying.') from None
            if not verified:
                verify_ended_item(lid,live,offer)
                verified=True
            with closing(db_connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                rows=[x for x in json.loads(row[0]) if x.get('id')!=lid]
                archive=dict(matches[0],ended_at=datetime.now(timezone.utc).isoformat(),ending_reason=p['reason'],offerId=offer['offerId'] if offer else None,draftRetained=bool(offer),seller=live['seller'])
                db.execute('INSERT OR REPLACE INTO ended_listing_archive VALUES (?,?)',(lid,json.dumps(archive)))
                db.execute('UPDATE ebay_listing_snapshot SET payload=? WHERE id=1',(json.dumps(rows),))
                db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(datetime.now(timezone.utc).isoformat(),'Verified ended listing '+lid))
            return json.dumps({'verified':True,'id':lid,'draftRetained':bool(offer),'offerId':offer['offerId'] if offer else None})
    except Exception as exc:
        if verified:
            response.status=500
            return json.dumps({'error':'eBay ending verified, but saving the local archive failed. Refresh Seller Hub; do not repeat the end request.','stage':'verified'})
        if not submitted and end_dns_failure(exc):
            response.status=503
            return json.dumps({'error':'DNS lookup failed. No end request submitted. Check your internet connection and DNS for api.ebay.com, then retry.','stage':'not_submitted'})
        response.status=400
        return json.dumps({'error':str(exc),'stage':'unverified' if submitted else 'not_submitted'})
    finally:
        stock_sync_lock.release()


def ended_republish_plan(lid,postal):
    """Read-only preparation under listing/stock locks; never infer availability."""
    from decimal import Decimal
    with closing(db_connect()) as db:
        row=db.execute('SELECT payload FROM ended_listing_archive WHERE id=?',(lid,)).fetchone()
        local=db.execute('SELECT payload FROM listing_local WHERE id=?',(lid,)).fetchone()
        journal=db.execute('SELECT payload FROM stock_sync_journal WHERE id=?',(lid,)).fetchone()
    if not row: raise ValueError('Ended listing not found')
    archive=json.loads(row[0]); data=json.loads(local[0]) if local else {}
    if archive.get('republish_state'): raise ValueError('Republish already attempted; check Seller Hub before any further action')
    if journal and json.loads(journal[0]).get('state') in ('pending','uncertain','temu_pending','temu_uncertain'):
        raise ValueError('Prior listing change is unverified; reconcile in Seller Hub')
    sku=str(archive.get('sku') or '')
    asin=sync_asin(data.get('asin') if 'asin' in data else sku)
    if not asin or not sku or sku.upper().startswith('TEMU-') or archive.get('variations'):
        raise ValueError('Only single-SKU Amazon-linked ended listings are supported; review other listings in Seller Hub')
    if feed_job(sku): raise ValueError('Existing Seller Hub draft submission; reconcile before republishing')
    # Check the live ended item and seller, not just the local archive.
    out,n=end_read(sync_trading,'GetItem',{'ItemID':lid,'DetailLevel':'ReturnAll'})
    item=out.find('e:Item',n)
    if item is None: raise ValueError('Original ended item not returned')
    def val(path): return item.findtext('/'.join('e:'+s for s in path.split('/')),namespaces=n)
    seller=val('Seller/UserID')
    account,ns=end_read(sync_trading,'GetUser',{})
    if not seller or seller!=archive.get('seller') or seller!=account.findtext('e:User/e:UserID',namespaces=ns):
        raise ValueError('Original listing ownership not verified')
    if val('ItemID')!=lid or val('SKU')!=sku or val('Site')!='UK' or val('ListingType')!='FixedPriceItem' or val('SellingStatus/ListingStatus') not in ('Ended','Completed') or item.find('e:Variations',n) is not None:
        raise ValueError('Original listing is not an eligible ended UK fixed-price item')
    if val('ListingDetails/RelistedItemID'): raise ValueError('Original listing already has a relisted item; check Seller Hub')
    # Check complete active inventory, including listings created outside this app.
    rows,pages=end_read(trading_active_page,1)
    if pages<0 or pages>500: raise ValueError('Active inventory page count invalid')
    for page in range(2,pages+1):
        more,total=end_read(trading_active_page,page)
        if total!=pages: raise ValueError('Active inventory changed during review')
        rows.extend(more)
    if any(not x.get('id') for x in rows) or len({x['id'] for x in rows})!=len(rows):
        raise ValueError('Active inventory cannot be verified')
    if any(x.get('sku')==sku or x.get('id')==lid for x in rows):
        raise ValueError('An active listing already exists for this SKU')
    offer_id=archive.get('offerId')
    try:
        result=end_read(seller_operations.api,'GET','/inventory/v1/offer',None,{'sku':sku,'limit':50,'offset':0})
    except urllib.error.HTTPError as exc:
        if exc.code!=404: raise
        result={'offers':[],'total':0}
    offers=result.get('offers')
    if not isinstance(offers,list) or result.get('next') or int(result.get('total',len(offers)))!=len(offers):
        raise ValueError('Inventory offers are incomplete; cannot establish uniqueness')
    if offer_id:
        if len(offers)!=1 or offers[0].get('offerId')!=offer_id: raise ValueError('Archived offer not uniquely matched')
        offer=end_read(seller_operations.api,'GET','/inventory/v1/offer/'+seller_operations.ident(offer_id))
        if offer.get('offerId')!=offer_id or offer.get('sku')!=sku or offer.get('marketplaceId')!='EBAY_GB' or offer.get('format')!='FIXED_PRICE' or offer.get('status')!='UNPUBLISHED':
            raise ValueError('Archived Inventory offer is no longer an eligible unpublished offer')
        inv=end_read(seller_operations.api,'GET','/inventory/v1/inventory_item/'+seller_operations.ident(sku))
        if inv.get('inventoryItemGroupKeys'): raise ValueError('Grouped inventory requires manual review')
        available=(inv.get('availability') or {}).get('shipToLocationAvailability',{}).get('quantity')
        qty=offer.get('availableQuantity')
        if type(qty) is not int or type(available) is not int or not 0<qty<=available:
            raise ValueError('Set a positive verified quantity on the unpublished offer first')
        price=(offer.get('pricingSummary') or {}).get('price') or {}
        if price.get('currency')!='GBP': raise ValueError('Unpublished offer GBP price unavailable')
        price=Decimal(str(price.get('value')))
    else:
        if offers or val('InventoryTrackingMethod') not in (None,'ItemID'):
            raise ValueError('Inventory model or legacy tracking is ambiguous; review in Seller Hub')
        ended=datetime.fromisoformat(archive['ended_at'].replace('Z','+00:00'))
        if not 0<=(datetime.now(timezone.utc)-ended).total_seconds()<90*86400:
            raise ValueError('Traditional listing must be relisted within 90 days; use Seller Hub')
        price_node=item.find('e:SellingStatus/e:CurrentPrice',n)
        if price_node is None or price_node.get('currencyID')!='GBP': raise ValueError('Original GBP price unavailable')
        price=Decimal(price_node.text)
        # Explicitly restore a conservative quantity, never an unknown sold-out count.
        qty=1
    if not price.is_finite() or not Decimal('5')<=price<=Decimal('100000'):
        raise ValueError('Selling price must be at least £5; review price in Seller Hub')
    first=sync_supplier(asin,postal); second=sync_supplier(asin,postal)
    if amazon_sale_eligible(first) is not True or amazon_sale_eligible(second) is not True:
        raise ValueError('Amazon availability or stock of at least six units cannot be verified; no republish')
    if any(type(s.get('quantity')) is not int or s['quantity']<qty for s in (first,second)):
        raise ValueError('Supplier quantity insufficient for reviewed listing quantity')
    cost=Decimal(str(first.get('price')))
    if not cost.is_finite() or cost<=0 or cost!=Decimal(str(second.get('price'))) or price-cost<Decimal('5'):
        raise ValueError('Verified Amazon price unavailable, changed or gross margin below £5; review selling price first')
    plan={'id':lid,'sku':sku,'asin':asin,'seller':seller,'offerId':offer_id,'price':format(price,'.2f'),'quantity':qty,'supplier_price':format(cost,'.2f')}
    return plan,archive,data,second

@route('/existing-listings/republish',method='POST')
def republish_ended_listing():
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403;return json.dumps({'error':'Local dashboard origin required'})
    if not stock_sync_lock.acquire(blocking=False):
        response.status=409;return json.dumps({'error':'Stock synchronisation is running; retry after current check','stage':'not_submitted'})
    submitted=False; verified=False
    try:
        p=request.json or {}; lid=str(p.get('id','')); postal=str(p.get('postal','')).strip()
        if not re.fullmatch(r'[0-9]{9,15}',lid) or not re.fullmatch(r'[A-Za-z0-9 ]{5,10}',postal):
            raise ValueError('Valid listing ID and UK delivery postcode required')
        with listing_lock, feed_lock:
            plan,archive,data,supplier=ended_republish_plan(lid,postal)
            if p.get('preview') is True:
                return json.dumps({'preview':{k:v for k,v in plan.items() if k!='seller'}})
            if p.get('confirmed') is not True or p.get('expected')!={k:v for k,v in plan.items() if k!='seller'}:
                raise ValueError('Review the current price, quantity and supplier cost and explicitly confirm; no publication sent')
            # Persist intent before the only publication call. A crash or timeout
            # cannot make another click re-submit the original ended listing.
            archive['republish_state']='pending'; archive['republish_review']=plan
            with closing(db_connect()) as db, db:
                db.execute('UPDATE ended_listing_archive SET payload=? WHERE id=?',(json.dumps(archive),lid))
            submitted=True
            if plan['offerId']:
                result=seller_operations.api('POST','/inventory/v1/offer/'+seller_operations.ident(plan['offerId'])+'/publish')
                new_id=str(result.get('listingId') or '')
            else:
                out,n=sync_trading('RelistFixedPriceItem',{'Item':{'ItemID':lid,'Quantity':plan['quantity'],'StartPrice':plan['price']}})
                new_id=out.findtext('e:ItemID',namespaces=n) or ''
            if not re.fullmatch(r'[0-9]{9,15}',new_id) or new_id==lid:
                raise ValueError('New listing ID not confirmed')
            live=sync_live_listing(new_id)
            if live['sku']!=plan['sku'] or live['seller']!=plan['seller'] or live['quantity']!=plan['quantity']:
                raise ValueError('New listing identity or quantity readback mismatch')
            current,offer,_=listing_edit_state(new_id,plan['sku'])
            if current['price']!=plan['price'] or bool(offer)!=bool(plan['offerId']) or (offer and offer.get('offerId')!=plan['offerId']):
                raise ValueError('New listing price or offer identity readback mismatch')
            verified=True
            now=datetime.now(timezone.utc).isoformat()
            archive.update(republish_state='verified',republished_id=new_id,republished_at=now)
            new_row={k:v for k,v in archive.items() if k not in ('ended_at','ending_reason','offerId','draftRetained','seller','republish_state','republish_review','republished_id','republished_at')}
            new_row.update(id=new_id,quantity=plan['quantity'],price=plan['price'],currency='GBP',status='Active',published_at=now,url='https://www.ebay.co.uk/itm/'+new_id,sold='0')
            with closing(db_connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row=db.execute('SELECT payload FROM ebay_listing_snapshot WHERE id=1').fetchone()
                rows=json.loads(row[0]) if row else []
                if any(x.get('id')==new_id or x.get('sku')==plan['sku'] for x in rows):
                    raise ValueError('Local snapshot conflict; refresh Seller Hub')
                rows.append(new_row)
                db.execute('INSERT OR REPLACE INTO ebay_listing_snapshot VALUES (1,?,?)',(json.dumps(rows),now))
                new_data={k:v for k,v in data.items() if k in ('asin','amazon_markup','fees')}
                new_data.update(asin=plan['asin'],supplier=supplier)
                db.execute('INSERT OR REPLACE INTO listing_local VALUES (?,?)',(new_id,json.dumps(new_data)))
                db.execute('UPDATE ended_listing_archive SET payload=? WHERE id=?',(json.dumps(archive),lid))
                db.execute('INSERT INTO activity(created,message) VALUES (?,?)',(now,'Verified republished listing '+lid+' to '+new_id))
            return json.dumps({'verified':True,'listingId':new_id,'price':plan['price'],'quantity':plan['quantity']})
    except Exception as exc:
        response.status=400 if not submitted else 500
        if verified:
            return json.dumps({'error':'Republish verified on eBay, but local save failed. Refresh Seller Hub; do not repeat.','stage':'verified'})
        if submitted:
            # The saved pending record intentionally blocks all retries.
            return json.dumps({'error':'Republish outcome uncertain. Check Seller Hub before retrying.','stage':'unverified'})
        return json.dumps({'error':str(exc) if isinstance(exc,ValueError) else 'Republish preparation failed: '+type(exc).__name__,'stage':'not_submitted'})
    finally:
        stock_sync_lock.release()

background_controller=None

def background_listing_ids():
    snapshot=refresh_active_inventory()
    with closing(db_connect()) as db:
        local={k:json.loads(v) for k,v in db.execute('SELECT id,payload FROM listing_local')}
    return [str(x['id']) for x in snapshot['rows'] if not x.get('variations')
            and str(x.get('sku') or '').lower()!='stock'
            and not str(x.get('sku') or '').upper().startswith('TEMU-')
            and sync_asin(local.get(str(x['id']),{}).get('asin',x.get('sku')))]

@route('/background/<action>',method='POST')
def background_api(action):
    response.content_type='application/json'
    response.set_header('Cache-Control','no-store')
    if request.headers.get('Origin') not in ('http://localhost:8001','http://127.0.0.1:8001'):
        response.status=403; return json.dumps({'error':'Local dashboard origin required'})
    if background_controller is None:
        if action=='status': return json.dumps({'available':False,'enabled':False})
        response.status=503; return json.dumps({'error':'Background service unavailable'})
    try:
        if action=='status': result=background_controller.status()
        elif action=='start': result=background_controller.configure(request.json or {})
        elif action=='stop': result=background_controller.stop_monitoring()
        elif action=='reconcile':
            p=request.json or {}
            if p.get('confirmed') is not True: raise ValueError('Confirm manual reconciliation first')
            result=background_controller.reconcile(p.get('id'))
        else: raise ValueError('Unknown background action')
        return json.dumps(result)
    except Exception as exc:
        response.status=400; return json.dumps({'error':str(exc) if isinstance(exc,ValueError) else 'Background service operation failed'})

if __name__=='__main__':
    if not database_readiness(DB):
        event('startup_database_check','failed')
        raise SystemExit(1)
    server=wsgi.Server(('127.0.0.1',8001),default_app(),numthreads=8)
    timer=None
    prepared=False
    try:
        server.prepare()
        prepared=True
        event('manager_listening')
        from manager_background import BackgroundOperations
        background_controller=BackgroundOperations(db_connect,DATA_DIR,background_listing_ids,lambda p:run_stock_sync(p,source='background'),backup_db,lambda:database_readiness(DB))
        background_controller.start()
        timer=threading.Timer(2,lambda:webbrowser.open('http://127.0.0.1:8001/manager'))
        timer.daemon=True
        timer.start()
        server.serve()
    except KeyboardInterrupt:
        event('shutdown_requested')
    except Exception:
        event('manager_server','failed')
        raise SystemExit(1) from None
    finally:
        if timer is not None: timer.cancel()
        if background_controller is not None: background_controller.shutdown()
        if prepared: server.stop()
        event('manager_stopped')
