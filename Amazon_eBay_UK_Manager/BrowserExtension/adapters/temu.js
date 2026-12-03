// Original V3 product capture, guarded by the selected page identity.
(() => {
    if(location.protocol!=='https:'||!/(^|\.)temu\.com$/i.test(location.hostname))throw Error('Open a Temu product page.');
    const ids=new URLSearchParams(location.search).getAll('goods_id'),slug=location.pathname.match(/-g-(\d+)\.html$/i)?.[1];
    if(ids.length>1||(slug&&ids.length&&slug!==ids[0]))throw Error('Ambiguous product ID.');
    const id=slug||ids[0];
    if(!/^\d{1,20}$/.test(id||'')||String(window.rawData?.store?.goods?.goodsId||'')!==id)throw Error('Open the exact Temu product and refresh.');
    return (() => {
    const store = window.rawData?.store;
    const g = store?.goods;
    if (!g?.goodsId) {
        throw Error('Product data not found. Open a Temu product page and refresh.');
    }

    const url = 'https://www.temu.com/goods.html?goods_id=' + String(g.goodsId);
    const pageId = new URLSearchParams(location.search).get('goods_id')
        || location.pathname.match(/-g-(\d+)/)?.[1];
    if (pageId && pageId !== String(g.goodsId)) {
        throw Error('Product data does not match the current page. Refresh and retry.');
    }

    const arr = v => Array.isArray(v) ? v : [];
    const unique = a => [...new Set(a.filter(Boolean))];
    const isUrl = v => typeof v === 'string' && /^https?:\/\//i.test(v);
    const currency = store.localInfo?.currency || null;
    // The /100 conversion is verified for GBP in the supplied exports.
    const money = n => currency === 'GBP' && typeof n === 'number' ? n / 100 : null;
    const available = v => v === 1 || v === true ? true
        : v === 0 || v === false ? false : null;
    const pairs = (a, key, value) => Object.fromEntries(arr(a)
        .filter(x => x && x[key] != null)
        .map(x => [x[key], value(x)]));
    const gallery = arr(g.gallery);
    const galleryImages = unique(gallery.filter(x => x.type === 1)
        .map(x => x.url).filter(isUrl));
    const descriptionItems = arr(store.productDetail?.floorList)
        .flatMap(f => arr(f.items));
    const descriptionImages = unique(descriptionItems.map(x => x.url).filter(isUrl));
    const videos = unique([g.video?.videoUrl,
        ...gallery.flatMap(x => [x.videoUrl, x.video?.videoUrl])].filter(isUrl));
    // Shipping uses the exact paths present in the supplied Temu source.
    const richText = block => arr(block?.textRich)
        .filter(x => x.type === 0 && typeof x.value === 'string')
        .map(x => x.value).join('').trim();
    const joinText = list => arr(list).map(x => x?.text)
        .filter(x => typeof x === 'string' && x.trim()).join(' ').trim() || null;
    const parseCost = text => {
        if (!text) return {free: null, amount: null};
        if (/^free$/i.test(text)) return {free: true, amount: 0};
        if (currency === 'GBP') {
            const match = text.match(/^£\s*(\d+(?:,\d{3})*(?:\.\d{1,2})?)$/);
            if (match) {
                const amount = Number(match[1].replace(/,/g, ''));
                return {free: amount === 0, amount};
            }
        }
        return {free: null, amount: null};
    };
    const parseDelivery = d => {
        if (!d || typeof d !== 'object') return null;
        const summaries = arr(d.descList).flatMap(x => arr(x.descInfoList));
        const methods = arr(d.shippingDetail).map(m => {
            const costText = joinText(arr(m.table?.costsValue)
                .flatMap(x => arr(x.ladderContent).length ? x.ladderContent : [x]));
            const cost = parseCost(costText);
            const period = joinText(m.table?.deliveryTimeValue);
            const days = period?.match(/^(\d+)\s*(?:[-–—]\s*(\d+))?\s*(business|working|calendar)?\s*days?$/i);
            const summary = summaries.filter(x => x.deliveryType === m.deliveryType)
                .flatMap(x => arr(x.textRichList).flatMap(group => arr(group)))
                .map(x => richText(x.richTextBlock) || x.text)
                .filter(Boolean).join(' ') || null;
            const dispatch = summary?.match(/\bShips? earliest in[^.]+(?:\.|$)/i)?.[0]?.trim() || null;
            return {
                method: m.name ?? null,
                delivery_type: m.deliveryType ?? null,
                shipping_cost_text: costText,
                shipping_cost: cost.amount,
                free_shipping: cost.free,
                delivery_period: period,
                delivery_min_days: days ? Number(days[1]) : null,
                delivery_max_days: days ? Number(days[2] || days[1]) : null,
                delivery_day_unit: days ? (days[3]?.toLowerCase() || null) : null,
                fastest_delivery: m.content ?? null,
                fastest_delivery_days: Number(m.content?.match(/\b(\d+)\s+(?:business |working |calendar )?days?\b/i)?.[1]) || null,
                dispatch_period: dispatch,
                shipping_conditions: arr(m.extInfoRich).map(richText).filter(Boolean).join(' ') || null,
                delivery_summary: summary,
                delivery_distribution: arr(m.timeDistributed).map(x => ({
                    period: x.name ?? null, percentage_text: x.percentageStr ?? null
                }))
            };
        });
        return {
            sku_id: d.skuId == null ? null : String(d.skuId),
            title: d.title ?? null,
            fastest_delivery_days: d.dayNum ?? null,
            methods
        };
    };
    const shipping = parseDelivery(store.delivery);
    const standard = shipping?.methods.find(m => m.delivery_type === 1 || /^standard$/i.test(m.method || ''));
    const express = shipping?.methods.find(m => m.delivery_type === 2 || /^express$/i.test(m.method || ''));
    const collect = shipping?.methods.find(m => m.delivery_type === 4 || /^click & collect$/i.test(m.method || ''));
    const guarantee = store.moduleMap?.deliveryGuaranteeModule?.data?.deliveryGuarantee;
    const guaranteeText = arr(guarantee?.subTitleList).filter(x => x.shippingMethodText)
        .map(x => x.shippingMethodText).join(' ') || null;
    const skuShipping = id => {
        const direct = parseDelivery(store.skuInfoMap?.[id]?.delivery);
        if (direct && (!direct.sku_id || direct.sku_id === id)) return direct;
        // A page-level estimate is usable for a SKU only if explicitly linked.
        return shipping?.sku_id === id ? shipping : null;
    };
    // Minimum item quantity and basket policy, verified in both saved sources.
    const minimumQuantityText = store.message?.minQuantityToast ?? null;
    const minimumQuantityMatch = typeof minimumQuantityText === 'string'
        ? minimumQuantityText.match(/\bminimum quantity for this item is\s+(\d+)\b/i) : null;
    const minimumQuantity = minimumQuantityMatch ? Number(minimumQuantityMatch[1]) : null;
    const orderThreshold = store.moduleMap?.orderThresholdTips?.data?.tipRich?.action?.content;
    const minimumOrderPolicy = typeof orderThreshold?.content === 'string' ? orderThreshold.content : null;
    const policyAmount = (pattern) => {
        if (currency !== 'GBP' || !minimumOrderPolicy) return null;
        const match = minimumOrderPolicy.match(pattern);
        return match ? Number(match[1].replace(/,/g, '')) : null;
    };
    const firstOrderMinimum = policyAmount(/£\s*(\d+(?:,\d{3})*(?:\.\d{1,2})?)\s+for\s+(?:the\s+)?first order\b/i);
    const subsequentOrderMinimum = policyAmount(/£\s*(\d+(?:,\d{3})*(?:\.\d{1,2})?)\s+for\s+(?:the\s+)?subsequent orders?\b/i);
    const sellerExemption = minimumOrderPolicy?.match(/(?:excluding products shipped from sellers[^)]*)/i)?.[0] || null;

    const variations = arr(store.sku)
        .filter(s => String(s.goodsId) === String(g.goodsId))
        .map(s => ({
            sku_id: String(s.skuId),
            price: money(s.salePrice),
            original_price: money(s.normalPrice),
            price_raw: s.salePrice ?? null,
            original_price_raw: s.normalPrice ?? null,
            stock_quantity: s.stockQuantity ?? null,
            available: available(s.isOnsale),
            purchase_limit: s.limitQuantity ?? null,
            image: s.thumbUrl || null,
            specifications: pairs(s.specs, 'specKey', x => x.specValue),
            shipping: skuShipping(String(s.skuId))
        }));

    const product = {
        platform: 'Temu',
        product_id: String(g.goodsId),
        title: g.goodsName || document.querySelector('#rightContent h1')?.textContent.trim() || null,
        product_url: url,
        currency,
        minimum_price: money(g.minOnSalePrice),
        maximum_price: money(g.maxOnSalePrice),
        minimum_price_raw: g.minOnSalePrice ?? null,
        maximum_price_raw: g.maxOnSalePrice ?? null,
        available: available(g.isOnsale),
        seller: store.mall?.mallData?.mallName ?? null,
        category_id: g.catId ?? null,
        units_sold: g.saleInfo?.goodsSoldTip ?? null,
        rating: store.reviewStore?.showScore ?? null,
        review_count: store.reviewStore?.reviewNum ?? null,
        main_image: g.hdThumbUrl || galleryImages[0] || null,
        gallery_images: galleryImages,
        description_images: descriptionImages,
        description_text: descriptionItems.map(x => x.text).filter(x => typeof x === 'string').join('\n') || null,
        product_video_urls: videos,
        item_specifics: pairs(g.goodsProperty, 'key', x => arr(x.values).join(', ')),
        minimum_order_quantity: minimumQuantity,
        minimum_order_quantity_text: minimumQuantityText,
        selected_quantity: Number.isInteger(store.qty) ? store.qty : null,
        minimum_order_value_first_order: firstOrderMinimum,
        minimum_order_value_subsequent_orders: subsequentOrderMinimum,
        minimum_order_value_currency: currency,
        minimum_order_policy: minimumOrderPolicy,
        minimum_order_seller_exemption: sellerExemption,
        minimum_order_value_applicable_to_current_checkout: null,
        shipping_title: shipping?.title ?? null,
        shipping_reference_sku: shipping?.sku_id ?? null,
        free_shipping: standard?.free_shipping ?? null,
        shipping_cost: standard?.shipping_cost ?? null,
        shipping_cost_text: standard?.shipping_cost_text ?? null,
        estimated_delivery: standard?.delivery_period ?? null,
        delivery_min_days: standard?.delivery_min_days ?? null,
        delivery_max_days: standard?.delivery_max_days ?? null,
        delivery_day_unit: standard?.delivery_day_unit ?? null,
        fastest_delivery_days: shipping?.fastest_delivery_days ?? null,
        dispatch_period: standard?.dispatch_period ?? null,
        shipping_conditions: standard?.shipping_conditions ?? null,
        express_shipping_cost: express?.shipping_cost ?? null,
        express_delivery_period: express?.delivery_period ?? null,
        click_collect_free: collect?.free_shipping ?? null,
        click_collect_delivery_period: collect?.delivery_period ?? null,
        is_local_goods: available(g.isLocalGoods),
        delivery_guarantee: guaranteeText,
        shipping_methods: shipping?.methods ?? [],
        total_gallery_images: galleryImages.length,
        total_description_images: descriptionImages.length,
        total_variations: variations.length,
        variations,
        extracted_at: new Date().toISOString()
    };

    return product;
})();
})();
