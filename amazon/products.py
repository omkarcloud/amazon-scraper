"""/amazon/products/* — product page details, offers (aodAjaxMain), the
variation matrix, top reviews + AI summary, bulk lookups and the
scrape-by-url dispatcher.

Reviews: Amazon renders the product page's top reviews inline only for
sessions in its "C" treatment (about half of new sessions, sticky per
session); the others ("T1") get an empty reviews medley, and every review
ajax route is login-gated. `_product_page` therefore drops the session and
re-fetches until a page carries reviews (bounded by REVIEW_ATTEMPTS_*),
and stops doing so on a marketplace that has served nothing but T1 pages
lately (`reviews_hidden`): amazon.com put every signed-out session in T1
(11 Dec 2026: 0 of 12 fresh sessions, a real Chrome on a US home exit
too, desktop and phone, while GB, DE, IN and JP still served C), so each
US details call loaded its page twice and each reviews call five times
for nothing.
"""
import threading
import time

from amazon import fetch, parsers as P, refs, sites
from amazon.shared import context, fan_out, paged_result

REVIEW_ATTEMPTS_DETAILS = 2      # fetches spent looking for inline reviews on /products/details
REVIEW_ATTEMPTS_REVIEWS = 5      # … on /products/reviews (reviews are the whole point there)
# T1 sessions in a row on one marketplace after which its calls stop re-fetching for reviews. With about half
# of fresh sessions in C, 8 in a row by chance is under 1 in 100; one page with reviews starts the count again
# (the session pool retires every session within AMAZON_SESSION_MAX_AGE, so fresh sessions keep sampling).
REVIEWS_HIDDEN_STREAK = 8
OFFERS_PER_PAGE = 10
BULK_MAX = 10
CONDITIONS = {"all": None, "new": "new", "used": "usedAcceptable", "used_like_new": "usedLikeNew",
              "used_very_good": "usedVeryGood", "used_good": "usedGood", "used_acceptable": "usedAcceptable",
              "collectible": "collectible"}
# How the heading of a new offer starts in the offers list, lowercased, per storefront language: "New", "Neu" (de),
# "Neuf" (fr), "Nuevo" (es), "Nuovo" (it), "Novo" (pt), "Nieuw" (nl), "Ny" (sv), "Nowy" (pl), "Yeni" (tr), "新品" (ja),
# "全新" (zh), "جديد" (ar). A used offer starts with its own word in each ("Gebraucht - Wie neu", "D'occasion - Comme neuf").
NEW_CONDITIONS = ("new", "neu", "nuevo", "nuovo", "novo", "nieuw", "ny", "nowy", "nowe", "yeni", "新品", "全新", "جديد")


_t1_streak = {}                 # marketplace -> sessions in a row that rendered a T1 page (no inline reviews)
_t1_lock = threading.Lock()


def _note_reviews(country, html, is_last=False):
    """Count this page's session toward its marketplace's T1 streak; True
    when it is a T1 page (no inline reviews: a fresh session may render
    them).

    `is_last`: the call's last look. Its T1 page is not counted, because its
    session is kept: a later call rides the same session again, counts it
    there and drops it. Counted on both, one session was two of the streak,
    8 pages in a row were 5 sessions (1 in 32 by chance, not 1 in 256), and
    a marketplace that renders reviews for half its sessions was taken for
    one that hides them until its sessions aged out."""
    has_reviews = 'data-hook="review"' in html
    is_t1 = not has_reviews and P.review_treatment(html) == "T1"
    with _t1_lock:
        if has_reviews:
            _t1_streak[country] = 0
        elif is_t1 and not is_last:
            _t1_streak[country] = _t1_streak.get(country, 0) + 1
    return is_t1


def reviews_hidden(country):
    """True while the marketplace's last REVIEWS_HIDDEN_STREAK sessions all
    rendered T1 pages: Amazon shows signed-out visitors no review text
    there, and a fresh session would only render the same page again."""
    return _t1_streak.get(country, 0) >= REVIEWS_HIDDEN_STREAK


def _product_page(asin, site, locale, postal_code=None, want_reviews=False, attempts=1):
    """The dp page HTML, re-fetched on a fresh session while it is a T1 page
    (when reviews are wanted). A page in any other state is final: a product
    without reviews renders the same on every session, and re-fetching it on
    the same session (as before) rendered the same page again."""
    html = None
    for attempt in range(max(attempts, 1)):
        html = fetch.page(site["country"], f"/dp/{asin}", {"th": "1", "psc": "1"}, referer=f"{site['base']}/s?k={asin}",
                          postal_code=postal_code, language=locale, label=f"product {asin}")
        is_last = attempt >= attempts - 1
        if not want_reviews or not _note_reviews(site["country"], html, is_last):
            break
        if is_last or reviews_hidden(site["country"]):
            break
        fetch.drop_session(site["country"], "page", locale)
    return html


def _looks_like_storefront(html):
    """A full storefront page (nav bar + a real body) as opposed to a
    challenge / interstitial / stub that slipped past the block checks."""
    return len(html or "") > 100_000 and ('id="navbar' in html or 'id="nav-logo' in html)


NO_TITLE_RETRIES = 2            # fresh sessions spent on a page that rendered without a product title


def _product_data(product, site, locale, postal_code=None, want_reviews=False, attempts=1):
    """(html, parsed) of a product page. A page without a title is rendered
    again on a fresh session, NO_TITLE_RETRIES times, whatever it looks
    like: a removed ASIN is Amazon's own HTTP 404 (fetch raises
    AmazonNotFound at once), so a 200 page with no title is first of all a
    check the fetch layer did not recognise. The checkpoint page was one
    (fetch.is_checkpoint): full size, nav bar and all, it passed for a
    storefront page and live products answered "no product page" on every
    call the marked session served (2026-12-10).

    Still no title after the retries: a stub / interstitial is raised as
    AmazonBlocked, and only a full storefront page is "no product page"."""
    html = _product_page(product, site, locale, postal_code, want_reviews=want_reviews, attempts=attempts)
    data = P.product_page(html, site)
    for _ in range(NO_TITLE_RETRIES):
        if data.get("title"):
            break
        fetch.dump_debug(f"no_title_{product}", html)
        fetch.drop_session(site["country"], "page", locale)
        html = _product_page(product, site, locale, postal_code, want_reviews=want_reviews, attempts=attempts)
        data = P.product_page(html, site)
    if not data.get("title"):
        if not _looks_like_storefront(html):
            raise fetch.AmazonBlocked(f"product {product}: Amazon answered a bot-check page instead of the product (retry)")
        raise fetch.AmazonNotFound(f"product {product}: no product page (unavailable or removed)")
    return html, data


def fill_from_offers(data, html, first_offers):
    """Price, availability and seller of a product whose page has no
    featured offer, read from its offers list.

    When no offer holds the buy box the page shows a "See All Buying
    Options" button in place of the price: no price, no availability line
    and no seller are on it, and details / bulk answered all three as null
    for a product on sale (amazon.com, 9 Dec 2026: AirPods Pro 3 B0FQFB8FMG
    answered `price: null` while its offers list held 6 offers from $233.01;
    JBL Go 4 B0CTNWBT1Z the day before). The best sellers list shows the
    same product as "6 offers from $233.01".

    `first_offers()` returns the first page of the offers list, in Amazon's
    own order (cheapest landed price first). The first new offer is taken,
    the first offer of any condition when none is new. `buybox` stays null:
    there is none, which is how a caller tells this price from a buy-box
    price. A product with a price, or without the button, is left as it is,
    and so is one whose offers list cannot be read."""
    if (data.get("price") or {}).get("amount") is not None:
        return data
    label = P.buying_options_label(html)
    if not label:
        return data
    try:
        rows = first_offers()
    except (fetch.AmazonUpstreamError, fetch.AmazonNotFound, fetch.AmazonBadRequest):
        return data
    rows = [o for o in rows or [] if (o.get("price") or {}).get("amount") is not None]
    offer = next((o for o in rows if (o.get("condition") or "").lower().startswith(NEW_CONDITIONS)), rows[0] if rows else None)
    if offer is None:
        return data
    price = offer["price"]
    amount, list_price = price["amount"], price.get("list_price")
    saved = round(list_price - amount, 2) if list_price and list_price > amount else None
    data["price"] = {"amount": amount, "currency": price.get("currency"), "list_price": list_price,
                     "savings_percent": price.get("savings_percent"), "savings_amount": saved, "unit_price": None}
    data["availability"] = {"text": label, "is_in_stock": True, "quantity_left": None}
    return data


def _first_offers(asin, country, language, postal_code):
    return lambda: offers(asin, country, language, postal_code=postal_code)["offers"]


def details(product, country=None, language=None, postal_code=None):
    site, locale = context(country, language)
    html, data = _product_data(product, site, locale, postal_code, want_reviews=True, attempts=REVIEW_ATTEMPTS_DETAILS)
    data["asin"] = data.get("asin") or product
    data["link"] = P.product_link(site, data["asin"])
    return fill_from_offers(data, html, _first_offers(data["asin"], country, language, postal_code))


def offers(product, country=None, language=None, page=1, condition="all", prime_only=None, postal_code=None):
    site, locale = context(country, language)
    params = {"asin": product, "pc": "dp", "experienceId": "aodAjaxMain"}
    filters = {}
    token = CONDITIONS.get(condition or "all")
    if token:
        filters[token] = True
    if prime_only:
        filters["primeEligible"] = True
    if filters:
        import json
        params["filters"] = json.dumps({"all": True, **filters}, separators=(",", ":"))
    if page > 1:
        params["pageno"] = str(page)
        params["isonlyrenderofferlist"] = "true"
    html = fetch.ajax(site["country"], "/gp/product/ajax/aodAjaxMain", params, referer=P.product_link(site, product),
                      locate=True, postal_code=postal_code, language=locale, label=f"offers {product}")
    data = P.offers_page(html, site)
    rows = data["offers"]
    total = data.get("other_offers_count")
    pinned = [o for o in rows if o["is_pinned"]]
    total_count = (total + len(pinned)) if total is not None else None
    out = paged_result("offers", rows, page, OFFERS_PER_PAGE, total=total_count if page == 1 else None,
                       has_more=data.get("has_more") if page == 1 else len([o for o in rows if not o["is_pinned"]]) >= OFFERS_PER_PAGE,
                       asin=product, title=data.get("title"), rating=data.get("rating"), condition=condition or "all",
                       country=site["country"], domain=site["host"])
    if total_count is not None:
        out["pagination"]["total_count"] = total_count
        out["pagination"]["total_pages"] = max((total + OFFERS_PER_PAGE - 1) // OFFERS_PER_PAGE, 1) if total else 1
    return out


def variations(product, country=None, language=None):
    site, locale = context(country, language)
    _, data = _product_data(product, site, locale)
    block = data.get("variations") or {"parent_asin": None, "current_asin": data.get("asin"), "dimensions": [], "products": [], "count": 0}
    return {"asin": data.get("asin") or product, "title": data.get("title"), "link": data.get("link"), **block,
            "country": site["country"], "domain": site["host"]}


def reviews(product, country=None, language=None):
    site, locale = context(country, language)
    html, data = _product_data(product, site, locale, want_reviews=True, attempts=REVIEW_ATTEMPTS_REVIEWS)
    rows = data.get("top_reviews") or []
    is_partial = not rows and P.review_treatment(html) == "T1"
    note = "Amazon shows the top reviews on the product page; full review pagination requires a signed-in customer."
    if is_partial:
        note = (f"{site['host']} showed no review text on this product's page: Amazon shows signed-out visitors the rating, "
                "its AI summary and the review quotes in `customers_say` (`aspects[].snippets`, each with its `review_id`).")
    return {
        "asin": data.get("asin") or product,
        "title": data.get("title"),
        "link": data.get("link"),
        "rating": data.get("rating"),
        "customers_say": data.get("customers_say"),
        "reviews": rows,
        "count": len(rows),
        "is_partial": is_partial,
        "note": note,
        "country": site["country"],
        "domain": site["host"],
    }


def _summary(data):
    images = data.get("images") or []
    return {
        "asin": data.get("asin"), "title": data.get("title"), "link": data.get("link"), "brand": (data.get("brand") or {}).get("name"),
        "price": data.get("price"), "availability": data.get("availability"), "buybox": data.get("buybox"),
        "is_prime": data.get("is_prime"), "rating": {k: v for k, v in (data.get("rating") or {}).items() if k != "histogram"} or None,
        "bought_past_month": data.get("bought_past_month"), "badges": data.get("badges"), "deal_badge": data.get("deal_badge"),
        "coupon": data.get("coupon"), "image": images[0]["link"] if images else None, "images_count": len(images),
        "best_sellers_rank": data.get("best_sellers_rank"), "categories": [c["name"] for c in data.get("categories") or []],
        "variations_count": (data.get("variations") or {}).get("count"), "parent_asin": (data.get("variations") or {}).get("parent_asin"),
    }


def bulk(products, country=None, language=None, postal_code=None):
    """Up to BULK_MAX products, 4 at a time, each in one of the pod's
    product-page slots (shared.PRODUCT_PAGE_SLOTS). A product that got no
    slot in time is a row with `error`, as any product that failed; when
    no product got one the call answers 503 + Retry-After (AmazonBusy): no
    page was read, and a 200 of nothing but error rows told the caller
    neither to retry nor when."""
    started = time.monotonic()
    site, locale = context(country, language)
    asins = list(dict.fromkeys(products))[:BULK_MAX]

    def one(asin):
        html, data = _product_data(asin, site, locale, postal_code)
        data["asin"] = data.get("asin") or asin
        data["link"] = P.product_link(site, data["asin"])
        return _summary(fill_from_offers(data, html, _first_offers(data["asin"], country, language, postal_code)))
    results = fan_out(one, asins, workers=4, product_pages=True, started=started)
    if results and all(isinstance(result, fetch.AmazonBusy) for result in results):
        raise results[0]
    rows = []
    for asin, result in zip(asins, results):
        if isinstance(result, Exception):
            rows.append({"asin": asin, "error": str(result) or type(result).__name__})
        else:
            rows.append(result)
    return {"products": rows, "count": len(rows), "country": site["country"], "domain": site["host"]}


def scrape_url(url, language=None, postal_code=None):
    """Any Amazon link -> the matching endpoint's result (+ `page_type`)."""
    from amazon import influencers, rankings, search, sellers
    country = refs.country_of(url) or sites.DEFAULT_COUNTRY
    kind = refs.page_type(url)
    from urllib.parse import parse_qs, urlparse
    parsed = urlparse(url)
    query = parse_qs(parsed.query)
    if kind == "product":
        out = details(refs.resolve_product(url), country, language, postal_code)
    elif kind == "seller":
        out = sellers.profile(refs.resolve_seller(url), country, language)
    elif kind == "influencer":
        out = influencers.profile(refs.resolve_influencer(url), country, language)
    elif kind == "influencer_post":
        post = refs.resolve_post(url)
        out = influencers.post_products(post, country, language)
    elif kind == "bestsellers":
        path = parsed.path.lower()
        list_type = "new_releases" if "new-releases" in path else "movers_and_shakers" if "movers" in path else \
            "most_wished_for" if "wished" in path else "most_gifted" if "gifted" in path else "best_sellers"
        out = rankings.bestsellers(refs.resolve_bestseller_category(url), list_type=list_type, country=country, language=language,
                                  page=int((query.get("pg") or ["1"])[0]) if (query.get("pg") or ["1"])[0].isdigit() else 1)
    elif kind == "deals":
        out = rankings.deals(country=country, language=language, collection=(query.get("bubble-id") or [None])[0])
    elif kind == "search":
        keyword = (query.get("k") or query.get("keywords") or [None])[0]
        me = (query.get("me") or [None])[0]
        node = None
        try:
            node = refs.resolve_node(url)
        except ValueError:
            pass
        page = int((query.get("page") or ["1"])[0]) if (query.get("page") or ["1"])[0].isdigit() else 1
        if me:
            out = sellers.products(me, country, language, page=page, query=keyword)
        elif keyword:
            out = search.search(keyword, country, language, page=page, category=(query.get("i") or [None])[0], node=node)
        elif node:
            out = search.category_products(node, country, language, page=page)
        else:
            raise fetch.AmazonBadRequest("search link carries no keyword, seller or browse node")
    else:
        raise fetch.AmazonBadRequest("unsupported Amazon link: use a product, search, category, best sellers, deals, seller or influencer page")
    return {"page_type": kind, "url": url, "country": country, **out}
