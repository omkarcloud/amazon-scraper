"""/amazon/niche — the deep check of one product idea in one call.

A search page says how an idea sells (its `summary`, amazon/summary.py).
Before money goes into it a seller looks further, and this endpoint reads
those pages at once:

    the top 10 product pages   who is behind each listing: the brand, the
                               buy-box seller, whether Amazon sells it
                               itself, how many photos the listing has, and
                               what its buyers complain about (Amazon's
                               "Customers say")
    page two of the search     newcomers that sell from further down
    a second search            the idea under another wording: does the
                               verdict hold, or was page one a lucky page

`products` names the top 10 (the ASINs of a search answer's
`summary.top_10.listings`), and every page is then read at the same time.
Without it the endpoint reads page one first to learn them, and answers
its summary as `page_one`.

One failed page does not fail the call: a product page that could not be
read is a row with `error`, a search that could not be read is a block
with `error`. The call fails only when nothing at all could be read.
"""
import time
from concurrent.futures import ThreadPoolExecutor

from amazon import parsers as P, products as product_pages, search
from amazon.shared import context, fan_out
from amazon.summary import holds

PRODUCT_WORKERS = 4             # product pages read at once (as /products/bulk), within shared.PRODUCT_PAGE_SLOTS
THIN_PHOTOS = 4                 # a listing with this many photos or fewer is a thin one
MAX_COMPLAINTS = 8
MAX_REVIEW_SUMMARIES = 3
COMPLAINT_SENTIMENTS = ("mixed", "negative")
# What a listing without a brand of its own carries in the brand line.
UNBRANDED = ("", "generic", "unbranded", "no brand", "none", "n/a", "na", "unknown")


def _attempt(fn):
    try:
        return fn()
    except Exception as e:  # reported in the answer by the caller
        return e


def _error(e):
    return str(e) or type(e).__name__


def _row(asin, site, locale, country, language):
    """One listing of the top 10, read from its product page. `asin` stays
    the one that was asked for (the page may render another variant of the
    product under its own ASIN): the caller matches rows to its listings by it."""
    html, data = product_pages._product_data(asin, site, locale)
    data = product_pages.fill_from_offers(data, html, product_pages._first_offers(data.get("asin") or asin, country, language, None))
    rating = data.get("rating") or {}
    buybox = data.get("buybox") or {}
    say = data.get("customers_say") or {}
    return {
        "asin": asin, "title": data.get("title"), "link": P.product_link(site, asin),
        "brand": (data.get("brand") or {}).get("name"),
        "seller": (buybox.get("seller") or {}).get("name"),
        "is_sold_by_amazon": buybox.get("is_sold_by_amazon"),
        "photos": len(data.get("images") or []) or None,
        "price": (data.get("price") or {}).get("amount"),
        "bought_past_month": data.get("bought_past_month"),
        "reviews": rating.get("count"), "rating": rating.get("average"),
        "_say": say,
    }


def _rows(asins, site, locale, country, language, started=None):
    results = fan_out(lambda asin: _row(asin, site, locale, country, language), asins, workers=PRODUCT_WORKERS,
                      product_pages=True, started=started)
    return [{"asin": asin, "error": _error(result)} if isinstance(result, Exception) else result
            for asin, result in zip(asins, results)]


def _brands(rows):
    """How many brands hold the listings, and the one with the most places."""
    names, places, unbranded = {}, {}, 0
    for row in rows:
        key = (row.get("brand") or "").strip().casefold()
        if key in UNBRANDED:
            unbranded += 1
            continue
        names.setdefault(key, row["brand"].strip())
        places[key] = places.get(key, 0) + 1
    top = max(places, key=places.get) if places else None
    return {"count": len(places), "top": {"name": names[top], "listings": places[top]} if top else None, "unbranded": unbranded}


def _complaints(rows):
    """Amazon's "Customers say" aspects that buyers are mixed or negative
    about, added up over the listings, most mentioned first."""
    merged = {}
    for row in rows:
        for aspect in (row.get("_say") or {}).get("aspects") or []:
            name = (aspect.get("name") or "").strip()
            sentiment = (aspect.get("sentiment") or "").lower()
            if not name or sentiment not in COMPLAINT_SENTIMENTS:
                continue
            entry = merged.setdefault(name.casefold(), {"name": name, "sentiment": "mixed", "mentions": 0, "listings": 0, "asins": []})
            if sentiment == "negative":
                entry["sentiment"] = "negative"
            entry["mentions"] += aspect.get("mentions") or 0
            entry["listings"] += 1
            entry["asins"].append(row["asin"])
    return sorted(merged.values(), key=lambda entry: -entry["mentions"])[:MAX_COMPLAINTS]


def _review_summaries(rows):
    """Amazon's own summary of the reviews, for the listings with the most
    buyers that have one: the sentences a caller quotes a complaint from."""
    with_summary = [row for row in rows if (row.get("_say") or {}).get("summary")]
    with_summary.sort(key=lambda row: -(row.get("bought_past_month") or 0))
    return [{"asin": row["asin"], "title": row.get("title"), "summary": row["_say"]["summary"]}
            for row in with_summary[:MAX_REVIEW_SUMMARIES]]


def _page_two(answer):
    if isinstance(answer, Exception):
        return {"error": _error(answer)}
    summary = answer.get("summary") or {}
    return {key: summary.get(key) for key in ("listings_read", "listings_counted", "selling_with_few_reviews", "selling_with_low_rating")}


def _second_search(answer, query):
    if isinstance(answer, Exception):
        return {"query": query, "error": _error(answer)}
    summary = dict(answer.get("summary") or {})
    if summary.get("top_10"):
        summary["top_10"] = {key: value for key, value in summary["top_10"].items() if key != "listings"}
    return {"query": query, **summary}


def niche(query, second_query=None, products=None, verdict=None, country=None, language=None, rules=None):
    started = time.monotonic()
    site, locale = context(country, language)
    asins = list(products or [])
    searches = {"page_two": lambda: search.search(query, country, language, page=2, rules=rules)}
    if second_query:
        searches["second_search"] = lambda: search.search(second_query, country, language, rules=rules)
    if not asins:
        searches["page_one"] = lambda: search.search(query, country, language, rules=rules)

    with ThreadPoolExecutor(max_workers=len(searches) + 1) as pool:
        pending = {name: pool.submit(_attempt, fn) for name, fn in searches.items()}
        rows_pending = pool.submit(_rows, asins, site, locale, country, language, started) if asins else None
        page_one = pending["page_one"].result() if "page_one" in pending else None
        if rows_pending is not None:
            rows = rows_pending.result()
        else:
            if isinstance(page_one, Exception):
                raise page_one
            top = ((page_one.get("summary") or {}).get("top_10") or {}).get("listings") or []
            asins = [listing["asin"] for listing in top]
            rows = _rows(asins, site, locale, country, language, started)
        answers = {name: future.result() for name, future in pending.items()}

    read = [row for row in rows if "error" not in row]
    failed_searches = [answer for name, answer in answers.items() if isinstance(answer, Exception)]
    if not read and len(failed_searches) == len(answers):
        # Nothing was read at all: the call fails as its first page did.
        raise failed_searches[0]

    page_one_summary = page_one.get("summary") if isinstance(page_one, dict) else None
    first_verdict = verdict or (page_one_summary or {}).get("verdict")
    second = _second_search(answers["second_search"], second_query) if "second_search" in answers else None
    out = {
        "query": query, "second_query": second_query, "country": site["country"], "domain": site["host"],
        "top_10": [{key: value for key, value in row.items() if key != "_say"} for row in rows],
        "brands": _brands(read),
        "sold_by_amazon": sum(1 for row in read if row.get("is_sold_by_amazon")),
        "thin_listings": {"count": sum(1 for row in read if row.get("photos") and row["photos"] <= THIN_PHOTOS),
                          "asins": [row["asin"] for row in read if row.get("photos") and row["photos"] <= THIN_PHOTOS]},
        "complaints": _complaints(read),
        "review_summaries": _review_summaries(read),
        "page_two": _page_two(answers["page_two"]),
        "second_search": second,
        "verdict": first_verdict,
        "holds": holds(first_verdict, (second or {}).get("verdict")),
    }
    if page_one_summary is not None or "page_one" in answers:
        out["page_one"] = page_one_summary
    out["listings_read"] = sum(((answer.get("summary") or {}).get("listings_read") or 0)
                               for answer in answers.values() if isinstance(answer, dict))
    return out
