"""Helpers shared by the Amazon endpoint modules: the paged-result
envelope route_glue lifts, the marketplace context, and the fan-out
executor for per-ASIN hydration, and the pod-wide cap on product pages
read at once."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from amazon import fetch, sites

# Product pages read at once across the pod, by every call that reads many
# (/products/bulk, /niche). Owner's number, 14 Dec 2026: "max of 10".
# Each page costs 0.1-0.25 s of CPU to parse (0.26-0.69 s before the id
# index in parsers.soup) and 10-12 MB while it is parsed; bulk read 4 at
# a time per call with no limit across calls, so a burst of parallel bulk
# calls queued on the CPU past the caller's 60 s and added 350-750 MB, and
# one burst OOMKilled the pod that serves every scraper (Dec 14 04:38 UTC).
# A slot is held for a product's whole row (page fetch, parse, offers
# fill-in), the only stretch its HTML and parsed tree are alive, so it
# bounds memory and CPU both. /products/details and the other one-page
# routes take no slot: one page per call, already bounded by the site cap
# (route_glue, config.SITE_MAX_INFLIGHT), and not what queued up.
PRODUCT_PAGE_SLOTS = 10
# A product that has not got a slot this many seconds into its call is not
# read: it answers AmazonBusy instead. One row takes 2-8 s (up to ~20 s on
# session retries), the caller gives up at 60 s and the route may already
# have waited up to config.SITE_QUEUE_TIMEOUT (10 s) for its site slot: a
# row started by 30 s still lands in time, one started later would make
# the whole call time out and lose the rows it had.
PAGE_SLOT_WAIT_S = 30
_page_slots = threading.BoundedSemaphore(PRODUCT_PAGE_SLOTS)


def context(country=None, language=None):
    """(site row, storefront locale) for a request."""
    site = sites.site(country)
    locale = None
    if language:
        lang, _, region = language.replace("_", "-").partition("-")
        locale = f"{lang.lower()}_{region.upper() if region else site['language'].split('_')[-1]}"
    return site, locale


def pagination(page, per_page, total=None, has_more=None):
    if total is not None and per_page:
        total_pages = max((total + per_page - 1) // per_page, 1 if total else 0)
    elif has_more is not None:
        total_pages = page + 1 if has_more else page
    else:
        total_pages = page
    return {"page": page, "items_per_page": per_page, "total_pages": total_pages, "total_count": total}


def paged_result(key, results, page, per_page, total=None, has_more=None, **extra):
    """Endpoint result with a `pagination` block route_glue lifts into the
    flat gateway shape (count / per_page / current_page / total_pages /
    next / previous)."""
    if has_more is None and total is None:
        has_more = len(results) >= per_page
    out = dict(extra)
    out[key] = results
    out["pagination"] = pagination(page, per_page, total, has_more)
    return out


def fan_out(fn, items, workers=None, product_pages=False, started=None):
    """Run fn(item) for every item on a small thread pool, in order; a
    failed item yields its exception object instead of a result.

    `product_pages`: each fn(item) reads a product page, and runs only
    while it holds one of the pod's PRODUCT_PAGE_SLOTS (waiting in line for
    one). An item still waiting PAGE_SLOT_WAIT_S after `started` (the
    call's time.monotonic() start, default now) yields fetch.AmazonBusy."""
    if product_pages:
        deadline = (started if started is not None else time.monotonic()) + PAGE_SLOT_WAIT_S

    def safe(item):
        try:
            if not product_pages:
                return fn(item)
            # past the deadline nothing is started, a free slot or not: acquire(timeout=0)
            # still takes a free one, and a row begun that late outlives the caller
            left = deadline - time.monotonic()
            if left <= 0 or not _page_slots.acquire(timeout=left):
                return fetch.AmazonBusy("Amazon product pages are busy on this server, this product was not read: retry in a few seconds")
            try:
                return fn(item)
            finally:
                _page_slots.release()
        except Exception as e:  # reported per item by the caller
            return e
    with ThreadPoolExecutor(max_workers=min(workers or fetch.FANOUT_WORKERS, max(len(items), 1))) as pool:
        return list(pool.map(safe, items))
