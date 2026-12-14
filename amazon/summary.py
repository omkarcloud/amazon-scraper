"""The `summary` block of a search answer: what the first page of a search
says about a product idea, added up, so a caller reads a verdict instead
of adding up 48 listings itself.

It is the check Amazon sellers run by hand on a search page before they
pick a product: how many buyers the top listings have, at what price, how
many reviews a newcomer is up against, whether newcomers already sell, and
whether one listing owns the sales.

    listings counted   a result that is not sponsored and has a price.
                       Results that share one review count and one rating
                       are variants of one product (colours, sizes): the
                       first is counted, the rest are not. With under 10
                       reviews two different products often share both
                       ("3 ratings, 5.0"), so there the titles must also
                       start alike. A result with no reviews yet is always
                       counted.
    top 10             the first ten listings counted, in page order.
    buyers / revenue   Amazon's "N+ bought in past month" line, and price
                       times that line. Amazon rounds the line down and
                       shows none under 50, so both are floors.

The five checks and their thresholds are in rules(); a marketplace
outside the US sells less, so its buyer thresholds are halved, and its
price band is the same band in round local figures.
"""
import statistics

TOP = 10
MAX_LISTED = 10                 # listings shown under selling_with_few_reviews / selling_with_low_rating
MANY_REVIEWS = 500              # a top-10 listing under this is one a newcomer can catch
FEW_REVIEWS = 100               # a listing under this started lately
LOW_RATING = 4.0
MIN_ROOM = 5                    # top-10 listings under MANY_REVIEWS for the Room check
MIN_NEW_SELLERS = 3
MAX_SHARE = 0.5
SURE_VARIANT_REVIEWS = 10       # from this many reviews, one review count and one rating mean one product
VARIANT_TITLE_START = 30        # under it, the titles must also share this many leading characters

VERDICTS = ("skip", "maybe", "worth_testing")        # worst to best

# The price band a private-label seller looks for: under it the fees leave little, over it every unit ties up
# a lot of money. 20 to 70 in dollars, pounds and euros; elsewhere about the same band in round local figures.
PRICE_BANDS = {
    "USD": (20, 70), "CAD": (20, 70), "AUD": (20, 70), "SGD": (20, 70), "GBP": (20, 70), "EUR": (20, 70),
    "MXN": (350, 1200), "BRL": (100, 350), "SEK": (200, 700), "PLN": (80, 280), "TRY": (700, 2500),
    "AED": (75, 260), "SAR": (75, 260), "EGP": (1000, 3500), "INR": (1500, 6000), "JPY": (3000, 10000),
    "ZAR": (350, 1300),
}


def rules(site):
    """The thresholds used for this marketplace."""
    is_us = site["country"] == "US"
    low, high = PRICE_BANDS.get(site["currency"], PRICE_BANDS["USD"])
    return {
        "top_10_buyers": 3000 if is_us else 1500,
        "price_from": low, "price_to": high,
        "many_reviews": MANY_REVIEWS, "top_10_under_many_reviews": MIN_ROOM,
        "selling": 300 if is_us else 150, "few_reviews": FEW_REVIEWS, "new_sellers": MIN_NEW_SELLERS,
        "low_rating": LOW_RATING, "top_revenue_share": MAX_SHARE,
    }


def _listing(result):
    price = (result.get("price") or {}).get("amount")
    rating = result.get("rating") or {}
    bought = result.get("bought_past_month")
    return {
        "position": result.get("position"), "asin": result.get("asin"), "title": result.get("title"),
        "link": result.get("link"), "price": price, "bought_past_month": bought,
        "revenue_past_month": round(price * bought, 2) if bought else None,
        "reviews": rating.get("count") or 0, "rating": rating.get("average"),
    }


def counted(results):
    """The listings that count, in page order (see the module docstring)."""
    seen, out = {}, []
    for result in results or []:
        if result.get("is_sponsored") or (result.get("price") or {}).get("amount") is None:
            continue
        rating = result.get("rating") or {}
        key = (rating.get("count"), rating.get("average"))
        if key[0]:
            start = (result.get("title") or "")[:VARIANT_TITLE_START].casefold()
            starts = seen.setdefault(key, [])
            if starts and (key[0] >= SURE_VARIANT_REVIEWS or (start and start in starts)):
                continue
            starts.append(start)
        out.append(_listing(result))
    return out


def _money(amount):
    return f"{amount:,.2f}".rstrip("0").rstrip(".") if amount % 1 else f"{amount:,.0f}"


def _target_cost(median):
    """A third of the typical price, rounded down to one decimal. Counted in
    whole hundredths: in floats 13.2 / 3 * 10 is 43.99999999999999, which
    was cut to 4.3 where a third of 13.20 is 4.4."""
    return round(median * 100) // 30 / 10 if median is not None else None


def page_summary(results, site):
    r = rules(site)
    listings = counted(results)
    top = listings[:TOP]
    bought = [x["bought_past_month"] or 0 for x in top]
    revenues = [x["revenue_past_month"] or 0 for x in top]
    buyers, revenue = sum(bought), round(sum(revenues), 2)
    prices = [x["price"] for x in top]
    median = round(statistics.median(prices), 2) if prices else None
    under = sum(1 for x in top if x["reviews"] < MANY_REVIEWS)
    share = round(max(revenues) / revenue, 2) if revenue else None
    selling = [x for x in listings if (x["bought_past_month"] or 0) >= r["selling"]]
    most_bought_first = sorted(selling, key=lambda x: -x["bought_past_month"])
    few = [x for x in most_bought_first if x["reviews"] < FEW_REVIEWS]
    low = [x for x in most_bought_first if x["rating"] is not None and x["rating"] < LOW_RATING]
    # Read from every result, the ones not counted too: an ad or a variant with the line shows that this page
    # carries it. Read from the counted listings only, a dead idea (no listing with 50 buyers, one ad with
    # "2K+ bought") was taken for a page without the line and answered "maybe" where its demand fails.
    shows_bought = any(result.get("bought_past_month") for result in results or [])

    currency = site["currency"]
    checks = {
        "demand": {"passed": buyers >= r["top_10_buyers"], "value": buyers, "needs": f"{r['top_10_buyers']:,} or more buyers a month in the top 10"},
        "price": {"passed": median is not None and r["price_from"] <= median <= r["price_to"], "value": median,
                  "needs": f"a typical price of {r['price_from']:,} to {r['price_to']:,} {currency}"},
        "room": {"passed": under >= MIN_ROOM, "value": under, "needs": f"{MIN_ROOM} or more of the top 10 under {MANY_REVIEWS} reviews"},
        "new_sellers": {"passed": len(few) >= MIN_NEW_SELLERS, "value": len(few),
                        "needs": f"{MIN_NEW_SELLERS} or more listings with {r['selling']}+ bought and under {FEW_REVIEWS} reviews"},
        "spread": {"passed": share is not None and share <= MAX_SHARE, "value": share,
                   "needs": f"no listing with more than {MAX_SHARE:.0%} of the top-10 revenue"},
    }
    note = None
    if len(top) < TOP:
        verdict = "skip"
        fails = [f"Too few listings to judge ({len(top)}, needs {TOP})"]
        note = f"Only {len(top)} listings count on this page: too few to judge the idea."
    elif not shows_bought:
        # No "bought in past month" line anywhere on the page: this marketplace or department does not show it.
        # Demand, new sellers and spread cannot be judged; price and room can, and at best the idea is a maybe.
        for key in ("demand", "new_sellers", "spread"):
            checks[key]["passed"] = None
        fails = _fails({k: checks[k] for k in ("price", "room")}, buyers, median, under, len(few), share, r, currency)
        verdict = "maybe" if not fails else "skip"
        note = ("Amazon shows no \"bought in past month\" line on this page, so buyers, revenue, new sellers and spread "
                "are not judged: the verdict rests on price and room, and is \"maybe\" at best.")
    else:
        fails = _fails(checks, buyers, median, under, len(few), share, r, currency)
        passed = sum(1 for c in checks.values() if c["passed"])
        verdict = "worth_testing" if passed == len(checks) else \
            "maybe" if passed == len(checks) - 1 and checks["demand"]["passed"] else "skip"
    return {
        "listings_read": len(results or []),
        "listings_counted": len(listings),
        "shows_bought_past_month": shows_bought,
        "top_10": {
            "bought_past_month": buyers, "revenue_past_month": revenue,
            "median_price": median, "min_price": min(prices) if prices else None, "max_price": max(prices) if prices else None,
            "under_500_reviews": under, "top_revenue_share": share,
            "listings": top,
        },
        "selling_with_few_reviews": {"count": len(few), "listings": few[:MAX_LISTED]},
        "selling_with_low_rating": {"count": len(low), "listings": low[:MAX_LISTED]},
        "checks": checks,
        "verdict": verdict,
        "fails": fails,
        "target_cost": _target_cost(median),
        "note": note,
        "rules": r,
    }


def _fails(checks, buyers, median, under, new_sellers, share, r, currency):
    """One short line per failed check: what it is and what it needs."""
    lines = {
        "demand": f"Demand ({buyers:,}+ buyers, needs {r['top_10_buyers']:,})",
        "price": f"Price ({_money(median)} {currency}, needs {r['price_from']:,} to {r['price_to']:,})" if median is not None else "Price (none shown)",
        "room": f"Room ({under} of {TOP} under {MANY_REVIEWS} reviews, needs {MIN_ROOM})",
        "new_sellers": f"New sellers winning ({new_sellers}, needs {MIN_NEW_SELLERS})",
        "spread": f"Spread (one listing has {share:.0%}, needs {MAX_SHARE:.0%} or less)" if share is not None else "Spread (no sales shown)",
    }
    return [lines[key] for key, check in checks.items() if check["passed"] is False]


def holds(first, second):
    """True when the second search judges the idea as well as the first or
    better. None when either verdict is missing."""
    if first not in VERDICTS or second not in VERDICTS:
        return None
    return VERDICTS.index(second) >= VERDICTS.index(first)
