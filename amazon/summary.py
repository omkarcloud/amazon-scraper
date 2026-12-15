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
lowest price is the same one in a round local figure. They suit small
everyday products. A caller with another kind of product (furniture sells
fewer units at a higher price, a supplement many more at a lower one)
sends its own in the `rules` parameter, by the names rules() answers:

    top_10_buyers:1000,price_from:60,price_to:400

There is no highest price unless the caller sets `price_to`.
"""
import statistics

TOP = 10
MAX_LISTED = 10                 # listings shown under selling_with_few_reviews / selling_with_low_rating
UNDER_REVIEWS = 500             # top_10.under_500_reviews counts this many whatever the rules are
MANY_REVIEWS = 500              # a top-10 listing under this is one a newcomer can catch
FEW_REVIEWS = 100               # a listing under this started lately
LOW_RATING = 4.0
MIN_ROOM = 5                    # top-10 listings under MANY_REVIEWS for the Room check
MIN_NEW_SELLERS = 3
MAX_SHARE = 0.5
SURE_VARIANT_REVIEWS = 10       # from this many reviews, one review count and one rating mean one product
VARIANT_TITLE_START = 30        # under it, the titles must also share this many leading characters

VERDICTS = ("skip", "maybe", "worth_testing")        # worst to best

# The lowest typical price: under it the fees leave little. 20 in dollars, pounds and euros; elsewhere about the
# same in a round local figure. There is no highest one (owner decision 2026-12-15).
PRICE_FROM = {
    "USD": 20, "CAD": 20, "AUD": 20, "SGD": 20, "GBP": 20, "EUR": 20, "MXN": 350, "BRL": 100, "SEK": 200, "PLN": 80,
    "TRY": 700, "AED": 75, "SAR": 75, "EGP": 1000, "INR": 1500, "JPY": 3000, "ZAR": 350,
}

# What a caller may set in `rules`: name -> (type, lowest, highest value).
RULE_LIMITS = {
    "top_10_buyers": (int, 0, 100_000_000),
    "price_from": (float, 0, 100_000_000), "price_to": (float, 0.01, 100_000_000),
    "many_reviews": (int, 1, 100_000_000), "top_10_under_many_reviews": (int, 0, TOP),
    "selling": (int, 1, 100_000_000), "few_reviews": (int, 1, 100_000_000), "new_sellers": (int, 0, 100),
    "low_rating": (float, 1, 5), "top_revenue_share": (float, 0.01, 1),
}


def rules(site, chosen=None):
    """The thresholds used: this marketplace's own, with the caller's
    (`chosen`, by the same names) in their place."""
    is_us = site["country"] == "US"
    out = {
        "top_10_buyers": 3000 if is_us else 1500,
        "price_from": PRICE_FROM.get(site["currency"], PRICE_FROM["USD"]), "price_to": None,
        "many_reviews": MANY_REVIEWS, "top_10_under_many_reviews": MIN_ROOM,
        "selling": 300 if is_us else 150, "few_reviews": FEW_REVIEWS, "new_sellers": MIN_NEW_SELLERS,
        "low_rating": LOW_RATING, "top_revenue_share": MAX_SHARE,
    }
    out.update(chosen or {})
    # The share is read in whole percents, so its rule is too: a share of 33.6% (0.34) failed a rule of 0.338, and
    # the line said "has 34%, needs 34% or less".
    out["top_revenue_share"] = round(out["top_revenue_share"], 2)
    if out["price_to"] is not None and out["price_to"] <= out["price_from"]:
        # Only a highest price was sent, and it is under our own lowest one ("nothing over 15"): no lowest price.
        out["price_from"] = 0
    return out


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


def _price_range(r):
    low = _money(r["price_from"])
    return f"{low} to {_money(r['price_to'])}" if r["price_to"] is not None else f"{low} or more"


def page_summary(results, site, chosen=None):
    r = rules(site, chosen)
    listings = counted(results)
    top = listings[:TOP]
    bought = [x["bought_past_month"] or 0 for x in top]
    revenues = [x["revenue_past_month"] or 0 for x in top]
    buyers, revenue = sum(bought), round(sum(revenues), 2)
    prices = [x["price"] for x in top]
    median = round(statistics.median(prices), 2) if prices else None
    under = sum(1 for x in top if x["reviews"] < r["many_reviews"])
    share = round(max(revenues) / revenue, 2) if revenue else None
    selling = [x for x in listings if (x["bought_past_month"] or 0) >= r["selling"]]
    most_bought_first = sorted(selling, key=lambda x: -x["bought_past_month"])
    few = [x for x in most_bought_first if x["reviews"] < r["few_reviews"]]
    low = [x for x in most_bought_first if x["rating"] is not None and x["rating"] < r["low_rating"]]
    # Read from every result, the ones not counted too: an ad or a variant with the line shows that this page
    # carries it. Read from the counted listings only, a dead idea (no listing with 50 buyers, one ad with
    # "2K+ bought") was taken for a page without the line and answered "maybe" where its demand fails.
    shows_bought = any(result.get("bought_past_month") for result in results or [])

    currency = site["currency"]
    checks = {
        "demand": {"passed": buyers >= r["top_10_buyers"], "value": buyers, "needs": f"{r['top_10_buyers']:,} or more buyers a month in the top 10"},
        "price": {"passed": median is not None and r["price_from"] <= median and (r["price_to"] is None or median <= r["price_to"]),
                  "value": median, "needs": f"a typical price of {_price_range(r)} {currency}"},
        "room": {"passed": under >= r["top_10_under_many_reviews"], "value": under,
                 "needs": f"{r['top_10_under_many_reviews']} or more of the top 10 under {r['many_reviews']:,} reviews"},
        "new_sellers": {"passed": len(few) >= r["new_sellers"], "value": len(few),
                        "needs": f"{r['new_sellers']} or more listings with {r['selling']:,}+ bought and under {r['few_reviews']:,} reviews"},
        "spread": {"passed": share is not None and share <= r["top_revenue_share"], "value": share,
                   "needs": f"no listing with more than {r['top_revenue_share']:.0%} of the top-10 revenue"},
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
            "under_500_reviews": sum(1 for x in top if x["reviews"] < UNDER_REVIEWS), "top_revenue_share": share,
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
        "price": f"Price ({_money(median)} {currency}, needs {_price_range(r)})" if median is not None else "Price (none shown)",
        "room": f"Room ({under} of {TOP} under {r['many_reviews']:,} reviews, needs {r['top_10_under_many_reviews']})",
        "new_sellers": f"New sellers winning ({new_sellers}, needs {r['new_sellers']})",
        "spread": f"Spread (one listing has {share:.0%}, needs {r['top_revenue_share']:.0%} or less)" if share is not None else "Spread (no sales shown)",
    }
    return [lines[key] for key, check in checks.items() if check["passed"] is False]


def holds(first, second):
    """True when the second search judges the idea as well as the first or
    better. None when either verdict is missing."""
    if first not in VERDICTS or second not in VERDICTS:
        return None
    return VERDICTS.index(second) >= VERDICTS.index(first)
