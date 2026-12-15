"""Offline tests for the search `summary` block (amazon/summary.py) and
the /amazon/niche deep check (amazon/niche.py), on hand-built results and
the captured pages (amazon/fixtures/*.gz) — no network.

    python -m pytest amazon/test_niche.py -q
"""
import gzip
import os
import statistics
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from schema_fields import load_query  # noqa: E402
from amazon import fetch, niche, parsers as P, schemas as S, search, sellers, sites, summary  # noqa: E402

FX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
US, GB, JP = sites.site("US"), sites.site("GB"), sites.site("JP")


def raw(name):
    with gzip.open(os.path.join(FX, name + ".gz"), "rt", encoding="utf-8") as f:
        return f.read()


def card(position, price=25.0, bought=None, reviews=120, rating=4.5, sponsored=False):
    return {"position": position, "asin": f"B{position:09d}", "title": f"Listing {position}",
            "link": f"https://www.amazon.com/dp/B{position:09d}", "is_sponsored": sponsored,
            "price": {"amount": price} if price is not None else None,
            "rating": {"average": rating, "count": reviews} if reviews is not None else None,
            "bought_past_month": bought}


def page(n=12, **kwargs):
    """n listings that all count: each its own review count, so none is a variant of another."""
    return [card(i, reviews=100 + i, **kwargs) for i in range(1, n + 1)]


# ---- which listings count ----------------------------------------------------------------------------------

def test_sponsored_priceless_and_variant_listings_are_not_counted():
    results = [
        card(1, sponsored=True, bought=9000),              # an ad
        card(2, price=None, bought=9000),                  # no price
        card(3, reviews=4854, rating=4.5, bought=7000),
        card(4, reviews=4854, rating=4.5, bought=7000),    # a colour of #3: same review count and rating
        card(5, reviews=4854, rating=4.4, bought=100),     # same count, another rating: its own product
        card(6, reviews=None, bought=1000),                # no reviews yet
        card(7, reviews=None, bought=2000),                # another one without reviews: also counted
        card(8, reviews=0, rating=None, bought=50),
    ]
    listings = summary.counted(results)
    assert [x["position"] for x in listings] == [3, 5, 6, 7, 8]
    assert listings[0] == {"position": 3, "asin": "B000000003", "title": "Listing 3", "link": "https://www.amazon.com/dp/B000000003",
                           "price": 25.0, "bought_past_month": 7000, "revenue_past_month": 175000.0, "reviews": 4854, "rating": 4.5}
    assert listings[2]["reviews"] == 0 and listings[2]["rating"] is None
    out = summary.page_summary(results, US)
    assert out["listings_read"] == 8 and out["listings_counted"] == 5


def test_two_new_products_with_the_same_few_reviews_are_two_products():
    """Under 10 reviews a shared review count and rating is common between
    different products; only titles that start alike make them one."""
    def named(position, title, reviews, rating=5.0):
        return dict(card(position, reviews=reviews, rating=rating, bought=500), title=title)
    results = [
        named(1, "HEIAT Titanium Cutting Boards for Kitchen Set of 3, Silver", 3),
        named(2, "Sufkodu Pure Titanium Cutting Board 3-Piece Set", 3),                # another seller, also 3 reviews at 5.0
        named(3, "HEIAT Titanium Cutting Boards for Kitchen Set of 3, Black", 3),      # a colour of #1
        named(4, "heiat titanium cutting boards for KITCHEN Set of 2", 3),             # the same start in other letters: a size of #1
        named(5, "Zamioe Boards", 9), named(6, "Other Boards", 9),                     # 9 reviews: still told apart by title
        named(7, "Tumbler Rolling Sharpener", 10), named(8, "Work Sharp Sharpener", 10),   # 10 reviews: one product whatever the title
        named(9, None, 3), named(10, None, 3),                                         # no title to compare: both stay
    ]
    assert [x["position"] for x in summary.counted(results)] == [1, 2, 5, 6, 7, 9, 10]
    assert summary.page_summary(results, US)["selling_with_few_reviews"]["count"] == 7


def test_summary_of_an_empty_page():
    out = summary.page_summary([], US)
    assert out["listings_read"] == 0 and out["listings_counted"] == 0 and out["verdict"] == "skip"
    assert out["top_10"]["median_price"] is None and out["target_cost"] is None and out["top_10"]["top_revenue_share"] is None
    assert out["fails"] == ["Too few listings to judge (0, needs 10)"]
    assert summary.page_summary(None, US)["listings_read"] == 0


# ---- the numbers -----------------------------------------------------------------------------------------------

def test_top_10_totals_are_those_of_the_first_ten_listings_counted():
    results = page(12, bought=1000)
    results[10]["bought_past_month"] = 50000          # the 11th and 12th are outside the top 10
    results[2]["price"]["amount"] = 49.99
    out = summary.page_summary(results, US)
    top = out["top_10"]
    assert len(top["listings"]) == 10 and [x["position"] for x in top["listings"]] == list(range(1, 11))
    assert top["bought_past_month"] == 10000
    assert top["revenue_past_month"] == 9 * 25000 + 49990
    assert top["median_price"] == 25.0 and top["min_price"] == 25.0 and top["max_price"] == 49.99
    assert top["under_500_reviews"] == 10
    assert top["top_revenue_share"] == round(49990 / (9 * 25000 + 49990), 2)
    assert out["target_cost"] == 8.3                   # a third of 25.00, rounded down to ten cents
    # an exact third stays whole: 13.2 / 3 * 10 is 43.99999999999999 in floats
    assert [summary._target_cost(m) for m in (13.2, 0.3, 29.7, 314.99, 4980, 0.0, None)] == [4.4, 0.1, 9.9, 104.9, 1660.0, 0.0, None]


def test_a_listing_without_the_bought_line_counts_as_zero_buyers():
    results = page(10, bought=None)
    results[0]["bought_past_month"] = 400
    out = summary.page_summary(results, US)
    assert out["top_10"]["bought_past_month"] == 400 and out["top_10"]["top_revenue_share"] == 1.0
    assert out["top_10"]["listings"][1]["bought_past_month"] is None and out["top_10"]["listings"][1]["revenue_past_month"] is None
    assert out["shows_bought_past_month"] is True


def test_new_sellers_and_weak_sellers_are_read_from_the_whole_page_most_bought_first():
    results = page(14, bought=100)
    results[11] = card(12, bought=800, reviews=40, rating=4.6)       # new seller winning, below the top 10
    results[12] = card(13, bought=2000, reviews=99, rating=3.2)      # new seller winning and weak
    results[13] = card(14, bought=300, reviews=100, rating=3.9)      # 100 reviews is not "few"; weak
    results[3] = card(4, bought=299, reviews=10, rating=2.0)         # under 300 bought: neither
    out = summary.page_summary(results, US)
    assert out["selling_with_few_reviews"]["count"] == 2
    assert [x["position"] for x in out["selling_with_few_reviews"]["listings"]] == [13, 12]
    assert out["selling_with_low_rating"]["count"] == 2
    assert [x["position"] for x in out["selling_with_low_rating"]["listings"]] == [13, 14]


def test_the_lists_show_ten_listings_and_count_them_all():
    results = page(10, bought=100) + [card(100 + i, bought=500 + i, reviews=None) for i in range(15)]
    out = summary.page_summary(results, US)
    assert out["selling_with_few_reviews"]["count"] == 15 and len(out["selling_with_few_reviews"]["listings"]) == 10
    assert out["selling_with_few_reviews"]["listings"][0]["bought_past_month"] == 514


# ---- the checks and the verdict ----------------------------------------------------------------------------

def good_page():
    """Passes all five checks: 10 x 500 buyers at 30.00, every listing under 500 reviews, three new sellers."""
    results = page(13, price=30.0, bought=500)
    for i in (10, 11, 12):
        results[i] = card(i + 1, price=30.0, bought=400, reviews=20 + i)
    return results


def test_all_five_checks_pass():
    out = summary.page_summary(good_page(), US)
    assert all(check["passed"] for check in out["checks"].values()) and out["verdict"] == "worth_testing" and out["fails"] == []
    assert out["checks"]["demand"]["value"] == 5000 and out["checks"]["spread"]["value"] == 0.1 and out["note"] is None
    assert out["rules"]["top_10_buyers"] == 3000 and out["rules"]["selling"] == 300


@pytest.mark.parametrize("change, failed, line", [
    (lambda rs: [r["price"].update(amount=15.0) for r in rs], "price", "Price (15 USD, needs 20 or more)"),
    (lambda rs: [r["rating"].update(count=500 + i) for i, r in enumerate(rs[:6])], "room", "Room (4 of 10 under 500 reviews, needs 5)"),
    (lambda rs: rs.__delitem__(slice(11, 13)), "new_sellers", "New sellers winning (1, needs 3)"),
    (lambda rs: rs[0].update(bought_past_month=5000), "spread", "Spread (one listing has 53%, needs 50% or less)"),
])
def test_four_checks_with_demand_is_a_maybe(change, failed, line):
    results = good_page()
    change(results)
    out = summary.page_summary(results, US)
    assert [key for key, check in out["checks"].items() if not check["passed"]] == [failed]
    assert out["verdict"] == "maybe" and out["fails"] == [line]


def test_the_edges_pass_and_no_price_is_too_high():
    for price in (20.0, 70.01, 2499.0):
        results = good_page()
        for r in results:
            r["price"]["amount"] = price
        assert summary.page_summary(results, US)["checks"]["price"]["passed"]
    results = good_page()
    for i, r in enumerate(results[:5]):                 # exactly 5 of the top 10 under 500 reviews
        r["rating"]["count"] = 500 + i
    assert summary.page_summary(results, US)["checks"]["room"]["passed"]
    results = [card(i, price=30.0, bought=1000 if i > 1 else 9000, reviews=10 + i) for i in range(1, 11)]   # one listing has exactly half
    out = summary.page_summary(results, US)
    assert out["top_10"]["top_revenue_share"] == 0.5 and out["checks"]["spread"]["passed"]


def test_demand_failing_is_a_skip_even_with_four_checks():
    results = good_page()
    for r in results:
        r["bought_past_month"] = 299 if r["position"] <= 10 else 400
    out = summary.page_summary(results, US)
    assert out["checks"]["demand"]["passed"] is False and sum(1 for c in out["checks"].values() if c["passed"]) == 4
    assert out["verdict"] == "skip" and out["fails"] == ["Demand (2,990+ buyers, needs 3,000)"]


def test_three_checks_is_a_skip():
    results = good_page()
    del results[11:13]
    for r in results:
        r["price"]["amount"] = 12.5
    out = summary.page_summary(results, US)
    assert out["verdict"] == "skip" and out["fails"] == ["Price (12.5 USD, needs 20 or more)", "New sellers winning (1, needs 3)"]


def test_fewer_than_ten_listings_cannot_be_judged():
    out = summary.page_summary(good_page()[:9], US)
    assert out["verdict"] == "skip" and out["fails"] == ["Too few listings to judge (9, needs 10)"] and "too few" in out["note"]


def test_a_page_without_the_bought_line_is_judged_on_price_and_room():
    results = page(12, price=30.0, bought=None)
    out = summary.page_summary(results, US)
    assert out["shows_bought_past_month"] is False and out["verdict"] == "maybe" and out["fails"] == []
    assert [out["checks"][k]["passed"] for k in ("demand", "new_sellers", "spread")] == [None, None, None]
    assert out["checks"]["price"]["passed"] and out["checks"]["room"]["passed"] and "bought in past month" in out["note"]
    for r in results:
        r["price"]["amount"] = 9.0
    out = summary.page_summary(results, US)
    assert out["verdict"] == "skip" and out["fails"] == ["Price (9 USD, needs 20 or more)"]


def test_an_ad_with_the_bought_line_shows_that_the_page_carries_it():
    """No counted listing has 50 buyers, but an ad shows the line: demand is judged, and fails."""
    results = [card(99, price=30.0, bought=2000, sponsored=True)] + page(12, price=30.0, bought=None)
    out = summary.page_summary(results, US)
    assert out["shows_bought_past_month"] is True and out["note"] is None and out["verdict"] == "skip"
    assert out["checks"]["demand"]["passed"] is False and out["top_10"]["bought_past_month"] == 0
    assert out["fails"] == ["Demand (0+ buyers, needs 3,000)", "New sellers winning (0, needs 3)", "Spread (no sales shown)"]


def test_another_marketplace_has_its_own_thresholds():
    results = page(13, price=30.0, bought=160)
    for i in (10, 11, 12):
        results[i] = card(i + 1, price=30.0, bought=150, reviews=20 + i)
    out = summary.page_summary(results, GB)                     # 1,600 buyers, three listings with 150+ and few reviews
    assert out["rules"]["top_10_buyers"] == 1500 and out["rules"]["selling"] == 150
    assert out["verdict"] == "worth_testing" and out["checks"]["price"]["needs"] == "a typical price of 20 or more GBP"
    us = summary.page_summary(results, US)
    assert us["verdict"] == "skip" and us["fails"] == ["Demand (1,600+ buyers, needs 3,000)", "New sellers winning (0, needs 3)"]
    jp = summary.page_summary([dict(r, price={"amount": 4980}) for r in results], JP)
    assert jp["checks"]["price"]["passed"] and jp["rules"]["price_from"] == 3000 and jp["rules"]["price_to"] is None
    assert summary.page_summary(results, JP)["fails"] == ["Price (30 JPY, needs 3,000 or more)"]


def test_the_callers_rules_take_the_place_of_ours():
    """Furniture: few buyers at a high price, which our own numbers call a skip."""
    results = page(12, price=180.0, bought=100)
    for i, r in enumerate(results):
        r["rating"]["count"] = 600 + i
    results[10] = card(11, price=180.0, bought=60, reviews=150)
    results[11] = card(12, price=180.0, bought=50, reviews=151)
    ours = summary.page_summary(results, US)
    assert ours["verdict"] == "skip" and [line.split(" (")[0] for line in ours["fails"]] == ["Demand", "Room", "New sellers winning"]
    chosen = {"top_10_buyers": 1000, "price_from": 60, "many_reviews": 1000, "selling": 50, "few_reviews": 200, "new_sellers": 2}
    out = summary.page_summary(results, US, chosen)
    assert out["verdict"] == "worth_testing" and out["fails"] == [] and out["selling_with_few_reviews"]["count"] == 2
    assert out["rules"] == {**summary.rules(US), **chosen}                  # a rule left out keeps our number
    assert out["top_10"]["under_500_reviews"] == 0 and out["checks"]["room"]["value"] == 10     # the field counts what its name says
    assert out["checks"]["room"]["needs"] == "5 or more of the top 10 under 1,000 reviews"


def test_the_lines_carry_the_callers_numbers():
    out = summary.page_summary(good_page(), US, {"top_10_buyers": 6000, "price_from": 12.5, "price_to": 25, "many_reviews": 100,
                                                 "top_10_under_many_reviews": 11 - 1, "selling": 1000, "new_sellers": 1, "top_revenue_share": 0.05})
    assert out["fails"] == ["Demand (5,000+ buyers, needs 6,000)", "Price (30 USD, needs 12.5 to 25)",
                            f"Room ({out['checks']['room']['value']} of 10 under 100 reviews, needs 10)",
                            "New sellers winning (0, needs 1)", "Spread (one listing has 10%, needs 5% or less)"]


def test_only_a_highest_price_under_ours_drops_the_lowest_one():
    results = good_page()
    for r in results:
        r["price"]["amount"] = 11.0
    out = summary.page_summary(results, US, {"price_to": 15})
    assert out["checks"]["price"]["passed"] and (out["rules"]["price_from"], out["rules"]["price_to"]) == (0, 15)
    assert summary.rules(US, {"price_to": 50})["price_from"] == 20


def test_a_share_rule_is_read_in_whole_percents_like_the_share():
    results = good_page()
    results[0]["bought_past_month"] = 2277                                  # 33.6% of the top-10 revenue
    out = summary.page_summary(results, US, {"top_revenue_share": 0.338})
    assert out["checks"]["spread"]["value"] == out["rules"]["top_revenue_share"] == 0.34
    assert out["checks"]["spread"]["passed"] and out["verdict"] == "worth_testing"
    out = summary.page_summary(results, US, {"top_revenue_share": 0.33})
    assert out["fails"] == ["Spread (one listing has 34%, needs 33% or less)"]


def test_zero_switches_a_check_off():
    results = good_page()
    for i, r in enumerate(results):
        r["rating"]["count"] = 5000 + i
    out = summary.page_summary(results, US, {"top_10_under_many_reviews": 0, "new_sellers": 0})
    assert out["verdict"] == "worth_testing"


def test_rules_schema():
    for schema, base in ((S.SearchSchema, {"query": "desk"}), (S.NicheSchema, {"query": "desk"}), (S.CategoryProductsSchema, {"category": "172282"})):
        data, err = load_query(schema, base)
        assert not err and data["rules"] is None
        data, err = load_query(schema, {**base, "rules": ""})
        assert not err and data["rules"] is None
        data, err = load_query(schema, {**base, "rules": " Top_10_Buyers: 1000, price_from:59.5 ,price_to:400,top_revenue_share:0.6,"})
        assert not err and data["rules"] == {"top_10_buyers": 1000, "price_from": 59.5, "price_to": 400, "top_revenue_share": 0.6}
    for bad, word in (("buyers:1000", "not a rule"), ("price_from", "not a rule"), ("price_from:", "number"), ("price_from:cheap", "number"),
                      ("price_from:nan", "number"), ("price_from:-1", "number"), ("price_to:inf", "number"), ("new_sellers:2.5", "whole number"),
                      ("top_10_under_many_reviews:11", "0 to 10"), ("top_revenue_share:50", "0.01 to 1"), ("top_10_buyers:3,000", "not a rule"),
                      ("price_from:50,price_to:20", "greater than"), ("price_from:5,price_from:6", "twice")):
        _, err = load_query(S.SearchSchema, {"query": "desk", "rules": bad})
        assert err and word in str(err), (bad, err)


def test_every_rule_shown_can_be_set():
    assert set(summary.RULE_LIMITS) == set(summary.rules(US))


def test_holds():
    assert summary.holds("worth_testing", "worth_testing") is True and summary.holds("maybe", "worth_testing") is True
    assert summary.holds("worth_testing", "maybe") is False and summary.holds("maybe", "skip") is False
    assert summary.holds("skip", "skip") is True
    assert summary.holds(None, "skip") is None and summary.holds("maybe", None) is None


# ---- on a captured search page ----------------------------------------------------------------------------

def test_summary_of_a_captured_page_matches_a_plain_recount():
    results = P.search_page(raw("search_laptop_p2.html"), US)["results"]
    out = summary.page_summary(results, US)
    seen, kept = set(), []
    for r in results:                                       # the rules, written out a second time
        if r["is_sponsored"] or not r["price"] or r["price"]["amount"] is None:
            continue
        key = ((r["rating"] or {}).get("count"), (r["rating"] or {}).get("average"))
        start = (r["title"] or "")[:30].casefold()
        if key[0] and key in seen and (key[0] >= 10 or (start and (key, start) in seen)):
            continue
        seen.add(key)
        seen.add((key, start))
        kept.append(r)
    top = kept[:10]
    assert out["listings_read"] == len(results) and out["listings_counted"] == len(kept) and len(top) == 10
    assert [x["asin"] for x in out["top_10"]["listings"]] == [r["asin"] for r in top]
    assert out["top_10"]["bought_past_month"] == sum(r["bought_past_month"] or 0 for r in top)
    assert out["top_10"]["revenue_past_month"] == round(sum(r["price"]["amount"] * (r["bought_past_month"] or 0) for r in top), 2)
    assert out["top_10"]["median_price"] == round(statistics.median(r["price"]["amount"] for r in top), 2)
    assert out["top_10"]["under_500_reviews"] == sum(1 for r in top if ((r["rating"] or {}).get("count") or 0) < 500)
    few = [r for r in kept if (r["bought_past_month"] or 0) >= 300 and ((r["rating"] or {}).get("count") or 0) < 100]
    assert out["selling_with_few_reviews"]["count"] == len(few)
    assert out["verdict"] in summary.VERDICTS and set(out["checks"]) == {"demand", "price", "room", "new_sellers", "spread"}


def test_search_and_category_answers_carry_the_summary(monkeypatch):
    html = raw("search_laptop_p2.html")
    monkeypatch.setattr(fetch, "page", lambda *a, **k: html)
    out = search.search("laptop", country="US", page=2)
    assert out["summary"]["listings_read"] == len(out["results"]) and out["summary"]["top_10"]["listings"]
    assert search.category_products("172282", country="US")["summary"]["verdict"] in summary.VERDICTS
    assert "summary" not in sellers.products("A1D09S7Q0OD6TH", country="US")


def test_the_rules_reach_every_summary(monkeypatch):
    html = raw("search_laptop_p2.html")
    monkeypatch.setattr(fetch, "page", lambda *a, **k: html)
    chosen = {"price_from": 77}
    assert search.search("laptop", country="US", rules=chosen)["summary"]["rules"]["price_from"] == 77
    assert search.category_products("172282", country="US", rules=chosen)["summary"]["rules"]["price_from"] == 77


def test_a_fault_in_the_summary_never_fails_the_search(monkeypatch):
    html = raw("search_laptop_p2.html")
    monkeypatch.setattr(fetch, "page", lambda *a, **k: html)

    def broken(results, site, rules):
        raise RuntimeError("boom")
    monkeypatch.setattr(search, "page_summary", broken)
    out = search.search("laptop", country="US")
    assert out["results"] and out["summary"] is None


# ---- /amazon/niche ---------------------------------------------------------------------------------------------

def test_niche_schema():
    data, err = load_query(S.NicheSchema, {"query": "rolling knife sharpener"})
    assert not err and data == {"query": "rolling knife sharpener", "second_query": None, "products": None, "verdict": None,
                                "country": "US", "language": None, "rules": None}
    data, err = load_query(S.NicheSchema, {"query": "https://www.amazon.de/s?k=messerschleifer", "second_query": " messer schleifer ",
                                           "products": "b00939i7ek, https://www.amazon.de/dp/B09SM24S8C,B00939I7EK", "verdict": "MAYBE"})
    assert not err and data["query"] == "messerschleifer" and data["second_query"] == "messer schleifer" and data["country"] == "DE"
    assert data["products"] == ["B00939I7EK", "B09SM24S8C"] and data["verdict"] == "maybe"
    data, err = load_query(S.NicheSchema, {"query": "x", "products": "", "second_query": "", "verdict": ""})
    assert not err and data["products"] is None and data["second_query"] is None and data["verdict"] is None
    assert load_query(S.NicheSchema, {})[1] and load_query(S.NicheSchema, {"query": "x", "verdict": "great"})[1]
    assert load_query(S.NicheSchema, {"query": "x", "products": "not-an-asin"})[1]
    assert load_query(S.NicheSchema, {"query": "x", "products": ",".join(f"B{i:09d}" for i in range(11))})[1]


def fake_pages(monkeypatch, fail_products=(), fail_search=()):
    """fetch.page answering the captured search page for /s and the captured product page for /dp/<asin>."""
    search_html, product_html = raw("search_laptop_p2.html"), raw("dp_B00939I7EK.html")
    calls = []

    def page_(country, path, params=None, **kwargs):
        calls.append((path, dict(params or {})))
        if path == "/s":
            if (params or {}).get("k") in fail_search:
                raise fetch.AmazonBlocked("search: blocked")
            return search_html
        asin = path.rsplit("/", 1)[-1]
        if asin in fail_products:
            raise fetch.AmazonNotFound(f"product {asin}: no product page (unavailable or removed)")
        return product_html
    monkeypatch.setattr(fetch, "page", page_)
    return calls


def test_niche_reads_every_page_of_a_named_top_10(monkeypatch):
    calls = fake_pages(monkeypatch, fail_products=("B09SM24S8C",))
    out = niche.niche("laptop", second_query="notebook", products=["B00939I7EK", "B09SM24S8C", "B07QSFHT27"], verdict="maybe", country="US")
    paths = [path for path, _ in calls]
    assert paths.count("/s") == 2 and sorted(p for p in paths if p != "/s") == ["/dp/B00939I7EK", "/dp/B07QSFHT27", "/dp/B09SM24S8C"]
    assert {params.get("page") for path, params in calls if path == "/s"} == {None, "2"}      # page two of the idea, page one of the second
    assert "page_one" not in out and out["query"] == "laptop" and out["second_query"] == "notebook" and out["country"] == "US"

    rows = out["top_10"]
    assert [row["asin"] for row in rows] == ["B00939I7EK", "B09SM24S8C", "B07QSFHT27"]
    assert rows[1] == {"asin": "B09SM24S8C", "error": "product B09SM24S8C: no product page (unavailable or removed)"}
    good = rows[0]
    assert good["title"] and good["link"] == "https://www.amazon.com/dp/B00939I7EK" and good["brand"] and good["photos"] > 4
    assert good["price"] and good["reviews"] and good["rating"] and "_say" not in good and "customers_say" not in good
    assert set(good) == {"asin", "title", "link", "brand", "seller", "is_sold_by_amazon", "photos", "price", "bought_past_month", "reviews", "rating"}

    assert out["brands"] == {"count": 1, "top": {"name": good["brand"], "listings": 2}, "unbranded": 0}
    assert out["sold_by_amazon"] in (0, 2) and out["thin_listings"] == {"count": 0, "asins": []}
    assert out["page_two"]["listings_read"] and set(out["page_two"]) == {"listings_read", "listings_counted", "selling_with_few_reviews", "selling_with_low_rating"}
    second = out["second_search"]
    assert second["query"] == "notebook" and second["verdict"] in summary.VERDICTS and "listings" not in second["top_10"]
    assert second["top_10"]["bought_past_month"] is not None and "selling_with_few_reviews" in second
    assert out["verdict"] == "maybe" and out["holds"] == summary.holds("maybe", second["verdict"])
    assert out["listings_read"] == out["page_two"]["listings_read"] + second["listings_read"]


def test_niche_without_products_reads_page_one_first(monkeypatch):
    calls = fake_pages(monkeypatch)
    out = niche.niche("laptop", country="US")
    top = out["page_one"]["top_10"]["listings"]
    assert len(top) == 10 and [row["asin"] for row in out["top_10"]] == [listing["asin"] for listing in top]
    assert [path for path, _ in calls].count("/s") == 2 and len([p for p, _ in calls if p.startswith("/dp/")]) == 10
    assert out["second_search"] is None and out["second_query"] is None and out["holds"] is None
    assert out["verdict"] == out["page_one"]["verdict"]
    assert out["listings_read"] == out["page_one"]["listings_read"] + out["page_two"]["listings_read"]


def test_niche_judges_every_page_by_the_callers_rules(monkeypatch):
    fake_pages(monkeypatch)
    chosen = {"price_from": 77, "selling": 1, "few_reviews": 100000}
    out = niche.niche("laptop", second_query="notebook", country="US", rules=chosen)
    assert out["page_one"]["rules"]["price_from"] == out["second_search"]["rules"]["price_from"] == 77
    ours = niche.niche("laptop", second_query="notebook", country="US")
    assert out["page_two"]["selling_with_few_reviews"]["count"] > ours["page_two"]["selling_with_few_reviews"]["count"]


def test_niche_answers_when_a_search_fails_and_fails_when_nothing_was_read(monkeypatch):
    fake_pages(monkeypatch, fail_search=("notebook",))
    out = niche.niche("laptop", second_query="notebook", products=["B00939I7EK"], verdict="worth_testing", country="US")
    assert out["second_search"] == {"query": "notebook", "error": "search: blocked"} and out["holds"] is None
    assert out["top_10"][0]["title"] and out["page_two"]["listings_read"]

    fake_pages(monkeypatch, fail_search=("laptop", "notebook"), fail_products=("B00939I7EK",))
    with pytest.raises(fetch.AmazonBlocked):
        niche.niche("laptop", second_query="notebook", products=["B00939I7EK"], country="US")
    with pytest.raises(fetch.AmazonBlocked):                 # page one is needed to know the top 10
        niche.niche("laptop", country="US")


def test_niche_brands_and_complaints():
    rows = [
        {"asin": "A1", "brand": "Tumbler", "bought_past_month": 9000, "_say": {"summary": "Sharp, but the magnet is weak.", "aspects": [
            {"name": "Sharpness", "sentiment": "positive", "mentions": 400}, {"name": "Magnet strength", "sentiment": "MIXED", "mentions": 96},
            {"name": "Durability", "sentiment": "negative", "mentions": 40}]}},
        {"asin": "A2", "brand": " tumbler ", "bought_past_month": 100, "_say": {"summary": "Falls apart.", "aspects": [
            {"name": "durability", "sentiment": "mixed", "mentions": 93}, {"name": "Value", "sentiment": "mixed", "mentions": None}]}},
        {"asin": "A3", "brand": "Generic", "bought_past_month": 20000, "_say": {}},
        {"asin": "A4", "brand": None, "bought_past_month": 5000, "_say": {"summary": "Good value.", "aspects": []}},
        {"asin": "A5", "brand": "Work Sharp", "_say": None},
    ]
    assert niche._brands(rows) == {"count": 2, "top": {"name": "Tumbler", "listings": 2}, "unbranded": 2}
    assert niche._brands([]) == {"count": 0, "top": None, "unbranded": 0}
    assert niche._complaints(rows) == [
        {"name": "Durability", "sentiment": "negative", "mentions": 133, "listings": 2, "asins": ["A1", "A2"]},
        {"name": "Magnet strength", "sentiment": "mixed", "mentions": 96, "listings": 1, "asins": ["A1"]},
        {"name": "Value", "sentiment": "mixed", "mentions": 0, "listings": 1, "asins": ["A2"]},
    ]
    assert [x["asin"] for x in niche._review_summaries(rows)] == ["A1", "A4", "A2"]      # most buyers first, only those with a summary
