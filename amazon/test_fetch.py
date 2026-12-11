"""amazon/fetch.py on the pooled sessions: no network (a fake curl session
inside a real fetch._Session; the pool's mint is faked). The tricks that
touch the session (warm-up, delivery location, drop_session, page_cookies)
are exercised through the public surfaces.

    python -m pytest amazon/test_fetch.py -q
"""
import os
import sys
import threading
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from amazon import fetch, sites  # noqa: E402
from scraper_utils.testing import hosted_only

CAPTCHA = "<html>Enter the characters you see below<form action='/errors/validateCaptcha'></form></html>"
GLOW_PAGE = '<html>... "anti-csrftoken-a2z":"GLOW" ...</html>'
MODAL = 'CSRF_TOKEN : "MODAL"'


class Resp:
    def __init__(self, status=200, text="<html>page</html>", url="https://www.amazon.com/x", payload=None,
                 headers=None):
        self.status_code, self.text, self.url, self._payload = status, text, url, payload
        self.headers = headers or {}

    def json(self):
        if self._payload is None:
            raise ValueError("not json")
        return self._payload


class FakeCookies:
    def __init__(self):
        self.jar = []

    def set(self, name, value, domain=None, path="/"):
        self.jar.append(SimpleNamespace(name=name, value=value, domain=domain, path=path))


class FakeCurl:
    """Scripted responses for get / post / request alike; every call recorded."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.cookies = FakeCookies()
        self.closed = False

    def _answer(self, method, url):
        self.calls.append((method, url))
        return self.responses.pop(0)

    def request(self, method, url, **kw):
        return self._answer(method, url)

    def get(self, url, **kw):
        return self._answer("GET", url)

    def post(self, url, **kw):
        return self._answer("POST", url)

    def close(self):
        self.closed = True


@pytest.fixture
def pool(monkeypatch):
    monkeypatch.setattr(fetch, "BLOCK_RETRIES", 1)
    monkeypatch.setattr(fetch, "RETRIES", 0)
    monkeypatch.setattr(fetch, "_note_failure", lambda sess, reason: None)   # keep the egress ledger out of it
    monkeypatch.setattr(fetch.time, "sleep", lambda s: None)
    queue, minted = [], []

    def fake_mint(key, hint=None):
        country, purpose, language = key[:3]
        sess = fetch._Session(sites.site(country), None, http1=(purpose == "aapi"), language=language,
                              egress=p.egress_of(key))
        sess.curl.close()
        sess.curl = FakeCurl(queue.pop(0) if queue else [])
        minted.append(sess)
        return sess

    p = fetch._sessions
    p.clear()
    p._mint_fn = fake_mint
    p.minted = minted
    p.egress_of = lambda key: "direct"
    p.script = lambda *per_session: queue.extend(list(r) for r in per_session)
    fetch._local.last = None
    yield p
    p.clear()
    p._mint_fn = fetch._mint
    fetch._local.last = None


def test_three_threads_share_one_warmed_session_and_a_block_retires_it(pool):
    """Three sequential page calls on three different threads ride ONE pooled
    session of (US, page, en_US): the homepage warm-up happens once (before:
    once per thread). A captcha then retires it (closed, nothing idle)."""
    pool.script([Resp(text="<html>home</html>")] + [Resp(text="<html>page %d</html>" % i) for i in (1, 2, 3)]
                + [Resp(text=CAPTCHA)])
    results = []
    for _ in range(3):
        t = threading.Thread(target=lambda: results.append(fetch.page("US", "/dp/B000", locate=False)))
        t.start()
        t.join()
    assert results == ["<html>page 1</html>", "<html>page 2</html>", "<html>page 3</html>"]
    assert len(pool.minted) == 1
    sess = pool.minted[0]
    assert sess.key == ("US", "page", "en_US") and sess.warmed
    assert sess.curl.calls[0] == ("GET", "https://www.amazon.com/") and len(sess.curl.calls) == 4
    assert pool.stats(sess.key)["idle"] == 1 and not sess.closed
    with pytest.raises(fetch.AmazonBlocked):
        fetch.page("US", "/dp/B000", locate=False)
    assert sess.dead and sess.closed and pool.stats(sess.key)["idle"] == 0


def test_offers_xhr_locates_the_borrowed_session_first_on_the_same_session(pool):
    """ajax(locate=True): the delivery-location change (bestsellers page for
    the glow token, modal, address POST) and the XHR all ride ONE borrowed
    session; the next XHR skips it (the session is located)."""
    pool.script([Resp(text="<html>home</html>"), Resp(text=GLOW_PAGE), Resp(text=MODAL),
                 Resp(text='{"isAddressUpdated": 1}', payload={"isAddressUpdated": 1}),
                 Resp(text="offers-1"), Resp(text="offers-2")])
    assert fetch.ajax("US", "/gp/aod/ajax", {"asin": "B000"}, locate=True, postal_code="10001") == "offers-1"
    sess = pool.minted[0]
    assert sess.located == "10001" and sess.glow_token == "GLOW"
    assert [u.split("amazon.com", 1)[1].split("?")[0] for _, u in sess.curl.calls] == [
        "/", "/gp/bestsellers/", "/portal-migration/hz/glow/get-rendered-address-selections",
        "/portal-migration/hz/glow/address-change", "/gp/aod/ajax"]
    assert fetch.ajax("US", "/gp/aod/ajax", {"asin": "B000"}, locate=True, postal_code="10001") == "offers-2"
    assert len(pool.minted) == 1 and len(sess.curl.calls) == 6


def test_page_locate_renders_again_on_the_same_session(pool):
    pool.script([Resp(text="<html>home</html>"), Resp(text=GLOW_PAGE), Resp(text=MODAL),
                 Resp(text="{}", payload={"isAddressUpdated": 1}), Resp(text="<html>local page</html>")])
    assert fetch.page("US", "/dp/B000", postal_code="10001") == "<html>local page</html>"
    sess = pool.minted[0]
    assert sess.located == "10001" and len(pool.minted) == 1
    assert [u for _, u in sess.curl.calls].count("https://www.amazon.com/dp/B000") == 2


def test_drop_session_retires_the_session_this_thread_last_rode(pool):
    pool.script([Resp(text="<html>home</html>"), Resp(text="<html>no title</html>")], [Resp(text="<html>home</html>")])
    fetch.page("US", "/dp/B000", locate=False)
    first = pool.minted[0]
    fetch.drop_session("US", "page")
    assert first.closed and pool.stats(first.key)["idle"] == 0
    fetch.drop_session("US", "page")                 # nothing to drop: a no-op
    fetch.drop_session("DE", "page")
    assert len(pool.minted) == 1


def test_page_cookies_are_the_last_page_sessions_and_reach_the_aapi_session(pool):
    pool.script([Resp(text="<html>home</html>"), Resp(text="<html>deals</html>")],
                [Resp(text='{"entity": {}}', payload={"entity": {}})])
    fetch.page("US", "/deals", locate=False)
    page_sess = pool.minted[0]
    page_sess.curl.cookies.set("session-id", "SID", domain=".amazon.com")
    page_sess.snapshot_cookies()
    cookies = fetch.page_cookies("US")
    assert ("session-id", "SID", ".amazon.com", "/") in cookies
    body = fetch.aapi("US", "/api/marketplaces/X/products/B000", accept="a", csrf_token="t", cookies=cookies)
    assert body == {"entity": {}}
    data_sess = pool.minted[1]
    assert data_sess.key == ("US", "aapi", "en_US")
    assert [(c.name, c.value) for c in data_sess.curl.cookies.jar if c.name == "session-id"] == [("session-id", "SID")]


def test_sessions_are_keyed_by_marketplace_purpose_and_language(pool):
    pool.script([Resp(text="<html>home</html>"), Resp(text="us")], [Resp(text="<html>home</html>"), Resp(text="de")],
                [Resp(text="<html>home</html>"), Resp(text="de-en")])
    assert fetch.page("US", "/x", locate=False) == "us"
    assert fetch.page("DE", "/x", locate=False) == "de"
    assert fetch.page("DE", "/x", locate=False, language="en_GB") == "de-en"
    assert [s.key for s in pool.minted] == [("US", "page", "en_US"), ("DE", "page", "de_DE"), ("DE", "page", "en_GB")]
    assert pool.left(pool.minted[0]) == fetch.config.AMAZON_SESSION_USES - 1


# ---- the gateway exit (config.AMAZON_EGRESS = "gateway") --------------------------------------------

_note_failure = fetch._note_failure          # the real one (the `pool` fixture stubs it)


@pytest.fixture
def tiers(monkeypatch):
    """_proxy_for / _note_failure with fake exits and a clean ledger."""
    clock = [1000.0]
    monkeypatch.setattr(fetch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(fetch.config, "AMAZON_EGRESS", "gateway")
    monkeypatch.setattr(fetch.config, "AMAZON_GATEWAY_EXITS", {"US": "gateway", "DE": "gateway"})
    monkeypatch.setattr(fetch.config, "AMAZON_PROXY_COUNTRY", None)
    monkeypatch.setattr(fetch.config, "amazon_datacenter_proxy", lambda: "http://dc")
    monkeypatch.setattr(fetch.config, "amazon_fallback_proxy", lambda country: f"http://res-{country.lower()}")
    monkeypatch.setattr(fetch.config, "amazon_country_proxy", lambda country: f"http://pin-{country.lower()}")
    for ledger in ("_dc_failures", "_gateway_failures", "_gateway_paused"):
        monkeypatch.setattr(fetch, ledger, {})
    monkeypatch.setattr(fetch, "_residential", set())
    return clock


def _exit_of(country):
    return fetch._proxy_for(sites.site(country))


def _failed(country, egress):
    _note_failure(SimpleNamespace(site=sites.site(country), egress=egress), "captcha")


@hosted_only
def test_gateway_egress_rides_each_listed_marketplaces_own_gateway_exit(tiers):
    assert _exit_of("US") == ("gateway", "gateway") and _exit_of("DE") == ("gateway", "gateway")
    assert _exit_of("FR") == ("http://res-fr", "residential")       # not listed: the residential tier behind the gateway
    assert _exit_of("JP") == ("http://pin-jp", "residential")       # a pinned storefront that is not listed
    fetch.config.AMAZON_GATEWAY_EXITS = {"US": "gateway", "FR": "gateway:fr", "JP": "gateway:jp", "NL": "gateway:de"}
    assert _exit_of("FR") == ("gateway:fr", "gateway")                      # its own country's gateway
    assert _exit_of("NL") == ("gateway:de", "gateway")                      # a neighbour's
    assert _exit_of("JP") == ("gateway:jp", "gateway")                      # a pinned storefront rides it when listed
    _failed("JP", "gateway")
    _failed("JP", "gateway")
    assert _exit_of("JP") == ("http://pin-jp", "residential")       # ... and falls back to its pinned exit
    fetch.config.AMAZON_PROXY_COUNTRY = "de"                        # the emergency override beats the gateway
    assert _exit_of("US") == ("http://pin-de", "residential")
    fetch.config.AMAZON_PROXY_COUNTRY = None
    fetch.config.AMAZON_EGRESS = "datacenter"                       # the old knob value: nothing changed
    assert _exit_of("US") == ("http://dc", "datacenter") and _exit_of("JP") == ("http://pin-jp", "residential")


@hosted_only
def test_gateway_failures_pause_it_for_that_marketplace_then_it_is_tried_again(tiers):
    clock = tiers
    _failed("DE", "gateway")
    assert _exit_of("DE") == ("gateway", "gateway")                         # one failure is not a pattern
    clock[0] += fetch.config.AMAZON_GATEWAY_WINDOW + 1
    _failed("DE", "gateway")                                            # the first one is out of the window
    assert _exit_of("DE") == ("gateway", "gateway")
    clock[0] += 5
    _failed("DE", "gateway")
    assert _exit_of("DE") == ("http://res-de", "residential")       # two inside the window: residential exits, no datacenter
    assert _exit_of("US") == ("gateway", "gateway")                         # per marketplace
    _failed("DE", "residential")
    _failed("DE", "residential")
    assert fetch._dc_failures == {} and not fetch._residential     # ... for the pause only: nothing moves for good
    clock[0] += fetch.config.AMAZON_GATEWAY_PAUSE + 1
    assert _exit_of("DE") == ("gateway", "gateway")                         # the pause is over


@hosted_only
def test_gateway_session_keeps_cookies_in_the_gateways_own_jar():
    """A session on "gateway" holds an exit_gateway.Session (no curl jar): the
    seeded cookies, the locale re-assert and the snapshot handed to the data
    host's session all go through cookie_list / set_cookie."""
    sess = fetch._Session(sites.site("DE"), "gateway", egress="gateway")
    try:
        assert sess.gateway and getattr(sess.curl, "via_exit_gateway", False)
        assert ("i18n-prefs", "EUR", ".amazon.de", "/") in sess.cookie_list()
        assert ("lc-acbde", "de_DE", ".amazon.de", "/") in sess.cookie_list()
        # Amazon rewrites the locale on the dot-domain and sets a host-only copy
        sess.curl.cookies.set("lc-acbde", "en_GB", ".amazon.de")
        sess.curl.cookies.set("lc-acbde", "en_GB", "www.amazon.de")
        sess.curl.cookies.set("session-id", "SID", ".amazon.de")
        sess.keep_language()
        assert {value for name, value, _, _ in sess.cookie_list() if name == "lc-acbde"} == {"de_DE"}
        assert sess.curl.cookies.header_for("www.amazon.de").count("lc-acbde=de_DE") == 2
        # the snapshot's dot-domain cookies reach data.amazon.de on another gateway session
        data = fetch._Session(sites.site("DE"), "gateway", http1=True, egress="gateway")
        for name, value, domain, path in sess.snapshot_cookies():
            data.set_cookie(name, value, domain, path)
        assert "session-id=SID" in data.curl.cookies.header_for("data.amazon.de")
        assert "lc-acbde=de_DE" in data.curl.cookies.header_for("data.amazon.de")
        data.close()
        assert not fetch.is_fallback_render(sess, Resp(text="<html>" + "x" * 60_000))    # session-id is in the jar
        sess.curl.cookies.clear()
        assert fetch.is_fallback_render(sess, Resp(text="<html>" + "x" * 60_000))
    finally:
        sess.close()


# ---- uploads (search by image) --------------------------------------------------------------

@hosted_only
def test_upload_sessions_never_ride_the_gateway(tiers):
    assert _exit_of("US") == ("gateway", "gateway")
    assert fetch._proxy_for(sites.site("US"), gateway=False) == ("http://res-us", "residential")
    assert fetch._proxy_for(sites.site("JP"), gateway=False) == ("http://pin-jp", "residential")


def test_upload_is_multipart_on_its_own_session_with_the_page_cookies(pool, monkeypatch):
    made = []
    real = fetch._multipart
    monkeypatch.setattr(fetch, "_multipart", lambda files: made.append(files) or real(files))
    pool.script([Resp(text='{"searchResults": []}')])
    part = ("explore-looks.jpg", "explore-looks.jpg", "image/jpeg", b"\xff\xd8\xff jpeg")
    resp = fetch.upload("US", "/stylesnap/upload", [part], params={"stylesnapToken": "T"},
                        cookies=[("session-id", "S1", None, None)])
    assert resp.text == '{"searchResults": []}' and made == [[part]]
    sess = pool.minted[0]
    assert sess.key == ("US", "upload", "en_US") and not sess.warmed           # no homepage warm-up
    assert sess.curl.calls == [("POST", "https://www.amazon.com/stylesnap/upload")]
    assert any(c.name == "session-id" and c.value == "S1" and c.domain == ".amazon.com" for c in sess.curl.cookies.jar)


def test_a_failed_upload_stays_out_of_the_marketplaces_failure_ledger(pool, monkeypatch):
    """An upload session is off the gateway by choice: its failures say
    nothing about the exit the marketplace's pages ride."""
    noted = []
    monkeypatch.setattr(fetch, "_note_failure", lambda sess, reason: noted.append((sess.key[1], reason)))
    part = ("explore-looks.jpg", "explore-looks.jpg", "image/jpeg", b"\xff\xd8\xff jpeg")
    pool.script([Resp(text=CAPTCHA)])
    with pytest.raises(fetch.AmazonBlocked):
        fetch.upload("US", "/stylesnap/upload", [part])
    pool.script([])                                         # no scripted answer: the send raises (a transport error)
    with pytest.raises(fetch.AmazonUpstreamError):
        fetch.upload("US", "/stylesnap/upload", [part])
    assert noted == [] and all(sess.dead for sess in pool.minted)       # replaced, not counted
    pool.script([Resp(text="<html>home</html>"), Resp(text=CAPTCHA)])
    with pytest.raises(fetch.AmazonBlocked):
        fetch.page("US", "/dp/B000", locate=False)
    assert noted == [("page", "captcha")]                   # a page failure counts as before


# ---- the checkpoint page ---------------------------------------------------------------------------

def _fixture(name):
    import gzip
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", name + ".gz")
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return f.read()


CHECKPOINT = _fixture("us_checkpoint.html")
HOME = "<html>home</html>"


def test_the_checkpoint_page_is_a_block_and_real_pages_are_not():
    assert fetch.is_checkpoint(CHECKPOINT)
    assert fetch._blocked_reason(Resp(text=CHECKPOINT)) == fetch.CHECKPOINT_REASON
    # the page it stood in for, the old click-through (its own handling) and a search page
    for name in ("dp_B00939I7EK.html", "dp_B0FQFB8FMG_no_featured_offer.html", "de_click_through.html",
                 "search_laptop_p2.html"):
        assert not fetch.is_checkpoint(_fixture(name)), name
    assert fetch._blocked_reason(Resp(text=_fixture("dp_B00939I7EK.html"))) is None


def test_a_checkpoint_page_sends_the_call_to_fresh_sessions_at_once(pool, monkeypatch):
    """A marked session is retired and the call rides the next one with no
    back-off and nothing written to the exit ledger, on the checkpoint
    page's own budget: the fixture's BLOCK_RETRIES = 1 would end the call
    at the first captcha. The check on a warm-up counts the same."""
    noted, slept = [], []
    monkeypatch.setattr(fetch, "_note_failure", lambda sess, reason: noted.append(reason))
    monkeypatch.setattr(fetch.time, "sleep", slept.append)
    pool.script([Resp(text=HOME), Resp(text=CHECKPOINT)],             # session 1: the product answers the check
                [Resp(text=CHECKPOINT)],                               # session 2: its homepage warm-up does
                [Resp(text=HOME), Resp(text="<html>product</html>")])
    assert fetch.page("US", "/dp/B000", locate=False) == "<html>product</html>"
    first, second, third = pool.minted
    assert first.dead and first.closed and second.dead and second.closed
    assert not third.dead and pool.stats(third.key)["idle"] == 1
    assert noted == [] and slept == []


def test_a_checkpoint_page_on_every_session_ends_as_a_block_never_as_a_missing_page(pool):
    pool.script(*([Resp(text=HOME), Resp(text=CHECKPOINT)] for _ in range(fetch.CHECKPOINT_SESSIONS + 2)))
    with pytest.raises(fetch.AmazonBlocked, match="checkpoint page on 6 sessions"):
        fetch.page("US", "/dp/B000", locate=False)
    assert len(pool.minted) == fetch.CHECKPOINT_SESSIONS == 6 and all(sess.dead for sess in pool.minted)
    # a marketplace that is not on the gateway has no tier to move to: every session is of the same key
    assert {sess.key for sess in pool.minted} == {("US", "page", "en_US")}


def test_after_three_checkpoint_pages_on_the_gateway_the_call_moves_to_the_tier_behind_it(pool):
    """The fourth session of the call is minted off the gateway and pooled
    under its own key; the call after it starts on the gateway again."""
    pool.egress_of = lambda key: "residential" if fetch.OFF_GATEWAY in key else "gateway"
    pool.script(*([Resp(text=HOME), Resp(text=CHECKPOINT)] for _ in range(fetch.CHECKPOINT_GATEWAY_SESSIONS)),
                [Resp(text=HOME), Resp(text="<html>product</html>")])
    assert fetch.page("US", "/dp/B000", locate=False) == "<html>product</html>"
    assert fetch.CHECKPOINT_GATEWAY_SESSIONS == 3
    assert [sess.egress for sess in pool.minted] == ["gateway"] * 3 + ["residential"]
    moved = pool.minted[3]
    assert moved.key == ("US", "page", "en_US", fetch.OFF_GATEWAY) and pool.stats(moved.key)["idle"] == 1
    assert pool.stats(("US", "page", "en_US"))["idle"] == 0
    assert fetch.page_cookies("US") == moved.cookie_snapshot           # the session the call ended on
    fetch.drop_session("US")                                           # ... and the one a title-less page retires
    assert moved.closed
    pool.script([Resp(text=HOME), Resp(text="<html>next</html>")])
    assert fetch.page("US", "/dp/B001", locate=False) == "<html>next</html>" and pool.minted[4].egress == "gateway"


def test_an_off_gateway_key_mints_on_the_tier_behind_the_gateway(monkeypatch):
    asked = []
    monkeypatch.setattr(fetch, "_proxy_for", lambda site, gateway=True: asked.append(gateway) or (None, "direct"))
    for key in (fetch._key("US"), fetch._key("US", off_gateway=True), fetch._key("US", "upload")):
        fetch._mint(key).close()
    assert asked == [True, False, False]


def test_other_blocks_keep_their_own_budget_beside_the_checkpoint_pages(pool, monkeypatch):
    """Checkpoint pages spend nothing of BLOCK_RETRIES: a captcha after two
    of them is still the call's first block (counted, as before)."""
    noted = []
    monkeypatch.setattr(fetch, "_note_failure", lambda sess, reason: noted.append(reason))
    monkeypatch.setattr(fetch, "BLOCK_RETRIES", 2)
    pool.script([Resp(text=HOME), Resp(text=CHECKPOINT)], [Resp(text=HOME), Resp(text=CHECKPOINT)],
                [Resp(text=HOME), Resp(text=CAPTCHA)], [Resp(text=HOME), Resp(text="<html>product</html>")])
    assert fetch.page("US", "/dp/B000", locate=False) == "<html>product</html>"
    assert noted == ["captcha"] and len(pool.minted) == 4


# ---- products._product_data: a page without a title ------------------------------------------------

FULL_PAGE = '<html><div id="navbar"></div>' + "x" * 100_001 + "</html>"      # products._looks_like_storefront


def _product_pages(monkeypatch, pages):
    from amazon import products
    dropped = []
    queue = list(pages)
    monkeypatch.setattr(products, "_product_page", lambda *a, **kw: queue.pop(0))
    monkeypatch.setattr(products.P, "product_page", lambda html, site: {"title": "Vacuum"} if "productTitle" in html else {})
    monkeypatch.setattr(products.fetch, "drop_session", lambda *a, **kw: dropped.append(a))
    return products, dropped, queue


def test_a_full_page_without_a_title_is_rendered_again_on_a_fresh_session(monkeypatch):
    """Before, a full storefront page with no product title answered "no
    product page" at once, on the session that would serve the next call."""
    products, dropped, queue = _product_pages(monkeypatch, [FULL_PAGE, '<span id="productTitle">Vacuum</span>'])
    html, data = products._product_data("B000", sites.site("US"), None)
    assert data == {"title": "Vacuum"} and "productTitle" in html and len(dropped) == 1 and queue == []


def test_no_title_on_every_session_is_no_product_page_for_a_full_page_and_a_block_for_a_stub(monkeypatch):
    products, dropped, queue = _product_pages(monkeypatch, [FULL_PAGE] * 3)
    with pytest.raises(fetch.AmazonNotFound, match="no product page"):
        products._product_data("B000", sites.site("US"), None)
    assert len(dropped) == products.NO_TITLE_RETRIES == 2 and queue == []
    products, dropped, queue = _product_pages(monkeypatch, ["<html>stub</html>"] * 3)
    with pytest.raises(fetch.AmazonBlocked, match="bot-check"):
        products._product_data("B000", sites.site("US"), None)


# ---- products._product_page: looking for inline reviews -------------------------------------------

def _weblab(treatment):
    return f'<script type="a-state" data-a-state="{{&quot;key&quot;:&quot;cr-weblab-state&quot;}}">{{"e8969f":"{treatment}"}}</script>'


T1_PAGE = "<html>" + _weblab("T1") + "</html>"
C_PAGE = "<html>" + _weblab("C") + '<div data-hook="review">Great</div></html>'
C_NO_REVIEWS = "<html>" + _weblab("C") + "</html>"          # a product nobody has reviewed


@pytest.fixture
def dp_pages(monkeypatch):
    """fetch.page / drop_session fakes for products._product_page: answers
    the queued pages in order and records every fetch and dropped session."""
    from amazon import products
    monkeypatch.setattr(products, "_t1_streak", {})
    state = {"queue": [], "fetched": 0, "dropped": 0}

    def page(*a, **kw):
        state["fetched"] += 1
        return state["queue"].pop(0)
    monkeypatch.setattr(products.fetch, "page", page)
    monkeypatch.setattr(products.fetch, "drop_session", lambda *a, **kw: state.__setitem__("dropped", state["dropped"] + 1))

    def load(pages, attempts, country="US"):
        state.update(queue=list(pages), fetched=0, dropped=0)
        html = products._product_page("B000", sites.site(country), None, want_reviews=True, attempts=attempts)
        return html, state["fetched"], state["dropped"]
    return products, load


def test_a_t1_page_is_fetched_again_on_a_fresh_session_until_one_has_reviews(dp_pages):
    products, load = dp_pages
    assert load([T1_PAGE, T1_PAGE, C_PAGE], attempts=5) == (C_PAGE, 3, 2)
    assert products._t1_streak["US"] == 0


def test_a_page_that_is_not_t1_is_final(dp_pages):
    """A product without reviews was fetched again on the same session,
    every attempt, and rendered the same page each time."""
    _, load = dp_pages
    assert load([C_NO_REVIEWS] * 5, attempts=5) == (C_NO_REVIEWS, 1, 0)
    assert load(["<html>no reviews block</html>"] * 5, attempts=5)[1:] == (1, 0)


def test_a_marketplace_that_serves_only_t1_stops_spending_fetches_on_reviews(dp_pages):
    """amazon.com, 11 Dec 2026: every signed-out session is T1, so each
    reviews call loaded its page five times and each details call twice."""
    products, load = dp_pages
    assert load([T1_PAGE] * 5, attempts=5)[1:] == (5, 4)            # streak 4: the last page's session is kept, not counted
    assert load([T1_PAGE] * 5, attempts=5)[1:] == (4, 3)            # 8 = REVIEWS_HIDDEN_STREAK: no more re-fetches
    assert products.reviews_hidden("US") and not products.reviews_hidden("GB")
    assert load([T1_PAGE] * 5, attempts=5)[1:] == (1, 0)
    assert load([T1_PAGE] * 2, attempts=2)[1:] == (1, 0)
    assert load([T1_PAGE] * 5, attempts=5, country="GB")[1:] == (5, 4)     # other marketplaces keep looking
    # a session that renders reviews again ends it
    assert load([C_PAGE], attempts=5) == (C_PAGE, 1, 0)
    assert not products.reviews_hidden("US")
    assert load([T1_PAGE, C_PAGE], attempts=5) == (C_PAGE, 2, 1)


def test_the_session_a_calls_last_look_keeps_is_counted_once(dp_pages):
    """A call's last T1 page keeps its session, and the next call's first
    page rides it again: counted on both, a details call (two looks) added
    two to the streak for every fresh session it drew, and a marketplace
    with half its sessions in C was taken for one that hides reviews after 5
    T1 sessions in a row, not 8."""
    products, load = dp_pages
    for streak in range(1, products.REVIEWS_HIDDEN_STREAK):
        assert load([T1_PAGE] * 2, attempts=2)[1:] == (2, 1)
        assert products._t1_streak["US"] == streak and not products.reviews_hidden("US")
    assert load([T1_PAGE] * 2, attempts=2)[1:] == (1, 0) and products.reviews_hidden("US")
    # a last look that has reviews still starts the count again
    products._t1_streak["US"] = 3
    assert load([T1_PAGE, C_PAGE], attempts=2) == (C_PAGE, 2, 1) and products._t1_streak["US"] == 0


def test_pages_fetched_without_wanting_reviews_are_not_counted(dp_pages, monkeypatch):
    products, _ = dp_pages
    monkeypatch.setattr(products.fetch, "page", lambda *a, **kw: T1_PAGE)
    for _ in range(products.REVIEWS_HIDDEN_STREAK + 1):
        products._product_page("B000", sites.site("US"), None)
    assert not products.reviews_hidden("US")
