"""The pod-wide cap on product pages read at once (shared.fan_out with
product_pages=True) and the id index behind parsers.soup()."""
import threading
import time

import pytest
from bs4 import BeautifulSoup

from amazon import fetch, niche, parsers as P, products, shared, sites


@pytest.fixture
def slots(monkeypatch):
    """A fresh semaphore per test (the module one is shared by the pod)."""
    monkeypatch.setattr(shared, "_page_slots", threading.BoundedSemaphore(shared.PRODUCT_PAGE_SLOTS))


class _Meter:
    """Fake page work that records how many run at once."""

    def __init__(self, seconds=0.05):
        self.seconds, self.now, self.peak = seconds, 0, 0
        self.lock = threading.Lock()

    def __call__(self, item):
        with self.lock:
            self.now += 1
            self.peak = max(self.peak, self.now)
        time.sleep(self.seconds)
        with self.lock:
            self.now -= 1
        return item


def test_no_more_than_ten_product_pages_at_once_across_parallel_calls(slots):
    meter = _Meter()
    results = {}

    def call(n):          # one bulk call: 10 products, 4 at a time
        results[n] = shared.fan_out(meter, list(range(10)), workers=4, product_pages=True)
    calls = [threading.Thread(target=call, args=(n,)) for n in range(8)]
    for t in calls:
        t.start()
    for t in calls:
        t.join()
    assert meter.peak == shared.PRODUCT_PAGE_SLOTS          # 8 calls x 4 workers wanted 32
    assert all(results[n] == list(range(10)) for n in range(8))      # every one waited its turn and was read


def test_fan_out_without_product_pages_takes_no_slot(slots, monkeypatch):
    monkeypatch.setattr(shared, "_page_slots", threading.BoundedSemaphore(1))
    shared._page_slots.acquire()                            # the pod is full
    assert shared.fan_out(lambda x: x * 2, [1, 2, 3]) == [2, 4, 6]


def test_a_failed_item_frees_its_slot(slots):
    def boom(item):
        raise fetch.AmazonUpstreamError(f"page {item}")
    out = shared.fan_out(boom, list(range(25)), workers=4, product_pages=True)
    assert all(isinstance(e, fetch.AmazonUpstreamError) for e in out)
    assert shared._page_slots._value == shared.PRODUCT_PAGE_SLOTS


def test_an_item_still_waiting_at_the_deadline_is_busy_not_late(slots, monkeypatch):
    monkeypatch.setattr(shared, "PAGE_SLOT_WAIT_S", 0.2)
    for _ in range(shared.PRODUCT_PAGE_SLOTS):              # other calls hold every slot
        shared._page_slots.acquire()
    t = time.monotonic()
    out = shared.fan_out(lambda x: x, [1, 2, 3], workers=4, product_pages=True)
    assert time.monotonic() - t < 1
    assert all(isinstance(e, fetch.AmazonBusy) for e in out)


def test_the_deadline_counts_from_the_start_of_the_call(slots, monkeypatch):
    monkeypatch.setattr(shared, "PAGE_SLOT_WAIT_S", 30)
    for _ in range(shared.PRODUCT_PAGE_SLOTS):
        shared._page_slots.acquire()
    t = time.monotonic()
    out = shared.fan_out(lambda x: x, [1], product_pages=True, started=time.monotonic() - 30)
    assert time.monotonic() - t < 0.5 and isinstance(out[0], fetch.AmazonBusy)


def test_nothing_starts_past_the_deadline_even_with_a_free_slot(slots):
    # the limit is on the call's time, not on the wait: a row begun past it
    # (the call's own earlier rows were slow) would outlive the caller
    ran = []
    out = shared.fan_out(ran.append, [1, 2], product_pages=True,
                         started=time.monotonic() - shared.PAGE_SLOT_WAIT_S - 1)
    assert ran == [] and all(isinstance(e, fetch.AmazonBusy) for e in out)
    assert shared._page_slots._value == shared.PRODUCT_PAGE_SLOTS


def _fake_product(monkeypatch, wait=0.0):
    def data(asin, site, locale, postal_code=None, **kw):
        time.sleep(wait)
        return "<html></html>", {"title": f"Product {asin}", "asin": asin, "price": {"amount": 9.99}}
    monkeypatch.setattr(products, "_product_data", data)


def test_bulk_answers_503_when_no_product_got_a_slot(slots, monkeypatch):
    _fake_product(monkeypatch)
    monkeypatch.setattr(shared, "PAGE_SLOT_WAIT_S", 0.1)
    for _ in range(shared.PRODUCT_PAGE_SLOTS):
        shared._page_slots.acquire()
    with pytest.raises(fetch.AmazonBusy) as err:
        products.bulk(["B000000001", "B000000002"], "US")
    assert err.value.retry_after == 5


def test_bulk_keeps_the_rows_it_read_when_later_ones_got_no_slot(slots, monkeypatch):
    _fake_product(monkeypatch, wait=0.3)
    monkeypatch.setattr(shared, "PAGE_SLOT_WAIT_S", 0.15)
    for _ in range(shared.PRODUCT_PAGE_SLOTS - 1):          # one slot left for this call
        shared._page_slots.acquire()
    out = products.bulk([f"B00000000{i}" for i in range(3)], "US")
    read = [row for row in out["products"] if "error" not in row]
    busy = [row for row in out["products"] if "error" in row]
    assert len(read) == 1 and len(busy) == 2 and "busy" in busy[0]["error"]


def test_bulk_and_niche_share_the_ten_slots(slots, monkeypatch):
    meter = _Meter(0.05)

    def data(asin, site, locale, postal_code=None, **kw):
        meter(asin)
        return "<html></html>", {"title": "x", "asin": asin, "price": {"amount": 1.0}}
    monkeypatch.setattr(products, "_product_data", data)
    asins = [f"B00000000{i}" for i in range(10)]
    site = sites.site("US")
    threads = [threading.Thread(target=products.bulk, args=(asins, "US")) for _ in range(3)]
    threads += [threading.Thread(target=niche._rows, args=(asins, site, None, "US", None)) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert meter.peak == shared.PRODUCT_PAGE_SLOTS


# ---- parsers.soup: the id index answers as soupsieve does ----------------------------------

_HTML = """<html><body>
<div class="a"><div id="x"><span class="b">1</span></div></div>
<div id="y"><div class="a"><span class="b">2</span></div><p>3</p><span class="b">4</span></div>
<div id="dup"><i>5</i></div><div id="dup"><i>6</i><div id="dup"><i>7</i></div></div>
<p id="z">8</p><span class="s">9</span>
</body></html>"""

SELECTORS = [
    "#x", "#x span", "#x .a .b",            # .a is outside #x: soupsieve finds nothing; :scope must keep it so
    "#y .a .b", "#y > span", "#y > .a > span", "#y p", "#nope", "#nope span",
    "#y .b, #x .b", "#z, #x", "#dup i", "#dup > i", "#dup",
    "#z ~ span", "#z + span",               # sibling combinators: soupsieve
    "#y span:not(.zz)", "#y [class=b]", "div#y span", ".a .b", "span",
]


@pytest.mark.parametrize("selector", SELECTORS)
def test_indexed_select_matches_soupsieve(selector):
    stock, indexed = BeautifulSoup(_HTML, "lxml"), P.soup(_HTML)
    assert [str(el) for el in indexed.select(selector)] == [str(el) for el in stock.select(selector)]
    assert str(indexed.select_one(selector)) == str(stock.select_one(selector))
    assert [str(el) for el in indexed.select(selector, limit=1)] == [str(el) for el in stock.select(selector, limit=1)]


def test_selectors_the_index_does_not_answer_go_to_soupsieve():
    doc = P.soup(_HTML)
    for selector in ("#z ~ span", "#z + span", "div#y span", "#y span:not(.zz)", ".a .b", "#y > ", "#a\\:b"):
        assert doc._by_id(selector) is None
    assert doc._by_id("#y .b, #x .b") is not None
