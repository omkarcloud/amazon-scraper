"""Offline tests for scraper_utils.links."""
from scraper_utils.links import NOT_A_WEBSITE, website_of, with_params


def test_website_of_keeps_the_host_and_drops_the_rest():
    assert website_of("https://secure.shop.com/p/1?utm=x") == "https://secure.shop.com"
    assert website_of("http://www.olemex.com/product-locator/") == "http://www.olemex.com"
    assert website_of("SHOP.COM") == "https://shop.com"
    assert website_of("  https://www.nike.com/de/w/black-friday-2phlm?cp=1  ") == "https://www.nike.com"


def test_website_of_passes_over_sites_that_are_not_the_business_own():
    for link in ("https://www.tiktok.com/share/user/6718058560293618689?source=ad_review",
                 "https://maps.app.goo.gl/GuzMRKWdfUJhqJ3t7", "https://open.spotify.com/track/0a5q",
                 "https://apps.apple.com/us/app/x/id1", "https://play.google.com/store/apps/details?id=a.b",
                 "https://bit.ly/3abc", "https://m.facebook.com/somepage", "https://wa.me/4915100000"):
        assert website_of(link) is None, link


def test_website_of_junk_is_none():
    for junk in (None, "", "   ", 5, "not a link", "ftp://files.example.com/x", "https://localhost/x", "https://[bad"):
        assert website_of(junk) is None, junk


def test_website_of_takes_the_callers_own_list():
    assert website_of("https://open.spotify.com/track/1", not_own=()) == "https://open.spotify.com"
    assert website_of("https://shop.example.com", not_own=("example.com",)) is None
    assert "tiktok.com" in NOT_A_WEBSITE


def test_with_params_sets_replaces_and_removes():
    link = "https://www.example.co.uk/find.html?area=REGION%5E1036&page=2&q="
    assert with_params(link, page=3) == "https://www.example.co.uk/find.html?area=REGION%5E1036&page=3&q="
    assert with_params(link, sort="new") == link + "&sort=new"
    assert with_params(link, page=None) == "https://www.example.co.uk/find.html?area=REGION%5E1036&q="
    assert with_params("https://example.com/a.html", page=2) == "https://example.com/a.html?page=2"
    assert with_params("https://example.com/a.html#top", page=2) == "https://example.com/a.html?page=2#top"
    assert with_params(link) == link
    assert with_params("https://example.com/?p=1&p=2", p=5) == "https://example.com/?p=5"
    assert with_params(None, page=2) is None          # was b'': urlparse(None) answers bytes
    assert with_params("", page=2) == ""
