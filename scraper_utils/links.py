"""Link helpers: what a landing link says about the business behind it, and changing a link's query."""
import re
from urllib.parse import parse_qsl, urlencode, urlparse

# Sites a business has a profile on, not a website of its own (matched with their subdomains).
SOCIAL_SITES = ("facebook.com", "fb.com", "fb.me", "fb.watch", "instagram.com", "messenger.com", "m.me", "whatsapp.com",
                "wa.me", "threads.net", "threads.com", "tiktok.com", "youtube.com", "youtu.be", "twitter.com", "x.com",
                "linkedin.com", "pinterest.com", "snapchat.com", "t.me", "telegram.me", "discord.gg", "discord.com",
                "twitch.tv", "spotify.com", "soundcloud.com")

# App stores and map listings: a page about the business on someone else's site.
STORE_SITES = ("apps.apple.com", "itunes.apple.com", "play.google.com", "apps.microsoft.com", "appgallery.huawei.com",
               "galaxystore.samsung.com", "chromewebstore.google.com", "maps.app.goo.gl", "maps.google.com", "g.page")

# Click trackers, link shorteners and form hosts a landing link may point at.
TRACKER_SITES = ("doubleclick.net", "googleadservices.com", "googlesyndication.com", "bit.ly", "t.co", "tinyurl.com",
                 "lnk.to", "linktr.ee", "onelink.me", "appsflyer.com", "adjust.com", "app.link", "branch.io",
                 "smart.link", "goo.gl", "ow.ly", "rebrand.ly", "is.gd", "cutt.ly", "shorturl.at", "page.link",
                 "sng.link", "go.link", "kochava.com", "singular.net", "forms.gle", "docs.google.com", "typeform.com")

# Everything above: the default of website_of().
NOT_A_WEBSITE = SOCIAL_SITES + STORE_SITES + TRACKER_SITES

_HOST_RE = re.compile(r"[a-z0-9.-]+\.[a-z]{2,}")


def website_of(link, not_own=NOT_A_WEBSITE):
    """The business's own website behind a landing link or a display link:
    'https://secure.shop.com/p/1?utm=x' -> 'https://secure.shop.com', 'SHOP.COM' -> 'https://shop.com'.
    None for a link into one of the `not_own` sites or their subdomains (by default a social network, an app
    store, a map listing, a click tracker, a link shortener, a form host), for None and for a text that is no link."""
    if not isinstance(link, str) or not link.strip():
        return None
    link = link.strip()
    if " " in link:
        return None
    try:
        parsed = urlparse(link if "://" in link else "https://" + link)
        host = (parsed.hostname or "").lower()
    except ValueError:
        return None
    if parsed.scheme not in ("http", "https") or not _HOST_RE.fullmatch(host):
        return None
    bare = host[4:] if host.startswith("www.") else host
    if any(bare == site or bare.endswith("." + site) for site in not_own):
        return None
    return f"{parsed.scheme}://{host}"


def with_params(link, **params):
    """The link with these query params set ('page=3'): one it has is replaced where it stands, a new one goes
    last, one set to None is taken out; everything else of the link stays as it is. No link (None, '') is
    returned as it came."""
    if not link:
        return link
    parsed = urlparse(link)
    new = {name: value for name, value in params.items() if value is not None}
    query = []
    for name, value in parse_qsl(parsed.query, keep_blank_values=True):
        if name not in params:
            query.append((name, value))
        elif name in new:
            query.append((name, new.pop(name)))
    return parsed._replace(query=urlencode(query + list(new.items()))).geturl()
