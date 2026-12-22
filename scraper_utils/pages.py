"""Reading a fetched page: its title, the data its scripts assign, and whether it is a challenge page."""
import html
import json
import re

_TITLE_RE = re.compile(r"<title>([^<]*)</title>", re.I)

# Text that only a Cloudflare challenge page carries (matched in lower case).
CF_MARKERS = ("just a moment", "challenge-error-text", "cf-chl", "challenge-platform", "attention required")


def page_title(text):
    """The page's <title>, trimmed; '' when there is none."""
    match = _TITLE_RE.search(text or "")
    return match.group(1).strip() if match else ""


def is_challenged(status, headers, text):
    """True for a Cloudflare challenge: the cf-mitigated header, or a 403 / 429
    / 503 whose body carries a challenge marker."""
    if (headers or {}).get("cf-mitigated") == "challenge":
        return True
    head = (text or "")[:4000].lower()
    return status in (403, 429, 503) and any(m in head for m in CF_MARKERS)


_UNDEFINED = "undefined"


def assigned_json(text, name):
    """The JSON value a page's script assigns to `name`
    (`window.__INITIAL_DATA__ = {...};` -> the dict), read from the first
    place the page writes `name =`. A bare `undefined` inside it (JavaScript,
    not JSON) is read as null. None when the page has no such assignment or
    the value is not JSON."""
    match = re.search(re.escape(name) + r"\s*=\s*(?=[\[{])", text or "")
    if not match:
        return None
    body = text[match.end():]
    decoder = json.JSONDecoder()
    for _ in range(1000):                       # one pass per `undefined` in the value
        try:
            return decoder.raw_decode(body)[0]
        except json.JSONDecodeError as e:
            if body[e.pos:e.pos + len(_UNDEFINED)] != _UNDEFINED:
                return None
            body = body[:e.pos] + "null" + body[e.pos + len(_UNDEFINED):]
    return None


def assigned_json_text(text, name):
    """The JSON value a page's script assigns to `name` as a quoted text
    (`window.__DATA__ = "{\\"a\\":1}";` -> {"a": 1}): the text is read
    from the first place the page writes `name = "`, then decoded as JSON
    itself. None when the page has no such assignment, the text does not end,
    or what it holds is not JSON."""
    match = re.search(re.escape(name) + r'\s*=\s*(?=")', text or "")
    if not match:
        return None
    decoder = json.JSONDecoder()
    try:
        inner = decoder.raw_decode(text[match.end():])[0]
        return json.loads(inner)
    except (json.JSONDecodeError, TypeError):
        return None


def assigned_json_any(text, name):
    """assigned_json(), for a page that writes `name =` more than once: the
    value of the first assignment that is JSON (a page may first write a
    JavaScript literal such as `name = {id: 1};`, then the full JSON). None
    when no assignment of `name` holds JSON."""
    decoder = json.JSONDecoder()
    for match in re.finditer(re.escape(name) + r"\s*=\s*(?=[\[{])", text or ""):
        try:
            return decoder.raw_decode(text, match.end())[0]
        except json.JSONDecodeError:
            continue
    return None


_JS_ESCAPES = {"n": "\n", "r": "\r", "t": "\t", "b": "\b", "f": "\f", "v": "\v", "0": "\0"}
# JavaScript writes a character beyond U+FFFF as two \uXXXX escapes (its two UTF-16 halves).
_SURROGATE_PAIR = re.compile("[\ud800-\udbff][\udc00-\udfff]")


def _joined_pair(match):
    high, low = match.group()
    return chr(0x10000 + ((ord(high) - 0xD800) << 10) + (ord(low) - 0xDC00))


def _js_string(text, start):
    """The text of the JavaScript string literal that opens at text[start]
    (a ' or a "), with its escapes read. None when it does not end."""
    quote, out, i, n = text[start], [], start + 1, len(text)
    while i < n:
        ch = text[i]
        if ch == quote:
            # the two halves of one character become that character: left as two, the text
            # cannot be written as UTF-8
            return _SURROGATE_PAIR.sub(_joined_pair, "".join(out))
        if ch == "\\" and i + 1 < n:
            nxt = text[i + 1]
            try:
                if nxt == "u" and text[i + 2:i + 3] == "{":
                    end = text.index("}", i + 3)
                    out.append(chr(int(text[i + 3:end], 16)))
                    i = end + 1
                    continue
                if nxt == "u":
                    out.append(chr(int(text[i + 2:i + 6], 16)))
                    i += 6
                    continue
                if nxt == "x":
                    out.append(chr(int(text[i + 2:i + 4], 16)))
                    i += 4
                    continue
            except ValueError:
                return None
            out.append(_JS_ESCAPES.get(nxt, nxt))
            i += 2
            continue
        if ch == "\n":
            return None
        out.append(ch)
        i += 1
    return None


def assigned_js_string_json(text, name):
    """The JSON value a page's script assigns to `name` inside a JavaScript
    string literal, single or double quoted, bare or wrapped in JSON.parse:
    `window.data = '[{"a":1}]';` and `window.state=JSON.parse('{"a":"it\\'s"}')`
    -> the list / the dict. The literal's own escapes are read first, then
    the text is decoded as JSON. Read from the first such assignment that
    decodes; None when the page has none."""
    pattern = re.escape(name) + r"\s*=\s*(?:JSON\.parse\(\s*)?(?=['\"])"
    for match in re.finditer(pattern, text or ""):
        inner = _js_string(text, match.end())
        if inner is None:
            continue
        try:
            return json.loads(inner)
        except json.JSONDecodeError:
            continue
    return None


_ICE_MARK = "window.__ICE_APP_CONTEXT__ || {};var b = "


def ice_app_context(text):
    """The app context a server-rendered ice.js page carries (the object its
    inline script merges into `window.__ICE_APP_CONTEXT__`): a dict with
    `loaderData` ({route id: {"data": ...}}), `routePath` and `renderMode`.
    None when the page has no such script or the object is not JSON."""
    start = (text or "").find(_ICE_MARK)
    if start < 0:
        return None
    try:
        value = json.JSONDecoder().raw_decode(text, start + len(_ICE_MARK))[0]
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


_INERTIA_RE = re.compile(r'\sdata-page="([^"]*)"')


def inertia_page(text):
    """The page object an Inertia.js page carries in the `data-page` attribute
    of its root element (`<div id="app" data-page="{&quot;component&quot;:...}">`):
    a dict with `component`, `props`, `url` and `version`. None when the page
    has no such attribute, or what it holds is not a JSON object."""
    match = _INERTIA_RE.search(text or "")
    if not match:
        return None
    try:
        value = json.loads(html.unescape(match.group(1)))
    except (json.JSONDecodeError, TypeError):
        return None
    return value if isinstance(value, dict) else None


_NEXT_DATA_RE = re.compile(r'<script\b[^>]*\bid=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>', re.S | re.I)


def next_data(text):
    """The data a Next.js pages-router page carries in its
    `<script id="__NEXT_DATA__" type="application/json">` element: a dict with
    `props`, `page`, `query` and `buildId`. None when the page has no such
    script, or what it holds is not a JSON object."""
    match = _NEXT_DATA_RE.search(text or "")
    if not match:
        return None
    try:
        value = json.loads(match.group(1))
    except (json.JSONDecodeError, TypeError):
        return None
    return value if isinstance(value, dict) else None
