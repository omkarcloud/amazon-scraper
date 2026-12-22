"""pages.assigned_json and sessions.chrome_user_agent."""
import json
import re

from scraper_utils import pages, sessions


def test_assigned_json_reads_the_object_a_script_assigns():
    html = '<script>window.__INITIAL_DATA__ ={"a":{"b":[1,2]},"c":"x=1"};window.__OTHER__ = {"z":1};</script>'
    assert pages.assigned_json(html, "window.__INITIAL_DATA__") == {"a": {"b": [1, 2]}, "c": "x=1"}
    assert pages.assigned_json(html, "__OTHER__") == {"z": 1}


def test_assigned_json_reads_undefined_as_null():
    html = 'window.__S__ = {"a":undefined,"b":[undefined,1],"c":"undefined stays text","d":{"e":undefined}};'
    assert pages.assigned_json(html, "window.__S__") == {"a": None, "b": [None, 1], "c": "undefined stays text",
                                                         "d": {"e": None}}


def test_assigned_json_reads_a_list():
    assert pages.assigned_json("var rows = [1, {\"a\": 2}] ;", "rows") == [1, {"a": 2}]


def test_assigned_json_is_none_without_the_assignment_or_for_junk():
    assert pages.assigned_json("<html></html>", "window.__S__") is None
    assert pages.assigned_json(None, "window.__S__") is None
    assert pages.assigned_json("window.__S__ = {broken", "window.__S__") is None
    assert pages.assigned_json("window.__S__ = true;", "window.__S__") is None


def test_chrome_user_agent_names_one_chrome_version():
    ua = sessions.chrome_user_agent()
    assert re.fullmatch(r"Mozilla/5\.0 \(Macintosh; Intel Mac OS X 10_15_7\) AppleWebKit/537\.36 "
                        r"\(KHTML, like Gecko\) Chrome/\d+\.0\.0\.0 Safari/537\.36", ua)


def test_ice_app_context_reads_the_object_the_page_merges():
    html = ('<script>!(function () {var a = window.__ICE_APP_CONTEXT__ || {};var b = '
            '{"loaderData":{"pdp-pc":{"data":{"httpData":{"success":true}}}},"routePath":"/pdp-pc"};'
            'for (var k in a) {b[k] = a[k]}window.__ICE_APP_CONTEXT__=b;})();</script>')
    context = pages.ice_app_context(html)
    assert context["routePath"] == "/pdp-pc"
    assert context["loaderData"]["pdp-pc"]["data"]["httpData"] == {"success": True}


def test_ice_app_context_is_none_without_the_script_or_for_junk():
    assert pages.ice_app_context(None) is None
    assert pages.ice_app_context("<html><body>plain</body></html>") is None
    assert pages.ice_app_context("window.__ICE_APP_CONTEXT__ || {};var b = {broken") is None
    assert pages.ice_app_context("window.__ICE_APP_CONTEXT__ || {};var b = [1, 2];") is None


def test_assigned_json_text_reads_the_json_a_script_assigns_as_a_quoted_text():
    html = ('<script>window.__TRACKING__ = {"userId":null};\n'
            'window.__DEHYDRATED_DATA__ = "{\\"appConfig\\":{\\"locale\\":\\"en-US\\"},\\"rows\\":[1,2],'
            '\\"note\\":\\"a \\\\\\"quoted\\\\\\" word\\"}";</script>')
    assert pages.assigned_json_text(html, "window.__DEHYDRATED_DATA__") == {
        "appConfig": {"locale": "en-US"}, "rows": [1, 2], "note": 'a "quoted" word'}


def test_assigned_json_text_is_none_without_the_assignment_or_for_junk():
    assert pages.assigned_json_text(None, "window.__DATA__") is None
    assert pages.assigned_json_text("<html>plain</html>", "window.__DATA__") is None
    assert pages.assigned_json_text('window.__DATA__ = {"a": 1};', "window.__DATA__") is None      # an object, not a text
    assert pages.assigned_json_text('window.__DATA__ = "not json";', "window.__DATA__") is None
    assert pages.assigned_json_text('window.__DATA__ = "{\\"a\\":1', "window.__DATA__") is None      # the text never ends


def test_inertia_page_reads_the_page_object_of_the_root_element():
    html = ('<body><div id="app" data-page="{&quot;component&quot;:&quot;Products/Show&quot;,&quot;props&quot;:'
            '{&quot;title&quot;:&quot;Tom &amp;amp; Jerry&#39;s&quot;,&quot;rows&quot;:[1,2]},&quot;url&quot;:&quot;/l/a&quot;,'
            '&quot;version&quot;:null}"></div></body>')
    assert pages.inertia_page(html) == {
        "component": "Products/Show", "props": {"title": "Tom &amp; Jerry's", "rows": [1, 2]}, "url": "/l/a", "version": None}


def test_inertia_page_is_none_without_the_attribute_or_for_junk():
    assert pages.inertia_page(None) is None
    assert pages.inertia_page("<html>plain</html>") is None
    assert pages.inertia_page('<div id="app" data-page="not json"></div>') is None
    assert pages.inertia_page('<div id="app" data-page="[1,2]"></div>') is None          # a list is not a page object


def test_assigned_json_any_skips_an_assignment_that_is_not_json():
    html = '<script>w.cfg.product = {\n id: 5,\n};</script><script>w.cfg.product = {"id": 5, "name": "A"};</script>'
    assert pages.assigned_json(html, "w.cfg.product") is None                   # the first place is a JavaScript literal
    assert pages.assigned_json_any(html, "w.cfg.product") == {"id": 5, "name": "A"}
    assert pages.assigned_json_any(html, "w.cfg.other") is None
    assert pages.assigned_json_any(None, "x") is None


def test_assigned_js_string_json_reads_json_inside_a_string_literal():
    html = ("<script>w.stock = '[{\"id\":1,\"text\":\"it\\'s \\\\\"new\\\\\" \\u00a35\"}]';"
            "w.state=JSON.parse('{\"a\":{\"b\":[1,2]},\"c\":\"caf\\xe9\"}');"
            'w.dq = "{\\"k\\": true}";</script>')
    assert pages.assigned_js_string_json(html, "w.stock") == [{"id": 1, "text": 'it\'s "new" \u00a35'}]
    assert pages.assigned_js_string_json(html, "w.state") == {"a": {"b": [1, 2]}, "c": "caf\u00e9"}
    assert pages.assigned_js_string_json(html, "w.dq") == {"k": True}
    # a character beyond U+FFFF, written as its two halves, is one character (and writes as UTF-8)
    emoji = pages.assigned_js_string_json("<script>w.e = '{\"a\":\"hi \\ud83d\\ude00\",\"b\":\"\\u{1F600}\"}';</script>", "w.e")
    assert emoji == {"a": "hi \U0001F600", "b": "\U0001F600"} and json.dumps(emoji, ensure_ascii=False).encode("utf-8")


def test_assigned_js_string_json_is_none_for_no_assignment_or_junk():
    assert pages.assigned_js_string_json(None, "w.x") is None
    assert pages.assigned_js_string_json("<script>w.x = 'not json';</script>", "w.x") is None
    assert pages.assigned_js_string_json("<script>w.x = '[1,2</script>", "w.x") is None        # the literal does not end
    assert pages.assigned_js_string_json("<script>w.y = '[1]';</script>", "w.x") is None


def test_next_data_reads_the_object_of_the_next_data_script():
    html = ('<html><body><div id="__next"></div><script id="__NEXT_DATA__" type="application/json" nonce="x">'
            '{"props":{"pageProps":{"a":[1,2]}},"page":"/p","buildId":"b1"}</script></body></html>')
    assert pages.next_data(html) == {"props": {"pageProps": {"a": [1, 2]}}, "page": "/p", "buildId": "b1"}
    assert pages.next_data("<script type='application/json' id='__NEXT_DATA__'>{\"k\": 1}</script>") == {"k": 1}


def test_next_data_is_none_without_the_script_or_for_junk():
    assert pages.next_data(None) is None
    assert pages.next_data("<html><script>var a = 1;</script></html>") is None
    assert pages.next_data('<script id="__NEXT_DATA__" type="application/json">{"a": </script>') is None
    assert pages.next_data('<script id="__NEXT_DATA__" type="application/json">[1, 2]</script>') is None
