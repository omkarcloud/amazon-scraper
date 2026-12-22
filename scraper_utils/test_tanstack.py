"""The TanStack Start reader: the seroval value syntax and the router state of a page."""
import pytest

from scraper_utils import tanstack


def page(expression, tail=""):
    return ('<html><script class="$tsr" id="$tsr-stream-barrier">(self.$R=self.$R||{})["tsr"]=[];'
            'self.$_TSR={h(){this.hydrated=!0,this.c()},buffer:[]};'
            f'$_TSR.router=($R=>{expression})($R["tsr"]);{tail}$_TSR.e();document.currentScript.remove()</script></html>')


def test_read_plain_values():
    assert tanstack.read('{a:1,b:"x",c:!0,d:!1,e:null,f:void 0,g:-2.5,h:1e3}') == {
        "a": 1, "b": "x", "c": True, "d": False, "e": None, "f": None, "g": -2.5, "h": 1000.0}
    assert tanstack.read("[1,,3]") == [1, None, 3]
    assert tanstack.read('{"quoted key":1,2:"numeric key",a_b$:3}') == {"quoted key": 1, "2": "numeric key", "a_b$": 3}
    assert tanstack.read("[]") == [] and tanstack.read("{}") == {}
    assert tanstack.read("[1/0,-1/0,0/0,12n]") == [float("inf"), float("-inf"), None, 12]


def test_read_strings_and_their_escapes():
    assert tanstack.read(r'"a\"b\\c\n\x3Cb\x3Eé"') == 'a"b\\c\n<b>é'
    assert tanstack.read(r'"😀 ok"') == "😀 ok"                    # two halves written apart are one character
    assert tanstack.read('"حلوه 🤍"') == "حلوه 🤍"
    assert tanstack.read("'single'") == "single"


def test_read_references_and_null_prototype_objects():
    value = tanstack.read('$R[0]={list:$R[1]=[$R[2]={id:1},$R[3]={id:2}],first:$R[2],again:$R[1]}')
    assert value["first"] == {"id": 1} and value["again"] == [{"id": 1}, {"id": 2}]
    assert value["first"] is value["list"][0]
    assert tanstack.read("Object.assign(Object.create(null),{a:1})") == {"a": 1}
    assert tanstack.read("$R[0]={self:$R[0],n:1}")["n"] == 1                 # a value that names itself ends


def test_read_built_in_objects():
    assert tanstack.read('new Date("2026-01-02T00:00:00.000Z")') == "2026-01-02T00:00:00.000Z"
    assert tanstack.read('new Map([["a",1],["b",2]])') == {"a": 1, "b": 2}
    assert tanstack.read("new Set([1,2])") == [1, 2]


@pytest.mark.parametrize("text", ["function(){}", "{a:someName}", "{a:1", '"open', "{a:fetch(1)}"])
def test_read_refuses_what_it_does_not_know(text):
    with pytest.raises(ValueError):
        tanstack.read(text)


def test_router_state_and_loader_data():
    html = page('$R[0]={manifest:$R[1]={routes:$R[2]={}},matches:$R[3]=['
                '$R[4]={i:"__root__",s:"success",l:$R[5]={language:"en-AE"},ssr:!0},'
                '$R[6]={i:"/reviews",s:"success",ssr:!0},'
                '$R[7]={i:"/reviews/$sku",s:"success",l:$R[8]={sku:"N1",reviewList:$R[9]={list:$R[10]=[$R[11]={rating:5,comment:"good \\"one\\""}],'
                'pagination:$R[12]={totalPages:3,page:1,perPage:15}}},ssr:!0}],lastMatchId:"/reviews/$sku"}')
    state = tanstack.router_state(html)
    assert list(state) == ["manifest", "matches", "lastMatchId"] and len(state["matches"]) == 3
    data = tanstack.loader_data(html)
    assert [route for route, _ in data] == ["__root__", "/reviews/$sku"]          # a route without data is left out
    assert data[1][1]["reviewList"]["list"][0] == {"rating": 5, "comment": 'good "one"'}
    assert data[1][1]["reviewList"]["pagination"] == {"totalPages": 3, "page": 1, "perPage": 15}


def test_a_page_without_the_script_or_with_one_it_cannot_read():
    assert tanstack.router_state("") is None and tanstack.router_state(None) is None
    assert tanstack.router_state("<html><title>Access Denied</title></html>") is None
    assert tanstack.router_state(page("$R[0]={matches:[function(){}]}")) is None
    assert tanstack.loader_data("<html></html>") == [] and tanstack.loader_data(page("$R[0]={manifest:{}}")) == []
