"""The compress-json reader: objects, arrays, numbers, booleans, escaped texts."""
from scraper_utils import compress_json


def test_unpack_reads_objects_arrays_and_numbers():
    # what the library writes for [{"hs_code": "01", "shipments": 144408, "childCodes": []}, {"hs_code": "02", ...}]
    packed = [["hs_code", "shipments", "childCodes", "a|0|1|2", "01", "n|bZA", "a|", "o|3|4|5|6", "02", "n|1yrt",
               "o|3|8|9|6", "a|7|A"], "B"]
    assert compress_json.unpack(packed) == [
        {"hs_code": "01", "shipments": 144408, "childCodes": []},
        {"hs_code": "02", "shipments": 472309, "childCodes": []}]


def test_unpack_reads_floats_booleans_null_and_escaped_text():
    packed = [["a", "b", "c", "d", "e", "a|0|1|2|3|4", "n|1.5", "b|T", "b|F", "s|n|not a number", "o|5|6|7|8||9"], "A"]
    assert compress_json.unpack(packed) == {"a": 1.5, "b": True, "c": False, "d": None, "e": "n|not a number"}
    assert compress_json.unpack([["n|-A"], "0"]) == -10 and compress_json.unpack([["plain"], "0"]) == "plain"
    assert compress_json.unpack([["n|1.q"], "0"]) == 1.25            # 25 reversed is 52, and 52 is "q" in base 62
    assert compress_json.unpack([["n|Z.9M"], "0"]) == 35.085         # 085 reversed is 580 = "9Q"
    assert compress_json.unpack([["n|1.5.-7"], "0"]) == 1.5e-7
    assert compress_json.unpack([["o|"], "0"]) == {} and compress_json.unpack([[None], "0"]) is None
    assert compress_json.unpack([["name", "x", "o|0|1"], "2"]) == {"name": "x"}    # one field, named by a plain text
    assert compress_json.unpack([["x", "y", "a|0|_|1", "a|0||1", "a|_"], "2"]) == ["x", None, "y"]
    assert compress_json.unpack([["x", "y", "a|0||1"], "2"]) == ["x", None, "y"] and compress_json.unpack([["a|_"], "0"]) == [None]


def test_unpack_refuses_what_is_not_a_packed_pair():
    assert compress_json.unpack(None) is None and compress_json.unpack([]) is None and compress_json.unpack("a|0") is None
    assert compress_json.unpack([["a|5"], "0"]) is None and compress_json.unpack([{"a": 1}, "0"]) is None
    assert compress_json.unpack([["x"], "9"]) is None
