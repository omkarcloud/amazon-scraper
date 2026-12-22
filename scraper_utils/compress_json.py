"""Reading a value packed in the `compress-json` format (the npm library some sites pack their JSON with).

A packed value is a pair `[values, root]`: `values` is a flat list in which every distinct value is
written once, and `root` is the key of the top value. A key is the value's position in the list, written
in base 62 (0-9, A-Z, a-z). An entry of the list is null, or a text:

    "o|<keys>|<v1>|<v2>…"   an object: <keys> is the key of an array of its field names
    "a|<v1>|<v2>…"          an array
    "n|<number>"            a number, its digits in base 62
    "b|T" / "b|F"           true / false
    "s|<text>"              a text that would otherwise read as one of the above
    anything else           the text itself

Pure functions, standard library only.
"""
_DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_VALUE = {char: index for index, char in enumerate(_DIGITS)}
# How deep unpack() follows values that hold other values.
MAX_DEPTH = 200


def _index(key):
    number = 0
    for char in key:
        number = number * 62 + _VALUE[char]
    return number


def _number(text):
    if text.startswith("-"):
        return -_number(text[1:])
    if "." in text:
        # the library writes a fraction's decimal digits reversed, then as one base-62 number;
        # a third part is an exponent, written the same way
        whole, fraction, *exponent = text.split(".")
        written = f"{_index(whole)}.{str(_index(fraction))[::-1]}"
        if exponent and exponent[0]:
            power = exponent[0]
            sign = "-" if power.startswith("-") else ""
            written += f"e{sign}{str(_index(power.lstrip('-')))[::-1]}"
        return float(written)
    return _index(text)


def _decode(values, key, depth):
    if key in ("", "_") or depth > MAX_DEPTH:
        return None
    entry = values[_index(key)]
    if not isinstance(entry, str):
        return entry
    head = entry[:2]
    if head == "b|":
        return entry == "b|T"
    if head == "n|":
        return _number(entry[2:])
    if head == "s|":
        return entry[2:]
    if head == "o|":
        parts = entry.split("|")
        if len(parts) < 2 or parts[1] == "":
            return {}
        names = _decode(values, parts[1], depth + 1) or []
        if isinstance(names, str):             # one field, its name written as a plain text (the library reads that too)
            names = [names] if len(parts) == 3 else []
        return {name: _decode(values, part, depth + 1) for name, part in zip(names, parts[2:])}
    if head == "a|":
        if entry == "a|":
            return []
        return [_decode(values, part, depth + 1) for part in entry.split("|")[1:]]      # an empty key is a null item
    return entry


def unpack(packed):
    """A packed pair `[values, root]` -> the value it holds (a dict, a list, a number, a text). None when
    `packed` is not such a pair, or names a position its list does not have."""
    if not isinstance(packed, (list, tuple)) or len(packed) != 2:
        return None
    values, root = packed
    if not isinstance(values, list) or not isinstance(root, str):
        return None
    try:
        return _decode(values, root, 0)
    except (KeyError, IndexError, ValueError):
        return None
