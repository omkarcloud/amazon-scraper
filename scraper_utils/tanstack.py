"""Reading the data a TanStack Start page carries in its HTML (the `$_TSR` script).

A server-rendered TanStack Start page ships its router state as one JavaScript
expression: `$_TSR.router=($R=>$R[0]={manifest:...,matches:[...]})($R["tsr"])`.
It is not JSON. It is written by the `seroval` serializer: object keys stand
bare, a value seen twice is stored once (`$R[7]={...}`) and named again as
`$R[7]`, true / false are `!0` / `!1`, undefined is `void 0`, and an object
without a prototype is `Object.assign(Object.create(null),{...})`. Later
`$_TSR` scripts of a streamed page may add `$R[n]=...` statements of their own.
Pure functions, standard library only.
"""
import re

_ROUTER_RE = re.compile(r"\$_TSR\.router\s*=\s*\(\s*\$R\s*=>\s*")
_NUMBER_RE = re.compile(r"-?(?:0[xX][0-9a-fA-F]+|(?:\d+\.?\d*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?))")
_NAME_RE = re.compile(r"[A-Za-z_$][A-Za-z0-9_$]*")
_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f", "v": "\v", "0": "\0"}
# How deep read() follows nested values before it gives the page up (a real page nests under 30 deep).
MAX_DEPTH = 150


class _Unreadable(ValueError):
    """The text holds JavaScript this reader does not know."""


class _Reader:
    def __init__(self, text, pos, refs):
        self.text, self.pos, self.refs, self.depth = text, pos, refs, 0

    def fail(self, what):
        raise _Unreadable(f"{what} at {self.pos}: {self.text[self.pos:self.pos + 40]!r}")

    def skip(self):
        text, n = self.text, len(self.text)
        while self.pos < n and text[self.pos] in " \t\r\n":
            self.pos += 1

    def take(self, literal):
        self.skip()
        if self.text.startswith(literal, self.pos):
            self.pos += len(literal)
            return True
        return False

    def expect(self, literal):
        if not self.take(literal):
            self.fail(f"expected {literal!r}")

    def value(self):
        self.depth += 1
        if self.depth > MAX_DEPTH:
            self.fail("nested too deep")
        try:
            return self._value()
        finally:
            self.depth -= 1

    def _value(self):
        self.skip()
        text, pos = self.text, self.pos
        if pos >= len(text):
            self.fail("unexpected end")
        ch = text[pos]
        if ch == "{":
            return self.object()
        if ch == "[":
            return self.array()
        if ch in "\"'`":
            return self.string()
        if ch == "!":                                   # !0 / !1
            if text.startswith("!0", pos) or text.startswith("!1", pos):
                self.pos += 2
                return text[pos + 1] == "0"
            self.fail("unknown value")
        if ch == "(":                                   # a parenthesised value
            self.pos += 1
            inner = self.value()
            self.expect(")")
            return inner
        if text.startswith("$R[", pos):
            return self.reference()
        if ch.isdigit() or ch in "-.":
            return self.number()
        name = _NAME_RE.match(text, pos)
        if not name:
            self.fail("unknown value")
        word = name.group(0)
        self.pos = name.end()
        if word == "null":
            return None
        if word == "true":
            return True
        if word == "false":
            return False
        if word in ("undefined", "NaN"):
            return None
        if word == "Infinity":
            return float("inf")
        if word == "void":                              # void 0
            self.value()
            return None
        if word == "new":
            return self.constructed()
        if word == "Object":                            # Object.assign(Object.create(null),{...})
            if self.take(".assign(Object.create(null),"):
                inner = self.value()
                self.expect(")")
                return inner
            if self.take(".create(null)"):
                return {}
        self.pos = pos
        self.fail("unknown value")

    def reference(self):
        self.pos += 3
        end = self.text.find("]", self.pos)
        try:
            index = int(self.text[self.pos:end])
        except ValueError:
            self.fail("a reference without a number")
        self.pos = end + 1
        self.skip()
        if self.text.startswith("=", self.pos) and not self.text.startswith("==", self.pos):
            self.pos += 1
            self.skip()
            ch = self.text[self.pos:self.pos + 1]
            if ch in ("{", "["):                        # registered before it is filled: a value may name itself
                holder = {} if ch == "{" else []
                self.refs[index] = holder
                filled = self.value()
                if isinstance(holder, dict) and isinstance(filled, dict):
                    holder.update(filled)
                elif isinstance(holder, list) and isinstance(filled, list):
                    holder.extend(filled)
                else:
                    self.refs[index] = filled
                    return filled
                return holder
            self.refs[index] = self.value()
            return self.refs[index]
        return self.refs.get(index)

    def number(self):
        match = _NUMBER_RE.match(self.text, self.pos)
        if not match:
            self.fail("unknown number")
        raw = match.group(0)
        self.pos = match.end()
        if self.text.startswith("n", self.pos):         # a BigInt
            self.pos += 1
            return int(raw)
        if self.text.startswith("/0", self.pos):        # 1/0, -1/0 (infinity) and 0/0 (not a number)
            self.pos += 2
            return None if raw.lstrip("-") == "0" else float("-inf" if raw.startswith("-") else "inf")
        if raw.lower().startswith(("0x", "-0x")):
            return int(raw, 16)
        if re.fullmatch(r"-?\d+", raw):
            return int(raw)
        return float(raw)

    def string(self):
        text = self.text
        quote = text[self.pos]
        pos = self.pos + 1
        out = []
        while True:
            if pos >= len(text):
                self.fail("a string without an end")
            ch = text[pos]
            if ch == quote:
                break
            if ch != "\\":
                end = pos
                while end < len(text) and text[end] != quote and text[end] != "\\":
                    end += 1
                out.append(text[pos:end])
                pos = end
                continue
            esc = text[pos + 1:pos + 2]
            if esc == "x":
                out.append(chr(int(text[pos + 2:pos + 4], 16)))
                pos += 4
            elif esc == "u":
                if text[pos + 2:pos + 3] == "{":
                    end = text.find("}", pos)
                    out.append(chr(int(text[pos + 3:end], 16)))
                    pos = end + 1
                else:
                    out.append(chr(int(text[pos + 2:pos + 6], 16)))
                    pos += 6
            elif esc == "\n":
                pos += 2
            else:
                out.append(_ESCAPES.get(esc, esc))
                pos += 2
        self.pos = pos + 1
        joined = "".join(out)
        # two 😀 halves written apart are one character
        if any("\ud800" <= c <= "\udfff" for c in joined):
            joined = joined.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
        return joined

    def key(self):
        self.skip()
        ch = self.text[self.pos:self.pos + 1]
        if ch in ("\"", "'"):
            return self.string()
        if ch == "[":                                   # a computed key: ["a-b"]
            self.pos += 1
            name = self.value()
            self.expect("]")
            return str(name)
        match = _NAME_RE.match(self.text, self.pos) or _NUMBER_RE.match(self.text, self.pos)
        if not match:
            self.fail("unknown key")
        self.pos = match.end()
        return match.group(0)

    def object(self):
        self.pos += 1
        out = {}
        while True:
            if self.take("}"):
                return out
            name = self.key()
            self.expect(":")
            out[name] = self.value()
            if not self.take(","):
                self.expect("}")
                return out

    def array(self):
        self.pos += 1
        out = []
        while True:
            if self.take("]"):
                return out
            if self.take(","):                          # a hole: [1,,3]
                out.append(None)
                continue
            out.append(self.value())
            if not self.take(","):
                self.expect("]")
                return out

    def constructed(self):
        self.skip()
        name = _NAME_RE.match(self.text, self.pos)
        if not name:
            self.fail("new without a name")
        self.pos = name.end()
        args = []
        if self.take("("):
            while not self.take(")"):
                args.append(self.value())
                self.take(",")
        first = args[0] if args else None
        kind = name.group(0)
        if kind == "Map":                               # [[key, value], ...] -> a dict when every key is a text
            pairs = [pair for pair in (first or []) if isinstance(pair, list) and len(pair) == 2]
            if all(isinstance(pair[0], str) for pair in pairs):
                return {pair[0]: pair[1] for pair in pairs}
            return pairs
        if kind == "Set":
            return list(first or [])
        return first                                    # Date, URL, RegExp, Error: the text they were made from


def read(text, refs=None):
    """One JavaScript value written the seroval way -> the Python value: an object is a dict, an array a list,
    `!0` / `!1` True / False, `null` and `void 0` None, `$R[3]={...}` the value itself (remembered in `refs`
    under 3) and a later `$R[3]` that same value, `new Date("2026-01-02T00:00:00.000Z")` its text, a Map with
    text keys a dict, a Set a list. Raises ValueError for anything else (a function, an unknown name)."""
    reader = _Reader(text or "", 0, {} if refs is None else refs)
    value = reader.value()
    reader.skip()
    return value


def router_state(html):
    """Page HTML -> the router state its `$_TSR.router=($R=>...)` script assigns: a dict with `matches` (one per
    route of the page, each with its `loaderData`), `manifest` and `dehydratedData`. None for a page without
    such a script, and for one whose value this reader cannot read."""
    match = _ROUTER_RE.search(html or "")
    if not match:
        return None
    try:
        return _Reader(html, match.end(), {}).value()
    except (ValueError, IndexError, RecursionError):
        return None


def loader_data(html):
    """The data each route of a TanStack Start page loaded on the server, in route order: a list of
    (route id, loaderData), routes without data left out. [] for a page without a readable `$_TSR` script."""
    state = router_state(html)
    out = []
    for item in (state or {}).get("matches") or []:
        if isinstance(item, dict) and item.get("l") is not None:
            out.append((item.get("i"), item.get("l")))
        elif isinstance(item, dict) and item.get("loaderData") is not None:
            out.append((item.get("id") or item.get("routeId"), item.get("loaderData")))
    return out
