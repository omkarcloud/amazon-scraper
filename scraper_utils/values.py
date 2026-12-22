"""Value helpers for parsers: safe nested access, numbers and booleans. Pure
functions, no network; every helper tolerates None and junk.

Numbers come in a few variants, because sites differ on purpose: some round a
float where others truncate, some read the number out of a longer text. Pick
the variant by what the site's data needs; all of them return None for None,
booleans, junk, NaN and infinity."""
import math
import re
from decimal import Decimal

# ---- safe access ---------------------------------------------------------------------------

def g(obj, *path, default=None):
    """Safe nested get: g(d, "a", "b", 0) -> d["a"]["b"][0] or default."""
    for step in path:
        if isinstance(step, int):
            if not isinstance(obj, list) or not -len(obj) <= step < len(obj):
                return default
            obj = obj[step]
        else:
            if not isinstance(obj, dict):
                return default
            obj = obj.get(step)
        if obj is None:
            return default
    return obj


def as_list(value):
    """The value when it is a list, else []."""
    return value if isinstance(value, list) else []


def as_dict(value):
    """The value when it is a dict, else {}."""
    return value if isinstance(value, dict) else {}


def bool_or_none(value):
    """A real bool as it is; anything else (0, 1, "true") -> None."""
    return value if isinstance(value, bool) else None


# ---- numbers -------------------------------------------------------------------------------

_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def num(value):
    """int / float / numeric string ('1,234.5') -> float; bool, junk, NaN and
    infinity -> None."""
    if value is None or isinstance(value, bool):
        return None
    if not isinstance(value, (int, float)):
        value = str(value).strip().replace(",", "")
    try:
        out = float(value)
    except (ValueError, OverflowError):
        return None
    return out if math.isfinite(out) else None


to_float = num


def number(value):
    """Like num(), but a whole number comes back as an int (384.0 -> 384)."""
    if _is_int(value):
        return value
    out = num(value)
    if out is None:
        return None
    return int(out) if out.is_integer() else out


def to_int(value):
    """A whole number; a float or float text is truncated ('3.7' -> 3)."""
    if _is_int(value):
        return value
    out = num(value)
    return int(out) if out is not None else None


def to_int_round(value):
    """A whole number; a float or float text is rounded ('3.7' -> 4)."""
    if _is_int(value):
        return value
    out = num(value)
    return int(round(out)) if out is not None else None


def first_float(value):
    """The first number inside a text ('$1,299.99 each' -> 1299.99); a number
    passes through as a float."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return num(value)
    match = _NUMBER.search(str(value).replace(",", ""))
    return num(match.group(0)) if match else None


_DECIMAL_COMMA = re.compile(r"-?\d{1,3}(?:[.\u00a0\u202f ]\d{3})+(?:,\d+)?|-?\d+(?:,\d+)?")


def decimal_comma_number(value):
    """The first number inside a text written the continental way, where a
    dot or a space groups thousands and a comma is the decimal mark
    ('2.290 €' -> 2290, '21,99 €/m²' -> 21.99, '104,2 m²' -> 104.2,
    '1 238 m²' -> 1238, '4. Geschoss' -> 4). A whole result is an int; a
    number passes through; None when the text holds no number."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return num(value)
    match = _DECIMAL_COMMA.search(str(value))
    if not match:
        return None
    whole, _, fraction = re.sub(r"[.\u00a0\u202f ]", "", match.group(0)).partition(",")
    return num(f"{whole}.{fraction}") if fraction else int(whole)


_EITHER_MARK = re.compile(r"-?\d[\d.,'\u00a0\u202f ]*\d|-?\d")


def price_number(value, decimals=2):
    """The first number inside a price text whose thousands and decimal marks
    may be written either way, for a site that prints prices in its
    visitor's language ('$1,234.56' and '1.234,56 \u20ac' -> 1234.56, '\u00a52,489'
    and '2.489 \u00a5' -> 2489, '12,5 \u20ac' -> 12.5, '5 lei' -> 5). The last dot or
    comma is the decimal mark when one or two digits follow it, or exactly
    `decimals` of them (3 for a currency priced in thousandths: '1.234 KD'
    is then 1.234); otherwise every mark groups thousands. A whole result
    is an int; a number passes through; None for None, a bool and a text
    without a number."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return number(value)
    match = _EITHER_MARK.search(str(value))
    if not match:
        return None
    digits = re.sub(r"['\u00a0\u202f ]", "", match.group(0))
    cut = max(digits.rfind("."), digits.rfind(","))
    if cut != -1:
        tail = len(digits) - cut - 1
        if tail in (1, 2, decimals) and tail > 0 and digits.count(digits[cut]) == 1:
            return number(re.sub(r"[.,]", "", digits[:cut]) + "." + digits[cut + 1:])
        if tail in (1, 2) and tail > 0:
            return number(re.sub(r"[.,]", "", digits[:cut]) + "." + digits[cut + 1:])
    return number(re.sub(r"[.,]", "", digits))


def first_int(value):
    """The first number inside a text, truncated ('12 reviews' -> 12)."""
    if _is_int(value):
        return value
    out = first_float(value)
    return int(out) if out is not None else None


# The letter counts as a scale only when no other letter follows it ('12 members' is 12). The
# check sits inside the optional part, so a number glued to a word ('24hrs', '100MB') is read
# whole and not cut down to the digits that happen to stand before a non-letter.
_SCALED = re.compile(r"(-?\d+(?:\.\d+)?)(?:\s*([kKmMbB])(?![A-Za-z]))?")
_SCALES = {"k": 1_000, "m": 1_000_000, "b": 1_000_000_000}


def scaled_number(value):
    """The first number inside a text, multiplied by the K / M / B letter
    right after it ('$135K' -> 135000, '8.78M' -> 8780000, '2.4k neighbors'
    -> 2400, '64,232' -> 64232, '65%' -> 65). A whole result is an int; a
    number passes through; None, a bool and a text without a number -> None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return number(value)
    match = _SCALED.search(str(value).replace(",", ""))
    if not match:
        return None
    return number(round(float(match.group(1)) * _SCALES.get((match.group(2) or "").lower(), 1), 6))


# Financial pages add T for trillions to the same letters ('5.119T' market cap).
_SCALED_FINANCIAL = re.compile(r"(-?\d+(?:\.\d+)?)(?:\s*([kKmMbBtT])(?![A-Za-z]))?")
_FINANCIAL_SCALES = {**_SCALES, "t": 1_000_000_000_000}


def scaled_number_financial(value):
    """scaled_number(), for a text that may also write trillions with a T
    right after the number, as market data does: '5.119T' -> 5119000000000,
    '14.532B' -> 14532000000, '178.9428M' -> 178942800, '31,715,296.00' ->
    31715296, '0.31%' -> 0.31. A minus written as a dash ('–7.38%') is read
    as a minus. The scaling is exact ('16.2035B' is 16203500000, not a float
    beside it). A whole result is an int; a number passes through; None, a
    bool and a text without a number -> None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return number(value)
    match = _SCALED_FINANCIAL.search(str(value).replace(",", "").replace("\u2013", "-").replace("\u2212", "-"))
    if not match:
        return None
    scaled = Decimal(match.group(1)) * _FINANCIAL_SCALES.get((match.group(2) or "").lower(), 1)
    return int(scaled) if scaled == scaled.to_integral_value() else float(scaled)


# Korean writes a rounded count with its own units: 천 (thousand), 만 (ten thousand), 억 (hundred
# million). A page in Korean that is also served in English uses K / M / B for the same field.
_SCALED_KOREAN = re.compile(r"(-?\d+(?:\.\d+)?)(?:\s*(?:([천만억])|([kKmMbB])(?![A-Za-z])))?")
_KOREAN_SCALES = {"천": 1_000, "만": 10_000, "억": 100_000_000}


def scaled_number_korean(value):
    """scaled_number(), for a text that may also write the unit in Korean right
    after the number: 천 (thousand), 만 (ten thousand), 억 (hundred million).
    '거래 85만' -> 850000, '3.1천' -> 3100, '1.1만개 상품' -> 11000, '221K sold' ->
    221000, '거래 398' -> 398. A whole result is an int; a number passes
    through; None, a bool and a text without a number -> None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return number(value)
    match = _SCALED_KOREAN.search(str(value).replace(",", ""))
    if not match:
        return None
    scale = _KOREAN_SCALES.get(match.group(2)) or _SCALES.get((match.group(3) or "").lower(), 1)
    return number(round(float(match.group(1)) * scale, 6))


# ---- numbers with a meaning ----------------------------------------------------------------

def rounded(value, digits=2):
    """num() rounded to `digits` decimals; None when it is not a number."""
    out = num(value)
    return round(out, digits) if out is not None else None


def amount(value):
    """A money amount: whole numbers as int, others rounded to cents."""
    out = num(value)
    if out is None:
        return None
    return int(out) if float(out).is_integer() else round(out, 2)


def rating(value):
    """A 0-5 star rating rounded to 2 places; 0 / missing -> None."""
    out = num(value)
    return round(out, 2) if out else None


def count(value):
    """A non-negative count; negatives -> 0."""
    out = to_int_round(value)
    if out is None:
        return None
    return out if out >= 0 else 0


def year(value):
    """A founding year: 4-digit int, else None (the site stores 0 for unknown)."""
    out = to_int_round(value)
    return out if out and 1000 <= out <= 2100 else None
