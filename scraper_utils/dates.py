"""Date helpers for parsers: whatever a site prints -> ISO text, or None."""
import re
from datetime import datetime, timezone

from scraper_utils.text import clean as text
from scraper_utils.values import to_int

_LONG_DATE_FORMATS = ("%B %d, %Y", "%b %d, %Y", "%d %B %Y", "%d %b %Y", "%Y-%m-%d", "%m/%d/%Y", "%d/%m/%Y")


def iso_date(value):
    """'21 Sep 2026' / '2026-09-22T…' / 'September 22, 2026' -> 'YYYY-MM-DD'.
    A slash date is read month first ('03/04/2026' is 4 March)."""
    value = text(value)
    if not value:
        return None
    match = re.match(r"(\d{4})-(\d{2})-(\d{2})", value)
    if match:
        return "-".join(match.groups())
    for fmt in _LONG_DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def iso_datetime(value):
    """'2026-09-18T04:30:49.433Z' / {dateTimeUtc} -> '2026-09-18T04:30:49Z' (the
    clock time as written, to the second); a bare date -> 'YYYY-MM-DD'."""
    if isinstance(value, dict):
        value = value.get("dateTimeUtc") or value.get("dateTime") or value.get("shortAbsoluteLabel")
    value = text(value)
    if not value:
        return None
    match = re.match(r"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})", value)
    if match:
        return f"{match.group(1)}T{match.group(2)}Z"
    return iso_date(value)


def iso_day(value):
    """'2026-04-07' / '2026-04-07T...' -> '2026-04-07' (the calendar date as
    written); anything that does not start with an ISO date -> None."""
    if not isinstance(value, str):
        return None
    match = re.match(r"(\d{4}-\d{2}-\d{2})", value.strip())
    return match.group(1) if match else None


def iso_utc(value):
    """'2026-10-05T20:47:24.561+11:00' -> '2026-10-05T09:47:24Z'. A time with
    no offset is taken as UTC already."""
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_utc(epoch):
    """Epoch seconds -> '2026-09-17T14:27:44Z'; 0, junk and out-of-range -> None."""
    seconds = to_int(epoch)
    if not seconds:
        return None
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OverflowError, OSError, ValueError):
        return None


def wall_clock_utc(value, zone):
    """A clock time written without an offset, in the IANA zone the site keeps
    its clock in: wall_clock_utc('2026-11-20 12:04:22', 'Europe/Paris') ->
    '2026-11-20T11:04:22Z' (summer time included). A value that carries its
    own offset is converted from that offset. None, junk and an unknown zone
    -> None."""
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        try:
            from zoneinfo import ZoneInfo
            parsed = parsed.replace(tzinfo=ZoneInfo(zone))
        except Exception:
            return None
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def zone_date(value, zone):
    """The calendar date an instant falls on in an IANA zone, for a site that
    writes a day as its own midnight in UTC: zone_date('2026-11-25T23:00:00Z',
    'Europe/Berlin') -> '2026-11-26' (summer time included). A time with no
    offset is taken as UTC. None, junk and an unknown zone -> None."""
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        return parsed.astimezone(ZoneInfo(zone)).strftime("%Y-%m-%d")
    except Exception:
        return None


def day_first_date(value):
    """A slash, dot or dash date written day first -> 'YYYY-MM-DD': '03/04/2026' is 3 April,
    '22.11.2026' and '22-11-2026' are 22 November; one-digit days and months are read too. For a
    site that writes its dates day first (Europe, India), where iso_date() would read the month
    first. A value that already starts with an ISO date keeps that date. None for None, for junk,
    for a two-digit year and for a date that does not exist ('31/02/2026')."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    match = re.match(r"(\d{4})-(\d{2})-(\d{2})", value)
    if match:
        return "-".join(match.groups())
    match = re.match(r"(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})$", value)
    if not match:
        return None
    day, month, year = (int(part) for part in match.groups())
    try:
        return datetime(year, month, day).strftime("%Y-%m-%d")
    except ValueError:
        return None


_DUTCH_MONTHS = {"januari": 1, "februari": 2, "maart": 3, "april": 4, "mei": 5, "juni": 6, "juli": 7,
                 "augustus": 8, "september": 9, "oktober": 10, "november": 11, "december": 12,
                 "jan": 1, "feb": 2, "mrt": 3, "apr": 4, "jun": 6, "jul": 7, "aug": 8, "sep": 9, "sept": 9,
                 "okt": 10, "nov": 11, "dec": 12}


def dutch_date(value):
    """A date written out in Dutch, day first -> 'YYYY-MM-DD': '30 oktober 2026' is 2026-10-30,
    '1 mrt. 2026' is 2026-03-01 (full month names and their usual abbreviations, any case, a
    weekday before the day is skipped: 'maandag 5 januari 2026'). A value that already starts with
    an ISO date keeps that date. None for None, for a non-string, for a text without such a date
    ('October 30, 2026', 'oktober 2026') and for a date that does not exist ('31 februari 2026')."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    match = re.match(r"(\d{4})-(\d{2})-(\d{2})", value)
    if match:
        return "-".join(match.groups())
    match = re.search(r"(?<!\d)(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})(?!\d)", value)
    if not match:
        return None
    month = _DUTCH_MONTHS.get(match.group(2).lower())
    if not month:
        return None
    try:
        return datetime(int(match.group(3)), month, int(match.group(1))).strftime("%Y-%m-%d")
    except ValueError:
        return None


_FRENCH_MONTHS = {"janvier": 1, "fevrier": 2, "mars": 3, "avril": 4, "mai": 5, "juin": 6, "juillet": 7, "aout": 8,
                  "septembre": 9, "octobre": 10, "novembre": 11, "decembre": 12,
                  "janv": 1, "jan": 1, "fevr": 2, "fev": 2, "avr": 4, "juil": 7, "sept": 9, "sep": 9, "oct": 10,
                  "nov": 11, "dec": 12}
_FRENCH_ACCENTS = str.maketrans("éèêëûùôîïàâç", "eeeeuuoiiaac")


def french_date(value):
    """A date written out in French, day first -> 'YYYY-MM-DD': '18 novembre 2026' is 2026-11-18,
    '1er août 2024' is 2024-08-01, 'Le 4 févr. 2020' is 2020-02-04 (full month names and their usual
    abbreviations, any case, with or without accents; the date may stand inside a longer text:
    'Posté le 3 janvier 2026'). A value that already starts with an ISO date keeps that date. None
    for None, for a non-string, for a text without such a date ('novembre 2026', 'November 18, 2026')
    and for a date that does not exist ('31 février 2026')."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    match = re.match(r"(\d{4})-(\d{2})-(\d{2})", value)
    if match:
        return "-".join(match.groups())
    match = re.search(r"(?<!\d)(\d{1,2})(?:er)?\s+([^\W\d_]+)\.?\s+(\d{4})(?!\d)", value)
    if not match:
        return None
    month = _FRENCH_MONTHS.get(match.group(2).lower().translate(_FRENCH_ACCENTS))
    if not month:
        return None
    try:
        return datetime(int(match.group(3)), month, int(match.group(1))).strftime("%Y-%m-%d")
    except ValueError:
        return None


_ENGLISH_MONTHS = ("january", "february", "march", "april", "may", "june", "july", "august", "september", "october",
                   "november", "december")


def year_month(value):
    """A month and a year written out in English -> 'YYYY-MM': 'February 2022' and 'Oct 2025' are
    2022-02 and 2025-10 (full month names and their three-letter abbreviations, 'Sept' too, any case,
    with or without a dot). A bare year (2025, '2025') comes back as '2025'; a value that already
    starts with 'YYYY-MM' keeps that. None for None, for a text without both parts in that order
    ('14+ years', '2022 February') and for a word that is no month ('Smarch 2026')."""
    written = str(value).strip() if isinstance(value, (str, int)) and not isinstance(value, bool) else ""
    match = re.match(r"^((?:19|20)\d{2})(-(?:0[1-9]|1[0-2]))?(?!\d)", written)
    if match and (match.group(2) or match.end() == len(written)):
        return match.group(0)
    match = re.match(r"^([A-Za-z]{3,9})\.?\s+((?:19|20)\d{2})$", written)
    if not match:
        return None
    word = match.group(1).lower()
    for number, name in enumerate(_ENGLISH_MONTHS, 1):
        if word in (name, name[:3]) or (word == "sept" and number == 9):
            return f"{match.group(2)}-{number:02d}"
    return None
