"""The parsing rules of kk_parse.py in plain Python (standard library only).

Where it sits in the pipeline: this is a second, independent copy of the
cleaning rules in kk_parse.py. kk_parse.py runs inside Spark; this file runs
as ordinary Python with no Spark at all.

Used by reconcile.py (to re-derive every expected row from the files on disk,
independently of Spark) and poll_loader.py (the "simpler design" in ADR-004).
reconcile.py fails if the two implementations ever disagree on a row.
Also used by tests/test_kk_rules.py.

Reading tip: each rule here mirrors one rule in kk_parse.py. Where Spark uses
F.when(...).when(...), this file uses if / elif.
"""
from __future__ import annotations

import csv
import datetime as dt
import os
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

# Lookup tables, written as Python dicts ("key": "value"). Same content as in
# kk_parse.py. The keys are the lowercased spellings we may see in the feed.
CANONICAL_CATEGORY = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
EVENT_TYPE = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}
# An event may claim to happen at most 5 minutes after its file landed.
FUTURE_TOLERANCE = dt.timedelta(seconds=300)
UTC = dt.timezone.utc

# Regular expressions ("regex"), compiled once so they run fast. A regex is a
# pattern for text: ^ is the start, $ the end, \d one digit, {4} exactly four
# of them, [+-] a plus or a minus, ? makes the part before it optional.
_RE_PLAIN = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")  # 2026-12-19 10:00:00
_RE_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$")  # ...T10:00:00+00:00
_RE_EPOCH = re.compile(r"^\d{12,13}$")  # milliseconds since 1 Jan 1970
_RE_DMY = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")  # 19/12/2026 10:00
_RE_INT = re.compile(r"^-?\d+$")  # a whole number, maybe negative
_RE_PRICE = re.compile(r"^[0-9]+(\.[0-9]+)?$")  # a plain number such as 240 or 240.50
_RE_ID = re.compile(r"^e-[0-9a-f]{13}$")  # "e-" then 13 hex digits
_RE_QUOTED = re.compile(r'"[^"]*"')  # a "quoted piece" which may hold commas
_CENT = Decimal("0.01")  # used to round money to 2 decimal places


def _strip(s):
    """Removes spaces from both ends of a text value, leaving None alone.

    Goes in: text such as "  s-1 " or None. Comes out: "s-1" or None.
    Only the space character is removed (not tabs). No side effects.
    """
    return None if s is None else s.strip(" ")


def parse_time(t: str | None) -> tuple[dt.datetime | None, str | None]:
    """Reads the event time, which arrives in four different shapes.

    Goes in: the time text, e.g. "2026-12-19 10:00:00", "19/12/2026 10:00",
    "2026-12-19T11:00:00+01:00", "1797674400000", or None.
    Comes out: a pair (time, note). The time is in UTC, or None if it could
    not be read. The note is a data-quality flag such as "time_epoch_ms", or
    None for the plain shape. A tuple is just a fixed pair of values.
    Side effects: none. It never raises; a bad time returns (None, note).
    """
    if t is None:
        return None, None
    # try/except: run the code in "try"; if it raises a ValueError (for
    # example month 13), jump to the "except" block instead of crashing.
    try:
        if _RE_PLAIN.match(t):
            return dt.datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC), None
        if _RE_ISO.match(t):
            # astimezone(UTC) converts the offset time to UTC.
            return dt.datetime.fromisoformat(t).astimezone(UTC), "time_iso_offset"
        if _RE_EPOCH.match(t):
            # epoch time = 1 Jan 1970 plus that many milliseconds
            return (dt.datetime(1970, 1, 1, tzinfo=UTC) + dt.timedelta(milliseconds=int(t)),
                    "time_epoch_ms")
        if _RE_DMY.match(t):
            return (dt.datetime.strptime(t, "%d/%m/%Y %H:%M").replace(tzinfo=UTC),
                    "time_minute_precision")
    except ValueError:
        # The shape matched but the value is impossible (e.g. day 31 of June).
        return None, _flag_for_unparsed(t)
    # No shape matched at all.
    return None, _flag_for_unparsed(t)


def _flag_for_unparsed(t: str):
    """Chooses the data-quality note for a time that could not be read.

    Why it exists: Spark (kk_parse.py) still notes the shape of a time even
    when its value is impossible, so this copy must do the same.
    Goes in: the time text. Comes out: a note such as "time_epoch_ms", or None
    when the text does not look like any known shape. No side effects.
    """
    if re.search(r"T.*[+-]\d{2}:\d{2}$", t):
        return "time_iso_offset"
    if _RE_EPOCH.match(t):
        return "time_epoch_ms"
    if _RE_DMY.match(t):
        return "time_minute_precision"
    return None


def _to_decimal(s):
    """Turns text into a money value rounded to 2 decimal places.

    Goes in: text such as "240" or "240.456". Comes out: Decimal("240.00") or
    Decimal("240.46"), or None if it is not a finite number. Decimal is used
    instead of float so money is exact. Rounding is "half up" (0.005 -> 0.01).
    Side effects: none. It never raises.
    """
    try:
        d = Decimal(s)
    except (InvalidOperation, TypeError):
        return None
    # Decimal accepts words such as "NaN" and "Infinity"; they are not prices.
    if not d.is_finite():
        return None
    return d.quantize(_CENT, rounding=ROUND_HALF_UP)


def parse_line(line: str, landed: dt.datetime) -> dict:
    """One raw line -> kind, reject reason and the normalised event.

    Why it exists: it is the plain-Python twin of kk_parse.parse().
    Goes in: line, one raw CSV line as text; landed, the time its file landed
    (a timezone-aware datetime), used to catch events dated in the future.
    Comes out: a dict (a set of named values).
      - For a blank or header line: {"kind": "blank"} or {"kind": "header"}.
      - For a data line: "kind": "data", "reject_reason" (None when the line is
        good, else a short code such as "bad_quantity"), the cleaned fields,
        "dq_flags" (a list of repair notes) and the "source_*" original text.
    Side effects: none. Bad input is reported through reject_reason, not by
    raising an error.
    """
    if line.strip(" ") == "":
        return {"kind": "blank"}
    if line.startswith("event_id,"):
        return {"kind": "header"}

    # Count the columns, ignoring commas inside quotes (replace each quoted
    # piece by "q" first).
    n_fields = len(_RE_QUOTED.sub("q", line).split(","))
    # csv.reader understands quotes. It wants a list of lines, so wrap ours in
    # [line]. next(..., []) takes the first parsed row, or an empty list.
    raw = next(csv.reader([line]), [])
    # Build exactly 13 values f[0]..f[12]. This list comprehension turns empty
    # strings into None; the "+ [None] * ..." pads short rows with None.
    f = [(x if x != "" else None) for x in raw[:13]] + [None] * max(0, 13 - len(raw))

    event_id = _strip(f[0])
    t = _strip(f[1])
    # "event_time, time_flag = ..." is tuple unpacking: the function returns a
    # pair and each half goes into its own variable.
    event_time, time_flag = parse_time(t)
    # Event type: keep letters only, lowercase, then look up the official name.
    et_key = re.sub(r"[^A-Za-z]", "", f[6]).lower() if f[6] is not None else None
    # .get(key) returns None when the key is missing, like null in Spark.
    event_type = EVENT_TYPE.get(et_key)
    # Category: "&" becomes "and", repeated spaces collapse, trim, lowercase.
    cat_key = (re.sub(r"\s+", " ", f[5].replace("&", "and")).strip(" ").lower()
               if f[5] is not None else None)
    category = CANONICAL_CATEGORY.get(cat_key)
    q = _strip(f[7])
    quantity = int(q) if q is not None and _RE_INT.match(q) else None
    currency = _strip(f[9])
    price_raw = _strip(f[8])
    # Only a plain number counts as a price (F-07 in data_findings.md).
    price_num = (_to_decimal(price_raw)
                 if price_raw is not None and _RE_PRICE.match(price_raw) else None)
    # GHp means the price is in pesewas; 100 pesewas = 1 cedi (F-06).
    if price_num is not None and currency == "GHp":
        unit_price = (price_num / 100).quantize(_CENT, rounding=ROUND_HALF_UP)
    else:
        unit_price = price_num
    p = _strip(f[4])
    product_id = int(p) if p is not None and _RE_INT.match(p) else None
    # "x or None": an empty string counts as false, so "" becomes None.
    session_id = _strip(f[2]) or None
    customer_id = _strip(f[3]) or None
    device = _strip(f[10])
    # Keep only the part before the first comma: "Accra, Greater Accra" -> "Accra".
    city = f[11].split(",")[0].strip(" ") if f[11] is not None else None

    # Pick the reject reason. The first failing check wins, in the same order
    # as kk_parse.py. None means the line is good.
    if n_fields < 12:
        reason = "truncated_row"
    elif n_fields > 13:
        reason = "too_many_fields"
    elif event_id is None or not _RE_ID.match(event_id):
        reason = "bad_event_id"
    elif event_time is None:
        reason = "bad_event_time"
    elif event_time > landed + FUTURE_TOLERANCE:
        reason = "future_event_time"
    elif event_type is None:
        reason = "unknown_event_type"
    elif category is None:
        reason = "unknown_category"
    elif quantity is None or quantity <= 0:
        reason = "bad_quantity"
    elif currency not in ("GHS", "GHp"):
        reason = "unknown_currency"
    else:
        reason = None

    # The list of repair notes. The inner "x if condition else None" gives a
    # note or None, and the trailing "if x" drops the Nones. This is a list
    # comprehension: [item for item in things if test].
    flags = [x for x in (
        time_flag,
        "category_respelled" if cat_key is not None and f[5] != category else None,
        "price_in_pesewas" if currency == "GHp" else None,
        "price_not_a_number" if price_raw is not None and price_num is None else None,
        "price_missing" if price_num is None else None,
        "product_missing" if product_id is None else None,
        "session_missing" if session_id is None else None,
        "city_trimmed" if f[11] is not None and f[11] != city else None,
        "extra_column" if n_fields == 13 else None,
    ) if x]

    return {
        "kind": "data", "reject_reason": reason, "n_fields": n_fields,
        "event_id": event_id, "event_time": event_time, "event_type": event_type,
        "category": category, "session_id": session_id, "customer_id": customer_id,
        "product_id": product_id, "quantity": quantity, "unit_price_ghs": unit_price,
        "device": device, "city": city, "dq_flags": flags,
        "source_event_type": f[6], "source_event_time": f[1], "source_category": f[5],
        "source_price": f[8], "source_currency": f[9],
    }


def payload(ev: dict) -> tuple:
    """The fields two copies must share to count as the same event (kk_sink._CLASSIFY).

    Why it exists: when the same event_id appears twice, the sink asks "is it
    the same content?". Same content means a harmless duplicate; different
    content means a conflict. reconcile.py uses this to repeat that decision.
    Goes in: a dict from parse_line() for a data line.
    Comes out: a tuple of the ten content fields. Tuples compare field by
    field, so two tuples are equal only if every field matches.
    Side effects: none.
    """
    return (ev["event_time"], ev["event_type"], ev["category"], ev["session_id"],
            ev["customer_id"], ev["product_id"], ev["quantity"], ev["unit_price_ghs"],
            ev["device"], ev["city"])


def stage_row(source_file: str, landed: dt.datetime, line: str, parsed: dict) -> tuple:
    """The same tuple kk_parse produces, for kk_sink.write_batch.

    Why it exists: the Spark job and the plain-Python loader must hand the
    sink identical rows. This turns a parse_line() result into the 22-value
    row, in the order of kk_sink.STAGE_COLUMNS, with every value as text.
    Goes in: source_file, the file name; landed, when it landed; line, the raw
    line; parsed, the dict returned by parse_line(line, landed).
    Comes out: a tuple of 22 values (text or None).
    Side effects: none.
    """
    def ts(x):
        """Turns a datetime into ISO text ("2026-12-19T10:00:00+00:00"), or None."""
        return x.isoformat() if x is not None else None

    def s(x):
        """Turns any value (e.g. a number) into text, or None if it is missing."""
        return None if x is None else str(x)

    base = (source_file, ts(landed), line, parsed["kind"])
    # Blank and header lines have no event fields: pad with 18 Nones.
    # "(None,) * 18" repeats a one-item tuple 18 times.
    if parsed["kind"] != "data":
        return base + (None,) * 18
    p = parsed
    # Joining two tuples with + gives one longer tuple.
    return base + (
        p["reject_reason"], p["event_id"], ts(p["event_time"]), p["event_type"], p["category"],
        p["session_id"], p["customer_id"], s(p["product_id"]), s(p["quantity"]),
        s(p["unit_price_ghs"]), p["device"], p["city"], ",".join(p["dq_flags"]),
        p["source_event_type"], p["source_event_time"], p["source_category"],
        p["source_price"], p["source_currency"],
    )


def read_lines(path) -> list[str]:
    """Reads a CSV file and splits it into lines the way Spark does.

    Why it exists: Spark's text reader and this loader must see exactly the
    same lines, or reconcile.py would report false differences.
    Goes in: path, the file's location.
    Comes out: a list of lines without line endings. An empty file gives [].
    Side effects: reads the file from disk. Raises an error if it is missing.
    """
    # Spark's text source splits on \n, \r\n and \r and drops the final terminator; so does this.
    # "with open(...) as fh" opens the file and closes it again afterwards,
    # even if an error happens. newline="" stops Python rewriting line endings.
    with open(path, encoding="utf-8", newline="") as fh:
        text = fh.read()
    if text == "":
        return []
    # Drop one final line ending, if present (the first kind that matches).
    for end in ("\r\n", "\n", "\r"):
        if text.endswith(end):
            text = text[: -len(end)]
            break
    return re.split(r"\r\n|\r|\n", text)


def landed_time(path) -> dt.datetime:
    """Returns when a file landed, taken from its last-modified time.

    Why it exists: the pipeline measures delay from the moment a file landed,
    and Spark uses the file's modification time for that.
    Goes in: path, the file's location.
    Comes out: a UTC datetime, to millisecond precision.
    Side effects: reads the file's metadata from disk (not its contents).
    """
    # Spark's file_modification_time has millisecond precision; match it.
    # st_mtime_ns is nanoseconds; "//" is whole-number division, so dividing
    # by 1,000,000 gives milliseconds.
    ms = int(os.stat(path).st_mtime_ns // 1_000_000)
    return dt.datetime(1970, 1, 1, tzinfo=UTC) + dt.timedelta(milliseconds=ms)
