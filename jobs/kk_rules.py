"""The parsing rules of kk_parse.py in plain Python (standard library only).

Used by reconcile.py (to re-derive every expected row from the files on disk,
independently of Spark) and poll_loader.py (the "simpler design" in ADR-004).
reconcile.py fails if the two implementations ever disagree on a row.
"""
from __future__ import annotations

import csv
import datetime as dt
import os
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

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
FUTURE_TOLERANCE = dt.timedelta(seconds=300)
UTC = dt.timezone.utc

_RE_PLAIN = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_RE_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$")
_RE_EPOCH = re.compile(r"^\d{12,13}$")
_RE_DMY = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
_RE_INT = re.compile(r"^-?\d+$")
_RE_PRICE = re.compile(r"^[0-9]+(\.[0-9]+)?$")
_RE_ID = re.compile(r"^e-[0-9a-f]{13}$")
_RE_QUOTED = re.compile(r'"[^"]*"')
_CENT = Decimal("0.01")


def _strip(s):
    return None if s is None else s.strip(" ")


def parse_time(t: str | None) -> tuple[dt.datetime | None, str | None]:
    """Returns (UTC time or None, format flag or None)."""
    if t is None:
        return None, None
    try:
        if _RE_PLAIN.match(t):
            return dt.datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC), None
        if _RE_ISO.match(t):
            return dt.datetime.fromisoformat(t).astimezone(UTC), "time_iso_offset"
        if _RE_EPOCH.match(t):
            return (dt.datetime(1970, 1, 1, tzinfo=UTC) + dt.timedelta(milliseconds=int(t)),
                    "time_epoch_ms")
        if _RE_DMY.match(t):
            return (dt.datetime.strptime(t, "%d/%m/%Y %H:%M").replace(tzinfo=UTC),
                    "time_minute_precision")
    except ValueError:
        return None, _flag_for_unparsed(t)
    return None, _flag_for_unparsed(t)


def _flag_for_unparsed(t: str):
    if re.search(r"T.*[+-]\d{2}:\d{2}$", t):
        return "time_iso_offset"
    if _RE_EPOCH.match(t):
        return "time_epoch_ms"
    if _RE_DMY.match(t):
        return "time_minute_precision"
    return None


def _to_decimal(s):
    try:
        d = Decimal(s)
    except (InvalidOperation, TypeError):
        return None
    if not d.is_finite():
        return None
    return d.quantize(_CENT, rounding=ROUND_HALF_UP)


def parse_line(line: str, landed: dt.datetime) -> dict:
    """One raw line -> kind, reject reason and the normalised event."""
    if line.strip(" ") == "":
        return {"kind": "blank"}
    if line.startswith("event_id,"):
        return {"kind": "header"}

    n_fields = len(_RE_QUOTED.sub("q", line).split(","))
    raw = next(csv.reader([line]), [])
    f = [(x if x != "" else None) for x in raw[:13]] + [None] * max(0, 13 - len(raw))

    event_id = _strip(f[0])
    t = _strip(f[1])
    event_time, time_flag = parse_time(t)
    et_key = re.sub(r"[^A-Za-z]", "", f[6]).lower() if f[6] is not None else None
    event_type = EVENT_TYPE.get(et_key)
    cat_key = (re.sub(r"\s+", " ", f[5].replace("&", "and")).strip(" ").lower()
               if f[5] is not None else None)
    category = CANONICAL_CATEGORY.get(cat_key)
    q = _strip(f[7])
    quantity = int(q) if q is not None and _RE_INT.match(q) else None
    currency = _strip(f[9])
    price_raw = _strip(f[8])
    price_num = (_to_decimal(price_raw)
                 if price_raw is not None and _RE_PRICE.match(price_raw) else None)
    if price_num is not None and currency == "GHp":
        unit_price = (price_num / 100).quantize(_CENT, rounding=ROUND_HALF_UP)
    else:
        unit_price = price_num
    p = _strip(f[4])
    product_id = int(p) if p is not None and _RE_INT.match(p) else None
    session_id = _strip(f[2]) or None
    customer_id = _strip(f[3]) or None
    device = _strip(f[10])
    city = f[11].split(",")[0].strip(" ") if f[11] is not None else None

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
    """The fields two copies must share to count as the same event (kk_sink._CLASSIFY)."""
    return (ev["event_time"], ev["event_type"], ev["category"], ev["session_id"],
            ev["customer_id"], ev["product_id"], ev["quantity"], ev["unit_price_ghs"],
            ev["device"], ev["city"])


def stage_row(source_file: str, landed: dt.datetime, line: str, parsed: dict) -> tuple:
    """The same tuple kk_parse produces, for kk_sink.write_batch."""
    def ts(x):
        return x.isoformat() if x is not None else None

    def s(x):
        return None if x is None else str(x)

    base = (source_file, ts(landed), line, parsed["kind"])
    if parsed["kind"] != "data":
        return base + (None,) * 18
    p = parsed
    return base + (
        p["reject_reason"], p["event_id"], ts(p["event_time"]), p["event_type"], p["category"],
        p["session_id"], p["customer_id"], s(p["product_id"]), s(p["quantity"]),
        s(p["unit_price_ghs"]), p["device"], p["city"], ",".join(p["dq_flags"]),
        p["source_event_type"], p["source_event_time"], p["source_category"],
        p["source_price"], p["source_currency"],
    )


def read_lines(path) -> list[str]:
    # Spark's text source splits on \n, \r\n and \r and drops the final terminator; so does this.
    with open(path, encoding="utf-8", newline="") as fh:
        text = fh.read()
    if text == "":
        return []
    for end in ("\r\n", "\n", "\r"):
        if text.endswith(end):
            text = text[: -len(end)]
            break
    return re.split(r"\r\n|\r|\n", text)


def landed_time(path) -> dt.datetime:
    # Spark's file_modification_time has millisecond precision; match it.
    ms = int(os.stat(path).st_mtime_ns // 1_000_000)
    return dt.datetime(1970, 1, 1, tzinfo=UTC) + dt.timedelta(milliseconds=ms)
