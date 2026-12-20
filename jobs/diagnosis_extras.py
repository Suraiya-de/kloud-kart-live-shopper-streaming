"""Two evidence files behind data_findings.md that the pipeline tables cannot give:
price consistency (F-06, F-07) and the same content under different ids (F-15).

Reads the feed files exactly as they landed, with the same rules as the pipeline
(kk_rules), and prints the two reports separated by a line of "=====".

    python3 jobs/diagnosis_extras.py --landing /tmp/orig

WHERE IT FITS
This is a diagnosis helper, not part of the live pipeline. data_findings.md
lists numbered findings (F-06, F-07, F-15). Two of them need evidence that the
database tables cannot give, because the pipeline has already cleaned the data
by the time it is stored. So this script goes back to the raw CSV files.

REPORT 1: PRICE CONSISTENCY (findings F-06 and F-07)
Each product should always have the same price. The feed breaks that in two
ways, and this report checks whether the broken rows can be repaired safely:
  * "pesewas" rows: the price is 100 times too big and the currency says "GHp"
    (pesewas; 100 pesewas = 1 Ghana cedi). Divided by 100, does the price match
    the product's usual price?
  * "cleaned-text" rows: the price is text such as "GHS 240.00" or "1,240.00".
    After stripping the extra characters, does it match the usual price?

REPORT 2: SAME CONTENT UNDER DIFFERENT IDS (finding F-15)
The pipeline treats an event id as the identity of an event. But a re-sent row
might carry a NEW id with the same content, and then it is counted twice. This
report groups accepted events by content and counts groups with more than one id.

WHAT IT PRINTS
Report 1, then a line of "=====", then report 2, all to the screen. Redirect to
files if you want to keep them (the "> file.txt" in the shell). It only reads
files; no database and nothing is written.
"""
from __future__ import annotations

import argparse
import collections
import os
import re
import sys
from decimal import ROUND_HALF_UP, Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_rules

# A product id seen at least this many times counts as a real catalogue product.
# Rarer ids (such as the made-up 50000-59999 ones) are treated as unknown.
CATALOGUE_MIN_USES = 20
# One cent (0.01), used to round money to 2 decimal places. Decimal is Python's exact
# decimal type, so 0.01 + 0.02 is exactly 0.03, unlike ordinary floating-point numbers.
CENT = Decimal("0.01")


def main() -> int:
    """Read all the feed files once, then print the two reports.

    In: command-line option --landing, the folder of events_*.csv files (read by
    argparse, Python's standard option reader).
    Out: exit code 0. Side effects: reads files and prints to the screen only.
    """
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    args = ap.parse_args()

    # Find the feed files and sort them into arrival order (landing time, then
    # name). The part inside sorted(...) is a generator expression, a compact loop;
    # "lambda p: ..." is a tiny unnamed function that says what to sort by.
    paths = sorted((os.path.join(args.landing, n) for n in os.listdir(args.landing)
                    if n.startswith("events_") and n.endswith(".csv")),
                   key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))

    # defaultdict(Counter): reading a missing key creates a fresh Counter, so
    # plain[product][price] += 1 works without setting anything up first.
    plain = collections.defaultdict(collections.Counter)     # product -> price -> rows
    pesewas = []                                             # (product, price after /100)
    cleaned = []                                             # (product, raw text, cleaned price)
    uses = collections.Counter()
    first_by_id = {}                                         # event_id -> payload (first copy wins)
    rejected_ids = set()
    minute_precision_ids = set()
    ids_without_session = set()
    # ---- pass over every line of every file ----
    for path in paths:
        landed = kk_rules.landed_time(path)
        for line in kk_rules.read_lines(path):
            # parse_line (from kk_rules, the pipeline's own rules) turns a text line into
            # a dict: ev["kind"] is "data", "header" or "blank".
            ev = kk_rules.parse_line(line, landed)
            if ev["kind"] != "data":
                continue
            # A rejected row (it would be quarantined) is skipped, but we remember its
            # id: a later row reusing that id may be a re-send of a rejected original.
            if ev["reject_reason"] is not None:
                if ev["event_id"]:
                    rejected_ids.add(ev["event_id"])
                continue
            # Tuple unpacking: two names set from one line. "flags" are data-quality
            # warnings the parser attaches, e.g. "price_in_pesewas".
            pid, flags = ev["product_id"], ev["dq_flags"]
            if pid is not None:
                uses[pid] += 1
            # First copy of each event id wins, as in the pipeline. We keep its content
            # ("payload"), type and time for report 2.
            if ev["event_id"] not in first_by_id:
                first_by_id[ev["event_id"]] = (kk_rules.payload(ev), ev["event_type"], ev["event_time"])
                if "time_minute_precision" in flags:
                    minute_precision_ids.add(ev["event_id"])
                if ev["session_id"] is None:
                    ids_without_session.add(ev["event_id"])
            # Price in cedis. For pesewas rows the parser has ALREADY divided by 100.
            price = ev["unit_price_ghs"]
            # Without a product we cannot compare against a usual price.
            if pid is None:
                continue
            if "price_in_pesewas" in flags and price is not None:
                pesewas.append((pid, price))
            elif "price_not_a_number" in flags:
                raw = (ev["source_price"] or "").strip()
                # Regular expressions (regex), step by step:
                #   raw.replace(",", "")        drops thousands commas: "1,240.00" -> "1240.00"
                #   re.sub(r"[^0-9.]", "", ...) removes every character that is NOT a digit
                #                               or a dot: "GHS 240.00" -> "240.00"
                text = re.sub(r"[^0-9.]", "", raw.replace(",", "")) if raw else ""
                # Accept only if what is left is a clean number (digits, optionally ".digits"),
                # the original had a digit, and it was not "N/A" or "null". Then round
                # to 2 decimal places (ROUND_HALF_UP = the usual school rounding).
                if re.fullmatch(r"[0-9]+(\.[0-9]+)?", text) and re.search(r"[0-9]", raw) and raw.lower() not in ("n/a", "null"):
                    cleaned.append((pid, raw, Decimal(text).quantize(CENT, rounding=ROUND_HALF_UP)))
            # An ordinary, healthy price row: count this price for this product.
            elif price is not None:
                plain[pid][price] += 1

    # ---- work out the answers ----
    # Set/dict comprehensions below build collections in one line.
    # catalogue: product ids seen often enough to be real products.
    catalogue = {p for p, n in uses.items() if n >= CATALOGUE_MIN_USES}
    # usual: each catalogue product's most common plain price (most_common(1) gives
    # [(price, count)], so [0][0] is the price itself).
    usual = {p: c.most_common(1)[0][0] for p, c in plain.items() if p in catalogue}
    # multi: catalogue products that show MORE than one plain price (should be none).
    multi = {p: dict(c) for p, c in plain.items() if p in catalogue and len(c) > 1}
    # Keep only the repaired rows whose product has a usual price to compare with.
    ps_known = [(p, v) for p, v in pesewas if p in usual]
    cl_known = [(p, raw, v) for p, raw, v in cleaned if p in usual]
    # unknown: product ids outside the catalogue, with the plain prices seen for them.
    unknown = {p: dict(c) for p, c in plain.items() if p not in catalogue}

    # ---- report 1: price consistency ----
    # sum(1 for ... if ...) counts the rows that meet the condition.
    print("plain-price rows per product: distinct prices per catalogue product")
    print(f"  catalogue products with more than one plain price: {len(multi)} {multi}")
    print(f"pesewas rows: {len(ps_known)}; after /100 equal the product's usual price: "
          f"{sum(1 for p, v in ps_known if v == usual[p])}")
    print(f"cleaned-text rows: {len(cl_known)}; equal the product's usual price: "
          f"{sum(1 for p, raw, v in cl_known if v == usual[p])}")
    print(f"  cleaned-text raw values: {collections.Counter(raw for _, raw, _ in cl_known)}")
    print(f"unknown product ids (>={min(unknown) if unknown else 50000}): plain prices seen: {len(unknown)} products")

    # ---- report 2: same content under different ids ----
    print("=====")
    # Group the accepted events by content: content -> list of (id, type, time).
    # Unpacking "(payload, etype, etime)" splits each stored tuple into three names.
    groups = collections.defaultdict(list)
    for eid, (payload, etype, etime) in first_by_id.items():
        groups[payload].append((eid, etype, etime))
    # A group with more than one id is the same event stored under different ids.
    dup_groups = {k: v for k, v in groups.items() if len(v) > 1}
    # Count those groups by event type (v[0][1] is the type of the first member).
    by_type = collections.Counter(v[0][1] for v in dup_groups.values())
    # All ids that sit in some duplicate group ("_" marks a value we do not need).
    in_groups = {eid for v in dup_groups.values() for eid, _, _ in v}
    print(f"content groups with >1 accepted id: {len(dup_groups)}")
    print(f"  by event type: {dict(by_type)}")
    print(f"  involving a minute-precision timestamp: "
          f"{sum(1 for v in dup_groups.values() if any(e in minute_precision_ids for e, _, _ in v))}")
    print(f"  with no session id: {sum(1 for v in dup_groups.values() if any(e in ids_without_session for e, _, _ in v))}")
    # any(...) is True if at least one id in the group was also seen on a rejected
    # line: the likely story is that the rejected original was re-sent with a new id.
    resent = [v for v in dup_groups.values() if any(e in rejected_ids for e, _, _ in v)]
    print(f"  where one id was also seen on a rejected line (re-send of a rejected original): {len(resent)}")
    for v in resent[:1]:
        print(f"    {[(e, t, str(ts)) for e, t, ts in v]}")
    return 0


# Run main() only when this file is run directly, not when imported.
if __name__ == "__main__":
    sys.exit(main())
