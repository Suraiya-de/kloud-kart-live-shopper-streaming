"""Two evidence files behind data_findings.md that the pipeline tables cannot give:
price consistency (F-06, F-07) and the same content under different ids (F-15).

Reads the feed files exactly as they landed, with the same rules as the pipeline
(kk_rules), and prints the two reports separated by a line of "=====".

    python3 jobs/diagnosis_extras.py --landing /tmp/orig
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

CATALOGUE_MIN_USES = 20
CENT = Decimal("0.01")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    args = ap.parse_args()

    paths = sorted((os.path.join(args.landing, n) for n in os.listdir(args.landing)
                    if n.startswith("events_") and n.endswith(".csv")),
                   key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))

    plain = collections.defaultdict(collections.Counter)     # product -> price -> rows
    pesewas = []                                             # (product, price after /100)
    cleaned = []                                             # (product, raw text, cleaned price)
    uses = collections.Counter()
    first_by_id = {}                                         # event_id -> payload (first copy wins)
    rejected_ids = set()
    minute_precision_ids = set()
    ids_without_session = set()
    for path in paths:
        landed = kk_rules.landed_time(path)
        for line in kk_rules.read_lines(path):
            ev = kk_rules.parse_line(line, landed)
            if ev["kind"] != "data":
                continue
            if ev["reject_reason"] is not None:
                if ev["event_id"]:
                    rejected_ids.add(ev["event_id"])
                continue
            pid, flags = ev["product_id"], ev["dq_flags"]
            if pid is not None:
                uses[pid] += 1
            if ev["event_id"] not in first_by_id:
                first_by_id[ev["event_id"]] = (kk_rules.payload(ev), ev["event_type"], ev["event_time"])
                if "time_minute_precision" in flags:
                    minute_precision_ids.add(ev["event_id"])
                if ev["session_id"] is None:
                    ids_without_session.add(ev["event_id"])
            price = ev["unit_price_ghs"]
            if pid is None:
                continue
            if "price_in_pesewas" in flags and price is not None:
                pesewas.append((pid, price))
            elif "price_not_a_number" in flags:
                raw = (ev["source_price"] or "").strip()
                text = re.sub(r"[^0-9.]", "", raw.replace(",", "")) if raw else ""
                if re.fullmatch(r"[0-9]+(\.[0-9]+)?", text) and re.search(r"[0-9]", raw) and raw.lower() not in ("n/a", "null"):
                    cleaned.append((pid, raw, Decimal(text).quantize(CENT, rounding=ROUND_HALF_UP)))
            elif price is not None:
                plain[pid][price] += 1

    catalogue = {p for p, n in uses.items() if n >= CATALOGUE_MIN_USES}
    usual = {p: c.most_common(1)[0][0] for p, c in plain.items() if p in catalogue}
    multi = {p: dict(c) for p, c in plain.items() if p in catalogue and len(c) > 1}
    ps_known = [(p, v) for p, v in pesewas if p in usual]
    cl_known = [(p, raw, v) for p, raw, v in cleaned if p in usual]
    unknown = {p: dict(c) for p, c in plain.items() if p not in catalogue}

    print("plain-price rows per product: distinct prices per catalogue product")
    print(f"  catalogue products with more than one plain price: {len(multi)} {multi}")
    print(f"pesewas rows: {len(ps_known)}; after /100 equal the product's usual price: "
          f"{sum(1 for p, v in ps_known if v == usual[p])}")
    print(f"cleaned-text rows: {len(cl_known)}; equal the product's usual price: "
          f"{sum(1 for p, raw, v in cl_known if v == usual[p])}")
    print(f"  cleaned-text raw values: {collections.Counter(raw for _, raw, _ in cl_known)}")
    print(f"unknown product ids (>={min(unknown) if unknown else 50000}): plain prices seen: {len(unknown)} products")

    print("=====")
    groups = collections.defaultdict(list)
    for eid, (payload, etype, etime) in first_by_id.items():
        groups[payload].append((eid, etype, etime))
    dup_groups = {k: v for k, v in groups.items() if len(v) > 1}
    by_type = collections.Counter(v[0][1] for v in dup_groups.values())
    in_groups = {eid for v in dup_groups.values() for eid, _, _ in v}
    print(f"content groups with >1 accepted id: {len(dup_groups)}")
    print(f"  by event type: {dict(by_type)}")
    print(f"  involving a minute-precision timestamp: "
          f"{sum(1 for v in dup_groups.values() if any(e in minute_precision_ids for e, _, _ in v))}")
    print(f"  with no session id: {sum(1 for v in dup_groups.values() if any(e in ids_without_session for e, _, _ in v))}")
    resent = [v for v in dup_groups.values() if any(e in rejected_ids for e, _, _ in v)]
    print(f"  where one id was also seen on a rejected line (re-send of a rejected original): {len(resent)}")
    for v in resent[:1]:
        print(f"    {[(e, t, str(ts)) for e, t, ts in v]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
