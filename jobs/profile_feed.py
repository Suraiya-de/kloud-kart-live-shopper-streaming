"""Profiles a folder of feed files for data_findings.md (standard library only).

Reads the files exactly as they landed, independent of the pipeline, and
counts every defect class the diagnosis ranks. Output: one JSON document.

    python3 jobs/profile_feed.py --landing data/feed_normal --out results/diagnosis/profile_normal.json
"""
from __future__ import annotations

import argparse
import collections
import csv
import datetime as dt
import json
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_rules  # noqa: E402

LATE_BANDS = [(0, 60, "under 1 min"), (60, 1800, "1-30 min"), (1800, 7200, "30 min-2 h"),
              (7200, 10**9, "over 2 h")]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    paths = [os.path.join(args.landing, n) for n in os.listdir(args.landing)
             if n.startswith("events_") and n.endswith(".csv")]
    paths.sort(key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))
    hidden = [n for n in os.listdir(args.landing) if n.startswith(".")]

    c = collections.Counter()
    reasons = collections.Counter()
    flags = collections.Counter()
    spellings = {"event_type": collections.Counter(), "category": collections.Counter(),
                 "currency": collections.Counter(), "city": collections.Counter(),
                 "device": collections.Counter()}
    bad_price_text = collections.Counter()
    bad_qty = collections.Counter()
    bad_time_text = collections.Counter()
    product_freq = collections.Counter()
    rows_per_file = []
    field_counts = collections.Counter()
    lag_bands = collections.Counter()
    lags = []
    late_cross_day = 0
    late_cross_day_purchases = 0
    seqs = []
    name_vs_mtime = []
    first_seen: dict[str, tuple] = {}
    first_file: dict[str, str] = {}
    dup_kinds = collections.Counter()
    conflict_examples = []
    quarantined_ids = set()
    content_keys = collections.defaultdict(set)
    conflict_keys = []
    dup_types = collections.Counter()
    conflict_types = collections.Counter()

    for path in paths:
        name = os.path.basename(path)
        landed = kk_rules.landed_time(path)
        seqs.append(int(name.split("_")[1]))
        stamp = dt.datetime.strptime(name.split("_")[2][:-4], "%Y%m%dT%H%M%S")
        name_vs_mtime.append((landed.replace(tzinfo=None) - stamp).total_seconds())
        lines = kk_rules.read_lines(path)
        c["files"] += 1
        has_header = bool(lines) and lines[0].startswith("event_id,")
        c["files_with_header" if has_header else "files_without_header"] += 1
        if has_header and lines[0].count(",") == 12:
            c["files_with_extra_column_header"] += 1
        data_in_file = 0
        ids_in_file = collections.Counter()
        for line in lines:
            p = kk_rules.parse_line(line, landed)
            if p["kind"] != "data":
                c[f"lines_{p['kind']}"] += 1
                continue
            data_in_file += 1
            c["data_rows"] += 1
            field_counts[p["n_fields"]] += 1
            raw = next(csv.reader([line]), [])
            if len(raw) > 6:
                spellings["event_type"][raw[6]] += 1
            if len(raw) > 5:
                spellings["category"][raw[5]] += 1
            if len(raw) > 9:
                spellings["currency"][raw[9]] += 1
            if len(raw) > 11:
                spellings["city"][raw[11]] += 1
            if len(raw) > 10:
                spellings["device"][raw[10]] += 1
            for f in p["dq_flags"]:
                flags[f] += 1
            if p["source_price"] is not None and p["unit_price_ghs"] is None:
                bad_price_text[p["source_price"]] += 1
            if p["source_price"] is None:
                bad_price_text["<empty>"] += 1
            if p["quantity"] is not None and p["quantity"] <= 0:
                bad_qty[p["quantity"]] += 1
            if p["event_time"] is None and p["n_fields"] >= 12:
                bad_time_text[p["source_event_time"] or "<empty>"] += 1
            if p["product_id"] is not None:
                product_freq[p["product_id"]] += 1
            if p["reject_reason"]:
                reasons[p["reject_reason"]] += 1
                if p["event_id"]:
                    quarantined_ids.add(p["event_id"])
                continue
            eid = p["event_id"]
            ids_in_file[eid] += 1
            key = kk_rules.payload(p)
            content_keys[key].add(eid)
            if eid not in first_seen:
                first_seen[eid] = key
                first_file[eid] = name
                lag = (landed - p["event_time"]).total_seconds()
                lags.append(lag)
                for lo, hi, label in LATE_BANDS:
                    if lo <= lag < hi:
                        lag_bands[label] += 1
                if lag < 0:
                    lag_bands["negative (event after landing)"] += 1
                if p["event_time"].date() < landed.date():
                    late_cross_day += 1
                    if p["event_type"] == "purchase":
                        late_cross_day_purchases += 1
                c[f"events_{p['event_type']}"] += 1
                if p["customer_id"] is None:
                    c["events_guest"] += 1
            elif first_seen[eid] == key:
                dup_kinds["same content, same file" if first_file[eid] == name
                          else "same content, other file"] += 1
                dup_types[p["event_type"]] += 1
            else:
                dup_kinds["same id, different content"] += 1
                conflict_keys.append(key)
                conflict_types[p["event_type"]] += 1
                if len(conflict_examples) < 3:
                    conflict_examples.append({"event_id": eid, "first_file": first_file[eid],
                                              "again_in": name})
        rows_per_file.append(data_in_file)
        c["exact_dup_rows_within_file"] += sum(n - 1 for n in ids_in_file.values() if n > 1)

    # Same content under two different ids: a re-sent row given an old id whose
    # original was never stored (quarantined), so the copy is accepted as new.
    near_dups = [ids for ids in content_keys.values() if len(ids) > 1]
    reused_quarantined = len([1 for k, ids in content_keys.items() if len(ids) > 1
                              and any(i in quarantined_ids for i in ids)])

    # A conflict that is a re-send copies the content of some other accepted
    # event; a genuine id collision would carry content seen nowhere else.
    accepted_contents = set(first_seen.values())
    conflicts_copying_another_event = sum(1 for k in conflict_keys if k in accepted_contents)

    gaps = [b - a for a, b in zip(sorted(seqs), sorted(seqs)[1:]) if b - a != 1]
    known_products = sorted(p for p, n in product_freq.items() if n >= 20)
    rare_products = {p: n for p, n in product_freq.items() if n < 20}
    first_mtime = kk_rules.landed_time(paths[0]) if paths else None
    last_mtime = kk_rules.landed_time(paths[-1]) if paths else None
    span = (last_mtime - first_mtime).total_seconds() if paths else 0

    out = {
        "folder": args.landing,
        "files": c["files"],
        "hidden_files_present": hidden,
        "first_landed": str(first_mtime), "last_landed": str(last_mtime),
        "span_seconds": round(span, 1),
        "lines_header": c["lines_header"], "lines_blank": c["lines_blank"],
        "data_rows": c["data_rows"],
        "data_rows_per_second_over_span": round(c["data_rows"] / span, 2) if span else None,
        "rows_per_file": {"min": min(rows_per_file), "median": statistics.median(rows_per_file),
                          "max": max(rows_per_file)} if rows_per_file else {},
        "files_with_header": c["files_with_header"],
        "files_without_header": c["files_without_header"],
        "files_with_extra_column_header": c["files_with_extra_column_header"],
        "fields_per_row": dict(sorted(field_counts.items())),
        "quarantine_reasons": dict(reasons),
        "distinct_event_ids_accepted": len(first_seen),
        "events_by_type": {k[7:]: v for k, v in c.items() if k.startswith("events_") and k != "events_guest"},
        "events_without_customer_id": c["events_guest"],
        "repeat_rows": dict(dup_kinds),
        "exact_dup_rows_within_file": c["exact_dup_rows_within_file"],
        "repeat_rows_same_content_by_type": dict(dup_types),
        "conflict_rows_by_type": dict(conflict_types),
        "conflict_examples": conflict_examples,
        "conflicts_whose_content_equals_another_accepted_event": conflicts_copying_another_event,
        "same_content_under_different_ids": len(near_dups),
        "of_which_involving_a_quarantined_id": reused_quarantined,
        "flags_on_accepted_and_rejected_rows": dict(flags),
        "spellings": {k: dict(v.most_common()) for k, v in spellings.items()},
        "unparseable_price_text": dict(bad_price_text),
        "non_positive_quantity": {str(k): v for k, v in bad_qty.items()},
        "unparseable_event_time_text": dict(bad_time_text),
        "products_seen_20_plus_times": known_products,
        "products_seen_under_20_times": {str(k): v for k, v in sorted(rare_products.items())},
        "arrival_lag_bands_first_copies": dict(lag_bands),
        "arrival_lag_seconds": {
            "p50": round(statistics.median(lags), 1) if lags else None,
            "p95": round(statistics.quantiles(lags, n=20)[18], 1) if len(lags) > 20 else None,
            "max": round(max(lags), 1) if lags else None,
        },
        "events_dated_before_their_landing_day": late_cross_day,
        "purchases_dated_before_their_landing_day": late_cross_day_purchases,
        "file_sequence_first_last": [min(seqs), max(seqs)] if seqs else [],
        "file_sequence_gaps": gaps,
        "mtime_minus_filename_stamp_seconds": {
            "min": round(min(name_vs_mtime), 1), "max": round(max(name_vs_mtime), 1)} if name_vs_mtime else {},
    }
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
    print(json.dumps({k: out[k] for k in ("files", "data_rows", "data_rows_per_second_over_span",
                                          "distinct_event_ids_accepted", "repeat_rows",
                                          "quarantine_reasons")}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
