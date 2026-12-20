"""Profiles a folder of feed files for data_findings.md (standard library only).

Reads the files exactly as they landed, independent of the pipeline, and
counts every defect class the diagnosis ranks. Output: one JSON document.

    python3 jobs/profile_feed.py --landing <folder of feed files>
        --out results/diagnosis/profile_e2e_run.json
(one command; wrapped here to fit the page)

WHERE IT FITS
This is a diagnosis tool, not part of the live pipeline. Before building the
pipeline we need to know how dirty the feed is. This script reads the CSV
files from the landing folder (the ones event_generator.py wrote) and counts
things: bad prices, repeated rows, late events, missing headers and so on.
"Standard library only" means it needs no extra installs, just Python itself.

HOW IT READS A ROW
It reuses the same parsing rules as the real pipeline (jobs/kk_rules.py), so the
counts match what the pipeline would see. kk_rules.parse_line() turns one text
line into a dictionary (a "dict": named values, like p["event_id"]) with a
"kind" (data, header or blank), an optional "reject_reason" (why the row would
be quarantined, i.e. set aside) and "dq_flags" (data-quality warnings such as
"price_in_pesewas" or "product_missing").

WHAT IT PRINTS AND WRITES
  * writes the full profile as JSON to the --out path (folders are created);
  * prints a short summary (files, rows, rows per second, distinct ids,
    repeat rows, quarantine reasons) to the screen.
It only reads the landing folder. It never changes it or touches the database.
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
import kk_rules

# Lateness buckets, in seconds: (from, up to but not including, label).
# "Lateness" = time the file landed minus the time the event says it happened.
# 10**9 means ten to the power nine, a number big enough to mean "no upper limit".
LATE_BANDS = [(0, 60, "under 1 min"), (60, 1800, "1-30 min"), (1800, 7200, "30 min-2 h"),
              (7200, 10**9, "over 2 h")]


def main() -> int:
    """Profile every feed file in the landing folder and write the JSON report.

    Why: data_findings.md needs hard numbers on every kind of defect.
    In: command-line options read by argparse (Python's standard option
    reader): --landing is the folder of events_*.csv files, --out is the JSON
    file to write.
    Out: exit code 0. Side effects: creates/overwrites the --out file and
    prints a summary. Reads files only; no database.
    """
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    # List comprehension: build a list of full paths for files named events_*.csv.
    paths = [os.path.join(args.landing, n) for n in os.listdir(args.landing)
             if n.startswith("events_") and n.endswith(".csv")]
    # Sort into arrival order: by the time each file landed (its modified time),
    # then by name. "lambda p: ..." is a tiny unnamed function saying how to rank
    # each path; a tuple (a, b) sorts by a first, then b.
    paths.sort(key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))
    # Files starting with "." are hidden temporary files (e.g. ".x.partial").
    hidden = [n for n in os.listdir(args.landing) if n.startswith(".")]

    # collections.Counter is a dict that counts: c["files"] += 1 works even the first
    # time, starting from 0. It is used for almost every tally below.
    c = collections.Counter()           # general tallies (files, rows, event types...)
    reasons = collections.Counter()     # why rows would be quarantined
    flags = collections.Counter()       # data-quality warnings
    # What values appear in each text column, to expose spelling variants.
    spellings = {"event_type": collections.Counter(), "category": collections.Counter(),
                 "currency": collections.Counter(), "city": collections.Counter(),
                 "device": collections.Counter()}
    bad_price_text = collections.Counter()   # price texts that are not a number
    bad_qty = collections.Counter()          # quantities of zero or below
    bad_time_text = collections.Counter()    # event times that cannot be read
    product_freq = collections.Counter()     # how often each product id appears
    rows_per_file = []                       # data rows in each file
    field_counts = collections.Counter()     # how many columns each row has
    lag_bands = collections.Counter()        # how many events fall in each lateness band
    lags = []                                # every lateness in seconds
    late_cross_day = 0                       # events dated before the day they landed
    late_cross_day_purchases = 0             # ...of which purchases
    seqs = []                                # file sequence numbers
    name_vs_mtime = []                       # file-name time vs file modified time
    # event_id -> its content, from the FIRST time we saw that id (later copies
    # are compared against it). first_file remembers which file that was.
    first_seen: dict[str, tuple] = {}
    first_file: dict[str, str] = {}
    dup_kinds = collections.Counter()        # kinds of repeated rows
    conflict_examples = []                   # up to 3 examples of same id, new content
    quarantined_ids = set()                  # a set holds each value once
    # defaultdict(set): reading a missing key creates an empty set. It maps
    # content -> the set of event ids carrying that content.
    content_keys = collections.defaultdict(set)
    conflict_keys = []
    dup_types = collections.Counter()
    conflict_types = collections.Counter()

    # ---- pass over every file, in arrival order ----
    for path in paths:
        name = os.path.basename(path)
        landed = kk_rules.landed_time(path)
        # File names look like events_000042_20260301T140509.csv. Part [1] is the
        # sequence number. Part [2] minus the last 4 characters (".csv") is the
        # time the generator stamped on the file.
        seqs.append(int(name.split("_")[1]))
        stamp = dt.datetime.strptime(name.split("_")[2][:-4], "%Y%m%dT%H%M%S")
        name_vs_mtime.append((landed.replace(tzinfo=None) - stamp).total_seconds())
        lines = kk_rules.read_lines(path)
        c["files"] += 1
        has_header = bool(lines) and lines[0].startswith("event_id,")
        c["files_with_header" if has_header else "files_without_header"] += 1
        # A normal header has 11 commas (12 columns); 12 commas means one extra column.
        if has_header and lines[0].count(",") == 12:
            c["files_with_extra_column_header"] += 1
        data_in_file = 0
        ids_in_file = collections.Counter()   # how many times each id appears in THIS file
        for line in lines:
            p = kk_rules.parse_line(line, landed)
            # Header and blank lines are only counted (f-string builds the key name
            # such as "lines_header"); "continue" jumps to the next line.
            if p["kind"] != "data":
                c[f"lines_{p['kind']}"] += 1
                continue
            data_in_file += 1
            c["data_rows"] += 1
            field_counts[p["n_fields"]] += 1
            # Re-read the line as raw text fields, to see the original spellings
            # before the pipeline cleans them. Each "if len(raw) > N" guards against
            # truncated lines that are too short to have that column.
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
            # A price text exists but could not be turned into a number.
            if p["source_price"] is not None and p["unit_price_ghs"] is None:
                bad_price_text[p["source_price"]] += 1
            if p["source_price"] is None:
                bad_price_text["<empty>"] += 1
            if p["quantity"] is not None and p["quantity"] <= 0:
                bad_qty[p["quantity"]] += 1
            # Time unreadable, on a row long enough to have a time column at all.
            if p["event_time"] is None and p["n_fields"] >= 12:
                bad_time_text[p["source_event_time"] or "<empty>"] += 1
            if p["product_id"] is not None:
                product_freq[p["product_id"]] += 1
            # Rows the pipeline would quarantine are counted and skipped here; they
            # take no part in the duplicate analysis below.
            if p["reject_reason"]:
                reasons[p["reject_reason"]] += 1
                if p["event_id"]:
                    quarantined_ids.add(p["event_id"])
                continue
            eid = p["event_id"]
            ids_in_file[eid] += 1
            # "key" is the row's content (time, type, category, price...) as a tuple.
            # Two copies with the same key are the same event.
            key = kk_rules.payload(p)
            content_keys[key].add(eid)
            # Three cases: (1) id never seen = a new event; (2) seen, same content =
            # a repeat; (3) seen, different content = a conflict.
            if eid not in first_seen:
                first_seen[eid] = key
                first_file[eid] = name
                # Lateness of this event: when its file landed minus when it happened.
                lag = (landed - p["event_time"]).total_seconds()
                lags.append(lag)
                # Tuple unpacking: each band is split into lo, hi and label.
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
        # An id seen n times in one file has n - 1 surplus copies. This adds those up.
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

    # Gaps in file numbering: zip pairs each number with the next one; a step other
    # than 1 means files are missing.
    gaps = [b - a for a, b in zip(sorted(seqs), sorted(seqs)[1:]) if b - a != 1]
    # A product seen 20+ times is treated as a real catalogue product; rarer ids
    # (such as 50000-59999) are probably invalid. The {p: n ...} form is a dict
    # comprehension.
    known_products = sorted(p for p, n in product_freq.items() if n >= 20)
    rare_products = {p: n for p, n in product_freq.items() if n < 20}
    first_mtime = kk_rules.landed_time(paths[0]) if paths else None
    last_mtime = kk_rules.landed_time(paths[-1]) if paths else None
    span = (last_mtime - first_mtime).total_seconds() if paths else 0

    # Assemble the report as one dict, which json.dump turns into the JSON file.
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
        # k[7:] cuts off the first 7 characters ("events_") to leave the type name.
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
            # quantiles(n=20) cuts the data into 20 slices; the 19th cut is the 95th percentile.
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
    # Make the output folder if needed, then write the JSON. "with" closes the file for us;
    # default=str writes values JSON cannot store (like dates) as text.
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
    # Print only the headline numbers, picked from the report by key.
    print(json.dumps({k: out[k] for k in ("files", "data_rows", "data_rows_per_second_over_span",
                                          "distinct_event_ids_accepted", "repeat_rows",
                                          "quarantine_reasons")}, indent=2))
    return 0


# Run main() only when this file is run directly, not when imported.
if __name__ == "__main__":
    sys.exit(main())
