r"""Proves raw events and scoreboard counts against the feed files, row by row.

Re-derives, from the files on disk and kk_rules.py alone, what every table
should hold, then compares with one consistent snapshot of the database. Only
files the database says it has read are compared; files still waiting are
listed as in flight. Exit status 0 = every check passed.

    .\kk.ps1 reconcile            (runs this inside the Spark container)

WHERE IT FITS
This is the final audit of the pipeline. The Spark job reads CSV files and
writes rows to PostgreSQL. This script asks: "did every row end up where it
should?" It works in two independent ways and compares them:

  1. Expected: read the CSV files again, apply the same rules (jobs/kk_rules.py),
     and work out what the tables SHOULD contain.
  2. Actual: read what the tables DO contain (live.events, live.scoreboard_minute,
     live.quarantine, live.ingested_files).

If the two agree, the pipeline lost nothing, invented nothing and counted
duplicates once. Every data row must land in exactly one of four buckets:
inserted (new), duplicate (same id, same content), conflict (same id,
different content) or quarantined (rejected, with a reason).

HOW IT IS RUN
Normally through the .\kk.ps1 reconcile wrapper. By hand (database connection
settings come from PG* environment variables, which psycopg reads itself):

    python jobs/reconcile.py --landing /data/landing --archive /data/archive \
        --json results/reconcile.json

  --landing   folder holding the feed files (required)
  --archive   folder of files already moved out of landing (optional)
  --json      also save the result as JSON (optional)

WHAT IT PRINTS
A summary table, the "rows balance" line, one [PASS] or [FAIL] line per check
and a final "RESULT: PASS" or "RESULT: FAIL". The exit code is 0 for PASS and
1 for FAIL, so scripts can react to it. Read-only: it never changes the database.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import os
import sys
from decimal import ROUND_HALF_UP, Decimal

import kk_rules
import kk_sink
import psycopg


def _lag_seconds(landed: dt.datetime, event_time: dt.datetime) -> int:
    """How many whole seconds late an event was: file landing time minus event time.

    Why: the live scoreboard ignores events that are too late, and this must give
    the same answer as the database does, including how it rounds.
    In: landed and event_time, both datetimes, e.g. 14:05:10.500 and 14:05:00.
    Out: a whole number of seconds (here 11, because 10.5 rounds up).
    Decimal is Python's exact-decimal number type, used so rounding is not
    disturbed by binary floating-point errors.
    """
    # PostgreSQL's numeric -> integer cast rounds half away from zero; match it
    secs = Decimal((landed - event_time) / dt.timedelta(microseconds=1)) / Decimal(1_000_000)
    return int(secs.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def expected_from_files(files: list[str]) -> dict:
    """Work out, from the CSV files alone, what the database SHOULD hold.

    Why: this is the "expected" side of the audit. It follows the same rules
    as the pipeline: the first copy of an event id wins, later copies are
    duplicates (same content) or conflicts (different content), and invalid rows
    are quarantined.
    In: files, a list of file paths already sorted in arrival order (oldest first).
    Out: a dict with three parts:
      "events"     event_id -> the first accepted copy of that event
      "per_file"   file name -> counts (header, blank, data_rows, inserted,
                   duplicates, conflicts, quarantined)
      "quarantine" rejection reason -> number of rows
    Side effects: reads the files; nothing is written.
    """
    events: dict[str, dict] = {}
    per_file = {}
    # Counter = a dict that counts. c["x"] += 1 works even for a new key.
    quarantine = collections.Counter()
    for path in files:
        name = os.path.basename(path)
        landed = kk_rules.landed_time(path)
        c = collections.Counter()
        for line in kk_rules.read_lines(path):
            # parse_line turns a text line into a dict: its "kind" is "data",
            # "header" or "blank"; data rows also get "reject_reason" (None if valid).
            p = kk_rules.parse_line(line, landed)
            # Header and blank lines are only counted, not stored.
            if p["kind"] != "data":
                c[p["kind"]] += 1
                continue
            c["data_rows"] += 1
            # Invalid row: count the reason and move on (it goes to quarantine).
            if p["reject_reason"]:
                c["quarantined"] += 1
                quarantine[p["reject_reason"]] += 1
                continue
            # events.get returns None when the id has not been seen before.
            first = events.get(p["event_id"])
            if first is None:
                p["landed"] = landed
                p["source_file"] = name
                events[p["event_id"]] = p
                c["inserted"] += 1
            # payload() is the content of the row as a tuple. Same id and same content
            # is a harmless repeat; same id but different content is a conflict.
            elif kk_rules.payload(first) == kk_rules.payload(p):
                c["duplicates"] += 1
            else:
                c["conflicts"] += 1
        per_file[name] = c
    return {"events": events, "per_file": per_file, "quarantine": quarantine}


def expected_scoreboard(events: dict) -> dict:
    """Work out the per-minute scoreboard the files imply.

    Why: the scoreboard is the live "what is happening now" table; we must prove
    its numbers by counting again from scratch.
    In: events, the "events" dict from expected_from_files.
    Out: a dict keyed by (minute, category). Each value is a tuple
    (views, cart_adds, purchases, purchase_units, revenue_ghs), e.g.
    (12, 4, 1, 2, Decimal("480.00")). Events that landed more than
    kk_sink.LIVE_LAG_LIMIT_S seconds (30 minutes) after they happened are left
    out, because the live board ignores very late events.
    """
    # defaultdict with a factory: the first time a key is used, it starts as a list
    # of four zeros plus an exact 0.00. "lambda: ..." is a tiny unnamed function
    # that builds that starting list.
    board = collections.defaultdict(lambda: [0, 0, 0, 0, Decimal("0.00")])
    for e in events.values():
        # Too late for the live board: skip it.
        if _lag_seconds(e["landed"], e["event_time"]) > kk_sink.LIVE_LAG_LIMIT_S:
            continue
        # The scoreboard cell: the event's minute (seconds cut off) and its category.
        key = (e["event_time"].replace(second=0, microsecond=0), e["category"])
        b = board[key]
        if e["event_type"] == "view":
            b[0] += 1                      # views
        elif e["event_type"] == "cart_add":
            b[1] += 1                      # cart adds
        else:                              # anything else is a purchase
            b[2] += 1                      # purchases
            b[3] += e["quantity"]          # units bought
            # Revenue = quantity x price, only when the price is known.
            if e["unit_price_ghs"] is not None:
                b[4] += e["quantity"] * e["unit_price_ghs"]
    # Dict comprehension: same keys, but each list turned into a tuple so it can be
    # compared directly with what the database returns.
    return {k: tuple(v) for k, v in board.items()}


def snapshot(conn) -> dict:
    """Read the "actual" side: what the database holds right now.

    Why: the streaming job may still be writing. Reading everything inside one
    transaction at REPEATABLE READ isolation gives one frozen, consistent view, so
    the tables cannot disagree just because they were read at different moments.
    In: conn, an open psycopg (PostgreSQL) connection.
    Out: a dict with "files" (per-file counts), "events" (event_id -> columns),
    "board" ((minute, category) -> counts), "counted_live" (number of events counted
    on the live board), "quarantine" (reason -> count) and "daily" (purchases per day).
    Side effects: runs read-only queries.
    """
    # "with" runs the block as one transaction and ends it cleanly afterwards.
    with conn.transaction():
        cur = conn.cursor()
        # Freeze the view of the data for the rest of this transaction.
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        # Show times in UTC so they compare equal to the times parsed from files.
        cur.execute("SET LOCAL TimeZone = 'UTC'")
        # SQL: one row per file the database has finished reading, with its counts.
        # DISTINCT ON (file_name) keeps one row per file (the earliest commit, because of
        # ORDER BY ... committed_at), in case a file was recorded more than once.
        cur.execute("""
            SELECT DISTINCT ON (file_name) file_name, header_lines, blank_lines, data_rows,
                   inserted, duplicates, conflicts, quarantined
            FROM live.ingested_files
            ORDER BY file_name, committed_at""")
        # Dict comprehension: file name -> a dict of its counts. zip pairs the names
        # on the left with the column values r[1:] (everything after the file name).
        files = {r[0]: dict(zip(("header", "blank", "data_rows", "inserted", "duplicates",
                                 "conflicts", "quarantined"), r[1:])) for r in cur.fetchall()}
        # SQL: every stored event. These column values are compared to the files.
        cur.execute("""
            SELECT event_id, event_time, event_type, category, session_id, customer_id,
                   product_id, quantity, unit_price_ghs, device, city
            FROM live.events""")
        events = {r[0]: tuple(r[1:]) for r in cur.fetchall()}
        # SQL: every scoreboard cell (minute x category) with its totals.
        cur.execute("""
            SELECT minute, category, views, cart_adds, purchases, purchase_units, revenue_ghs
            FROM live.scoreboard_minute""")
        board = {(r[0], r[1]): tuple(r[2:]) for r in cur.fetchall()}
        # SQL: how many stored events were counted on the live board (counted_live is
        # true). fetchone()[0] takes the single number from the single result row.
        cur.execute("SELECT COUNT(*) FROM live.events WHERE counted_live")
        counted_live = cur.fetchone()[0]
        # SQL: quarantined rows per reason, but only for files the database has
        # fully recorded (EXISTS ... checks that the file is in ingested_files).
        # This avoids counting rows from files still being processed.
        cur.execute("""
            SELECT reason, COUNT(*) FROM live.quarantine q
            WHERE EXISTS (SELECT 1 FROM live.ingested_files f WHERE f.file_name = q.source_file)
            GROUP BY reason""")
        quarantine = dict(cur.fetchall())
        # SQL: purchases per Accra calendar day: number of purchases, units, revenue.
        # GROUP BY 1 groups by the first selected column (the date); ORDER BY 1 sorts by it.
        cur.execute("""
            SELECT event_date_accra, COUNT(*), SUM(quantity), SUM(revenue_ghs)
            FROM live.events WHERE event_type = 'purchase'
            GROUP BY 1 ORDER BY 1""")
        daily = cur.fetchall()
    return {"files": files, "events": events, "board": board, "counted_live": counted_live,
            "quarantine": quarantine, "daily": daily}


def main() -> int:
    """Run the whole audit: snapshot the database, rebuild the expectation, compare.

    Why: this is the single entry point that produces the PASS/FAIL verdict.
    In: command-line options read by argparse (Python's standard option reader):
    --landing (folder of feed files, required), --archive (folder of files that
    were moved out after loading), --json (path to also save the result).
    Out: exit code 0 if every check passed, 1 if any failed.
    Side effects: queries the database (read-only), reads files, prints the report
    and optionally writes the --json file.
    """
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True, help="folder holding the feed files")
    ap.add_argument("--archive", help="folder of loaded files moved out by archive_landing.py")
    ap.add_argument("--json", help="also write the result here")
    args = ap.parse_args()

    # Connect to PostgreSQL (settings come from environment variables). The label
    # "kloudkart-reconcile" shows in the database's list of connections.
    with psycopg.connect(application_name="kloudkart-reconcile") as conn:
        db = snapshot(conn)

    # Look in the landing folder, and also the archive folder if it was given and exists.
    folders = [args.landing] + ([args.archive] if args.archive and os.path.isdir(args.archive) else [])
    on_disk = [os.path.join(d, n) for d in folders for n in os.listdir(d)
               if n.startswith("events_") and n.endswith(".csv")]
    # "read" = files the database says it has processed; only these can be compared.
    # "in_flight" = files on disk that the database has not recorded yet (still waiting).
    read = [p for p in on_disk if os.path.basename(p) in db["files"]]
    in_flight = sorted(os.path.basename(p) for p in on_disk if os.path.basename(p) not in db["files"])
    # Put the files in arrival order (landing time, then name); "lambda" is a tiny
    # unnamed function that says what to sort by.
    read.sort(key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))
    exp = expected_from_files(read)
    exp_events = exp["events"]
    exp_board = expected_scoreboard(exp_events)

    checks = []

    def check(name, ok, detail=""):
        """Record the result of one comparison (a nested helper, only used in main).

        In: name (what is being checked), ok (True if it passed), detail (extra text
        such as a count of mismatches). Out: nothing. Side effect: appends a dict to
        the checks list, which is printed and saved later. bool(ok) makes sure the
        stored value is strictly True or False.
        """
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    # Check 1: the database must not mention files that are not on disk.
    # Set subtraction (a - b) leaves the items in a that are not in b.
    missing_files = sorted(set(db["files"]) - {os.path.basename(p) for p in on_disk})
    check("every file the database read is on disk", not missing_files,
          f"{len(missing_files)} missing" + (f": {missing_files[:5]}" if missing_files else ""))

    # Check 2: for every file, the counts we derived must equal the counts the
    # database recorded. A mismatch lists the file, what we expect and what is stored.
    file_diffs = []
    for name, c in exp["per_file"].items():
        want = {"header": c["header"], "blank": c["blank"], "data_rows": c["data_rows"],
                "inserted": c["inserted"], "duplicates": c["duplicates"],
                "conflicts": c["conflicts"], "quarantined": c["quarantined"]}
        if want != db["files"][name]:
            file_diffs.append((name, want, db["files"][name]))
    check("per-file outcome counts match", not file_diffs,
          f"{len(file_diffs)} files differ" + (f", first: {file_diffs[0]}" if file_diffs else ""))

    # Checks 3-6, event by event. Tuple unpacking assigns two names in one line.
    # lost = expected but missing from the table; extra = in the table but not justified.
    exp_ids, db_ids = set(exp_events), set(db["events"])
    lost, extra = exp_ids - db_ids, db_ids - exp_ids
    check("no event lost", not lost, f"{len(lost)} expected ids not stored")
    check("no event stored that the files do not justify", not extra, f"{len(extra)} extra ids")
    # "&" gives the ids present on both sides; for those, the stored content must
    # equal the first copy received (the pipeline keeps the first, not the latest).
    mism = [i for i in exp_ids & db_ids if kk_rules.payload(exp_events[i]) != db["events"][i]]
    check("stored content equals the first copy received", not mism,
          f"{len(mism)} differ" + (f", e.g. {mism[0]}" if mism else ""))
    check("event ids unique in the table", len(db["events"]) == len(db_ids), "primary key")

    # Check 7: scoreboard cells. A cell missing on one side counts as all zeros,
    # so a cell that exists on only one side shows up as a difference.
    board_diff = {k for k in set(exp_board) | set(db["board"])
                  if exp_board.get(k, (0, 0, 0, 0, Decimal("0.00"))) != db["board"].get(k, (0, 0, 0, 0, Decimal("0.00")))}
    check("scoreboard equals counts re-derived from the files", not board_diff,
          f"{len(board_diff)} minute x category cells differ")
    # Check 8: views + cart adds + purchases on the board must equal the number of
    # events flagged as counted live.
    board_total = sum(v[0] + v[1] + v[2] for v in db["board"].values())
    check("scoreboard total equals events counted live", board_total == db["counted_live"],
          f"scoreboard {board_total} vs events {db['counted_live']}")
    # Check 9: the number of rejected rows per reason must match.
    check("quarantine reasons match", dict(exp["quarantine"]) == db["quarantine"],
          f"expected {dict(exp['quarantine'])} stored {db['quarantine']}")

    # Add the per-file counters together into grand totals (Counter.update adds).
    totals = collections.Counter()
    for c in exp["per_file"].values():
        totals.update(c)
    # The summary block: numbers for the printout and the JSON file.
    summary = {
        "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "files_read": len(read), "files_in_flight": len(in_flight),
        "lines": sum(totals[k] for k in ("header", "blank", "data_rows")),
        "header_lines": totals["header"], "blank_lines": totals["blank"],
        "data_rows": totals["data_rows"], "inserted": totals["inserted"],
        "duplicates": totals["duplicates"], "conflicts": totals["conflicts"],
        "quarantined": totals["quarantined"],
        "events_in_table": len(db["events"]), "scoreboard_total": board_total,
        "events_counted_live": db["counted_live"],
        "purchases_by_day": [[str(d), n, u, str(r)] for d, n, u, r in db["daily"]],
    }
    print("feed vs database reconciliation")
    # f"{k:22}" pads the name to 22 characters so the values line up in a column.
    for k, v in summary.items():
        print(f"  {k:22} {v}")
    # The key proof: every data row lands in exactly one bucket, so the total equals
    # inserted + duplicates + conflicts + quarantined.
    print(f"  rows balance: {totals['data_rows']} = {totals['inserted']} inserted + "
          f"{totals['duplicates']} duplicates + {totals['conflicts']} conflicts + "
          f"{totals['quarantined']} quarantined")
    for c in checks:
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['check']}" + (f"  ({c['detail']})" if c["detail"] else ""))
    # all(...) is True only if every check passed.
    ok = all(c["ok"] for c in checks)
    print("RESULT:", "PASS" if ok else "FAIL")
    if args.json:
        with open(args.json, "w") as fh:
            json.dump({"summary": summary, "checks": checks, "in_flight": in_flight, "pass": ok},
                      fh, indent=2, default=str)
    return 0 if ok else 1


# Run main() only when this file is run directly; its result becomes the exit code.
if __name__ == "__main__":
    sys.exit(main())
