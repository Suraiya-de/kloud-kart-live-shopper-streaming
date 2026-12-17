"""Proves raw events and scoreboard counts against the feed files, row by row.

Re-derives, from the files on disk and kk_rules.py alone, what every table
should hold, then compares with one consistent snapshot of the database. Only
files the database says it has read are compared; files still waiting are
listed as in flight. Exit status 0 = every check passed.

    .\kk.ps1 reconcile            (runs this inside the Spark container)
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import os
import sys
from decimal import ROUND_HALF_UP, Decimal

import psycopg

import kk_rules
import kk_sink


def _lag_seconds(landed: dt.datetime, event_time: dt.datetime) -> int:
    # PostgreSQL's numeric -> integer cast rounds half away from zero; match it
    secs = Decimal((landed - event_time) / dt.timedelta(microseconds=1)) / Decimal(1_000_000)
    return int(secs.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def expected_from_files(files: list[str]) -> dict:
    """files: paths already sorted in arrival order."""
    events: dict[str, dict] = {}
    per_file = {}
    quarantine = collections.Counter()
    for path in files:
        name = os.path.basename(path)
        landed = kk_rules.landed_time(path)
        c = collections.Counter()
        for line in kk_rules.read_lines(path):
            p = kk_rules.parse_line(line, landed)
            if p["kind"] != "data":
                c[p["kind"]] += 1
                continue
            c["data_rows"] += 1
            if p["reject_reason"]:
                c["quarantined"] += 1
                quarantine[p["reject_reason"]] += 1
                continue
            first = events.get(p["event_id"])
            if first is None:
                p["landed"] = landed
                p["source_file"] = name
                events[p["event_id"]] = p
                c["inserted"] += 1
            elif kk_rules.payload(first) == kk_rules.payload(p):
                c["duplicates"] += 1
            else:
                c["conflicts"] += 1
        per_file[name] = c
    return {"events": events, "per_file": per_file, "quarantine": quarantine}


def expected_scoreboard(events: dict) -> dict:
    board = collections.defaultdict(lambda: [0, 0, 0, 0, Decimal("0.00")])
    for e in events.values():
        if _lag_seconds(e["landed"], e["event_time"]) > kk_sink.LIVE_LAG_LIMIT_S:
            continue
        key = (e["event_time"].replace(second=0, microsecond=0), e["category"])
        b = board[key]
        if e["event_type"] == "view":
            b[0] += 1
        elif e["event_type"] == "cart_add":
            b[1] += 1
        else:
            b[2] += 1
            b[3] += e["quantity"]
            if e["unit_price_ghs"] is not None:
                b[4] += e["quantity"] * e["unit_price_ghs"]
    return {k: tuple(v) for k, v in board.items()}


def snapshot(conn) -> dict:
    with conn.transaction():
        cur = conn.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("SET LOCAL TimeZone = 'UTC'")
        cur.execute("""
            SELECT DISTINCT ON (file_name) file_name, header_lines, blank_lines, data_rows,
                   inserted, duplicates, conflicts, quarantined
            FROM live.ingested_files
            ORDER BY file_name, committed_at""")
        files = {r[0]: dict(zip(("header", "blank", "data_rows", "inserted", "duplicates",
                                 "conflicts", "quarantined"), r[1:])) for r in cur.fetchall()}
        cur.execute("""
            SELECT event_id, event_time, event_type, category, session_id, customer_id,
                   product_id, quantity, unit_price_ghs, device, city
            FROM live.events""")
        events = {r[0]: tuple(r[1:]) for r in cur.fetchall()}
        cur.execute("""
            SELECT minute, category, views, cart_adds, purchases, purchase_units, revenue_ghs
            FROM live.scoreboard_minute""")
        board = {(r[0], r[1]): tuple(r[2:]) for r in cur.fetchall()}
        cur.execute("SELECT COUNT(*) FROM live.events WHERE counted_live")
        counted_live = cur.fetchone()[0]
        cur.execute("""
            SELECT reason, COUNT(*) FROM live.quarantine q
            WHERE EXISTS (SELECT 1 FROM live.ingested_files f WHERE f.file_name = q.source_file)
            GROUP BY reason""")
        quarantine = dict(cur.fetchall())
        cur.execute("""
            SELECT event_date_accra, COUNT(*), SUM(quantity), SUM(revenue_ghs)
            FROM live.events WHERE event_type = 'purchase'
            GROUP BY 1 ORDER BY 1""")
        daily = cur.fetchall()
    return {"files": files, "events": events, "board": board, "counted_live": counted_live,
            "quarantine": quarantine, "daily": daily}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True, help="folder holding the feed files")
    ap.add_argument("--archive", help="folder of loaded files moved out by archive_landing.py")
    ap.add_argument("--json", help="also write the result here")
    args = ap.parse_args()

    with psycopg.connect(application_name="kloudkart-reconcile") as conn:
        db = snapshot(conn)

    folders = [args.landing] + ([args.archive] if args.archive and os.path.isdir(args.archive) else [])
    on_disk = [os.path.join(d, n) for d in folders for n in os.listdir(d)
               if n.startswith("events_") and n.endswith(".csv")]
    read = [p for p in on_disk if os.path.basename(p) in db["files"]]
    in_flight = sorted(os.path.basename(p) for p in on_disk if os.path.basename(p) not in db["files"])
    read.sort(key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))
    exp = expected_from_files(read)
    exp_events = exp["events"]
    exp_board = expected_scoreboard(exp_events)

    checks = []

    def check(name, ok, detail=""):
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    missing_files = sorted(set(db["files"]) - {os.path.basename(p) for p in on_disk})
    check("every file the database read is on disk", not missing_files,
          f"{len(missing_files)} missing" + (f": {missing_files[:5]}" if missing_files else ""))

    file_diffs = []
    for name, c in exp["per_file"].items():
        want = {"header": c["header"], "blank": c["blank"], "data_rows": c["data_rows"],
                "inserted": c["inserted"], "duplicates": c["duplicates"],
                "conflicts": c["conflicts"], "quarantined": c["quarantined"]}
        if want != db["files"][name]:
            file_diffs.append((name, want, db["files"][name]))
    check("per-file outcome counts match", not file_diffs,
          f"{len(file_diffs)} files differ" + (f", first: {file_diffs[0]}" if file_diffs else ""))

    exp_ids, db_ids = set(exp_events), set(db["events"])
    lost, extra = exp_ids - db_ids, db_ids - exp_ids
    check("no event lost", not lost, f"{len(lost)} expected ids not stored")
    check("no event stored that the files do not justify", not extra, f"{len(extra)} extra ids")
    mism = [i for i in exp_ids & db_ids if kk_rules.payload(exp_events[i]) != db["events"][i]]
    check("stored content equals the first copy received", not mism,
          f"{len(mism)} differ" + (f", e.g. {mism[0]}" if mism else ""))
    check("event ids unique in the table", len(db["events"]) == len(db_ids), "primary key")

    board_diff = {k for k in set(exp_board) | set(db["board"])
                  if exp_board.get(k, (0, 0, 0, 0, Decimal("0.00"))) != db["board"].get(k, (0, 0, 0, 0, Decimal("0.00")))}
    check("scoreboard equals counts re-derived from the files", not board_diff,
          f"{len(board_diff)} minute x category cells differ")
    board_total = sum(v[0] + v[1] + v[2] for v in db["board"].values())
    check("scoreboard total equals events counted live", board_total == db["counted_live"],
          f"scoreboard {board_total} vs events {db['counted_live']}")
    check("quarantine reasons match", dict(exp["quarantine"]) == db["quarantine"],
          f"expected {dict(exp['quarantine'])} stored {db['quarantine']}")

    totals = collections.Counter()
    for c in exp["per_file"].values():
        totals.update(c)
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
    for k, v in summary.items():
        print(f"  {k:22} {v}")
    print(f"  rows balance: {totals['data_rows']} = {totals['inserted']} inserted + "
          f"{totals['duplicates']} duplicates + {totals['conflicts']} conflicts + "
          f"{totals['quarantined']} quarantined")
    for c in checks:
        print(f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['check']}" + (f"  ({c['detail']})" if c["detail"] else ""))
    ok = all(c["ok"] for c in checks)
    print("RESULT:", "PASS" if ok else "FAIL")
    if args.json:
        with open(args.json, "w") as fh:
            json.dump({"summary": summary, "checks": checks, "in_flight": in_flight, "pass": ok},
                      fh, indent=2, default=str)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
