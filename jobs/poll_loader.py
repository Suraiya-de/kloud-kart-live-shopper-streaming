"""The simpler design from ADR-004: a plain-Python loop that polls the folder.

Same rules (kk_rules.py) and the same exactly-once sink (kk_sink.py) as the
Spark job, so a load test compares only the engine: Spark's micro-batches
against one Python process. Files already read are known from
live.ingested_files, so a restart resumes where it stopped.

    docker compose exec spark python3 /opt/kloudkart/jobs/poll_loader.py --source-dir loadtest

Where it sits in the pipeline: an alternative to stream_events.py. Instead of
Spark watching the folder, this program checks the folder itself every few
seconds, parses new files with kk_rules.py and writes them with kk_sink.py.
It exists so the load test can answer "is Spark worth it?" fairly (ADR-004).
It runs until you stop it (Ctrl+C or kill); it never returns on its own.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
import time

import kk_rules
import kk_sink

# A logger writes timestamped messages to the screen under the name "poll_loader".
log = logging.getLogger("poll_loader")


def main() -> int:
    """Runs the polling loop: find new files, parse them, write one batch.

    Goes in: nothing directly. Options come from the command line
    (--source-dir, --name, --interval-seconds, --max-files) and the
    environment (LANDING_DIR and the PG* database settings).
    Comes out: nothing in practice, because the loop never ends. (The
    "-> int" is the exit code returned if it ever did.)
    Side effects: reads files from the landing folder, writes to PostgreSQL
    through kk_sink.write_batch, and prints one JSON log line per batch.
    """
    # argparse reads the options typed after the script name.
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", default="live")
    ap.add_argument("--name", default="poll", help="ledger query_id for this loader")
    ap.add_argument("--interval-seconds", type=float, default=5.0)
    ap.add_argument("--max-files", type=int, default=500)
    args = ap.parse_args()
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    # The ledger key for this loader, e.g. "poll:poll". The f-string inserts
    # the --name option into the text.
    query_id = f"poll:{args.name}"
    conn = kk_sink.connect()
    # On start-up, ask the database what is already done, so a restart carries
    # on where it stopped. "with ... as cur" closes the cursor afterwards.
    with conn.cursor() as cur:
        # Names of files this loader has already ingested. The {...} with a
        # "for" inside is a set comprehension: it builds a set of names.
        cur.execute("SELECT file_name FROM live.ingested_files WHERE query_id = %s", (query_id,))
        done = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT COALESCE(MAX(batch_id) + 1, 0) FROM live.batches WHERE query_id = %s",
                    (query_id,))
        # The next batch number: one more than the highest used (or 0 if none).
        batch_id = cur.fetchone()[0]
    log.info("started query_id=%s landing=%s files_already_read=%d", query_id, landing, len(done))

    # The polling loop. Each pass is one "tick".
    while True:
        tick = time.monotonic()
        # Files that look like events_*.csv and are not yet done (a list
        # comprehension: [item for item in things if test]).
        names = [n for n in os.listdir(landing)
                 if n.startswith("events_") and n.endswith(".csv") and n not in done]
        if names:
            # Oldest landed first (ties broken by file name), capped at max_files.
            # The lambda is a tiny inline function that gives the sort key.
            paths = sorted((os.path.join(landing, n) for n in names),
                           key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))[: args.max_files]
            started = dt.datetime.now(dt.timezone.utc)
            t0 = time.monotonic()
            rows = []
            # Parse every line of every file into a staged row.
            for path in paths:
                landed = kk_rules.landed_time(path)
                name = os.path.basename(path)
                for line in kk_rules.read_lines(path):
                    rows.append(kk_rules.stage_row(name, landed, line, kk_rules.parse_line(line, landed)))
            t_parse = time.monotonic() - t0
            # Write the batch in one transaction (see kk_sink.write_batch).
            result = kk_sink.write_batch(conn, "python-poll", query_id, batch_id, started, rows)
            # Remember these files so they are not read again.
            done.update(os.path.basename(p) for p in paths)
            log.info("batch %s", json.dumps({
                "batch_id": batch_id, "lines": len(rows), "parse_s": round(t_parse, 3),
                "total_s": round(time.monotonic() - t0, 3), **result}))
            batch_id += 1
        # Sleep for whatever is left of the interval (never a negative time).
        time.sleep(max(0.0, args.interval_seconds - (time.monotonic() - tick)))


# Runs main() only when this file is started directly, not when imported.
if __name__ == "__main__":
    sys.exit(main())
