"""The simpler design from ADR-004: a plain-Python loop that polls the folder.

Same rules (kk_rules.py) and the same exactly-once sink (kk_sink.py) as the
Spark job, so a load test compares only the engine: Spark's micro-batches
against one Python process. Files already read are known from
live.ingested_files, so a restart resumes where it stopped.

    docker compose exec spark python3 /opt/kloudkart/jobs/poll_loader.py --source-dir loadtest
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

log = logging.getLogger("poll_loader")


def main() -> int:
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
    query_id = f"poll:{args.name}"
    conn = kk_sink.connect()
    with conn.cursor() as cur:
        cur.execute("SELECT file_name FROM live.ingested_files WHERE query_id = %s", (query_id,))
        done = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT COALESCE(MAX(batch_id) + 1, 0) FROM live.batches WHERE query_id = %s",
                    (query_id,))
        batch_id = cur.fetchone()[0]
    log.info("started query_id=%s landing=%s files_already_read=%d", query_id, landing, len(done))

    while True:
        tick = time.monotonic()
        names = [n for n in os.listdir(landing)
                 if n.startswith("events_") and n.endswith(".csv") and n not in done]
        if names:
            paths = sorted((os.path.join(landing, n) for n in names),
                           key=lambda p: (kk_rules.landed_time(p), os.path.basename(p)))[: args.max_files]
            started = dt.datetime.now(dt.timezone.utc)
            t0 = time.monotonic()
            rows = []
            for path in paths:
                landed = kk_rules.landed_time(path)
                name = os.path.basename(path)
                for line in kk_rules.read_lines(path):
                    rows.append(kk_rules.stage_row(name, landed, line, kk_rules.parse_line(line, landed)))
            t_parse = time.monotonic() - t0
            result = kk_sink.write_batch(conn, "python-poll", query_id, batch_id, started, rows)
            done.update(os.path.basename(p) for p in paths)
            log.info("batch %s", json.dumps({
                "batch_id": batch_id, "lines": len(rows), "parse_s": round(t_parse, 3),
                "total_s": round(time.monotonic() - t0, 3), **result}))
            batch_id += 1
        time.sleep(max(0.0, args.interval_seconds - (time.monotonic() - tick)))


if __name__ == "__main__":
    sys.exit(main())
