r"""Moves feed files out of the landing folder once they are loaded and old.

Spark lists the whole landing folder every trigger, and that listing grows
with the folder: 147 ms for a day of files in a Docker volume, 4.4 s for a
month (extrapolated from results/latency/listing_bench.txt). This keeps the
folder to about a day. A file is moved only when live.ingested_files shows it
committed and it landed more than --older-than-hours ago (default 26, so a
full day stays in place for a re-upload or a look by hand). Spark never reads
a file twice, so moving a loaded file cannot change any number. os.rename
keeps the modification time, so reconcile.py (which also reads the archive)
still sees the original landing time.

    .\kk.ps1 archive [--older-than-hours 26] [--dry-run]
"""
from __future__ import annotations

import argparse
import os
import sys
import time

import psycopg


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", default="live")
    ap.add_argument("--older-than-hours", type=float, default=26.0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    archive = os.path.join(os.environ["LANDING_DIR"], "_archive", args.source_dir)
    cutoff = time.time() - args.older_than_hours * 3600
    with psycopg.connect(application_name="kloudkart-archive") as conn:
        loaded = {r[0] for r in conn.execute("SELECT DISTINCT file_name FROM live.ingested_files")}

    moved = kept_recent = kept_unloaded = 0
    os.makedirs(archive, exist_ok=True)
    for entry in os.scandir(landing):
        if not (entry.name.startswith("events_") and entry.name.endswith(".csv")):
            continue
        if entry.name not in loaded:
            kept_unloaded += 1
        elif entry.stat().st_mtime > cutoff:
            kept_recent += 1
        else:
            if not args.dry_run:
                os.rename(entry.path, os.path.join(archive, entry.name))
            moved += 1
    print(f"{'would move' if args.dry_run else 'moved'} {moved} file(s) to {archive}; "
          f"kept {kept_recent} recent and {kept_unloaded} not yet loaded")
    return 0


if __name__ == "__main__":
    sys.exit(main())
