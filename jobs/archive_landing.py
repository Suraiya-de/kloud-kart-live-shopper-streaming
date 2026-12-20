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

Where it sits: this is a housekeeping job that runs after loading, on demand
(through kk.ps1) and not continuously. The streaming job (Spark) reads files
from the landing folder and records each one in live.ingested_files. This
script reads that table and tidies up the landing folder. It changes only the
folder, never the database.
"""
from __future__ import annotations

# argparse reads the options typed after the script name (such as --dry-run).
import argparse
import os
import sys
import time

# psycopg is the library that talks to PostgreSQL from Python.
import psycopg


def main() -> int:
    """Move old, already-loaded feed files into the archive folder.

    Why it exists: Spark lists the whole landing folder on every trigger, so a
    folder that keeps growing makes every batch slower. Moving old files out
    keeps the listing short.

    Inputs: command-line options (all optional):
        --source-dir: sub-folder of the landing folder, default "live".
        --older-than-hours: minimum age before a file may move, default 26.
        --dry-run: only count and report, do not move anything.
    It also needs the LANDING_DIR environment variable and the usual
    PostgreSQL settings (PGHOST, PGPASSWORD and so on) to be set.

    Output: returns 0 (the exit code for "success"). Prints one summary line,
    for example "moved 12 file(s) to ...; kept 40 recent and 2 not yet loaded".

    Side effects: reads from PostgreSQL; creates the archive folder; renames
    (moves) files unless --dry-run is given.
    """
    # Define the accepted command-line options. Each add_argument names one
    # option and its default. "store_true" makes --dry-run a simple on/off flag.
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", default="live")
    ap.add_argument("--older-than-hours", type=float, default=26.0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    # os.environ is a dictionary of environment variables. os.path.join glues
    # folder names together with the right slash for the operating system.
    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    archive = os.path.join(os.environ["LANDING_DIR"], "_archive", args.source_dir)
    # "cutoff" is a point in time (seconds since 1970). A file modified after
    # it is too recent to move. 3600 is the number of seconds in an hour.
    cutoff = time.time() - args.older_than_hours * 3600
    # A `with` block opens the connection and closes it automatically at the
    # end, even if an error happens. The connection reads settings such as the
    # host and password from environment variables.
    with psycopg.connect(application_name="kloudkart-archive") as conn:
        # SQL: list each file name that Spark has committed (DISTINCT removes
        # repeats, for example when a file was re-uploaded).
        # {r[0] for r in ...} is a set comprehension: it builds a set (a
        # collection with no repeats and fast lookups) holding the first
        # column (r[0]) of every result row.
        loaded = {r[0] for r in conn.execute("SELECT DISTINCT file_name FROM live.ingested_files")}

    # Three counters, all starting at zero, for the summary line.
    moved = kept_recent = kept_unloaded = 0
    # Create the archive folder; exist_ok=True means "no error if it exists".
    os.makedirs(archive, exist_ok=True)
    # os.scandir lists the files in a folder. Each `entry` has a name, a path
    # and file details such as the modification time.
    for entry in os.scandir(landing):
        # Skip anything that is not a feed file (named events_....csv).
        if not (entry.name.startswith("events_") and entry.name.endswith(".csv")):
            continue
        # Decide what to do with each feed file, in this order:
        if entry.name not in loaded:
            # Spark has not committed it yet: never move it.
            kept_unloaded += 1
        elif entry.stat().st_mtime > cutoff:
            # Loaded, but landed too recently: leave it for re-uploads.
            kept_recent += 1
        else:
            # Loaded and old enough: move it (unless this is a dry run).
            # os.rename moves the file and keeps its modification time.
            if not args.dry_run:
                os.rename(entry.path, os.path.join(archive, entry.name))
            moved += 1
    # Final report. The f-string picks the wording depending on --dry-run.
    print(f"{'would move' if args.dry_run else 'moved'} {moved} file(s) to {archive}; "
          f"kept {kept_recent} recent and {kept_unloaded} not yet loaded")
    return 0


if __name__ == "__main__":
    sys.exit(main())
