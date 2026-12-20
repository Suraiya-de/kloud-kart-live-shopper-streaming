"""Where does a Spark batch spend its time? Reads the job logs of the load-test steps.

Where it sits: an after-the-run analysis tool for the load test (loadtest/run_ladder.ps1).
It touches no database. Input: results/loadtest/spark_<step>.loader.log, the job's own log,
which holds one JSON line per micro-batch ("stream_events batch {...}"). Output: one text
line per step, printed to the screen (the committed copy is
results/loadtest/spark_batch_breakdown.txt).

How to run it (from the repository root):

    python loadtest/batch_breakdown.py spark_normal spark_r1000 spark_r2000 spark_r3000 spark_r4000

What the numbers mean, per step, averaged over the batches after the first minute
(the first minute is left out because it includes the engine starting up):
  files/batch, rows/batch   how much work one micro-batch carries
  commit-to-commit          time between two batches being saved to PostgreSQL
  foreachBatch total        time inside the batch code itself (total_s in the log)
  Spark read + parse        the part of that spent reading and parsing files (collect_s)
  PostgreSQL write          the rest of it: total_s minus collect_s
  Spark overhead            commit-to-commit minus foreachBatch total: waiting for the
                            next 5 s trigger, listing the folder, planning, checkpointing
"""
import datetime as dt
import itertools
import json
import re
import statistics
import sys

# Matches the JSON part of a log line such as:  ... stream_events batch {"batch_id": 3, ...}
BATCH_LINE = re.compile(r"stream_events batch (\{.*\})")


def load_batches(path: str) -> list[dict]:
    """Read every batch record from one job log, oldest first.

    Goes in: the path of a loader.log file. Comes out: a list of dicts, each with
    the batch's counters plus "committed" (a datetime). Skipped batches (re-runs the
    ledger recognised) are left out because they did no work. Reads a file; nothing else.
    """
    batches = []
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            m = BATCH_LINE.search(line)
            if not m:
                continue
            rec = json.loads(m.group(1))
            if rec.get("skipped"):
                continue
            rec["committed"] = dt.datetime.fromisoformat(rec["committed_at"])
            batches.append(rec)
    return batches


def summarise(step: str) -> str:
    """Return the one-line breakdown for one step, for example "spark_r2000".

    Drops batches committed in the first 60 seconds, then averages the rest.
    Returns a short message instead if too few batches remain to average.
    """
    batches = load_batches(f"results/loadtest/{step}.loader.log")
    if not batches:
        return f"{step}: no batches found"
    start = batches[0]["committed"]
    steady = [b for b in batches if (b["committed"] - start).total_seconds() > 60]
    if len(steady) < 3:
        return f"{step}: fewer than 3 batches after the first minute"
    # Gaps between consecutive commits, in seconds (a list comprehension over pairs).
    gaps = [(b["committed"] - a["committed"]).total_seconds()
            for a, b in itertools.pairwise(steady)]
    mean = statistics.fmean
    total = mean(b["total_s"] for b in steady)
    collect = mean(b["collect_s"] for b in steady)
    gap = mean(gaps)
    return (f"{step}: batches={len(steady)} files/batch={mean(b['files'] for b in steady):.0f} "
            f"rows/batch={mean(b['lines'] for b in steady):.0f} commit-to-commit={gap:.1f}s "
            f"foreachBatch total={total:.2f}s (Spark read + parse + collect {collect:.2f}s, "
            f"PostgreSQL write ~{total - collect:.2f}s) Spark overhead between batches "
            f"(listing, planning, checkpoint)={gap - total:.1f}s")


if __name__ == "__main__":
    for name in sys.argv[1:]:
        print(summarise(name))
