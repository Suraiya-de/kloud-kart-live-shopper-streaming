"""Summarises one load-test step into a single JSON line (results/loadtest/steps.jsonl).

WHERE IT FITS
A load test pushes more and more events per second through the pipeline to find
where it stops keeping up. loadtest/run_step.ps1 runs ONE step (one event rate
for some minutes): it starts event_generator.py, lets the pipeline load the files,
samples Spark's CPU and memory, and then calls this script. This script turns the
step's raw logs into one JSON summary. run_step.ps1 appends that line to
results/loadtest/steps.jsonl (so the file has one JSON object per line).

HOW IT IS RUN (normally by run_step.ps1, which supplies every value):

    python loadtest/summarise.py --label r2000 --loader spark --minutes 5
        --args "--rate 2000" --started 2026-03-01T10:00:00Z
        --feed-ended 2026-03-01T10:05:00Z --drained yes
        --files-on-disk 120 --prefix results/loadtest/r2000
    (one command; wrapped here to fit the page)

All of those options are required. --prefix is the start of the file names it
reads: <prefix>.generator.log (the generator's output), <prefix>.files.csv (one
row per file: when it landed and when it became queryable) and <prefix>.stats
(CPU and memory samples).

WHAT IT PRINTS
Exactly one line of JSON to the screen: the rate asked for and achieved, rows
written, latency percentiles (p50 = typical, p95 = slow tail, max = worst) for
all files and after the first-minute warm-up, whether the 30-second freshness target
held, and Spark's CPU, memory and container limits. It also runs two docker
commands to read the Spark container's limits. It writes no files itself.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import statistics
import subprocess

# Files landing in the first minute are measured separately (see the comment below).
WARMUP_S = 60  # files landing in the first minute include JVM start-up; reported separately


def _ts(s: str) -> dt.datetime:
    """Turn a timestamp text such as "2026-03-01T10:00:00Z" into a datetime.

    Why: fromisoformat did not accept a trailing "Z" (meaning UTC) on older Python
    versions, so "Z" is swapped for "+00:00", which means the same thing.
    In: text. Out: a timezone-aware datetime.
    """
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def _pct(values, q):
    """Return the q-th percentile of a list of numbers, rounded to 2 decimals.

    A percentile answers "what value is bigger than q% of the others?". The 95th
    percentile (q=95) of latencies is a number that 95% of files beat.
    In: values (list of numbers), q (whole number 1 to 99). Out: the number, or None
    when the list is empty. With a single value, that value is returned.
    statistics.quantiles cuts the data into 100 slices; entry q - 1 is the q-th
    percentile. (Lists count from 0, hence the "- 1".)
    """
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 2)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 2)


def main() -> None:
    """Read one step's logs and print its one-line JSON summary.

    In: command-line options (see the module description), read by argparse,
    Python's standard command-line reader. Out: nothing returned; it prints one
    JSON line. Side effects: reads three files, runs two `docker` commands, prints.
    """
    ap = argparse.ArgumentParser()
    # Loop to declare the options: each name becomes --name, all required. (In the
    # names, "feed-ended" is read back as a.feed_ended: argparse swaps "-" for "_".)
    for a in ("label", "loader", "minutes", "args", "started", "feed-ended", "drained",
              "files-on-disk", "prefix"):
        ap.add_argument(f"--{a}", required=True)
    a = ap.parse_args()

    # Read the generator's own log. errors="replace" avoids a crash on odd characters.
    with open(f"{a.prefix}.generator.log", encoding="utf-8", errors="replace") as gen_file:
        gen = gen_file.read()
    # Regular expressions (regex) pick numbers out of the generator's last lines.
    # \d means "a digit", + means "one or more", and each (...) is a capture group
    # (a piece we want back). The first pattern matches, e.g. "achieved 1,987 events/s
    # against a target of 2000": group 1 is the rate achieved, group 2 the target.
    # The second matches "120 file(s), 9876 row(s) written" (\( escapes a bracket).
    # re.search returns None when there is no match, hence the checks below.
    m_rate = re.search(r"achieved ([\d,]+) events/s against a target of ([\d.]+)", gen)
    m_rows = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", gen)
    # One-line "if/else" expression, then tuple unpacking into two names.
    files_written, rows_written = (int(m_rows.group(1)), int(m_rows.group(2))) if m_rows else (None, None)
    # How long the feed ran, in seconds.
    elapsed = (_ts(a.feed_ended) - _ts(a.started)).total_seconds()
    # Rate achieved: taken from the generator's message if present (commas removed
    # before converting); otherwise rows written divided by elapsed time.
    achieved = (float(m_rate.group(1).replace(",", "")) if m_rate
                else (rows_written / elapsed if rows_written else None))
    asked = float(m_rate.group(2)) if m_rate else None

    # One row per file: when it landed and how long until it could be queried.
    # csv.DictReader turns each row into a dict keyed by column name.
    with open(f"{a.prefix}.files.csv") as fh:
        files = list(csv.DictReader(fh))
    # Landed-to-queryable latency of every file (list comprehension: a loop in one line).
    lat_all = [float(f["landed_to_queryable_s"]) for f in files]
    # Time the first file landed (None if there are no files).
    first = min((_ts(f["landed_at"]) for f in files), default=None)
    # "Steady state" = files landing at least WARMUP_S after the first one, so the
    # slow start (Spark/JVM warming up) does not distort the figures.
    steady = [float(f["landed_to_queryable_s"]) for f in files
              if first and (_ts(f["landed_at"]) - first).total_seconds() >= WARMUP_S]

    # Each line of the .stats file is a sample of the container, like
    # "spark 37.5% 1.2GiB / 4GiB ...". line.split() cuts it at spaces.
    cpu, mem = [], []      # CPU percentages, and memory in MiB
    with open(f"{a.prefix}.stats", encoding="utf-8", errors="replace") as stats_file:
        for line in stats_file:
            parts = line.split()
            if len(parts) >= 3 and parts[1].endswith("%"):
                cpu.append(float(parts[1].rstrip("%")))
                # Regex: a number followed by GiB or MiB. Convert GiB to MiB (x 1024).
                m = re.match(r"([\d.]+)(GiB|MiB)", parts[2])
                if m:
                    mem.append(float(m.group(1)) * (1024 if m.group(2) == "GiB" else 1))

    # Ask Docker for the Spark container's id, then for its limits (CPUs in
    # billionths of a CPU, memory in bytes). subprocess.run runs another program;
    # capture_output/text=True hand back its output as text.
    spark_id = subprocess.run(["docker", "compose", "ps", "-q", "spark"],
                              capture_output=True, text=True, check=False).stdout.strip()
    limits = subprocess.run(
        ["docker", "inspect", spark_id, "--format",
         "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}"],
        capture_output=True, text=True, check=False).stdout.split()
    # Did the 30-second freshness promise hold? Only if every committed file was
    # loaded (drained == "yes") and even the slowest steady-state file was <= 30 s.
    held = (a.drained == "yes" and bool(steady) and max(steady) <= 30.0)
    # Print the whole summary as ONE line of JSON (json.dumps turns a dict into text).
    # The limits are converted to CPUs (divide by a billion) and GiB (divide by 2**30).
    print(json.dumps({
        "label": a.label, "loader": a.loader, "generator_args": a.args, "minutes": float(a.minutes),
        "asked_events_per_s": asked, "achieved_events_per_s": round(achieved, 1) if achieved else None,
        "rows_written": rows_written, "files_written": files_written,
        "files_committed": len(files), "files_on_disk": int(a.files_on_disk), "drained": a.drained,
        "latency_s_all": {"p50": _pct(lat_all, 50), "p95": _pct(lat_all, 95),
                          "max": round(max(lat_all), 2) if lat_all else None},
        "latency_s_after_warmup": {"files": len(steady), "p50": _pct(steady, 50),
                                   "p95": _pct(steady, 95),
                                   "max": round(max(steady), 2) if steady else None},
        "freshness_30s_held": held,
        "spark_container_cpu_pct": {"mean": round(statistics.mean(cpu), 1) if cpu else None,
                                    "max": max(cpu) if cpu else None},
        "spark_container_mem_mib_max": round(max(mem), 0) if mem else None,
        "spark_container_limits": {"cpus": int(limits[0]) / 1e9 if limits else None,
                                   "mem_gib": int(limits[1]) / 2**30 if len(limits) > 1 else None},
        "started": a.started, "feed_ended": a.feed_ended,
    }))


# Run main() only when this file is run directly, not when imported.
if __name__ == "__main__":
    main()
