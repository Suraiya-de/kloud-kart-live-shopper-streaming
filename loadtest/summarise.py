"""Summarises one load-test step into a single JSON line (results/loadtest/steps.jsonl)."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import statistics
import subprocess

WARMUP_S = 60  # files landing in the first minute include JVM start-up; reported separately


def _ts(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def _pct(values, q):
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 2)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 2)


def main() -> None:
    ap = argparse.ArgumentParser()
    for a in ("label", "loader", "minutes", "args", "started", "feed-ended", "drained",
              "files-on-disk", "prefix"):
        ap.add_argument(f"--{a}", required=True)
    a = ap.parse_args()

    gen = open(f"{a.prefix}.generator.log", encoding="utf-8", errors="replace").read()
    m_rate = re.search(r"achieved ([\d,]+) events/s against a target of ([\d.]+)", gen)
    m_rows = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", gen)
    files_written, rows_written = (int(m_rows.group(1)), int(m_rows.group(2))) if m_rows else (None, None)
    elapsed = (_ts(a.feed_ended) - _ts(a.started)).total_seconds()
    achieved = (float(m_rate.group(1).replace(",", "")) if m_rate
                else (rows_written / elapsed if rows_written else None))
    asked = float(m_rate.group(2)) if m_rate else None

    with open(f"{a.prefix}.files.csv") as fh:
        files = list(csv.DictReader(fh))
    lat_all = [float(f["landed_to_queryable_s"]) for f in files]
    first = min((_ts(f["landed_at"]) for f in files), default=None)
    steady = [float(f["landed_to_queryable_s"]) for f in files
              if first and (_ts(f["landed_at"]) - first).total_seconds() >= WARMUP_S]

    cpu, mem = [], []
    for line in open(f"{a.prefix}.stats", encoding="utf-8", errors="replace"):
        parts = line.split()
        if len(parts) >= 3 and parts[1].endswith("%"):
            cpu.append(float(parts[1].rstrip("%")))
            m = re.match(r"([\d.]+)(GiB|MiB)", parts[2])
            if m:
                mem.append(float(m.group(1)) * (1024 if m.group(2) == "GiB" else 1))

    spark_id = subprocess.run(["docker", "compose", "ps", "-q", "spark"],
                              capture_output=True, text=True).stdout.strip()
    limits = subprocess.run(
        ["docker", "inspect", spark_id, "--format",
         "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}"],
        capture_output=True, text=True).stdout.split()
    held = (a.drained == "yes" and bool(steady) and max(steady) <= 30.0)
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


if __name__ == "__main__":
    main()
