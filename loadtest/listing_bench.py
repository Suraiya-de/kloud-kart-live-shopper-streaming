"""Time listing a folder the way Spark's file source does (list + stat every
entry), on a given path, for growing file counts. Creates and removes its own
files under <path>/_listing_bench.

WHERE IT FITS
This is a one-off measurement, not part of the pipeline. Spark discovers new
files by listing the landing folder and reading each file's details ("stat":
size and modified time) every time it looks. If listing is slow, the 30-second
freshness target is at risk. On a Windows shared folder listing is very slow
(22 s for 28,800 files); on a Docker volume it is fast (0.075 s). See
latency_report.md and results/latency/listing_bench.txt.

HOW TO RUN
Give it the folder to test as the only argument. It runs top to bottom:

    python loadtest/listing_bench.py /data/landing        # a Docker volume
    python loadtest/listing_bench.py C:/shared/landing    # a Windows shared folder

WHAT IT DOES AND PRINTS
1. Creates a throw-away folder <path>/_listing_bench.
2. Fills it with tiny files until it holds 500, then 2,000, then 8,000, then
   28,800 files (about one day of feed at the normal pace).
3. At each size, times listing plus stat of every file, three times, and prints
   the median (middle value) in milliseconds:  "files=  2000 list+stat median_ms=...".
4. Deletes the files and the folder it made.
Side effects: creates and removes up to 28,800 small files. It only touches the
_listing_bench folder it makes itself.
"""
import os
import statistics
import sys
import time

base = os.path.join(sys.argv[1], "_listing_bench")
os.makedirs(base, exist_ok=True)
made = 0
print(f"path={sys.argv[1]}")
for target in (500, 2000, 8000, 28800):
    while made < target:
        with open(os.path.join(base, f"events_{made:06d}_x.csv"), "w") as fh:
            fh.write("x\n")
        made += 1
    runs = []
    for _ in range(3):
        t0 = time.perf_counter()
        for e in os.scandir(base):   # list + stat, as Spark's file source does on every check
            e.stat()
        runs.append(time.perf_counter() - t0)
    # The median of three runs keeps one slow outlier from distorting the result.
    print(f"  files={target:>6} list+stat median_ms={statistics.median(runs) * 1000:8.1f}")
for n in os.listdir(base):
    os.remove(os.path.join(base, n))
os.rmdir(base)
