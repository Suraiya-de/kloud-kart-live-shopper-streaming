"""Time listing a folder the way Spark's file source does (list + stat every
entry), on a given path, for growing file counts. Creates and removes its own
files under <path>/_listing_bench."""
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
        for e in os.scandir(base):
            e.stat()
        runs.append(time.perf_counter() - t0)
    print(f"  files={target:>6} list+stat median_ms={statistics.median(runs) * 1000:8.1f}")
for n in os.listdir(base):
    os.remove(os.path.join(base, n))
os.rmdir(base)
