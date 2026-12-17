"""Demo only: replay a flash-sale cart stall through the real pipeline.

Runs the generator into a staging folder and moves each finished file into the
landing folder. Between --stall-from and --stall-to minutes after the start it
drops purchase rows for one category, so shoppers in that category still view
and add to cart but nobody buys: the pattern Nana missed last month. Everything
downstream (job, scoreboard, cart-stall alert) runs unchanged.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

import kk_rules

UTC = kk_rules.UTC


def relay_file(src: str, dst_dir: str, drop_category: str | None) -> tuple[int, int]:
    lines = kk_rules.read_lines(src)
    kept, dropped = [], 0
    for line in lines:
        p = kk_rules.parse_line(line, kk_rules.landed_time(src))
        if (drop_category and p.get("kind") == "data" and p.get("event_type") == "purchase"
                and p.get("category") == drop_category):
            dropped += 1
            continue
        kept.append(line)
    name = os.path.basename(src)
    tmp = os.path.join(dst_dir, "." + name + ".relay")
    with open(tmp, "w", encoding="utf-8", newline="") as fh:
        fh.write("\n".join(kept) + "\n")
    # Dot-files are ignored by the job; the rename makes the file appear whole.
    os.replace(tmp, os.path.join(dst_dir, name))
    os.remove(src)
    return len(kept), dropped


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cohort", required=True)
    ap.add_argument("--staging", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--stall-category", default="Phones and Accessories")
    ap.add_argument("--stall-from", type=float, default=12, help="minutes after start")
    ap.add_argument("--stall-to", type=float, default=22, help="minutes after start")
    ap.add_argument("--flash-sale", action="store_true")
    args = ap.parse_args()
    os.makedirs(args.staging, exist_ok=True)
    os.makedirs(args.out, exist_ok=True)

    cmd = [sys.executable, "-u", "/opt/kloudkart/event_generator.py", "--cohort", args.cohort,
           "--out", args.staging, "--minutes", str(args.minutes)]
    if args.flash_sale:
        cmd.append("--flash-sale")
    gen = subprocess.Popen(cmd, stdout=subprocess.DEVNULL)
    t0 = time.time()
    print(f"relay start {time.strftime('%H:%M:%S', time.gmtime(t0))} UTC; stall "
          f"{args.stall_category} from +{args.stall_from} to +{args.stall_to} min", flush=True)
    stalled_last = None
    while True:
        done = gen.poll() is not None
        for name in sorted(os.listdir(args.staging)):
            if name.startswith(".") or not name.endswith(".csv"):
                continue
            minute = (time.time() - t0) / 60
            stalled = args.stall_from <= minute < args.stall_to
            if stalled != stalled_last:
                print(f"{time.strftime('%H:%M:%S', time.gmtime())} UTC +{minute:.1f} min "
                      f"stall {'ON' if stalled else 'OFF'}", flush=True)
                stalled_last = stalled
            kept, dropped = relay_file(os.path.join(args.staging, name), args.out,
                                       args.stall_category if stalled else None)
            if dropped:
                print(f"  {name}: kept {kept} lines, dropped {dropped} purchase rows", flush=True)
        if done:
            break
        time.sleep(0.5)
    print(f"relay end {time.strftime('%H:%M:%S', time.gmtime())} UTC", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
