"""Demo only: replay a flash-sale cart stall through the real pipeline.

Runs the generator into a staging folder and moves each finished file into the
landing folder. Between --stall-from and --stall-to minutes after the start it
drops purchase rows for one category, so shoppers in that category still view
and add to cart but nobody buys: the pattern Nana missed last month. Everything
downstream (job, scoreboard, cart-stall alert) runs unchanged.

Where it sits: this is a test and demo tool, never used in production. It
replaces the normal "generator writes straight into the landing folder" step.
The real streaming job and the cart-stall alert (cart_stall_alert.py) then see
what looks like a genuine stall. It is started by the demo command in kk.ps1
(which runs it with docker compose), inside the container where
/opt/kloudkart/event_generator.py exists. It uses the line-parsing rules in kk_rules.py so it reads rows
exactly as the real job does.
"""
# `from __future__ import annotations` lets type hints such as `str | None`
# (meaning "a string or nothing") work on older Python versions.
from __future__ import annotations

# argparse reads command-line options; subprocess starts other programs;
# time gives clocks and sleep.
import argparse
import os
import subprocess
import sys
import time

# kk_rules is this project's own module (jobs/kk_rules.py) holding the shared
# file-reading and row-parsing rules.
import kk_rules

UTC = kk_rules.UTC


def relay_file(src: str, dst_dir: str, drop_category: str | None) -> tuple[int, int]:
    """Copy one finished feed file to the landing folder, optionally removing purchases.

    Why it exists: to fake a stall, purchase rows for one category must vanish
    while every other row (views, cart-adds, other categories) stays.

    Inputs:
        src: full path of a finished file in the staging folder.
        dst_dir: the landing folder the streaming job watches.
        drop_category: category whose purchase rows are removed, for example
            "Phones and Accessories"; or None to keep every row.

    Output: a tuple (kept, dropped): how many lines were written and how many
    purchase rows were removed. For example (118, 7).

    Side effects: writes a new file into dst_dir and then deletes `src`.
    The new file is written under a hidden name first and renamed at the end,
    so the streaming job never sees a half-written file.
    """
    # Read every line of the staged file (the splitting rules match Spark's).
    lines = kk_rules.read_lines(src)
    kept, dropped = [], 0
    for line in lines:
        # Parse the line into a dictionary (key -> value pairs) describing it.
        # "kind" says whether it is a data row, a header or a blank line.
        p = kk_rules.parse_line(line, kk_rules.landed_time(src))
        # Drop the line only if all four things are true: we are asked to drop
        # a category, it is a data row, it is a purchase, and it is that
        # category. p.get("x") returns None instead of failing if "x" is absent.
        if (drop_category and p.get("kind") == "data" and p.get("event_type") == "purchase"
                and p.get("category") == drop_category):
            dropped += 1
            # `continue` jumps to the next line, skipping the append below.
            continue
        # Keep the original text of the line (not the parsed copy).
        kept.append(line)
    name = os.path.basename(src)
    # The temporary name starts with a dot; the streaming job ignores those.
    tmp = os.path.join(dst_dir, "." + name + ".relay")
    # `with open(...)` opens the file and closes it automatically afterwards.
    # newline="" stops Python changing line endings; "w" means write.
    with open(tmp, "w", encoding="utf-8", newline="") as fh:
        fh.write("\n".join(kept) + "\n")
    # Dot-files are ignored by the job; the rename makes the file appear whole.
    os.replace(tmp, os.path.join(dst_dir, name))
    # Remove the staged original so it is not relayed twice.
    os.remove(src)
    return len(kept), dropped


def main() -> int:
    """Run the generator and relay its files to the landing folder until it ends.

    Inputs (command-line options):
        --cohort (required): name of the shopper cohort, for example
            cohort_1, passed to the generator.
        --staging (required): folder the generator writes to.
        --out (required): the landing folder the job watches.
        --minutes: how long the generator runs, default 30.
        --stall-category: category to silence, default "Phones and Accessories".
        --stall-from / --stall-to: the stall window, in minutes after start
            (default 12 to 22).
        --flash-sale: switch on the generator's flash-sale mode.

    Output: returns 0 (success). Prints progress lines (start, stall ON/OFF,
    per-file counts, end).

    Side effects: creates the folders, starts the generator as a separate
    process, writes and deletes files, sleeps half a second between sweeps.
    """
    # Define the command-line options. required=True means the script refuses
    # to start without it; action="store_true" makes an on/off flag.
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
    # Make both folders if missing (exist_ok=True: no error if they exist).
    os.makedirs(args.staging, exist_ok=True)
    os.makedirs(args.out, exist_ok=True)

    # Build the generator's command line as a list of words. sys.executable is
    # the Python program running this script; -u turns off output buffering.
    cmd = [sys.executable, "-u", "/opt/kloudkart/event_generator.py", "--cohort", args.cohort,
           "--out", args.staging, "--minutes", str(args.minutes)]
    if args.flash_sale:
        cmd.append("--flash-sale")
    # Start the generator in the background (Popen does not wait for it) and
    # throw away its printed output.
    gen = subprocess.Popen(cmd, stdout=subprocess.DEVNULL)
    # t0 is the start time in seconds; "minutes since start" is measured from it.
    t0 = time.time()
    print(f"relay start {time.strftime('%H:%M:%S', time.gmtime(t0))} UTC; stall "
          f"{args.stall_category} from +{args.stall_from} to +{args.stall_to} min", flush=True)
    # Remembers whether the stall was on at the last file, so we print only
    # when it switches. None means "no file seen yet".
    stalled_last = None
    # Loop until the generator has finished and the staging folder is emptied.
    while True:
        # poll() returns None while the generator still runs. We check this
        # BEFORE listing files so files written just before it exits are not
        # missed: one more sweep happens, then the loop ends.
        done = gen.poll() is not None
        # sorted() puts the files in name order, which is time order.
        for name in sorted(os.listdir(args.staging)):
            # Skip hidden files (the generator's own temporary files) and
            # anything that is not a .csv file.
            if name.startswith(".") or not name.endswith(".csv"):
                continue
            minute = (time.time() - t0) / 60
            # Python allows a chained comparison: true when minute is at least
            # stall_from and below stall_to.
            stalled = args.stall_from <= minute < args.stall_to
            # Print a message only when the stall switches on or off.
            if stalled != stalled_last:
                print(f"{time.strftime('%H:%M:%S', time.gmtime())} UTC +{minute:.1f} min "
                      f"stall {'ON' if stalled else 'OFF'}", flush=True)
                stalled_last = stalled
            # Relay the file. Tuple unpacking splits the returned pair
            # (kept, dropped) into two variables. The conditional expression
            # passes the category only while the stall is on, otherwise None.
            kept, dropped = relay_file(os.path.join(args.staging, name), args.out,
                                       args.stall_category if stalled else None)
            if dropped:
                print(f"  {name}: kept {kept} lines, dropped {dropped} purchase rows", flush=True)
        if done:
            break
        # Pause half a second before checking the staging folder again.
        time.sleep(0.5)
    print(f"relay end {time.strftime('%H:%M:%S', time.gmtime())} UTC", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
