"""Counts what a landing folder holds, using the pipeline's own parsing rules (jobs/kk_rules.py).

Run inside the Spark container, with the folder as the only argument:

    python3 - /opt/kloudkart/landing/baseline < loadtest/count_landing.py

Prints one line: files, data lines, header lines and distinct event ids. A data line whose id
cannot be read (blank or malformed) counts as a data line but adds no id. Reading the lines and
the ids through kk_rules keeps this count identical to what the real loader would see.
"""
import glob
import os
import sys

sys.path.insert(0, os.environ.get("KK_JOBS_DIR", "/opt/kloudkart/jobs"))
import kk_rules


def main(folder: str) -> None:
    """Print the counts for every events_*.csv file in `folder`."""
    files = sorted(glob.glob(os.path.join(folder, "events_*.csv")))
    data_lines = header_lines = 0
    ids = set()
    for path in files:
        landed = kk_rules.landed_time(path)
        for line in kk_rules.read_lines(path):
            parsed = kk_rules.parse_line(line, landed)
            if parsed["kind"] == "header":
                header_lines += 1
            elif parsed["kind"] == "data":
                data_lines += 1
                if parsed["event_id"]:
                    ids.add(parsed["event_id"])
    print(f"files_on_disk={len(files)} data_lines={data_lines} header_lines={header_lines} "
          f"distinct_ids_in_files={len(ids)}")


if __name__ == "__main__":
    main(sys.argv[1])
