# run_baseline.ps1 - reproduce the "before" picture: the obvious design, measured.
#
# What it shows: jobs/baseline_naive.py reads the feed with Spark and appends every
# row to PostgreSQL with no duplicate protection. This script feeds it for 3
# minutes, then re-uploads 30 of the files (like last month's outage), then counts
# what the table holds. The gap between "rows in table" and "distinct event ids" is
# the damage a re-upload does to a design without duplicate safety.
#
# How to run (about 6 minutes, from the repository folder, Docker running):
#     .\loadtest\run_baseline.ps1
#
# What it writes (replacing the old files):
#     results\baseline\naive_generator.log   the 3-minute feed, file by file
#     results\baseline\naive_replay.log      which files were re-sent under new names
#     results\baseline\naive_job.log         the naive Spark job's own log
#     results\baseline\naive_counts.txt      the counts: rows, distinct ids, extra copies
#     results\diagnosis\profile_baseline_folder.json   file-level profile of the folder
#
# It uses its own database (kloudkart_baseline), landing folder and checkpoint, all
# named "baseline", so it never touches live data. It sets three environment
# variables for the launcher and puts the old values back when it ends.

$ErrorActionPreference = 'Continue'
# Work from the repository folder, whatever folder the script was started from.
Set-Location (Split-Path $PSScriptRoot -Parent)
$out = 'results\baseline'
New-Item -ItemType Directory -Force $out | Out-Null

# Remember the caller's settings so they can be restored at the end.
$saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }

# Save-Text: show each line on screen AND write all lines to a file (UTF-8, no BOM).
# A "begin / process / end" function runs once, then once per piped line, then once.
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}

# A small Python program, sent to the Spark container, that measures the landing
# folder itself: how many files, how many data lines, how many header lines and how
# many different event ids are in the files. It is the "what should be there" side.
$countFiles = @'
import glob, os
files = sorted(glob.glob("/opt/kloudkart/landing/baseline/events_*.csv"))
data_lines = header_lines = 0
ids = set()
for f in files:
    with open(f, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if line.startswith("event_id,"):
                header_lines += 1
            elif line.strip():
                data_lines += 1
                ids.add(line.split(",")[0])
print(f"files_on_disk={len(files)} data_lines={data_lines} header_lines={header_lines} distinct_ids_in_files={len(ids)}")
'@

try {
    # The three settings the launcher (kk.ps1) reads: database, landing folder name, checkpoint name.
    $env:DB_NAME = 'kloudkart_baseline'; $env:SOURCE_DIR = 'baseline'; $env:CHECKPOINT = 'baseline'

    # Start clean: create the database, empty the folder and checkpoint, drop the naive table.
    .\kk.ps1 db-init | Out-Null
    .\kk.ps1 reset-data | Out-Null
    .\kk.ps1 sql -c 'DROP TABLE IF EXISTS public.naive_events' | Out-Null
    docker compose exec -T spark mkdir -p /opt/kloudkart/landing/baseline /opt/kloudkart/checkpoints/_logs

    # Start the naive job in the background (-d). PGDATABASE tells it which database to write to.
    # Its output goes to a log file inside the container.
    docker compose exec -d -e "PGDATABASE=$env:DB_NAME" spark bash -c "spark-submit --master 'local[2]' --conf spark.ui.showConsoleProgress=false /opt/kloudkart/jobs/baseline_naive.py /opt/kloudkart/landing/baseline /opt/kloudkart/checkpoints/baseline > /opt/kloudkart/checkpoints/_logs/baseline_naive.log 2>&1"
    Start-Sleep 25   # let Spark start before the first file lands

    # The 3-minute feed, then the re-upload of files that already landed.
    .\kk.ps1 feed --minutes 3 *>&1 | Save-Text "$out\naive_generator.log" | Out-Null
    .\kk.ps1 replay *>&1 | Save-Text "$out\naive_replay.log" | Out-Null
    Start-Sleep 40   # give the naive job time to read the last files

    # Stop the naive job and keep its log.
    docker compose exec -T spark pkill -f baseline_naive.py | Out-Null
    docker compose exec -T spark cat /opt/kloudkart/checkpoints/_logs/baseline_naive.log | Save-Text "$out\naive_job.log" | Out-Null

    # Count what the table holds, then what the files hold.
    $counts = @()
    $counts += .\kk.ps1 sql -c "SELECT count(*) AS rows_in_table, count(DISTINCT event_id) AS distinct_event_ids, count(*) - count(DISTINCT event_id) AS extra_copies, count(*) FILTER (WHERE event_id = 'event_id') AS header_rows_loaded_as_data FROM public.naive_events"
    $counts += ''
    $counts += .\kk.ps1 sql -c "SELECT lower(event_type) AS event_type_lower, count(*) AS n FROM public.naive_events GROUP BY 1 ORDER BY n DESC"
    $counts += ''
    $counts += ($countFiles | docker compose exec -T spark python3 -)
    $counts | Save-Text "$out\naive_counts.txt" | Out-Null

    # File-level profile of the same folder (independent of the database).
    docker compose exec -T spark python3 /opt/kloudkart/jobs/profile_feed.py --landing /opt/kloudkart/landing/baseline --out /tmp/profile_baseline_folder.json | Out-Null
    docker compose cp spark:/tmp/profile_baseline_folder.json results\diagnosis\profile_baseline_folder.json | Out-Null
    Get-Content "$out\naive_counts.txt"
}
finally {
    # Put the caller's settings back, whatever happened above.
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
