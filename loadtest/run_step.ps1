# =====================================================================
# run_step.ps1  -  one load-test step
# =====================================================================
# WHAT IT IS FOR
#   Runs ONE timed test: start a loader, feed it fake events at a chosen
#   rate for a few minutes, wait for it to catch up, and record how fresh
#   the data stayed and how busy the CPU was.
# WHEN IT RUNS, AND BY WHAT
#   Called once per step by loadtest\run_ladder.ps1. You can also run it by
#   hand (see the usage below).
# WHAT IT PRODUCES
#   Files in results\loadtest\ named after the label:
#     <label>.stats           CPU and memory samples every ~5 s
#     <label>.generator.log   what the event generator printed
#     <label>.loader.log      the loader's own log
#     <label>.files.csv       per-file landed/committed times and delay
#   and one summary JSON line, printed and added to steps.jsonl.
#
# One load-test step from a clean state, in its own database (kloudkart_load).
#
#   .\loadtest\run_step.ps1 <label> <spark|poll> <minutes> [generator args...]
#   .\loadtest\run_step.ps1 spark_r500 spark 3 --rate 500
#
# Each step starts empty: the generator is seeded by the cohort alone, so a
# second run re-sends the same event ids and would be (correctly) rejected as
# duplicates, which would make the step measure nothing (data_findings.md F-15).
# Needs Python on the PC for the summary (loadtest\summarise.py).

# Continue = show errors but keep going.
$ErrorActionPreference = 'Continue'
# Go to the repo root (the folder above loadtest\).
Set-Location (Split-Path $PSScriptRoot -Parent)
# $args holds the words typed after the script name. The first three are
# fixed: a label (used in file names), the loader ('spark' or 'poll') and the
# number of minutes. Everything after that ($genArgs) is passed to the
# generator, for example --rate 500. @( if ... ) keeps it a list even if empty.
$label = $args[0]; $loader = $args[1]; $minutes = $args[2]
$genArgs = @(if ($args.Count -gt 3) { $args[3..($args.Count - 1)] })
# Remember the current environment variables, then point kk.ps1 at a
# separate test database, folder and checkpoint so real data is untouched.
# They are put back in the "finally" block at the end.
$saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }
$env:DB_NAME = 'kloudkart_load'; $env:SOURCE_DIR = 'loadtest'; $env:CHECKPOINT = 'loadtest'
# Start of every output file name for this step.
$out = "results\loadtest\$label"
# Make sure the results folder exists (Out-Null hides the printed result).
New-Item -ItemType Directory -Force results\loadtest | Out-Null
# Get-OnDisk: how many events_* files are in the landing folder (counted
# inside the spark container; "|| true" stops grep's exit code 1 for "zero
# found" being treated as an error). Returns a number.
function Get-OnDisk { [int]("$(docker compose exec -T spark sh -c "ls /opt/kloudkart/landing/loadtest 2>/dev/null | grep -c '^events_' || true")".Trim()) }
# Get-Committed: how many files the loader has recorded as loaded in the database.
function Get-Committed { [int]("$(.\kk.ps1 sql -At -c 'SELECT COUNT(*) FROM live.ingested_files')".Trim()) }
# Windows PowerShell writes > and Tee-Object as UTF-16; result files are kept as plain UTF-8.
# Save-Text: a pipeline function. Use:  some-command | Save-Text "file.txt"
# It collects each line (process), passes it on, and at the end (end) writes
# the lines to the file as UTF-8 with no BOM marker.
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}
# Now-Utc: the current time in UTC as text, e.g. 2026-12-20T10:15:00Z.
function Now-Utc { (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }

# try { ... } finally { ... }: the finally block always runs, even after an
# error, so the environment is always restored.
try {
    # Clean slate. "*> $null" throws away all output. Stop any running
    # loader, make sure the tables exist, empty every table and remove old
    # logs. (reset-data also deletes the landing files and checkpoint.)
    .\kk.ps1 stop *> $null
    .\kk.ps1 poll-stop *> $null
    .\kk.ps1 db-init *> $null
    .\kk.ps1 reset-data *> $null
    docker compose exec -T spark rm -f /opt/kloudkart/checkpoints/_logs/loadtest.log /opt/kloudkart/checkpoints/_logs/poll_loadtest.log

    # Start the chosen loader. $logname is the log file it writes; $ready is
    # how many seconds to wait for it to start (Spark is slower to start).
    if ($loader -eq 'spark') { .\kk.ps1 start | Out-Null; $logname = 'loadtest.log'; $ready = 90 }
    else { .\kk.ps1 poll-start | Out-Null; $logname = 'poll_loadtest.log'; $ready = 30 }
    # Wait (check each second) until the log says the loader has started.
    for ($i = 0; $i -lt $ready; $i++) { if ((.\kk.ps1 cat-log $logname 2>$null) -match 'started query_id') { break }; Start-Sleep 1 }

    # CPU and memory of the Spark container (the loader; the generator runs in
    # its own container) every ~5 s while the step runs.
    # "docker compose ps -q spark" gives the container's id. Start-Job runs the
    # block in a background job, so it samples while the test carries on. The
    # job has its own scope, so the id and file path are passed in with
    # -ArgumentList and received by param(). Inside: docker stats --no-stream
    # takes one reading (CPU % and memory), and a line "time reading" is
    # appended to the .stats file, then it sleeps 4 s and repeats forever
    # (it is stopped later with Stop-Job).
    $sparkId = ("$(docker compose ps -q spark)").Trim()
    $statsFile = (Join-Path (Get-Location) "$out.stats")
    $sampler = Start-Job -ScriptBlock {
        param($id, $file)
        while ($true) {
            $s = docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' $id
            [System.IO.File]::AppendAllText($file, "$((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) $s`n")
            Start-Sleep 4
        }
    } -ArgumentList $sparkId, $statsFile

    # Run the feed for the chosen minutes. @genArgs splats the extra
    # generator options (for example --rate 500). "*>&1" merges all output
    # streams; Save-Text writes them to the generator log. The start and end
    # times are noted for the summary.
    $started = Now-Utc
    .\kk.ps1 feed --minutes $minutes @genArgs *>&1 | Save-Text "$out.generator.log" | Out-Null
    $feedEnded = Now-Utc

    # drain: wait until every landed file has been committed, at most 5 minutes
    # (150 checks, 2 s apart). $drained records yes or no for the summary.
    $drained = 'no'
    for ($i = 0; $i -lt 150; $i++) {
        if ((Get-OnDisk) -eq (Get-Committed)) { $drained = 'yes'; break }
        Start-Sleep 2
    }
    # Stop the CPU sampler and delete the job, then stop the loader.
    Stop-Job $sampler; Remove-Job $sampler
    if ($loader -eq 'spark') { .\kk.ps1 stop | Out-Null } else { .\kk.ps1 poll-stop | Out-Null }

    # Save the loader's log, then export the per-file timings from the
    # database as a CSV file. COPY (query) TO STDOUT WITH CSV HEADER makes
    # PostgreSQL print the result as CSV with a header row. The "|" at the end
    # of the line continues the pipeline on the next line.
    .\kk.ps1 cat-log $logname | Save-Text "$out.loader.log" | Out-Null
    .\kk.ps1 sql -c "COPY (SELECT file_name, landed_at, committed_at, landed_to_queryable_s, data_rows FROM live.file_freshness ORDER BY landed_at) TO STDOUT WITH CSV HEADER" |
        Save-Text "$out.files.csv" | Out-Null
    # Run the Python summary script. It reads the files written above and
    # prints one JSON line of results. The backtick at the end of a line
    # means the command continues on the next line. "--args=..." passes the
    # generator options as one text.
    $line = python loadtest\summarise.py --label $label --loader $loader --minutes $minutes `
        "--args=$($genArgs -join ' ')" --started $started --feed-ended $feedEnded --drained $drained `
        --files-on-disk (Get-OnDisk) --prefix $out
    # Show the line (the ladder reads it) and add it to the results file.
    Write-Output $line
    Add-Content results\loadtest\steps.jsonl $line
}
finally {
    # Put the three environment variables back to what they were.
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
