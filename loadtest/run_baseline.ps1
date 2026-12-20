# run_baseline.ps1 - reproduce the "before" picture: the obvious design, measured.
#
# jobs/baseline_naive.py reads the feed with Spark and appends every row to PostgreSQL
# with no duplicate protection. This script feeds it for 3 minutes, re-uploads 30 of the
# files (like last month's outage), then counts what the table and the files hold. The gap
# between "rows in table" and "distinct event ids" is the damage a re-upload does.
#
# Run from the repository folder with Docker running (about 6 minutes):
#     .\loadtest\run_baseline.ps1
#
# Writes (overwriting any earlier run):
#     results\baseline\naive_generator.log   the 3-minute feed
#     results\baseline\naive_replay.log      the files re-sent under new names
#     results\baseline\naive_job.log         the naive Spark job's own log
#     results\baseline\naive_counts.txt      rows, distinct ids, extra copies, file counts
#     results\diagnosis\profile_baseline_folder.json   file-level profile of the folder
#
# It uses its own database (kloudkart_baseline), landing folder and checkpoint, all named
# "baseline", and restores the caller's launcher settings when it ends.
# The header-row count below relies on the naive job not stripping headers; if it ever does,
# that column reads 0 and the file-side header_lines figure is the one to trust.

$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
. "$PSScriptRoot\common.ps1"

$out = 'results\baseline'
$folder = 'baseline'
$naiveLog = 'baseline_naive.log'
New-Item -ItemType Directory -Force $out, 'results\diagnosis' | Out-Null
$saved = Use-Settings 'kloudkart_baseline' $folder $folder

try {
    .\kk.ps1 db-init | Out-Null; Assert-Ok 'kk.ps1 db-init'
    .\kk.ps1 reset-data | Out-Null; Assert-Ok 'kk.ps1 reset-data'
    .\kk.ps1 sql -c 'DROP TABLE IF EXISTS public.naive_events' | Out-Null; Assert-Ok 'dropping naive_events'

    .\kk.ps1 naive-start | Out-Null; Assert-Ok 'kk.ps1 naive-start'
    $up = Wait-Until { (.\kk.ps1 cat-log $naiveLog 2>$null) -match 'SparkContext' } 90
    if (-not $up) { throw "the naive job wrote nothing to $naiveLog within 90 s" }

    .\kk.ps1 feed --minutes 3 *>&1 | Save-Text "$out\naive_generator.log" | Out-Null; Assert-Ok 'kk.ps1 feed'
    .\kk.ps1 replay *>&1 | Save-Text "$out\naive_replay.log" | Out-Null; Assert-Ok 'kk.ps1 replay'

    # Drained = the row count in the table has stopped changing for 30 s.
    $script:last = -1; $script:stableSince = Get-Date
    $drained = Wait-Until {
        $now = [int]("$(.\kk.ps1 sql -At -c 'SELECT COUNT(*) FROM public.naive_events')".Trim())
        if ($now -ne $script:last) { $script:last = $now; $script:stableSince = Get-Date }
        ((Get-Date) - $script:stableSince).TotalSeconds -ge 30
    } 300 5
    if (-not $drained) { throw 'the naive table was still growing after 5 minutes' }

    .\kk.ps1 naive-stop | Out-Null
    .\kk.ps1 cat-log $naiveLog | Save-Text "$out\naive_job.log" | Out-Null

    $counts = @()
    $counts += .\kk.ps1 sql -c "SELECT count(*) AS rows_in_table, count(DISTINCT event_id) AS distinct_event_ids, count(*) - count(DISTINCT event_id) AS extra_copies, count(*) FILTER (WHERE event_id = 'event_id') AS header_rows_loaded_as_data FROM public.naive_events"
    Assert-Ok 'counting naive_events'
    $counts += ''
    $counts += .\kk.ps1 sql -c "SELECT lower(event_type) AS event_type_lower, count(*) AS n FROM public.naive_events GROUP BY 1 ORDER BY n DESC"
    $counts += ''
    $counts += (Get-Content -Raw loadtest\count_landing.py | docker compose exec -T spark python3 - "$LandingRoot/$folder")
    Assert-Ok 'counting the landing folder'
    $counts | Save-Text "$out\naive_counts.txt" | Out-Null

    docker compose exec -T spark python3 "$ContainerRoot/jobs/profile_feed.py" --landing "$LandingRoot/$folder" --out /tmp/profile_baseline_folder.json | Out-Null
    Assert-Ok 'profile_feed.py'
    docker compose cp spark:/tmp/profile_baseline_folder.json results\diagnosis\profile_baseline_folder.json | Out-Null
    Assert-Ok 'copying the profile'
    Get-Content "$out\naive_counts.txt"
}
finally {
    .\kk.ps1 naive-stop *> $null
    Restore-Settings $saved
}
