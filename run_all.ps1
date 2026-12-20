# =====================================================================
# run_all.ps1  -  the whole lab in one command
# =====================================================================
# WHAT IT IS FOR
#   Proves the pipeline works from a cold start, with no manual steps.
# WHEN IT RUNS, AND BY WHAT
#   You run it by hand:  .\run_all.ps1   (options are listed below).
#   It calls kk.ps1 for every step.
# WHAT IT PRODUCES
#   Log and result files in results\run_all\<SourceDir>\ :
#     run_all.log, generator.log, reconcile_after_feed.txt, before_replay.txt,
#     after_replay.txt, replay.log, reconcile_after_replay.txt, latency.txt,
#     status.txt.
#   It stops with an error (and a non-zero exit code) at the first failed step.
#   The job and the alerts are left running at the end.
#
# One command, from just the feed and .env, to a proven pipeline (Windows PowerShell):
#   build and start the containers, create every table, start the job and both
#   alerts, run the 20-minute feed, re-upload half of it (last month's incident),
#   then reconcile every row and summarise landed-to-queryable time.
#
#   .\run_all.ps1
#   .\run_all.ps1 -SourceDir e2e -Checkpoint e2e -Database kloudkart_e2e
#   .\run_all.ps1 -FeedMinutes 5 -SourceDir try1 -Checkpoint try1
#   .\run_all.ps1 -Reset            # empty that folder, checkpoint and tables first
#
# It refuses to run over a landing folder that already holds files: the feed is
# seeded by the cohort, so a second run re-sends the same event ids and they
# would be (correctly) counted as duplicates. Use new names, or -Reset.

# param(...) declares the options you can type after the script name, for
# example -FeedMinutes 5. Each has a type in [brackets] and a default value.
# [switch] is an on/off flag: present means true.
param(
    # How many minutes of fake feed to generate.
    [int]$FeedMinutes = 20,
    # Landing sub-folder to use (kk.ps1 reads it as SOURCE_DIR).
    [string]$SourceDir = 'live',
    # Checkpoint name (kk.ps1 reads it as CHECKPOINT).
    [string]$Checkpoint = 'live_events',
    # Database name. Empty means "use the one in .env".
    [string]$Database = '',
    # -Reset: wipe old data first (see the top of the file).
    [switch]$Reset
)
# 'Stop' = treat any error as fatal and jump to the end (the "finally" block
# still runs), instead of carrying on.
$ErrorActionPreference = 'Stop'
# Work from the folder this script is in.
Set-Location $PSScriptRoot
# Stop early if the .env file (passwords and ports) is missing.
if (-not (Test-Path .env)) { Write-Host 'missing .env: copy .env.example to .env and set a password (runbook.md section 1)'; exit 1 }

# kk.ps1 reads its settings from these; restored at the end.
# Remember the current values of the three environment variables ...
$saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }
# ... then set them to this run's values. Programs started from here (kk.ps1)
# inherit them. DB_NAME is only changed if -Database was given.
$env:SOURCE_DIR = $SourceDir; $env:CHECKPOINT = $Checkpoint
if ($Database) { $env:DB_NAME = $Database }

# Windows PowerShell writes > and Tee-Object as UTF-16; result files are kept as plain UTF-8.
# Save-Text: a "pipeline function". Use it like:  some-command | Save-Text "file.txt"
#   begin   - runs once first: makes an empty list.
#   process - runs for each line that arrives: adds it to the list, then passes
#             the line on ($_) so it still shows on screen.
#   end     - runs once at the finish: writes all lines to the file as UTF-8
#             without a BOM (the hidden marker at the start of some files).
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}

# Folder for this run's result files, created if missing (-Force = no error
# if it already exists; Out-Null hides the printed result).
$out = "results\run_all\$SourceDir"
New-Item -ItemType Directory -Force $out | Out-Null
# Say: print a message with a UTC time stamp, and also append it to run_all.log.
function Say($text) { $line = "$((Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')) $text"; Write-Host $line; Add-Content "$out\run_all.log" $line }
# Get-Value: run one SQL query and return its single value as text.
# -At = "unaligned, tuples only": plain output with no headings or borders.
# If psql failed (non-zero $LASTEXITCODE) the script stops with an error.
function Get-Value($query) {
    $value = .\kk.ps1 sql -At -c $query
    if ($LASTEXITCODE -ne 0) { throw "Database query failed (exit $LASTEXITCODE): $query" }
    return ("$value").Trim()
}
# Get-OnDisk: how many files named events_* are in the landing folder.
# It runs "ls | grep -c" inside the spark container. grep -c prints a count
# but exits with code 1 when the count is 0, so "|| true" keeps that from
# being treated as a failure.
function Get-OnDisk {
    $n = docker compose exec -T spark sh -c "ls /opt/kloudkart/landing/$SourceDir 2>/dev/null | grep -c '^events_' || true"
    if ($LASTEXITCODE -ne 0) { throw "Could not list landing files (exit $LASTEXITCODE)" }
    return [int]("$n".Trim())
}
# Get-IngestedFileCount: how many file records are in live.ingested_files
# (one per file the pipeline has loaded). [int] turns the text into a number.
function Get-IngestedFileCount {
    return [int](Get-Value 'SELECT COUNT(*) FROM live.ingested_files')
}
# Wait-Drain: wait until the pipeline has loaded all the new files.
# It checks every 2 seconds, at most 150 times (= 5 minutes). "Drained" means
# the number of new file records equals the number of new files landed.
# Returns $true when drained, $false on timeout.
function Wait-Drain([int]$initialCount, [int]$expectedNewFiles) {
    for ($i = 0; $i -lt 150; $i++) {
        if ((Get-IngestedFileCount) - $initialCount -eq $expectedNewFiles) { return $true }
        Start-Sleep -Seconds 2
    }
    Say "files still waiting after 5 minutes (expected $expectedNewFiles new file records)"
    return $false
}
# $FINGERPRINT: one SQL query (kept in a single-quoted text) that summarises
# the data in three numbers: how many events are stored; the total purchases on
# the scoreboard; and an md5 "fingerprint" of every scoreboard row
# (string_agg joins the values of all rows into one text, in a fixed order;
# md5 shrinks that to a short code). If any scoreboard number changed, the
# fingerprint would change. It is taken before and after the re-upload to
# prove that re-sending files changes nothing. ('' inside the text is one quote.)
$FINGERPRINT_HEADER = 'events|board_purchases|board_fingerprint'
$FINGERPRINT = 'SELECT (SELECT COUNT(*) FROM live.events) AS events, (SELECT SUM(purchases) FROM live.scoreboard_minute) AS board_purchases, (SELECT md5(string_agg(minute || category || views || cart_adds || purchases || revenue_ghs, '','' ORDER BY minute, category)) FROM live.scoreboard_minute) AS board_fingerprint'

# try { ... } finally { ... }: the finally block ALWAYS runs, even after an
# error, so the environment variables are always put back.
try {
    # Step 1: start the containers.
    Say 'containers up'
    .\kk.ps1 up
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed (exit $LASTEXITCODE)" }
    # Wait up to 120 s (60 x 2 s) for PostgreSQL to accept connections.
    # pg_isready exits with 0 when the database is ready.
    $dbReady = $false
    for ($i = 0; $i -lt 60; $i++) {
        docker compose exec -T db pg_isready -q
        if ($LASTEXITCODE -eq 0) { $dbReady = $true; break }
        Start-Sleep 2
    }
    if (-not $dbReady) { throw 'PostgreSQL did not become ready within 120 seconds' }
    # Step 2: create the database (if needed) and all tables, views and roles.
    .\kk.ps1 db-init
    if ($LASTEXITCODE -ne 0) { throw "Database initialisation failed (exit $LASTEXITCODE)" }

    # Step 3: safety check. If the landing folder already has files, either
    # wipe everything (-Reset) or refuse (see the top of the file for why).
    if ((Get-OnDisk) -gt 0) {
        if ($Reset) {
            .\kk.ps1 stop
            if ($LASTEXITCODE -ne 0) { throw "Could not stop the job before reset (exit $LASTEXITCODE)" }
            .\kk.ps1 reset-data
            if ($LASTEXITCODE -ne 0) { throw "Could not reset test data (exit $LASTEXITCODE)" }
        }
        else { Say "landing folder $SourceDir is not empty; see the top of this script"; exit 1 }
    }

    # Step 4: start the Spark job, wait until its log says the query started
    # (up to 90 s, checking each second; -match tests the text against the
    # pattern), then start the two alerts.
    Say 'start job and alerts'
    .\kk.ps1 start
    if ($LASTEXITCODE -ne 0) { throw "Could not start the streaming job (exit $LASTEXITCODE)" }
    for ($i = 0; $i -lt 90; $i++) { if ((.\kk.ps1 cat-log "$Checkpoint.log" 2>$null) -match 'started query_id') { break }; Start-Sleep 1 }
    if ($i -eq 90) { throw 'Streaming job did not report that its query started within 90 seconds' }
    .\kk.ps1 alert-start
    if ($LASTEXITCODE -ne 0) { throw "Could not start freshness alert (exit $LASTEXITCODE)" }
    .\kk.ps1 cart-alert-start
    if ($LASTEXITCODE -ne 0) { throw "Could not start cart-stall alert (exit $LASTEXITCODE)" }

    # Step 5: generate the feed. Note the counts before so we know how many
    # files the feed adds. "*>&1" merges all output streams (errors too) into
    # one, which Save-Text writes to generator.log; Out-Null hides it on screen.
    Say "feed $FeedMinutes min"
    $filesBeforeFeed = Get-OnDisk
    $ingestedBeforeFeed = Get-IngestedFileCount
    .\kk.ps1 feed --minutes $FeedMinutes *>&1 | Save-Text "$out\generator.log" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Feed generator failed (exit $LASTEXITCODE)" }
    $filesAfterFeed = Get-OnDisk
    $newFeedFiles = $filesAfterFeed - $filesBeforeFeed
    if ($newFeedFiles -le 0) { throw 'Feed generator produced no files' }
    # Wait until the pipeline has loaded every new file.
    if (-not (Wait-Drain $ingestedBeforeFeed $newFeedFiles)) { throw 'Feed files did not drain before timeout' }
    # Step 6: reconcile = compare every file line with the database. It prints
    # a report that must contain "RESULT: PASS" (\s+ = one or more spaces);
    # -join "`n" glues the lines into one text so -notmatch can search it.
    # The report is saved to reconcile_after_feed.txt.
    $feedReconcile = .\kk.ps1 reconcile --json "/opt/kloudkart/checkpoints/_logs/reconcile_${SourceDir}_feed.json"
    $feedExitCode = $LASTEXITCODE
    $feedReconcile | Save-Text "$out\reconcile_after_feed.txt" | Out-Null
    if ($feedExitCode -ne 0 -or ($feedReconcile -join "`n") -notmatch 'RESULT:\s+PASS') {
        throw "Feed reconciliation failed (exit $feedExitCode)"
    }

    # Step 7: re-upload half the feed under new names (last month's incident).
    # Save the fingerprint first so it can be compared afterwards.
    Say 're-upload half of the feed'
    $filesBeforeReplay = Get-OnDisk
    $ingestedBeforeReplay = Get-IngestedFileCount
    @($FINGERPRINT_HEADER; Get-Value $FINGERPRINT) | Save-Text "$out\before_replay.txt" | Out-Null
    .\kk.ps1 replay *>&1 | Save-Text "$out\replay.log" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Replay generator failed (exit $LASTEXITCODE)" }
    $newReplayFiles = (Get-OnDisk) - $filesBeforeReplay
    if ($newReplayFiles -le 0) { throw 'Replay produced no files' }
    if (-not (Wait-Drain $ingestedBeforeReplay $newReplayFiles)) { throw 'Replay files did not drain before timeout' }
    # Fingerprint again, then reconcile again (same PASS check as before).
    @($FINGERPRINT_HEADER; Get-Value $FINGERPRINT) | Save-Text "$out\after_replay.txt" | Out-Null
    $replayReconcile = .\kk.ps1 reconcile --json "/opt/kloudkart/checkpoints/_logs/reconcile_${SourceDir}_replay.json"
    $replayExitCode = $LASTEXITCODE
    $replayReconcile | Save-Text "$out\reconcile_after_replay.txt" | Out-Null
    if ($replayExitCode -ne 0 -or ($replayReconcile -join "`n") -notmatch 'RESULT:\s+PASS') {
        throw "Replay reconciliation failed (exit $replayExitCode)"
    }
    # The key proof: the before and after fingerprints must be identical.
    # If not, the duplicate protection failed, so exit with code 1.
    $before = Get-Content "$out\before_replay.txt"; $after = Get-Content "$out\after_replay.txt"
    if ("$before" -eq "$after") { Say "re-upload changed nothing: $($after[-1])" }
    else { Say "re-upload CHANGED the numbers: before $before after $after"; exit 1 }

    # Step 8: latency summary (sql\91_latency_summary.sql). '-infinity' and
    # 'infinity' mean "from the beginning to the end of time", so all files
    # count. Then save the status output too.
    Say 'latency'
    .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='-infinity'" -v "to='infinity'" | Save-Text "$out\latency.txt"
    if ($LASTEXITCODE -ne 0) { throw "Latency query failed (exit $LASTEXITCODE)" }
    .\kk.ps1 status | Save-Text "$out\status.txt"
    if ($LASTEXITCODE -ne 0) { throw "Status query failed (exit $LASTEXITCODE)" }
    Say 'done; job and alerts keep running (.\kk.ps1 stop, alert-stop, cart-alert-stop)'
}
finally {
    # Put the three environment variables back to what they were before.
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
