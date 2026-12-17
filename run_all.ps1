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
param(
    [int]$FeedMinutes = 20,
    [string]$SourceDir = 'live',
    [string]$Checkpoint = 'live_events',
    [string]$Database = '',
    [switch]$Reset
)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
if (-not (Test-Path .env)) { Write-Host 'missing .env: copy .env.example to .env and set a password (runbook.md section 1)'; exit 1 }

# kk.ps1 reads its settings from these; restored at the end.
$saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }
$env:SOURCE_DIR = $SourceDir; $env:CHECKPOINT = $Checkpoint
if ($Database) { $env:DB_NAME = $Database }

# Windows PowerShell writes > and Tee-Object as UTF-16; result files are kept as plain UTF-8.
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}

$out = "results\run_all\$SourceDir"
New-Item -ItemType Directory -Force $out | Out-Null
function Say($text) { $line = "$((Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')) $text"; Write-Host $line; Add-Content "$out\run_all.log" $line }
function Get-Value($query) {
    $value = .\kk.ps1 sql -At -c $query
    if ($LASTEXITCODE -ne 0) { throw "Database query failed (exit $LASTEXITCODE): $query" }
    return ("$value").Trim()
}
function Get-OnDisk {
    $n = docker compose exec -T spark sh -c "ls /opt/kloudkart/landing/$SourceDir 2>/dev/null | grep -c '^events_' || true"
    if ($LASTEXITCODE -ne 0) { throw "Could not list landing files (exit $LASTEXITCODE)" }
    return [int]("$n".Trim())
}
function Get-IngestedFileCount {
    return [int](Get-Value 'SELECT COUNT(*) FROM live.ingested_files')
}
function Wait-Drain([int]$initialCount, [int]$expectedNewFiles) {
    for ($i = 0; $i -lt 150; $i++) {
        if ((Get-IngestedFileCount) - $initialCount -eq $expectedNewFiles) { return $true }
        Start-Sleep -Seconds 2
    }
    Say "files still waiting after 5 minutes (expected $expectedNewFiles new file records)"
    return $false
}
$FINGERPRINT = 'SELECT (SELECT COUNT(*) FROM live.events) AS events, (SELECT SUM(purchases) FROM live.scoreboard_minute) AS board_purchases, (SELECT md5(string_agg(minute || category || views || cart_adds || purchases || revenue_ghs, '','' ORDER BY minute, category)) FROM live.scoreboard_minute) AS board_fingerprint'

try {
    Say 'containers up'
    .\kk.ps1 up
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed (exit $LASTEXITCODE)" }
    $dbReady = $false
    for ($i = 0; $i -lt 60; $i++) {
        docker compose exec -T db pg_isready -q
        if ($LASTEXITCODE -eq 0) { $dbReady = $true; break }
        Start-Sleep 2
    }
    if (-not $dbReady) { throw 'PostgreSQL did not become ready within 120 seconds' }
    .\kk.ps1 db-init
    if ($LASTEXITCODE -ne 0) { throw "Database initialization failed (exit $LASTEXITCODE)" }

    if ((Get-OnDisk) -gt 0) {
        if ($Reset) {
            .\kk.ps1 stop
            if ($LASTEXITCODE -ne 0) { throw "Could not stop the job before reset (exit $LASTEXITCODE)" }
            .\kk.ps1 reset-data
            if ($LASTEXITCODE -ne 0) { throw "Could not reset test data (exit $LASTEXITCODE)" }
        }
        else { Say "landing folder $SourceDir is not empty; see the top of this script"; exit 1 }
    }

    Say 'start job and alerts'
    .\kk.ps1 start
    if ($LASTEXITCODE -ne 0) { throw "Could not start the streaming job (exit $LASTEXITCODE)" }
    for ($i = 0; $i -lt 90; $i++) { if ((.\kk.ps1 cat-log "$Checkpoint.log" 2>$null) -match 'started query_id') { break }; Start-Sleep 1 }
    if ($i -eq 90) { throw 'Streaming job did not report that its query started within 90 seconds' }
    .\kk.ps1 alert-start
    if ($LASTEXITCODE -ne 0) { throw "Could not start freshness alert (exit $LASTEXITCODE)" }
    .\kk.ps1 cart-alert-start
    if ($LASTEXITCODE -ne 0) { throw "Could not start cart-stall alert (exit $LASTEXITCODE)" }

    Say "feed $FeedMinutes min"
    $filesBeforeFeed = Get-OnDisk
    $ingestedBeforeFeed = Get-IngestedFileCount
    .\kk.ps1 feed --minutes $FeedMinutes *>&1 | Save-Text "$out\generator.log" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Feed generator failed (exit $LASTEXITCODE)" }
    $filesAfterFeed = Get-OnDisk
    $newFeedFiles = $filesAfterFeed - $filesBeforeFeed
    if ($newFeedFiles -le 0) { throw 'Feed generator produced no files' }
    if (-not (Wait-Drain $ingestedBeforeFeed $newFeedFiles)) { throw 'Feed files did not drain before timeout' }
    $feedReconcile = .\kk.ps1 reconcile --json "/opt/kloudkart/checkpoints/_logs/reconcile_${SourceDir}_feed.json"
    $feedExitCode = $LASTEXITCODE
    $feedReconcile | Save-Text "$out\reconcile_after_feed.txt" | Out-Null
    if ($feedExitCode -ne 0 -or ($feedReconcile -join "`n") -notmatch 'RESULT:\s+PASS') {
        throw "Feed reconciliation failed (exit $feedExitCode)"
    }

    Say 're-upload half of the feed'
    $filesBeforeReplay = Get-OnDisk
    $ingestedBeforeReplay = Get-IngestedFileCount
    Get-Value $FINGERPRINT | Save-Text "$out\before_replay.txt" | Out-Null
    .\kk.ps1 replay *>&1 | Save-Text "$out\replay.log" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Replay generator failed (exit $LASTEXITCODE)" }
    $newReplayFiles = (Get-OnDisk) - $filesBeforeReplay
    if ($newReplayFiles -le 0) { throw 'Replay produced no files' }
    if (-not (Wait-Drain $ingestedBeforeReplay $newReplayFiles)) { throw 'Replay files did not drain before timeout' }
    Get-Value $FINGERPRINT | Save-Text "$out\after_replay.txt" | Out-Null
    $replayReconcile = .\kk.ps1 reconcile --json "/opt/kloudkart/checkpoints/_logs/reconcile_${SourceDir}_replay.json"
    $replayExitCode = $LASTEXITCODE
    $replayReconcile | Save-Text "$out\reconcile_after_replay.txt" | Out-Null
    if ($replayExitCode -ne 0 -or ($replayReconcile -join "`n") -notmatch 'RESULT:\s+PASS') {
        throw "Replay reconciliation failed (exit $replayExitCode)"
    }
    $before = Get-Content "$out\before_replay.txt"; $after = Get-Content "$out\after_replay.txt"
    if ("$before" -eq "$after") { Say "re-upload changed nothing: $after" }
    else { Say "re-upload CHANGED the numbers: before $before after $after"; exit 1 }

    Say 'latency'
    .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='-infinity'" -v "to='infinity'" | Save-Text "$out\latency.txt"
    if ($LASTEXITCODE -ne 0) { throw "Latency query failed (exit $LASTEXITCODE)" }
    .\kk.ps1 status | Save-Text "$out\status.txt"
    if ($LASTEXITCODE -ne 0) { throw "Status query failed (exit $LASTEXITCODE)" }
    Say 'done; job and alerts keep running (.\kk.ps1 stop, alert-stop, cart-alert-stop)'
}
finally {
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
