# run_step.ps1 - one load-test step: feed a loader at a chosen rate, wait for it to catch up,
# and record freshness and CPU. Called once per step by run_ladder.ps1; can also be run by hand:
#
#     .\loadtest\run_step.ps1 <label> <spark|poll> <minutes> [generator args...]
#     .\loadtest\run_step.ps1 spark_r500 spark 3 --rate 500
#
# Each step starts from an empty database (kloudkart_load), because the generator is seeded by
# the cohort alone: a second run would re-send the same event ids and be rejected as duplicates
# (data_findings.md F-15). Needs Python on the PC for the summary (loadtest\summarise.py).
#
# Writes results\loadtest\<label>.{stats,generator.log,loader.log,files.csv} and appends one
# summary JSON line to steps.jsonl. Any failure throws, so run_ladder.ps1 stops.

$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
. "$PSScriptRoot\common.ps1"

$label = $args[0]; $loader = $args[1]; $minutes = $args[2]
if (-not $label -or $loader -notin 'spark', 'poll' -or -not $minutes) {
    throw 'usage: run_step.ps1 <label> <spark|poll> <minutes> [generator args...]'
}
$genArgs = @(if ($args.Count -gt 3) { $args[3..($args.Count - 1)] })

$folder = 'loadtest'
$resultsDir = 'results\loadtest'
$out = "$resultsDir\$label"
New-Item -ItemType Directory -Force $resultsDir | Out-Null
$saved = Use-Settings 'kloudkart_load' $folder $folder
$sampler = $null

try {
    # Clean slate: stop any loader, create the tables, empty them and remove old logs.
    .\kk.ps1 stop *> $null
    .\kk.ps1 poll-stop *> $null
    .\kk.ps1 db-init *> $null; Assert-Ok 'kk.ps1 db-init'
    .\kk.ps1 reset-data *> $null; Assert-Ok 'kk.ps1 reset-data'
    docker compose exec -T spark rm -f "$LogsDir/loadtest.log" "$LogsDir/poll_loadtest.log"

    if ($loader -eq 'spark') { .\kk.ps1 start | Out-Null; $logname = 'loadtest.log'; $readySec = 90 }
    else { .\kk.ps1 poll-start | Out-Null; $logname = 'poll_loadtest.log'; $readySec = 30 }
    Assert-Ok "starting the $loader loader"
    $ready = Wait-Until { (.\kk.ps1 cat-log $logname 2>$null) -match 'started query_id' } $readySec
    if (-not $ready) { throw "the $loader loader did not log 'started query_id' within $readySec s" }

    # Background sampler: CPU and memory of the Spark container (the generator runs in its own
    # container) every ~5 s. The job has its own scope, so the id and file are passed in.
    $sparkId = ("$(docker compose ps -q spark)").Trim()
    $statsFile = Join-Path (Get-Location) "$out.stats"
    $sampler = Start-Job -ScriptBlock {
        param($id, $file)
        while ($true) {
            $s = docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' $id
            [System.IO.File]::AppendAllText($file, "$((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) $s`n")
            Start-Sleep 4
        }
    } -ArgumentList $sparkId, $statsFile

    $started = Now-Utc
    .\kk.ps1 feed --minutes $minutes @genArgs *>&1 | Save-Text "$out.generator.log" | Out-Null
    Assert-Ok 'kk.ps1 feed'
    $feedEnded = Now-Utc

    # Drained = every landed file is committed; wait at most 5 minutes (150 checks, 2 s apart).
    $drained = if (Wait-Until { (Get-OnDisk) -eq (Get-Committed) } 300 2) { 'yes' } else { 'no' }

    if ($loader -eq 'spark') { .\kk.ps1 stop | Out-Null } else { .\kk.ps1 poll-stop | Out-Null }

    .\kk.ps1 cat-log $logname | Save-Text "$out.loader.log" | Out-Null
    .\kk.ps1 sql -c "COPY (SELECT file_name, landed_at, committed_at, landed_to_queryable_s, data_rows FROM live.file_freshness ORDER BY landed_at) TO STDOUT WITH CSV HEADER" |
        Save-Text "$out.files.csv" | Out-Null
    Assert-Ok 'exporting per-file timings'
    $line = python loadtest\summarise.py --label $label --loader $loader --minutes $minutes `
        "--args=$($genArgs -join ' ')" --started $started --feed-ended $feedEnded --drained $drained `
        --files-on-disk (Get-OnDisk) --prefix $out
    Assert-Ok 'summarise.py'
    Write-Output $line
    Add-Content "$resultsDir\steps.jsonl" $line
}
finally {
    if ($sampler) { Stop-Job $sampler -ErrorAction SilentlyContinue; Remove-Job $sampler -Force -ErrorAction SilentlyContinue }
    Restore-Settings $saved
}
