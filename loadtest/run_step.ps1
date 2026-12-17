# One load-test step from a clean state, in its own database (kloudkart_load).
#
#   .\loadtest\run_step.ps1 <label> <spark|poll> <minutes> [generator args...]
#   .\loadtest\run_step.ps1 spark_r500 spark 3 --rate 500
#
# Each step starts empty: the generator is seeded by the cohort alone, so a
# second run re-sends the same event ids and would be (correctly) rejected as
# duplicates, which would make the step measure nothing (data_findings.md F-15).
# Needs Python on the PC for the summary (loadtest\summarise.py).
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path $PSScriptRoot -Parent)
$label = $args[0]; $loader = $args[1]; $minutes = $args[2]
$genArgs = @(if ($args.Count -gt 3) { $args[3..($args.Count - 1)] })
$saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }
$env:DB_NAME = 'kloudkart_load'; $env:SOURCE_DIR = 'loadtest'; $env:CHECKPOINT = 'loadtest'
$out = "results\loadtest\$label"
New-Item -ItemType Directory -Force results\loadtest | Out-Null
function Get-OnDisk { [int]("$(docker compose exec -T spark sh -c "ls /opt/kloudkart/landing/loadtest 2>/dev/null | grep -c '^events_' || true")".Trim()) }
function Get-Committed { [int]("$(.\kk.ps1 sql -At -c 'SELECT COUNT(*) FROM live.ingested_files')".Trim()) }
# Windows PowerShell writes > and Tee-Object as UTF-16; result files are kept as plain UTF-8.
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}
function Now-Utc { (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }

try {
    .\kk.ps1 stop *> $null
    .\kk.ps1 poll-stop *> $null
    .\kk.ps1 db-init *> $null
    .\kk.ps1 reset-data *> $null
    docker compose exec -T spark rm -f /opt/kloudkart/checkpoints/_logs/loadtest.log /opt/kloudkart/checkpoints/_logs/poll_loadtest.log

    if ($loader -eq 'spark') { .\kk.ps1 start | Out-Null; $logname = 'loadtest.log'; $ready = 90 }
    else { .\kk.ps1 poll-start | Out-Null; $logname = 'poll_loadtest.log'; $ready = 30 }
    for ($i = 0; $i -lt $ready; $i++) { if ((.\kk.ps1 cat-log $logname 2>$null) -match 'started query_id') { break }; Start-Sleep 1 }

    # CPU and memory of the Spark container (the loader; the generator runs in
    # its own container) every ~5 s while the step runs.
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

    $started = Now-Utc
    .\kk.ps1 feed --minutes $minutes @genArgs *>&1 | Save-Text "$out.generator.log" | Out-Null
    $feedEnded = Now-Utc

    # drain: wait until every landed file has been committed, at most 5 minutes
    $drained = 'no'
    for ($i = 0; $i -lt 150; $i++) {
        if ((Get-OnDisk) -eq (Get-Committed)) { $drained = 'yes'; break }
        Start-Sleep 2
    }
    Stop-Job $sampler; Remove-Job $sampler
    if ($loader -eq 'spark') { .\kk.ps1 stop | Out-Null } else { .\kk.ps1 poll-stop | Out-Null }

    .\kk.ps1 cat-log $logname | Save-Text "$out.loader.log" | Out-Null
    .\kk.ps1 sql -c "COPY (SELECT file_name, landed_at, committed_at, landed_to_queryable_s, data_rows FROM live.file_freshness ORDER BY landed_at) TO STDOUT WITH CSV HEADER" |
        Save-Text "$out.files.csv" | Out-Null
    $line = python loadtest\summarise.py --label $label --loader $loader --minutes $minutes `
        "--args=$($genArgs -join ' ')" --started $started --feed-ended $feedEnded --drained $drained `
        --files-on-disk (Get-OnDisk) --prefix $out
    Write-Output $line
    Add-Content results\loadtest\steps.jsonl $line
}
finally {
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
