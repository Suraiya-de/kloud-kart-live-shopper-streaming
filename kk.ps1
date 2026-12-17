# Operator commands for the live pipeline (Windows PowerShell). Run from the repo root:
#   .\kk.ps1 <command> [arguments]
# Every command is described in runbook.md. Settings come from environment
# variables, for example:  $env:DB_NAME = 'kloudkart_demo'   (Remove-Item Env:DB_NAME to clear)
#   SOURCE_DIR  landing sub-folder        (default live)
#   CHECKPOINT  checkpoint name           (default live_events)
#   DB_NAME     database                  (default: POSTGRES_DB from .env)
#   COHORT      generator cohort          (default cohort_1)
#
# The landing folder and checkpoints live in Docker volumes (LANDING_DIR and
# CHECKPOINT_DIR in .env), so every file operation here runs inside Docker.
# Why: listing a day of files takes 35 s on a Windows shared folder and 0.15 s
# in a volume (results/latency/listing_bench.txt, latency_report.md).

$ErrorActionPreference = 'Continue'
Set-Location $PSScriptRoot
# Windows PowerShell pipes text to programs as ASCII by default; SQL files are UTF-8.
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

function Get-Setting($name, $default) {
    $v = [Environment]::GetEnvironmentVariable($name)
    if ([string]::IsNullOrEmpty($v)) { return $default } else { return $v }
}
function Get-DotEnv($name, $default) {
    # Reads one non-secret value from .env (user and database names only).
    if (Test-Path .env) {
        $line = Get-Content .env | Where-Object { $_ -match "^$name=" } | Select-Object -First 1
        if ($line) { $v = $line.Substring($name.Length + 1).Trim(); if ($v) { return $v } }
    }
    return $default
}

$SOURCE_DIR = Get-Setting 'SOURCE_DIR' 'live'
$CHECKPOINT = Get-Setting 'CHECKPOINT' 'live_events'
$TRIGGER_SECONDS = Get-Setting 'TRIGGER_SECONDS' '5'
$COHORT = Get-Setting 'COHORT' 'cohort_1'
$PG_USER = Get-DotEnv 'POSTGRES_USER' 'kloudkart'
$DB_NAME = Get-Setting 'DB_NAME' (Get-DotEnv 'POSTGRES_DB' 'kloudkart')
$LANDING = '/opt/kloudkart/landing'
$CKPT = '/opt/kloudkart/checkpoints'
$LOGS = "$CKPT/_logs"
$ARCHIVE = "$LANDING/_archive"
$SPARK_ENV = @('-e', "PGDATABASE=$DB_NAME")

function Invoke-Spark { docker compose exec -T @SPARK_ENV spark @args }
function Invoke-Psql { docker compose exec -T db psql -v ON_ERROR_STOP=1 -U $PG_USER -d $DB_NAME @args }
function Invoke-PsqlFile($path) {
    if (-not (Test-Path $path)) { Write-Host "no such file: $path"; exit 1 }
    $rest = $args
    Get-Content -Raw $path | docker compose exec -T db psql -v ON_ERROR_STOP=1 -U $PG_USER -d $DB_NAME @rest -f -
}
function Test-Job {
    Invoke-Spark pgrep -f ('stream_events.py.*--checkpoint {0}( |$)' -f $CHECKPOINT) 2>$null | Out-Null
    return ($LASTEXITCODE -eq 0)
}
function Test-Proc($pattern) {
    Invoke-Spark pgrep -f $pattern 2>$null | Out-Null
    return ($LASTEXITCODE -eq 0)
}
# The generator runs in its own short-lived container from the Spark image, so
# it shares the landing volume but not the streaming job's 2 CPUs.
function Invoke-Generator { docker compose run --rm --no-deps -T spark python3 -u /opt/kloudkart/event_generator.py @args }
function Start-InSpark($command) { docker compose exec -d @SPARK_ENV spark bash -c $command }

$HELP = [ordered]@{
    'up'                 = 'start PostgreSQL, Spark and Mailpit'
    'db-init'            = 'create or update every table and view (creates DB_NAME first if needed)'
    'start'              = 'start the streaming job in the background'
    'stop'               = 'stop the job between batches (waits up to 60 s, then kills)'
    'kill'               = 'kill the job immediately (what Drill 1 does)'
    'status'             = 'is it running, when did it last commit, how fresh is it'
    'log'                = 'follow the job log (Ctrl+C to leave; the job keeps running)'
    'cat-log'            = 'print a log file, e.g. .\kk.ps1 cat-log freshness_alert.log'
    'ls'                 = 'list the newest files in the landing folder'
    'feed'               = 'run the generator into the landing folder, e.g. .\kk.ps1 feed --minutes 5'
    'replay'             = 're-upload the second half of what already landed (last month''s incident)'
    'reconcile'          = 'prove raw events and scoreboard against the files (9 checks)'
    'archive'            = 'move loaded files older than 26 h out of the landing folder'
    'retire-checkpoint'  = 'move the checkpoint aside (never delete it); the next start re-reads every file safely'
    'rebuild-scoreboard' = 'recompute the scoreboard exactly from stored events (safe while running)'
    'poll-start'         = 'start the plain-Python loader (ADR-004) instead of Spark'
    'poll-stop'          = 'stop the plain-Python loader'
    'alert'              = 'run the freshness alert in this window'
    'alert-start'        = 'run the freshness alert in the background'
    'alert-stop'         = 'stop the freshness alert'
    'cart-alert-start'   = 'run the cart-stall alert (sales team) in the background'
    'cart-alert-stop'    = 'stop the cart-stall alert'
    'stall-demo'         = 'demo only: live feed with one category''s purchases removed for a while'
    'sql'                = 'open psql, or run a query: .\kk.ps1 sql -c "SELECT 1"'
    'sql-file'           = 'run a SQL file: .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from=''-infinity''" -v "to=''infinity''"'
    'reset-data'         = 'DESTRUCTIVE, test runs only: empty every live table, the landing folder and the checkpoint'
}

$cmd = if ($args.Count -gt 0) { $args[0] } else { 'help' }
$rest = @(if ($args.Count -gt 1) { $args[1..($args.Count - 1)] })

switch ($cmd) {
    'up' { docker compose --profile alerts up -d --build }
    'db-init' {
        $exists = docker compose exec -T db psql -U $PG_USER -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '$DB_NAME'"
        if ("$exists".Trim() -ne '1') { docker compose exec -T db createdb -U $PG_USER $DB_NAME }
        foreach ($f in Get-ChildItem sql -Filter '0*.sql' | Sort-Object Name) {
            Write-Host "applying sql\$($f.Name)"
            Invoke-PsqlFile $f.FullName -q
        }
    }
    'start' {
        if (Test-Job) { Write-Host "already running (checkpoint $CHECKPOINT)"; exit 0 }
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR" $LOGS
        Start-InSpark ("spark-submit --master 'local[2]' --conf spark.ui.showConsoleProgress=false " +
            "/opt/kloudkart/jobs/stream_events.py --source-dir '$SOURCE_DIR' --checkpoint '$CHECKPOINT' " +
            "--trigger-seconds '$TRIGGER_SECONDS' $($rest -join ' ') >> '$LOGS/$CHECKPOINT.log' 2>&1")
        Write-Host 'started; .\kk.ps1 log to follow it'
    }
    'stop' {
        if (-not (Test-Job)) { Write-Host 'not running'; exit 0 }
        Invoke-Spark touch "$CKPT/$CHECKPOINT/STOP"
        for ($i = 0; $i -lt 60; $i++) {
            if (-not (Test-Job)) { Write-Host 'stopped cleanly'; exit 0 }
            Start-Sleep -Seconds 1
        }
        Write-Host 'did not stop in 60 s; killing'
        Invoke-Spark pkill -f ('stream_events.py.*--checkpoint {0}' -f $CHECKPOINT)
    }
    'kill' {
        Invoke-Spark pkill -9 -f ('stream_events.py.*--checkpoint {0}' -f $CHECKPOINT)
        Invoke-Spark pkill -9 -f ('org.apache.spark.deploy.SparkSubmit.*--checkpoint {0}' -f $CHECKPOINT)
        Write-Host 'killed'
    }
    'status' {
        if (Test-Job) { Write-Host "job: RUNNING (checkpoint $CHECKPOINT)" } else { Write-Host "job: NOT RUNNING (checkpoint $CHECKPOINT)" }
        if (Test-Proc 'freshness_alert.py') { Write-Host 'freshness alert: RUNNING' } else { Write-Host 'freshness alert: NOT RUNNING' }
        if (Test-Proc 'cart_stall_alert.py') { Write-Host 'cart-stall alert: RUNNING' } else { Write-Host 'cart-stall alert: NOT RUNNING' }
        Invoke-Psql -c 'SELECT * FROM live.pipeline_health' `
            -c 'SELECT batch_id, loader, committed_at, files, data_rows, inserted, duplicates, conflicts, quarantined FROM live.batches ORDER BY committed_at DESC NULLS FIRST LIMIT 5'
    }
    'log' { Invoke-Spark tail -n 40 -f "$LOGS/$CHECKPOINT.log" }
    'cat-log' {
        $name = if ($rest.Count -gt 0) { $rest[0] } else { "$CHECKPOINT.log" }
        Invoke-Spark cat "$LOGS/$name"
    }
    'ls' {
        $n = if ($rest.Count -gt 0) { $rest[0] } else { 10 }
        Invoke-Spark sh -c "ls -lt '$LANDING/$SOURCE_DIR' | head -$n; echo; echo files: `$(ls '$LANDING/$SOURCE_DIR' | grep -c '^events_')"
    }
    'feed' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR"
        Invoke-Generator --cohort $COHORT --out "$LANDING/$SOURCE_DIR" @rest
    }
    'replay' { Invoke-Generator --replay "$LANDING/$SOURCE_DIR" --out "$LANDING/$SOURCE_DIR" }
    'reconcile' {
        Invoke-Spark python3 -u /opt/kloudkart/jobs/reconcile.py --landing "$LANDING/$SOURCE_DIR" --archive "$ARCHIVE/$SOURCE_DIR" @rest
    }
    'archive' { Invoke-Spark python3 -u /opt/kloudkart/jobs/archive_landing.py --source-dir $SOURCE_DIR @rest }
    'retire-checkpoint' {
        if (Test-Job) { Write-Host 'stop the job first'; exit 1 }
        $stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmss')
        Invoke-Spark mv "$CKPT/$CHECKPOINT" "$CKPT/$CHECKPOINT.retired-$stamp"
        Write-Host "checkpoint moved to $CHECKPOINT.retired-$stamp"
    }
    'rebuild-scoreboard' {
        Invoke-PsqlFile 'sql\10_rebuild_scoreboard.sql' -q
        if ($LASTEXITCODE -eq 0) { Write-Host 'scoreboard rebuilt from live.events' }
    }
    'poll-start' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR" $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/poll_loader.py --source-dir '$SOURCE_DIR' --name '$CHECKPOINT' $($rest -join ' ') >> '$LOGS/poll_$CHECKPOINT.log' 2>&1"
        Write-Host 'poll loader started'
    }
    'poll-stop' { Invoke-Spark pkill -f ('poll_loader.py.*--name {0}( |$)' -f $CHECKPOINT) }
    'alert' { Invoke-Spark python3 -u /opt/kloudkart/jobs/freshness_alert.py --source-dir $SOURCE_DIR @rest }
    'alert-start' {
        Invoke-Spark mkdir -p $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/freshness_alert.py --source-dir '$SOURCE_DIR' $($rest -join ' ') >> '$LOGS/freshness_alert.log' 2>&1"
        Write-Host 'freshness alert started; .\kk.ps1 cat-log freshness_alert.log'
    }
    'alert-stop' { Invoke-Spark pkill -f freshness_alert.py }
    'cart-alert-start' {
        Invoke-Spark mkdir -p $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/cart_stall_alert.py $($rest -join ' ') >> '$LOGS/cart_stall_alert.log' 2>&1"
        Write-Host 'cart-stall alert started; .\kk.ps1 cat-log cart_stall_alert.log'
    }
    'cart-alert-stop' { Invoke-Spark pkill -f cart_stall_alert.py }
    'stall-demo' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR"
        docker compose run --rm --no-deps -T spark python3 -u /opt/kloudkart/jobs/stall_relay.py --cohort $COHORT `
            --staging "$LANDING/_staging/$SOURCE_DIR" --out "$LANDING/$SOURCE_DIR" @rest
    }
    'sql' {
        if ($rest.Count -eq 0) { docker compose exec db psql -U $PG_USER -d $DB_NAME } else { Invoke-Psql @rest }
    }
    'sql-file' {
        if ($rest.Count -eq 0) { Write-Host 'usage: .\kk.ps1 sql-file <file.sql> [psql options]'; exit 1 }
        $more = @(if ($rest.Count -gt 1) { $rest[1..($rest.Count - 1)] })
        Invoke-PsqlFile $rest[0] @more
    }
    'reset-data' {
        if (Test-Job) { Write-Host 'stop the job first'; exit 1 }
        Invoke-Psql -c 'TRUNCATE live.events, live.quarantine, live.event_conflicts, live.batches, live.ingested_files, live.scoreboard_minute, live.alert_state, live.alert_log'
        Invoke-Spark rm -rf "$LANDING/$SOURCE_DIR" "$ARCHIVE/$SOURCE_DIR" "$CKPT/$CHECKPOINT"
        Write-Host "reset $SOURCE_DIR and $CHECKPOINT"
    }
    default {
        Write-Host "usage: .\kk.ps1 <command>   (SOURCE_DIR=$SOURCE_DIR CHECKPOINT=$CHECKPOINT DB_NAME=$DB_NAME COHORT=$COHORT)"
        foreach ($k in $HELP.Keys) { Write-Host ('  {0,-20} {1}' -f $k, $HELP[$k]) }
    }
}
exit $LASTEXITCODE
