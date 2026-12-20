# =====================================================================
# kk.ps1  -  one entry point for every operator command
# =====================================================================
# WHAT IT IS FOR
#   A single PowerShell script that hides long "docker compose ..." commands
#   behind short names such as  up, start, status, feed.
# WHEN IT RUNS, AND BY WHAT
#   You run it by hand from the repo root. run_all.ps1 and
#   loadtest\run_step.ps1 also call it.  Type  .\kk.ps1  with no command
#   to print the list of commands.
# WHAT IT PRODUCES
#   It starts, stops or inspects the containers and jobs and prints the
#   result in the terminal. Its exit code is the exit code of the last
#   command it ran (0 means success).
#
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
#
# TERMS USED BELOW
#   Docker container  a small isolated computer-in-a-box. Here: "db"
#                     (PostgreSQL) and "spark" (the streaming job).
#   Landing folder    where the feed's CSV files arrive.
#   Checkpoint        Spark's notebook of which files it has already read, so
#                     a restart carries on where it stopped.
#   Environment variable  a named setting, read here with $env:NAME.
# =====================================================================

# Continue = if one command fails, show the error and keep going (the
# script checks exit codes itself where it matters).
$ErrorActionPreference = 'Continue'
# Always work from the folder this script is in, so relative paths such as
# sql\ and .env work wherever you started from.
Set-Location $PSScriptRoot
# Windows PowerShell pipes text to programs as ASCII by default; SQL files are UTF-8.
# This line makes piped text go out as UTF-8 (the "$false" means no BOM marker).
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

# Get-Setting: read an environment variable. If it is unset or empty, give
# back the default instead. [Environment]::GetEnvironmentVariable is the
# .NET way to read one.
function Get-Setting($name, $default) {
    $v = [Environment]::GetEnvironmentVariable($name)
    if ([string]::IsNullOrEmpty($v)) { return $default } else { return $v }
}
# Get-DotEnv: read one NAME=value line from the .env file.
function Get-DotEnv($name, $default) {
    # Reads one non-secret value from .env (user and database names only).
    # Find the first line starting with "NAME=", cut off the "NAME=" part,
    # trim spaces, and return what is left (or the default if empty/missing).
    if (Test-Path .env) {
        $line = Get-Content .env | Where-Object { $_ -match "^$name=" } | Select-Object -First 1
        if ($line) { $v = $line.Substring($name.Length + 1).Trim(); if ($v) { return $v } }
    }
    return $default
}

# Settings. Each uses an environment variable if set, otherwise a default.
# Folder inside the landing folder that holds this run's files.
$SOURCE_DIR = Get-Setting 'SOURCE_DIR' 'live'
# Name of the Spark checkpoint folder (one checkpoint = one job's memory).
$CHECKPOINT = Get-Setting 'CHECKPOINT' 'live_events'
# How often Spark looks for new files, in seconds.
$TRIGGER_SECONDS = Get-Setting 'TRIGGER_SECONDS' '5'
# Which generator cohort (seed) to use for the fake feed.
$COHORT = Get-Setting 'COHORT' 'cohort_1'
# Database user and name (from .env, else the defaults).
$PG_USER = Get-DotEnv 'POSTGRES_USER' 'kloudkart'
$DB_NAME = Get-Setting 'DB_NAME' (Get-DotEnv 'POSTGRES_DB' 'kloudkart')
# Paths INSIDE the spark container (not on Windows): landing files,
# checkpoints, job logs and the archive of old files.
$LANDING = '/opt/kloudkart/landing'
$CKPT = '/opt/kloudkart/checkpoints'
$LOGS = "$CKPT/_logs"
$ARCHIVE = "$LANDING/_archive"
# Extra docker arguments: "-e PGDATABASE=<name>" sets an environment variable
# inside the container so the Python jobs connect to the right database.
$SPARK_ENV = @('-e', "PGDATABASE=$DB_NAME")

# Invoke-Spark: run a command inside the running "spark" container.
# "docker compose exec" = run in an existing container; -T = no terminal
# (needed when output is piped). @SPARK_ENV "splats" the array above: its
# items are passed as separate arguments. @args does the same for whatever
# the caller typed after the function name.
function Invoke-Spark { docker compose exec -T @SPARK_ENV spark @args }
# Invoke-Psql: run psql (the PostgreSQL command-line client) inside the "db"
# container. -v ON_ERROR_STOP=1 stops at the first SQL error instead of
# carrying on; -U is the user; -d is the database.
function Invoke-Psql { docker compose exec -T db psql -v ON_ERROR_STOP=1 -U $PG_USER -d $DB_NAME @args }
# Invoke-PsqlFile: run a whole .sql file. The file is read on Windows and
# piped (|) into psql's standard input; "-f -" tells psql to read the script
# from that input. Any extra arguments (such as -q or -v ...) are passed on.
function Invoke-PsqlFile($path) {
    if (-not (Test-Path $path)) { Write-Host "no such file: $path"; exit 1 }
    $rest = $args
    Get-Content -Raw $path | docker compose exec -T db psql -v ON_ERROR_STOP=1 -U $PG_USER -d $DB_NAME @rest -f -
}
# Test-Job: is the streaming job running? pgrep -f searches running processes
# for a command line matching the pattern (this checkpoint name). "2>$null"
# hides error text and "| Out-Null" hides output. $LASTEXITCODE is the exit
# code of the last program: 0 means pgrep found a match, so the job is up.
function Test-Job {
    Invoke-Spark pgrep -f ('stream_events.py.*--checkpoint {0}( |$)' -f $CHECKPOINT) 2>$null | Out-Null
    return ($LASTEXITCODE -eq 0)
}
# Test-Proc: the same check for any other process, by name pattern
# (used for the two alert programs).
function Test-Proc($pattern) {
    Invoke-Spark pgrep -f $pattern 2>$null | Out-Null
    return ($LASTEXITCODE -eq 0)
}
# The generator runs in its own short-lived container from the Spark image, so
# it shares the landing volume but not the streaming job's 2 CPUs.
# "docker compose run --rm" starts a NEW container and deletes it afterwards;
# --no-deps does not start the other services first. Python runs the
# generator (-u = unbuffered, so output appears straight away).
function Invoke-Generator { docker compose run --rm --no-deps -T spark python3 -u /opt/kloudkart/event_generator.py @args }
# Start-InSpark: run a shell command in the spark container in the
# BACKGROUND. "exec -d" = detached, so the script does not wait for it.
# "bash -c" runs the given text as a shell command line.
function Start-InSpark($command) { docker compose exec -d @SPARK_ENV spark bash -c $command }

# The help text shown by a bare  .\kk.ps1. [ordered] keeps the entries in
# the order written. Format: 'command' = 'what it does'. (A doubled single
# quote '' inside a text means one literal quote.)
$HELP = [ordered]@{
    'up'                 = 'start PostgreSQL, Spark and Mailpit'
    'db-init'            = 'create or update every table and view (creates DB_NAME first if needed)'
    'start'              = 'start the streaming job in the background'
    'stop'               = 'stop the job between batches (waits up to 60 s, then kills)'
    'naive-start'        = 'comparison only: start the naive baseline job (jobs/baseline_naive.py)'
    'naive-stop'         = 'stop the naive baseline job'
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

# Read the command line. $args holds everything typed after .\kk.ps1.
# $cmd = the first word (or 'help' if none); $rest = all the other words,
# which are handed on to the command (for example "--minutes 5").
# @( if ... ) makes sure $rest is always a list, even when it is empty.
$cmd = if ($args.Count -gt 0) { $args[0] } else { 'help' }
$rest = @(if ($args.Count -gt 1) { $args[1..($args.Count - 1)] })

# switch runs the block whose name matches $cmd. Each block below is one
# command.
switch ($cmd) {
    # up: build the images if needed and start PostgreSQL, Spark and the mail
    # catcher (Mailpit) in the background (-d). --profile alerts also starts
    # the services that belong to the "alerts" profile (Mailpit).
    'up' { docker compose --profile alerts up -d --build }
    # db-init: make sure the database exists, then apply every sql\0*.sql file.
    'db-init' {
        # Ask PostgreSQL if the database exists. -t -A -c = plain output of
        # one command. It prints 1 if found.
        $exists = docker compose exec -T db psql -U $PG_USER -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = '$DB_NAME'"
        # If it did not print 1, create the database.
        if ("$exists".Trim() -ne '1') { docker compose exec -T db createdb -U $PG_USER $DB_NAME }
        # Apply 01_schema.sql, 02_views.sql, 03_roles.sql in name order
        # (0*.sql matches only files starting with 0). -q = quiet.
        foreach ($f in Get-ChildItem sql -Filter '0*.sql' | Sort-Object Name) {
            Write-Host "applying sql\$($f.Name)"
            Invoke-PsqlFile $f.FullName -q
        }
    }
    # start: launch the Spark streaming job in the background.
    'start' {
        # Do nothing if this checkpoint's job is already running.
        if (Test-Job) { Write-Host "already running (checkpoint $CHECKPOINT)"; exit 0 }
        # Make the landing folder and log folder (mkdir -p = also fine if present).
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR" $LOGS
        # Build the spark-submit command as text and run it in the background:
        # local[2] = use 2 CPU cores; the job reads --source-dir, remembers its
        # place in --checkpoint, and checks for files every --trigger-seconds.
        # Extra words typed by the user ($rest) are added at the end. ">>" adds
        # the output to the log file and "2>&1" sends error text there too.
        Start-InSpark ("spark-submit --master 'local[2]' --conf spark.ui.showConsoleProgress=false " +
            "/opt/kloudkart/jobs/stream_events.py --source-dir '$SOURCE_DIR' --checkpoint '$CHECKPOINT' " +
            "--trigger-seconds '$TRIGGER_SECONDS' $($rest -join ' ') >> '$LOGS/$CHECKPOINT.log' 2>&1")
        Write-Host 'started; .\kk.ps1 log to follow it'
    }
    # naive-start / naive-stop: the baseline comparison job (loadtest\run_baseline.ps1).
    # It reads the same folder and checkpoint settings as the real job and logs to baseline_naive.log.
    'naive-start' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR" $LOGS
        Start-InSpark ("spark-submit --master 'local[2]' --conf spark.ui.showConsoleProgress=false " +
            "/opt/kloudkart/jobs/baseline_naive.py '$LANDING/$SOURCE_DIR' '$CKPT/$CHECKPOINT' > '$LOGS/baseline_naive.log' 2>&1")
        Write-Host 'naive job started'
    }
    'naive-stop' { Invoke-Spark pkill -f 'baseline_naive.py'; Write-Host 'naive job stopped' }
    # stop: ask the job to stop politely, between batches (no half-written data).
    'stop' {
        if (-not (Test-Job)) { Write-Host 'not running'; exit 0 }
        # Creating a file called STOP in the checkpoint folder is the signal
        # the job looks for.
        Invoke-Spark touch "$CKPT/$CHECKPOINT/STOP"
        # Check once a second, for up to 60 seconds, whether it has gone.
        for ($i = 0; $i -lt 60; $i++) {
            if (-not (Test-Job)) { Write-Host 'stopped cleanly'; exit 0 }
            Start-Sleep -Seconds 1
        }
        # Still running after 60 s: force it to end with pkill.
        Write-Host 'did not stop in 60 s; killing'
        Invoke-Spark pkill -f ('stream_events.py.*--checkpoint {0}' -f $CHECKPOINT)
    }
    # kill: stop the job at once (pkill -9 = cannot be ignored). Used to
    # practise a crash (Drill 1). It kills both the Python script and the
    # Spark launcher process.
    'kill' {
        Invoke-Spark pkill -9 -f ('stream_events.py.*--checkpoint {0}' -f $CHECKPOINT)
        Invoke-Spark pkill -9 -f ('org.apache.spark.deploy.SparkSubmit.*--checkpoint {0}' -f $CHECKPOINT)
        Write-Host 'killed'
    }
    # status: show whether the job and both alerts run, then the database health.
    'status' {
        if (Test-Job) { Write-Host "job: RUNNING (checkpoint $CHECKPOINT)" } else { Write-Host "job: NOT RUNNING (checkpoint $CHECKPOINT)" }
        if (Test-Proc 'freshness_alert.py') { Write-Host 'freshness alert: RUNNING' } else { Write-Host 'freshness alert: NOT RUNNING' }
        if (Test-Proc 'cart_stall_alert.py') { Write-Host 'cart-stall alert: RUNNING' } else { Write-Host 'cart-stall alert: NOT RUNNING' }
        # Two SQL queries in one psql call (a "-c" for each; the backtick at
        # the end of the line means "the command continues on the next line").
        # 1) the one-row health view; 2) the 5 newest batches.
        # "DESC NULLS FIRST" lists unfinished batches (no commit time yet) first.
        Invoke-Psql -c 'SELECT * FROM live.pipeline_health' `
            -c 'SELECT batch_id, loader, committed_at, files, data_rows, inserted, duplicates, conflicts, quarantined FROM live.batches ORDER BY committed_at DESC NULLS FIRST LIMIT 5'
    }
    # log: follow the job's log live. tail -n 40 shows the last 40 lines;
    # -f keeps waiting for new lines. Ctrl+C leaves; the job keeps running.
    'log' { Invoke-Spark tail -n 40 -f "$LOGS/$CHECKPOINT.log" }
    # cat-log: print a whole log file. Optional first argument = file name,
    # otherwise the job's own log.
    'cat-log' {
        $name = if ($rest.Count -gt 0) { $rest[0] } else { "$CHECKPOINT.log" }
        Invoke-Spark cat "$LOGS/$name"
    }
    # ls: list the newest landed files. Optional argument = how many (default 10).
    'ls' {
        $n = if ($rest.Count -gt 0) { $rest[0] } else { 10 }
        # "ls -lt" lists newest first, "head" keeps the first $n lines. The
        # last part prints the total number of files whose name starts with
        # events_. The backtick before $( stops PowerShell expanding it, so the
        # shell INSIDE the container runs it.
        Invoke-Spark sh -c "ls -lt '$LANDING/$SOURCE_DIR' | head -$n; echo; echo files: `$(ls '$LANDING/$SOURCE_DIR' | grep -c '^events_')"
    }
    # feed: generate a fake feed of CSV files into the landing folder.
    # Extra words ($rest) go to the generator, e.g. --minutes 5.
    'feed' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR"
        Invoke-Generator --cohort $COHORT --out "$LANDING/$SOURCE_DIR" @rest
    }
    # replay: copy the second half of the files already landed under new
    # names, to mimic last month's re-upload incident. Proves duplicates are
    # ignored.
    'replay' { Invoke-Generator --replay "$LANDING/$SOURCE_DIR" --out "$LANDING/$SOURCE_DIR" }
    # reconcile: run jobs/reconcile.py, which compares the files on disk
    # (landing folder plus archive) with the database and reports PASS/FAIL.
    'reconcile' {
        Invoke-Spark python3 -u /opt/kloudkart/jobs/reconcile.py --landing "$LANDING/$SOURCE_DIR" --archive "$ARCHIVE/$SOURCE_DIR" @rest
    }
    # archive: move files already loaded and older than 26 hours out of the
    # landing folder (by jobs/archive_landing.py), so listing stays fast.
    'archive' { Invoke-Spark python3 -u /opt/kloudkart/jobs/archive_landing.py --source-dir $SOURCE_DIR @rest }
    # retire-checkpoint: rename the checkpoint folder (never delete it). The
    # next start has no memory, so it re-reads every file; duplicates are
    # ignored by the database.
    'retire-checkpoint' {
        if (Test-Job) { Write-Host 'stop the job first'; exit 1 }
        # A time stamp in UTC such as 20261220T101500 makes the new name unique.
        $stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmss')
        Invoke-Spark mv "$CKPT/$CHECKPOINT" "$CKPT/$CHECKPOINT.retired-$stamp"
        Write-Host "checkpoint moved to $CHECKPOINT.retired-$stamp"
    }
    # rebuild-scoreboard: run sql\10_rebuild_scoreboard.sql, which recalculates
    # the scoreboard from the stored events. $LASTEXITCODE is the exit code of
    # that last program; 0 means it worked, so the success message is shown.
    'rebuild-scoreboard' {
        Invoke-PsqlFile 'sql\10_rebuild_scoreboard.sql' -q
        if ($LASTEXITCODE -eq 0) { Write-Host 'scoreboard rebuilt from live.events' }
    }
    # poll-start: start the plain-Python loader in the background. It does the
    # same job as Spark, for the comparison in ADR-004.
    'poll-start' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR" $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/poll_loader.py --source-dir '$SOURCE_DIR' --name '$CHECKPOINT' $($rest -join ' ') >> '$LOGS/poll_$CHECKPOINT.log' 2>&1"
        Write-Host 'poll loader started'
    }
    # poll-stop: stop that loader (pkill matches its name and --name value).
    'poll-stop' { Invoke-Spark pkill -f ('poll_loader.py.*--name {0}( |$)' -f $CHECKPOINT) }
    # alert: run the freshness alert in this window (stops with Ctrl+C).
    'alert' { Invoke-Spark python3 -u /opt/kloudkart/jobs/freshness_alert.py --source-dir $SOURCE_DIR @rest }
    # alert-start: the same alert in the background, writing to its own log.
    'alert-start' {
        Invoke-Spark mkdir -p $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/freshness_alert.py --source-dir '$SOURCE_DIR' $($rest -join ' ') >> '$LOGS/freshness_alert.log' 2>&1"
        Write-Host 'freshness alert started; .\kk.ps1 cat-log freshness_alert.log'
    }
    # alert-stop: stop the background freshness alert.
    'alert-stop' { Invoke-Spark pkill -f freshness_alert.py }
    # cart-alert-start: start the cart-stall alert (warns the sales team when
    # a category's cart adds do not turn into purchases) in the background.
    'cart-alert-start' {
        Invoke-Spark mkdir -p $LOGS
        Start-InSpark "python3 -u /opt/kloudkart/jobs/cart_stall_alert.py $($rest -join ' ') >> '$LOGS/cart_stall_alert.log' 2>&1"
        Write-Host 'cart-stall alert started; .\kk.ps1 cat-log cart_stall_alert.log'
    }
    # cart-alert-stop: stop that alert.
    'cart-alert-stop' { Invoke-Spark pkill -f cart_stall_alert.py }
    # stall-demo: demo only. Runs a relay that feeds the landing folder like
    # the live feed but leaves out one category's purchases for a while, so the
    # cart-stall alert can be seen firing. It runs in its own short-lived
    # container (docker compose run --rm). The backtick continues the line.
    'stall-demo' {
        Invoke-Spark mkdir -p "$LANDING/$SOURCE_DIR"
        docker compose run --rm --no-deps -T spark python3 -u /opt/kloudkart/jobs/stall_relay.py --cohort $COHORT `
            --staging "$LANDING/_staging/$SOURCE_DIR" --out "$LANDING/$SOURCE_DIR" @rest
    }
    # sql: with no extra words, open an interactive psql session (no -T, so
    # you can type). With words, run them through psql, for example
    # .\kk.ps1 sql -c "SELECT 1".
    'sql' {
        if ($rest.Count -eq 0) { docker compose exec db psql -U $PG_USER -d $DB_NAME } else { Invoke-Psql @rest }
    }
    # sql-file: run a .sql file. First word = the file; any further words
    # (e.g. -v "from=...") are options passed to psql.
    'sql-file' {
        if ($rest.Count -eq 0) { Write-Host 'usage: .\kk.ps1 sql-file <file.sql> [psql options]'; exit 1 }
        $more = @(if ($rest.Count -gt 1) { $rest[1..($rest.Count - 1)] })
        Invoke-PsqlFile $rest[0] @more
    }
    # reset-data: DESTRUCTIVE. Empties every live table, then deletes the
    # landing files, the archive and the checkpoint for this SOURCE_DIR and
    # CHECKPOINT. Only for test runs. Refuses while the job is running.
    'reset-data' {
        if (Test-Job) { Write-Host 'stop the job first'; exit 1 }
        Invoke-Psql -c 'TRUNCATE live.events, live.quarantine, live.event_conflicts, live.batches, live.ingested_files, live.scoreboard_minute, live.alert_state, live.alert_log'
        Invoke-Spark rm -rf "$LANDING/$SOURCE_DIR" "$ARCHIVE/$SOURCE_DIR" "$CKPT/$CHECKPOINT"
        Write-Host "reset $SOURCE_DIR and $CHECKPOINT"
    }
    # Any other word (including no word): print the usage line and the command list.
    # {0,-20} pads each command name to 20 characters so the descriptions line up.
    default {
        Write-Host "usage: .\kk.ps1 <command>   (SOURCE_DIR=$SOURCE_DIR CHECKPOINT=$CHECKPOINT DB_NAME=$DB_NAME COHORT=$COHORT)"
        foreach ($k in $HELP.Keys) { Write-Host ('  {0,-20} {1}' -f $k, $HELP[$k]) }
    }
}
# Pass the last program's exit code back to whoever called this script
# (so run_all.ps1 can check $LASTEXITCODE).
exit $LASTEXITCODE
