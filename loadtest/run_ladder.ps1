# =====================================================================
# run_ladder.ps1  -  run the load test at rising speeds
# =====================================================================
# WHAT IT IS FOR
#   A "ladder" is a series of load-test steps, each faster than the last.
#   It finds the rate (events per second) at which a loader stops coping.
#   It is run for two loaders so they can be compared: the Spark job and
#   the plain-Python poll loader.
# WHEN IT RUNS, AND BY WHAT
#   You run it by hand. It calls loadtest\run_step.ps1 once per step.
#   It takes a long time (each step is 3 minutes plus set-up and draining).
# WHAT IT PRODUCES
#   One line of results per step is appended to results\loadtest\steps.jsonl
#   (JSON Lines: one JSON object per line). run_step.ps1 also writes the
#   per-step files. These figures feed latency_report.md and ADR-004.
#
# The load-test ladder for latency_report.md and ADR-004. Each step is 3 minutes
# from an empty state (run_step.ps1). A loader's ladder stops after the first step
# that cannot drain its backlog within 5 minutes, or that does not hold 30 s:
# past that point every higher rate fails the same way and only costs time.
#
#   .\loadtest\run_ladder.ps1                 # both loaders
#   .\loadtest\run_ladder.ps1 -Loader spark
#   .\loadtest\run_ladder.ps1 -SkipDone       # resume: skip steps already in steps.jsonl

# Options: -Loader picks which loader(s) to test. [ValidateSet(...)] rejects
# any value other than the three listed. [switch]$SkipDone is an on/off flag.
param([ValidateSet('both', 'spark', 'poll')][string]$Loader = 'both', [switch]$SkipDone)
# Continue = show errors but keep going to the next step.
$ErrorActionPreference = 'Continue'
# Go to the repo root: $PSScriptRoot is this script's folder (loadtest\) and
# Split-Path -Parent gives the folder above it.
Set-Location (Split-Path $PSScriptRoot -Parent)
# Length of every step, in minutes.
$Minutes = 3
# The ladder: events per second to try, in order, lowest first.
$Rates = 100, 250, 500, 1000, 2000, 3000, 4000, 8000, 16000
# The results file that run_step.ps1 adds to (one JSON line per step).
$steps = 'results\loadtest\steps.jsonl'

# Get-DoneLine: has this step already been run? Only matters with -SkipDone.
# It searches steps.jsonl for a line containing "label": "<label>" and
# returns the last such line, or nothing ($null) if there is none.
# -f fills {0} in the pattern with the label.
function Get-DoneLine($label) {
    if (-not $SkipDone -or -not (Test-Path $steps)) { return $null }
    return Get-Content $steps | Where-Object { $_ -match ('"label": "{0}"' -f $label) } | Select-Object -Last 1
}

# Invoke-Ladder: run all the steps for one loader ($name is 'spark' or 'poll').
function Invoke-Ladder($name) {
    # Two reference steps without --rate (the generator's own pace): a normal day, then
    # a flash sale (--flash-sale is a generator option for a burst of traffic).
    # Skipped if already done.
    if (-not (Get-DoneLine "${name}_normal")) { .\loadtest\run_step.ps1 "${name}_normal" $name $Minutes }
    if (-not (Get-DoneLine "${name}_flash")) { .\loadtest\run_step.ps1 "${name}_flash" $name $Minutes --flash-sale }
    # Then one step per rate. ${name} with braces stops PowerShell reading
    # "_r" as part of the variable name.
    foreach ($rate in $Rates) {
        $line = Get-DoneLine "${name}_r$rate"
        if (-not $line) {
            # run_step.ps1 prints its summary as the last line of output;
            # Select-Object -Last 1 keeps just that line, which we show.
            $line = .\loadtest\run_step.ps1 "${name}_r$rate" $name $Minutes --rate $rate | Select-Object -Last 1
            Write-Host $line
        }
        # Stop climbing if the loader could not catch up ("drained": "no").
        if ($line -match '"drained": "no"') { Write-Host "stopping $name ladder: backlog not drained at $rate/s"; break }
        # Freshness broken is the brief's stopping point; higher rates only break it harder.
        # Also stop if the 30-second freshness target was missed.
        if ($line -match '"freshness_30s_held": false') { Write-Host "stopping $name ladder: 30 s not held at $rate/s"; break }
    }
}

# Run the chosen ladder(s): Spark unless only 'poll' was asked for, and the
# poll loader unless only 'spark' was asked for.
if ($Loader -ne 'poll') { Invoke-Ladder 'spark' }
if ($Loader -ne 'spark') { Invoke-Ladder 'poll' }
