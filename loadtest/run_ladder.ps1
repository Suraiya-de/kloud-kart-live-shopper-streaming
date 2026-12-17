# The load-test ladder for latency_report.md and ADR-004. Each step is 3 minutes
# from an empty state (run_step.ps1). A loader's ladder stops after the first step
# that cannot drain its backlog within 5 minutes, or that does not hold 30 s:
# past that point every higher rate fails the same way and only costs time.
#
#   .\loadtest\run_ladder.ps1                 # both loaders
#   .\loadtest\run_ladder.ps1 -Loader spark
#   .\loadtest\run_ladder.ps1 -SkipDone       # resume: skip steps already in steps.jsonl
param([ValidateSet('both', 'spark', 'poll')][string]$Loader = 'both', [switch]$SkipDone)
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path $PSScriptRoot -Parent)
$Minutes = 3
$Rates = 100, 250, 500, 1000, 2000, 3000, 4000, 8000, 16000
$steps = 'results\loadtest\steps.jsonl'

function Get-DoneLine($label) {
    if (-not $SkipDone -or -not (Test-Path $steps)) { return $null }
    return Get-Content $steps | Where-Object { $_ -match ('"label": "{0}"' -f $label) } | Select-Object -Last 1
}

function Invoke-Ladder($name) {
    if (-not (Get-DoneLine "${name}_normal")) { .\loadtest\run_step.ps1 "${name}_normal" $name $Minutes }
    if (-not (Get-DoneLine "${name}_flash")) { .\loadtest\run_step.ps1 "${name}_flash" $name $Minutes --flash-sale }
    foreach ($rate in $Rates) {
        $line = Get-DoneLine "${name}_r$rate"
        if (-not $line) {
            $line = .\loadtest\run_step.ps1 "${name}_r$rate" $name $Minutes --rate $rate | Select-Object -Last 1
            Write-Host $line
        }
        if ($line -match '"drained": "no"') { Write-Host "stopping $name ladder: backlog not drained at $rate/s"; break }
        # Freshness broken is the brief's stopping point; higher rates only break it harder.
        if ($line -match '"freshness_30s_held": false') { Write-Host "stopping $name ladder: 30 s not held at $rate/s"; break }
    }
}

if ($Loader -ne 'poll') { Invoke-Ladder 'spark' }
if ($Loader -ne 'spark') { Invoke-Ladder 'poll' }
