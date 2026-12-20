# Helpers shared by run_step.ps1 and run_baseline.ps1. Dot-source it:  . "$PSScriptRoot\common.ps1"
# Container paths are defined here once; kk.ps1 uses the same locations.

$ContainerRoot = '/opt/kloudkart'
$LandingRoot = "$ContainerRoot/landing"
$LogsDir = "$ContainerRoot/checkpoints/_logs"

# Pipeline helper: echoes each line and also writes all lines to $path as UTF-8 without a BOM
# (Windows PowerShell's own redirection writes UTF-16).
function Save-Text($path) {
    begin { $lines = New-Object System.Collections.Generic.List[string] }
    process { $lines.Add("$_"); $_ }
    end { [System.IO.File]::WriteAllLines((Join-Path (Get-Location) $path), $lines, (New-Object System.Text.UTF8Encoding $false)) }
}

function Now-Utc { (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }

# Throws when the last native command failed.
function Assert-Ok($what) {
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

# Number of events_* files in a landing folder (default: the folder named by SOURCE_DIR).
function Get-OnDisk($folder = $env:SOURCE_DIR) {
    $n = "$(docker compose exec -T spark sh -c "ls '$LandingRoot/$folder' 2>/dev/null | grep -c '^events_' || true")".Trim()
    return [int]$n
}

# Number of files recorded as loaded in a database table (default: live.ingested_files).
function Get-Committed($table = 'live.ingested_files') {
    $n = "$(.\kk.ps1 sql -At -c "SELECT COUNT(*) FROM $table")".Trim()
    Assert-Ok "counting rows in $table"
    return [int]$n
}

# Polls $Condition every $PollSec seconds until it returns true; false on timeout.
function Wait-Until([scriptblock]$Condition, [int]$TimeoutSec, [int]$PollSec = 1) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        if (& $Condition) { return $true }
        Start-Sleep -Seconds $PollSec
    }
    return $false
}

# Sets the three launcher settings for a test run and returns the caller's values for Restore-Settings.
function Use-Settings($db, $folder, $checkpoint) {
    $saved = @{ SOURCE_DIR = $env:SOURCE_DIR; CHECKPOINT = $env:CHECKPOINT; DB_NAME = $env:DB_NAME }
    $env:DB_NAME = $db; $env:SOURCE_DIR = $folder; $env:CHECKPOINT = $checkpoint
    return $saved
}

function Restore-Settings($saved) {
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
}
