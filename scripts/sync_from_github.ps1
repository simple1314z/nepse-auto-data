$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

function Find-GitExe {
    $cmd = Get-Command git -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    $ghd = Get-ChildItem "$env:LOCALAPPDATA\GitHubDesktop\app-*\resources\app\git\cmd\git.exe" -ErrorAction SilentlyContinue |
        Sort-Object FullName -Descending |
        Select-Object -First 1
    if ($ghd) { return $ghd.FullName }
    throw "Git executable not found. Install Git or GitHub Desktop."
}

$git = Find-GitExe
Write-Host "=== Pulling latest NEPSE data from GitHub (origin/main) ===" -ForegroundColor Cyan

# Avoid pushing over local generated timestamps if any exist
$dirty = & $git status --porcelain
if ($dirty) {
    Write-Host "Local uncommitted changes detected; stashing temporarily before pull..." -ForegroundColor Yellow
    & $git stash push -u -m "auto-stash-before-pull" | Out-Null
    $stashed = $true
} else {
    $stashed = $false
}

try {
    & $git pull --ff-only origin main
    if ($LASTEXITCODE -ne 0) {
        throw "git pull failed. Make sure your Windows Git credentials are signed in to GitHub account 'simple1314z' (this repository is private)."
    }
} finally {
    if ($stashed) {
        & $git stash pop | Out-Null
    }
}

$backupFile = Join-Path $repoRoot "extension_data\nepse_extension_backup_latest_5d.json"
$latestFs = Get-ChildItem (Join-Path $repoRoot "floorsheet\floorsheet_*.csv") -ErrorAction SilentlyContinue |
    Sort-Object Name |
    Select-Object -Last 1

Write-Host ""
Write-Host "Sync complete!" -ForegroundColor Green
if ($latestFs) {
    Write-Host "Latest floorsheet CSV : $($latestFs.Name)"
}
if (Test-Path $backupFile) {
    Write-Host "Extension Restore JSON: $backupFile"
    Write-Host "-> In nepse-extension Floorsheet Tracker, click 'Restore Backup' and select that JSON file."
}
