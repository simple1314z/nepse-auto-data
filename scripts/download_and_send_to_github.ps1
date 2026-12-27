param(
    [string]$Date = "",
    [switch]$ForceFloorsheet,
    [switch]$SkipFundamentals,
    [switch]$SkipNews,
    [switch]$BackfillStockHistory
)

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

Write-Host "=== Step 1: Sync latest commits from GitHub ===" -ForegroundColor Cyan
& $git pull --rebase --autostash origin main
if ($LASTEXITCODE -ne 0) {
    throw "git pull failed before download. Check your 'simple1314z' GitHub login."
}

Write-Host "=== Step 2: Downloading latest NEPSE & extension data ===" -ForegroundColor Cyan
$pyArgs = @("$PSScriptRoot\download_nepse_data.py")
if ($Date) { $pyArgs += @("--date", $Date) }
if ($ForceFloorsheet) { $pyArgs += "--force-floorsheet" }
if ($SkipFundamentals) { $pyArgs += "--skip-fundamentals" }
if ($SkipNews) { $pyArgs += "--skip-news" }
if ($BackfillStockHistory) { $pyArgs += "--backfill-stock-history" }

& python @pyArgs
if ($LASTEXITCODE -ne 0) {
    throw "download_nepse_data.py exited with code $LASTEXITCODE"
}

Write-Host "=== Step 3: Sending updated data to GitHub ===" -ForegroundColor Cyan
& $git add floorsheet/ meta/ ohlc_unadjusted_stock/ market_snapshot/ ohlc_index/ history/ fundamentals/ news/ extension_data/
& $git diff --cached --quiet
if ($LASTEXITCODE -eq 0) {
    Write-Host "No new NEPSE data to upload (holiday or already up to date)." -ForegroundColor Yellow
    exit 0
}

$stamp = (Get-Date).ToString("yyyy-MM-dd HH:mm")
& $git commit -m "data: local download & upload NEPSE datasets ($stamp NPT)"
if ($LASTEXITCODE -ne 0) { throw "git commit failed." }

& $git push origin main
if ($LASTEXITCODE -ne 0) {
    throw "git push failed. Ensure Git Credential Manager is signed in as 'simple1314z'."
}

Write-Host "Successfully downloaded and uploaded NEPSE data to GitHub!" -ForegroundColor Green
