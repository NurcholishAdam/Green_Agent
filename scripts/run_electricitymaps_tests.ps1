param(
    [string]$Python = "python",
    [string]$TestModule = "test_electricitymaps_simulation"
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

$artifacts = Join-Path $repoRoot "artifacts"
New-Item -ItemType Directory -Force -Path $artifacts | Out-Null
$logPath = Join-Path $artifacts "electricitymaps_tests.log"

Write-Host "== Electricity Maps simulation tests ==" -ForegroundColor Cyan
Write-Host "Repo:   $repoRoot"
Write-Host "Python: $Python"
Write-Host "Log:    $logPath"
Write-Host ""

$cmdLine = "$Python -m unittest $TestModule -v > `"$logPath`" 2>&1"
cmd /c $cmdLine
$exitCode = $LASTEXITCODE

Get-Content $logPath

Write-Host ""
if ($exitCode -eq 0) {
    Write-Host "PASS: all simulation stages completed." -ForegroundColor Green
} else {
    Write-Host "FAIL: one or more stages failed. See $logPath" -ForegroundColor Red
}

exit $exitCode
