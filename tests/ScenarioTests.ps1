Set-Location $PSScriptRoot

$PythonExe = if ($env:PYTHON_EXE) { $env:PYTHON_EXE } else { "python" }
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$scenarios = @(
    @{ Name = "clean_fr";        Grid = "56";  Helium = "normal";   Config = "config.json" },
    @{ Name = "dirty_de";        Grid = "518"; Helium = "normal";   Config = "config_de.json" },
    @{ Name = "helium_critical"; Grid = "56";  Helium = "critical"; Config = "config_helium.json" },
    @{ Name = "combined_stress"; Grid = "518"; Helium = "critical"; Config = "config_de.json" },
    @{ Name = "extreme_grid";    Grid = "700"; Helium = "normal";   Config = "config_de.json" },
    @{ Name = "very_clean";      Grid = "20";  Helium = "normal";   Config = "config.json" }
)

foreach ($s in $scenarios) {
    $env:GRID_INTENSITY_GCO2_PER_KWH = $s.Grid
    $env:PUE_FACTOR = "1.2"
    $env:HELIUM_SCARCITY_LEVEL = $s.Helium

    Write-Host "Running scenario: $($s.Name)"

    & $PythonExe run_capture.py --config $s.Config --policy green_policy.yaml --enhancements --output "$($s.Name).json"

    if ($LASTEXITCODE -ne 0) {
        throw "Scenario failed: $($s.Name)"
    }
}

$clean     = Get-Content (Join-Path $PSScriptRoot "clean_fr.json") -Raw | ConvertFrom-Json
$dirty     = Get-Content (Join-Path $PSScriptRoot "dirty_de.json") -Raw | ConvertFrom-Json
$helium    = Get-Content (Join-Path $PSScriptRoot "helium_critical.json") -Raw | ConvertFrom-Json
$combined  = Get-Content (Join-Path $PSScriptRoot "combined_stress.json") -Raw | ConvertFrom-Json
$extreme   = Get-Content (Join-Path $PSScriptRoot "extreme_grid.json") -Raw | ConvertFrom-Json
$veryClean = Get-Content (Join-Path $PSScriptRoot "very_clean.json") -Raw | ConvertFrom-Json

if ($dirty.total_carbon_kg -le $clean.total_carbon_kg) {
    throw "Dirty grid did not exceed clean grid"
}

if ($helium.total_helium_units -ge $clean.total_helium_units) {
    throw "Critical helium did not reduce usage"
}

if ($combined.total_carbon_kg -le $clean.total_carbon_kg) {
    throw "Combined scenario carbon did not increase"
}

if ($combined.total_helium_units -ge $clean.total_helium_units) {
    throw "Combined scenario helium did not decrease"
}

if ($extreme.total_carbon_kg -le $dirty.total_carbon_kg) {
    throw "Extreme grid did not exceed dirty grid"
}

if ($veryClean.total_carbon_kg -ge $clean.total_carbon_kg) {
    throw "Very clean grid did not reduce carbon"
}

Write-Host "Full scenario matrix passed"
