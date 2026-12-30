<#
.SYNOPSIS
    Example: run a Green_Agent carbon-aware routing decision.

.DESCRIPTION
    Copy this file into the Green_Agent repository root, or set GREEN_AGENT_HOME
    to the repository path. Set ELECTRICITY_MAPS_TOKEN before running.

.EXAMPLE
    $env:GREEN_AGENT_HOME = 'C:\src\Green_Agent'
    .\Invoke-GreenAgentCarbonAware.ps1
#>

[CmdletBinding()]
param(
    [string]$RepoRoot = $env:GREEN_AGENT_HOME,
    [string]$WorkloadId = 'demo-inference-001',
    [ValidateSet('direct', 'lifecycle')]
    [string]$FactorType = 'lifecycle',
    [switch]$AllowDeferral,
    [switch]$DryRun
)

$modulePath = Join-Path $PSScriptRoot 'GreenAgent.ElectricityMaps.psm1'
Import-Module $modulePath -Force

$routes = @(
    [pscustomobject]@{
        Name      = 'edge-int8'
        Zone      = 'DE'
        EnergyKwh = 0.012
        LatencyMs = 45
        CostUsd   = 0.0009
        Quality   = 0.86
        Urgency   = 'normal'
    },
    [pscustomobject]@{
        Name      = 'low-carbon-cloud'
        Zone      = 'FR'
        EnergyKwh = 0.018
        LatencyMs = 120
        CostUsd   = 0.0014
        Quality   = 0.94
        Urgency   = 'normal'
    },
    [pscustomobject]@{
        Name      = 'batch-deferral'
        Zone      = 'US-MIDA-PJM'
        EnergyKwh = 0.020
        LatencyMs = 900
        CostUsd   = 0.0007
        Quality   = 0.92
        Urgency   = 'low'
    }
)

$result = Invoke-GreenAgentCarbonAware `
    -WorkloadId $WorkloadId `
    -Routes $routes `
    -FactorType $FactorType `
    -AllowDeferral:$AllowDeferral `
    -MaxDeferralHours 24 `
    -RepoRoot $RepoRoot `
    -DryRun:$DryRun

$result.Decision.Candidates |
    Select-Object @{N='Route';E={$_.Route.Name}}, Zone, Score,
        @{N='CarbonKg';E={$_.Carbon.CarbonKg}},
        @{N='Intensity';E={$_.Intensity.CarbonIntensityGCO2ePerKWh}},
        DeferralHours |
    Format-Table -AutoSize

"Selected: $($result.Decision.Selected.Route.Name) in $($result.Decision.Selected.Zone)"
"Estimated emissions: $($result.Decision.Selected.Carbon.CarbonKg) kg CO2e"
if ($result.LedgerResult) {
    "Ledger written: $($result.LedgerResult.LedgerPath)"
}
