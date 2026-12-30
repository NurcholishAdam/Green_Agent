<#
.SYNOPSIS
    Electricity Maps methodology adapter for the Green_Agent carbon-aware runtime.

.DESCRIPTION
    Implements the Electricity Maps emission-factor methodology as a PowerShell
    module that plugs into the Green_Agent repository.

    It provides:
      - Flow-traced, zone-specific carbon intensity from the Electricity Maps API.
      - Direct (operational) and life-cycle emission-factor selection.
      - Energy-to-CO2e conversion in grams and kilograms.
      - Forecast-driven temporal shifting and Pareto route selection.
      - An append-only JSONL carbon ledger compatible with Green_Agent governance.
      - Optional POST forwarding to a Green_Agent ledger webhook.

    Methodology reference:
      Electricity Maps, "Methodology for the Electricity Maps emission factors",
      revised 1 Sep 2026.

.NOTES
    Requires PowerShell 7+.
    Set ELECTRICITY_MAPS_TOKEN before calling any API function.
#>

Set-StrictMode -Version Latest

function Get-GreenAgentElectricityMapsConfig {
    [CmdletBinding()]
    param(
        [string]$RepoRoot = $env:GREEN_AGENT_HOME
    )

    if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
        $RepoRoot = (Get-Location).Path
    }

    $ledgerDir = Join-Path $RepoRoot 'governance'
    $cacheDir  = Join-Path $RepoRoot '.cache\electricitymaps'

    [pscustomobject]@{
        RepoRoot          = (Resolve-Path -LiteralPath $RepoRoot).Path
        BaseUrl           = if ($env:ELECTRICITY_MAPS_BASE_URL) { $env:ELECTRICITY_MAPS_BASE_URL.TrimEnd('/') } else { 'https://api.electricitymaps.com/v5' }
        Token             = $env:ELECTRICITY_MAPS_TOKEN
        LedgerPath        = if ($env:GREEN_AGENT_CARBON_LEDGER) { $env:GREEN_AGENT_CARBON_LEDGER } else { Join-Path $ledgerDir 'carbon_ledger.jsonl' }
        LedgerWebhook     = $env:GREEN_AGENT_LEDGER_WEBHOOK
        CacheDir          = $cacheDir
        MethodologyVersion = 'electricitymaps-emission-factors-2026-09-01'
    }
}

function ConvertFrom-ElectricityMapsPoint {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)] $InputObject,
        [string]$FactorType = 'lifecycle'
    )

    $intensity = $null
    foreach ($name in @('carbonIntensity', 'carbon_intensity', 'value')) {
        if ($InputObject.PSObject.Properties.Name -contains $name -and $null -ne $InputObject.$name) {
            $intensity = [double]$InputObject.$name
            break
        }
    }

    if ($null -eq $intensity) {
        throw 'Electricity Maps response did not contain a carbonIntensity field.'
    }

    $at = $null
    foreach ($name in @('datetime', 'timestamp', 'updatedAt', 'updated_at')) {
        if ($InputObject.PSObject.Properties.Name -contains $name -and $null -ne $InputObject.$name) {
            $at = [datetimeoffset]::Parse([string]$InputObject.$name)
            break
        }
    }

    [pscustomobject]@{
        CarbonIntensityGCO2ePerKWh = $intensity
        FactorType                 = $FactorType
        AtUtc                      = if ($at) { $at.ToUniversalTime() } else { [datetimeoffset]::UtcNow }
        IsEstimated                = if ($InputObject.PSObject.Properties.Name -contains 'isEstimated') { [bool]$InputObject.isEstimated } else { $false }
        Raw                        = $InputObject
    }
}

function Invoke-ElectricityMapsRequest {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][string]$Zone,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [string]$Token = $env:ELECTRICITY_MAPS_TOKEN,
        [string]$BaseUrl = 'https://api.electricitymaps.com/v5',
        [int]$MaxRetries = 3
    )

    if ([string]::IsNullOrWhiteSpace($Token)) {
        throw 'ELECTRICITY_MAPS_TOKEN is not set. Export your Electricity Maps API key first.'
    }

    $zoneEncoded = [uri]::EscapeDataString($Zone)
    $uri = '{0}/{1}?zone={2}&emissionFactorType={3}' -f $BaseUrl.TrimEnd('/'), $Path.TrimStart('/'), $zoneEncoded, $FactorType
    $headers = @{
        'auth-token' = $Token
        'Accept'     = 'application/json'
    }

    for ($attempt = 1; $attempt -le $MaxRetries; $attempt++) {
        try {
            return Invoke-RestMethod -Uri $uri -Method Get -Headers $headers -TimeoutSec 45
        }
        catch {
            if ($attempt -eq $MaxRetries) {
                throw "Electricity Maps request failed after $MaxRetries attempts: $($_.Exception.Message)"
            }
            Start-Sleep -Seconds ([math]::Pow(2, $attempt))
        }
    }
}

function Get-ElectricityMapsCarbonForecast {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Zone,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [string]$Token = $env:ELECTRICITY_MAPS_TOKEN,
        [string]$BaseUrl = 'https://api.electricitymaps.com/v5'
    )

    $raw = Invoke-ElectricityMapsRequest -Path 'carbon-intensity/forecasts/latest' -Zone $Zone -FactorType $FactorType -Token $Token -BaseUrl $BaseUrl

    if ($raw -is [array]) {
        $points = @($raw)
    }
    elseif ($raw.PSObject.Properties.Name -contains 'forecast') {
        $points = @($raw.forecast)
    }
    elseif ($raw.PSObject.Properties.Name -contains 'data') {
        $points = @($raw.data)
    }
    else {
        $points = @($raw)
    }

    $points |
        ForEach-Object { ConvertFrom-ElectricityMapsPoint -InputObject $_ -FactorType $FactorType } |
        Sort-Object AtUtc
}

function Get-ElectricityMapsCarbonIntensity {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Zone,
        [ValidateSet('latest', 'forecast')][string]$Kind = 'latest',
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [string]$Token = $env:ELECTRICITY_MAPS_TOKEN,
        [string]$BaseUrl = 'https://api.electricitymaps.com/v5'
    )

    if ($Kind -eq 'forecast') {
        $series = @(Get-ElectricityMapsCarbonForecast -Zone $Zone -FactorType $FactorType -Token $Token -BaseUrl $BaseUrl)
        if ($series.Count -eq 0) { throw "No forecast returned for zone $Zone." }
        return ($series | Sort-Object AtUtc | Select-Object -First 1)
    }

    $raw = Invoke-ElectricityMapsRequest -Path 'carbon-intensity/actuals/latest' -Zone $Zone -FactorType $FactorType -Token $Token -BaseUrl $BaseUrl
    ConvertFrom-ElectricityMapsPoint -InputObject $raw -FactorType $FactorType
}

function Convert-EnergyToGreenAgentCarbon {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][double]$EnergyKwh,
        [Parameter(Mandatory)][double]$CarbonIntensityGCO2ePerKWh,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle'
    )

    if ($EnergyKwh -lt 0) { throw 'EnergyKwh must be non-negative.' }
    if ($CarbonIntensityGCO2ePerKWh -lt 0) { throw 'Carbon intensity must be non-negative.' }

    $grams = $EnergyKwh * $CarbonIntensityGCO2ePerKWh

    [pscustomobject]@{
        EnergyKwh                  = [math]::Round($EnergyKwh, 9)
        CarbonIntensityGCO2ePerKWh = [math]::Round($CarbonIntensityGCO2ePerKWh, 3)
        FactorType                 = $FactorType
        CarbonGrams                = [math]::Round($grams, 3)
        CarbonKg                   = [math]::Round($grams / 1000.0, 9)
    }
}

function Get-NormalizedValue {
    param([double]$Value, [double]$Max, [switch]$Invert)
    if ($Max -le 0) { return 0.0 }
    $n = $Value / $Max
    if ($Invert) { return 1.0 - $n }
    return $n
}

function Get-GreenAgentRouteDecision {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][object[]]$Routes,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [double]$CarbonWeight = 0.50,
        [double]$LatencyWeight = 0.20,
        [double]$CostWeight = 0.15,
        [double]$EnergyWeight = 0.10,
        [double]$QualityWeight = 0.05,
        [int]$MaxDeferralHours = 24,
        [switch]$AllowDeferral
    )

    if ($Routes.Count -eq 0) { throw 'At least one route is required.' }

    $evaluated = foreach ($route in $Routes) {
        foreach ($required in @('Name', 'Zone', 'EnergyKwh', 'LatencyMs', 'CostUsd')) {
            if (-not ($route.PSObject.Properties.Name -contains $required)) {
                throw "Route is missing required property '$required'."
            }
        }

        $forecast = @(Get-ElectricityMapsCarbonForecast -Zone $route.Zone -FactorType $FactorType)
        if ($forecast.Count -eq 0) {
            throw "No carbon forecast available for route '$($route.Name)' in zone '$($route.Zone)'."
        }

        $now = [datetimeoffset]::UtcNow
        $windowEnd = $now.AddHours($MaxDeferralHours)
        $eligible = @($forecast | Where-Object { $_.AtUtc -le $windowEnd })

        $selected = $eligible | Sort-Object CarbonIntensityGCO2ePerKWh | Select-Object -First 1
        if (-not $selected) { $selected = $forecast | Select-Object -First 1 }

        $urgency = if ($route.PSObject.Properties.Name -contains 'Urgency') { [string]$route.Urgency } else { 'normal' }
        if (-not $AllowDeferral -or $urgency -eq 'high') {
            $selected = $forecast | Sort-Object AtUtc | Select-Object -First 1
        }

        $carbon = Convert-EnergyToGreenAgentCarbon -EnergyKwh ([double]$route.EnergyKwh) -CarbonIntensityGCO2ePerKWh $selected.CarbonIntensityGCO2ePerKWh -FactorType $FactorType
        $quality = if ($route.PSObject.Properties.Name -contains 'Quality') { [double]$route.Quality } else { 1.0 }

        [pscustomobject]@{
            Route              = $route
            Zone               = $route.Zone
            FactorType         = $FactorType
            Intensity          = $selected
            Carbon             = $carbon
            ExecutionAtUtc     = $selected.AtUtc
            DeferralHours      = [math]::Round(([math]::Max(0, ($selected.AtUtc - $now).TotalHours)), 2)
            LatencyMs          = [double]$route.LatencyMs
            CostUsd            = [double]$route.CostUsd
            EnergyKwh          = [double]$route.EnergyKwh
            Quality            = $quality
        }
    }

    $maxCarbon  = ($evaluated | ForEach-Object { $_.Carbon.CarbonKg } | Measure-Object -Maximum).Maximum
    $maxLatency = ($evaluated | Measure-Object LatencyMs -Maximum).Maximum
    $maxCost    = ($evaluated | Measure-Object CostUsd -Maximum).Maximum
    $maxEnergy  = ($evaluated | Measure-Object EnergyKwh -Maximum).Maximum
    $maxQuality = ($evaluated | Measure-Object Quality -Maximum).Maximum

    foreach ($item in $evaluated) {
        $score = (
            $CarbonWeight  * (Get-NormalizedValue -Value $item.Carbon.CarbonKg -Max $maxCarbon) +
            $LatencyWeight * (Get-NormalizedValue -Value $item.LatencyMs -Max $maxLatency) +
            $CostWeight    * (Get-NormalizedValue -Value $item.CostUsd -Max $maxCost) +
            $EnergyWeight  * (Get-NormalizedValue -Value $item.EnergyKwh -Max $maxEnergy) -
            $QualityWeight * (Get-NormalizedValue -Value $item.Quality -Max $maxQuality)
        )
        $item | Add-Member -NotePropertyName Score -NotePropertyValue ([math]::Round($score, 6)) -Force
    }

    $winner = $evaluated | Sort-Object Score | Select-Object -First 1

    [pscustomobject]@{
        DecisionId        = [guid]::NewGuid().ToString()
        DecidedAtUtc      = [datetimeoffset]::UtcNow
        MethodologyVersion = 'electricitymaps-emission-factors-2026-09-01'
        FactorType        = $FactorType
        Selected          = $winner
        Candidates        = @($evaluated | Sort-Object Score)
        Weights           = [pscustomobject]@{
            Carbon  = $CarbonWeight
            Latency = $LatencyWeight
            Cost    = $CostWeight
            Energy  = $EnergyWeight
            Quality = $QualityWeight
        }
    }
}

function Write-GreenAgentCarbonLedger {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)] $Event,
        [string]$Path = (Get-GreenAgentElectricityMapsConfig).LedgerPath,
        [string]$WebhookUrl = $env:GREEN_AGENT_LEDGER_WEBHOOK
    )

    $dir = Split-Path -Parent $Path
    if ($dir -and -not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }

    $json = $Event | ConvertTo-Json -Depth 12 -Compress
    $line = $json + [Environment]::NewLine
    $utf8 = New-Object System.Text.UTF8Encoding($false)

    $mutex = $null
    try {
        $mutex = New-Object System.Threading.Mutex($false, 'Global\GreenAgentCarbonLedger')
        [void]$mutex.WaitOne([TimeSpan]::FromSeconds(10))
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    catch {
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    finally {
        if ($mutex) {
            try { $mutex.ReleaseMutex() } catch { }
            $mutex.Dispose()
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($WebhookUrl)) {
        Invoke-RestMethod -Uri $WebhookUrl -Method Post -ContentType 'application/json' -Body $json -TimeoutSec 20 | Out-Null
    }

    [pscustomobject]@{
        LedgerPath = (Resolve-Path -LiteralPath $Path).Path
        EventId    = $Event.eventId
        WrittenAt  = [datetimeoffset]::UtcNow
    }
}

function Invoke-GreenAgentCarbonAware {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$WorkloadId,
        [Parameter(Mandatory)][object[]]$Routes,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [double]$CarbonWeight = 0.50,
        [double]$LatencyWeight = 0.20,
        [double]$CostWeight = 0.15,
        [double]$EnergyWeight = 0.10,
        [double]$QualityWeight = 0.05,
        [switch]$AllowDeferral,
        [int]$MaxDeferralHours = 24,
        [string]$RepoRoot = $env:GREEN_AGENT_HOME,
        [string]$PolicyVersion = 'green-agent-default',
        [switch]$DryRun
    )

    $config = Get-GreenAgentElectricityMapsConfig -RepoRoot $RepoRoot
    $decision = Get-GreenAgentRouteDecision -Routes $Routes -FactorType $FactorType -CarbonWeight $CarbonWeight -LatencyWeight $LatencyWeight -CostWeight $CostWeight -EnergyWeight $EnergyWeight -QualityWeight $QualityWeight -AllowDeferral:$AllowDeferral -MaxDeferralHours $MaxDeferralHours

    $selected = $decision.Selected
    $event = [ordered]@{
        eventId                    = $decision.DecisionId
        eventType                  = 'carbon_aware_routing'
        schemaVersion              = '1.0'
        timestampUtc               = $decision.DecidedAtUtc.ToString('o')
        workloadId                 = $WorkloadId
        policyVersion              = $PolicyVersion
        methodologyVersion         = $config.MethodologyVersion
        factorType                 = $decision.FactorType
        route                      = $selected.Route.Name
        zone                       = $selected.Zone
        executionAtUtc             = $selected.ExecutionAtUtc.ToString('o')
        deferralHours              = $selected.DeferralHours
        energyKwh                  = $selected.EnergyKwh
        carbonIntensityGCO2ePerKWh = $selected.Intensity.CarbonIntensityGCO2ePerKWh
        carbonGrams                = $selected.Carbon.CarbonGrams
        carbonKg                   = $selected.Carbon.CarbonKg
        intensityTimestampUtc      = $selected.Intensity.AtUtc.ToString('o')
        intensityIsEstimated       = $selected.Intensity.IsEstimated
        objectiveWeights           = $decision.Weights
        score                      = $selected.Score
        candidates                 = @($decision.Candidates | ForEach-Object {
            [ordered]@{
                route                      = $_.Route.Name
                zone                       = $_.Zone
                carbonKg                   = $_.Carbon.CarbonKg
                carbonIntensityGCO2ePerKWh = $_.Intensity.CarbonIntensityGCO2ePerKWh
                energyKwh                  = $_.EnergyKwh
                latencyMs                  = $_.LatencyMs
                costUsd                    = $_.CostUsd
                deferralHours              = $_.DeferralHours
                score                      = $_.Score
            }
        })
        source                     = 'electricitymaps-v5'
        accountingBoundary         = if ($FactorType -eq 'direct') { 'GHG Protocol Scope 2 / operational' } else { 'cradle-to-grave / Scope 2 + upstream' }
    }

    $ledgerResult = $null
    if (-not $DryRun) {
        $ledgerResult = Write-GreenAgentCarbonLedger -Event $event -Path $config.LedgerPath -WebhookUrl $config.LedgerWebhook
    }

    [pscustomobject]@{
        WorkloadId   = $WorkloadId
        Decision     = $decision
        LedgerEvent  = [pscustomobject]$event
        LedgerResult = $ledgerResult
        DryRun       = [bool]$DryRun
    }
}

Export-ModuleMember -Function Get-GreenAgentElectricityMapsConfig,
    Get-ElectricityMapsCarbonIntensity,
    Get-ElectricityMapsCarbonForecast,
    Convert-EnergyToGreenAgentCarbon,
    Get-GreenAgentRouteDecision,
    Write-GreenAgentCarbonLedger,
    Invoke-GreenAgentCarbonAware
function Write-GreenAgentCarbonLedger {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)] $Event,
        [string]$Path = (Get-GreenAgentElectricityMapsConfig).LedgerPath,
        [string]$WebhookUrl = $env:GREEN_AGENT_LEDGER_WEBHOOK
    )

    $dir = Split-Path -Parent $Path
    if ($dir -and -not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }

    $json = $Event | ConvertTo-Json -Depth 12 -Compress
    $line = $json + [Environment]::NewLine
    $utf8 = New-Object System.Text.UTF8Encoding($false)

    $mutex = $null
    try {
        $mutex = New-Object System.Threading.Mutex($false, 'Global\GreenAgentCarbonLedger')
        [void]$mutex.WaitOne([TimeSpan]::FromSeconds(10))
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    catch {
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    finally {
        if ($mutex) {
            try { $mutex.ReleaseMutex() } catch { }
            $mutex.Dispose()
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($WebhookUrl)) {
        Invoke-RestMethod -Uri $WebhookUrl -Method Post -ContentType 'application/json' -Body $json -TimeoutSec 20 | Out-Null
    }

    [pscustomobject]@{
        LedgerPath = (Resolve-Path -LiteralPath $Path).Path
        EventId    = $Event.eventId
        WrittenAt  = [datetimeoffset]::UtcNow
    }
}

function Invoke-GreenAgentCarbonAware {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$WorkloadId,
        [Parameter(Mandatory)][object[]]$Routes,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [double]$CarbonWeight = 0.50,
        [double]$LatencyWeight = 0.20,
        [double]$CostWeight = 0.15,
        [double]$EnergyWeight = 0.10,
        [double]$QualityWeight = 0.05,
        [switch]$AllowDeferral,
        [int]$MaxDeferralHours = 24,
        [string]$RepoRoot = $env:GREEN_AGENT_HOME,
        [string]$PolicyVersion = 'green-agent-default',
        [switch]$DryRun
    )

    $config = Get-GreenAgentElectricityMapsConfig -RepoRoot $RepoRoot
    $decision = Get-GreenAgentRouteDecision -Routes $Routes -FactorType $FactorType -CarbonWeight $CarbonWeight -LatencyWeight $LatencyWeight -CostWeight $CostWeight -EnergyWeight $EnergyWeight -QualityWeight $QualityWeight -AllowDeferral:$AllowDeferral -MaxDeferralHours $MaxDeferralHours

    $selected = $decision.Selected
    $event = [ordered]@{
        eventId                    = $decision.DecisionId
        eventType                  = 'carbon_aware_routing'
        schemaVersion              = '1.0'
        timestampUtc               = $decision.DecidedAtUtc.ToString('o')
        workloadId                 = $WorkloadId
        policyVersion              = $PolicyVersion
        methodologyVersion         = $config.MethodologyVersion
        factorType                 = $decision.FactorType
        route                      = $selected.Route.Name
        zone                       = $selected.Zone
        executionAtUtc             = $selected.ExecutionAtUtc.ToString('o')
        deferralHours              = $selected.DeferralHours
        energyKwh                  = $selected.EnergyKwh
        carbonIntensityGCO2ePerKWh = $selected.Intensity.CarbonIntensityGCO2ePerKWh
        carbonGrams                = $selected.Carbon.CarbonGrams
        carbonKg                   = $selected.Carbon.CarbonKg
        intensityTimestampUtc      = $selected.Intensity.AtUtc.ToString('o')
        intensityIsEstimated       = $selected.Intensity.IsEstimated
        objectiveWeights           = $decision.Weights
        score                      = $selected.Score
        candidates                 = @($decision.Candidates | ForEach-Object {
            [ordered]@{
                route                      = $_.Route.Name
                zone                       = $_.Zone
                carbonKg                   = $_.Carbon.CarbonKg
                carbonIntensityGCO2ePerKWh = $_.Intensity.CarbonIntensityGCO2ePerKWh
                energyKwh                  = $_.EnergyKwh
                latencyMs                  = $_.LatencyMs
                costUsd                    = $_.CostUsd
                deferralHours              = $_.DeferralHours
                score                      = $_.Score
            }
        })
        source                     = 'electricitymaps-v5'
        accountingBoundary         = if ($FactorType -eq 'direct') { 'GHG Protocol Scope 2 / operational' } else { 'cradle-to-grave / Scope 2 + upstream' }
    }

    $ledgerResult = $null
    if (-not $DryRun) {
        $ledgerResult = Write-GreenAgentCarbonLedger -Event $event -Path $config.LedgerPath -WebhookUrl $config.LedgerWebhook
    }

    [pscustomobject]@{
        WorkloadId   = $WorkloadId
        Decision     = $decision
        LedgerEvent  = [pscustomobject]$event
        LedgerResult = $ledgerResult
        DryRun       = [bool]$DryRun
    }
}

Export-ModuleMember -Function Get-GreenAgentElectricityMapsConfig,
    Get-ElectricityMapsCarbonIntensity,
    Get-ElectricityMapsCarbonForecast,
    Convert-EnergyToGreenAgentCarbon,
    Get-GreenAgentRouteDecision,
    Write-GreenAgentCarbonLedger,
    Invoke-GreenAgentCarbonAware

function Write-GreenAgentCarbonLedger {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)] $Event,
        [string]$Path = (Get-GreenAgentElectricityMapsConfig).LedgerPath,
        [string]$WebhookUrl = $env:GREEN_AGENT_LEDGER_WEBHOOK
    )

    $dir = Split-Path -Parent $Path
    if ($dir -and -not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }

    $json = $Event | ConvertTo-Json -Depth 12 -Compress
    $line = $json + [Environment]::NewLine
    $utf8 = New-Object System.Text.UTF8Encoding($false)

    $mutex = $null
    try {
        $mutex = New-Object System.Threading.Mutex($false, 'Global\GreenAgentCarbonLedger')
        [void]$mutex.WaitOne([TimeSpan]::FromSeconds(10))
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    catch {
        [System.IO.File]::AppendAllText($Path, $line, $utf8)
    }
    finally {
        if ($mutex) {
            try { $mutex.ReleaseMutex() } catch { }
            $mutex.Dispose()
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($WebhookUrl)) {
        Invoke-RestMethod -Uri $WebhookUrl -Method Post -ContentType 'application/json' -Body $json -TimeoutSec 20 | Out-Null
    }

    [pscustomobject]@{
        LedgerPath = (Resolve-Path -LiteralPath $Path).Path
        EventId    = $Event.eventId
        WrittenAt  = [datetimeoffset]::UtcNow
    }
}

function Invoke-GreenAgentCarbonAware {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$WorkloadId,
        [Parameter(Mandatory)][object[]]$Routes,
        [ValidateSet('direct', 'lifecycle')][string]$FactorType = 'lifecycle',
        [double]$CarbonWeight = 0.50,
        [double]$LatencyWeight = 0.20,
        [double]$CostWeight = 0.15,
        [double]$EnergyWeight = 0.10,
        [double]$QualityWeight = 0.05,
        [switch]$AllowDeferral,
        [int]$MaxDeferralHours = 24,
        [string]$RepoRoot = $env:GREEN_AGENT_HOME,
        [string]$PolicyVersion = 'green-agent-default',
        [switch]$DryRun
    )

    $config = Get-GreenAgentElectricityMapsConfig -RepoRoot $RepoRoot
    $decision = Get-GreenAgentRouteDecision -Routes $Routes -FactorType $FactorType -CarbonWeight $CarbonWeight -LatencyWeight $LatencyWeight -CostWeight $CostWeight -EnergyWeight $EnergyWeight -QualityWeight $QualityWeight -AllowDeferral:$AllowDeferral -MaxDeferralHours $MaxDeferralHours

    $selected = $decision.Selected
    $event = [ordered]@{
        eventId                    = $decision.DecisionId
        eventType                  = 'carbon_aware_routing'
        schemaVersion              = '1.0'
        timestampUtc               = $decision.DecidedAtUtc.ToString('o')
        workloadId                 = $WorkloadId
        policyVersion              = $PolicyVersion
        methodologyVersion         = $config.MethodologyVersion
        factorType                 = $decision.FactorType
        route                      = $selected.Route.Name
        zone                       = $selected.Zone
        executionAtUtc             = $selected.ExecutionAtUtc.ToString('o')
        deferralHours              = $selected.DeferralHours
        energyKwh                  = $selected.EnergyKwh
        carbonIntensityGCO2ePerKWh = $selected.Intensity.CarbonIntensityGCO2ePerKWh
        carbonGrams                = $selected.Carbon.CarbonGrams
        carbonKg                   = $selected.Carbon.CarbonKg
        intensityTimestampUtc      = $selected.Intensity.AtUtc.ToString('o')
        intensityIsEstimated       = $selected.Intensity.IsEstimated
        objectiveWeights           = $decision.Weights
        score                      = $selected.Score
        candidates                 = @($decision.Candidates | ForEach-Object {
            [ordered]@{
                route                      = $_.Route.Name
                zone                       = $_.Zone
                carbonKg                   = $_.Carbon.CarbonKg
                carbonIntensityGCO2ePerKWh = $_.Intensity.CarbonIntensityGCO2ePerKWh
                energyKwh                  = $_.EnergyKwh
                latencyMs                  = $_.LatencyMs
                costUsd                    = $_.CostUsd
                deferralHours              = $_.DeferralHours
                score                      = $_.Score
            }
        })
        source                     = 'electricitymaps-v5'
        accountingBoundary         = if ($FactorType -eq 'direct') { 'GHG Protocol Scope 2 / operational' } else { 'cradle-to-grave / Scope 2 + upstream' }
    }

    $ledgerResult = $null
    if (-not $DryRun) {
        $ledgerResult = Write-GreenAgentCarbonLedger -Event $event -Path $config.LedgerPath -WebhookUrl $config.LedgerWebhook
    }

    [pscustomobject]@{
        WorkloadId   = $WorkloadId
        Decision     = $decision
        LedgerEvent  = [pscustomobject]$event
        LedgerResult = $ledgerResult
        DryRun       = [bool]$DryRun
    }
}

Export-ModuleMember -Function Get-GreenAgentElectricityMapsConfig,
    Get-ElectricityMapsCarbonIntensity,
    Get-ElectricityMapsCarbonForecast,
    Convert-EnergyToGreenAgentCarbon,
    Get-GreenAgentRouteDecision,
    Write-GreenAgentCarbonLedger,
    Invoke-GreenAgentCarbonAware
