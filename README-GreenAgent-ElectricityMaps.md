# Green Agent + Electricity Maps methodology

This PowerShell adapter implements the Electricity Maps emission-factor methodology for the Green_Agent carbon-aware runtime.

## Files

- `GreenAgent.ElectricityMaps.psm1` â€” reusable module.
- `Invoke-GreenAgentCarbonAware.ps1` â€” runnable example.

## Setup

```powershell
$env:GREEN_AGENT_HOME = 'C:\src\Green_Agent'
$env:ELECTRICITY_MAPS_TOKEN = Read-Host -Prompt "Electricity Maps token"
Import-Module .\GreenAgent.ElectricityMaps.psm1 -Force
```

The module writes ledger records to `governance/carbon_ledger.jsonl` inside the Green_Agent repository by default. Override this with `GREEN_AGENT_CARBON_LEDGER`.

If Green_Agent exposes a ledger webhook, set `GREEN_AGENT_LEDGER_WEBHOOK` and every event will also be POSTed as JSON.

## Methodology implemented

1. **Flow-traced, zone-specific intensity** â€” queries `/v5/carbon-intensity/actuals/latest` or `/v5/carbon-intensity/forecasts/latest` for a Green_Agent route's grid zone.
2. **Direct vs life-cycle boundary** â€” sends `emissionFactorType=direct|lifecycle` to Electricity Maps.
3. **Energy-to-carbon conversion** â€” `carbon grams = energy kWh Ã— intensity gCO2e/kWh`.
4. **Temporal shifting** â€” selects the lowest-intensity forecast point within the deferral window for non-urgent workloads.
5. **Pareto scoring** â€” normalizes carbon, latency, cost, energy, and quality before applying Green_Agent MODP weights.
6. **Auditable ledger** â€” records zone, intensity timestamp, factor type, methodology version, energy, emissions, candidate routes, and policy version.

## Example

```powershell
.\Invoke-GreenAgentCarbonAware.ps1 -RepoRoot $env:GREEN_AGENT_HOME -FactorType lifecycle -AllowDeferral
```

Use `-FactorType direct` for operational Scope 2 accounting and `-FactorType lifecycle` for cradle-to-grave accounting.

## Notes

- Electricity Maps zones are grid zones, not cloud regions. Map each Green_Agent route to the correct Electricity Maps zone explicitly.
- Storage charging emissions are already integrated into Electricity Maps carbon intensity. Do not add a second storage adjustment or you may double count.
- The module records forecast/actual intensity metadata but does not replace Green_Agent's own carbon ledger schema. Adapt the event mapping if your ledger requires additional fields.
