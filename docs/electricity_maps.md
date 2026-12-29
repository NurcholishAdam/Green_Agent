# Electricity Maps Integration

## Required environment variable

Set the API token before running the agent:

```powershell
$env:ELECTRICITY_MAPS_TOKEN = "your-real-token"
```

Do not commit the token. The provider also accepts `CARBON_API_KEY`.

## Supported zones

Use Electricity Maps zone keys, such as:

- `DK-DK2`
- `DE`
- `US-CAL-CISO`

Confirm access with:

```powershell
Invoke-RestMethod `
  -Uri "https://api.electricitymaps.com/v5/zones" `
  -Headers @{ "auth-token" = $env:ELECTRICITY_MAPS_TOKEN }
```

## Unit conversion

Electricity Maps returns gCO2eq/kWh. Green Agent's carbon calculations use kgCO2eq/kWh in several places.

```text
kgCO2eq/kWh = gCO2eq/kWh / 1000
```

A reading of `238.88 gCO2eq/kWh` becomes `0.23888 kgCO2eq/kWh`.

## Fallback order

```text
Electricity Maps live signal
        ↓
community_data.py historical average
        ↓
config.json baseline
```

This keeps runs reproducible when the API is unavailable while using live data when possible.

## Recording observations

```powershell
$env:PYTHONPATH = (Get-Location).Path
python .\tools\record_grid_observation.py DK-DK2
```

Observations are written to:

```text
C:\Users\Admin\.green_agent\community_data\carbon_observations.jsonl
```

## Testing

```powershell
python -m pytest .\tests\unit -q
```

## Known limitation

Live carbon values make runs non-reproducible unless the signal snapshot is logged. Store the zone, timestamp, value, and estimation flags with each decision record.
