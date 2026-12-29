
import json
import os
import sys
import urllib.error
import urllib.request

ZONE = os.environ.get("ELECTRICITY_MAPS_ZONE", "DK-DK2")
PUE = float(os.environ.get("PUE_FACTOR", "1.2"))
results = []


def check(stage, name, condition, detail=""):
    ok = bool(condition)
    results.append((stage, name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] Stage {stage}: {name} {detail}")
    return ok


def energy_kwh(task):
    from run_agent import _task_energy_kwh
    return _task_energy_kwh(task)


def carbon_kg(task, intensity):
    return energy_kwh(task) * intensity * PUE / 1000.0


def live_intensity():
    token = os.environ.get("ELECTRICITY_MAPS_TOKEN", "").strip()
    if not token:
        raise RuntimeError("ELECTRICITY_MAPS_TOKEN is not set")
    url = (
        "https://api.electricitymap.org/v3/carbon-intensity/latest"
        f"?zone={ZONE}"
    )
    request = urllib.request.Request(url, headers={"auth-token": token})
    with urllib.request.urlopen(request, timeout=20) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return float(payload["carbonIntensity"])


intensity = None
error = None

try:
    intensity = live_intensity()
except Exception as exc:
    error = exc

check(
    1,
    "API token is configured",
    bool(os.environ.get("ELECTRICITY_MAPS_TOKEN", "").strip()),
)
check(2, "Live API request succeeds", intensity is not None, f"error={error}")
check(
    3,
    "Intensity is a plausible grid value",
    intensity is not None and 0 < intensity < 1500,
    f"intensity={intensity}",
)

if intensity is None:
    intensity = 400.0

one_second = {"duration_s": 1.0, "power_w": 250.0}
two_seconds = {"duration_s": 2.0, "power_w": 250.0}
double_power = {"duration_s": 1.0, "power_w": 500.0}

e1 = energy_kwh(one_second)
e2 = energy_kwh(two_seconds)
ep = energy_kwh(double_power)

check(4, "Energy helper is callable", abs(e1 - 6.9444e-05) < 1e-9, f"kWh={e1:.10f}")
check(5, "Energy scales with duration", abs(e2 - 2 * e1) < 1e-12)
check(6, "Energy scales with power", abs(ep - 2 * e1) < 1e-12)

c1 = carbon_kg(one_second, intensity)
expected = energy_kwh(one_second) * intensity * PUE / 1000.0
check(7, "Carbon formula matches identity", abs(c1 - expected) < 1e-15, f"kg={c1:.10f}")
check(8, "Carbon scales with duration", abs(carbon_kg(two_seconds, intensity) - 2 * c1) < 1e-15)

legacy = energy_kwh({"task_id": "legacy"})
check(9, "Legacy default is preserved", abs(legacy - 0.001) < 1e-12, f"kWh={legacy}")

fallback = 220.0
fallback_carbon = carbon_kg({"estimated_energy_kwh": 0.001}, fallback)
check(
    10,
    "Fallback intensity reproduces 0.000264 kg",
    abs(fallback_carbon - 0.000264) < 1e-9,
    f"kg={fallback_carbon:.9f}",
)

failed = [row for row in results if not row[2]]
print()
print(f"{len(results) - len(failed)}/{len(results)} stages passed")
sys.exit(1 if failed else 0)
