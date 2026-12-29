import os
import time
from dataclasses import dataclass

import requests

BASE_URL = "https://api.electricitymaps.com/v5"


@dataclass
class CarbonReading:
    zone: str
    carbon_intensity_g_kwh: float
    carbon_intensity_kg_kwh: float
    datetime: str | None
    is_estimated: bool | None
    estimation_method: str | None
    source: str = "electricity_maps"


class ElectricityMapsProvider:
    def __init__(self, token=None, cache_ttl_seconds=300):
        self.token = token or os.environ.get("ELECTRICITY_MAPS_TOKEN")
        if not self.token:
            raise ValueError("ELECTRICITY_MAPS_TOKEN is not set")
        self.cache_ttl_seconds = cache_ttl_seconds
        self._cache = {}

    def latest(self, zone: str, use_cache=True) -> CarbonReading:
        now = time.time()

        if use_cache and zone in self._cache:
            cached_at, reading = self._cache[zone]
            if now - cached_at < self.cache_ttl_seconds:
                return reading

        response = requests.get(
            f"{BASE_URL}/carbon-intensity/actuals/latest",
            params={"zone": zone},
            headers={"auth-token": self.token},
            timeout=10,
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"Electricity Maps error {response.status_code}: {response.text}"
            )

        payload = response.json()
        data = payload.get("data", {})

        if not isinstance(data, dict) or "value" not in data:
            raise ValueError(f"Unexpected response shape: {payload}")

        reading = CarbonReading(
            zone=payload.get("zone", zone),
            carbon_intensity_g_kwh=data["value"],
            carbon_intensity_kg_kwh=data["value"] / 1000.0,
            datetime=data.get("datetime"),
            is_estimated=data.get("isEstimated"),
            estimation_method=data.get("estimationMethod"),
        )

        self._cache[zone] = (now, reading)
        return reading

    def forecast(self, zone: str, horizon_hours: int = 24):
        response = requests.get(
            f"{BASE_URL}/carbon-intensity/forecasts/latest",
            params={"zone": zone, "horizonHours": horizon_hours},
            headers={"auth-token": self.token},
            timeout=10,
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"Electricity Maps error {response.status_code}: {response.text}"
            )

        return response.json()


if __name__ == "__main__":
    provider = ElectricityMapsProvider()
    reading = provider.latest("DK-DK2")
    print(reading)
