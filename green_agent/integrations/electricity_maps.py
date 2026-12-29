import os
import requests

BASE_URL = "https://api.electricitymaps.com/v5"


class ElectricityMapsClient:
    def __init__(self, token=None):
        self.token = token or os.environ.get("ELECTRICITY_MAPS_TOKEN")
        if not self.token:
            raise ValueError("Set ELECTRICITY_MAPS_TOKEN first.")
        self.headers = {"auth-token": self.token}

    def latest(self, zone: str) -> dict:
        response = requests.get(
            f"{BASE_URL}/carbon-intensity/actuals/latest",
            params={"zone": zone},
            headers=self.headers,
            timeout=10,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"Electricity Maps error {response.status_code}: {response.text}"
            )
        payload = response.json()
        data = payload.get("data")
        if not isinstance(data, dict) or "value" not in data:
            raise ValueError(f"Unexpected response: {payload}")
        return {
            "zone": payload.get("zone", zone),
            "carbon_intensity_g_kwh": data["value"],
            "carbon_intensity_kg_kwh": data["value"] / 1000.0,
            "datetime": data.get("datetime"),
            "is_estimated": data.get("isEstimated"),
            "estimation_method": data.get("estimationMethod"),
            "unit": payload.get("unit"),
        }


if __name__ == "__main__":
    client = ElectricityMapsClient()
    result = client.latest("DK-DK2")
    print(result)
