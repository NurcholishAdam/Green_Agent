import os
import sys

from community_data import CommunityDataHub
from src.integration.electricity_maps_provider import ElectricityMapsProvider


def record_observation(zone: str, consent: bool = True) -> bool:
    reading = ElectricityMapsProvider().latest(zone)

    ok = CommunityDataHub.contribute_carbon_observation(
        region=reading.zone,
        intensity=reading.carbon_intensity_g_kwh,
        source="electricity_maps",
        consent=consent,
    )

    if ok:
        print(f"Recorded {reading.zone}: {reading.carbon_intensity_g_kwh:.2f} gCO2eq/kWh")

    return ok


if __name__ == "__main__":
    zone = sys.argv[1] if len(sys.argv) > 1 else "DK-DK2"

    if not os.getenv("ELECTRICITY_MAPS_TOKEN"):
        raise SystemExit("Set ELECTRICITY_MAPS_TOKEN before running.")

    record_observation(zone)
