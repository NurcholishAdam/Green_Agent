from community_data import CommunityDataHub
from src.integration.electricity_maps_provider import ElectricityMapsProvider


def get_grid_intensity(zone: str, fallback_g_kwh: float = 518.0) -> dict:
    provider = ElectricityMapsProvider()

    try:
        reading = provider.latest(zone)
        return {
            "value_g_kwh": reading.carbon_intensity_g_kwh,
            "value_kg_kwh": reading.carbon_intensity_kg_kwh,
            "source": "electricity_maps_live",
            "zone": reading.zone,
            "datetime": reading.datetime,
            "is_estimated": reading.is_estimated,
        }
    except Exception as exc:
        community = CommunityDataHub.get_community_average(zone)

        if community is not None:
            return {
                "value_g_kwh": community,
                "value_kg_kwh": community / 1000.0,
                "source": "community_average",
                "zone": zone,
                "datetime": None,
                "is_estimated": None,
                "error": str(exc),
            }

        return {
            "value_g_kwh": fallback_g_kwh,
            "value_kg_kwh": fallback_g_kwh / 1000.0,
            "source": "config_fallback",
            "zone": zone,
            "datetime": None,
            "is_estimated": None,
            "error": str(exc),
        }
