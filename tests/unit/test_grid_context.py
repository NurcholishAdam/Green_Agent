from src.integration.grid_context import get_grid_intensity


class FakeReading:
    zone = "DK-DK2"
    carbon_intensity_g_kwh = 238.88
    carbon_intensity_kg_kwh = 0.23888
    datetime = "2026-12-23T09:08:57+00:00"
    is_estimated = True


class FakeProvider:
    def latest(self, zone):
        return FakeReading()


def test_live_provider_is_used(monkeypatch):
    monkeypatch.setattr(
        "src.integration.grid_context.ElectricityMapsProvider",
        lambda: FakeProvider(),
    )

    result = get_grid_intensity("DK-DK2")

    assert result["source"] == "electricity_maps_live"
    assert result["value_g_kwh"] == 238.88
    assert result["value_kg_kwh"] == 0.23888


def test_falls_back_to_community_average(monkeypatch):
    class FailingProvider:
        def latest(self, zone):
            raise RuntimeError("API unavailable")

    monkeypatch.setattr(
        "src.integration.grid_context.ElectricityMapsProvider",
        lambda: FailingProvider(),
    )
    monkeypatch.setattr(
        "src.integration.grid_context.CommunityDataHub.get_community_average",
        lambda zone: 240.0,
    )

    result = get_grid_intensity("DK-DK2")

    assert result["source"] == "community_average"
    assert result["value_g_kwh"] == 240.0


def test_falls_back_to_config(monkeypatch):
    class FailingProvider:
        def latest(self, zone):
            raise RuntimeError("API unavailable")

    monkeypatch.setattr(
        "src.integration.grid_context.ElectricityMapsProvider",
        lambda: FailingProvider(),
    )
    monkeypatch.setattr(
        "src.integration.grid_context.CommunityDataHub.get_community_average",
        lambda zone: None,
    )

    result = get_grid_intensity("DK-DK2", fallback_g_kwh=518.0)

    assert result["source"] == "config_fallback"
    assert result["value_g_kwh"] == 518.0
