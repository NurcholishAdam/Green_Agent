from src.integration.electricity_maps_provider import ElectricityMapsProvider


class FakeResponse:
    status_code = 200

    def json(self):
        return {
            "zone": "DK-DK2",
            "unit": "gCO2eq/kWh",
            "flowTraced": True,
            "emissionFactorType": "lifecycle",
            "temporalGranularity": "5_minutes",
            "data": {
                "value": 216.59,
                "datetime": "2026-12-23T07:50:00.000Z",
                "updatedAt": "2026-12-23T07:50:03.817Z",
                "source": "Electricity Maps",
                "isEstimated": True,
                "estimationMethod": "ESTIMATED_FORECASTS_HIERARCHY",
                "isResampled": False,
            },
        }


def test_latest_parses_nested_value(monkeypatch):
    monkeypatch.setattr(
        "src.integration.electricity_maps_provider.requests.get",
        lambda *args, **kwargs: FakeResponse(),
    )

    provider = ElectricityMapsProvider(token="test-token")
    reading = provider.latest("DK-DK2")

    assert reading.zone == "DK-DK2"
    assert reading.carbon_intensity_g_kwh == 216.59
    assert reading.carbon_intensity_kg_kwh == 0.21659
    assert reading.is_estimated is True
    assert reading.estimation_method == "ESTIMATED_FORECASTS_HIERARCHY"


def test_latest_uses_cache(monkeypatch):
    calls = {"count": 0}

    def fake_get(*args, **kwargs):
        calls["count"] += 1
        return FakeResponse()

    monkeypatch.setattr(
        "src.integration.electricity_maps_provider.requests.get",
        fake_get,
    )

    provider = ElectricityMapsProvider(token="test-token")
    provider.latest("DK-DK2")
    provider.latest("DK-DK2")

    assert calls["count"] == 1
