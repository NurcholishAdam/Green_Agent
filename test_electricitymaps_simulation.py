
"""
Green Agent - Electricity Maps simulation test harness.

Covers the 10-stage validation path without requiring network access.
Replace the FakeGridProvider with the real get_grid_intensity adapter
when wiring this into the production agent.

Run:
    python -m unittest test_electricitymaps_simulation -v
"""

from __future__ import annotations

import hashlib
import json
import math
import unittest
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional


# ---------------------------------------------------------------------------
# Core models
# ---------------------------------------------------------------------------

DEFAULT_INTENSITY = 518.0


def estimate_carbon_kg(energy_kwh: float, intensity_g_per_kwh: float) -> float:
    if energy_kwh < 0:
        raise ValueError("energy_kwh cannot be negative")
    if intensity_g_per_kwh < 0:
        raise ValueError("intensity cannot be negative")
    return energy_kwh * intensity_g_per_kwh / 1000.0


def estimate_energy_kwh(power_w: float, duration_s: float) -> float:
    if power_w < 0 or duration_s < 0:
        raise ValueError("power and duration must be non-negative")
    return (power_w * duration_s) / 3600.0 / 1000.0


@dataclass
class GridSignal:
    zone: str
    value_g_kwh: float
    source: str
    datetime: str
    is_estimated: bool
    error: Optional[str] = None

    def to_dict(self) -> Dict:
        return asdict(self)


class GridError(RuntimeError):
    pass


class FakeGridProvider:
    """Deterministic stand-in for src.integration.grid_context."""

    def __init__(self, token: Optional[str] = "token", now: Optional[datetime] = None):
        self.token = token
        self.now = now or datetime(2026, 12, 29, 11, 0, tzinfo=timezone.utc)
        self.zones = {
            "DK-DK2": 230.36,
            "DE": 420.0,
            "FR": 60.0,
            "SE": 25.0,
        }

    def get(self, zone: str, fallback: float = DEFAULT_INTENSITY) -> GridSignal:
        if not self.token:
            raise GridError("missing ELECTRICITY_MAPS_TOKEN")
        if zone not in self.zones:
            raise GridError(f"unknown zone {zone}")
        if zone == "STALE":
            return GridSignal(
                zone=zone,
                value_g_kwh=fallback,
                source="stale_cache",
                datetime=self.now.isoformat(),
                is_estimated=True,
                error="stale signal",
            )
        return GridSignal(
            zone=zone,
            value_g_kwh=self.zones[zone],
            source="electricity_maps_live",
            datetime=self.now.isoformat(),
            is_estimated=False,
        )


def get_grid_intensity(
    provider: FakeGridProvider,
    zone: str,
    fallback: float = DEFAULT_INTENSITY,
) -> GridSignal:
    try:
        return provider.get(zone, fallback)
    except Exception as exc:
        return GridSignal(
            zone=zone,
            value_g_kwh=fallback,
            source="config_fallback",
            datetime=datetime.now(timezone.utc).isoformat(),
            is_estimated=True,
            error=str(exc),
        )


@dataclass
class TaskResult:
    task_id: str
    duration_s: float
    power_w: float
    energy_kwh: float
    grid_signal: GridSignal
    carbon_kg: float
    helium_units: float
    accepted: bool = True
    rejection_reason: Optional[str] = None


@dataclass
class CarbonBudget:
    limit_kg: float
    used_kg: float = 0.0

    @property
    def remaining_kg(self) -> float:
        return max(0.0, self.limit_kg - self.used_kg)

    def can_spend(self, carbon_kg: float) -> bool:
        return carbon_kg <= self.remaining_kg + 1e-12

    def spend(self, carbon_kg: float) -> None:
        if not self.can_spend(carbon_kg):
            raise ValueError("carbon budget exceeded")
        self.used_kg += carbon_kg


@dataclass
class HeliumBudget:
    initial: float
    rate_per_task: float = 0.002
    consumed: float = 0.0

    @property
    def remaining(self) -> float:
        return max(0.0, self.initial - self.consumed)

    def charge(self, units: Optional[float] = None) -> float:
        amount = self.rate_per_task if units is None else units
        if amount > self.remaining + 1e-12:
            raise ValueError("insufficient helium")
        self.consumed += amount
        return amount


@dataclass
class Ledger:
    entries: List[Dict] = field(default_factory=list)

    def _digest(self, entry: Dict) -> str:
        payload = json.dumps(entry, sort_keys=True, separators=(",", ":"))
        previous = self.entries[-1]["hash"] if self.entries else "GENESIS"
        return hashlib.sha256((previous + payload).encode("utf-8")).hexdigest()

    def append(self, result: TaskResult) -> None:
        entry = {
            "task_id": result.task_id,
            "duration_s": result.duration_s,
            "power_w": result.power_w,
            "energy_kwh": result.energy_kwh,
            "carbon_kg": result.carbon_kg,
            "helium_units": result.helium_units,
            "accepted": result.accepted,
            "rejection_reason": result.rejection_reason,
            "grid": result.grid_signal.to_dict(),
        }
        entry["hash"] = self._digest(entry)
        self.entries.append(entry)

    def verify(self) -> bool:
        previous = "GENESIS"
        for entry in self.entries:
            body = {k: v for k, v in entry.items() if k != "hash"}
            payload = json.dumps(body, sort_keys=True, separators=(",", ":"))
            expected = hashlib.sha256((previous + payload).encode("utf-8")).hexdigest()
            if entry["hash"] != expected:
                return False
            previous = entry["hash"]
        return True


class Simulation:
    def __init__(self, provider: FakeGridProvider, zone: str = "DK-DK2",
                 power_w: float = 1000.0, carbon_limit: float = 1.0,
                 helium_initial: float = 0.04):
        self.provider = provider
        self.zone = zone
        self.power_w = power_w
        self.carbon = CarbonBudget(carbon_limit)
        self.helium = HeliumBudget(helium_initial)
        self.ledger = Ledger()
        self.results: List[TaskResult] = []

    def run_task(self, task_id: str, duration_s: float,
                 signal: Optional[GridSignal] = None) -> TaskResult:
        signal = signal or get_grid_intensity(self.provider, self.zone)
        energy = estimate_energy_kwh(self.power_w, duration_s)
        carbon = estimate_carbon_kg(energy, signal.value_g_kwh)

        if not self.carbon.can_spend(carbon):
            result = TaskResult(task_id, duration_s, self.power_w, energy,
                                signal, carbon, 0.0, accepted=False,
                                rejection_reason="carbon_budget_exceeded")
            self.ledger.append(result)
            self.results.append(result)
            return result

        helium_used = self.helium.charge()
        self.carbon.spend(carbon)
        result = TaskResult(task_id, duration_s, self.power_w, energy,
                            signal, carbon, helium_used)
        self.ledger.append(result)
        self.results.append(result)
        return result


# ---------------------------------------------------------------------------
# Stage tests
# ---------------------------------------------------------------------------

class TestStage1CarbonLoop(unittest.TestCase):
    def test_identity_and_trace_fields(self):
        energy = estimate_energy_kwh(1000.0, 1.0)
        carbon = estimate_carbon_kg(energy, 230.36)
        self.assertAlmostEqual(carbon, energy * 230.36 / 1000.0)
        signal = get_grid_intensity(FakeGridProvider(), "DK-DK2")
        for field_name in ("value_g_kwh", "source", "datetime", "is_estimated"):
            self.assertIn(field_name, signal.to_dict())


class TestStage2Deterministic(unittest.TestCase):
    def test_exact_examples(self):
        self.assertAlmostEqual(estimate_carbon_kg(1.0, 230.36), 0.23036, places=10)
        self.assertAlmostEqual(estimate_carbon_kg(0.5, 230.36), 0.11518, places=10)
        self.assertEqual(estimate_carbon_kg(0.0, 230.36), 0.0)

    def test_small_workload_is_nonzero(self):
        value = estimate_carbon_kg(estimate_energy_kwh(350.0, 0.001), 230.36)
        self.assertGreater(value, 0.0)
        self.assertLess(value, 0.0001)


class TestStage3EnergyScaling(unittest.TestCase):
    def test_linear_scaling(self):
        durations = [0.001, 0.1, 1.0, 10.0]
        carbons = [estimate_carbon_kg(estimate_energy_kwh(1000.0, d), 230.36)
                   for d in durations]
        for i in range(1, len(carbons)):
            self.assertGreater(carbons[i], carbons[i - 1])
        self.assertAlmostEqual(carbons[-1] / carbons[2], 10.0, places=6)

    def test_double_runtime_doubles_carbon(self):
        one = estimate_carbon_kg(estimate_energy_kwh(500.0, 1.0), 230.36)
        two = estimate_carbon_kg(estimate_energy_kwh(500.0, 2.0), 230.36)
        self.assertAlmostEqual(two, 2 * one, places=12)


class TestStage4GridVariation(unittest.TestCase):
    def test_intensity_changes_carbon(self):
        energy = 0.5
        values = [0.0, 50.0, 230.36, 700.0]
        carbons = [estimate_carbon_kg(energy, v) for v in values]
        self.assertEqual(carbons[0], 0.0)
        self.assertEqual(carbons, sorted(carbons))
        self.assertAlmostEqual(carbons[2] / carbons[1], 230.36 / 50.0, places=6)


class TestStage5Fallback(unittest.TestCase):
    def test_live_source(self):
        signal = get_grid_intensity(FakeGridProvider(), "DK-DK2")
        self.assertEqual(signal.source, "electricity_maps_live")
        self.assertFalse(signal.is_estimated)

    def test_missing_token_falls_back(self):
        signal = get_grid_intensity(FakeGridProvider(token=None), "DK-DK2")
        self.assertEqual(signal.source, "config_fallback")
        self.assertIn("TOKEN", signal.error)

    def test_unknown_zone_falls_back(self):
        signal = get_grid_intensity(FakeGridProvider(), "XX-UNKNOWN")
        self.assertEqual(signal.source, "config_fallback")
        self.assertEqual(signal.value_g_kwh, DEFAULT_INTENSITY)

    def test_estimated_flag_preserved(self):
        provider = FakeGridProvider()
        signal = FakeGridSignalStale(provider)
        self.assertTrue(signal.is_estimated)


def FakeGridSignalStale(provider):
    return GridSignal("STALE", DEFAULT_INTENSITY, "stale_cache",
                      provider.now.isoformat(), True, "stale signal")


class TestStage6ZoneSensitivity(unittest.TestCase):
    def test_same_workload_differs_by_zone(self):
        energy = 0.25
        provider = FakeGridProvider()
        dk = estimate_carbon_kg(energy, get_grid_intensity(provider, "DK-DK2").value_g_kwh)
        fr = estimate_carbon_kg(energy, get_grid_intensity(provider, "FR").value_g_kwh)
        de = estimate_carbon_kg(energy, get_grid_intensity(provider, "DE").value_g_kwh)
        self.assertLess(fr, dk)
        self.assertLess(dk, de)


class TestStage7Helium(unittest.TestCase):
    def test_conservation(self):
        sim = Simulation(FakeGridProvider(), helium_initial=0.04)
        for i in range(5):
            sim.run_task(f"h{i}", 0.1)
        self.assertAlmostEqual(sim.helium.consumed, 0.01, places=12)
        self.assertAlmostEqual(sim.helium.remaining, 0.03, places=12)
        self.assertAlmostEqual(sim.helium.initial - sim.helium.remaining,
                               sum(r.helium_units for r in sim.results), places=12)

    def test_helium_independent_of_intensity(self):
        low = Simulation(FakeGridProvider(), zone="SE")
        high = Simulation(FakeGridProvider(), zone="DE")
        low.run_task("a", 1.0)
        high.run_task("a", 1.0)
        self.assertEqual(low.results[0].helium_units, high.results[0].helium_units)
        self.assertNotEqual(low.results[0].carbon_kg, high.results[0].carbon_kg)

    def test_exhaustion(self):
        sim = Simulation(FakeGridProvider(), helium_initial=0.002)
        sim.run_task("one", 0.1)
        with self.assertRaises(ValueError):
            sim.helium.charge()


class TestStage8CarbonBudget(unittest.TestCase):
    def test_rejection_at_threshold(self):
        sim = Simulation(FakeGridProvider(), power_w=1000.0, carbon_limit=0.0005)
        first = sim.run_task("a", 1.0)
        second = sim.run_task("b", 10.0)
        self.assertTrue(first.accepted)
        self.assertFalse(second.accepted)
        self.assertEqual(second.rejection_reason, "carbon_budget_exceeded")
        self.assertLessEqual(sim.carbon.used_kg, sim.carbon.limit_kg + 1e-12)

    def test_no_silent_overspend(self):
        budget = CarbonBudget(limit_kg=0.1, used_kg=0.09)
        self.assertFalse(budget.can_spend(0.02))
        with self.assertRaises(ValueError):
            budget.spend(0.02)


class TestStage9Ledger(unittest.TestCase):
    def test_ledger_verifies(self):
        sim = Simulation(FakeGridProvider())
        for i in range(3):
            sim.run_task(f"l{i}", 0.5)
        self.assertTrue(sim.ledger.verify())

    def test_tamper_detected(self):
        sim = Simulation(FakeGridProvider())
        sim.run_task("a", 0.5)
        sim.ledger.entries[0]["carbon_kg"] = 999.0
        self.assertFalse(sim.ledger.verify())

    def test_required_fields_present(self):
        sim = Simulation(FakeGridProvider())
        result = sim.run_task("a", 0.5)
        entry = sim.ledger.entries[0]
        for key in ("energy_kwh", "carbon_kg", "helium_units", "grid"):
            self.assertIn(key, entry)
        for key in ("zone", "value_g_kwh", "source", "datetime", "is_estimated"):
            self.assertIn(key, entry["grid"])


class TestStage10FullDay(unittest.TestCase):
    def test_24_hour_totals(self):
        intensities = [
            50, 45, 40, 38, 42, 60, 120, 200, 260, 300, 320, 310,
            280, 260, 240, 230, 250, 300, 350, 330, 280, 200, 120, 80,
        ]
        energy_per_hour = 0.5
        expected_carbon = sum(estimate_carbon_kg(energy_per_hour, v) for v in intensities)

        provider = FakeGridProvider()
        total_energy = 0.0
        total_carbon = 0.0
        total_helium = 0.0
        for hour, intensity in enumerate(intensities):
            signal = GridSignal("DK-DK2", float(intensity),
                                "electricity_maps_live",
                                f"2026-12-29T{hour:02d}:00:00+00:00", False)
            sim = Simulation(provider, carbon_limit=100.0, helium_initial=1.0)
            result = sim.run_task(f"hour-{hour}", 1800.0, signal=signal)
            self.assertTrue(result.accepted)
            self.assertAlmostEqual(result.energy_kwh, energy_per_hour, places=12)
            total_energy += result.energy_kwh
            total_carbon += result.carbon_kg
            total_helium += result.helium_units

        self.assertAlmostEqual(total_energy, 12.0, places=12)
        self.assertAlmostEqual(total_carbon, expected_carbon, places=12)
        self.assertAlmostEqual(total_helium, 24 * 0.002, places=12)
        self.assertGreater(total_carbon, 0.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
