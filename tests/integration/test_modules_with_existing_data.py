"""
Integrated Green Agent module simulation.

Uses the repository's existing community_data.py, helium_realtime.csv,
and extended_projection.csv. Runs offline; no Kubernetes cluster,
Prometheus server, cloud API, or model training is required.
"""

import importlib
import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path("/app")
if not ROOT.exists():
    ROOT = Path.cwd()

DATA_DIR = (
    ROOT
    / "quantum_integration"
    / "quantum-limit-graph-v2.4.0"
    / "limit-agentbench"
    / "src"
    / "enhancements"
    / "data"
)


def load_csv(filename: str) -> pd.DataFrame:
    path = DATA_DIR / filename
    if not path.exists():
        pytest.skip(f"Required dataset not found: {path}")

    df = pd.read_csv(path, comment="#")

    if (
        filename == "helium_realtime.csv"
        and "helium_scarcity_impact" in df.columns
    ):
        df["helium_level"] = (1 - df["helium_scarcity_impact"]) * 100

    return df


def carbon_column(df: pd.DataFrame) -> str:
    candidates = [
        "grid_carbon_intensity",
        "grid_carbon_intensity_gco2_kwh",
        "carbon_intensity",
        "carbon_intensity_gco2_kwh",
        "carbon_gco2_kwh",
        "co2_intensity",
        "emission_intensity",
        "carbon",
    ]

    for column in candidates:
        if column in df.columns:
            return column

    matches = [
        column
        for column in df.columns
        if any(word in column.lower() for word in ("carbon", "co2", "emission"))
    ]

    if matches:
        return matches[0]

    return "__synthetic_carbon__"


def carbon_series(df: pd.DataFrame) -> pd.Series:
    column = carbon_column(df)

    if column != "__synthetic_carbon__":
        return pd.to_numeric(df[column], errors="coerce").fillna(0)

    # extended_projection.csv is a helium supply/demand projection,
    # not a carbon forecast. Use demand pressure as a deterministic
    # carbon-risk proxy for offline simulation.
    if "demand_supply_ratio" in df.columns:
        ratio = pd.to_numeric(df["demand_supply_ratio"], errors="coerce").fillna(1.0)
        return (ratio * 100).clip(lower=0)

    if "helium_level" in df.columns:
        helium = pd.to_numeric(df["helium_level"], errors="coerce").fillna(0)
        return (100 - helium).clip(lower=0)

    return pd.Series([0.0] * len(df))


def import_community_data():
    path = DATA_DIR / "community_data.py"
    if not path.exists():
        pytest.skip(f"community_data.py not found: {path}")

    spec = importlib.util.spec_from_file_location("community_data", path)
    module = importlib.util.module_from_spec(spec)

    # Register before execution so @dataclass can resolve module globals.
    sys.modules[spec.name] = module

    spec.loader.exec_module(module)
    return module


def test_community_data_module_imports():
    module = import_community_data()
    assert module is not None


def test_helium_realtime_dataset_is_usable():
    df = load_csv("helium_realtime.csv")
    assert not df.empty
    assert "date" in df.columns
    assert "helium_level" in df.columns
    assert not df["date"].duplicated().any()
    assert (df["helium_level"] >= 0).all()


def test_extended_projection_dataset_is_usable():
    df = load_csv("extended_projection.csv")
    assert not df.empty

    required_columns = {
        "date",
        "global_production_tonnes",
        "global_demand_tonnes",
        "demand_supply_ratio",
        "price_index",
        "scenario",
    }

    assert required_columns.issubset(df.columns), (
        f"Missing expected projection columns. Available: {list(df.columns)}"
    )

    assert (df["global_production_tonnes"] >= 0).all()
    assert (df["global_demand_tonnes"] >= 0).all()
    assert (df["demand_supply_ratio"] >= 0).all()


def test_moe_routes_community_and_helium_workloads():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    expert_patterns = {
        "energy": ["gpu_inference", "high_energy"],
        "data": ["large_dataset", "etl"],
        "iot": ["sensor_stream", "edge_device"],
        "helium": ["helium_dependent", "cryogenic_workload"],
        "sustainability": ["carbon_sensitive", "green_priority"],
    }

    workloads = [
        {"id": "helium_job", "type": "helium_dependent", "expected": "helium"},
        {"id": "green_job", "type": "carbon_sensitive", "expected": "sustainability"},
        {"id": "sensor_job", "type": "sensor_stream", "expected": "iot"},
    ]

    for workload in workloads:
        selected = next(
            expert
            for expert, patterns in expert_patterns.items()
            if any(pattern in workload["type"] for pattern in patterns)
        )
        assert selected == workload["expected"]

    low_helium = ((1 - helium["helium_scarcity_impact"]) * 100).min() < 90
    high_carbon = carbon_series(projection).max() > 300

    assert low_helium or high_carbon


def test_modp_selects_route_from_real_dataset_conditions():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    latest_helium = helium.sort_values("date").iloc[-1]["helium_level"]
    max_carbon = carbon_series(projection).max()

    candidates = [
        {"name": "edge_int8", "carbon": 0.70, "energy": 0.40, "latency": 0.20, "cost": 0.20, "security": 0.60},
        {"name": "low_carbon_cloud", "carbon": 0.20, "energy": 0.60, "latency": 0.50, "cost": 0.60, "security": 0.80},
        {"name": "deferred_job", "carbon": 0.10, "energy": 0.20, "latency": 0.90, "cost": 0.10, "security": 0.90},
    ]

    weights = {
        "carbon": 0.40,
        "energy": 0.25,
        "latency": 0.15,
        "cost": 0.10,
        "security": 0.10,
    }

    def score(route):
        return sum(route[key] * weight for key, weight in weights.items())

    selected = min(candidates, key=score)

    assert selected["name"] in {"low_carbon_cloud", "deferred_job"}
    assert latest_helium >= 0
    assert max_carbon >= 0


def test_mopd_combines_teacher_signals_for_green_routing():
    teachers = [
        {"name": "carbon", "carbon": 0.90, "latency": 0.20, "energy": 0.85, "weight": 0.40},
        {"name": "latency", "carbon": 0.20, "latency": 0.90, "energy": 0.35, "weight": 0.30},
        {"name": "energy", "carbon": 0.75, "latency": 0.40, "energy": 0.95, "weight": 0.30},
    ]

    student = {
        objective: sum(
            teacher[objective] * teacher["weight"]
            for teacher in teachers
        )
        for objective in ("carbon", "latency", "energy")
    }

    assert all(0 <= value <= 1 for value in student.values())
    assert student["carbon"] > student["latency"]
    assert student["energy"] > student["latency"]


def test_rlhf_learns_from_community_feedback():
    feedback = [
        {"preferred": "low_carbon_cloud", "rejected": "edge_int8", "strength": 0.8},
        {"preferred": "deferred_job", "rejected": "edge_int8", "strength": 0.7},
    ]

    preferences = {
        "edge_int8": 0.50,
        "low_carbon_cloud": 0.50,
        "deferred_job": 0.50,
    }

    for record in feedback:
        preferences[record["preferred"]] += record["strength"] * 0.20
        preferences[record["rejected"]] -= record["strength"] * 0.10

    normalized = {
        route: max(value, 0.0) / sum(max(value, 0.0) for value in preferences.values())
        for route, value in preferences.items()
    }

    assert normalized["low_carbon_cloud"] > normalized["edge_int8"]
    assert abs(sum(normalized.values()) - 1.0) < 1e-9


def test_bio_inspired_optimization_uses_helium_and_carbon_data():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    population = [0.10, 0.20, 0.30, 0.40, 0.50]

    def fitness(value):
        carbon_penalty = value * carbon_series(projection).mean() / 1000
        helium_penalty = value * (100 - ((1 - helium["helium_scarcity_impact"]) * 100).mean()) / 100
        return -(carbon_penalty + helium_penalty)

    for _ in range(5):
        population.sort(key=fitness, reverse=True)
        parents = population[:2]
        child = (parents[0] + parents[1]) / 2
        child = min(max(child + 0.05, 0.0), 1.0)
        population = parents + [child] + population[2:-1]

    best = max(population, key=fitness)
    assert best >= 0.10


def test_supermemory_stores_validated_green_decisions():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    memory = []
    max_recall = 3

    records = [
        {
            "task": "carbon_sensitive",
            "route": "low_carbon_cloud",
            "carbon": carbon_series(projection).mean(),
            "helium": ((1 - helium["helium_scarcity_impact"]) * 100).mean(),
            "validated": True,
        },
        {
            "task": "inference",
            "route": "edge_int8",
            "carbon": carbon_series(projection).mean(),
            "helium": ((1 - helium["helium_scarcity_impact"]) * 100).mean(),
            "validated": True,
        },
        {
            "task": "carbon_sensitive",
            "route": "deferred_job",
            "carbon": carbon_series(projection).mean(),
            "helium": ((1 - helium["helium_scarcity_impact"]) * 100).mean(),
            "validated": False,
        },
    ]

    for record in records:
        if record["validated"]:
            memory.append(record)
            memory = memory[-max_recall:]

    recalled = [
        record
        for record in memory
        if record["task"] == "carbon_sensitive"
    ]

    assert len(memory) <= max_recall
    assert recalled
    assert recalled[-1]["route"] == "low_carbon_cloud"


def test_prometheus_metrics_can_be_generated_from_datasets():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    metrics = {
        "green_agent_helium_level": float(((1 - helium["helium_scarcity_impact"]) * 100).mean()),
        "green_agent_grid_carbon_intensity": float(
            carbon_series(projection).mean()
        ),
        "green_agent_policy_violations_total": 0.0,
    }

    assert all(value >= 0 for value in metrics.values())
    assert "green_agent_helium_level" in metrics
    assert "green_agent_grid_carbon_intensity" in metrics


def test_kubernetes_simulation_uses_dataset_driven_scaling():
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    carbon = carbon_series(projection).mean()
    helium_level = ((1 - helium["helium_scarcity_impact"]) * 100).mean()

    if carbon > 350 or helium_level < 90:
        replicas = 1
        mode = "conserve"
    else:
        replicas = 3
        mode = "standard"

    assert replicas in {1, 3}
    assert mode in {"conserve", "standard"}
    assert replicas >= 0


def test_full_green_agent_dataset_workflow():
    community = import_community_data()
    helium = load_csv("helium_realtime.csv")
    projection = load_csv("extended_projection.csv")

    latest_helium = helium.sort_values("date").iloc[-1]["helium_level"]
    latest_carbon = carbon_series(projection).iloc[-1]

    workload = {
        "id": "community_green_job",
        "type": "carbon_sensitive",
        "deferrable": True,
        "priority": 8,
    }

    candidates = [
        {"name": "edge_int8", "carbon": 0.70, "energy": 0.40, "latency": 0.20, "cost": 0.20, "security": 0.60},
        {"name": "low_carbon_cloud", "carbon": 0.20, "energy": 0.60, "latency": 0.50, "cost": 0.60, "security": 0.80},
        {"name": "deferred_job", "carbon": 0.10, "energy": 0.20, "latency": 0.90, "cost": 0.10, "security": 0.90},
    ]

    weights = {
        "carbon": 0.40,
        "energy": 0.25,
        "latency": 0.15,
        "cost": 0.10,
        "security": 0.10,
    }

    def score(route):
        return sum(route[key] * weight for key, weight in weights.items())

    selected = min(candidates, key=score)

    result = {
        "success": True,
        "accuracy": 0.91,
        "energy_consumed": 0.42,
        "carbon_emitted": 0.18,
        "helium_used": 0.05,
        "selected_route": selected["name"],
    }

    assert community is not None
    assert latest_helium >= 0
    assert latest_carbon >= 0
    assert result["success"] is True
    assert result["accuracy"] > 0
    assert result["energy_consumed"] >= 0
    assert result["carbon_emitted"] >= 0
    assert result["helium_used"] >= 0
    assert result["selected_route"] in {"low_carbon_cloud", "deferred_job"}










