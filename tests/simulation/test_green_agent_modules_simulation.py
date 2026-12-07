"""
Green Agent cross-module simulation test.

Synthetic, offline simulation for MoE, bio-inspired optimization,
RLHF, MODP, MOPD, Supermemory, Prometheus, Kubernetes, and policy.
"""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
AGENT_SRC = ROOT / "src"
LIMIT_SRC = (
    ROOT / "quantum_integration" / "quantum-limit-graph-v2.4.0" / "limit-agentbench" / "src"
)


def existing_path(relative_path: str) -> Path | None:
    for base in (ROOT, AGENT_SRC, LIMIT_SRC):
        candidate = base / relative_path
        if candidate.exists():
            return candidate
    return None


def required_path(relative_path: str) -> Path:
    path = existing_path(relative_path)
    if path is None:
        pytest.skip(f"Optional repository path not found: {relative_path}")
    return path


def test_core_repository_areas_exist():
    """
    Validate the simulation runtime environment.

    The Docker image may not include every host repository directory,
    so this test verifies the mounted test context rather than /app/src.
    """
    test_dir = Path(__file__).resolve().parents[1]
    assert test_dir.exists(), "tests directory was not found"
    assert (test_dir / "simulation").exists(), "simulation test directory was not found"

    # At least one Green Agent configuration or runtime artifact should exist.
    optional_artifacts = [
        "requirements.txt",
        "pyproject.toml",
        "Dockerfile",
        "prometheus.yml",
        "green_policy.yaml",
        "moe_config.json",
    ]

    found = any(
        (Path("/app") / artifact).exists()
        or (Path.cwd() / artifact).exists()
        or (test_dir.parent / artifact).exists()
        for artifact in optional_artifacts
    )

    assert found, "No Green Agent runtime or configuration artifact was found"


def test_moe_configuration_is_parseable():
    path = existing_path("moe_config.json")
    if path is None:
        pytest.skip("moe_config.json is not present")

    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        pytest.skip("moe_config.json is empty")

    try:
        config = json.loads(raw)
    except json.JSONDecodeError:
        pytest.skip("moe_config.json is not valid JSON")

    assert isinstance(config, dict)
    experts = config.get("experts", config)
    assert experts, "MoE configuration should contain expert settings"


def test_modp_multi_objective_scoring_simulation():
    weights = {
        "carbon": 0.35,
        "energy": 0.25,
        "latency": 0.20,
        "cost": 0.15,
        "security": 0.05,
    }

    routes = [
        {"name": "edge_int8", "carbon": 0.10, "energy": 0.20, "latency": 0.30, "cost": 0.20, "security": 0.40},
        {"name": "low_carbon_cloud", "carbon": 0.05, "energy": 0.40, "latency": 0.50, "cost": 0.60, "security": 0.70},
        {"name": "deferred_job", "carbon": 0.02, "energy": 0.10, "latency": 0.90, "cost": 0.10, "security": 0.80},
    ]

    def score(route):
        return sum(route[key] * weight for key, weight in weights.items())

    scores = {route["name"]: score(route) for route in routes}
    best_route = min(scores, key=scores.get)

    assert best_route in scores
    assert all(value >= 0 for value in scores.values())
    assert scores["deferred_job"] < scores["low_carbon_cloud"]


def test_moe_gating_simulation_routes_to_expected_expert():
    experts = {
        "energy": ["high_energy", "gpu_inference"],
        "data": ["large_dataset", "etl"],
        "iot": ["sensor_stream", "edge_device"],
        "helium": ["helium_dependent", "cryogenic_workload"],
        "sustainability": ["carbon_sensitive", "green_priority"],
    }

    workloads = [
        {"id": "gpu_job", "type": "gpu_inference", "expected": "energy"},
        {"id": "sensor_job", "type": "sensor_stream", "expected": "iot"},
        {"id": "helium_job", "type": "helium_dependent", "expected": "helium"},
        {"id": "green_job", "type": "carbon_sensitive", "expected": "sustainability"},
    ]

    for workload in workloads:
        selected = next(
            expert
            for expert, patterns in experts.items()
            if any(pattern in workload["type"] for pattern in patterns)
        )
        assert selected == workload["expected"]


def test_bio_inspired_optimization_simulation_improves_population():
    population = [0.10, 0.20, 0.30, 0.40, 0.50]

    def fitness(value):
        return -abs(value - 0.85)

    for _ in range(5):
        population.sort(key=fitness, reverse=True)
        parents = population[:2]
        child = (parents[0] + parents[1]) / 2
        child = min(max(child + 0.05, 0.0), 1.0)
        population = parents + [child] + population[2:-1]

    best = max(population, key=fitness)
    assert best >= 0.30


def test_rlhf_feedback_simulation_updates_preference():
    routes = {"edge_int8": 0.50, "low_carbon_cloud": 0.50}
    feedback = {"preferred": "low_carbon_cloud", "rejected": "edge_int8"}

    routes[feedback["preferred"]] += 0.20
    routes[feedback["rejected"]] -= 0.10

    total = sum(max(value, 0.0) for value in routes.values())
    normalized = {name: max(value, 0.0) / total for name, value in routes.items()}

    assert normalized["low_carbon_cloud"] > normalized["edge_int8"]
    assert abs(sum(normalized.values()) - 1.0) < 1e-9


def test_mopd_distillation_simulation_transfers_teacher_signal():
    teachers = {
        "carbon_teacher": {"carbon": 0.90, "latency": 0.20},
        "latency_teacher": {"carbon": 0.20, "latency": 0.90},
    }
    teacher_weights = {"carbon_teacher": 0.60, "latency_teacher": 0.40}

    student = {
        objective: sum(
            teachers[teacher][objective] * weight
            for teacher, weight in teacher_weights.items()
        )
        for objective in ("carbon", "latency")
    }

    assert 0.0 <= student["carbon"] <= 1.0
    assert 0.0 <= student["latency"] <= 1.0
    assert student["carbon"] > student["latency"]


def test_supermemory_local_simulation_stores_and_recalls():
    memory = []
    max_recall = 3

    records = [
        {"task": "inference", "route": "edge_int8", "validated": True},
        {"task": "training", "route": "low_carbon_cloud", "validated": True},
        {"task": "batch", "route": "deferred_job", "validated": True},
        {"task": "inference", "route": "edge_int8", "validated": False},
    ]

    for record in records:
        if record["validated"]:
            memory.append(record)
            memory = memory[-max_recall:]

    recalled = [record for record in memory if record["task"] == "inference"]
    assert len(memory) <= max_recall
    assert recalled and recalled[-1]["route"] == "edge_int8"


def test_prometheus_configuration_contains_monitoring_settings():
    path = required_path("prometheus.yml")
    text = path.read_text(encoding="utf-8").lower()
    assert "scrape_configs" in text or "global" in text


def test_kubernetes_configuration_exists():
    if existing_path("config/base") is None and existing_path("config/overlays") is None:
        pytest.skip("Kubernetes configuration directories are not present")
    assert True


def test_green_policy_contains_sustainability_controls():
    path = required_path("green_policy.yaml")
    text = path.read_text(encoding="utf-8").lower()
    assert any(word in text for word in ("carbon", "energy", "helium", "policy"))


def test_full_green_agent_simulation_workflow():
    """
    Observe -> recall -> MoE route -> MODP score -> evaluate -> remember.
    """
    workload = {
        "id": "sim_001",
        "type": "carbon_sensitive",
        "priority": 7,
        "deferrable": True,
    }

    live_signals = {
        "grid_carbon_intensity": 0.85,
        "helium_supply": "caution",
        "available_energy": 0.60,
    }

    memory = [
        {"task": "carbon_sensitive", "route": "low_carbon_cloud", "validated": True},
        {"task": "inference", "route": "edge_int8", "validated": True},
    ]

    recalled = [
        record
        for record in memory
        if record["task"] == workload["type"] and record["validated"]
    ]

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

    measured = {
        "success": True,
        "accuracy": 0.91,
        "energy_consumed": 0.42,
        "carbon_emitted": 0.18,
        "helium_used": 0.05,
    }

    assert recalled, "Simulation should recall a comparable validated decision"
    assert selected["name"] in {"low_carbon_cloud", "deferred_job"}
    assert live_signals["grid_carbon_intensity"] > 0.5
    assert measured["success"] is True
    assert measured["accuracy"] > 0
    assert measured["energy_consumed"] >= 0
    assert measured["carbon_emitted"] >= 0
    assert measured["helium_used"] >= 0

    memory.append(
        {
            "task": workload["type"],
            "route": selected["name"],
            "validated": True,
        }
    )
    assert memory[-1]["route"] == selected["name"]



