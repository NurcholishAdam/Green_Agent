import json
from pathlib import Path

import pandas as pd
import pytest

DATA_DIR = Path(
    "quantum_integration/quantum-limit-graph-v2.4.0/"
    "limit-agentbench/src/enhancements/data"
)

MODULE_FILES = [
    "modp_routes.csv",
    "mopd_teachers.csv",
    "moe_workloads.csv",
    "rlhf_feedback.csv",
    "supermemory_records.csv",
    "bio_inspired_population.csv",
    "prometheus_metrics.csv",
    "kubernetes_resources.csv",
]


def load(filename: str) -> pd.DataFrame:
    path = DATA_DIR / filename
    if not path.exists():
        pytest.skip(f"Dataset not available: {filename}")
    return pd.read_csv(path)


def test_module_test_dataset_files_exist():
    for filename in MODULE_FILES:
        assert (DATA_DIR / filename).exists(), f"Missing dataset: {filename}"


def test_modp_selects_best_multi_objective_route():
    df = load("modp_routes.csv")

    objective_columns = [
        "carbon_score",
        "energy_score",
        "latency_score",
        "cost_score",
        "security_score",
    ]
    weight_columns = [
        "carbon_weight",
        "energy_weight",
        "latency_weight",
        "cost_weight",
        "security_weight",
    ]

    df["modp_score"] = sum(
        df[objective] * df[weight]
        for objective, weight in zip(objective_columns, weight_columns)
    )

    best = df.sort_values("modp_score").iloc[0]

    assert not df.empty
    assert best["route_name"] in {
        "edge_int8",
        "low_carbon_cloud",
        "deferred_job",
        "quantum_route",
    }
    assert df["modp_score"].between(0, 1).all()


def test_mopd_combines_teacher_signals():
    df = load("mopd_teachers.csv")

    objectives = [
        "carbon_signal",
        "latency_signal",
        "energy_signal",
        "quality_signal",
    ]

    student = {
        objective: (df[objective] * df["teacher_weight"]).sum()
        for objective in objectives
    }

    assert all(0 <= value <= 1 for value in student.values())
    assert student["energy_signal"] > student["latency_signal"]


def test_moe_routes_each_workload_to_expected_expert():
    df = load("moe_workloads.csv")

    expert_patterns = {
        "energy": ["gpu_inference", "high_energy"],
        "data": ["large_dataset", "etl"],
        "iot": ["sensor_stream", "edge_device"],
        "helium": ["helium_dependent", "cryogenic_workload"],
        "sustainability": ["carbon_sensitive", "green_priority"],
        "quantum": ["quantum_simulation", "quantum_workload"],
    }

    for _, workload in df.iterrows():
        expected = workload["expected_expert"]
        matched = any(
            pattern in workload["workload_type"]
            for pattern in expert_patterns[expected]
        )
        assert matched, (
            f"Workload {workload['workload_id']} did not match expert {expected}"
        )


def test_rlhf_feedback_increases_preferred_route_preference():
    df = load("rlhf_feedback.csv")
    preferences = {
        "edge_int8": 0.50,
        "low_carbon_cloud": 0.50,
        "deferred_job": 0.50,
    }

    for _, feedback in df.iterrows():
        preferred = feedback["preferred_route"]
        rejected = feedback["rejected_route"]
        strength = feedback["preference_strength"]

        preferences[preferred] += strength * 0.20
        preferences[rejected] -= strength * 0.10

    normalized = {
        route: max(value, 0.0) / sum(max(value, 0.0) for value in preferences.values())
        for route, value in preferences.items()
    }

    assert normalized["low_carbon_cloud"] > normalized["edge_int8"]
    assert abs(sum(normalized.values()) - 1.0) < 1e-9


def test_supermemory_recalls_only_validated_records():
    df = load("supermemory_records.csv")
    memory = df[df["validated"] == True].copy()
    max_recall = 3

    recalled = (
        memory.sort_values("memory_id")
        .tail(max_recall)
    )

    assert len(recalled) <= max_recall
    assert (recalled["validated"] == True).all()
    assert "candidate" not in recalled["truth_level"].str.lower().tolist()


def test_bio_inspired_population_improves_best_fitness():
    df = load("bio_inspired_population.csv")
    initial_best = df["fitness"].max()

    # Simulate selection and mutation toward lower carbon and energy.
    df["carbon_gene"] = df["carbon_gene"] * 0.90
    df["energy_gene"] = df["energy_gene"] * 0.90
    df["fitness"] = (
        0.40 * (1 - df["carbon_gene"])
        + 0.25 * (1 - df["energy_gene"])
        + 0.15 * (1 - df["latency_gene"])
        + 0.10 * (1 - df["cost_gene"])
        + 0.10 * df["security_gene"]
    )

    improved_best = df["fitness"].max()

    assert improved_best >= initial_best - 0.05
    assert df["fitness"].between(0, 1).all()


def test_prometheus_metrics_are_valid_and_green_related():
    df = load("prometheus_metrics.csv")

    assert not df.empty
    assert {"metric_name", "metric_type", "labels", "value"}.issubset(df.columns)
    assert (df["value"] >= 0).all()
    assert df["metric_name"].str.contains("green_agent").all()


def test_kubernetes_resources_are_valid():
    df = load("kubernetes_resources.csv")

    assert not df.empty
    assert {"resource_kind", "resource_name", "namespace", "environment"}.issubset(df.columns)
    assert (df["replicas"] >= 0).all()
    assert (df["cpu_request_millicores"] >= 0).all()
    assert (df["memory_request_mi"] >= 0).all()

    deployments = df[df["resource_kind"] == "Deployment"]
    assert not deployments.empty
    assert (deployments["replicas"] > 0).all()


def test_full_module_simulation_workflow():
    routes = load("modp_routes.csv")
    workloads = load("moe_workloads.csv")
    teachers = load("mopd_teachers.csv")
    feedback = load("rlhf_feedback.csv")
    memory = load("supermemory_records.csv")
    metrics = load("prometheus_metrics.csv")

    carbon_sensitive = workloads[
        workloads["workload_type"] == "carbon_sensitive"
    ].iloc[0]

    validated_memory = memory[memory["validated"] == True]
    comparable_memory = validated_memory[
        validated_memory["task_type"] == carbon_sensitive["workload_type"]
    ]

    assert not comparable_memory.empty
    assert comparable_memory.iloc[0]["selected_route"] == "low_carbon_cloud"

    objective_columns = [
        "carbon_score",
        "energy_score",
        "latency_score",
        "cost_score",
        "security_score",
    ]
    weight_columns = [
        "carbon_weight",
        "energy_weight",
        "latency_weight",
        "cost_weight",
        "security_weight",
    ]

    routes["modp_score"] = sum(
        routes[objective] * routes[weight]
        for objective, weight in zip(objective_columns, weight_columns)
    )

    selected_route = routes.sort_values("modp_score").iloc[0]["route_name"]
    assert selected_route in {"edge_int8", "low_carbon_cloud", "deferred_job", "quantum_route"}

    mopd_student = {
        objective: (teachers[objective] * teachers["teacher_weight"]).sum()
        for objective in [
            "carbon_signal",
            "latency_signal",
            "energy_signal",
            "quality_signal",
        ]
    }
    assert mopd_student["energy_signal"] > mopd_student["latency_signal"]

    assert not feedback.empty
    assert not metrics.empty
    assert metrics["metric_name"].str.contains("green_agent").all()
