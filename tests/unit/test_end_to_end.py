import pytest
from src.integration.unified_orchestrator import UnifiedOrchestrator

@pytest.mark.asyncio
async def test_full_task_execution_reports_metrics():
    config = {
        "system": {"mode": "unified", "debug": True},
        "carbon": {"api_provider": "simulation"},
        "ray": {"enabled": False}
    }

    agent = UnifiedOrchestrator(config)
    await agent.initialize()

    task = {
        "id": "e2e_001",
        "type": "ml_inference",
        "priority": 5,
        "deferrable": True
    }

    result = await agent.execute_task(task)

    assert result.success is True
    assert result.task_id == "e2e_001"
    assert result.accuracy > 0
    assert result.energy_consumed >= 0
    assert result.carbon_emitted >= 0
    assert result.helium_used >= 0

    await agent.shutdown()
    assert agent.running is False
