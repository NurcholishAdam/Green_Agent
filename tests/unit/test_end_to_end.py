import pytest
from src.integration.unified_orchestrator import UnifiedGreenAgent

@pytest.mark.asyncio
async def test_full_task_execution_reports_metrics():
    config = {
        "system": {"mode": "unified", "debug": True},
        "carbon": {"api_provider": "simulation"},
        "ray": {"enabled": False}
    }

    agent = UnifiedGreenAgent(config)
    await agent.initialize()

    task = {
        "task_id": "e2e_001",
        "type": "ml_inference",
        "priority": 5,
        "deferrable": True, "source": "test", "authenticated": True
    }

    result = await agent.execute_task(task)

    assert result['status'] == 'completed'
    assert result['accuracy'] > 0
    assert result['accuracy'] > 0
    assert result['energy_used_joules'] >= 0
    assert result['carbon_kgco2e'] >= 0
    assert result['energy_kwh'] >= 0

    await agent.shutdown()
    assert agent.running is False
