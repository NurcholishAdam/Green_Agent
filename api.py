from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from datetime import datetime, timezone
import uuid
import asyncio

from run_agent import AgentConfig, ArchitectureCompliantGreenAgent

app = FastAPI(
    title="Green Agent API",
    version="1.0.0",
    description="HTTP interface for the Green Agent 12-layer decision workflow",
)

agent = ArchitectureCompliantGreenAgent(config=AgentConfig())
tasks = {}


class TaskRequest(BaseModel):
    task_id: str = ""
    description: str = ""
    priority: int = 1


def extract_result(result):
    """Convert the agent result into a JSON-safe dictionary."""
    if result is None:
        return {}

    if isinstance(result, dict):
        data = dict(result)
    else:
        data = {}
        for field in (
            "success", "action", "expert", "carbon", "helium",
            "time", "latency", "task_id", "decision", "result",
            "metrics", "details", "metadata",
        ):
            value = getattr(result, field, None)
            if value is not None:
                data[field] = value

    for key, value in list(data.items()):
        if isinstance(value, (set, tuple)):
            data[key] = list(value)
        elif hasattr(value, "model_dump"):
            data[key] = value.model_dump()
        elif hasattr(value, "dict") and callable(value.dict):
            data[key] = value.dict()

    return data


@app.get("/")
async def root():
    return {
        "service": "Green Agent",
        "status": "running",
        "workflow": "12-layer architecture",
        "docs": "/docs",
        "health": "/health",
        "healthz": "/healthz",
    }


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/healthz")
async def healthz():
    return {"status": "ready"}


@app.get("/version")
async def version():
    return {
        "name": "Green Agent",
        "version": "1.0.0",
        "agent": agent.config.agent_name,
    }


@app.post("/tasks")
async def create_task(request: TaskRequest):
    task_id = request.task_id or str(uuid.uuid4())

    task = {
        "id": task_id,
        "task_id": task_id,
        "description": request.description,
        "priority": request.priority,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        raw_result = await agent.process_task(task)
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Green Agent workflow failed: {exc}",
        )

    result = extract_result(raw_result)

    record = {
        "task_id": task_id,
        "description": request.description,
        "priority": request.priority,
        "status": "completed" if result.get("success") else "failed",
        "created_at": task["created_at"],
        "result": result,
    }

    tasks[task_id] = record
    return record


@app.get("/tasks/{task_id}")
async def get_task(task_id: str):
    if task_id not in tasks:
        raise HTTPException(status_code=404, detail="Task not found")

    return tasks[task_id]
