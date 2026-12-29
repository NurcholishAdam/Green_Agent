from pathlib import Path

path = Path("src/integration/green_agent_orchestrator.py")
text = path.read_text(encoding="utf-8")

marker = "        carbon_estimate = await self.task_profiler.estimate_energy("
insert = (
    "        live_grid_intensity = getattr(\n"
    "            self.config, \"grid_intensity_gco2_per_kwh\", None\n"
    "        )\n"
    "        if live_grid_intensity is not None:\n"
    "            carbon_intensity = float(live_grid_intensity)\n"
    "            fallback_reason = None\n"
    "\n"
)

if "live_grid_intensity" in text:
    print("Already patched.")
elif marker in text:
    text = text.replace(marker, insert + marker, 1)
    path.write_text(text, encoding="utf-8")
    print("Patched orchestrator with live grid intensity.")
else:
    print("Marker not found. Paste lines 1318-1325.")
