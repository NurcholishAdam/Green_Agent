from pathlib import Path

path = Path("run_agent.py")
text = path.read_text(encoding="utf-8")

old = "await profiler.estimate_energy(task)"
new = (
    "await profiler.estimate_energy(\n"
    "                task,\n"
    "                carbon_intensity=getattr(\n"
    "                    self.config,\n"
    "                    'grid_intensity_gco2_per_kwh',\n"
    "                    518.0,\n"
    "                ),\n"
    "            )"
)

if new in text or "carbon_intensity=getattr" in text:
    print("Already patched.")
elif old in text:
    path.write_text(text.replace(old, new), encoding="utf-8")
    print("Patched estimate_energy call.")
else:
    print("Exact call not found. Run scan_carbon_callers.py first.")
