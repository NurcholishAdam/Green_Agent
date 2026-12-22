import json
import os
import re
import subprocess
import sys

def output_path():
    for i, arg in enumerate(sys.argv):
        if arg == "--output" and i + 1 < len(sys.argv):
            return sys.argv[i + 1]
        if arg.startswith("--output="):
            return arg.split("=", 1)[1]
    return "results.json"

out = output_path()
cmd = [sys.executable, "run_agent.py"] + sys.argv[1:]

proc = subprocess.run(
    cmd,
    capture_output=True,
    text=True,
    encoding="utf-8",
    errors="replace",
    timeout=180,
)

sys.stdout.write(proc.stdout)
sys.stderr.write(proc.stderr)

if proc.returncode != 0:
    raise SystemExit(proc.returncode)

pattern = re.compile(
    r"Task .*? complete: success=(True|False), "
    r"action=([^,]+), expert=([^,]+), "
    r"carbon=([0-9.]+)kg, time=([0-9.]+)ms"
    r".*?Helium: ([0-9.]+) units",
    re.S,
)

tasks = []

for m in pattern.finditer(proc.stdout + "\n" + proc.stderr):
    tasks.append({
        "success": m.group(1) == "True",
        "action": m.group(2).strip(),
        "expert": m.group(3).strip(),
        "carbon_kg": float(m.group(4)),
        "time_ms": float(m.group(5)),
        "helium_units": float(m.group(6)),
    })

if not tasks:
    raise SystemExit("No task metrics found in agent output")

scenario = os.path.splitext(os.path.basename(out))[0]

result = {
    "scenario": scenario,
    "zone": os.environ.get("CARBON_DEMO_ZONE"),
    "helium_scarcity_level": os.environ.get("HELIUM_SCARCITY_LEVEL"),
    "tasks_completed": len(tasks),
    "success": all(t["success"] for t in tasks),
    "total_carbon_kg": round(sum(t["carbon_kg"] for t in tasks), 6),
    "total_helium_units": round(sum(t["helium_units"] for t in tasks), 4),
    "tasks": tasks,
}

with open(out, "w", encoding="utf-8") as f:
    json.dump(result, f, indent=2)

print(f"Wrote {out}")

