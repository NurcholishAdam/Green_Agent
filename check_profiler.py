from pathlib import Path

path = Path("src/carbon/task_carbon_profiler.py")
text = path.read_text(encoding="utf-8")

if "carbon_intensity is not None" not in text:
    raise SystemExit("Expected formula block not found")

print("Profiler formula is present. No change needed.")
