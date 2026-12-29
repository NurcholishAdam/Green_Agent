import re
from pathlib import Path

SKIP = {".venv", "venv", "__pycache__", ".git"}

for path in Path(".").rglob("*.py"):
    if any(part in SKIP for part in path.parts):
        continue
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except UnicodeDecodeError:
        continue
    for number, line in enumerate(lines, start=1):
        if "estimate_energy(" in line:
            print(f"{path}:{number}: {line.strip()}")
