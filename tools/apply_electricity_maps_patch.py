import re
import sys
from pathlib import Path

runner = Path("run_agent.py")
text = runner.read_text(encoding="utf-8")

if "get_grid_intensity" in text:
    print("Runner already patched. Skipping.")
    sys.exit(0)

pattern = re.compile(
    r"^([ \t]*)config\s*=\s*json\.loads?\([^\n]*\)\s*$",
    re.MULTILINE,
)

match = pattern.search(text)

if not match:
    print("Could not find a single-line config = json.load(...) statement.")
    print("Inspect run_agent.py and apply the override manually.")
    sys.exit(1)

indent = match.group(1)

block = f'''
{indent}try:
{indent}    from src.integration.grid_context import get_grid_intensity
{indent}    _em_region = config.get("region", "DK-DK2")
{indent}    _em_grid = get_grid_intensity(
{indent}        zone=_em_region,
{indent}        fallback_g_kwh=config.get("grid_intensity_gco2_per_kwh", 518.0),
{indent}    )
{indent}    config["grid_intensity_gco2_per_kwh"] = _em_grid["value_g_kwh"]
{indent}    config["_grid_source"] = _em_grid["source"]
{indent}    config["_grid_signal_datetime"] = _em_grid["datetime"]
{indent}    config["_grid_is_estimated"] = _em_grid["is_estimated"]
{indent}    config["_grid_error"] = _em_grid.get("error")
{indent}except Exception as _em_exc:
{indent}    config["_grid_source"] = "config_fallback"
{indent}    config["_grid_error"] = str(_em_exc)
'''

patched = text[: match.end()] + block + text[match.end():]
runner.write_text(patched, encoding="utf-8")
print("Patched run_agent.py with live grid override.")
