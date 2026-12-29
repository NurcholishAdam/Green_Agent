import re
from pathlib import Path

path = Path("run_agent.py")
text = path.read_text(encoding="utf-8")

if "Grid signal" in text:
    print("Already patched.")
else:
    pattern = re.compile(r"^([ \t]*)config = AgentConfig\(\)\s*$", re.MULTILINE)
    match = pattern.search(text)

    if not match:
        raise SystemExit("Could not find config = AgentConfig()")

    indent = match.group(1)

    block = f'''
{indent}try:
{indent}    from src.integration.grid_context import get_grid_intensity
{indent}    _em_zone = getattr(config, "region", "DK-DK2")
{indent}    _em_fallback = getattr(config, "grid_intensity_gco2_per_kwh", 518.0)
{indent}    _em_grid = get_grid_intensity(_em_zone, _em_fallback)
{indent}    config.grid_intensity_gco2_per_kwh = _em_grid["value_g_kwh"]
{indent}    config._grid_source = _em_grid["source"]
{indent}    config._grid_signal_datetime = _em_grid["datetime"]
{indent}    config._grid_is_estimated = _em_grid["is_estimated"]
{indent}    config._grid_error = _em_grid.get("error")
{indent}    logger.info(
{indent}        f"[MAIN] Grid signal: zone={{_em_zone}} "
{indent}        f"intensity={{_em_grid['value_g_kwh']:.2f}} gCO2eq/kWh "
{indent}        f"source={{_em_grid['source']}}"
{indent}    )
{indent}except Exception as _em_exc:
{indent}    config._grid_source = "config_fallback"
{indent}    config._grid_error = str(_em_exc)
{indent}    logger.warning(f"[MAIN] Live grid data unavailable: {{_em_exc}}")
'''

    text = text[:match.end()] + block + text[match.end():]
    path.write_text(text, encoding="utf-8")
    print("Patched run_agent.py")
