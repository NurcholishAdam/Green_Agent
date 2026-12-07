import pandas as pd
from pathlib import Path

DATA_DIR = Path(
    "quantum_integration/quantum-limit-graph-v2.4.0/"
    "limit-agentbench/src/enhancements/data"
)

def test_helium_realtime_file_exists():
    assert (DATA_DIR / "helium_realtime.csv").exists()

def test_extended_projection_file_exists():
    assert (DATA_DIR / "extended_projection.csv").exists()

def test_helium_realtime_has_timestamp_column():
    df = pd.read_csv(DATA_DIR / "helium_realtime.csv")
    assert "date" in df.columns

def test_helium_realtime_has_no_duplicate_timestamps():
    df = pd.read_csv(DATA_DIR / "helium_realtime.csv")
    if "date" in df.columns:
        assert not df["date"].duplicated().any()

