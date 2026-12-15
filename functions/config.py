import os
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TIMEZONE = ZoneInfo("America/Sao_Paulo")


def data_dir():
    # Read on every call so tests and containers can override it via env var.
    return Path(os.environ.get("PYJOBDATA_DATA_DIR", PROJECT_ROOT / "data"))


def bronze_path(source):
    return data_dir()/"bronze"/source


def silver_path(table):
    return data_dir()/"silver"/table


def gold_path(table):
    return data_dir()/"gold"/table


def seed_path(name):
    # Versioned reference data (e.g. FX rates); lives in the repo, not in the data dir.
    return PROJECT_ROOT/"seeds"/name
