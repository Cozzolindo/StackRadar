import os
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TIMEZONE = ZoneInfo("America/Sao_Paulo")


def data_dir():
    # Lido a cada chamada para que testes e containers possam sobrescrever via variável de ambiente.
    return Path(os.environ.get("STACKRADAR_DATA_DIR", PROJECT_ROOT / "data"))


def bronze_path(source):
    return data_dir()/"bronze"/source


def silver_path(table):
    return data_dir()/"silver"/table


def gold_path(table):
    return data_dir()/"gold"/table


def seed_path(name):
    # Dados de referência versionados (ex.: cotações); ficam no repositório, não na pasta de dados.
    return PROJECT_ROOT/"seeds"/name
