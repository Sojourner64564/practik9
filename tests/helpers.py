import os
from contextlib import contextmanager

import yaml

from pipeline.config import load_config


def make_cfg(tmp_path):
    """Конфиг, у которого все каталоги указывают во временную папку теста."""
    os.environ.pop("REPORTS_DIR", None)
    cfg = load_config()
    cfg["data"]["data_dir"] = str(tmp_path / "data")
    cfg["data"]["quarantine_dir"] = str(tmp_path / "quarantine")
    cfg["reports"] = {"dir": str(tmp_path / "reports")}
    return cfg


@contextmanager
def config_env(cfg, tmp_path):
    """Подменяет RECSYS_CONFIG (нужно колбэкам Airflow, которые сами читают конфиг)."""
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")
    old = os.environ.get("RECSYS_CONFIG")
    os.environ["RECSYS_CONFIG"] = str(path)
    try:
        yield path
    finally:
        if old is None:
            os.environ.pop("RECSYS_CONFIG", None)
        else:
            os.environ["RECSYS_CONFIG"] = old
