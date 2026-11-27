"""Конфигурация и пути пайплайна."""
import os
from pathlib import Path
from types import SimpleNamespace

import yaml

ROOT = Path(__file__).resolve().parents[1]


def load_config(path=None) -> dict:
    path = Path(path or os.getenv("RECSYS_CONFIG", ROOT / "config.yaml"))
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def _writable_dir(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        return os.access(path, os.W_OK)
    except OSError:
        return False


def get_paths(cfg: dict | None = None) -> SimpleNamespace:
    """Все каталоги пайплайна. Если каталог отчётов недоступен для записи
    (например, bind-mount с чужими правами), отчёты пишутся в data_dir/reports."""
    cfg = cfg or load_config()
    data = Path(cfg["data"]["data_dir"])
    reports = Path(os.getenv("REPORTS_DIR") or cfg.get("reports", {}).get("dir", "reports"))
    if not _writable_dir(reports):
        reports = data / "reports"
        reports.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(
        data=data,
        raw=data / "raw",
        clean=data / "clean",
        enriched=data / "enriched",
        metrics=data / "metrics",
        stats=data / "stats",
        quarantine=Path(cfg["data"]["quarantine_dir"]),
        reports=reports,
    )
