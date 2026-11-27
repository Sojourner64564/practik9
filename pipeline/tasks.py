"""Функции задач DAG. Логика здесь, а dags/daily.py описывает только порядок."""
import os

import pandas as pd

from pipeline.alerts import send_alert
from pipeline.config import get_paths, load_config
from pipeline.data import collect
from pipeline.enrich import enrich
from pipeline.load import load_metrics
from pipeline.observability import (
    ensure_not_empty,
    latest_by_task,
    log_event,
    read_stats,
    reset_stats,
    track_task,
)
from pipeline.report import build_report
from pipeline.schemas import validate_and_quarantine


def _min_rows(cfg):
    return cfg.get("alerts", {}).get("min_rows", 1)


def collect_task(run_date, cfg=None, fault=None):
    cfg = cfg or load_config()
    reset_stats(run_date, cfg)  # новый прогон - чистые метрики
    with track_task("collect_data", run_date, cfg) as t:
        info = collect(cfg, fault=fault if fault is not None else os.getenv("FAULT", "none"))
        t.rows_out = info["rows"]
        if info["rows"] == 0:
            log_event("source_returned_no_rows", level="WARNING", task="collect_data", run_date=run_date)


def validate_task(run_date, cfg=None):
    cfg = cfg or load_config()
    paths = get_paths(cfg)
    with track_task("validate_and_quarantine", run_date, cfg) as t:
        df = pd.read_csv(paths.raw / "ratings.csv")
        t.rows_in = len(df)
        clean = validate_and_quarantine(df, paths.quarantine)
        t.rows_out = len(clean)
        t.extra["quarantined"] = len(df) - len(clean)
        paths.clean.mkdir(parents=True, exist_ok=True)
        clean.to_csv(paths.clean / "ratings.csv", index=False)

        share = t.extra["quarantined"] / len(df)
        limit = cfg.get("alerts", {}).get("max_quarantine_share", 1.0)
        if share > limit:
            send_alert(
                "high_quarantine_rate",
                f"В карантине {t.extra['quarantined']} из {len(df)} строк ({share:.1%}), порог {limit:.1%}",
                task="validate_and_quarantine", run_date=run_date, level="WARNING", cfg=cfg,
            )


def enrich_task(run_date, cfg=None):
    cfg = cfg or load_config()
    paths = get_paths(cfg)
    with track_task("enrich_data", run_date, cfg) as t:
        ratings = pd.read_csv(paths.clean / "ratings.csv")
        items = pd.read_csv(paths.raw / "items.csv")
        t.rows_in = len(ratings)
        enriched, info = enrich(ratings, items)
        ensure_not_empty(len(enriched), "enrich_data", _min_rows(cfg))
        paths.enriched.mkdir(parents=True, exist_ok=True)
        enriched.to_csv(paths.enriched / "ratings.csv", index=False)
        t.rows_out = len(enriched)
        t.extra.update(info)


def load_task(run_date, cfg=None):
    cfg = cfg or load_config()
    paths = get_paths(cfg)
    previous = latest_by_task(read_stats(run_date, cfg))
    with track_task("load_to_db", run_date, cfg) as t:
        result = load_metrics(str(paths.metrics / f"{run_date}.json"), run_date, previous)
        t.rows_in = result["rows"]
        t.rows_out = result["rows"]
        t.extra["table_total"] = result["total"]
        log_event("db_loaded", task="load_to_db", run_date=run_date, **result)


def report_task(run_date, cfg=None):
    cfg = cfg or load_config()
    with track_task("build_report", run_date, cfg) as t:
        t.rows_in = len(read_stats(run_date, cfg))
        out = build_report(run_date, cfg)
        t.rows_out = 1
        log_event("report_built", task="build_report", run_date=run_date, path=str(out))
