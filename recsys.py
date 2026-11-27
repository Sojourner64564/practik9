#!/usr/bin/env python
"""CLI: обучение моделей, оценка и сохранение метрик в JSON (+ метрики задачи и JSON-логи)."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pipeline.config import load_config
from pipeline.data import train_test_split
from pipeline.evaluate import evaluate_model
from pipeline.load import flatten_metrics
from pipeline.models import build_models
from pipeline.observability import ensure_not_empty, log_event, track_task


def run(ratings: pd.DataFrame, items: pd.DataFrame, cfg: dict) -> dict:
    ev = cfg["evaluation"]
    train, test = train_test_split(ratings, ev["test_frac"], ev["seed"])
    metrics = {}
    for name, model in build_models(cfg).items():
        model.fit(train, items)
        metrics[name] = evaluate_model(model, test, ev["ks"], ev["relevant_threshold"])
        first_k = str(ev["ks"][0])
        log_event("model_evaluated", model=name, **{f"ndcg@{first_k}": metrics[name]["ndcg"][first_k]})
    return metrics


def train(ratings_path, items_path, out_path, run_date, cfg=None) -> dict:
    cfg = cfg or load_config()
    with track_task("train_models", run_date, cfg) as t:
        ratings = pd.read_csv(ratings_path)
        t.rows_in = len(ratings)
        ensure_not_empty(len(ratings), "train_models", cfg.get("alerts", {}).get("min_rows", 1))
        metrics = run(ratings, pd.read_csv(items_path), cfg)
        Path(out_path).parent.mkdir(parents=True, exist_ok=True)
        Path(out_path).write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        t.rows_out = len(flatten_metrics(metrics, run_date))
        log_event("metrics_saved", task="train_models", path=str(out_path))
    return metrics


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ratings", required=True)
    p.add_argument("--items", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--config", default=None)
    p.add_argument("--run-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    a = p.parse_args()
    train(a.ratings, a.items, a.out, a.run_date, load_config(a.config))


if __name__ == "__main__":
    main()
