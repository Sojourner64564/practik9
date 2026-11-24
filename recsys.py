#!/usr/bin/env python
"""CLI: обучение моделей, оценка и сохранение метрик в JSON."""
import argparse
import json
from pathlib import Path

import pandas as pd

from pipeline.config import load_config
from pipeline.data import train_test_split
from pipeline.evaluate import evaluate_model
from pipeline.models import build_models


def run(ratings: pd.DataFrame, items: pd.DataFrame, cfg: dict) -> dict:
    ev = cfg["evaluation"]
    train, test = train_test_split(ratings, ev["test_frac"], ev["seed"])
    metrics = {}
    for name, model in build_models(cfg).items():
        model.fit(train, items)
        metrics[name] = evaluate_model(model, test, ev["ks"], ev["relevant_threshold"])
        print(f"[{name}] ndcg@{ev['ks'][0]} = {metrics[name]['ndcg'][str(ev['ks'][0])]}")
    return metrics


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ratings", required=True)
    p.add_argument("--items", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--config", default=None)
    a = p.parse_args()

    cfg = load_config(a.config)
    ratings = pd.read_csv(a.ratings)
    if ratings.empty:
        raise SystemExit("Пустой файл с рейтингами")
    metrics = run(ratings, pd.read_csv(a.items), cfg)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"Метрики сохранены в {a.out}")


if __name__ == "__main__":
    main()
