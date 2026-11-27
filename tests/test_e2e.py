import json

import pandas as pd
import pytest

from pipeline.observability import EmptyResultError, latest_by_task, read_stats
from pipeline.tasks import collect_task, enrich_task, report_task, validate_task
from recsys import train
from tests.helpers import make_cfg

DAY = "2026-01-01"


def _run_until_train(cfg, fault="none"):
    collect_task(DAY, cfg, fault)
    validate_task(DAY, cfg)
    enrich_task(DAY, cfg)
    d = cfg["data"]["data_dir"]
    train(f"{d}/enriched/ratings.csv", f"{d}/raw/items.csv", f"{d}/metrics/{DAY}.json", DAY, cfg)


def test_happy_path_rows_and_report(tmp_path):
    cfg = make_cfg(tmp_path)
    _run_until_train(cfg)
    report_task(DAY, cfg)
    s = latest_by_task(read_stats(DAY, cfg))
    assert s["collect_data"]["rows_out"] == s["validate_and_quarantine"]["rows_in"]
    assert s["validate_and_quarantine"]["rows_out"] == s["enrich_data"]["rows_in"]
    assert s["enrich_data"]["rows_out"] == s["enrich_data"]["rows_in"]
    assert s["train_models"]["rows_out"] == 27  # 3 модели x 3 метрики x 3 значения k
    assert all(r["duration_sec"] >= 0 for r in s.values())
    html = (tmp_path / "reports" / f"report_{DAY}.html").read_text(encoding="utf-8")
    assert "enrich_data" in html and "ndcg@3" in html and "Прогон не завершён" in html  # нет load_to_db (БД нет)
    assert (tmp_path / "reports" / "index.html").exists()


def test_bad_range_goes_to_quarantine_with_warning(tmp_path):
    cfg = make_cfg(tmp_path)
    _run_until_train(cfg, "bad_range")
    s = latest_by_task(read_stats(DAY, cfg))
    assert s["validate_and_quarantine"]["quarantined"] == 3
    assert s["enrich_data"]["rows_in"] == s["collect_data"]["rows_out"] - 3
    alerts = [json.loads(x) for x in open(tmp_path / "reports" / "alerts.jsonl", encoding="utf-8")]
    assert alerts[0]["kind"] == "high_quarantine_rate" and alerts[0]["level"] == "WARNING"
    assert len(list((tmp_path / "quarantine").glob("*.csv"))) == 1


def test_empty_input_fails_with_empty_result(tmp_path):
    cfg = make_cfg(tmp_path)
    collect_task(DAY, cfg, "empty")
    with pytest.raises(EmptyResultError):
        validate_task(DAY, cfg)
    assert latest_by_task(read_stats(DAY, cfg))["validate_and_quarantine"]["status"] == "failed"


@pytest.mark.parametrize("fault", ["bad_types", "missing_column"])
def test_schema_faults_fail_validation(tmp_path, fault):
    cfg = make_cfg(tmp_path)
    collect_task(DAY, cfg, fault)
    with pytest.raises(Exception):
        validate_task(DAY, cfg)
    assert latest_by_task(read_stats(DAY, cfg))["validate_and_quarantine"]["status"] == "failed"
