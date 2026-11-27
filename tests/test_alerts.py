import json

from pipeline.alerts import on_failure_callback, send_alert
from pipeline.observability import EmptyResultError
from tests.helpers import config_env, make_cfg


class _TI:
    task_id = "validate_and_quarantine"


def _alerts(cfg):
    path = f"{cfg['reports']['dir']}/alerts.jsonl"
    return [json.loads(line) for line in open(path, encoding="utf-8")]


def test_send_alert_writes_file(tmp_path):
    cfg = make_cfg(tmp_path)
    send_alert("task_failed", "msg", task="t", run_date="2026-01-01", cfg=cfg)
    rec = _alerts(cfg)[0]
    assert rec["kind"] == "task_failed" and rec["level"] == "ERROR" and rec["task"] == "t"


def test_failure_callback_distinguishes_empty_result(tmp_path):
    cfg = make_cfg(tmp_path)
    with config_env(cfg, tmp_path):
        on_failure_callback({"task_instance": _TI(), "exception": EmptyResultError("пусто"), "ds": "2026-01-01"})
        on_failure_callback({"task_instance": _TI(), "exception": RuntimeError("boom"), "ds": "2026-01-01"})
    kinds = [a["kind"] for a in _alerts(cfg)]
    assert kinds == ["empty_result", "task_failed"]
    # при падении формируется и отчёт
    assert (tmp_path / "reports" / "report_2026-01-01.html").exists()
