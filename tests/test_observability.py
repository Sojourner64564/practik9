import contextlib
import io
import json

import pytest

from pipeline.observability import (
    EmptyResultError,
    ensure_not_empty,
    latest_by_task,
    log_event,
    read_stats,
    track_task,
)
from tests.helpers import make_cfg


def test_log_event_is_json():
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        log_event("hello", task="x", rows_in=3)
    rec = json.loads(buf.getvalue().strip())
    assert rec["event"] == "hello" and rec["task"] == "x" and rec["rows_in"] == 3
    assert rec["level"] == "INFO" and "ts" in rec


def test_track_task_success(tmp_path):
    cfg = make_cfg(tmp_path)
    with track_task("t1", "2026-01-01", cfg) as t:
        t.rows_in, t.rows_out = 10, 8
        t.extra["quarantined"] = 2
    rec = read_stats("2026-01-01", cfg)[0]
    assert rec["status"] == "success" and rec["rows_in"] == 10 and rec["rows_out"] == 8
    assert rec["quarantined"] == 2 and rec["duration_sec"] >= 0


def test_track_task_failure_is_recorded_and_reraised(tmp_path):
    cfg = make_cfg(tmp_path)
    with pytest.raises(RuntimeError):
        with track_task("t2", "2026-01-01", cfg) as t:
            t.rows_in = 5
            raise RuntimeError("boom")
    rec = latest_by_task(read_stats("2026-01-01", cfg))["t2"]
    assert rec["status"] == "failed" and "RuntimeError: boom" in rec["error"]


def test_ensure_not_empty():
    ensure_not_empty(1, "stage")
    with pytest.raises(EmptyResultError):
        ensure_not_empty(0, "stage")
