"""Наблюдаемость: структурированные (JSON) логи и метрики задач
(rows_in, rows_out, длительность, статус)."""
import json
import logging
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pipeline.config import get_paths


class EmptyResultError(ValueError):
    """Этап вернул пустой результат (или меньше строк, чем alerts.min_rows)."""


# ---------- структурированные логи ----------

class _JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "event": record.getMessage(),
        }
        payload.update(getattr(record, "fields", {}))
        return json.dumps(payload, ensure_ascii=False, default=str)


class _StdoutHandler(logging.Handler):
    """Пишет в *текущий* sys.stdout: Airflow подменяет его на файл лога задачи."""

    def emit(self, record):
        try:
            sys.stdout.write(self.format(record) + "\n")
            sys.stdout.flush()
        except Exception:
            self.handleError(record)


def get_logger() -> logging.Logger:
    logger = logging.getLogger("recsys")
    if not logger.handlers:
        handler = _StdoutHandler()
        handler.setFormatter(_JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def log_event(event: str, level: str = "INFO", **fields):
    """Одна строка JSON в stdout, например:
    {"ts": "...", "level": "INFO", "event": "task_end", "task": "enrich_data", "rows_in": 119, ...}"""
    get_logger().log(getattr(logging, level.upper()), event, extra={"fields": fields})


# ---------- метрики задач ----------

class TaskStats:
    def __init__(self, task: str, run_date: str):
        self.task, self.run_date = task, run_date
        self.rows_in = None
        self.rows_out = None
        self.extra: dict = {}


def _stats_file(run_date: str, cfg=None):
    paths = get_paths(cfg)
    paths.stats.mkdir(parents=True, exist_ok=True)
    return paths.stats / f"{run_date}.jsonl"


def reset_stats(run_date: str, cfg=None):
    """Начало нового прогона: старые метрики этой даты удаляются."""
    _stats_file(run_date, cfg).write_text("", encoding="utf-8")


def read_stats(run_date: str, cfg=None) -> list[dict]:
    f = _stats_file(run_date, cfg)
    if not f.exists():
        return []
    return [json.loads(line) for line in f.read_text(encoding="utf-8").splitlines() if line.strip()]


def latest_by_task(records: list[dict]) -> dict[str, dict]:
    """Последняя запись по каждой задаче (при ретраях их несколько)."""
    return {r["task"]: r for r in records}


@contextmanager
def track_task(task: str, run_date: str, cfg=None):
    """Замеряет длительность, фиксирует rows_in/rows_out и статус; пишет JSON-лог
    и строку в data_dir/stats/<run_date>.jsonl (оттуда берут отчёт и load_to_db)."""
    stats = TaskStats(task, run_date)
    log_event("task_start", task=task, run_date=run_date)
    started = time.perf_counter()
    status, error = "success", None
    try:
        yield stats
    except BaseException as exc:  # включая AirflowTaskTimeout
        status, error = "failed", f"{type(exc).__name__}: {exc}"
        raise
    finally:
        record = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "run_date": run_date,
            "task": task,
            "status": status,
            "rows_in": stats.rows_in,
            "rows_out": stats.rows_out,
            "duration_sec": round(time.perf_counter() - started, 3),
            "error": error,
            **stats.extra,
        }
        try:
            with open(_stats_file(run_date, cfg), "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        finally:
            log_event(
                "task_end",
                level="INFO" if status == "success" else "ERROR",
                **{k: v for k, v in record.items() if k != "ts"},
            )


def ensure_not_empty(n_rows: int, stage: str, min_rows: int = 1):
    """Пустой результат этапа - это ошибка (и алерт), а не «успешная» обработка пустоты."""
    if n_rows < min_rows:
        raise EmptyResultError(f"{stage}: получено {n_rows} строк, ожидалось не меньше {min_rows}")
