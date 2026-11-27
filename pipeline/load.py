"""Идемпотентная загрузка в PostgreSQL (UPSERT): метрики моделей и метрики задач."""
import json
import os

from pipeline.observability import EmptyResultError

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS model_metrics (
    run_date DATE NOT NULL,
    model    TEXT NOT NULL,
    metric   TEXT NOT NULL,
    k        INT  NOT NULL,
    value    DOUBLE PRECISION NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (run_date, model, metric, k)
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_date     DATE NOT NULL,
    task         TEXT NOT NULL,
    status       TEXT NOT NULL,
    rows_in      INT,
    rows_out     INT,
    duration_sec DOUBLE PRECISION,
    error        TEXT,
    loaded_at    TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (run_date, task)
);
"""

UPSERT_METRICS_SQL = """
INSERT INTO model_metrics (run_date, model, metric, k, value)
VALUES %s
ON CONFLICT (run_date, model, metric, k)
DO UPDATE SET value = EXCLUDED.value, loaded_at = now();
"""

UPSERT_RUNS_SQL = """
INSERT INTO pipeline_runs (run_date, task, status, rows_in, rows_out, duration_sec, error)
VALUES %s
ON CONFLICT (run_date, task)
DO UPDATE SET status = EXCLUDED.status, rows_in = EXCLUDED.rows_in, rows_out = EXCLUDED.rows_out,
              duration_sec = EXCLUDED.duration_sec, error = EXCLUDED.error, loaded_at = now();
"""


def flatten_metrics(metrics: dict, run_date: str) -> list[tuple]:
    """{model: {metric: {k: value}}} -> [(run_date, model, metric, k, value)]"""
    return [
        (run_date, model, metric, int(k), float(v))
        for model, by_metric in metrics.items()
        for metric, by_k in by_metric.items()
        for k, v in by_k.items()
    ]


def flatten_runs(stats_by_task: dict, run_date: str) -> list[tuple]:
    return [
        (run_date, task, r["status"], r.get("rows_in"), r.get("rows_out"), r.get("duration_sec"), r.get("error"))
        for task, r in stats_by_task.items()
    ]


def get_connection():
    import psycopg2  # импорт здесь, чтобы тесты не требовали драйвер

    return psycopg2.connect(
        host=os.getenv("METRICS_DB_HOST", "postgres"),
        port=int(os.getenv("METRICS_DB_PORT", "5432")),
        dbname=os.getenv("METRICS_DB_NAME", "recsys"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow"),
        connect_timeout=5,
    )


def load_metrics(metrics_path: str, run_date: str, stats_by_task: dict | None = None) -> dict:
    """Одна транзакция: метрики моделей + метрики предыдущих задач. Повторный запуск
    за ту же дату перезаписывает строки (ON CONFLICT DO UPDATE), дубликатов нет."""
    from psycopg2.extras import execute_values

    with open(metrics_path, encoding="utf-8") as f:
        rows = flatten_metrics(json.load(f), run_date)
    if not rows:
        raise EmptyResultError("Нет метрик для загрузки")
    run_rows = flatten_runs(stats_by_task or {}, run_date)

    conn = get_connection()
    try:
        with conn, conn.cursor() as cur:  # commit/rollback автоматически
            cur.execute(CREATE_SQL)
            execute_values(cur, UPSERT_METRICS_SQL, rows)
            if run_rows:
                execute_values(cur, UPSERT_RUNS_SQL, run_rows)
            cur.execute("SELECT count(*) FROM model_metrics")
            total = cur.fetchone()[0]
    finally:
        conn.close()
    return {"rows": len(rows), "run_rows": len(run_rows), "total": total}
