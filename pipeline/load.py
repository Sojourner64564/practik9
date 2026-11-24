"""Идемпотентная загрузка метрик в PostgreSQL (UPSERT)."""
import json
import os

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
"""

UPSERT_SQL = """
INSERT INTO model_metrics (run_date, model, metric, k, value)
VALUES %s
ON CONFLICT (run_date, model, metric, k)
DO UPDATE SET value = EXCLUDED.value, loaded_at = now();
"""


def flatten_metrics(metrics: dict, run_date: str) -> list[tuple]:
    """{model: {metric: {k: value}}} -> [(run_date, model, metric, k, value)]"""
    return [
        (run_date, model, metric, int(k), float(v))
        for model, by_metric in metrics.items()
        for metric, by_k in by_metric.items()
        for k, v in by_k.items()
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


def load_metrics(metrics_path: str, run_date: str) -> int:
    from psycopg2.extras import execute_values

    with open(metrics_path, encoding="utf-8") as f:
        rows = flatten_metrics(json.load(f), run_date)
    if not rows:
        raise ValueError("Нет метрик для загрузки")
    conn = get_connection()
    try:
        with conn, conn.cursor() as cur:  # транзакция: commit/rollback автоматически
            cur.execute(CREATE_SQL)
            execute_values(cur, UPSERT_SQL, rows)
            cur.execute("SELECT count(*) FROM model_metrics")
            total = cur.fetchone()[0]
    finally:
        conn.close()
    print(f"Загружено {len(rows)} строк за {run_date}; всего в таблице: {total}")
    return total
