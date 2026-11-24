"""DAG: только порядок задач; вся логика - в пакете pipeline/."""
import os
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from pipeline.config import load_config
from pipeline.data import collect
from pipeline.load import load_metrics
from pipeline.schemas import validate_and_quarantine

CFG = load_config()
DATA = Path(CFG["data"]["data_dir"])
QUARANTINE = CFG["data"]["quarantine_dir"]


def _collect():
    info = collect(CFG, fault=os.getenv("FAULT", "none"))
    print(info)


def _validate():
    df = pd.read_csv(DATA / "raw" / "ratings.csv")
    clean = validate_and_quarantine(df, QUARANTINE)
    (DATA / "clean").mkdir(parents=True, exist_ok=True)
    clean.to_csv(DATA / "clean" / "ratings.csv", index=False)
    print(f"Валидных строк: {len(clean)} из {len(df)}")


default_args = {
    "owner": "recsys",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(seconds=int(os.getenv("EXECUTION_TIMEOUT_SEC", "600"))),
}

with DAG(
    dag_id="recsys_daily_pipeline",
    description="Ежедневный E2E-пайплайн рекомендательной системы",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["recsys", "practice9"],
) as dag:
    collect_data = PythonOperator(task_id="collect_data", python_callable=_collect)

    validate = PythonOperator(task_id="validate_and_quarantine", python_callable=_validate)

    train_models = BashOperator(
        task_id="train_models",
        bash_command=(
            "cd /opt/airflow && python recsys.py "
            f"--ratings {DATA}/clean/ratings.csv --items {DATA}/raw/items.csv "
            f"--out {DATA}/metrics/{{{{ ds }}}}.json"
        ),
    )

    load_to_db = PythonOperator(
        task_id="load_to_db",
        python_callable=load_metrics,
        op_kwargs={"metrics_path": f"{DATA}/metrics/{{{{ ds }}}}.json", "run_date": "{{ ds }}"},
    )

    collect_data >> validate >> train_models >> load_to_db
