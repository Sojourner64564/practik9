"""DAG: только порядок задач; вся логика - в пакете pipeline/."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from pipeline.alerts import on_failure_callback, on_retry_callback
from pipeline.config import load_config
from pipeline.tasks import collect_task, enrich_task, load_task, report_task, validate_task

CFG = load_config()
DATA = CFG["data"]["data_dir"]
RUN = {"run_date": "{{ ds }}"}

default_args = {
    "owner": "recsys",
    "retries": 3,
    "retry_delay": timedelta(seconds=int(os.getenv("RETRY_DELAY_SEC", "30"))),
    "execution_timeout": timedelta(seconds=int(os.getenv("EXECUTION_TIMEOUT_SEC", "600"))),
    "on_failure_callback": on_failure_callback,  # алерт при падении / пустом результате
    "on_retry_callback": on_retry_callback,
}

with DAG(
    dag_id="recsys_daily_pipeline",
    description="Сбор -> очистка -> обогащение -> обучение -> загрузка -> отчёт",
    schedule="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["recsys", "practice9"],
) as dag:
    collect_data = PythonOperator(task_id="collect_data", python_callable=collect_task, op_kwargs=RUN)
    validate = PythonOperator(task_id="validate_and_quarantine", python_callable=validate_task, op_kwargs=RUN)
    enrich_data = PythonOperator(task_id="enrich_data", python_callable=enrich_task, op_kwargs=RUN)

    train_models = BashOperator(
        task_id="train_models",
        bash_command=(
            "cd /opt/airflow && python recsys.py "
            f"--ratings {DATA}/enriched/ratings.csv --items {DATA}/raw/items.csv "
            f"--out {DATA}/metrics/{{{{ ds }}}}.json --run-date {{{{ ds }}}}"
        ),
    )

    load_to_db = PythonOperator(task_id="load_to_db", python_callable=load_task, op_kwargs=RUN)
    build_report = PythonOperator(task_id="build_report", python_callable=report_task, op_kwargs=RUN)

    collect_data >> validate >> enrich_data >> train_models >> load_to_db >> build_report
