from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

import argparse

BASE = "cd /opt/airflow && python notebooks"

with DAG(
    dag_id="L_ookla_quarterly",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nqp"]
) as dag:
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"{BASE}/ingest_ookla.py --n-quarter 1",
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    build_silver = BashOperator(
        task_id="build_silver",
        bash_command=f"{BASE}/build_silver_layer.py --n-quarter 1",
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=f"{BASE}/gold_spark.py --n-quarter 1",
    )

    load_mart = BashOperator(
        task_id="load_mart",
        bash_command=f"{BASE}/load_mart.py --n-quarter 1",
    )

    ingest_bronze >> build_silver >> build_gold >> load_mart