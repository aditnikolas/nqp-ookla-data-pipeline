from datetime import datetime, timedelta
from airflow.sdk import DAG, task, param
from airflow.providers.standard.operators.bash import BashOperator

BASE = "cd /opt/airflow && python notebooks"

Y = "{{ ti.xcom_pull(task_ids='pick_quarter')['year'] }}"
Q = "{{ ti.xcom_pull(task_ids='pick_quarter')['quarter'] }}"
ARGS = f"--year {Y} --quarter {Q}"

with DAG(
    dag_id="L_ookla_quarterly",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nqp"],
    params={
        "year": Param(None, type=["null", "integer"], minimum=2019, description="Empty = New quartal in S3"),
        "quarter": Param(None, type=["null", "integer"], minimum=1, maximun=4),
        "force": Param(False, type="boolean", description="Re-process the quartal")
    }
) as dag:

    @task
    def pick_quarter(params=None) -> dict:
        year = params["year"]
        quarter = params["quarter"]

        if year is not None and quarter is not None:
            return {"year": year, "quarter": quarter}

        if year is not None or quarter is not None:
            raise ValueError("--year and --quarter must be provided together")
        
        import sys
        sys.path.insert(0, "/opt/airflow/notebooks")
        from ingest_ookla import make_s3_client, list_parquet_files, BUCKET

        s3 = make_s3_client("us-west-2")
        files = list_parquet_files(s3, BUCKET, "mobile")
        latest = max((f["year"], f["quarter"]) for f in files)

        return {"year": latest[0], "quarter": latest[1]}    
    
    # ingest_bronze = BashOperator(
    #     task_id="ingest_bronze",
    #     bash_command=f"{BASE}/ingest_ookla.py --n-quarter 1",
    #     retries=2,
    #     retry_delay=timedelta(minutes=5),
    # )

    # build_silver = BashOperator(
    #     task_id="build_silver",
    #     bash_command=f"{BASE}/build_silver_layer.py --n-quarter 1",
    # )

    # build_gold = BashOperator(
    #     task_id="build_gold",
    #     bash_command=f"{BASE}/gold_spark.py --n-quarter 1",
    # )

    # load_mart = BashOperator(
    #     task_id="load_mart",
    #     bash_command=f"{BASE}/load_mart.py --n-quarter 1",
    # )

    # ingest_bronze >> build_silver >> build_gold >> load_mart