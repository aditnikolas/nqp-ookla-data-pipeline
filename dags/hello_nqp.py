from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="hello_nqp",
    schedule=None,                 # hanya jalan kalau dipicu manual
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["nqp", "test"],
)
def hello_nqp():
    @task
    def say_hello():
        print("Halo dari Airflow, NQP siap!")

    say_hello()


hello_nqp()