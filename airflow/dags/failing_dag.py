from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from fail_callback import failure_callback


def broken_task():
    raise Exception("ImportError: core_utils not found")


with DAG(
    dag_id="test_failure_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@once",
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id="fail_task",
        python_callable=broken_task,
        on_failure_callback=failure_callback,
    )
