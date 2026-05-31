from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime
import logging


def step_one(**kwargs):
    logging.info("Step one running")
    # raise Exception("Step one failed intentionally")


def step_two(**kwargs):
    logging.info("Step two running")
    raise Exception("Step two failed intentionally")


def step_three(**kwargs):
    logging.info("Step three running")
    raise Exception("Step three failed intentionally")


with DAG(
    dag_id="always_fail_dag",
    start_date=datetime(2023, 1, 1),
    schedule_interval="* * * * *",  # or "* * * * *" for every minute
    catchup=False,
    description="A DAG that always fails with 3 steps",
) as dag:

    with TaskGroup("task1group") as task1group:

        task1 = PythonOperator(
            task_id="step_one",
            python_callable=step_one,
            provide_context=True,
        )

    with TaskGroup("task2group") as task2group:

        task2 = PythonOperator(
            task_id="step_two",
            python_callable=step_two,
            provide_context=True,
        )

    with TaskGroup("task3group") as task3group:

        task3 = PythonOperator(
            task_id="step_three",
            python_callable=step_three,
            provide_context=True,
        )

    task1 >> task2 >> task3
