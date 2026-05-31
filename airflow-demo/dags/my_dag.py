from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime
import logging

# Example mock functions for each stage
def pull_data(**kwargs):
    data = "Sample data from source"
    logging.info(f"Pulled: {data}")
    kwargs['ti'].xcom_push(key='raw_data', value=data)

def call_openai(**kwargs):
    ti = kwargs['ti']
    raw_data = ti.xcom_pull(key='raw_data', task_ids='pull_data_group.pull_data')
    # Simulate processing with OpenAI
    processed = f"Processed by OpenAI: {raw_data}"
    logging.info(f"Processed: {processed}")
    ti.xcom_push(key='processed_data', value=processed)

def push_data(**kwargs):
    ti = kwargs['ti']
    final_data = ti.xcom_pull(key='processed_data', task_ids='openai_group.call_openai')
    logging.info(f"Pushed: {final_data}")

# Define the DAG
with DAG(
    dag_id="data_pipeline_dag",
    start_date=datetime(2023, 1, 1),
    schedule_interval="* * * * *",  # or "* * * * *" for every minute
    catchup=False,
    description="ETL pipeline with OpenAI in a single DAG",
) as dag:

    # Task Group: Pull Data
    with TaskGroup("pull_data_group") as pull_data_group:
        pull = PythonOperator(
            task_id="pull_data",
            python_callable=pull_data,
            provide_context=True,
        )

    # Task Group: Call OpenAI
    with TaskGroup("openai_group") as openai_group:
        process = PythonOperator(
            task_id="call_openai",
            python_callable=call_openai,
            provide_context=True,
        )

    # Task Group: Push Data
    with TaskGroup("push_data_group") as push_data_group:
        push = PythonOperator(
            task_id="push_data",
            python_callable=push_data,
            provide_context=True,
        )

    # Define the flow
    pull_data_group >> openai_group >> push_data_group
