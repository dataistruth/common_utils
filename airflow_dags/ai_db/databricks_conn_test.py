"""
DAG: test_notebook_dag
Runs a Databricks Python script on Serverless compute via DatabricksSubmitRunOperator.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

default_args = {
    "owner":           "mukesh",
    "depends_on_past": False,
    "retries":         1,
    "retry_delay":     timedelta(minutes=2),
}

with DAG(
    dag_id="test_notebook_dag",
    description="Runs a Databricks Python script on Serverless compute",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["databricks", "test"],
) as dag:

    run_python = DatabricksSubmitRunOperator(
        task_id="run_bronze_python",
        databricks_conn_id="databricks_dev",
        wait_for_termination=True,
        polling_period_seconds=30,
        json={
            "run_name": "test_python_run_serverless",
            "environments": [
                {
                    "environment_key": "serverless_env",
                    "spec": {
                        "client": "3",
                    },
                }
            ],
            "tasks": [
                {
                    "task_key": "bronze_python_task",
                    "environment_key": "serverless_env",
                    "spark_python_task": {
                        "python_file": "/Workspace/Users/msingh@computomic.com/.bundle/ai_db/dev/files/src/utils/dim_data_generator.py",
                        "source": "WORKSPACE",
                        "python_params": [
                            "--catalog", "ai_dev_db",
                            "--schema",  "dev_msingh_bronze",
                        ],
                    },
                }
            ],
        },
    )