"""DAG manuel : republie le dashboard a partir de Gold, sans reentrainer le modele.

Utile apres une correction ou pour une demonstration : seule la tache d'export est executee.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from pipeline_utils import alert_failure, log_pipeline_run

EXPORT_JOBS_DIR = os.getenv("EXPORT_JOBS_DIR", "/opt/airflow/spark_export")

with DAG(
    dag_id="dag_rafraichir_dashboard",
    description="Export Gold -> dashboard uniquement (declenchement manuel)",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "etudiant4", "retries": 0, "on_failure_callback": alert_failure},
    dagrun_timeout=timedelta(minutes=45),
    tags=["movielens", "dashboard"],
) as dag:
    export = BashOperator(
        task_id="export_dashboard",
        bash_command=f"cd {EXPORT_JOBS_DIR} && python 09_export_dashboard.py",
    )
    journal = PythonOperator(task_id="journaliser_execution", python_callable=log_pipeline_run)
    export >> journal
