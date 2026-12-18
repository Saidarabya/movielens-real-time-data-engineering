"""DAG quotidien : Silver -> reentrainement ALS -> Gold -> controle qualite -> export dashboard.

C'est le DAG demande par le cahier des charges (« reentrainement ALS et regeneration des
recommandations »). Il appelle les jobs Spark ecrits par les Etudiantes/Etudiants 2 et 3 :

    verifier_sources
        -> [silver] 01_silver_movies -> 02_silver_ratings -> 06_compaction
        -> 07_als_reco_gold (ALS + RMSE + top 10 par humeur)
        -> 05_gold_tables (films populaires, stats genres)
        -> 08_quality_checks (PORTE QUALITE : exit 1 si donnees ou RMSE hors seuil)
        -> 09_export_dashboard (publication pour Streamlit)
        -> journaliser_execution

Si le controle qualite echoue, l'export n'a pas lieu : le dashboard continue d'afficher le
dernier jeu de donnees valide et l'alerte est visible dans l'onglet « Modele & pipeline ».
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from pipeline_utils import alert_failure, check_sources, log_pipeline_run

SPARK_DIR = os.getenv("SPARK_JOBS_DIR", "/opt/airflow/spark")           # jobs 01..08
EXPORT_JOBS_DIR = os.getenv("EXPORT_JOBS_DIR", "/opt/airflow/spark_export")  # job 09 + serving.py
SOURCE = os.getenv("SILVER_SOURCE", "csv")                              # csv | bronze
STORAGE_MODE = os.getenv("STORAGE_MODE", "local")                       # local | s3


def spark_job(task_id, script, args="", directory=SPARK_DIR, **kwargs):
    """Tache BashOperator qui lance `python <script>` ; un code retour != 0 fait echouer la tache."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {directory} && python {script} {args}".strip(),
        **kwargs,
    )


default_args = {
    "owner": "etudiant4",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": alert_failure,
}

with DAG(
    dag_id="dag_movielens_pipeline",
    description="Pipeline quotidien : Silver Hudi -> ALS -> Gold Hudi -> qualite -> export dashboard",
    schedule="0 2 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=default_args,
    # Parametres modifiables au declenchement manuel (Trigger DAG w/ config)
    params={
        "rank": Param(10, type="integer", minimum=1, maximum=200, description="ALS : nombre de facteurs latents"),
        "max_iter": Param(10, type="integer", minimum=1, maximum=100, description="ALS : iterations"),
        "reg_param": Param(0.1, type="number", minimum=0, description="ALS : regularisation"),
        "alpha": Param(0.5, type="number", minimum=0, description="Poids de l'humeur dans le score final"),
    },
    tags=["movielens", "als", "hudi", "dashboard"],
) as dag:

    verifier_sources = PythonOperator(
        task_id="verifier_sources",
        python_callable=check_sources,
        op_kwargs={"source": SOURCE, "storage_mode": STORAGE_MODE},
        retries=0,  # une source absente ne se repare pas toute seule
    )

    with TaskGroup(group_id="silver", tooltip="Bronze/CSV -> Silver Hudi + compaction") as silver:
        movies = spark_job("silver_movies", "01_silver_movies.py", f"--source {SOURCE}")
        ratings = spark_job("silver_ratings", "02_silver_ratings.py", f"--source {SOURCE}")
        compaction = spark_job("compaction_hudi", "06_compaction.py")
        movies >> ratings >> compaction

    entrainement_als = spark_job(
        "entrainement_als",
        "07_als_reco_gold.py",
        "--rank {{ params.rank }} --max-iter {{ params.max_iter }}"
        " --reg-param {{ params.reg_param }} --alpha {{ params.alpha }}",
    )

    tables_gold = spark_job("tables_gold", "05_gold_tables.py")

    controle_qualite = spark_job("controle_qualite", "08_quality_checks.py", retries=0)

    export_dashboard = spark_job("export_dashboard", "09_export_dashboard.py", directory=EXPORT_JOBS_DIR)

    journaliser = PythonOperator(task_id="journaliser_execution", python_callable=log_pipeline_run)

    fin = EmptyOperator(task_id="pipeline_termine")

    (
        verifier_sources
        >> silver
        >> entrainement_als
        >> tables_gold
        >> controle_qualite
        >> export_dashboard
        >> journaliser
        >> fin
    )
