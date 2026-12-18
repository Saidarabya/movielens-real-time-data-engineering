"""Tests de structure des DAG (a lancer avec Airflow installe) : python -m pytest tests/test_dags.py -q"""
import os
import sys
from pathlib import Path

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
DAGS = Path(__file__).resolve().parent.parent / "airflow" / "dags"
sys.path.insert(0, str(DAGS))

from airflow.models import DagBag  # noqa: E402

bag = DagBag(dag_folder=str(DAGS), include_examples=False)


def test_pas_d_erreur_d_import():
    assert bag.import_errors == {}, bag.import_errors


def test_pipeline_ordre_des_taches():
    dag = bag.get_dag("dag_movielens_pipeline")
    assert dag is not None
    order = [t.task_id for t in dag.topological_sort()]
    expected = [
        "verifier_sources", "silver.silver_movies", "silver.silver_ratings", "silver.compaction_hudi",
        "entrainement_als", "tables_gold", "controle_qualite", "export_dashboard",
        "journaliser_execution", "pipeline_termine",
    ]
    assert order == expected, order


def test_export_apres_qualite_et_pas_de_retry_sur_qualite():
    dag = bag.get_dag("dag_movielens_pipeline")
    assert "controle_qualite" in dag.get_task("export_dashboard").upstream_task_ids
    assert dag.get_task("controle_qualite").retries == 0
    assert dag.schedule_interval == "0 2 * * *"
    assert dag.catchup is False and dag.max_active_runs == 1


def test_parametres_als_rendus_dans_la_commande():
    dag = bag.get_dag("dag_movielens_pipeline")
    cmd = dag.get_task("entrainement_als").bash_command
    for p in ("params.rank", "params.max_iter", "params.reg_param", "params.alpha"):
        assert p in cmd


def test_dag_manuel():
    dag = bag.get_dag("dag_rafraichir_dashboard")
    assert dag.schedule_interval is None
    assert [t.task_id for t in dag.topological_sort()] == ["export_dashboard", "journaliser_execution"]
