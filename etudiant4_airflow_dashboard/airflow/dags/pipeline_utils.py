"""Fonctions communes aux DAG : alerte d'echec, verification des sources, journal des executions.

Les fichiers ecrits dans REPORT_DIR sont lus par l'onglet « Modele & pipeline » du dashboard :
  - alerts.log          une ligne par tache en echec
  - pipeline_runs.jsonl une ligne par execution reussie du pipeline
"""
import json
import logging
import os
import time
from pathlib import Path

from airflow.exceptions import AirflowFailException

log = logging.getLogger("airflow.task")

REPORT_DIR = Path(os.getenv("REPORT_DIR", "/opt/airflow/reports"))
DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
LAKE_DIR = Path(os.getenv("LAKE_DIR", "/opt/airflow/lakehouse"))
EXPORT_DIR = Path(os.getenv("EXPORT_DIR", str(LAKE_DIR / "serving" / "dashboard")))


def alert_failure(context):
    """Callback d'echec : log Airflow + ligne dans reports/alerts.log (format lu par le dashboard)."""
    ti = context["task_instance"]
    msg = f"[ALERTE] DAG={ti.dag_id} tache={ti.task_id} run={context.get('run_id')} etat=ECHEC"
    log.error(msg)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with open(REPORT_DIR / "alerts.log", "a", encoding="utf-8") as f:
        f.write(time.strftime("%Y-%m-%d %H:%M:%S ") + msg + "\n")


def check_sources(source: str, storage_mode: str = "local"):
    """Premiere tache du DAG : echoue tout de suite (sans relance) si la source est absente.

    Evite de lancer 4 jobs Spark pour decouvrir ensuite qu'il n'y a pas de donnees.
    """
    if source == "csv":
        for name in ("ratings.csv", "movies.csv"):
            f = DATA_DIR / name
            if not f.exists() or f.stat().st_size == 0:
                raise AirflowFailException(f"Source CSV manquante ou vide : {f}")
            log.info("Source OK : %s (%.1f Mo)", f, f.stat().st_size / 1e6)
    elif source == "bronze":
        if storage_mode == "s3":
            log.info("Source Bronze sur MinIO : verification faite par les jobs Spark (lecture s3a://bronze/notes).")
            return
        bronze = LAKE_DIR / "bronze" / "notes"
        if not bronze.exists() or not any(bronze.iterdir()):
            raise AirflowFailException(f"Zone Bronze vide ou absente : {bronze} (l'ingestion Kafka a-t-elle tourne ?)")
        log.info("Zone Bronze OK : %s", bronze)
    else:
        raise AirflowFailException(f"SILVER_SOURCE inconnu : {source!r} (csv | bronze)")


def log_pipeline_run(**context):
    """Derniere tache : ajoute une ligne au journal des executions (reports/pipeline_runs.jsonl)."""
    dr = context["dag_run"]
    started = dr.start_date.timestamp() if dr.start_date else time.time()
    latest = EXPORT_DIR / "LATEST"
    entry = {
        "dag_id": dr.dag_id,
        "run_id": dr.run_id,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "duration_s": round(time.time() - started),
        "export_run_id": latest.read_text(encoding="utf-8").strip() if latest.exists() else None,
        "params": {k: v for k, v in (context.get("params") or {}).items()},
    }
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with open(REPORT_DIR / "pipeline_runs.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    log.info("Execution journalisee : %s", entry)
