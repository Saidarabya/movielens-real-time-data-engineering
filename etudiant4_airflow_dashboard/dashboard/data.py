"""Acces aux donnees du dashboard : export Parquet (DuckDB) + rapports du pipeline.

Aucune dependance a Spark ou Hudi : le dashboard ne lit que ce que 09_export_dashboard.py
(ou scripts/make_demo_gold.py) a publie dans EXPORT_DIR, et les fichiers de REPORT_DIR.
"""
import json
import os
import re
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent.parent  # racine du depot
EXPORT_DIR = Path(os.getenv("EXPORT_DIR", ROOT / "lakehouse" / "serving" / "dashboard"))
REPORT_DIR = Path(os.getenv("REPORT_DIR", ROOT / "reports"))
RMSE_MAX = float(os.getenv("RMSE_MAX", "1.0"))  # meme seuil que 08_quality_checks.py


# ------------------------------------------------------------------ export courant
def latest_run():
    """Metadonnees du dernier export publie, ou None s'il n'y en a pas encore."""
    pointer = EXPORT_DIR / "LATEST"
    if not pointer.exists():
        return None
    run_dir = EXPORT_DIR / pointer.read_text(encoding="utf-8").strip()
    meta_file = run_dir / "_meta.json"
    if not meta_file.exists():
        return None
    meta = json.loads(meta_file.read_text(encoding="utf-8"))
    meta["path"] = str(run_dir)
    return meta


@st.cache_resource(show_spinner=False)
def _connection(run_path: str):
    """Une connexion DuckDB par export ; chaque table Parquet est exposee comme une vue SQL."""
    con = duckdb.connect(":memory:")
    for table_dir in Path(run_path).iterdir():
        if table_dir.is_dir() and any(table_dir.glob("*.parquet")):
            glob = (table_dir / "*.parquet").as_posix()
            con.execute(f"CREATE VIEW {table_dir.name} AS SELECT * FROM read_parquet('{glob}')")
    return con


@st.cache_data(ttl=300, show_spinner=False)
def query(run_path: str, sql: str, params: tuple = ()) -> pd.DataFrame:
    """Requete SQL parametree (le cache est lie a l'export : un nouvel export invalide tout)."""
    return _connection(run_path).cursor().execute(sql, list(params)).df()


def has_table(run_path: str, name: str) -> bool:
    return any((Path(run_path) / name).glob("*.parquet"))


# ------------------------------------------------------------------ rapports du pipeline
def latest_quality_report():
    files = sorted(REPORT_DIR.glob("quality_*.json"))
    if not files:
        return None
    try:
        return json.loads(files[-1].read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None


_ALERT = re.compile(r"^(?P<ts>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \[ALERTE\] DAG=(?P<dag>\S+) tache=(?P<task>\S+) run=(?P<run>\S+)")


def recent_alerts(n: int = 10) -> pd.DataFrame:
    f = REPORT_DIR / "alerts.log"
    rows = []
    if f.exists():
        for line in f.read_text(encoding="utf-8").splitlines()[-n:]:
            m = _ALERT.match(line)
            if m:
                rows.append({"quand": m["ts"], "dag": m["dag"], "tache": m["task"], "run": m["run"]})
    return pd.DataFrame(rows[::-1], columns=["quand", "dag", "tache", "run"])


def recent_runs(n: int = 10) -> pd.DataFrame:
    f = REPORT_DIR / "pipeline_runs.jsonl"
    rows = []
    if f.exists():
        for line in f.read_text(encoding="utf-8").splitlines()[-n:]:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            rows.append({"termine_le": e.get("finished_at"), "dag": e.get("dag_id"),
                         "duree_s": e.get("duration_s"), "export": e.get("export_run_id")})
    return pd.DataFrame(rows[::-1], columns=["termine_le", "dag", "duree_s", "export"])


def random_user(run_path: str) -> int:
    """Un utilisateur tire au hasard (volontairement hors cache)."""
    return int(_connection(run_path).cursor().execute("SELECT user_id FROM user_stats ORDER BY random() LIMIT 1").fetchone()[0])
