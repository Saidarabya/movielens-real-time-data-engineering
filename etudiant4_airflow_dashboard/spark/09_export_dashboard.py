"""Export Gold (Hudi) + agregats Silver -> Parquet plat pour le dashboard Streamlit.

Derniere tache du DAG dag_movielens_pipeline. Elle ne tourne que si le controle qualite
(08_quality_checks.py) a reussi : en cas d'echec le dashboard garde le dernier export valide.
"""
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def _find_common_dir():
    """common.py (Etudiante 2) : dans le conteneur /opt/airflow/spark, en local ../../etudiante2_hudi_airflow/spark."""
    candidates = [
        os.getenv("SPARK_JOBS_DIR", ""),
        "/opt/airflow/spark",
        str(HERE.parent.parent / "etudiante2_hudi_airflow" / "spark"),
    ]
    for c in candidates:
        if c and (Path(c) / "common.py").exists():
            return c
    sys.exit("common.py introuvable : definir SPARK_JOBS_DIR (dossier spark/ de l'Etudiante 2)")


sys.path.insert(0, _find_common_dir())
sys.path.insert(0, str(HERE))

from common import LAKE_DIR, get_spark, hudi_read, hudi_table_exists  # noqa: E402
from serving import silver_aggregates, write_serving  # noqa: E402

EXPORT_DIR = Path(os.getenv("EXPORT_DIR", str(LAKE_DIR / "serving" / "dashboard")))

# Colonnes publiees (contrat d'interface Gold) : on retire les colonnes techniques _hoodie_*.
GOLD_COLUMNS = {
    "reco_par_mood": ["user_id", "mood", "rank", "movie_id", "title", "genres",
                      "als_score", "mood_match", "final_score", "run_ts"],
    "films_populaires": ["movie_id", "title", "genres", "year", "nb_ratings", "avg_rating",
                         "bayes_score", "popularity_rank", "updated_at"],
    "stats_genres": ["genre", "nb_ratings", "avg_rating", "nb_movies", "updated_at"],
    "metriques_modele": ["run_id", "model", "metric", "value", "run_ts"],
}


def main():
    spark = get_spark("MovieLens-Export-Dashboard")
    tables = {}

    for name, cols in GOLD_COLUMNS.items():
        if not hudi_table_exists(spark, "gold", name):
            sys.exit(f"[ECHEC] table gold/{name} introuvable : lancer d'abord les taches ALS / Gold")
        tables[name] = hudi_read(spark, "gold", name).select(*cols)

    if tables["reco_par_mood"].limit(1).count() == 0:
        sys.exit("[ECHEC] gold/reco_par_mood est vide : export annule, le dashboard garde l'export precedent")

    ratings = hudi_read(spark, "silver", "ratings").select("user_id", "movie_id", "rating", "timestamp")
    movies = hudi_read(spark, "silver", "movies").select("movie_id", "title", "genres", "genres_list", "year")
    tables.update(silver_aggregates(ratings, movies))

    write_serving(tables, EXPORT_DIR, source="hudi")
    spark.stop()


if __name__ == "__main__":
    main()
