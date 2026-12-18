"""Couche « serving » : prepare les donnees que le dashboard Streamlit va lire.

Pourquoi cette couche ?
  Les tables Hudi (Gold) ne se lisent proprement qu'avec Spark. Streamlit doit rester leger et
  rapide : on exporte donc, apres chaque execution du pipeline, un petit jeu de fichiers Parquet
  "plats" (sans colonnes _hoodie_*) que DuckDB interroge en quelques millisecondes.

Organisation sur disque (EXPORT_DIR) :
    <EXPORT_DIR>/<run_id>/<table>/part-*.parquet
    <EXPORT_DIR>/<run_id>/_meta.json
    <EXPORT_DIR>/LATEST            <- contient le run_id courant (remplace de facon atomique)

Le dashboard ne lit jamais un export a moitie ecrit : LATEST n'est mis a jour qu'a la fin.
Ce module ne depend que de PySpark (pas de Hudi) : il sert aussi au mode demonstration.
"""
import json
import os
import shutil
import time
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

KEEP_RUNS = 3  # nombre d'exports conserves sur disque


def silver_aggregates(ratings, movies):
    """Petits agregats calcules depuis Silver (jamais les notes brutes : trop volumineuses).

    ratings : user_id, movie_id, rating, timestamp
    movies  : movie_id, title, genres, genres_list, year
    """
    movie_stats = (
        movies.select("movie_id", "title", "genres", "year")
        .join(
            ratings.groupBy("movie_id").agg(
                F.count("*").alias("nb_ratings"), F.round(F.avg("rating"), 3).alias("avg_rating")
            ),
            "movie_id",
            "left",
        )
        .fillna({"nb_ratings": 0})
    )

    rating_distribution = ratings.groupBy("rating").agg(F.count("*").alias("nb_ratings"))

    ratings_par_annee = (
        ratings.withColumn("year", F.year(F.from_unixtime("timestamp")))
        .groupBy("year")
        .agg(F.count("*").alias("nb_ratings"), F.round(F.avg("rating"), 3).alias("avg_rating"))
    )

    user_stats = ratings.groupBy("user_id").agg(
        F.count("*").alias("nb_ratings"),
        F.round(F.avg("rating"), 3).alias("avg_rating"),
        F.max("timestamp").alias("last_rating_ts"),
    )

    # 5 genres les plus regardes par utilisateur
    exploded = movies.select("movie_id", F.explode("genres_list").alias("genre"))
    w_genre = Window.partitionBy("user_id").orderBy(F.col("nb_ratings").desc(), F.col("avg_rating").desc(), "genre")
    user_genres = (
        ratings.select("user_id", "movie_id", "rating")
        .join(exploded, "movie_id")
        .groupBy("user_id", "genre")
        .agg(F.count("*").alias("nb_ratings"), F.round(F.avg("rating"), 3).alias("avg_rating"))
        .withColumn("rank", F.row_number().over(w_genre).cast("int"))
        .filter("rank <= 5")
    )

    # 5 films les mieux notes par utilisateur (note la plus haute, puis la plus recente)
    w_top = Window.partitionBy("user_id").orderBy(F.col("rating").desc(), F.col("timestamp").desc(), "movie_id")
    user_top_rated = (
        ratings.withColumn("rank", F.row_number().over(w_top).cast("int"))
        .filter("rank <= 5")
        .join(movies.select("movie_id", "title", "genres"), "movie_id")
        .select("user_id", "rank", "movie_id", "title", "genres", "rating", "timestamp")
    )

    return {
        "movie_stats": movie_stats,
        "rating_distribution": rating_distribution,
        "ratings_par_annee": ratings_par_annee,
        "user_stats": user_stats,
        "user_genres": user_genres,
        "user_top_rated": user_top_rated,
    }


def write_serving(tables, export_root, source, run_id=None):
    """Ecrit toutes les tables dans un dossier <run_id>/ puis publie LATEST de facon atomique."""
    root = Path(export_root)
    root.mkdir(parents=True, exist_ok=True)
    run_id = run_id or time.strftime("%Y%m%d%H%M%S")
    run_dir = root / run_id
    if run_dir.exists():
        shutil.rmtree(run_dir)

    counts = {}
    for name, df in tables.items():
        target = (run_dir / name).resolve().as_uri()
        df.coalesce(2).write.mode("overwrite").parquet(target)
        # comptage sur le Parquet ecrit (rapide : metadonnees) plutot que de recalculer le DataFrame
        counts[name] = df.sparkSession.read.parquet(target).count()
        print(f"[OK] export {name:<22} {counts[name]:>10} lignes")

    meta = {
        "run_id": run_id,
        "source": source,  # "hudi" (pipeline reel) ou "demo" (scripts/make_demo_gold.py)
        "exported_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "tables": counts,
    }
    (run_dir / "_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    tmp = root / "LATEST.tmp"
    tmp.write_text(run_id, encoding="utf-8")
    os.replace(tmp, root / "LATEST")  # bascule atomique : le dashboard voit l'ancien ou le nouvel export

    for old in sorted(p for p in root.iterdir() if p.is_dir())[:-KEEP_RUNS]:
        shutil.rmtree(old, ignore_errors=True)
    print(f"[OK] export termine : {run_dir}")
    return run_id
