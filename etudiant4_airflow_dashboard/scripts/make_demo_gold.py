"""Genere un export « demo » pour le dashboard, SANS Hudi, Kafka ni Airflow.

Usage (depuis le dossier etudiant4_airflow_dashboard) :
    pip install pyspark==3.5.3
    python scripts/make_demo_gold.py

Ce que fait le script : lit data/ratings.csv + data/movies.csv, entraine de vrais modeles ALS
avec Spark (3 configurations -> 3 points de RMSE), calcule les recommandations par humeur et ecrit
le meme format d'export que 09_export_dashboard.py (spark/serving.py). Le dashboard affiche alors
un bandeau « donnees de demonstration ».

Utile pour : developper le dashboard avant que les autres couches soient prêtes, ou preparer une
demonstration de secours le jour de la soutenance.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "spark"))

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.recommendation import ALS  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from serving import silver_aggregates, write_serving  # noqa: E402

# Meme table humeur -> genres que spark/common.py (Etudiante 2)
MOODS = {
    "joyeux": ["Comedy", "Animation", "Children", "Musical"],
    "detente": ["Comedy", "Romance", "Fantasy", "Family"],
    "aventure": ["Action", "Adventure", "Sci-Fi", "IMAX"],
    "emotion": ["Drama", "Romance", "War"],
    "frisson": ["Thriller", "Horror", "Crime", "Mystery"],
    "curiosite": ["Documentary", "Mystery", "Sci-Fi", "Drama"],
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(ROOT.parent / "data"))
    ap.add_argument("--export-dir", default=str(ROOT.parent / "lakehouse" / "serving" / "dashboard"))
    ap.add_argument("--report-dir", default=str(ROOT.parent / "reports"))
    ap.add_argument("--alpha", type=float, default=0.5)
    args = ap.parse_args()
    data = Path(args.data_dir)

    spark = (SparkSession.builder.master("local[2]").appName("demo-gold")
             .config("spark.sql.shuffle.partitions", "4").config("spark.driver.memory", "2g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # ---- "Silver" simule : memes noms de colonnes que les tables Hudi
    ratings = (spark.read.csv(str(data / "ratings.csv"), header=True, inferSchema=True)
               .withColumnRenamed("userId", "user_id").withColumnRenamed("movieId", "movie_id")
               .select("user_id", "movie_id", F.col("rating").cast("float"), F.col("timestamp").cast("long"))
               .cache())
    movies = (spark.read.csv(str(data / "movies.csv"), header=True, inferSchema=True)
              .withColumnRenamed("movieId", "movie_id")
              .withColumn("genres_list", F.when(F.col("genres") == "(no genres listed)", F.array())
                          .otherwise(F.split("genres", r"\|")))
              .withColumn("year", F.regexp_extract("title", r"\((\d{4})\)\s*$", 1).cast("int")))

    def make_als(rank):
        return ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating", rank=rank, maxIter=10,
                   regParam=0.1, coldStartStrategy="drop", seed=42)

    # ---- 3 entrainements (decoupage temporel 80/20) -> historique de RMSE
    cut = ratings.approxQuantile("timestamp", [0.8], 0.001)[0]
    train, test = ratings.filter(F.col("timestamp") <= cut), ratings.filter(F.col("timestamp") > cut)
    n_train, n_test = train.count(), test.count()
    metrics = []
    for rank in (5, 10, 20):
        t0 = time.time()
        preds = make_als(rank).fit(train).transform(test)
        rmse = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction").evaluate(preds)
        run_id = time.strftime("%Y%m%d%H%M%S")
        now = int(time.time())
        metrics += [(run_id, "als", "rmse", float(rmse), now), (run_id, "als", "rank", float(rank), now),
                    (run_id, "als", "n_train", float(n_train), now), (run_id, "als", "n_test", float(n_test), now),
                    (run_id, "als", "reg_param", 0.1, now), (run_id, "als", "max_iter", 10.0, now),
                    (run_id, "als_mood", "alpha", args.alpha, now)]
        print(f"rank={rank:<3} RMSE={rmse:.4f}  ({time.time() - t0:.0f}s)")
        time.sleep(1.1)  # run_id = horodatage a la seconde : on garantit des ids distincts
    metriques = spark.createDataFrame(metrics, "run_id string, model string, metric string, value double, run_ts long")

    # ---- modele final (rank=10) sur toutes les notes -> top candidats -> re-classement par humeur
    run_ts = int(time.time())
    model = make_als(10).fit(ratings)
    cands = (model.recommendForAllUsers(100)
             .select("user_id", F.explode("recommendations").alias("rec"))
             .select("user_id", F.col("rec.movie_id").alias("movie_id"), F.col("rec.rating").alias("als_score"))
             .join(ratings.select("user_id", "movie_id"), ["user_id", "movie_id"], "left_anti"))
    wu = Window.partitionBy("user_id")
    lo, hi = F.min("als_score").over(wu), F.max("als_score").over(wu)
    cands = cands.withColumn("als_norm", F.when(hi > lo, (F.col("als_score") - lo) / (hi - lo)).otherwise(F.lit(1.0)))

    mood_df = spark.createDataFrame([(k, v) for k, v in MOODS.items()], "mood string, mood_genres array<string>")
    scored = cands.join(movies, "movie_id").crossJoin(F.broadcast(mood_df))
    n_g = F.size("genres_list")
    match = F.when(n_g > 0, F.size(F.array_intersect("genres_list", "mood_genres")) / n_g).otherwise(F.lit(0.0))
    scored = (scored.withColumn("mood_match", match)
              .withColumn("final_score", F.col("als_norm") * (1 + F.lit(args.alpha) * F.col("mood_match"))))
    wr = Window.partitionBy("user_id", "mood").orderBy(F.col("final_score").desc(), "movie_id")
    reco = (scored.withColumn("rank", F.row_number().over(wr).cast("int")).filter("rank <= 10")
            .select("user_id", "mood", "rank", "movie_id", "title", "genres",
                    F.round("als_score", 4).alias("als_score"), F.round("mood_match", 4).alias("mood_match"),
                    F.round("final_score", 4).alias("final_score"), F.lit(run_ts).alias("run_ts")))

    # ---- films populaires (moyenne bayesienne) et stats par genre, comme 05_gold_tables.py
    m = 20
    c_mean = ratings.agg(F.avg("rating")).first()[0]
    stats = ratings.groupBy("movie_id").agg(F.count("*").alias("nb_ratings"), F.avg("rating").alias("avg_rating"))
    bayes = (F.col("nb_ratings") / (F.col("nb_ratings") + m)) * F.col("avg_rating") + (m / (F.col("nb_ratings") + m)) * F.lit(c_mean)
    populaires = (stats.filter(F.col("nb_ratings") >= m).withColumn("bayes_score", F.round(bayes, 4))
                  .withColumn("avg_rating", F.round("avg_rating", 4))
                  .join(movies.select("movie_id", "title", "genres", "year"), "movie_id")
                  .withColumn("popularity_rank", F.row_number().over(Window.orderBy(F.col("bayes_score").desc(), "movie_id")))
                  .withColumn("updated_at", F.lit(run_ts))
                  .select("movie_id", "title", "genres", "year", "nb_ratings", "avg_rating", "bayes_score",
                          "popularity_rank", "updated_at"))
    genres = (movies.select("movie_id", F.explode("genres_list").alias("genre")).join(ratings, "movie_id")
              .groupBy("genre").agg(F.count("*").alias("nb_ratings"), F.round(F.avg("rating"), 4).alias("avg_rating"),
                                    F.countDistinct("movie_id").alias("nb_movies"))
              .withColumn("updated_at", F.lit(run_ts)))

    tables = {"reco_par_mood": reco, "films_populaires": populaires, "stats_genres": genres,
              "metriques_modele": metriques, **silver_aggregates(ratings, movies)}
    write_serving(tables, args.export_dir, source="demo")

    # ---- rapport qualite minimal (memes controles que 08_quality_checks.py) pour l'onglet « pipeline »
    n = ratings.count()
    dups = ratings.groupBy("user_id", "movie_id").count().filter("count > 1").count()
    out = ratings.filter((F.col("rating") < 0.5) | (F.col("rating") > 5.0)).count()
    nulls = ratings.filter(" OR ".join(f"{c} IS NULL" for c in ratings.columns)).count()
    last_rmse = [x for x in metrics if x[2] == "rmse"][-1][3]
    checks = {"ratings_non_vide": n > 0, "ratings_sans_valeur_manquante": nulls == 0, "ratings_sans_doublon": dups == 0,
              "ratings_dans_0.5_5": out == 0, "rmse_<=_1.0": last_rmse <= 1.0}
    report = {"run_id": time.strftime("%Y%m%d%H%M%S"), "passed": all(checks.values()), "checks": checks,
              "stats": {"n_ratings": n, "n_nulls": nulls, "n_duplicates": dups, "n_out_of_range": out,
                        "n_orphan_movies": 0, "passed": int(all(checks.values()))},
              "rmse": last_rmse, "warnings": ["rapport genere par make_demo_gold.py (mode demonstration)"]}
    rep = Path(args.report_dir)
    rep.mkdir(parents=True, exist_ok=True)
    (rep / f"quality_{report['run_id']}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    spark.stop()
    print("Termine. Lancer le dashboard : streamlit run dashboard/app.py")


if __name__ == "__main__":
    main()
