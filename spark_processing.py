
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ==========================================
# 1. Initialisation de Spark
# ==========================================

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Student3-Spark-Processing")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n========== STUDENT 3 : SPARK PROCESSING ==========\n")

# ==========================================
# 2. Lecture des donnees
# ==========================================

movies = spark.read.csv(
    "data/movies.csv",
    header=True,
    inferSchema=True
)

ratings = spark.read.csv(
    "data/ratings.csv",
    header=True,
    inferSchema=True
)

# ==========================================
# 3. Nettoyage avec DataFrames
# ==========================================

movies_clean = (
    movies
    .dropna(subset=["movieId", "title"])
    .dropDuplicates(["movieId"])
    .withColumn("movieId", F.col("movieId").cast("int"))
    .withColumn(
        "year",
        F.regexp_extract("title", r"\((\d{4})\)\s*$", 1)
        .cast("int")
    )
    .withColumn(
        "genres",
        F.coalesce(F.col("genres"), F.lit("(no genres listed)"))
    )
)

ratings_clean = (
    ratings
    .dropna(subset=["userId", "movieId", "rating"])
    .withColumn("userId", F.col("userId").cast("int"))
    .withColumn("movieId", F.col("movieId").cast("int"))
    .withColumn("rating", F.col("rating").cast("float"))
    .filter((F.col("rating") > 0) & (F.col("rating") <= 5))
)

print("Movies apres nettoyage:", movies_clean.count())
print("Ratings apres nettoyage:", ratings_clean.count())

# ==========================================
# 4. Analyse avec DataFrames
# ==========================================

# Moyenne et nombre de votes par film
movie_stats = (
    ratings_clean
    .groupBy("movieId")
    .agg(
        F.round(F.avg("rating"), 2).alias("average_rating"),
        F.count("*").alias("rating_count")
    )
)

# Jointure entre films et evaluations
movies_analysis = (
    movies_clean
    .join(movie_stats, on="movieId", how="left")
)

print("\n===== TOP 10 FILMS LES PLUS NOTES =====")

(
    movies_analysis
    .filter(F.col("rating_count") >= 20)
    .orderBy(
        F.desc("average_rating"),
        F.desc("rating_count")
    )
    .select("movieId", "title", "average_rating", "rating_count")
    .show(10, truncate=False)
)

# ==========================================
# 5. Analyse des genres
# ==========================================

genres_analysis = (
    movies_clean
    .withColumn("genre", F.explode(F.split("genres", r"\|")))
    .groupBy("genre")
    .agg(F.countDistinct("movieId").alias("number_of_movies"))
    .orderBy(F.desc("number_of_movies"))
)

print("\n===== NOMBRE DE FILMS PAR GENRE =====")
genres_analysis.show(truncate=False)

# ==========================================
# 6. Spark SQL
# ==========================================

movies_analysis.createOrReplaceTempView("movies")
ratings_clean.createOrReplaceTempView("ratings")

print("\n===== SPARK SQL : MOYENNE DES NOTES =====")

sql_result = spark.sql("""
    SELECT
        movieId,
        ROUND(AVG(rating), 2) AS average_rating,
        COUNT(*) AS rating_count
    FROM ratings
    GROUP BY movieId
    HAVING COUNT(*) >= 20
    ORDER BY average_rating DESC
    LIMIT 10
""")

sql_result.show()

print("\n===== SPARK SQL : NOMBRE DE NOTES PAR UTILISATEUR =====")

spark.sql("""
    SELECT
        userId,
        COUNT(*) AS total_ratings
    FROM ratings
    GROUP BY userId
    ORDER BY total_ratings DESC
    LIMIT 10
""").show()

# ==========================================
# 7. Sauvegarde des resultats
# ==========================================


print("\n[INFO] Sauvegarde Parquet desactivee sur Windows.")
print("[INFO] Les analyses ont ete executees avec succes.")

spark.stop()
