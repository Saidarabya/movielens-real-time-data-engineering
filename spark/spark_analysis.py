
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg, count
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType
)

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("MovieLens-Realtime-Analysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("MovieLens Real-Time Analysis Started!")

# 2. Define JSON schema
schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", IntegerType(), True)
])

# 3. Read data from Kafka
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "movie-ratings") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Convert JSON messages into columns
ratings = kafka_stream.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")

# 5. Calculate average rating and number of ratings
movie_analysis = ratings \
    .groupBy("movieId") \
    .agg(
        avg("rating").alias("average_rating"),
        count("rating").alias("total_ratings")
    )

# 6. Display real-time analysis
query = movie_analysis.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

print("Waiting for movie ratings...")

query.awaitTermination()
