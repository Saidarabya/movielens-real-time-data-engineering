from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType
)

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("MovieLens-Kafka-Streaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark Streaming started!")

# 2. Define the JSON schema
schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", IntegerType(), True)
])

# 3. Read streaming data from Kafka
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092")\
    .option("subscribe", "movie-ratings") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Extract JSON messages
ratings = kafka_stream.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")

# 5. Display processed ratings
query = ratings.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

print("Waiting for Kafka messages...")

query.awaitTermination()