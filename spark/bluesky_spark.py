"""
Bluesky Hashtag Pulse - Spark Structured Streaming
Kafka topic "bluesky-posts" -> parse JSON -> split words -> remove stop words
-> count words per 1-minute window -> print top 10 per window to the console.

Run (from the project folder):
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 spark\\bluesky_spark.py
"""
import sys

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, from_json, explode, split, lower,
                                   regexp_replace, window, count, row_number,
                                   length)
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window

# ---------------- settings you can change ----------------
BOOTSTRAP = "localhost:9092"          # Spark runs on your PC, so localhost
TOPIC = "bluesky-posts"
STARTING_OFFSETS = "earliest"         # "earliest" replays the topic, "latest" = only new data
CHECKPOINT = "checkpoint_backup/bluesky"    # needed for the restart test
WINDOW_SIZE = "1 minute"
WATERMARK = "2 minutes"
TOP_N = 10
# ----------------------------------------------------------

spark = (SparkSession.builder
         .appName("BlueskyHashtagPulse")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")   # small = faster on a laptop
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Explicit schema: one flat JSON per Kafka message
schema = StructType([
    StructField("text", StringType()),
    StructField("lang", StringType()),
])

# 1) Read from Kafka
raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", STARTING_OFFSETS)
       .load())

# 2) Parse JSON (the Kafka "timestamp" column is used as event time)
posts = (raw.selectExpr("CAST(value AS STRING) AS json", "timestamp")
         .select(from_json(col("json"), schema).alias("p"), col("timestamp"))
         .select("p.text", "p.lang", "timestamp")
         .filter(col("text").isNotNull()))          # skips empty / broken messages

# 3) Split text into words and remove stop words
STOP_WORDS = [
    # English
    "the", "a", "an", "and", "or", "but", "to", "of", "in", "on", "at", "for",
    "with", "is", "are", "was", "were", "be", "it", "this", "that", "these",
    "those", "i", "you", "he", "she", "we", "they", "my", "your", "our", "me",
    "not", "no", "so", "if", "as", "by", "from", "have", "has", "had", "do",
    "does", "just", "all", "can", "will", "about", "what", "who", "how", "out",
    "up", "its", "im", "dont", "than", "then", "more", "like", "get", "got",
    "https", "http", "www", "com",
    # Arabic
    "في", "من", "على", "إلى", "الى", "عن", "مع", "هذا", "هذه", "ذلك", "تلك",
    "و", "ما", "لا", "أن", "ان", "إن", "كان", "هو", "هي", "نحن", "انا", "أنا",
    "هل", "كل", "لم", "لن", "قد", "او", "أو", "ثم", "بس", "يا",
]

words = (posts
         .select(
             explode(
                 split(lower(regexp_replace(col("text"), r"[^\p{L}\p{N}#]+", " ")), r"\s+")
             ).alias("word"),
             "timestamp")
         .filter(length(col("word")) >= 3)
         .filter(~col("word").isin(STOP_WORDS))
         .withWatermark("timestamp", WATERMARK))

# 4) Windowed aggregation: count words per 1-minute window
counts = (words
          .groupBy(window(col("timestamp"), WINDOW_SIZE), col("word"))
          .agg(count("*").alias("n")))


# 5) Print top N words per window in a readable way
def show_top(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    w = Window.partitionBy("window").orderBy(col("n").desc(), col("word"))
    top = (batch_df
           .withColumn("rank", row_number().over(w))
           .filter(col("rank") <= TOP_N)
           .select(col("window.start").alias("window_start"),
                   col("window.end").alias("window_end"),
                   "rank", "word", "n")
           .orderBy(col("window_start").desc(), "rank"))
    print(f"\n===== Batch {batch_id}: top {TOP_N} words per 1-minute window =====")
    top.show(TOP_N * 3, truncate=False)


query = (counts.writeStream
         .outputMode("update")
         .foreachBatch(show_top)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()