from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("KafkaTest")
         .master("local[*]").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

df = (spark.read.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "bluesky-posts")
      .option("startingOffsets", "earliest")
      .load())

print("Spark version:", spark.version)
print("Messages in topic:", df.count())
df.selectExpr("CAST(value AS STRING) AS message", "timestamp").show(truncate=False)