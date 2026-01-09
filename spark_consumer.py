from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Spark Session
spark = SparkSession.builder \
    .appName("StockMarketPro_Final") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Kafka se read karna
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "stock_data") \
    .option("startingOffsets", "latest") \
    .load()

# Schema for incoming JSON
schema = StructType([
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("timestamp", DoubleType()) # Timestamp initially as Double/Float
])

# Parsing and Timestamp FIX
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select(
        col("data.symbol"),
        col("data.price"),
        to_timestamp(from_unixtime(col("data.timestamp"))).alias("event_time") # FIX: Proper Timestamp
    )

# --- 1. ENGINEERING: Windowing & Watermarking ---
windowed_avg = parsed_df \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(window(col("event_time"), "1 minute"), "symbol") \
    .agg(avg("price").alias("average_price"))

# --- 2. AI: Intelligent Anomaly Detection ---
enriched_df = parsed_df.withColumn("anomaly_flag", 
    when(col("price") > 260, "PRICE SPIKE")
    .when(col("price") < 257, "PRICE DROP")
    .otherwise("NORMAL")
)

# --- 3. STORAGE: Parquet Sink for Dashboard ---
parquet_query = enriched_df.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "./stock_output_parquet") \
    .option("checkpointLocation", "./checkpoint_dir_parquet") \
    .start()

# --- 4. OUTPUT: Console for Engineering Results ---
window_query = windowed_avg.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

# --- 5. MEMORY SINK (For Real-Time Dashboard) ---
memory_query = enriched_df.writeStream \
    .queryName("live_stock_table") \
    .outputMode("append") \
    .format("memory") \
    .start()

# Console output for real-time anomalies
console_query = enriched_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

spark.streams.awaitAnyTermination()