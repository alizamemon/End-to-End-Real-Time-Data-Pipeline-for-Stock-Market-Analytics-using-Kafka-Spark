import os
from pyspark.sql import SparkSession

# Kal wala socket error bypass karne ke liye
os.environ['PYSPARK_GATEWAY_SECRET'] = "1"

spark = SparkSession.builder \
    .appName("StockTest") \
    .master("local[*]") \
    .getOrCreate()

print("Success! Spark Session created.")
spark.stop()