from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, from_unixtime
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("WeatherStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("city",        StringType()),
    StructField("timestamp",   LongType()),
    StructField("temperature", FloatType()),
    StructField("humidity",    FloatType()),
    StructField("pressure",    FloatType()),
    StructField("wind_speed",  FloatType()),
    StructField("description", StringType())
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "weather_raw") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = raw_stream \
    .select(from_json(col("value").cast("string"), schema).alias("d")) \
    .select("d.*") \
    .withColumn("timestamp", from_unixtime(col("timestamp")).cast(TimestampType()))

def write_to_clickhouse(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:clickhouse://clickhouse:8123/weather") \
        .option("dbtable", "readings") \
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver") \
        .mode("append") \
        .save()
    print(f"✅ Batch {batch_id}: wrote {batch_df.count()} rows to ClickHouse")

query = parsed.writeStream \
    .foreachBatch(write_to_clickhouse) \
    .option("checkpointLocation", "/tmp/ch_checkpoint") \
    .trigger(processingTime="30 seconds") \
    .start()

print("🚀 Streaming started. Waiting for data...")
query.awaitTermination()