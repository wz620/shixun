"""
Spark Structured Streaming - PM2.5 窗口统计

⚠️  处理历史数据回放事件流，不是真实实时监测！
运行: spark-submit --master local[*] --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.2 /tmp/air_quality/stream.py <topic> <run_id>
"""
import sys
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

parser = argparse.ArgumentParser()
parser.add_argument("topic")
parser.add_argument("run_id")
parser.add_argument("--bootstrap-servers", default="kafka:9092")
parser.add_argument("--window-minutes", type=int, default=5)
args = parser.parse_args()

sys.path.insert(0, "/lab/app")

schema = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("is_replay", T.BooleanType()),
    T.StructField("city", T.StringType()),
    T.StructField("payload", T.StructType([
        T.StructField("pm_us_post", T.DoubleType()),
        T.StructField("dew_point", T.DoubleType()),
        T.StructField("humidity", T.DoubleType()),
        T.StructField("pressure", T.DoubleType()),
        T.StructField("temperature", T.DoubleType()),
        T.StructField("wind_speed", T.DoubleType()),
    ])),
])

spark = SparkSession.builder \
    .appName(f"air-quality-stream-{args.run_id}") \
    .config("spark.sql.session.timeZone", "Asia/Shanghai") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print(f"Spark Streaming - PM2.5 窗口统计")
print(f"  Topic: {args.topic}  Run: {args.run_id}")
print(f"  Window: {args.window_minutes}min  Watermark: 2min")
print("=" * 60)

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", args.bootstrap_servers) \
    .option("subscribe", args.topic) \
    .option("startingOffsets", "latest") \
    .load()

events = raw \
    .select(F.from_json(F.col("value").cast("string"), schema).alias("e")) \
    .select("e.*") \
    .withColumn("ts", F.to_timestamp("event_time")) \
    .withColumn("pm25", F.col("payload.pm_us_post")) \
    .filter("ts IS NOT NULL AND pm25 IS NOT NULL")

stats = events \
    .withWatermark("ts", "2 minutes") \
    .groupBy(F.window("ts", f"{args.window_minutes} minutes"), "city") \
    .agg(
        F.count("*").alias("event_count"),
        F.round(F.avg("pm25"), 2).alias("avg_pm2_5"),
        F.round(F.max("pm25"), 2).alias("max_pm2_5"),
        F.round(F.min("pm25"), 2).alias("min_pm2_5"),
    )

def save_batch(frame, batch_id):
    from db import connect
    rows = frame.select(
        F.col("window.start").alias("window_start"),
        "city", "avg_pm2_5", "max_pm2_5", "min_pm2_5", "event_count"
    ).collect()
    if not rows:
        return
    try:
        with connect() as conn:
            with conn.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO realtime_statistics "
                    "(run_id, window_start, city, avg_pm2_5, max_pm2_5, min_pm2_5, event_count, is_replay) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,1) "
                    "ON DUPLICATE KEY UPDATE "
                    "avg_pm2_5=VALUES(avg_pm2_5), max_pm2_5=VALUES(max_pm2_5), "
                    "min_pm2_5=VALUES(min_pm2_5), event_count=VALUES(event_count)",
                    [(args.run_id, r.window_start, r.city, r.avg_pm2_5, r.max_pm2_5,
                      r.min_pm2_5, r.event_count) for r in rows]
                )
            conn.commit()
        print(f"  STREAM_BATCH {batch_id}: +{len(rows)} rows")
    except Exception as e:
        print(f"  STREAM_BATCH {batch_id} ERROR: {e}")

query = stats.writeStream \
    .outputMode("update") \
    .foreachBatch(save_batch) \
    .trigger(processingTime="10 seconds") \
    .start()

print("STREAM_READY - 等待事件 (Ctrl+C 停止)")
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    print("STREAM_STOPPED")
