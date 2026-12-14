"""
Spark 批处理 - Open-Meteo API 空气质量模式数据清洗

运行: spark-submit --master local[*] /tmp/air_quality/batch_api_clean.py
"""
import sys
sys.path.insert(0, "/lab/app")

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window
from db import connect

HDFS_RAW = "hdfs://namenode:9000/lab/air_quality/raw/api/api_records.jsonl"
HDFS_CLEAN = "hdfs://namenode:9000/lab/air_quality/clean/api"

spark = SparkSession.builder \
    .appName("air-quality-batch-api") \
    .config("spark.sql.session.timeZone", "Asia/Shanghai") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("Spark 批处理: Open-Meteo API 数据清洗")
print("=" * 60)

# ============ 1. 读取 HDFS JSONL ============
df = spark.read.json(HDFS_RAW)
total_raw = df.count()
print(f"HDFS 原始行数: {total_raw}")

# ============ 2. 去重 (按格网坐标 × 小时) ============
dedup_df = df.dropDuplicates(["latitude", "longitude", "time"])
print(f"去重后: {dedup_df.count()}")

# ============ 3. 有效记录 (六种污染物均非空) ============
all_non_null = dedup_df.filter(
    F.col("time").isNotNull() &
    F.col("pm2_5").isNotNull() & F.col("pm10").isNotNull() &
    F.col("carbon_monoxide").isNotNull() & F.col("nitrogen_dioxide").isNotNull() &
    F.col("sulphur_dioxide").isNotNull() & F.col("ozone").isNotNull()
)
print(f"六种污染物均非空: {all_non_null.count()}")

# ============ 4. 写入 HDFS clean ============
all_non_null.write.mode("overwrite").parquet(HDFS_CLEAN)
print(f"清洗结果已写入 HDFS: {HDFS_CLEAN}")

# ============ 5. 写入 MySQL 统计 ============
# 格网点统计
grid_stats = all_non_null.groupBy("latitude", "longitude").agg(
    F.count("*").alias("record_count"),
    F.round(F.avg("pm2_5"), 2).alias("avg_pm2_5"),
    F.round(F.avg("pm10"), 2).alias("avg_pm10"),
    F.round(F.max("pm2_5"), 2).alias("max_pm2_5"),
    F.round(F.min("pm2_5"), 2).alias("min_pm2_5"),
).orderBy("latitude", "longitude")

print(f"\n格网统计 ({grid_stats.count()} 个格点):")
grid_stats.show(grid_stats.count(), truncate=False)

time_range = all_non_null.agg(
    F.min("time").alias("earliest"),
    F.max("time").alias("latest"),
).collect()[0]
print(f"时间范围: {time_range['earliest']} ~ {time_range['latest']}")

# ===== MySQL 写入 =====
with connect() as conn:
    with conn.cursor() as cursor:
        # 先把全部有效记录写入 api_air_quality
        rows = all_non_null.collect()
        cursor.executemany(
            "INSERT IGNORE INTO api_air_quality "
            "(latitude, longitude, query_latitude, query_longitude, time, timezone, "
            "pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone, "
            "collection_time, data_type) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [(r.latitude, r.longitude, None, None, r.time,
              getattr(r, 'timezone', 'Asia/Shanghai'),
              r.pm2_5, r.pm10, r.carbon_monoxide, r.nitrogen_dioxide, r.sulphur_dioxide, r.ozone,
              getattr(r, 'collection_time', None), 'CAMS模式数据') for r in rows]
        )

        # 批处理统计
        cursor.execute("DELETE FROM batch_statistics WHERE task_name='api_data_clean'")
        cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                       "VALUES (%s,%s,%s,%s)",
                       ("api_data_clean", "total_raw", str(total_raw), "HDFS原始行数"))
        cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                       "VALUES (%s,%s,%s,%s)",
                       ("api_data_clean", "valid_all_non_null", str(all_non_null.count()), "六污染物均非空有效行数"))
        cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                       "VALUES (%s,%s,%s,%s)",
                       ("api_data_clean", "time_range",
                        f"{time_range['earliest']} ~ {time_range['latest']}", "时间范围"))

        for gs in grid_stats.collect():
            cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                           "VALUES (%s,%s,%s,%s)",
                           ("api_data_clean", f"grid_{gs.latitude:.4f}_{gs.longitude:.4f}",
                            f"count={gs.record_count}, avg_pm25={gs.avg_pm2_5}, max_pm25={gs.max_pm2_5}",
                            f"格网 ({gs.latitude:.2f},{gs.longitude:.2f})"))
    conn.commit()

print("\n✓ 已写入 MySQL api_air_quality + batch_statistics")
spark.stop()
print("BATCH_API_DONE")
