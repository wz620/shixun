"""
Spark 批处理 - UCI 五城市 PM2.5 历史数据清洗 + 写入 MySQL

运行: spark-submit --master local[*] /tmp/air_quality/batch_uci_clean.py
"""
import sys
sys.path.insert(0, "/lab/app")

from pyspark.sql import SparkSession, functions as F
from functools import reduce
from db import connect

HDFS_UCI_DIR = "hdfs://namenode:9000/lab/air_quality/raw/uci"

spark = SparkSession.builder \
    .appName("air-quality-batch-uci") \
    .config("spark.sql.session.timeZone", "Asia/Shanghai") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("Spark 批处理: UCI 五城市 PM2.5 历史数据")
print("=" * 60)

CITIES = ["Beijing", "Chengdu", "Guangzhou", "Shanghai", "Shenyang"]

all_dfs = []

for city in CITIES:
    path = f"{HDFS_UCI_DIR}/{city}PM.csv"
    df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    # 去掉各城市特有的站名列，只保留公共列
    df = df.select("year", "month", "day", "hour", "season", "PM_US Post",
                   "DEWP", "HUMI", "PRES", "TEMP", "cbwd", "Iws", "precipitation", "Iprec")
    # 显式转数值列 (NA 字符串 cast 后会变 null)
    df = df.withColumn("year", F.col("year").cast("int")) \
           .withColumn("month", F.col("month").cast("int")) \
           .withColumn("day", F.col("day").cast("int")) \
           .withColumn("hour", F.col("hour").cast("int")) \
           .withColumn("season", F.col("season").cast("int")) \
           .withColumn("PM_US Post", F.col("PM_US Post").cast("double")) \
           .withColumn("DEWP", F.col("DEWP").cast("double")) \
           .withColumn("HUMI", F.col("HUMI").cast("double")) \
           .withColumn("PRES", F.col("PRES").cast("double")) \
           .withColumn("TEMP", F.col("TEMP").cast("double")) \
           .withColumn("Iws", F.col("Iws").cast("double")) \
           .withColumn("precipitation", F.col("precipitation").cast("double")) \
           .withColumn("Iprec", F.col("Iprec").cast("double"))
    df = df.withColumn("city", F.lit(city))
    df = df.withColumn(
        "event_time",
        F.to_timestamp(
            F.format_string("%d-%02d-%02d %02d",
                            F.col("year"), F.col("month"), F.col("day"), F.col("hour")),
            "yyyy-MM-dd HH"
        )
    )
    n_rows = df.count()
    n_pm_non_null = df.filter(F.col("PM_US Post").isNotNull()).count()
    pm_missing_rate = round((n_rows - n_pm_non_null) / n_rows * 100, 2)
    print(f"  {city:10s}: {n_rows:5d} 行, PM非空 {n_pm_non_null:5d}, 缺失率 {pm_missing_rate:6.2f}%")
    all_dfs.append(df)

combined = reduce(lambda a, b: a.union(b), all_dfs)
total_rows = combined.count()
print(f"  合计: {total_rows} 行")

# 北京数据集划分
beijing = combined.filter(F.col("city") == "Beijing")
beijing = beijing.withColumn("year", F.year("event_time"))
train = beijing.filter(F.col("year") <= 2013)
valid = beijing.filter(F.col("year") == 2014)
test = beijing.filter(F.col("year") == 2015)

print(f"\n北京 PM_US Post 数据集划分:")
print(f"  训练集 (2010-2013): {train.count()} 行")
print(f"  验证集 (2014):      {valid.count()} 行")
print(f"  测试集 (2015):      {test.count()} 行")

# ===== 写入 MySQL =====
with connect() as conn:
    with conn.cursor() as cursor:
        # 清空旧数据
        cursor.execute("DELETE FROM uci_pm25")

        # 批量写入（收集到 driver，分批提交）
        rows = combined.select(
            "city", "year", "month", "day", "hour", "event_time", "season",
            F.col("PM_US Post").alias("pm_us_post"),
            F.col("DEWP").alias("dew_point"),
            F.col("HUMI").alias("humidity"),
            F.col("PRES").alias("pressure"),
            F.col("TEMP").alias("temperature"),
            F.col("cbwd"), F.col("Iws").alias("iws"),
            F.col("precipitation"), F.col("Iprec").alias("iprec"),
        ).collect()

        BATCH = 1000
        for i in range(0, len(rows), BATCH):
            batch = rows[i:i + BATCH]
            cursor.executemany(
                "INSERT INTO uci_pm25 "
                "(city, year, month, day, hour, event_time, season, "
                "pm_us_post, dew_point, humidity, pressure, temperature, "
                "cbwd, iws, precipitation, iprec) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                [(r.city, r.year, r.month, r.day, r.hour, r.event_time, r.season,
                  r.pm_us_post, r.dew_point, r.humidity, r.pressure, r.temperature,
                  r.cbwd, r.iws, r.precipitation, r.iprec) for r in batch]
            )
            print(f"  已写入 {min(i + BATCH, len(rows))}/{len(rows)} 行")

        # 批处理统计
        cursor.execute("DELETE FROM batch_statistics WHERE task_name='uci_data_clean'")
        cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                       "VALUES (%s,%s,%s,%s)",
                       ("uci_data_clean", "total_rows", str(total_rows), "五城市合计行数"))
        for city in CITIES:
            cnt = combined.filter(F.col("city") == city).count()
            cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                           "VALUES (%s,%s,%s,%s)",
                           ("uci_data_clean", f"{city}_count", str(cnt), f"{city}行数"))
        cursor.execute("INSERT INTO batch_statistics (task_name, statistic_key, statistic_value, summary) "
                       "VALUES (%s,%s,%s,%s)",
                       ("uci_data_clean", "beijing_split",
                        f"train={train.count()}, valid={valid.count()}, test={test.count()}",
                        "北京数据集划分"))

    conn.commit()

print(f"\n✓ 已写入 MySQL uci_pm25 ({len(rows)} 行) + batch_statistics")
spark.stop()
print("BATCH_UCI_DONE")
