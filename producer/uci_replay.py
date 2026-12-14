"""
Kafka Producer - UCI 北京 PM2.5 历史数据回放 (纯 Python)

⚠️  历史数据回放，不是真实实时监测！
运行: python3 /tmp/air_quality/producer_uci.py pm25_replay
"""
import sys
import json
import time
from pathlib import Path
import subprocess, os
import csv
from kafka import KafkaProducer

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "pm25_replay"
BOOTSTRAP = sys.argv[2] if len(sys.argv) > 2 else "kafka:9092"
SPEED = 500  # 回放速度倍数

print("=" * 60)
print(f"Kafka Producer (纯 Python) - UCI 北京 PM2.5 历史数据回放")
print(f"  Topic: {TOPIC}  Speed: {SPEED}x")
print("⚠️  历史数据回放，不是真实实时监测！")
print("=" * 60)

# 1) 先检查 /tmp 是否有缓存
import subprocess, os
CSV_LOCAL = "/tmp/beijing_pm.csv"
if not os.path.exists(CSV_LOCAL):
    print("  从 HDFS 拉取北京数据...")
    subprocess.check_call(
        ["/opt/hadoop/bin/hdfs", "dfs", "-get",
         "hdfs://namenode:9000/lab/air_quality/raw/uci/BeijingPM.csv", CSV_LOCAL]
    )
else:
    print(f"  使用本地缓存 {CSV_LOCAL}")

# 2) 解析 CSV（跳过 NA，按时间排序）
import csv
rows = []
with open(CSV_LOCAL, "r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for r in reader:
        pm = r.get("PM_US Post", "").strip()
        if pm == "" or pm == "NA":
            continue
        try:
            y, m, d, h = int(r["year"]), int(r["month"]), int(r["day"]), int(r["hour"])
            rows.append({
                "ts": f"{y:04d}-{m:02d}-{d:02d}T{h:02d}:00",
                "pm": float(pm),
                "dew": float(r["DEWP"]) if r["DEWP"] and r["DEWP"] != "NA" else None,
                "hum": float(r["HUMI"]) if r["HUMI"] and r["HUMI"] != "NA" else None,
                "pres": float(r["PRES"]) if r["PRES"] and r["PRES"] != "NA" else None,
                "temp": float(r["TEMP"]) if r["TEMP"] and r["TEMP"] != "NA" else None,
                "ws": float(r["Iws"]) if r["Iws"] and r["Iws"] != "NA" else None,
            })
        except Exception:
            pass

rows.sort(key=lambda x: x["ts"])
print(f"  有效事件数: {len(rows)}")

# 3) 发送到 Kafka
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

interval = 3600 / SPEED
sent = 0
errors = 0
start = time.time()

for r in rows:
    event = {
        "event_time": r["ts"],
        "source": "UCI_PM25_FIVE_CITIES",
        "event_type": "pm25_hourly_replay",
        "is_replay": True,
        "city": "Beijing",
        "payload": {
            "pm_us_post": r["pm"],
            "dew_point": r["dew"],
            "humidity": r["hum"],
            "pressure": r["pres"],
            "temperature": r["temp"],
            "wind_speed": r["ws"],
        },
    }
    try:
        producer.send(TOPIC, value=event).get(timeout=10)
        sent += 1
    except Exception as e:
        errors += 1
        if errors <= 3:
            print(f"  ERROR: {e}")
    time.sleep(interval)
    if sent % 5000 == 0:
        print(f"  已发送 {sent}/{len(rows)}")

producer.flush()
producer.close()
total = time.time() - start
print(f"\nPRODUCER_DONE sent={sent} errors={errors} 耗时={total:.1f}s ({sent/total:.0f}/s)")
