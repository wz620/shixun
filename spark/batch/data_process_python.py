"""
纯 Python 数据处理脚本 - 无需 Spark

功能:
1. Open-Meteo API 数据清洗与统计
2. UCI 五城市数据清洗与统计
3. 将数据写入 MySQL

这个脚本可以直接在本地 Python 环境运行，不需要 Spark 集群。
"""

import json
import csv
from pathlib import Path
from datetime import datetime

import pandas as pd
import pymysql

BASE_DIR = Path(__file__).resolve().parent.parent.parent
DATA_DIR = BASE_DIR / "data" / "raw"

# ============ MySQL ============
def get_conn():
    return pymysql.connect(
        host="localhost",
        user="root",
        password="root",
        database="air_quality_db",
        charset="utf8mb4",
        autocommit=False,
    )


def load_api_data():
    """加载 Open-Meteo API 采集数据"""
    jsonl_files = list(DATA_DIR.glob("openmeteo_records_*.jsonl"))
    if not jsonl_files:
        print("未找到 API 数据文件")
        return None

    # 使用最新的文件
    latest = sorted(jsonl_files)[-1]
    print(f"加载 API 数据: {latest}")

    records = []
    with open(latest, "r", encoding="utf-8") as f:
        for line in f:
            records.append(json.loads(line))

    df = pd.DataFrame(records)
    print(f"API 数据行数: {len(df)}")
    return df


def analyze_api_data(df):
    """分析 API 数据质量"""
    if df is None or df.empty:
        return

    print("\n" + "=" * 60)
    print("API 数据质量分析")
    print("=" * 60)

    # 去重
    before = len(df)
    df = df.drop_duplicates(subset=["latitude", "longitude", "time"])
    print(f"去重: {before} -> {len(df)}")

    # 格网点
    grids = df[["latitude", "longitude"]].drop_duplicates()
    print(f"实际格网点数: {len(grids)}")

    # 污染物字段质量
    pollutant_fields = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone"]
    print("\n各字段缺失率:")
    for field in pollutant_fields:
        missing = df[field].isna().sum()
        rate = missing / len(df) * 100
        print(f"  {field:25s}: 缺失 {missing:5d} ({rate:.2f}%)")

    # 有效记录
    mask = df[pollutant_fields].notna().all(axis=1)
    valid = df[mask]
    print(f"\n六种污染物均非空的有效记录: {len(valid)}")

    # 时间范围
    print(f"时间范围: {df['time'].min()} ~ {df['time'].max()}")

    # 格网统计
    grid_stats = valid.groupby(["latitude", "longitude"]).agg(
        record_count=("time", "count"),
        avg_pm2_5=("pm2_5", "mean"),
        max_pm2_5=("pm2_5", "max"),
        min_pm2_5=("pm2_5", "min"),
    ).round(2)
    print(f"\n格网统计 (前5行):")
    print(grid_stats.head())

    return df, valid


def load_uci_data():
    """加载 UCI 五城市 PM2.5 数据"""
    CITIES = ["Beijing", "Chengdu", "Guangzhou", "Shanghai", "Shenyang"]
    CITY_CN = {"Beijing": "北京", "Chengdu": "成都", "Guangzhou": "广州", "Shanghai": "上海", "Shenyang": "沈阳"}

    all_dfs = []
    for city in CITIES:
        csv_file = list(DATA_DIR.glob(f"{city}*.csv"))[0]
        df = pd.read_csv(csv_file)
        df["city"] = city
        df["event_time"] = pd.to_datetime(
            df["year"].astype(str) + "-" +
            df["month"].astype(str).str.zfill(2) + "-" +
            df["day"].astype(str).str.zfill(2) + " " +
            df["hour"].astype(str).str.zfill(2),
            format="%Y-%m-%d %H"
        )

        # PM_US Post 缺失值
        pm_missing = df["PM_US Post"].isna().sum()
        pm_rate = pm_missing / len(df) * 100
        print(f"{CITY_CN[city]}: {len(df)} 行, PM_US Post 缺失 {pm_missing} ({pm_rate:.2f}%)")

        all_dfs.append(df)

    combined = pd.concat(all_dfs, ignore_index=True)
    print(f"五城市合计: {len(combined)} 行")
    return combined


def analyze_uci_data(df):
    """分析 UCI 数据"""
    print("\n" + "=" * 60)
    print("UCI 五城市 PM2.5 数据分析")
    print("=" * 60)

    CITIES = ["Beijing", "Chengdu", "Guangzhou", "Shanghai", "Shenyang"]
    CITY_CN = {"Beijing": "北京", "Chengdu": "成都", "Guangzhou": "广州", "Shanghai": "上海", "Shenyang": "沈阳"}

    # 时间范围
    for city in CITIES:
        sub = df[df["city"] == city]
        print(f"{CITY_CN[city]}: {len(sub)} 行, "
              f"时间 {sub['event_time'].min()} ~ {sub['event_time'].max()}")

    # 北京数据集划分
    beijing = df[df["city"] == "Beijing"].copy()
    beijing["year"] = beijing["event_time"].dt.year

    train = beijing[beijing["year"] <= 2013]
    valid = beijing[beijing["year"] == 2014]
    test = beijing[beijing["year"] == 2015]

    print(f"\n北京 PM_US Post 数据集划分:")
    print(f"  训练集 (2010-2013): {len(train)} 行")
    print(f"  验证集 (2014):      {len(valid)} 行")
    print(f"  测试集 (2015):      {len(test)} 行")

    for name, sub in [("训练集", train), ("验证集", valid), ("测试集", test)]:
        pm = sub["PM_US Post"].dropna()
        print(f"  {name}: PM avg={pm.mean():.2f}, max={pm.max():.2f}, min={pm.min():.2f}")

    return df, beijing


def write_to_mysql(api_df, uci_df):
    """将数据写入 MySQL"""
    try:
        conn = get_conn()
        print("\n连接 MySQL 成功")

        with conn.cursor() as cursor:
            # API 数据
            if api_df is not None:
                valid = api_df[api_df[["pm2_5", "pm10", "carbon_monoxide",
                                       "nitrogen_dioxide", "sulphur_dioxide", "ozone"]].notna().all(axis=1)].copy()
                print(f"写入 API 有效数据: {len(valid)} 行")

                cursor.execute("DELETE FROM api_air_quality")

                rows = []
                for _, r in valid.iterrows():
                    rows.append((
                        float(r["latitude"]), float(r["longitude"]),
                        r.get("query_latitude"), r.get("query_longitude"),
                        pd.to_datetime(r["time"]), r.get("timezone", "Asia/Shanghai"),
                        r["pm2_5"], r["pm10"], r["carbon_monoxide"],
                        r["nitrogen_dioxide"], r["sulphur_dioxide"], r["ozone"],
                        datetime.now(), "CAMS Global 模式格点数据"
                    ))

                    if len(rows) >= 1000:
                        cursor.executemany(
                            "INSERT IGNORE INTO api_air_quality "
                            "(latitude, longitude, query_latitude, query_longitude, time, timezone, "
                            "pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone, "
                            "collection_time, data_type) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            rows
                        )
                        rows = []

                if rows:
                    cursor.executemany(
                        "INSERT IGNORE INTO api_air_quality "
                        "(latitude, longitude, query_latitude, query_longitude, time, timezone, "
                        "pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone, "
                        "collection_time, data_type) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        rows
                    )

                print("API 数据已写入 MySQL")

            # UCI 数据
            if uci_df is not None:
                print(f"写入 UCI 数据: {len(uci_df)} 行")

                cursor.execute("DELETE FROM uci_pm25")

                rows = []
                for _, r in uci_df.iterrows():
                    rows.append((
                        r["city"], r["year"], r["month"], r["day"], r["hour"],
                        r["event_time"], r.get("season"),
                        r.get("PM_US Post"),
                        r.get("DEWP"), r.get("HUMI"), r.get("PRES"), r.get("TEMP"),
                        r.get("cbwd"), r.get("Iws"), r.get("precipitation"), r.get("Iprec")
                    ))

                    if len(rows) >= 1000:
                        cursor.executemany(
                            "INSERT INTO uci_pm25 "
                            "(city, year, month, day, hour, event_time, season, "
                            "pm_us_post, dew_point, humidity, pressure, temperature, "
                            "cbwd, iws, precipitation, iprec) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            rows
                        )
                        rows = []

                if rows:
                    cursor.executemany(
                        "INSERT INTO uci_pm25 "
                        "(city, year, month, day, hour, event_time, season, "
                        "pm_us_post, dew_point, humidity, pressure, temperature, "
                        "cbwd, iws, precipitation, iprec) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        rows
                    )

                print("UCI 数据已写入 MySQL")

            conn.commit()
        conn.close()
        print("\nMySQL 写入完成！")

    except Exception as e:
        print(f"MySQL 写入失败: {e}")
        print("提示: 请确保 MySQL 已启动并运行 sql/01-schema.sql 建表")


def main():
    print("=" * 60)
    print("纯 Python 数据处理脚本")
    print("=" * 60)

    # 1. API 数据
    api_df = load_api_data()
    api_df, api_valid = analyze_api_data(api_df) if api_df is not None else (None, None)

    # 2. UCI 数据
    uci_df = load_uci_data()
    uci_df, beijing = analyze_uci_data(uci_df)

    # 3. 写入 MySQL
    # write_to_mysql(api_df, uci_df)  # 需要 MySQL 运行时取消注释

    print("\n" + "=" * 60)
    print("数据处理完成！")
    print("=" * 60)


if __name__ == "__main__":
    main()
