"""
城市空气质量数据采集程序
调用 Open-Meteo Air Quality API 获取 CAMS Global 格点数据

数据源: https://open-meteo.com/en/docs/air-quality-api
数据性质: CAMS Global 模式格点产品，约0.4°（约45 km），原生时间分辨率3小时
采集范围: 北京及周边示例区
唯一键: API 实际返回的 latitude + longitude + hourly.time
"""

import json
import time
import logging
from datetime import datetime
from pathlib import Path

import requests

# ============ 配置 ============
API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

# 12组配对坐标：纬度[38.8,39.6,40.4,41.2] × 经度[115.0,115.8,116.6]
LATITUDES = [38.8, 38.8, 38.8, 39.6, 39.6, 39.6, 40.4, 40.4, 40.4, 41.2, 41.2, 41.2]
LONGITUDES = [115.0, 115.8, 116.6, 115.0, 115.8, 116.6, 115.0, 115.8, 116.6, 115.0, 115.8, 116.6]

HOURLY_VARS = "pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone"

PARAMS = {
    "latitude": ",".join(str(v) for v in LATITUDES),
    "longitude": ",".join(str(v) for v in LONGITUDES),
    "domains": "cams_global",
    "cell_selection": "nearest",
    "timezone": "Asia/Shanghai",
    "forecast_days": 5,
    "hourly": HOURLY_VARS,
}

OUTPUT_DIR = Path(__file__).parent.parent / "data" / "raw"
LOG_DIR = Path(__file__).parent.parent / "data" / "logs"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

# ============ 日志配置 ============
timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
log_file = LOG_DIR / f"collector_{timestamp_str}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_file, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("air_quality_collector")


def fetch_with_retry(params: dict, max_retries: int = 3):
    """带重试的 API 请求"""
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"请求 API (第 {attempt} 次)")
            resp = requests.get(API_URL, params=params, timeout=60)
            logger.info(f"HTTP {resp.status_code}")

            if resp.status_code == 429:
                wait = 10 * attempt
                logger.warning(f"触发限流 (429)，等待 {wait}s 后重试")
                time.sleep(wait)
                continue

            if resp.status_code >= 500:
                wait = 5 * attempt
                logger.warning(f"服务端错误 ({resp.status_code})，等待 {wait}s 后重试")
                time.sleep(wait)
                continue

            resp.raise_for_status()
            return resp.json()

        except requests.exceptions.RequestException as e:
            logger.error(f"请求失败: {e}")
            if attempt < max_retries:
                time.sleep(3 * attempt)
            else:
                raise

    raise RuntimeError("达到最大重试次数")


def parse_api_response(raw) -> list:
    """
    解析 API 响应

    Open-Meteo API 多坐标请求返回列表:
    [
      {
        "latitude": 38.800003,
        "longitude": 115.0,
        "hourly": {
          "time": ["2026-12-07T00:00", ...],
          "pm2_5": [12.3, 15.6, ...],  # 一维数组，每格点独立
          "pm10": [...],
          "carbon_monoxide": [...],
          ...
        },
        ...
      },
      ...
    ]
    """
    logger.info("开始解析 API 响应...")

    # 统一处理：确保 raw 是列表
    if isinstance(raw, dict):
        raw_list = [raw]
    elif isinstance(raw, list):
        raw_list = raw
    else:
        raise ValueError(f"意外的响应类型: {type(raw)}")

    n_grids = len(raw_list)
    logger.info(f"API 返回 {n_grids} 个实际格网坐标")

    records = []
    seen_keys = set()  # 去重键: (lat, lon, time)

    pollutant_map = {
        "pm2_5": "pm2_5",
        "pm10": "pm10",
        "carbon_monoxide": "carbon_monoxide",
        "nitrogen_dioxide": "nitrogen_dioxide",
        "sulphur_dioxide": "sulphur_dioxide",
        "ozone": "ozone",
    }

    for grid_data in raw_list:
        grid_lat = grid_data.get("latitude")
        grid_lon = grid_data.get("longitude")
        timezone = grid_data.get("timezone", "Asia/Shanghai")
        hourly = grid_data.get("hourly", {})

        times = hourly.get("time", [])
        if not times:
            logger.warning(f"格点 ({grid_lat}, {grid_lon}) 无时间数据，跳过")
            continue

        # 获取各污染物数组（一维）
        pollutant_arrays = {}
        for field, hourly_key in pollutant_map.items():
            pollutant_arrays[field] = hourly.get(hourly_key, [])

        logger.info(f"格点 ({grid_lat:.4f}, {grid_lon:.4f}): {len(times)} 个时间点")

        for t_idx, time_val in enumerate(times):
            # 去重键
            dedup_key = (round(grid_lat, 4), round(grid_lon, 4), time_val)
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)

            # 提取各污染物值
            values = {}
            for field, arr in pollutant_arrays.items():
                if t_idx < len(arr):
                    values[field] = arr[t_idx]
                else:
                    values[field] = None

            record = {
                "latitude": grid_lat,
                "longitude": grid_lon,
                "time": time_val,
                "timezone": timezone,
                "collection_time": datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
                "pm2_5": values["pm2_5"],
                "pm10": values["pm10"],
                "carbon_monoxide": values["carbon_monoxide"],
                "nitrogen_dioxide": values["nitrogen_dioxide"],
                "sulphur_dioxide": values["sulphur_dioxide"],
                "ozone": values["ozone"],
            }
            records.append(record)

    logger.info(f"解析完成，共 {len(records)} 条原始记录（去重后）")
    return records


def filter_valid_records(records: list) -> list:
    """过滤出六种污染物字段均非空的有效记录"""
    pollutant_fields = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone"]
    valid = [r for r in records if all(r.get(f) is not None for f in pollutant_fields)]

    skipped = len(records) - len(valid)
    logger.info(f"有效记录: {len(valid)}/{len(records)} (跳过 {skipped} 条含空值)")
    return valid


def save_raw_response(raw, timestamp_str: str):
    """保存原始 API JSON 响应"""
    raw_path = OUTPUT_DIR / f"openmeteo_raw_{timestamp_str}.json"
    with open(raw_path, "w", encoding="utf-8") as f:
        json.dump(raw, f, ensure_ascii=False, indent=2)
    logger.info(f"原始响应已保存: {raw_path}")


def save_structured_data(records: list, timestamp_str: str):
    """保存结构化数据为 JSONL"""
    jsonl_path = OUTPUT_DIR / f"openmeteo_records_{timestamp_str}.jsonl"
    with open(jsonl_path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    logger.info(f"结构化数据已保存: {jsonl_path}")
    return jsonl_path


def save_summary(valid_records: list, all_records: list, timestamp_str: str):
    """保存采集统计摘要"""
    # 统计每种污染物的有效值数量和缺失率
    pollutant_fields = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone"]
    total = len(all_records)

    field_stats = {}
    for field in pollutant_fields:
        non_null = sum(1 for r in all_records if r.get(field) is not None)
        field_stats[field] = {
            "non_null_count": non_null,
            "missing_count": total - non_null,
            "missing_rate": round((total - non_null) / total * 100, 2) if total > 0 else 0,
        }

    # 统计格网坐标数
    grids = set()
    for r in all_records:
        grids.add((round(r["latitude"], 4), round(r["longitude"], 4)))

    summary = {
        "collection_time": datetime.now().isoformat(),
        "total_records_after_dedup": len(all_records),
        "valid_records_all_non_null": len(valid_records),
        "unique_grid_count": len(grids),
        "grid_coordinates": [{"lat": lat, "lon": lon} for lat, lon in sorted(grids)],
        "time_range": {
            "start": min(r["time"] for r in all_records) if all_records else None,
            "end": max(r["time"] for r in all_records) if all_records else None,
        },
        "field_quality": field_stats,
        "data_source": {
            "name": "Open-Meteo Air Quality API / CAMS Global",
            "api_url": API_URL,
            "domains": "cams_global",
            "cell_selection": "nearest",
            "forecast_days": 5,
            "note": "CAMS Global 模式格点产品，约0.4°(~45km)，原生3小时分辨率；API返回小时序列",
        },
    }

    summary_path = OUTPUT_DIR / f"openmeteo_summary_{timestamp_str}.json"
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    logger.info(f"采集摘要已保存: {summary_path}")

    # 控制台输出摘要
    logger.info("=" * 60)
    logger.info(f"采集摘要")
    logger.info(f"  去重后总记录数: {len(all_records)}")
    logger.info(f"  有效记录(六字段非空): {len(valid_records)}")
    logger.info(f"  实际格网点数: {len(grids)}")
    logger.info(f"  时间范围: {summary['time_range']['start']} ~ {summary['time_range']['end']}")
    logger.info("-" * 60)
    logger.info("各字段质量:")
    for field, stats in field_stats.items():
        logger.info(f"  {field:25s}: 非空 {stats['non_null_count']:5d}, 缺失 {stats['missing_count']:5d} ({stats['missing_rate']:.2f}%)")
    logger.info("=" * 60)

    return summary


def main():
    logger.info("=" * 60)
    logger.info("Open-Meteo Air Quality API 数据采集开始")
    logger.info(f"采集时间: {datetime.now()}")
    logger.info(f"请求参数: 12组笛卡尔积坐标, domains=cams_global, forecast_days=5")
    logger.info("=" * 60)

    # 1. 请求 API
    raw_data = fetch_with_retry(PARAMS)

    # 2. 保存原始响应
    save_raw_response(raw_data, timestamp_str)

    # 3. 解析响应
    all_records = parse_api_response(raw_data)

    if not all_records:
        logger.error("解析后无记录，程序终止")
        return

    # 4. 过滤有效记录
    valid_records = filter_valid_records(all_records)

    # 5. 保存结构化数据
    save_structured_data(valid_records, timestamp_str)

    # 6. 统计摘要
    summary = save_summary(valid_records, all_records, timestamp_str)

    logger.info(f"采集完成！有效记录 {len(valid_records)} 条")
    logger.info(f"日志文件: {log_file}")

    return valid_records, summary


if __name__ == "__main__":
    main()
