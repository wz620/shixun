"""
下载 UCI 五城市 PM2.5 历史数据集
数据源: https://archive.ics.uci.edu/dataset/394/pm2%2B5%2Bdata%2Bof%2Bfive%2Bchinese%2Bcities
"""

import urllib.request
import zipfile
import io
from pathlib import Path

OUTPUT_DIR = Path(__file__).parent.parent / "data" / "raw"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# UCI 数据集下载链接（直接下载 zip）
DATASET_URL = "https://archive.ics.uci.edu/static/public/394/pm2+5+data+of+five+chinese+cities.zip"

def download_and_extract():
    print(f"正在下载 UCI 五城市 PM2.5 数据集...")
    print(f"URL: {DATASET_URL}")

    try:
        req = urllib.request.Request(DATASET_URL, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        })
        with urllib.request.urlopen(req, timeout=300) as resp:
            zip_data = resp.read()

        print(f"下载完成，大小: {len(zip_data) / 1024:.1f} KB")

        # 解压
        with zipfile.ZipFile(io.BytesIO(zip_data)) as zf:
            zf.extractall(OUTPUT_DIR)
            print(f"解压完成，文件列表:")
            for name in zf.namelist():
                print(f"  {name}")

        # 检查解压后的 CSV 文件
        csv_files = list(OUTPUT_DIR.glob("*.csv"))
        if not csv_files:
            # 可能在子目录
            csv_files = list(OUTPUT_DIR.rglob("*.csv"))

        print(f"\n找到 {len(csv_files)} 个 CSV 文件:")
        total_rows = 0
        for f in csv_files:
            with open(f, "r", encoding="utf-8", errors="replace") as fh:
                rows = sum(1 for _ in fh) - 1  # 减去表头
            total_rows += rows
            print(f"  {f.name}: {rows} 行")

        print(f"\n总行数: {total_rows}")

        return csv_files

    except Exception as e:
        print(f"下载失败: {e}")
        print("\n如果 UCI 官网无法访问，可以尝试手动下载:")
        print("  1. 访问 https://archive.ics.uci.edu/dataset/394/pm2+5+data+of+five+chinese+cities")
        print("  2. 点击下载按钮获取 ZIP 文件")
        print(f"  3. 解压到 {OUTPUT_DIR}")
        return None


if __name__ == "__main__":
    download_and_extract()
