# 城市空气质量采集与预测分析系统

> 基于 **Hadoop 分布式集群 + Spark + Kafka + FastAPI + Vue 3** 的大数据全栈实训项目
> 分布式 HDFS 一主三从 · PyTorch LSTM 预测 · 五城市 PM2.5 分析

---

## 目录

- [一、项目概述](#一项目概述)
- [二、技术栈](#二技术栈)
- [三、系统架构](#三系统架构)
- [四、数据流程](#四数据流程)
- [五、目录结构](#五目录结构)
- [六、快速启动](#六快速启动)
- [七、详细运行步骤](#七详细运行步骤)
- [八、各模块说明](#八各模块说明)
- [九、API 接口文档](#九api-接口文档)
- [十、前端页面说明](#十前端页面说明)
- [十一、分布式 HDFS 详解](#十一分布式-hdfs-详解)
- [十二、常见问题 FAQ](#十二常见问题-faq)

---

## 一、项目概述

### 1.1 做了什么

本项目是一套完整的**大数据全栈项目**，覆盖从数据采集到可视化展示的全链路：

```
数据采集 → HDFS 分布式存储 → Spark 批/流处理 → Kafka 消息队列
    → PyTorch LSTM 建模 → FastAPI 后端 → Vue 3 前端可视化
```

### 1.2 核心能力

| 能力 | 说明 |
|------|------|
| **数据采集** | Open-Meteo CAMS Global API（实时格网污染物） + UCI PM2.5 五城市历史数据 |
| **分布式存储** | Hadoop 3.4.1 HDFS，**1 NameNode + 3 DataNodes**，副本因子 2，总容量 2.95 TB |
| **批处理** | Spark SQL 清洗、去重、类型转换，入 MySQL 业务表 |
| **流处理** | Kafka + Spark Structured Streaming，5 分钟窗口统计 |
| **机器学习** | Persistence 基准 + **PyTorch LSTM**，测试集 RMSE 从 21.27 降到 **20.20**（+5.0%） |
| **API 服务** | FastAPI 16 个 REST 接口，MySQL 优先 + 本地 fallback |
| **可视化** | Vue 3 + ECharts，5 个页面展示综合大屏 / 格网地图 / 历史分析 / 模型分析 / 系统说明 |

### 1.3 数据规模

| 数据源 | 数据量 | 时间范围 |
|--------|-------:|----------|
| Open-Meteo API | 1,404 条 | 2026-12-07 ~ 2026-12-11 |
| UCI 五城市 PM2.5 | 262,920 行 | 2010 ~ 2015 |
| Kafka 历史回放事件 | 50,387 条 | 北京全量小时数据 |
| Spark Streaming 窗口统计 | 97 条 | 5 分钟窗口 |

---

## 二、技术栈

| 分类 | 技术 | 版本 | 用途 |
|------|------|------|------|
| 容器 | Docker / Docker Compose | latest | 大数据环境编排 |
| Hadoop | HDFS | 3.4.1 | 分布式文件存储（一主三从） |
| Spark | Spark SQL + Structured Streaming | 3.5.5 | 批处理 + 流处理 |
| 消息队列 | Apache Kafka | 4.3.1 | 实时数据管道 |
| 数据库 | MySQL | 8.4 | 业务数据持久化 |
| 后端 | FastAPI + Uvicorn | latest | REST API 服务 |
| 前端 | Vue 3 + ECharts 5 | latest | 数据可视化 |
| 建模 | PyTorch | latest | LSTM 时间序列预测 |
| 数据处理 | pandas / numpy / scikit-learn | latest | 数据清洗 + 基准模型 |

---

## 三、系统架构

```
╔═══════════════════════════════════════════════════════════╗
║                    Docker Compose 集群                      ║
║                                                           ║
║   ┌─────────────────────────────────────────┐             ║
║   │        🔴  NameNode (主节点)             │             ║
║   │        Hadoop 3.4.1                     │             ║
║   │        replication = 2                  │             ║
║   └──────────────┬──────────────────────────┘             ║
║                  │                                        ║
║          ╱───────┼───────╲                                ║
║         ▼        ▼        ▼                               ║
║   ┌─────────┐ ┌─────────┐ ┌─────────┐                    ║
║   │ DN #1   │ │ DN #2   │ │ DN #3   │                    ║
║   │ datanode│ │datanode1│ │datanode2│  Live (3) ✅        ║
║   └─────────┘ └─────────┘ └─────────┘                    ║
║                                                           ║
║   ┌──────────┐  ┌────────────┐  ┌────────────────────┐  ║
║   │ MySQL 8  │  │ Workspace  │  │ Kafka              │  ║
║   │practicum │  │Spark 3.5.5 │  │Topic: pm25_replay  │  ║
║   │:13316    │  │Python 3.12 │  │:9092               │  ║
║   └──────────┘  └────────────┘  └────────────────────┘  ║
╚═══════════════════════════════════════════════════════════╝
                            │
                            ▼ 本地进程
          ┌─────────────────────────────────┐
          │  FastAPI  :8001   16 个接口     │
          │  http.server :3001  Vue 3 前端  │
          └─────────────────────────────────┘
```

### 端口映射

| 服务 | 容器内端口 | 宿主机端口 | URL |
|------|-----------:|-----------:|-----|
| HDFS NameNode UI | 9870 | 19870 | http://127.0.0.1:19870/dfshealth.html |
| MySQL | 3306 | 13316 | 127.0.0.1:13316 |
| Kafka | 9092 | —（容器网络内） | kafka:9092 |
| **FastAPI 后端** | — | **8001** | http://127.0.0.1:8001 |
| **前端页面** | — | **3001** | http://127.0.0.1:3001/index.html |

---

## 四、数据流程

```
                           Open-Meteo CAMS Global API
                                     │
                              Python 采集脚本
                                     │
                          hdfs dfs -put ──▶ HDFS /lab/air_quality/raw/api
                                                    │
                                           Spark Batch 清洗
                                                    │
                                                  MySQL practicum.api_air_quality
                                                  (1,404 行 × 12 格网 × 6 污染物)


                                   UCI 五城市 PM2.5 CSV
                                     │
                              download_uci.py
                                     │
                          hdfs dfs -put ──▶ HDFS /lab/air_quality/raw/uci
                                                    │
                                           Spark Batch 清洗 + UNION ALL
                                                    │
                                                  MySQL practicum.uci_pm25
                                                  (262,920 行)


                                   MySQL uci_pm25 (北京 PM2.5)
                                     │
                             Kafka Producer 回放
                                     │
                              Kafka Topic pm25_replay
                                     │
                           Spark Structured Streaming
                           (5 分钟窗口统计)
                                     │
                           MySQL practicum.realtime_statistics
                           (97 条窗口统计)


                                   MySQL uci_pm25
                                     │
                           PyTorch LSTM 训练
                           seq_len=24, epochs=50
                                     │
                           model/artifacts/lstm_best.pt
                           test RMSE 20.20 (vs 基准 21.27)


                                   MySQL 全部业务表
                                     │
                              FastAPI :8001 (16 接口)
                                     │
                              Vue 3 + ECharts 前端
                                     │
                              http://127.0.0.1:3001
```

---

## 五、目录结构

```
air-quality-project/
│
├── 📂 crawler/                    # 数据采集
│   ├── collect_air_quality.py     #   Open-Meteo API 采集（1404 条）
│   └── download_uci.py            #   UCI PM2.5 五城市下载
│
├── 📂 spark/                      # Spark 处理
│   ├── batch/
│   │   ├── batch_api_clean.py     #   API 数据清洗 → MySQL
│   │   ├── batch_uci_clean.py     #   UCI 数据 UNION → MySQL
│   │   └── data_process_python.py #   纯 Python 版（备用）
│   └── streaming/
│       └── stream_pm25.py          #   Kafka + Spark Streaming 窗口统计
│
├── 📂 producer/                   # Kafka 生产者
│   └── uci_replay.py              #   北京 PM2.5 历史数据回放
│
├── 📂 model/                      # 机器学习
│   ├── train.py                   #   Persistence + PyTorch LSTM 训练
│   └── artifacts/                 #   训练产物（metrics + pt 权重，已 .gitignore）
│
├── 📂 backend/                    # FastAPI 后端
│   └── main.py                    #   16 个 REST API
│
├── 📂 frontend/                   # Vue 3 前端
│   └── index.html                 #   单文件 SPA（Vue 3 + ECharts 5）
│
├── 📂 distributed/                # 分布式 HDFS 配置
│   ├── hdfs-site.xml              #   replication=2，去除 hostname 硬编码
│   ├── core-site.xml              #   fs.defaultFS = hdfs://namenode:9000
│   ├── compose.override.yaml      #   新增 datanode1/datanode2
│   └── Start-Distributed.ps1      #   一键启停脚本
│
├── 📂 sql/
│   └── 01-schema.sql              #   MySQL 6 张业务表建表脚本
│
├── 📂 data/raw/                   # 原始数据备份（已 .gitignore 大文件）
│   ├── FiveCitiePMData.rar
│   └── openmeteo_records_*.jsonl
│
├── 📂 docs/                       # 文档
│   └── README.md                  #   本文档
│
├── .gitignore
└── requirements.txt               # Python 依赖（FastAPI / pandas / pyarrow / pymysql 等）
```

---

## 六、快速启动

### 6.1 一键启动（推荐）

```powershell
# 先启动 Docker Desktop，等绿灯亮了再跑

cd E:\实训\air-quality-project
powershell -ExecutionPolicy Bypass -File distributed\Start-Distributed.ps1
```

脚本会自动完成：
1. 停旧集群
2. 启分布式 HDFS（1 NN + 3 DN）
3. 等所有容器 healthy
4. 验证 `hdfs dfsadmin -report` Live datanodes = 3
5. 启 FastAPI 后端 :8001
6. 启 http.server 前端 :3001

### 6.2 手动分步启动

**第 1 步：启动 Docker Desktop**（首次或 Docker 挂了才要）

**第 2 步：启分布式大数据集群**

```powershell
cd E:\实训\air-quality-project

docker compose -f E:\实训\bigdata-lab\compose.yaml `
               -f E:\实训\air-quality-project\distributed\compose.override.yaml up -d
```

等 ~3 分钟所有容器 healthy。

**第 3 步：启后端（端口 8001）**

```powershell
# 新 PowerShell 窗口
cd E:\实训\air-quality-project
python -m uvicorn backend.main:app --host 0.0.0.0 --port 8001
```

**第 4 步：启前端（端口 3001）**

```powershell
# 再开一个 PowerShell 窗口
cd E:\实训\air-quality-project\frontend
python -m http.server 3001 --bind 0.0.0.0
```

**第 5 步：浏览器打开**

| 页面 | URL |
|------|-----|
| 🎨 前端主界面 | http://127.0.0.1:3001/index.html |
| 📖 FastAPI Swagger | http://127.0.0.1:8001/docs |
| 🗂️ HDFS 浏览器 | http://127.0.0.1:19870/dfshealth.html |

---

## 七、详细运行步骤

### 7.1 环境准备

| 依赖 | 版本 | 检查命令 |
|------|------|---------|
| Windows | 10/11（PowerShell 7+ 推荐） | `$PSVersionTable` |
| Docker Desktop | latest | `docker version` |
| Python | 3.10+ | `python --version` |
| Git | latest | `git --version` |

### 7.2 拉代码

```powershell
git clone https://github.com/wz620/shixun.git air-quality-project
cd air-quality-project
```

### 7.3 安装 Python 依赖

```powershell
pip install fastapi uvicorn pandas numpy pyarrow pymysql pydantic requests
pip install torch torchvision --index-url https://download.pytorch.org/whl/cpu
```

### 7.4 采集数据

```powershell
cd E:\实训\air-quality-project

# 采集 Open-Meteo API（12 格网 × 117 小时 = 1404 条）
python crawler/collect_air_quality.py

# 下载 UCI 五城市 PM2.5（262,920 行）
python crawler/download_uci.py
```

### 7.5 上传 HDFS + Spark 清洗 + MySQL 入库

```powershell
# 进入 workspace 容器执行
docker compose -f E:\实训\bigdata-lab\compose.yaml `
               -f E:\实训\air-quality-project\distributed\compose.override.yaml `
               exec -T workspace bash -c "
  # 创建 HDFS 目录
  hdfs dfs -mkdir -p /lab/air_quality/raw/api
  hdfs dfs -mkdir -p /lab/air_quality/raw/uci
  hdfs dfs -mkdir -p /lab/air_quality/clean/api
  hdfs dfs -mkdir -p /lab/air_quality/clean/uci

  # 上传原始数据
  hdfs dfs -put -f /lab/raw/openmeteo*.jsonl /lab/air_quality/raw/api/
  hdfs dfs -put -f /lab/raw/*.csv /lab/air_quality/raw/uci/

  # Spark 批处理清洗
  spark-submit --master local[*] /lab/spark/batch/batch_api_clean.py
  spark-submit --master local[*] /lab/spark/batch/batch_uci_clean.py
"

# 验证 MySQL 入库
docker compose -f E:\实训\bigdata-lab\compose.yaml `
               exec -T mysql mysql -ustudent -plab_student_only_2026 practicum `
               -e "SELECT 'api_air_quality' AS t, COUNT(*) FROM api_air_quality
                   UNION ALL SELECT 'uci_pm25', COUNT(*) FROM uci_pm25;"
```

期望输出：
```
+------------------+----------+
| t                | COUNT(*) |
+------------------+----------+
| api_air_quality  |     1404 |
| uci_pm25         |   262920 |
+------------------+----------+
```

### 7.6 Kafka 流处理（可选）

```powershell
# 终端 1 — Producer（历史数据回放）
docker compose -f E:\实训\bigdata-lab\compose.yaml exec -T workspace bash -c "
  python /lab/producer/uci_replay.py
"

# 终端 2 — Spark Streaming（实时消费）
docker compose -f E:\实训\bigdata-lab\compose.yaml exec -T workspace bash -c "
  spark-submit --master local[*] --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /lab/spark/streaming/stream_pm25.py
"
```

### 7.7 模型训练

```powershell
cd E:\实训\air-quality-project
python model/train.py
```

训练完成后查看产物：
```
model/artifacts/
├── metrics_*.json          # test MAE 10.61, RMSE 20.20
├── training_history_*.json # 训练曲线
└── lstm_best.pt            # 最优模型权重
```

### 7.8 启动服务（见 [第六节](#六快速启动)）

### 7.9 验证

```powershell
# 分布式 HDFS
docker compose -f E:\实训\bigdata-lab\compose.yaml `
               -f E:\实训\air-quality-project\distributed\compose.override.yaml `
               exec workspace hdfs dfsadmin -report | findstr "Live datanodes"
# 期望: Live datanodes (3)

# 后端 API
curl http://127.0.0.1:8001/api/overview
# 期望: {"project":"城市空气质量...","api_data":{"total_records":1404},...}

# 前端
curl -I http://127.0.0.1:3001/index.html
# 期望: HTTP/1.1 200 OK
```

---

## 八、各模块说明

### 8.1 数据采集

**[collect_air_quality.py](file:///E:/实训/air-quality-project/crawler/collect_air_quality.py)**

- 调用 `https://air-quality-api.open-meteo.com/v1/air-quality`
- 在华北 4×3 格网（38°N~41°N, 114°E~117°E）上采集
- 12 个格网点 × 6 种污染物（PM2.5 / PM10 / CO / NO₂ / SO₂ / O₃）
- 时间粒度：小时级

**[download_uci.py](file:///E:/实训/air-quality-project/crawler/download_uci.py)**

- 五城市 PM2.5 数据集（北京/成都/广州/上海/沈阳）
- 来源：Kaggle UCI Machine Learning Repository
- 每个城市 ~52,584 行，总计 262,920 行
- 含 13 列：日期时间 / PM2.5 / DEWP / HUMI / PRES / TEMP / Iws / 季节性 / 年份等

### 8.2 Spark 批处理

核心脚本在 **workspace 容器** 内执行，`--master local[*]` 模式。

`batch_api_clean.py` — API 格网数据：
```
读取 JSONL → explode time/pollutant 数组 → 字段重命名
→ 类型转换（String → Double）→ DROP NA → 去重
→ MySQL practicum.api_air_quality
```

`batch_uci_clean.py` — UCI 五城市：
```
读五个 CSV → 各加 city 列 → UNION ALL
→ 时间字段转 datetime → PM_US Post NA 处理
→ 类型 cast（防止 NA 字符串导致推断为 string）
→ MySQL practicum.uci_pm25
```

### 8.3 Kafka 流处理

| 组件 | 说明 |
|------|------|
| Topic | `pm25_replay`（若不存在自动创建） |
| Producer | [uci_replay.py](file:///E:/实训/air-quality-project/producer/uci_replay.py) — 读取北京 PM2.5 历史数据按时间顺序发到 Kafka |
| Consumer | [stream_pm25.py](file:///E:/实训/air-quality-project/spark/streaming/stream_pm25.py) — `trigger(ProcessingTime("5 minutes"))` 窗口聚合 |
| 输出表 | `realtime_statistics`（时间窗口 / 城市 / min / max / avg / count） |

### 8.4 PyTorch LSTM 模型

**[train.py](file:///E:/实训/air-quality-project/model/train.py)**

| 配置项 | 值 |
|--------|-----|
| 任务 | 单步预测（给定过去 24h 预测下一小时 PM2.5） |
| 特征数 | 9（PM2.5 + 5 个气象 + hour_sin/cos + month_sin/cos） |
| 序列长度 | 24 |
| batch_size | 128 |
| epochs | 50 |
| hidden_size | 64 |
| num_layers | 2 |
| 时间划分 | 2010-2013 训练 / 2014 验证 / 2015 测试 |

**结果对比**：

| 模型 | Train RMSE | Valid RMSE | **Test RMSE** | **Test MAE** |
|------|:---------:|:----------:|:-------------:|:------------:|
| Persistence（基准） | 24.77 | 22.06 | **21.27** | 10.63 |
| **LSTM** | 22.36 | 20.84 | **20.20** | **10.61** |
| 改进 | +9.7% | +5.5% | **+5.0%** | 持平 |

### 8.5 FastAPI 后端

**[main.py](file:///E:/实训/air-quality-project/backend/main.py)**

16 个 REST 接口，核心设计：
- **MySQL 优先**：`mysql_available()` 检查，可查到就从 MySQL 返回
- **本地 fallback**：MySQL 断了用内置 pandas DataFrame 返回，保证接口不挂
- **跨域**：`CORSMiddleware` 允许前端 `http.server` 跨域
- **错误处理**：全局 try/catch，MySQL 失败时优雅降级

### 8.6 前端

**[index.html](file:///E:/实训/air-quality-project/frontend/index.html)** — Vue 3 Composition API + ECharts 5

5 个页面，通过侧边栏 `v-if` 切换：

| 页面 | Canvas | 核心组件 |
|------|:------:|---------|
| 📊 综合数据大屏 | 3 | 项目概览卡 + API/UCI 数据卡 + 模型指标对比环 |
| 🗺️ 格网数据 | 2 | 12 个格网点地图 + 污染物时间序列下拉 |
| 📈 历史分析 | 3 | 五城市年柱状图 + 北京月度趋势 + 统计卡片 |
| 🤖 模型分析 | 3 | Persistence vs LSTM RMSE/MAE 对比 + 预测曲线 + 配置详情 |
| 📋 系统说明 | 0 | 项目信息 + 数据源 + 技术栈 + Docker 状态 |

---

## 九、API 接口文档

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/overview` | 项目总览（API 数据量 + UCI 数据量 + 模型指标） |
| GET | `/api/project/info` | 项目元信息 + Docker 就绪状态 |
| GET | `/api/system/info` | 系统说明 + 数据源 + 技术栈 |
| GET | `/api/grids` | 12 个 API 格网点经纬度 |
| GET | `/api/api-pollutant-trend?grid_lat=&grid_lon=` | 指定格网点六种污染物时间序列 |
| GET | `/api/api-pollutant-patterns?grid_lat=&grid_lon=` | 指定格网点六种污染物 min/max/avg |
| GET | `/api/uci-stats` | 五城市 PM2.5 统计量（count/mean/min/max/std） |
| GET | `/api/uci-beijing-yearly` | 北京 PM2.5 年平均趋势 |
| GET | `/api/uci-beijing-trend?resample=ME` | 北京 PM2.5 月度/日度时间序列 |
| GET | `/api/model-metrics` | Persistence vs LSTM 全量指标对比 |
| GET | `/api/model-predictions?city=Beijing` | 历史 24h + 未来 24h 预测演示 |
| GET | `/api/batch-statistics` | Spark 批处理统计摘要 |
| GET | `/api/collect-log?limit=10` | API 采集日志 |
| GET | `/api/realtime/stats` | Kafka + Streaming 窗口统计 |
| GET | `/docs` | FastAPI Swagger UI |
| GET | `/openapi.json` | OpenAPI Schema |

交互式测试：打开 http://127.0.0.1:8001/docs 直接在浏览器里试。

---

## 十、前端页面说明

### 📊 综合数据大屏

首页面，三栏布局展示项目全貌：
- **项目概览**：API 记录数、UCI 总行数、模型 test RMSE
- **API 数据卡片**：12 个格网点、时间范围、六种污染物
- **UCI 数据卡片**：五城市分布柱状图
- **模型对比**：Persistence vs LSTM 环形进度条

### 🗺️ 格网数据

华北 4×3 格网（12 点）地图视图：
- 点击地图选点或下拉选点
- 展示六种污染物时间序列（PM2.5 / PM10 / CO / NO₂ / SO₂ / O₃）
- 可切换时间段

### 📈 历史分析

UCI 五城市 PM2.5 长期趋势：
- 五城市年平均柱状图（2010-2015）
- 北京月度 PM2.5 折线图
- 统计卡片（均值/最小值/最大值/标准差）

### 🤖 模型分析

LSTM vs Persistence 详细对比：
- RMSE 对比柱图
- MAE 对比柱图
- 预测曲线（历史 24h + 未来 24h 演示）
- 模型配置详情（序列长度、层数、隐藏单元数）

### 📋 系统说明

纯文本项目说明页：
- 项目名称 / 版本 / 完成日期
- 数据源列表（Open-Meteo + UCI）
- 技术栈列表
- Docker 就绪状态检查
- bigdata-lab 约束说明（零字节改动）

---

## 十一、分布式 HDFS 详解

### 11.1 改造背景

原 `bigdata-lab/compose.yaml` 只启 **1 个 DataNode**（单体模式）。为了满足分布式实训要求，通过 **Docker Compose override** 扩展成一主三从，**bigdata-lab 原始文件零改动**。

### 11.2 改造方案

**自定义 conf（air-quality-project/distributed/）**：

`hdfs-site.xml` 核心改动：
```xml
<!-- 副本因子从 1 改成 2 -->
<property><name>dfs.replication</name><value>2</value></property>

<!-- 去掉 base conf 里的硬编码！-->
<!-- <property><name>dfs.datanode.hostname</name><value>datanode</value></property> -->
<!-- 让每个 DN 用自己的容器 hostname 注册 -->
```

**compose override（air-quality-project/distributed/compose.override.yaml）**：

```yaml
services:
  namenode:                    # 覆盖 base 的 namenode：换 conf + runtime 镜像
    image: bdprac-runtime:3.5.5-v1
    volumes:
      - E:/实训/air-quality-project/distributed:/distributed-conf:ro
      - namenode:/data/name

  datanode:                    # 覆盖 base 的旧 datanode：也用分布式 conf
    image: bdprac-runtime:3.5.5-v1
    volumes:
      - E:/实训/air-quality-project/distributed:/distributed-conf:ro
      - datanode:/data/data

  datanode1:                   # 🆕 新增从节点 1
    image: bdprac-runtime:3.5.5-v1
    hostname: datanode1
    volumes: [datanode1:/data/data]

  datanode2:                   # 🆕 新增从节点 2
    image: bdprac-runtime:3.5.5-v1
    hostname: datanode2
    volumes: [datanode2:/data/data]

# 关键：旧 MySQL/Kafka/namenode/datanode 用 external 卷复用，保留历史数据
volumes:
  datanode1:       # 新卷
  datanode2:       # 新卷
  namenode:    { external: true, name: bdprac-20261206_namenode }
  datanode:    { external: true, name: bdprac-20261206_datanode }
  mysql:       { external: true, name: bdprac-20261206_mysql }
  kafka:       { external: true, name: bdprac-20261206_kafka }
```

### 11.3 Live DataNodes 报告

```
Live datanodes (3):

Name: 172.21.0.4:9866   Hostname: datanode1   Capacity: 1006.85 GB  Blocks: 0
Name: 172.21.0.5:9866   Hostname: datanode2   Capacity: 1006.85 GB  Blocks: 0
Name: 172.21.0.6:9866   Hostname: datanode    Capacity: 1006.85 GB  Blocks: 23077

Total Configured Capacity: 2.95 TB
Replication Factor: 2
Under replicated blocks: 0
Missing blocks: 0
```

### 11.4 为什么要去掉 dfs.datanode.hostname 硬编码

base compose 的 `conf/hdfs-site.xml` 里写死了：
```xml
<property><name>dfs.datanode.hostname</name><value>datanode</value></property>
```

这样 3 个 DN 都会向 NameNode 报自己叫 `datanode`，NameNode 只认最后一个，其他两个活不了。去掉这行之后，每个容器用自己的 `hostname`（`datanode` / `datanode1` / `datanode2`）注册，NameNode 能正确识别三个不同节点。

### 11.5 为什么用 bdprac-runtime 镜像

`bdprac-runtime:3.5.5-host3` 已经包含 Hadoop 3.4.1 + Spark 3.5.5 + Python 3.12（2.1 GB），而 `apache/hadoop:3.4.1` 基础镜像只有 Hadoop（首次拉取 642 MB）。用 runtime 镜像省一次大下载，且 workspace 容器和 HDFS 组件用同一个镜像更统一。

### 11.6 一键启停脚本

[distributed/Start-Distributed.ps1](file:///E:/实训/air-quality-project/distributed/Start-Distributed.ps1) 包含：

| 功能 | 说明 |
|------|------|
| 停旧集群 | 自动 `docker compose down` base + distributed 两个实例 |
| 清 namenode 锁 | `alpine rm -f /data/name/*.lock`（Docker 重启常见问题） |
| 启分布式 | 用 override 启 6 个服务 |
| 等 healthy | 轮询最多 60 次 × 5 秒 |
| 验证 HDFS | 打印 `hdfs dfsadmin -report` |
| 启前后端 | 自动后台起 FastAPI + http.server |

---

## 十二、常见问题 FAQ

### Q1: `[Errno 10048] address already in use` 端口被占用

```powershell
# 查是谁占了 8001
netstat -ano | findstr ":8001.*LISTENING"
# 找到 PID 后杀掉
Stop-Process -Id <PID> -Force
```

### Q2: NameNode 报 `Cannot lock storage /data/name`

```powershell
# Docker 容器没有优雅关闭时 lock 文件残留
docker run --rm -v bdprac-20261206_namenode:/data alpine sh -c "rm -f /data/name/*.lock"
```

### Q3: HDFS UI 打不开（127.0.0.1:19870）

```powershell
# 检查 namenode 是否 healthy
docker ps | findstr namenode
# 查看 namenode 日志
docker logs bdprac-distributed-namenode-1 --tail 50
# 常见原因：旧集群还在跑占着端口，先 down
```

### Q4: 页面空白，canvas 不渲染

1. **强制浏览器刷新**：`Ctrl + Shift + R`（http.server 缓存不失效）
2. **看浏览器控制台**（F12 → Console）有没有红色报错
3. **检查后端接口**：浏览器打开 http://127.0.0.1:8001/docs 看是否都 200
4. 最常见：**旧前端进程还在跑旧端口** → 杀掉所有 http.server 进程

### Q5: API 返回 500

看 FastAPI 命令行窗口的 traceback。最常见原因：
- MySQL 容器还没 healthy（后端比 MySQL 先启）
- pandas 版本不匹配（`resample('M')` 已废弃，改成 `'ME'`）

### Q6: Spark `docker compose exec` 找不到 python

在 workspace 容器里执行：
```powershell
docker compose -f ... exec -T workspace which python3
```

### Q7: `[WARN] NativeCodeLoader: Unable to load native-hadoop library`

这是**正常警告**，不影响运行。Spark/Hadoop 会 fallback 到 Java 实现。

### Q8: `bigdata-lab/` 目录会不会被改动？

**不会**。本项目所有文件都在 `air-quality-project/`。bigdata-lab 只通过以下两种方式使用：
1. `docker compose exec` 执行容器内命令
2. `docker cp` 读写容器文件（可选）

compose override 是 compose 层的"可选覆盖"，不会修改 base compose.yaml 本身。

### Q9: 分布式集群数据会丢吗？

- 新 datanode1 / datanode2 用**全新空卷**，启动后就加入集群
- 旧的 datanode、mysql、kafka、namenode **全部用 external 卷复用**（`bdprac-20261206_*`）
- replication=2，任何一个 DN 挂了数据还在另外两个
- 注意：如果**同时**删了三个 DN 的数据卷 → 数据全丢

### Q10: 如何从仓库克隆后独立运行？

```powershell
# 1. 克隆
git clone https://github.com/wz620/shixun.git
cd shixun

# 2. 确保本地有 bigdata-lab（实训模板）
#    如果没有，从官方实训资料复制一份到 E:\实训\bigdata-lab

# 3. 改 compose.override.yaml 里的路径（如果 air-quality-project 不在 E:\实训\）
#    把 E:/实训/air-quality-project/distributed 改成你的实际路径

# 4. 安装 Python 依赖
pip install fastapi uvicorn pandas numpy pyarrow pymysql requests torch

# 5. 启集群（参考第六节）
powershell -ExecutionPolicy Bypass -File distributed\Start-Distributed.ps1
```

---

## 附录 A：技术术语速查

| 术语 | 全称 | 解释 |
|------|------|------|
| HDFS | Hadoop Distributed File System | Hadoop 分布式文件系统 |
| NameNode | — | HDFS 主节点，管理文件系统元数据 |
| DataNode | — | HDFS 从节点，实际存储数据块 |
| Replication Factor | — | 副本因子，数据块写入几份（本项目=2） |
| Spark SQL | — | Spark 的 SQL 接口，支持 DataFrame API |
| Structured Streaming | — | Spark 2.3+ 的统一流处理引擎，把流当表处理 |
| Window Aggregation | — | 时间窗口聚合，本项目 5 分钟窗口 |
| LSTM | Long Short-Term Memory | 长短期记忆网络，用于时间序列预测 |
| FastAPI | — | 现代 Python Web 框架，自动生成 OpenAPI 文档 |
| ECharts | — | 百度开源可视化图表库 |
| CORS | Cross-Origin Resource Sharing | 跨域资源共享（前端调后端需要） |
| Composition API | — | Vue 3 新 API，setup() + ref() + onMounted() |

---

## 附录 B：GitHub 仓库

https://github.com/wz620/shixun

分支：`main` · Commit：`3783dd2` · 文件数：20 · 代码量：5,175 行

---

*文档生成于 2026-12-14 · 项目版本 1.0.0*
