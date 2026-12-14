-- ============================================================
-- 城市空气质量采集与预测分析系统 - MySQL 建表脚本
-- 目标库: practicum (与 bigdata-lab 共用)
-- 连接方式: host=mysql, user=student, password=lab_student_only_2026
-- ============================================================

-- ============ 1. Open-Meteo API 空气质量模式数据 ============
-- 唯一键: 实际返回格网 latitude + longitude + time
CREATE TABLE IF NOT EXISTS api_air_quality (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  latitude DOUBLE NOT NULL COMMENT 'API实际返回格网纬度',
  longitude DOUBLE NOT NULL COMMENT 'API实际返回格网经度',
  query_latitude DOUBLE COMMENT '请求时的候选纬度',
  query_longitude DOUBLE COMMENT '请求时的候选经度',
  time DATETIME NOT NULL COMMENT '小时数据时间',
  timezone VARCHAR(32) DEFAULT 'Asia/Shanghai',
  pm2_5 DOUBLE COMMENT 'μg/m³',
  pm10 DOUBLE COMMENT 'μg/m³',
  carbon_monoxide DOUBLE COMMENT 'μg/m³',
  nitrogen_dioxide DOUBLE COMMENT 'μg/m³',
  sulphur_dioxide DOUBLE COMMENT 'μg/m³',
  ozone DOUBLE COMMENT 'μg/m³',
  collection_time DATETIME COMMENT '采集时间',
  data_type VARCHAR(32) DEFAULT 'CAMS模式数据',
  UNIQUE KEY uk_grid_time (latitude, longitude, time),
  INDEX idx_time (time),
  INDEX idx_grid (latitude, longitude)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============ 2. UCI 五城市 PM2.5 历史数据 ============
CREATE TABLE IF NOT EXISTS uci_pm25 (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  city VARCHAR(32) NOT NULL,
  year INT NOT NULL,
  month INT NOT NULL,
  day INT NOT NULL,
  hour INT NOT NULL,
  event_time DATETIME NOT NULL,
  season INT,
  pm_us_post DOUBLE,
  dew_point DOUBLE,
  humidity DOUBLE,
  pressure DOUBLE,
  temperature DOUBLE,
  cbwd VARCHAR(8),
  iws DOUBLE,
  precipitation DOUBLE,
  iprec DOUBLE,
  INDEX idx_city_time (city, event_time),
  INDEX idx_time (event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============ 3. Spark 批处理统计 ============
CREATE TABLE IF NOT EXISTS batch_statistics (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  task_name VARCHAR(64) NOT NULL,
  statistic_key VARCHAR(128),
  statistic_value TEXT,
  summary TEXT,
  processed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  INDEX idx_task (task_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============ 4. 实时窗口统计 ============
CREATE TABLE IF NOT EXISTS realtime_statistics (
  run_id VARCHAR(64) NOT NULL,
  window_start DATETIME NOT NULL,
  city VARCHAR(32),
  avg_pm2_5 DOUBLE,
  max_pm2_5 DOUBLE,
  min_pm2_5 DOUBLE,
  event_count BIGINT,
  is_replay TINYINT(1) DEFAULT 1 COMMENT '1=历史数据回放',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (run_id, window_start, city)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============ 5. 模型评价指标 ============
CREATE TABLE IF NOT EXISTS model_metrics (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  model_name VARCHAR(64) NOT NULL,
  model_type VARCHAR(32),
  dataset_split VARCHAR(32),
  mae DOUBLE,
  rmse DOUBLE,
  additional_metrics JSON,
  trained_at DATETIME,
  model_path VARCHAR(256),
  notes TEXT,
  INDEX idx_model (model_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ============ 6. 模型预测结果 ============
CREATE TABLE IF NOT EXISTS model_predictions (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  model_name VARCHAR(64) NOT NULL,
  city VARCHAR(32),
  actual_time DATETIME NOT NULL,
  predicted_time DATETIME NOT NULL,
  actual_value DOUBLE,
  predicted_value DOUBLE,
  prediction_batch VARCHAR(64),
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  INDEX idx_model_city (model_name, city),
  INDEX idx_time (predicted_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
