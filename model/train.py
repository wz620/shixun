"""
PM2.5 预测模型训练

模型:
1. 持续性预测 (Persistence) - 基准模型
   预测 PM(t+1) = PM(t)

2. PyTorch LSTM 深度学习模型
   使用过去 N 小时的 PM2.5 和气象特征预测下一小时 PM2.5

数据集: 北京 PM_US Post
划分: 2010-2013 训练 / 2014 验证 / 2015 测试
指标: MAE, RMSE
"""

import json
import math
import pickle
from pathlib import Path
from datetime import datetime

import numpy as np
import pandas as pd

import torch
import torch.nn as nn
from torch.utils.data import Dataset, DataLoader

from sklearn.preprocessing import MinMaxScaler

# ============ 配置 ============
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "raw"
MODEL_DIR = BASE_DIR / "model" / "artifacts"
MODEL_DIR.mkdir(parents=True, exist_ok=True)

# 序列长度 - 使用过去 24 小时预测下一小时
SEQ_LEN = 24
PRED_LEN = 1

# 训练参数
BATCH_SIZE = 128
EPOCHS = 50
LR = 0.001
HIDDEN_SIZE = 64
NUM_LAYERS = 2
DROPOUT = 0.2

# 设备
DEVICE = torch.device("cuda" if torch.cuda.is_available() else "cpu")
print(f"使用设备: {DEVICE}")


# ============ 1. 数据加载与预处理 ============
def load_beijing_data():
    """加载北京 PM2.5 数据"""
    csv_file = list(DATA_DIR.glob("Beijing*.csv"))[0]
    df = pd.read_csv(csv_file)

    # 构造时间戳
    df["event_time"] = pd.to_datetime(
        df["year"].astype(str) + "-" +
        df["month"].astype(str).str.zfill(2) + "-" +
        df["day"].astype(str).str.zfill(2) + " " +
        df["hour"].astype(str).str.zfill(2),
        format="%Y-%m-%d %H"
    )
    df = df.sort_values("event_time").reset_index(drop=True)

    print(f"北京数据: {len(df)} 行")
    print(f"  时间范围: {df['event_time'].min()} ~ {df['event_time'].max()}")
    print(f"  PM_US Post 非空: {df['PM_US Post'].notna().sum()}")

    return df


def prepare_features(df):
    """
    准备特征

    输入特征:
    - PM_US Post (历史值)
    - DEWP 露点温度
    - HUMI 湿度
    - PRES 气压
    - TEMP 温度
    - Iws 累计风速
    - precipitation 降水量
    - 时间特征: hour, month

    目标: PM_US Post (t+1)
    """
    data = df.copy()

    # 选择特征列
    feature_cols = ["PM_US Post", "DEWP", "HUMI", "PRES", "TEMP", "Iws", "precipitation"]

    # 处理缺失值 - 使用前向填充 + 后向填充（只用过去数据）
    for col in feature_cols:
        data[col] = data[col].ffill().bfill()

    # 添加时间特征
    data["hour_sin"] = np.sin(2 * np.pi * data["hour"] / 24)
    data["hour_cos"] = np.cos(2 * np.pi * data["hour"] / 24)
    data["month_sin"] = np.sin(2 * np.pi * data["month"] / 12)
    data["month_cos"] = np.cos(2 * np.pi * data["month"] / 12)

    feature_cols = feature_cols + ["hour_sin", "hour_cos", "month_sin", "month_cos"]

    X = data[feature_cols].values.astype(np.float32)
    y = data["PM_US Post"].values.astype(np.float32)

    return X, y, feature_cols


def create_sequences(X, y, seq_len):
    """
    创建滑动窗口序列

    对于每一行 i, 输入是 X[i-seq_len:i], 目标是 y[i]
    即: 使用过去 seq_len 小时的特征预测当前小时 PM2.5
    """
    X_seq, y_seq = [], []
    for i in range(seq_len, len(X)):
        X_seq.append(X[i - seq_len:i])
        y_seq.append(y[i])
    return np.array(X_seq), np.array(y_seq)


# ============ 2. 基准模型: 持续性预测 ============
def persistence_baseline(df):
    """
    持续性预测: PM(t+1) = PM(t)

    只能用于有 PM(t) 观测值的样本
    """
    print("\n" + "=" * 60)
    print("基准模型: 持续性预测 (Persistence)")
    print("=" * 60)

    beijing = df.copy()
    beijing["year"] = beijing["event_time"].dt.year

    # 划分 - 使用 t 时刻预测 t+1 时刻
    beijing["pm_t"] = beijing["PM_US Post"].shift(1)  # t-1 时刻值
    beijing["pm_target"] = beijing["PM_US Post"]  # t 时刻真实值

    # 删除缺失
    valid = beijing.dropna(subset=["pm_t", "pm_target"])

    train = valid[valid["year"] <= 2013]
    valid_split = valid[valid["year"] == 2014]
    test = valid[valid["year"] == 2015]

    print(f"训练集: {len(train)} 样本")
    print(f"验证集: {len(valid_split)} 样本")
    print(f"测试集: {len(test)} 样本")

    results = {}
    for name, split in [("train", train), ("valid", valid_split), ("test", test)]:
        actual = split["pm_target"].values
        predicted = split["pm_t"].values

        mae = np.mean(np.abs(actual - predicted))
        rmse = np.sqrt(np.mean((actual - predicted) ** 2))

        print(f"  {name}: MAE = {mae:.4f}, RMSE = {rmse:.4f}")
        results[name] = {"mae": mae, "rmse": rmse}

    return results


# ============ 3. LSTM 模型 ============
class PM25LSTM(nn.Module):
    """LSTM 用于 PM2.5 预测"""

    def __init__(self, input_size, hidden_size=64, num_layers=2, dropout=0.2):
        super().__init__()
        self.hidden_size = hidden_size
        self.num_layers = num_layers

        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0
        )

        self.fc = nn.Sequential(
            nn.Linear(hidden_size, hidden_size // 2),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_size // 2, 1)
        )

    def forward(self, x):
        # x: (batch, seq_len, input_size)
        out, _ = self.lstm(x)
        # 取最后一个时刻的输出
        out = out[:, -1, :]
        out = self.fc(out)
        return out.squeeze(-1)


class PM25Dataset(Dataset):
    def __init__(self, X, y):
        self.X = torch.FloatTensor(X)
        self.y = torch.FloatTensor(y)

    def __len__(self):
        return len(self.X)

    def __getitem__(self, idx):
        return self.X[idx], self.y[idx]


def train_lstm(X_train, y_train, X_valid, y_valid, input_size):
    """训练 LSTM 模型"""
    print("\n" + "=" * 60)
    print("深度学习模型: LSTM")
    print("=" * 60)

    # 归一化
    scaler_X = MinMaxScaler()
    scaler_y = MinMaxScaler()

    # 注意: 在 3D 序列上 fit scaler
    X_train_2d = X_train.reshape(-1, X_train.shape[-1])
    scaler_X.fit(X_train_2d)

    y_train_2d = y_train.reshape(-1, 1)
    scaler_y.fit(y_train_2d)

    def scale_X(X):
        shape = X.shape
        return scaler_X.transform(X.reshape(-1, shape[-1])).reshape(shape)

    def scale_y(y):
        return scaler_y.transform(y.reshape(-1, 1)).flatten()

    X_train_scaled = scale_X(X_train)
    X_valid_scaled = scale_X(X_valid)
    y_train_scaled = scale_y(y_train)
    y_valid_scaled = scale_y(y_valid)

    # DataLoader
    train_dataset = PM25Dataset(X_train_scaled, y_train_scaled)
    valid_dataset = PM25Dataset(X_valid_scaled, y_valid_scaled)

    train_loader = DataLoader(train_dataset, batch_size=BATCH_SIZE, shuffle=True)
    valid_loader = DataLoader(valid_dataset, batch_size=BATCH_SIZE, shuffle=False)

    # 模型
    model = PM25LSTM(
        input_size=input_size,
        hidden_size=HIDDEN_SIZE,
        num_layers=NUM_LAYERS,
        dropout=DROPOUT
    ).to(DEVICE)

    criterion = nn.MSELoss()
    optimizer = torch.optim.Adam(model.parameters(), lr=LR)
    scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(optimizer, mode='min', factor=0.5, patience=5)

    print(f"模型参数量: {sum(p.numel() for p in model.parameters()):,}")
    print(f"训练样本: {len(train_dataset)}, 验证样本: {len(valid_dataset)}")
    print(f"开始训练 {EPOCHS} epochs...\n")

    best_valid_loss = float("inf")
    history = []

    for epoch in range(1, EPOCHS + 1):
        # 训练
        model.train()
        train_loss = 0
        for X_batch, y_batch in train_loader:
            X_batch, y_batch = X_batch.to(DEVICE), y_batch.to(DEVICE)

            optimizer.zero_grad()
            pred = model(X_batch)
            loss = criterion(pred, y_batch)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()

            train_loss += loss.item() * len(X_batch)

        train_loss /= len(train_dataset)

        # 验证
        model.eval()
        valid_loss = 0
        with torch.no_grad():
            for X_batch, y_batch in valid_loader:
                X_batch, y_batch = X_batch.to(DEVICE), y_batch.to(DEVICE)
                pred = model(X_batch)
                loss = criterion(pred, y_batch)
                valid_loss += loss.item() * len(X_batch)

        valid_loss /= len(valid_dataset)
        scheduler.step(valid_loss)

        history.append({"epoch": epoch, "train_loss": train_loss, "valid_loss": valid_loss})

        if valid_loss < best_valid_loss:
            best_valid_loss = valid_loss
            torch.save(model.state_dict(), MODEL_DIR / "lstm_best.pt")
            marker = " *"
        else:
            marker = ""

        if epoch % 10 == 0 or epoch == 1:
            print(f"  Epoch {epoch:3d}: train_loss={train_loss:.6f}, valid_loss={valid_loss:.6f}{marker}")

    print(f"\n最佳验证损失: {best_valid_loss:.6f}")
    print(f"模型已保存: {MODEL_DIR / 'lstm_best.pt'}")

    # 保存 scaler
    with open(MODEL_DIR / "scaler_X.pkl", "wb") as f:
        pickle.dump(scaler_X, f)
    with open(MODEL_DIR / "scaler_y.pkl", "wb") as f:
        pickle.dump(scaler_y, f)

    return model, scaler_X, scaler_y, history


def evaluate(model, scaler_X, scaler_y, X, y, split_name):
    """在指定数据集上评估"""
    model.eval()
    model.to(DEVICE)

    shape = X.shape
    X_scaled = scaler_X.transform(X.reshape(-1, shape[-1])).reshape(shape)

    with torch.no_grad():
        X_tensor = torch.FloatTensor(X_scaled).to(DEVICE)
        pred_scaled = model(X_tensor).cpu().numpy()

    # 反归一化
    pred = scaler_y.inverse_transform(pred_scaled.reshape(-1, 1)).flatten()
    actual = y

    # 过滤可能的负值（PM2.5 不应为负）
    pred = np.maximum(pred, 0)

    mae = np.mean(np.abs(actual - pred))
    rmse = np.sqrt(np.mean((actual - pred) ** 2))

    print(f"  {split_name}: MAE = {mae:.4f}, RMSE = {rmse:.4f}")

    return {"mae": float(mae), "rmse": float(rmse), "predictions": pred, "actual": actual}


# ============ 4. 主流程 ============
def main():
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # 1. 加载数据
    df = load_beijing_data()

    # 2. 持续性基准
    baseline_results = persistence_baseline(df)

    # 3. 准备特征
    X, y, feature_cols = prepare_features(df)
    print(f"\n特征维度: {X.shape}")
    print(f"特征列: {feature_cols}")

    # 4. 创建序列
    X_seq, y_seq = create_sequences(X, y, SEQ_LEN)
    print(f"序列样本: {X_seq.shape}")

    # 5. 时间划分 (注意 create_sequences 后索引偏移 seq_len)
    # 原始数据索引 seq_len 对应时间 2010-01-02 00:00
    times = df["event_time"].values[SEQ_LEN:]
    years = pd.to_datetime(times).year.values

    train_mask = years <= 2013
    valid_mask = years == 2014
    test_mask = years == 2015

    X_train, y_train = X_seq[train_mask], y_seq[train_mask]
    X_valid, y_valid = X_seq[valid_mask], y_seq[valid_mask]
    X_test, y_test = X_seq[test_mask], y_seq[test_mask]

    print(f"\n序列划分:")
    print(f"  训练集 (2010-2013): {len(X_train)}")
    print(f"  验证集 (2014):      {len(X_valid)}")
    print(f"  测试集 (2015):      {len(X_test)}")

    # 6. 训练 LSTM
    model, scaler_X, scaler_y, history = train_lstm(
        X_train, y_train, X_valid, y_valid, input_size=X.shape[1]
    )

    # 加载最佳模型
    model.load_state_dict(torch.load(MODEL_DIR / "lstm_best.pt", weights_only=True))

    # 7. 评估 LSTM
    print("\n" + "=" * 60)
    print("LSTM 模型评估")
    print("=" * 60)
    lstm_results = {}
    for name, X_split, y_split in [("train", X_train, y_train),
                                     ("valid", X_valid, y_valid),
                                     ("test", X_test, y_test)]:
        lstm_results[name] = evaluate(model, scaler_X, scaler_y, X_split, y_split, name)

    # 8. 对比基准模型
    print("\n" + "=" * 60)
    print("模型对比总结")
    print("=" * 60)
    print(f"{'模型':20s} {'数据集':8s} {'MAE':>10s} {'RMSE':>10s} {'vs基准':>10s}")
    print("-" * 70)

    for split in ["train", "valid", "test"]:
        base_mae = baseline_results[split]["mae"]
        lstm_mae = lstm_results[split]["mae"]
        improvement = (base_mae - lstm_mae) / base_mae * 100

        base_rmse = baseline_results[split]["rmse"]
        lstm_rmse = lstm_results[split]["rmse"]

        print(f"{'Persistence':20s} {split:8s} {base_mae:>10.2f} {base_rmse:>10.2f} {'---':>10s}")
        print(f"{'LSTM':20s} {split:8s} {lstm_mae:>10.2f} {lstm_rmse:>10.2f} {improvement:>+9.1f}%")
        print()

    # 9. 保存结果
    metrics = {
        "persistence_baseline": baseline_results,
        "lstm_model": {
            "train": {k: v for k, v in lstm_results["train"].items() if k != "predictions" and k != "actual"},
            "valid": {k: v for k, v in lstm_results["valid"].items() if k != "predictions" and k != "actual"},
            "test": {k: v for k, v in lstm_results["test"].items() if k != "predictions" and k != "actual"},
        },
        "config": {
            "seq_len": SEQ_LEN,
            "batch_size": BATCH_SIZE,
            "epochs": EPOCHS,
            "hidden_size": HIDDEN_SIZE,
            "num_layers": NUM_LAYERS,
            "feature_cols": feature_cols,
        },
        "timestamp": timestamp,
    }

    metrics_path = MODEL_DIR / f"metrics_{timestamp}.json"
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print(f"评估指标已保存: {metrics_path}")

    # 保存训练历史
    history_path = MODEL_DIR / f"training_history_{timestamp}.json"
    with open(history_path, "w") as f:
        json.dump(history, f, indent=2)

    print(f"\n训练完成！模型文件在: {MODEL_DIR}")

    return metrics


if __name__ == "__main__":
    main()
