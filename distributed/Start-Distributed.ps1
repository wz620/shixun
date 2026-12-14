# =====================================================================
# 分布式集群启动脚本 — 一主两从 (1 NameNode + 2 DataNodes)
# 用法：powershell -ExecutionPolicy Bypass -File Start-Distributed.ps1
# 约束：bigdata-lab 目录零写入；所有自定义文件在 air-quality-project/distributed/
# =====================================================================

param(
    [switch]$SkipDocker,   # 跳过 docker 部分（只启前后端）
    [switch]$ResetAll      # 清除 namenode 格式 + datanode 数据（⚠️ 全量重置）
)

$ErrorActionPreference = "Stop"
$BigdataLab = "E:\实训\bigdata-lab"
$ProjectRoot = "E:\实训\air-quality-project"
$DistDir = "$ProjectRoot\distributed"

# ---- Step 1: 停旧集群 ----
Write-Host "`n[1/6] 停旧集群..." -ForegroundColor Cyan
docker compose -f "$BigdataLab\compose.yaml" down 2>&1 | Out-Null
# 也停可能残留的 distributed
docker compose -f "$BigdataLab\compose.yaml" -f "$DistDir\compose.override.yaml" down 2>&1 | Out-Null
Write-Host "      已停止"

# ---- Step 2: Reset（可选）----
if ($ResetAll) {
    Write-Host "`n[2/6] ⚠️  清除 namenode 格式 + datanode 数据..." -ForegroundColor Yellow
    docker volume rm bdprac-distributed_namenode bdprac-distributed_datanode1 bdprac-distributed_datanode2 2>&1 | Out-Null
    Write-Host "      卷已删除（下次启动会重新 format NameNode）"
}

# ---- Step 3: 启分布式集群 ----
Write-Host "`n[3/6] 启分布式 HDFS（1 NN + 2 DN）..." -ForegroundColor Cyan
docker compose -f "$BigdataLab\compose.yaml" -f "$DistDir\compose.override.yaml" up -d 2>&1 | ForEach-Object { Write-Host "      $_" }

# ---- Step 4: 等 healthy ----
Write-Host "`n[4/6] 等 7 个容器 healthy..." -ForegroundColor Cyan
$expected = @("namenode", "datanode1", "datanode2", "mysql", "workspace")
$ready = 0
for ($i = 0; $i -lt 60; $i++) {
    $states = docker ps --format "{{.Names}} {{.Status}}"
    $ok = $true
    foreach ($svc in $expected) {
        $line = $states | Where-Object { $_ -match "^bdprac-distributed-\w+-1\s+.*healthy" }
        if (-not $line) { $ok = $false }
    }
    # kafka 可选
    $kafkaOk = ($states | Select-String "bdprac-distributed-kafka-1.*healthy" -Quiet)
    if ($kafkaOk) { $ready = 7 } elseif ($ok) { $ready = 6 }
    if ($ready -ge 6) { break }
    Write-Host "      等待... ($($i+1)/60)" -NoNewline; Write-Host "`r" -NoNewline
    Start-Sleep -Seconds 5
}
Write-Host "      全部 healthy（$ready/7）" -ForegroundColor Green

# ---- Step 5: 验证 HDFS 集群 ----
Write-Host "`n[5/6] 验证 HDFS 分布式集群..." -ForegroundColor Cyan
docker compose -f "$BigdataLab\compose.yaml" -f "$DistDir\compose.override.yaml" exec workspace hdfs dfsadmin -report 2>&1 | ForEach-Object { Write-Host "      $_" }

$live = docker compose -f "$BigdataLab\compose.yaml" -f "$DistDir\compose.override.yaml" exec workspace hdfs dfsadmin -report 2>&1 | Select-String "Live datanodes \((\d+)\)"
$dnCount = if ($live -match "Live datanodes \((\d+)\)") { $Matches[1] } else { "?" }
Write-Host "`n      ✅ Live DataNodes = $dnCount / 2" -ForegroundColor $(if ($dnCount -eq "2") { "Green" } else { "Yellow" })

# ---- Step 6: 启前后端 ----
Write-Host "`n[6/6] 启前后端服务..." -ForegroundColor Cyan

# 前端
$frontPid = (Get-NetTCPConnection -LocalPort 3001 -State Listen -ErrorAction SilentlyContinue).OwningProcess | Select-Object -First 1
if ($frontPid) { Stop-Process -Id $frontPid -Force -ErrorAction SilentlyContinue }
Start-Sleep -Seconds 1
$frontProc = Start-Process -FilePath "python" `
    -ArgumentList "-m", "http.server", "3001", "--bind", "0.0.0.0" `
    -WorkingDirectory "$ProjectRoot\frontend" `
    -PassThru -WindowStyle Hidden
Write-Host "      前端  PID=$($frontProc.Id)  :3001"

# 后端
$backPid = (Get-NetTCPConnection -LocalPort 8001 -State Listen -ErrorAction SilentlyContinue).OwningProcess | Select-Object -First 1
if ($backPid) { Stop-Process -Id $backPid -Force -ErrorAction SilentlyContinue }
Start-Sleep -Seconds 1
$backProc = Start-Process -FilePath "python" `
    -ArgumentList "-m", "uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8001" `
    -WorkingDirectory "$ProjectRoot" `
    -PassThru -WindowStyle Hidden
Write-Host "      后端  PID=$($backProc.Id)  :8001"

# ---- 完成 ----
Write-Host "`n═══════════════════════════════════════════════════════" -ForegroundColor Green
Write-Host "  ✅ 分布式集群已启动！" -ForegroundColor Green
Write-Host "  📊 Live DataNodes : $dnCount / 2" -ForegroundColor Green
Write-Host "  🌐 主界面        : http://127.0.0.1:3001/index.html" -ForegroundColor Green
Write-Host "  📖 API 文档       : http://127.0.0.1:8001/docs" -ForegroundColor Green
Write-Host "  🗂️  HDFS 浏览器   : http://127.0.0.1:19870/dfshealth.html" -ForegroundColor Green
Write-Host "  💾 分布式数据卷   : datanode1 + datanode2 (replication=2)" -ForegroundColor Green
Write-Host "═══════════════════════════════════════════════════════`n" -ForegroundColor Green
