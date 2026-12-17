# MountainSea MVP v1 Linux 部署与运维手册

> 范围：纯 Rust MVP v1（Binance USDⓈ-M 公共行情 + Nautilus Sandbox Paper 模拟盘 + 离线确定性 Backtest + 本地持久化控制面与 HTTP/1.1 API）。  
> 目标宿主：Linux（如 `VM-0-14-ubuntu`，`x86_64-unknown-linux-gnu`）。  
> 安全红线：零 Python、零改动同级 `../nautilus_trader`、**不启用 TASK8 实盘下单**、绝不在仓库/RunSpec/Paper 环境文件/日志中放置真实交易凭证。

---

## 1. 服务拓扑与隔离边界

MVP v1 采用“单一本地控制面 + 独立隔离 Worker 进程”的单机多进程模型，与架构基线一致：

| 进程 / Unit | 职责 | 网络与权限边界 |
|---|---|---|
| `mountainsea-control-api.service` | HTTP/1.1 JSON API（默认仅监听 `127.0.0.1:8080`），读写 `/var/lib/mountainsea/control` | 零 Nautilus；可选 `MOUNTAINSEA_CONTROL_API_TOKEN` Bearer 鉴权 |
| `mountainsea-trading-worker@<run_id>.service` | 单个 Paper/Sandbox `LiveNode`（`1 process = 1 run`） | 仅允许 Binance 公共行情出口（可选 `MOUNTAINSEA_DATA_PROXY_URL`）；`Restart=no`、`KillSignal=SIGINT`、`TimeoutStopSec=30s` |
| `mountainsea-backtest-worker@<run_id>.service` | 一次性离线回测作业（`Type=oneshot`） | `PrivateNetwork=true`（内核级零公网出口）、`CPUQuota=100%`、`MemoryMax=2G` |
| `mountainsea-cli` | 运维命令行（静态校验、提交/停机、状态/观测/审计/报告对比） | 不驻留，按需执行 |

控制面持久化目录 `/var/lib/mountainsea/control/` 结构：
- `control-state.json`：原子替换写入的 Run Registry、幂等索引与 Command Outbox（含最新 `telemetry` 摘要）。
- `audit.jsonl`：只追加单调序列审计流（不含任何密钥或凭证引用原文）。
- `orders.jsonl` / `fills.jsonl`：只追加单调序列 Paper 运行期订单与成交记录。
- `artifacts/<run_id>/gen-<n>/`：离线回测产出的 `report.json` 与 `fills.csv`。

---

## 2. 宿主准备与离线构建

### 2.1 创建最小权限用户与目录

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin mountainsea || true
sudo mkdir -p /opt/mountainsea/bin /opt/mountainsea/examples \
              /etc/mountainsea /var/lib/mountainsea/control /var/lib/mountainsea/datasets
sudo chown -R mountainsea:mountainsea /var/lib/mountainsea
sudo chmod 750 /etc/mountainsea /var/lib/mountainsea /var/lib/mountainsea/control
```

### 2.2 在构建目录执行离线复验脚本

在仓库根目录（确认同级存在未改动的 `../nautilus_trader`）执行：

```sh
bash deploy/scripts/verify-mvp-linux.sh
```

脚本会顺序验证：
1. `mountainsea` 与 `../nautilus_trader` commit 及后者零改动；
2. `core`/`control`/`strategy` 零 Nautilus、全 workspace 零 Python、`backtest-worker` 隔离；
3. 四个 MVP v1 二进制离线编译；
4. 全 workspace、双特性 CLI、`nautilus`（含 Sandbox 验收与 Backtest/Paper Parity）、`worker` 全特性离线测试；
5. 全特性严格 Clippy（`-D warnings`）；
6. 临时目录内 `cli control submit-backtest` -> `backtest-worker run-control-job` -> `control status` / `audit` 离线闭环冒烟。

### 2.3 构建并安装 Release 二进制

```sh
cargo build --release -p mountainsea-control --bin mountainsea-control-api --offline
cargo build --release -p mountainsea-cli --features "binance-usdm-data backtest-engine" --bin mountainsea-cli --offline
cargo build --release -p mountainsea-worker --features backtest-engine --bin mountainsea-backtest-worker --offline
cargo build --release -p mountainsea-worker --features paper-live-node --bin mountainsea-trading-worker --offline

sudo install -m 0755 target/release/mountainsea-control-api /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-cli /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-backtest-worker /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea/bin/
sudo cp -r examples/* /opt/mountainsea/examples/
```

### 2.4 安装环境变量与 Systemd Unit

```sh
# 1. 生成控制面 API Token（仅存放于宿主机 600 权限文件）
sudo cp ops/control-api.env.example /etc/mountainsea/control-api.env
sudo cp ops/trading-worker.env.example /etc/mountainsea/trading-worker.env
TOKEN="$(openssl rand -hex 32)"
sudo sed -i "s/REPLACE_WITH_GENERATED_HEX_TOKEN/${TOKEN}/" /etc/mountainsea/control-api.env
unset TOKEN
sudo chown root:mountainsea /etc/mountainsea/*.env
sudo chmod 640 /etc/mountainsea/*.env

# 2. 安装 systemd units 并启动控制面 API
sudo cp deploy/systemd/mountainsea-control-api.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-trading-worker@.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-backtest-worker@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mountainsea-control-api.service

# 3. 验证探活与鉴权生效
curl -fsS http://127.0.0.1:8080/healthz
# 未带 Bearer Token 访问 /v1/runs 应返回 401
curl -i -s http://127.0.0.1:8080/v1/runs | head -n 5
```

---

## 3. 日常运维 SOP

### 3.1 离线回测作业（零公网出口）

```sh
# 1. 静态校验并提交至本地控制面
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli validate-backtest \
  /opt/mountainsea/examples/binance-usdm-btc-backtest.toml

sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control submit-backtest \
  /opt/mountainsea/examples/binance-usdm-btc-backtest.toml \
  --idempotency-key "bt-$(date -u +%Y%m%dT%H%M%SZ)" \
  --state-dir /var/lib/mountainsea/control

# 2. 启动独立无网 backtest-worker 执行作业
sudo systemctl start mountainsea-backtest-worker@example-btc-backtest.service

# 3. 查看状态、报告与审计流水
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control status example-btc-backtest \
  --state-dir /var/lib/mountainsea/control
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli report-summary \
  /var/lib/mountainsea/control/artifacts/example-btc-backtest/gen-1/report.json
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control audit \
  --run-id example-btc-backtest --state-dir /var/lib/mountainsea/control
```

### 3.2 Paper / Sandbox 模拟盘启动与运行期观测

> 联网运行前先核对 [server-validation-runbook.md](data-execution-clients/server-validation-runbook.md) 的 V5 前置门（确认无真实交易凭证、配置为 `trading_profile = "paper"` 与 `mode = "sandbox"`、出口策略允许访问 Binance 公共行情）。

```sh
# 1. 静态校验并提交 Paper 运行（支持 smoke.exec-tester 或 trend.ema-cross）
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli validate \
  /opt/mountainsea/examples/binance-usdm-btc-paper.toml

sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control submit-paper \
  /opt/mountainsea/examples/binance-usdm-btc-paper.toml \
  --idempotency-key "paper-$(date -u +%Y%m%dT%H%M%SZ)" \
  --state-dir /var/lib/mountainsea/control

# 2. 启动对应 run_id 的独立 Paper worker 进程
sudo systemctl start mountainsea-trading-worker@example-btc-paper.service
journalctl -u mountainsea-trading-worker@example-btc-paper.service -n 50 --no-pager

# 3. 通过 CLI 或 HTTP API 查询状态、实时行情/净值/持仓、订单、成交与审计
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control status example-btc-paper \
  --state-dir /var/lib/mountainsea/control
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control telemetry example-btc-paper \
  --state-dir /var/lib/mountainsea/control
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control orders example-btc-paper \
  --state-dir /var/lib/mountainsea/control
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control fills example-btc-paper \
  --state-dir /var/lib/mountainsea/control
```

HTTP API 查询示例（使用 `/etc/mountainsea/control-api.env` 中的 Token）：

```sh
AUTH="Authorization: Bearer ${MOUNTAINSEA_CONTROL_API_TOKEN}"
curl -fsS -H "${AUTH}" http://127.0.0.1:8080/v1/runs/example-btc-paper
curl -fsS -H "${AUTH}" http://127.0.0.1:8080/v1/runs/example-btc-paper/telemetry
curl -fsS -H "${AUTH}" http://127.0.0.1:8080/v1/runs/example-btc-paper/orders
curl -fsS -H "${AUTH}" http://127.0.0.1:8080/v1/runs/example-btc-paper/fills
curl -fsS -H "${AUTH}" "http://127.0.0.1:8080/v1/audit?run_id=example-btc-paper"
```

### 3.3 优雅停机与代际升级（禁止热切换）

推荐先经控制面发出带 generation 围栏的停机请求（Worker 轮询应答后进入 `draining -> stopped` 并以退出码 `0` 退出）：

```sh
# 方式 A：CLI 停机
sudo -u mountainsea /opt/mountainsea/bin/mountainsea-cli control stop example-btc-paper \
  --generation 1 \
  --idempotency-key "stop-gen1-$(date -u +%Y%m%dT%H%M%SZ)" \
  --policy graceful \
  --reason "scheduled maintenance" \
  --state-dir /var/lib/mountainsea/control

# 方式 B：HTTP API 停机
curl -fsS -X POST -H "${AUTH}" -H "Content-Type: application/json" \
  http://127.0.0.1:8080/v1/runs/example-btc-paper/stop \
  -d '{"api_schema_version":1,"idempotency_key":"stop-http-1","expected_generation":1,"stop_policy":"graceful","reason":"maintenance"}'

# 方式 C：systemd 直接发送 SIGINT（触发同一有界停机路径）
sudo systemctl stop mountainsea-trading-worker@example-btc-paper.service
```

待 `observed_state` 变为 `stopped` 且进程退出后，若需变更策略参数或重启，使用新的 `--idempotency-key` 重新 `submit-paper`（控制面自动递增至 `generation = 2`），再启动 `systemctl start mountainsea-trading-worker@<run_id>.service`。

---

## 4. 故障排查速查

| 现象 / 状态 | 排查命令与原因 | 处置方式 |
|---|---|---|
| `observed_state = failed`，`failure = DataConnection` | 检查 `journalctl -u mountainsea-trading-worker@<id>` 与出口/代理连通性（若用 `MOUNTAINSEA_DATA_PROXY_URL`，仅支持 `http://`/`https://`） | 修复网络/代理后提交新 generation 启动 |
| 审计出现 `worker_command_expired` | 命令超过默认 `300s` TTL 未被 worker 认领 | 确认 worker 启动及时，用新 `idempotency_key` 重新提交 |
| 返回 `409 stale_generation` | 请求或旧 worker 持有的 `generation` 落后于控制面当前代 | 以 `GET /v1/runs/<id>` 最新 `generation` 为准 |
| 返回 `StopIncomplete`（退出码 `2`） | `LiveNode` 断开超过 `stop_deadline`（`15s`） | 检查 `journalctl` 断连日志与代理状态；确认进程已退出并 dispose 后再开新代 |
| `401 Unauthorized` | `/v1/*` 缺少或错误 `Authorization: Bearer <token>` | 核对 `/etc/mountainsea/control-api.env` 权限与 Token |

---

## 5. `VM-0-14-ubuntu` MVP v1 上线复验签收表

> 说明：以下严格区分**本地开发环境已验证证据**与**目标 Linux 服务器待实机签收项**，不混用结果。

| 验收项 | 本地 Windows 开发环境 | 目标服务器 `VM-0-14-ubuntu`（待实机执行并填表） |
|---|---|---|
| A. 离线验证总脚本（`verify-mvp-linux.sh`：V1–V4/V6/V7 + Backtest + Control API + Parity + Clippy） | ✅ 全量通过（零 Python、零改动 `nautilus_trader`、0 警告） | ⏳ 待执行 `bash deploy/scripts/verify-mvp-linux.sh`（记录 HEAD 与退出码 `0`） |
| B. Release 构建与 systemd 安装（`control-api` `/healthz` `200` + 未鉴权 `/v1/runs` `401`） | ✅ 本地 HTTP API 实测通过 | ⏳ 待执行并记录 `systemctl is-active mountainsea-control-api` |
| C. 离线 Backtest Worker（`PrivateNetwork=true` 跑通 `example-btc-backtest`、`blake3` 摘要与 `report.json`/`fills.csv`） | ✅ 本地实测通过（`quotes=110 orders=4 fills=4`） | ⏳ 待执行 `systemctl start mountainsea-backtest-worker@example-btc-backtest` 并核对 `blake3` 一致性 |
| D. Paper Smoke 实网公有行情 + Sandbox + 实时 Telemetry + HTTP `/stop` 优雅停机（阶段 A–I + 退出码 `0`） | ✅ 2026-12-16 ConPTY `Ctrl-C` 与 2026-12-17 HTTP `/stop` + `/telemetry` 均实测通过（退出码 `0`、`#1`–`#12` 无噪审计） | ⏳ 待在 `VM-0-14-ubuntu` 实机执行并记录 UTC 时间、`observed=stopped`、首条行情、账户净值、`exit_code=0` |
| E. TASK8 实盘 Live 执行 | ❌ 明确不在 MVP v1 范围 | ❌ 禁止在 MVP v1 启用（须独立人工安全审批） |
