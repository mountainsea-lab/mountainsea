# MountainSea Linux 隔离部署与运维手册（MVP v1 + M4 + M5）

> 范围：纯 Rust 交易平台（本地控制面 HTTP/1.1 API + SQLite WAL / JSON、离线 Backtest + Parquet Catalog、Paper/Sandbox、Binance USDⓈ-M Testnet/Demo 模拟盘，以及默认关闭且受四重门禁保护的 Mainnet Live 隔离部署模板）。
> 目标宿主：Linux（如 `VM-0-14-ubuntu`，`x86_64-unknown-linux-gnu`）。
> 安全红线：零 Python、零改动同级 `../nautilus_trader`、默认产物严禁包含 `binance-usdm-live-exec`、默认模板严禁设置 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`、绝不在仓库/RunSpec/日志中放置真实交易凭证。

---

## 1. 服务拓扑与四域物理隔离边界

MountainSea 采用“单一控制面 + 独立隔离 Worker 进程（`1 process = 1 run`）”的多域最小权限模型：

| 进程 / Unit | 运行用户与二进制目录 | 职责 | 网络与文件系统隔离边界 |
|---|---|---|---|
| `mountainsea-control-api.service` | `mountainsea` / `/opt/mountainsea/bin` | HTTP/1.1 JSON API（`127.0.0.1:8080`），管理 `/var/lib/mountainsea/control`（支持 `--storage json \| sqlite`） | 零 Nautilus；强制配置 `MOUNTAINSEA_CONTROL_API_TOKEN` Bearer 鉴权 |
| `mountainsea-backtest-worker@<run_id>.service` | `mountainsea` / `/opt/mountainsea/bin` | 一次性离线回测作业（`Type=oneshot`，含 Parquet Catalog） | `PrivateNetwork=true`（内核级零公网出口）、`CPUQuota=100%`、`MemoryMax=2G`、零 `live`/`binance`/`trading` 依赖 |
| `mountainsea-trading-worker@<run_id>.service` | `mountainsea` / `/opt/mountainsea/bin` | 单个 Paper/Sandbox `LiveNode` | 仅 Binance 公共行情出口；零交易密钥；`Restart=no`、`KillSignal=SIGINT` |
| `mountainsea-trading-worker-testnet@<run_id>.service` | `mountainsea-testnet` / `/opt/mountainsea-testnet/bin` | 单个 Binance Testnet/Demo 模拟盘 `LiveNode`（`--api-url` + 心跳租约） | 仅编译 `binance-usdm-exec`（**无 `binance-usdm-live-exec`**）；仅读 `/etc/mountainsea-testnet`（`0600` 模拟盘密钥）；`InaccessiblePaths=` 封锁 Live 目录与控制面 DB |
| `mountainsea-trading-worker-live@<run_id>.service` | `mountainsea-live` / `/opt/mountainsea-live/bin` | 单个 Binance Mainnet Live `LiveNode`（`live-control-run`） | 独立编译 `binance-usdm-live-exec`；默认 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`；仅读 `/etc/mountainsea-live`（`0440` `live-policy.json` + `0600` `live-secrets.toml`）；`InaccessiblePaths=` 封锁 Testnet/Backtest/控制面 DB |
| `mountainsea-cli` | 操作员 / `mountainsea` | 静态校验、审批/提交/停机、状态/遥测/审计/HTML 报告（支持 `--state-dir` 与 `--api-url`） | 不驻留，按需执行；日常运维使用无 Live 特性的默认二进制 |

控制面持久化目录 `/var/lib/mountainsea/control/` 结构：
- `--storage json`（默认）：`control-state.json`、`audit.jsonl`、`orders.jsonl`、`fills.jsonl`；
- `--storage sqlite`（推荐生产，`--features sqlite`）：`control.db`（WAL 模式 + 自动版本化迁移 `0001_control_plane_v1.sql` 与 `0002_live_approvals_v1.sql`）；
- `artifacts/<run_id>/gen-<n>/`：离线回测产出的 `report.json`、`report.html`（零外链内联 SVG）与 `fills.csv`。

---

## 2. 宿主准备与离线构建

### 2.1 创建最小权限隔离用户与目录

```sh
# 1. 控制面 + Paper/Sandbox + Backtest 用户
sudo useradd --system --no-create-home --shell /usr/sbin/nologin mountainsea || true
sudo mkdir -p /opt/mountainsea/bin /opt/mountainsea/examples \
              /etc/mountainsea /var/lib/mountainsea/control /var/lib/mountainsea/datasets
sudo chown -R mountainsea:mountainsea /var/lib/mountainsea
sudo chmod 750 /etc/mountainsea /var/lib/mountainsea /var/lib/mountainsea/control

# 2. Binance Testnet/Demo 模拟盘独立用户与目录
sudo useradd --system --no-create-home --shell /usr/sbin/nologin mountainsea-testnet || true
sudo mkdir -p /opt/mountainsea-testnet/bin /etc/mountainsea-testnet /var/lib/mountainsea-testnet
sudo chown -R mountainsea-testnet:mountainsea-testnet /var/lib/mountainsea-testnet
sudo chmod 750 /etc/mountainsea-testnet /var/lib/mountainsea-testnet

# 3. Binance Mainnet Live 正式盘独立用户与目录（仅在完成人工审批与模拟盘签收后部署）
sudo useradd --system --no-create-home --shell /usr/sbin/nologin mountainsea-live || true
sudo mkdir -p /opt/mountainsea-live/bin /etc/mountainsea-live /var/lib/mountainsea-live
sudo chown -R mountainsea-live:mountainsea-live /var/lib/mountainsea-live
sudo chmod 750 /etc/mountainsea-live /var/lib/mountainsea-live
```

### 2.2 在构建目录执行离线复验脚本

在仓库根目录（确认同级存在未改动的 `../nautilus_trader`）执行：

```sh
bash deploy/scripts/verify-mvp-linux.sh
```

脚本会顺序验证 7 项离线门禁：
1. `mountainsea` 与 `../nautilus_trader` commit 及后者零改动 + 全部 systemd 单元/脚本/零密钥模板 LF 换行、零私钥、零默认 `ARMED=true`；
2. 8 项 `cargo tree --offline` 依赖与特性隔离门（含 `control --features sqlite` 零 Nautilus/Tokio、`--all-features` 零 Python、`backtest-worker` 零实时执行与凭证、默认与 `binance-usdm-exec` Worker 不含 `binance-usdm-live-exec`）；
3. 离线编译隔离二进制（`control-api --features sqlite`、非 Live `cli`、`backtest-worker`、`binance-usdm-exec` `trading-worker`）；
4. 离线 CLI 静态校验 + 非 Live 二进制拒收 Live 配置/命令 + Backtest 控制面作业与无外链 HTML 报告冒烟；
5. 全特性离线测试（`--workspace`、SQLite migration 1/2、原生策略、Testnet/Demo 与 Live 门禁负向测试、真实 `LiveNode` 持仓模式错配/断连/对账故障注入、`cli_control` 审批闭环）；
6. 全特性组合严格 Clippy（`-D warnings`）；
7. 恢复默认非 Live 二进制，输出 `M5_LINUX_OFFLINE_VERIFICATION_OK`。

### 2.3 构建并按环境隔离安装 Release 二进制

```sh
# A. 控制面（SQLite WAL）、默认运维 CLI、回测 Worker 与 Paper/Sandbox Worker
cargo build --release -p mountainsea-control --features sqlite --bin mountainsea-control-api --offline
cargo build --release -p mountainsea-cli --features "binance-usdm-exec backtest-engine" --bin mountainsea-cli --offline
cargo build --release -p mountainsea-worker --no-default-features --features parquet-catalog --bin mountainsea-backtest-worker --offline
cargo build --release -p mountainsea-worker --no-default-features --features paper-live-node --bin mountainsea-trading-worker --offline

sudo install -m 0755 target/release/mountainsea-control-api /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-cli /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-backtest-worker /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea/bin/
sudo cp -r examples/* /opt/mountainsea/examples/

# B. 独立 Binance Testnet/Demo Worker（仅含 binance-usdm-exec，绝不含 binance-usdm-live-exec）
cargo build --release -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker --offline
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea-testnet/bin/

# C. 仅在完成 M5.2 模拟盘签收与 M5.3 正式盘上线评审后，单独安装 Live 二进制：
# cargo build --release -p mountainsea-worker --no-default-features --features binance-usdm-live-exec --bin mountainsea-trading-worker --offline
# sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea-live/bin/
```

### 2.4 安装环境变量、隔离密钥与 Systemd Unit

```sh
# 1. 控制面 API Token 与 Paper 环境变量（推荐在 control-api.env 中设 MOUNTAINSEA_CONTROL_STORAGE=sqlite）
sudo cp ops/control-api.env.example /etc/mountainsea/control-api.env
sudo cp ops/trading-worker.env.example /etc/mountainsea/trading-worker.env
TOKEN="$(openssl rand -hex 32)"
sudo sed -i "s/REPLACE_WITH_GENERATED_HEX_TOKEN/${TOKEN}/" /etc/mountainsea/control-api.env
sudo chown root:mountainsea /etc/mountainsea/*.env
sudo chmod 640 /etc/mountainsea/*.env

# 2. Testnet/Demo 模拟盘独立环境与 0600 密钥文件（严禁填入 Mainnet 密钥）
sudo cp ops/trading-worker-testnet.env.example /etc/mountainsea-testnet/trading-worker-testnet.env
sudo sed -i "s/REPLACE_WITH_CONTROL_API_BEARER_TOKEN/${TOKEN}/" /etc/mountainsea-testnet/trading-worker-testnet.env
sudo cp ops/binance-testnet-secrets.example /etc/mountainsea-testnet/testnet-secrets.toml
sudo chown root:mountainsea-testnet /etc/mountainsea-testnet/trading-worker-testnet.env
sudo chmod 640 /etc/mountainsea-testnet/trading-worker-testnet.env
sudo chown mountainsea-testnet:mountainsea-testnet /etc/mountainsea-testnet/testnet-secrets.toml
sudo chmod 600 /etc/mountainsea-testnet/testnet-secrets.toml
unset TOKEN

# 3. 安装 systemd units 并启动控制面 API
sudo cp deploy/systemd/mountainsea-control-api.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-trading-worker@.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-trading-worker-testnet@.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-backtest-worker@.service /etc/systemd/system/
# 仅在人工评审批准后安装 Live unit（并按 binance-live-launch-runbook.md 配置 /etc/mountainsea-live/*）:
# sudo cp deploy/systemd/mountainsea-trading-worker-live@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mountainsea-control-api.service

# 4. 验证探活与鉴权生效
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

## 5. `VM-0-14-ubuntu` Linux 上线复验签收表（MVP v1 + M4 + M5）

> 说明：以下严格区分**本地 Windows 开发环境已验证证据**与**目标 Linux 服务器待实机签收项**，不混用结果。

| 验收项 | 本地 Windows 开发环境 | 目标服务器 `VM-0-14-ubuntu`（待实机执行并填表） |
|---|---|---|
| A. 离线验证总脚本（`verify-mvp-linux.sh`：LF/零密钥卫生 + 8 项隔离门 + 全特性测试 + 严格 Clippy + Backtest/HTML 冒烟） | ✅ 全量通过（零 Python、零改动 `nautilus_trader`、0 警告） | ⏳ 待执行 `bash deploy/scripts/verify-mvp-linux.sh`（记录 HEAD 与退出码 `0`） |
| B. Release 构建与 SQLite 控制面安装（`control-api --storage sqlite` `/healthz` `200` + 未鉴权 `/v1/runs` `401`） | ✅ 本地 SQLite + HTTP API 实测通过 | ⏳ 待执行并记录 `systemctl is-active mountainsea-control-api` |
| C. 离线 Backtest Worker（`PrivateNetwork=true` 跑通 `example-btc-backtest`、`blake3` 摘要、`report.json` / `report.html` / `fills.csv`） | ✅ 本地实测通过（`quotes=110 orders=4 fills=4`） | ⏳ 待执行 `systemctl start mountainsea-backtest-worker@example-btc-backtest` 并核对 `blake3` 一致性 |
| D. Paper Smoke 实网公有行情 + Sandbox + 实时 Telemetry + HTTP `/stop` 优雅停机（阶段 A–I + 退出码 `0`） | ✅ 2026-12-16 ConPTY `Ctrl-C` 与 2026-12-17 HTTP `/stop` + `/telemetry` 均实测通过（退出码 `0`） | ⏳ 待在 `VM-0-14-ubuntu` 实机执行并记录 UTC 时间、`observed=stopped`、`exit_code=0` |
| E. Binance USDⓈ-M Testnet/Demo 模拟盘隔离服务（`mountainsea-trading-worker-testnet@` + `0600` 密钥 + `--api-url` 心跳租约 + 对账/下单/停机） | ✅ 离线构建、真实 `LiveNode` 对账/故障注入测试全通过（操作步骤见 [binance-testnet-demo-validation-runbook.md](data-execution-clients/binance-testnet-demo-validation-runbook.md)） | ⏳ 待配置 Testnet/Demo API Key 后实机联调签收 |
| F. Binance USDⓈ-M Mainnet Live 正式盘隔离模板与四重门禁（`mountainsea-trading-worker-live@`） | ✅ 四重安全门禁负向测试、持仓模式错配中止与模板卫生检查 100% 离线通过（**零 Mainnet 联网**） | ⏳ 仅在完成 A–E 签收并按 [binance-live-launch-runbook.md](data-execution-clients/binance-live-launch-runbook.md) 取得独立人工书面批准后方可启动 Stage 1 |
