# Binance USDⓈ-M 模拟盘（Testnet / Demo）部署与运行手册

> **适用场景**：你已经申请好币安 USDⓈ-M 合约模拟盘 API Key，希望先明确**该选用哪几个配置文件**，并按步骤完成 **本地 Windows 快速直跑验证** 或 **Linux 服务器长期运行观察**（支持 `native.ewo-lambo@1.0.0` 的 `s1` / `s2` 策略及 `native.bar-ema@1.0.0` 连通冒烟策略）。
>
> **安全边界**：
> 1. 本文档全部基于 `binance-usdm-exec` 特性，**编译期与运行期永久拒绝 Mainnet 正式盘实盘下单**。
> 2. **严禁**把真实 API Key / Secret 写入仓库内的任何文件或提交到 Git；密钥文件必须放在**仓库目录之外**（Linux 必须 `chmod 0600`）。
> 3. **严禁**将币安主网（Mainnet）密钥填入模拟盘密钥文件。

---

## 1. 配置文件选型一览（拿到密钥后先看这里）

模拟盘运行一共涉及 **两类核心配置**（Linux 服务化托管另加 **一类环境变量文件**）：

### 1.1 策略运行配置（按目标 3 选 1）

| 你的目标 | 使用的策略配置文件 | 核心特点 |
|---|---|---|
| **长期观察 `s2` 策略（`ls_dca`，默认推荐）** | [`examples/binance-usdm-btc-testnet-ewo-lambo-s2.toml`](../examples/binance-usdm-btc-testnet-ewo-lambo-s2.toml) | 5 币种（`BTC / ETH / BNB / LINK / XRP`），`bars:5m` + 内部聚合 `4h`，`startup_bars = 888`，首单 `100 USDT` + 3 级 DCA，默认多空双向 |
| **长期观察 `s1` 策略（`ls_atr`）** | [`examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml`](../examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml) | 5 币种（`BTC / ETH / BNB / LINK / XRP`），`bars:5m` + 内部聚合 `4h`，`startup_bars = 288`，单笔固定 `200 USDT`，无 DCA，默认多空双向 |
| **首次连通性 / 下单极速冒烟** | [`examples/binance-usdm-btc-testnet-demo.toml`](../examples/binance-usdm-btc-testnet-demo.toml) | `native.bar-ema@1.0.0`（`bars:1m`，5/15 均线），几分钟内即可验证连接、对账、下单与平仓闭环 |

> **建议顺序**：第一次拿到模拟盘密钥，建议先用 `binance-usdm-btc-testnet-demo.toml` 跑通 5 分钟确认账号/代理/持仓模式无误，再切换为 `s1` 或 `s2` 长期观察（因为 `ewo-lambo` 属于 5m 超跌反弹低频策略，可能数小时到数天才触发一次真实开仓信号）。

### 1.2 仓库外密钥映射文件（必选，由模板复制）

| 模板文件（仓库内，零真实密钥） | 本地 Windows 放置建议 | Linux 服务器放置路径 |
|---|---|---|
| [`ops/binance-testnet-secrets.example`](../ops/binance-testnet-secrets.example) | `C:\temp\mountainsea-testnet-secrets.toml` | `/etc/mountainsea-testnet/testnet-secrets.toml`（必须 `chmod 0600`） |

### 1.3 Linux `systemd` 托管附加文件（仅 Linux 服务器部署需要）

| 仓库模板 | 宿主机目标路径 | 用途 |
|---|---|---|
| [`ops/control-api.env.example`](../ops/control-api.env.example) | `/etc/mountainsea/control-api.env`（`0640`） | 控制面 Bearer Token 与存储后端（`json` / `sqlite`） |
| [`ops/trading-worker-testnet.env.example`](../ops/trading-worker-testnet.env.example) | `/etc/mountainsea-testnet/trading-worker-testnet.env`（`0640`） | 模拟盘 Worker 控制面 URL、Token、租约 TTL 与可选代理 |
| [`deploy/systemd/mountainsea-control-api.service`](../deploy/systemd/mountainsea-control-api.service) | `/etc/systemd/system/mountainsea-control-api.service` | 控制面 HTTP API 服务 |
| [`deploy/systemd/mountainsea-trading-worker-testnet@.service`](../deploy/systemd/mountainsea-trading-worker-testnet@.service) | `/etc/systemd/system/mountainsea-trading-worker-testnet@.service` | 模拟盘隔离 Worker 模板（`1 进程 = 1 LiveNode`） |

---

## 2. 关键核对：你的密钥属于 `testnet` 还是 `demo`？

币安目前存在两套独立的模拟盘环境，**密钥不能混用**，且配置中的三处字段（数据环境、执行环境、密钥作用域）必须完全一致：

| 对比项 | Binance Futures Testnet（`testnet.binancefuture.com`） | Binance Demo Trading（币安官网模拟交易 `demo-fapi.binance.com`） |
|---|---|---|
| REST / WS 端点 | `testnet.binancefuture.com` / `fstream.binancefuture.com` | `demo-fapi.binance.com` / `demo-fstream.binance.com` |
| 密钥文件节名 | `[secrets."secret:binance:testnet:btc-sim"]` | `[secrets."secret:binance:demo:btc-sim"]` |
| 密钥文件 `allowed_environment` | `"testnet"` | `"demo"` |
| 密钥文件 `allowed_account_binding` | `"testnet:btc-sim"` | `"demo:btc-sim"` |
| 策略 TOML `[[clients.data]].environment` | `"testnet"`（仓库默认） | **改为 `"demo"`** |
| 策略 TOML `[clients.execution].environment` | `"testnet"`（仓库默认） | **改为 `"demo"`** |
| 策略 TOML `[clients.execution].account_binding` | `"testnet:btc-sim"` | **改为 `"demo:btc-sim"`** |
| 策略 TOML `[clients.execution].credential_ref` | `"secret:binance:testnet:btc-sim"` | **改为 `"secret:binance:demo:btc-sim"`** |

> **提示**：如果你申请的是 **Binance Demo Trading** 密钥，请先把仓库里的策略配置（如 `examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml`）复制到仓库外目录（如 `C:\temp\ewo-lambo-s1-demo.toml` 或 `/etc/mountainsea-testnet/ewo-lambo-s1.toml`），再将上述 4 处字段改为 `demo` 值。Demo 环境下引擎会自动启用 `use_ws_trading = false`（签名 REST 下单 + `demo-fstream` 用户回报流），无需手动调底层开关。

### 2.1 开跑前必检的 4 项账号与环境条件

1. **API 权限**：模拟盘 API Key 已开启 **合约交易（Futures Trading）**；同时支持 HMAC-SHA256 与 Ed25519 密钥。
2. **持仓模式一致**：示例配置默认 `oms_mode = "netting"`，请确保币安模拟盘合约网页端设置为 **单向持仓（One-way Mode）**；若网页端为双向持仓（Hedge Mode），下单会报 `-4061`。
3. **测试余额充足**：确认模拟盘合约账户有可用 USDT（建议 `>= 3,000 USDT`）。
4. **系统时钟准确**：本机时钟偏差需 `< 1s`，否则签名请求会报 `-1021 Timestamp for this request is outside of the recvWindow`。

### 2.2 可选：按需调整策略参数（建议复制到仓库外修改）

- **开启做空分支**：默认关闭；如需开启 4h MACD 死叉做空，必须**同时修改两处**：
  ```toml
  [strategy.parameters.short]
  enabled = true

  [risk.limits]
  allowed_sides = "both"   # 否则平台硬风控 PlatformRiskGuard 会拒绝开空单
  ```
- **调整下单金额**：通过 `[strategy.parameters.sizing] fixed_order_notional_usdt` 控制（币安合约单笔最小名义价值通常为 `100 USDT`，`s1` 默认 `200.00`，`s2` 默认首单 `100.00` + 3 级 DCA 最大合计约 `972 USDT`，务必保持在 `[risk.limits]` 的 `max_order_notional_usdt` 和 `max_position_notional_usdt` 以内）。

---

## 3. 部署路线一：本地 Windows 快速直跑（推荐首次验证）

适合本机通过代理（如 `http://127.0.0.1:7897`）直接验证密钥、连接、历史 K 线预热、对账与策略运行。

### 步骤 1：在仓库外创建密钥文件

```powershell
New-Item -ItemType Directory -Force -Path C:\temp | Out-Null
Copy-Item ops\binance-testnet-secrets.example C:\temp\mountainsea-testnet-secrets.toml
```

编辑 `C:\temp\mountainsea-testnet-secrets.toml`，按你的模拟盘类型填入真实 `api_key` 和 `api_secret`（其余作用域字段保持与策略 TOML 一致）：

```toml
schema_version = 1

[secrets."secret:binance:testnet:btc-sim"]
api_key = "<替换为你的_TESTNET_API_KEY>"
api_secret = "<替换为你的_TESTNET_API_SECRET>"
allowed_profile = "paper"
allowed_environment = "testnet"
allowed_account_binding = "testnet:btc-sim"
allowed_venue = "binance"
allowed_product = "usd_m"
allowed_purpose = "execution"
```

> 若使用 **Demo Trading**，填下方 `[secrets."secret:binance:demo:btc-sim"]` 节，并复制一份策略 TOML 到 `C:\temp\` 按第 2 节把 4 处 `testnet` 改为 `demo`。

### 步骤 2：编译模拟盘 CLI 与 Trading Worker

```powershell
$env:RUSTUP_TOOLCHAIN = "stable"
$env:CARGO_BUILD_JOBS = "2"

cargo build --offline -p mountainsea-cli --features binance-usdm-exec --bin mountainsea-cli
cargo build --offline -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker
```

### 步骤 3：静态预检配置文件（零联网、不读密钥）

以默认运行 `s2` 为例（跑 `s1` 则把文件名换为 `binance-usdm-btc-testnet-ewo-lambo-s1.toml`）：

```powershell
.\target\debug\mountainsea-cli.exe validate examples\binance-usdm-btc-testnet-ewo-lambo-s2.toml
```

确认输出包含 `Static validation passed.` 且 `capabilities` 含有 `"binance-usdm-testnet-demo-execution"`（且**不含** `"binance-usdm-live-execution"`）。

### 步骤 4：设置代理并启动 `venue-paper-run`

```powershell
# 若需通过本地代理访问币安（仅支持 http:// 或 https://，禁止 socks*）
$env:MOUNTAINSEA_DATA_PROXY_URL = "http://127.0.0.1:7897"
$env:RUST_LOG = "info"

# 清理可能残留的 BINANCE_* 环境变量，确保凭证严格来自 ScopedFileSecretProvider
Remove-Item Env:BINANCE_API_KEY, Env:BINANCE_API_SECRET, Env:BINANCE_FUTURES_TESTNET_API_KEY, Env:BINANCE_FUTURES_TESTNET_API_SECRET, Env:BINANCE_DEMO_API_KEY, Env:BINANCE_DEMO_API_SECRET -ErrorAction SilentlyContinue

# 启动默认 s2（或替换为 s1 / demo 策略配置路径）
.\target\debug\mountainsea-trading-worker.exe venue-paper-run `
  examples\binance-usdm-btc-testnet-ewo-lambo-s2.toml `
  --secrets-file C:\temp\mountainsea-testnet-secrets.toml
```

### 步骤 5：确认正常启动与优雅停机

1. 启动日志中应依次看到：
   - `Using explicit worker deployment proxy from MOUNTAINSEA_DATA_PROXY_URL (value redacted).`（若配置了代理）
   - `binance-testnet-md` 与 `binance-testnet-exec` 连接成功；
   - `Startup reconciliation completed`（启动对账完成）；
   - `NATIVE-STRATEGY-001` 启动并拉取历史 5m K 线预热，Readiness 进入 `Ready`。
2. 停止运行：在终端按 **`Ctrl-C`**，Worker 会先执行配置中的 `on_stop_policy = "cancel_open_orders"` 撤销未成交挂单，再断连释放资源，最终退出码为 `0`。

---

## 4. 部署路线二：Linux 服务器长期托管运行（`systemd` + 控制面）

适合在 Linux 服务器上 7×24 小时托管观察，支持远程 CLI 查看账户净值/持仓/成交/审计，以及运行期动态执行 `pause` / `cancel-orders` / `flatten` / `resume` / `stop`。

### 步骤 1：创建隔离系统用户与目录

```bash
sudo useradd --system --home-dir /var/lib/mountainsea --shell /usr/sbin/nologin mountainsea
sudo useradd --system --home-dir /var/lib/mountainsea-testnet --shell /usr/sbin/nologin mountainsea-testnet

sudo install -d -o mountainsea -g mountainsea -m 0750 /var/lib/mountainsea/control /etc/mountainsea /opt/mountainsea/bin
sudo install -d -o mountainsea-testnet -g mountainsea-testnet -m 0750 /var/lib/mountainsea-testnet /etc/mountainsea-testnet /opt/mountainsea-testnet/bin
```

### 步骤 2：在源码目录构建隔离 Release 二进制并安装

```bash
# 1. 控制面 API（推荐开启 sqlite WAL 持久化）与 CLI
cargo build --release --offline -p mountainsea-control --features sqlite --bin mountainsea-control-api
cargo build --release --offline -p mountainsea-cli --features binance-usdm-exec --bin mountainsea-cli

# 2. 模拟盘专用 Trading Worker（严禁开启 binance-usdm-live-exec）
cargo build --release --offline -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker

# 3. 安装到各自隔离目录
sudo install -m 0755 target/release/mountainsea-control-api /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-cli /opt/mountainsea/bin/
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea-testnet/bin/
```

### 步骤 3：准备控制面与模拟盘配置、密钥及环境变量

```bash
# 1. 生成控制面鉴权 Token（同一 Token 需填入两份 .env）
TOKEN="$(openssl rand -hex 32)"

# 2. 控制面环境变量
sudo cp ops/control-api.env.example /etc/mountainsea/control-api.env
sudo sed -i "s|REPLACE_WITH_GENERATED_HEX_TOKEN|${TOKEN}|" /etc/mountainsea/control-api.env
sudo sed -i 's|^MOUNTAINSEA_CONTROL_STORAGE=.*|MOUNTAINSEA_CONTROL_STORAGE=sqlite|' /etc/mountainsea/control-api.env
sudo chown root:mountainsea /etc/mountainsea/control-api.env
sudo chmod 0640 /etc/mountainsea/control-api.env

# 3. 模拟盘 Worker 环境变量
sudo cp ops/trading-worker-testnet.env.example /etc/mountainsea-testnet/trading-worker-testnet.env
sudo sed -i "s|REPLACE_WITH_CONTROL_API_BEARER_TOKEN|${TOKEN}|" /etc/mountainsea-testnet/trading-worker-testnet.env
# 若服务器需要代理访问币安，取消最后一行 MOUNTAINSEA_DATA_PROXY_URL 注释并填入 http://127.0.0.1:7897
sudo chown root:mountainsea-testnet /etc/mountainsea-testnet/trading-worker-testnet.env
sudo chmod 0640 /etc/mountainsea-testnet/trading-worker-testnet.env

# 4. 模拟盘密钥文件（务必改为你自己的模拟盘 Key，且严格 0600 权限！）
sudo cp ops/binance-testnet-secrets.example /etc/mountainsea-testnet/testnet-secrets.toml
sudo nano /etc/mountainsea-testnet/testnet-secrets.toml
sudo chown mountainsea-testnet:mountainsea-testnet /etc/mountainsea-testnet/testnet-secrets.toml
sudo chmod 0600 /etc/mountainsea-testnet/testnet-secrets.toml

# 5. 放置待提交的策略配置（按需选 s1 或 s2；若是 Demo 密钥，同步按第 2 节改 4 处字段）
sudo cp examples/binance-usdm-btc-testnet-ewo-lambo-s1.toml /etc/mountainsea-testnet/ewo-lambo-s1.toml
sudo cp examples/binance-usdm-btc-testnet-ewo-lambo-s2.toml /etc/mountainsea-testnet/ewo-lambo-s2.toml
sudo chown root:mountainsea-testnet /etc/mountainsea-testnet/ewo-lambo-s*.toml
sudo chmod 0640 /etc/mountainsea-testnet/ewo-lambo-s*.toml
```

### 步骤 4：安装并启动控制面 `systemd` 服务

```bash
sudo cp deploy/systemd/mountainsea-control-api.service /etc/systemd/system/
sudo cp deploy/systemd/mountainsea-trading-worker-testnet@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mountainsea-control-api.service

# 确认控制面健康
curl -fsS http://127.0.0.1:8080/healthz
```

### 步骤 5：静态校验、提交运行任务并启动模拟盘 Worker

以默认启动 **`s2`**（`run_id = example-btc-testnet-ewo-lambo-s2`）为例；若同时或单独运行 **`s1`**，将路径和 `run_id` 换为 `example-btc-testnet-ewo-lambo-s1` 即可：

```bash
export MOUNTAINSEA_CONTROL_API_TOKEN="<与 /etc/mountainsea/control-api.env 中一致的 TOKEN>"

# 1. 静态校验策略配置
/opt/mountainsea/bin/mountainsea-cli validate /etc/mountainsea-testnet/ewo-lambo-s2.toml

# 2. 向控制面提交模拟盘任务（generation = 1）
/opt/mountainsea/bin/mountainsea-cli control submit-paper \
  /etc/mountainsea-testnet/ewo-lambo-s2.toml \
  --idempotency-key submit-s2-gen1 \
  --api-url http://127.0.0.1:8080

# 3. 启动对应的 systemd Worker 实例（实例名必须与配置中的 run_id 完全一致）
sudo systemctl start mountainsea-trading-worker-testnet@example-btc-testnet-ewo-lambo-s2.service

# 4. 查看实时运行日志
sudo journalctl -u mountainsea-trading-worker-testnet@example-btc-testnet-ewo-lambo-s2.service -f
```

---

## 5. 日常运维、监控与应急操作（Linux 控制面 CLI）

所有命令均可直接通过 `--api-url http://127.0.0.1:8080` 执行（前提已导出 `MOUNTAINSEA_CONTROL_API_TOKEN`）：

```bash
RUN_ID="example-btc-testnet-ewo-lambo-s2"
CLI="/opt/mountainsea/bin/mountainsea-cli"
API="--api-url http://127.0.0.1:8080"

# 查看运行状态与租约心跳
$CLI control status "$RUN_ID" $API

# 查看实时净值、持仓、行情计数、风控拦截计数与暂停状态
$CLI control telemetry "$RUN_ID" $API

# 查看持久化订单事件与成交记录
$CLI control orders "$RUN_ID" --limit 50 $API
$CLI control fills "$RUN_ID" --limit 50 $API

# 查看只追加审计日志
$CLI control audit --run-id "$RUN_ID" --limit 50 $API
```

### 运行期应急控制（不停机）与优雅停机

```bash
# 暂停新开仓（豁免 reduce_only 平仓）
$CLI control pause "$RUN_ID" --generation 1 --idempotency-key pause-1 --reason "manual pause" $API

# 撤销全部挂单
$CLI control cancel-orders "$RUN_ID" --generation 1 --idempotency-key cancel-1 --reason "cancel open" $API

# 紧急全平仓
$CLI control flatten "$RUN_ID" --generation 1 --idempotency-key flatten-1 --reason "emergency flatten" $API

# 恢复策略开仓
$CLI control resume "$RUN_ID" --generation 1 --idempotency-key resume-1 --reason "resume" $API

# 远程优雅停机（推荐，优于直接 systemctl stop）
$CLI control stop "$RUN_ID" --generation 1 --idempotency-key stop-1 --policy graceful --reason "planned stop" $API
```

> **重要重启原则**：`mountainsea-trading-worker-testnet@.service` 默认 `Restart=no`。停机后如需重新启动，必须先通过 `mountainsea-cli control submit-paper ... --generation <下一代号>` 递增 `generation` 再次提交，再 `systemctl start` 启动新实例，避免陈旧任务重放。

### Docker Compose 部署下的快捷观察命令

若通过 [`deploy/docker/`](../deploy/docker/README.md) Docker Compose 运行，可在 `deploy/docker/` 目录下直接使用：

```bash
./scripts/ctl.sh status        # 运行状态与心跳租约
./scripts/ctl.sh telemetry     # 账户净值、5 币种持仓、行情/K 线计数与风控状态
./scripts/ctl.sh orders 50     # 持久化订单事件
./scripts/ctl.sh fills 50      # 实际成交明细
./scripts/ctl.sh audit 50      # 控制面审计日志
./scripts/ctl.sh log-files     # 列出落盘的轮转日志文件（deploy/docker/logs/）
./scripts/ctl.sh tail worker   # 直接跟踪最新 Worker 持久化日志文件
./scripts/ctl.sh logs          # 实时跟踪 Docker stdout 日志

# 筛选策略每小时指标心跳、开平仓、成交与拒单告警日志（直接查落盘文件）
grep -iE "native\.ewo-lambo|heartbeat|live-ready|entering|adding|exiting|FILLED|CLOSED|DENIED|REJECTED|skipped" \
  logs/trading-worker/*.log | tail -n 50

# 核对启动高精度模式、4h/5m 历史预热与对账结果
grep -E "precision:|historical warmup|Reconciliation complete|reached Ready" \
  logs/trading-worker/*.log | tail -n 30
```

> **直接裸机 / `systemd` 运行开启日志落盘**：只需在环境变量中设置 `MOUNTAINSEA_LOG_DIR=/var/log/mountainsea`（可选 `MOUNTAINSEA_LOG_LEVEL=info`、`MOUNTAINSEA_LOG_FILE_LEVEL=info`、`MOUNTAINSEA_LOG_MAX_SIZE_MB=50`、`MOUNTAINSEA_LOG_MAX_BACKUPS=10`），`mountainsea-trading-worker`（通过 Nautilus 原生异步轮转日志）与 `mountainsea-control-api`（`control-api.log`）均会自动按体积轮转写入日志文件。

---

## 6. 常见故障速查

| 现象 / 报错 | 原因 | 解决方法 |
|---|---|---|
| `secret scope does not match request` | 策略 TOML 中的 `environment` / `account_binding` / `credential_ref` 与密钥文件中的 `allowed_*` 不一致（最常见是混用了 `testnet` 与 `demo`） | 对照第 2 节，统一两处 `environment`、`account_binding`、`credential_ref` 与密钥节作用域 |
| `secret mapping file must restrict group and other permissions (0600)` | Linux/macOS 密钥文件权限过宽 | 执行 `chmod 0600 <secrets.toml>` |
| `-1021 Timestamp for this request is outside of the recvWindow` | 本机系统时间偏差过大 | Windows 执行 `w32tm /resync`；Linux 执行 `sudo chronyc makestep` |
| `-4061 Order's position side does not match user's setting` | 币安模拟盘持仓模式与 `oms_mode = "netting"` 不一致 | 在币安模拟盘网页端切换为**单向持仓（One-way Mode）** |
| `-4164 Order's notional must be no smaller than 100` | 单笔下单名义金额低于 100 USDT | 调高 `[strategy.parameters.sizing] fixed_order_notional_usdt`（建议 `>= 120.00`） |
| 开启 `short.enabled = true` 后空单被拦截（`platform_risk:side_not_allowed`） | `[risk.limits] allowed_sides` 仍为 `"long_only"` | 同步改为 `allowed_sides = "both"` |
| `required capability ... is unavailable; required feature: binance-usdm-exec` | 二进制编译时未开启 `binance-usdm-exec` 特性 | 重新按第 3 节 / 第 4 节指定 `--features binance-usdm-exec` 编译 |

> 更多完整验证项与安全负向测试用例，可继续参考 [`docs/data-execution-clients/binance-testnet-demo-validation-runbook.md`](data-execution-clients/binance-testnet-demo-validation-runbook.md) 与 [`docs/mvp-v1-linux-deployment-runbook.md`](mvp-v1-linux-deployment-runbook.md)。
