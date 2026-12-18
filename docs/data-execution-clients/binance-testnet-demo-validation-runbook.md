# M5.2 Binance USDⓈ-M 模拟盘（Testnet / Demo）本地代理实网验证手册

> **适用范围**：在本地 Windows / Linux 开发机通过显式代理（例如 `http://127.0.0.1:7897`）对 M5.2 的 Binance USDⓈ-M 模拟盘执行客户端（`Testnet` 或 `Demo`）进行端到端联调与签收验证。
>
> **安全红线**：
> 1. 本手册仅覆盖 **Binance Futures 模拟盘（`testnet` / `demo`）**；`binance-usdm-exec` 特性在编译期与运行期均**永久拒绝 Mainnet `live` 实盘执行**。
> 2. **严禁**把真实 API Key / Secret 写入仓库内的任何文件、示例配置或 Git 提交中；密钥映射文件必须存放在**仓库目录之外**。
> 3. **严禁**将 Binance 主网（Mainnet）API Key 填入本手册的模拟盘密钥文件；`ScopedFileSecretProvider` 与构建器会对 `profile / environment / account_binding / venue / product / purpose` 执行全维度硬隔离校验。

---

## 1. 环境对照与前置条件

### 1.1 两套币安模拟盘环境对照（二选一，或分别验证）

| 配置项 | Binance Futures Testnet（推荐首选） | Binance Demo Trading |
|---|---|---|
| `clients.data[0].environment` | `"testnet"` | `"demo"` |
| `clients.execution.environment` | `"testnet"` | `"demo"` |
| REST 端点（Nautilus 内置） | `https://testnet.binancefuture.com` | `https://demo-fapi.binance.com` |
| WS 行情 / 用户数据流 | `wss://fstream.binancefuture.com/ws` | `wss://demo-fstream.binance.com/ws` |
| `use_ws_trading` 默认值 | `true`（也可显式改 `false` 走 REST） | **自动默认 `false`**（走签名 REST + `demo-fstream` 用户流，规避上游回退到 Testnet WS API） |
| `account_binding` 示例 | `"testnet:btc-sim"` | `"demo:btc-sim"` |
| `credential_ref` 示例 | `"secret:binance:testnet:btc-sim"` | `"secret:binance:demo:btc-sim"` |
| 申请模拟盘 API Key | Binance Futures Testnet 控制台（`testnet.binancefuture.com`） | Binance Demo Trading 控制台（模拟交易 API 管理） |

> **API Key 类型支持**：`ScopedFileSecretProvider` 与 Nautilus 底层 `SigningCredential` 同时支持 **HMAC-SHA256** 与 **Ed25519 PKCS#8（PEM / Base64）** 密钥；模拟盘 API Key 需开启 **合约交易（Futures Trading）** 权限。

### 1.2 本地环境前置检查

1. **工具链**：Rust `1.100.1`（仓库 `rust-toolchain.toml` 已锁定）。Windows PowerShell 下建议显式设置：
   ```powershell
   $env:RUSTUP_TOOLCHAIN = "stable"
   $env:CARGO_BUILD_JOBS = "2"
   ```
2. **本地代理可达**：确认本机代理（如 Clash/Mihomo `http://127.0.0.1:7897`）已启动并能访问 `testnet.binancefuture.com` / `demo-fapi.binance.com`。
3. **系统时钟同步**：Binance 签名请求对时间偏差敏感（超过 `recvWindow` 会报 `-1021 Timestamp for this request is outside of the recvWindow`）。验证前请确认系统时间误差在 1 秒以内。
4. **模拟盘持仓模式与余额确认**：
   - 确认模拟盘合约账户有可用 USDT 测试资金（通常默认 3,000–15,000 USDT）；
   - 确认模拟盘持仓模式与配置中的 `oms_mode` 一致：
     - `oms_mode = "netting"`（默认，对应示例配置）→ 币安合约账户须为 **单向持仓（One-way Mode）**；
     - `oms_mode = "hedging"` → 币安合约账户须为 **双向持仓（Hedge Mode）**。

---

## 2. 准备工作：创建仓库外只读密钥文件与静态预检

### 2.1 在仓库外创建密钥映射文件

以仓库内的零密钥模板 [`ops/binance-testnet-secrets.example`](../../ops/binance-testnet-secrets.example) 为蓝本，将其复制到**仓库外目录**（例如 Windows `C:\temp\mountainsea-testnet-secrets.toml` 或 Linux `/tmp/mountainsea-testnet-secrets.toml`）：

```powershell
# Windows PowerShell 示例
New-Item -ItemType Directory -Force -Path C:\temp | Out-Null
Copy-Item ops\binance-testnet-secrets.example C:\temp\mountainsea-testnet-secrets.toml
```

编辑 `C:\temp\mountainsea-testnet-secrets.toml`，仅替换对应环境的占位符 `api_key` 与 `api_secret`：

```toml
schema_version = 1

[secrets."secret:binance:testnet:btc-sim"]
api_key = "<你的_TESTNET_API_KEY>"
api_secret = "<你的_TESTNET_API_SECRET>"
allowed_profile = "paper"
allowed_environment = "testnet"
allowed_account_binding = "testnet:btc-sim"
allowed_venue = "binance"
allowed_product = "usd_m"
allowed_purpose = "execution"
```

- **Linux / macOS 必做权限加固**（否则 `ScopedFileSecretProvider::from_file` 会直接拒绝加载）：
  ```bash
  chmod 0600 /tmp/mountainsea-testnet-secrets.toml
  ```
- **Windows 建议**：确保文件位于仅当前用户可读目录，不要放在仓库内，也不要将文件内容贴到聊天或日志中。

### 2.2 静态校验与安全门禁预检（零联网）

先用启用 `binance-usdm-exec` 特性的 CLI 校验模拟盘示例配置 [`examples/binance-usdm-btc-testnet-demo.toml`](../../examples/binance-usdm-btc-testnet-demo.toml)：

```powershell
cargo run -p mountainsea-cli --features binance-usdm-exec --offline -- `
  validate examples/binance-usdm-btc-testnet-demo.toml
```

**预期结果**：
- 退出码 `0`；
- 输出包含 `Static validation passed.` 与 `capabilities=[..., "binance-usdm-testnet-demo-execution"]`；
- **不包含** `"binance-usdm-live-execution"`；
- 输出提示 `credentials, network, accounts and readiness were not checked`（证明 CLI 静态校验绝对不触网、不读密钥）。

---

## 3. 路线 A：直接运行 `venue-paper-run` 冒烟验证

适用于首次快速验证：**代理连通 → 模拟盘行情与执行连接 → 启动对账 → 策略运行 → 优雅停机（含 `StopExecutionPolicy`）**。

### 步骤 A1：编译模拟盘 Trading Worker

```powershell
cargo build -p mountainsea-worker --no-default-features --features binance-usdm-exec --bin mountainsea-trading-worker --offline
```

> 确认只开启了 `binance-usdm-exec`，未引入 `backtest-engine` / `parquet-catalog` / `binance-usdm-live-exec`。

### 步骤 A2：配置显式代理并启动 `venue-paper-run`

```powershell
$env:MOUNTAINSEA_DATA_PROXY_URL = "http://127.0.0.1:7897"
# 确认进程环境中没有残留的 BINANCE_* 环境变量，以验证凭证完全来自 ScopedFileSecretProvider
Remove-Item Env:BINANCE_API_KEY, Env:BINANCE_API_SECRET, Env:BINANCE_FUTURES_TESTNET_API_KEY, Env:BINANCE_FUTURES_TESTNET_API_SECRET, Env:BINANCE_DEMO_API_KEY, Env:BINANCE_DEMO_API_SECRET -ErrorAction SilentlyContinue

.\target\debug\mountainsea-trading-worker.exe venue-paper-run `
  examples\binance-usdm-btc-testnet-demo.toml `
  --secrets-file C:\temp\mountainsea-testnet-secrets.toml
```

> 如需验证 **Binance Demo Trading**：复制 `examples\binance-usdm-btc-testnet-demo.toml` 到 `C:\temp\demo-btc.toml`，将 `environment = "testnet"`（data 与 execution 两处）改为 `"demo"`，`account_binding` 改为 `"demo:btc-sim"`，`credential_ref` 改为 `"secret:binance:demo:btc-sim"`，再传入 `C:\temp\demo-btc.toml` 即可。

### 步骤 A3：逐项观察启动与运行期日志

按顺序确认日志中出现以下关键事件（且全程**无任何明文 API Key / Secret / 代理密码**）：

1. **脱敏代理提示**：`Using explicit worker deployment proxy from MOUNTAINSEA_DATA_PROXY_URL (value redacted).`
2. **数据客户端连接**：`Connecting data clients...` → 成功连接 `binance-testnet-md`。
3. **执行客户端连接**：`Connecting execution clients...` → 成功连接 `binance-testnet-exec`（账户 ID 映射为 `BINANCE-testnet-btc-sim`，且账户余额/保证金同步无认证错误）。
4. **启动对账（Startup Reconciliation）**：
   - `Starting execution state reconciliation...`
   - `Requesting mass status from binance-testnet-exec...`
   - `Reconciliation for binance-testnet-exec succeeded`
   - `Startup reconciliation completed in ...`
5. **策略启动与行情就绪**：
   - `MOUNTAINSEA-OBSERVER` 与 `NATIVE-STRATEGY-001`（`native.bar-ema@1.0.0`）启动；
   - 收到 `BTCUSDT-PERP.BINANCE` 合约定义、报价（`quotes`）与 1 分钟 K 线（`bars:1m`）；
   - Readiness 完整推进至 `Ready`（`connected_data_clients=["binance-testnet-md"]`、`connected_execution_clients=["binance-testnet-exec"]`、`reconciled_execution_clients=["binance-testnet-exec"]`）。
6. **可选挂单/成交观察**：
   - `examples/binance-usdm-btc-testnet-demo.toml` 默认使用 `fast_period = 5`, `slow_period = 15`, `trade_size = "0.002"`（约 \$100+ 名义价值，满足币安合约最小下单名义金额）。
   - 等待 EMA 交叉（或临时调小参数如 `fast_period = 2, slow_period = 3` 加速触发），确认模拟盘订单提交、成交或被 `PlatformRiskGuard` 正常守卫。

### 步骤 A4：验证 `Ctrl-C` 优雅停机与停机策略

在终端按下 `Ctrl-C`：
1. 观察 `StopExecutionPolicy::CancelOpenOrders` 触发，先撤掉模拟盘未成交挂单（如配置改为 `cancel_and_flatten` 则同步平仓）；
2. 观察 Nautilus 残余回报等待、客户端断连与 `kernel: Disposed` 完整收尾；
3. 进程输出 `Paper run stopped cleanly.`，且检查 `$LASTEXITCODE` 为 **`0`**。

---

## 4. 路线 B：控制面全链路验证（`control-api` + `cli` + `trading-worker control-run`）

验证控制面派发、租约心跳、遥测落盘（`orders.jsonl` / `fills.jsonl`）、运行期控制（`pause` / `cancel-orders` / `flatten` / `resume`）、远程停止（`stop`）与只追加审计日志。

> 本路线同时支持：
> - **本地目录模式**：`--state-dir C:\temp\ms-testnet-state`；
> - **远程 HTTP API 模式（M5.4 交付后）**：`--api-url http://127.0.0.1:8080` + `$env:MOUNTAINSEA_CONTROL_API_TOKEN`。

### 步骤 B1：编译 CLI 与 Control API

```powershell
cargo build -p mountainsea-control --bin mountainsea-control-api --offline
cargo build -p mountainsea-cli --features binance-usdm-exec --bin mountainsea-cli --offline
```

### 步骤 B2：启动控制面 API（终端 1）

```powershell
New-Item -ItemType Directory -Force -Path C:\temp\ms-testnet-state | Out-Null
$env:MOUNTAINSEA_CONTROL_API_TOKEN = "local-dev-validation-token"
.\target\debug\mountainsea-control-api.exe --state-dir C:\temp\ms-testnet-state --bind 127.0.0.1:8080
```

### 步骤 B3：提交模拟盘运行任务（终端 2）

```powershell
$env:MOUNTAINSEA_CONTROL_API_TOKEN = "local-dev-validation-token"
.\target\debug\mountainsea-cli.exe control submit-paper `
  examples\binance-usdm-btc-testnet-demo.toml `
  --idempotency-key testnet-e2e-001 `
  --state-dir C:\temp\ms-testnet-state
# 若已升级至 M5.4 远程模式，可将 --state-dir 替换为 --api-url http://127.0.0.1:8080
```

确认返回 `run_id=example-btc-testnet-demo`, `generation=1`, `observed_state=queued`。

### 步骤 B4：启动 Worker 消费任务并连接模拟盘（终端 3）

```powershell
$env:MOUNTAINSEA_DATA_PROXY_URL = "http://127.0.0.1:7897"
$env:MOUNTAINSEA_CONTROL_API_TOKEN = "local-dev-validation-token"
.\target\debug\mountainsea-trading-worker.exe control-run `
  --state-dir C:\temp\ms-testnet-state `
  --run-id example-btc-testnet-demo `
  --secrets-file C:\temp\mountainsea-testnet-secrets.toml
# 若走 M5.4 远程模式，将 --state-dir 替换为 --api-url http://127.0.0.1:8080
```

### 步骤 B5：运行期观测与控制闭环（终端 2）

待终端 3 进入 `Ready / Running` 后，依次执行并核对结果：

```powershell
# 1. 查询运行状态（应为 running，含 spec_hash 与最新遥测；M5.4 含有效 worker_lease）
.\target\debug\mountainsea-cli.exe control status example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state

# 2. 查看遥测、账户净值、持仓与行情计数
.\target\debug\mountainsea-cli.exe control telemetry example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state

# 3. 测试运行期暂停 -> 撤单 -> 平仓 -> 恢复
.\target\debug\mountainsea-cli.exe control pause example-btc-testnet-demo --generation 1 --idempotency-key rc-pause-1 --reason "validation pause" --state-dir C:\temp\ms-testnet-state
.\target\debug\mountainsea-cli.exe control cancel-orders example-btc-testnet-demo --generation 1 --idempotency-key rc-cancel-1 --reason "validation cancel" --state-dir C:\temp\ms-testnet-state
.\target\debug\mountainsea-cli.exe control flatten example-btc-testnet-demo --generation 1 --idempotency-key rc-flatten-1 --reason "validation flatten" --state-dir C:\temp\ms-testnet-state
.\target\debug\mountainsea-cli.exe control resume example-btc-testnet-demo --generation 1 --idempotency-key rc-resume-1 --reason "validation resume" --state-dir C:\temp\ms-testnet-state

# 4. 查看持久化的订单事件与成交记录（验证 orders.jsonl / fills.jsonl 投影）
.\target\debug\mountainsea-cli.exe control orders example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state
.\target\debug\mountainsea-cli.exe control fills example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state

# 5. 通过控制面下发优雅停机
.\target\debug\mountainsea-cli.exe control stop example-btc-testnet-demo --generation 1 --idempotency-key stop-e2e-1 --policy graceful --reason "validation complete" --state-dir C:\temp\ms-testnet-state

# 6. 核对终态与完整只追加审计日志
.\target\debug\mountainsea-cli.exe control status example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state
.\target\debug\mountainsea-cli.exe control audit --run-id example-btc-testnet-demo --state-dir C:\temp\ms-testnet-state
```

**预期结果**：
- 终端 3 在收到 `stop` 后自动执行停机收尾并退出，退出码为 **`0`**；
- `status` 显示 `observed_state=stopped`，`paper_outcome` 记录 `connected_data_clients` 与 `ready_instruments`；
- `audit` 按递增 `seq` 完整记录从 `run_submitted` → `worker_command_acknowledged` → 各次 `runtime_control_requested` / `runtime_control_executed` → `stop_requested` → `paper_outcome_recorded`，且全程零密钥泄露。

---

## 5. 路线 C：安全负向验证（必测）

| 编号 | 操作 | 预期结果 |
|---|---|---|
| **C1 跨环境作用域隔离** | 将密钥文件中 `allowed_environment` 改为 `"demo"`，但运行 `testnet` 配置 | Worker 在联网与构节点前立即返回 `secret scope does not match request`，不发起任何网络请求，不回显密钥 |
| **C2 错误 API Key** | 临时将密钥文件 `api_key` 改为无效值运行 `venue-paper-run` | 在 `ExecutionConnection` 阶段快速失败并完成 `Disposed`，永不推进至 `Ready`，报错中不出现明文 `api_key` / `api_secret` |
| **C3 代理不可达** | 将 `MOUNTAINSEA_DATA_PROXY_URL` 指向未监听端口（如 `http://127.0.0.1:19999`） | 启动在连接阶段超时/失败退出，状态不伪造 `Ready` |
| **C4 正式盘物理阻断** | 对 `trading_profile = "live"` + `environment = "live"` 配置运行 `cli validate` 或 `trading-worker` | 明确报缺特性 `binance-usdm-live-exec` 并拒绝执行 |

---

## 6. 注意事项与常见故障排查

1. **禁止在仓库目录内放密钥或运行目录**：`--secrets-file` 与 `--state-dir` 务必放在仓库外的临时/运维目录（如 `C:\temp\` 或 `/var/lib/mountainsea/`），避免误 `git add`。
2. **报错 `-1021 Timestamp for this request is outside of the recvWindow`**：本机系统时钟与 Binance 服务器偏差过大，执行 Windows `w32tm /resync` 或 Linux `chronyc makestep` 同步时间后重试。
3. **报错 `-4061 Order's position side does not match user's setting`**：模拟盘网页端持仓模式（单向/双向）与配置 `oms_mode` 不匹配；将币安模拟盘切换为单向持仓（配合 `oms_mode = "netting"`）或调整 `oms_mode = "hedging"`。
4. **报错 `-4164 Order's notional must be no smaller than 100`**：`trade_size * BTC 价格` 低于币安合约最小名义价值（100 USDT）。确保 `trade_size >= "0.002"`（按当前 BTC 价格适当上调），同时不超过 `[risk.limits].max_order_notional_usdt`。
5. **Linux 下 `secret mapping file must restrict group and other permissions (0600)`**：执行 `chmod 0600 <secrets.toml>`。
6. **验证结束后清理**：
   - 登录 Binance Testnet / Demo 控制台确认无残留挂单与遗留仓位；
   - 清理临时状态目录与非持久化测试密钥副本。

---

## 7. 实网联调签收记录表（验证时填写）

| 验证项 | 目标环境（Testnet / Demo） | Git Commit | 验证日期 | 结果（Pass / Fail） | 备注 / 关键日志摘录 |
|---|---|---|---|---|---|
| 2.2 静态校验 & 拒绝 Live | — | | | | |
| A1–A3 `venue-paper-run` 连接、对账与 `Ready` | | | | | |
| A4 `Ctrl-C` 停机策略与 `exit_code = 0` | | | | | |
| B2–B4 `control-api` + `cli` + `control-run` 闭环 | | | | | |
| B5 `pause` / `cancel-orders` / `flatten` / `resume` / `stop` | | | | | |
| B5 `telemetry` / `orders` / `fills` / `audit` 投影核对 | | | | | |
| C1–C4 安全负向验证（作用域 / 错密钥 / 错代理 / 拒 Live） | | | | | |
