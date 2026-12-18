# M5 开发任务规划：交易所执行客户端（模拟盘 / 正式盘）与控制面生产化

> 状态：M5.1 → M5.5 **全部本地工程实现、隔离模板、安全测试与验证脚本已完成**；待人工在本地代理执行 M5.2 Testnet/Demo 实网联调并在 `VM-0-14-ubuntu` 执行 Linux 宿主签收（严禁未经明确批准直接启用正式盘真实资金下单）。
> 创建日期：2026-12-18
> 前置基线：M1–M4（M4.1 → M4.5）已全部完成并推送至 `origin/dev`（`382abd6`）；`../nautilus_trader` 锁定 `09036241d0c2bd98b4d24fa779945d01394769ec`（v0.70.0，零改动）。
> 架构与历史基线：[trading-platform-architecture.md](trading-platform-architecture.md)、[config-driven-client-builders.md](data-execution-clients/config-driven-client-builders.md)、[config-driven-client-builders-implementation-plan.md](data-execution-clients/config-driven-client-builders-implementation-plan.md)（承接原 TASK8）。
> 硬红线（全程不可破坏）：
> - 纯 Rust、零 Python（`cargo tree --workspace --all-features` 禁止出现 `pyo3`/`python`）；
> - 零改动同级 `../nautilus_trader` 与 `../catalog_capture`；
> - `mountainsea-core`、`mountainsea-control`、`mountainsea-strategy`（默认特性）、`mountainsea-backtest`（默认特性）零 Nautilus 依赖；`mountainsea-backtest-worker` 零实时执行/凭证依赖；
> - 严禁明文凭证进入 `RunSpec`、TOML、数据库、日志、审计事件或错误消息；严禁 Testnet/Demo 与 Live 凭证混用；
> - **正式盘真实资金下单必须经过独立编译特性开关 + 审批/Arming + 账户白名单 + 强制硬风控四重门禁，且首次实盘验收须用户显式书面授权。**

---

## 1. 现状核查：MountainSea 当前实现 vs `nautilus_trader` v0.70.0 源码

### 1.1 MountainSea 当前执行客户端实现盘点（结论：仅实现了本地沙箱 Sandbox）

经逐包核查源码，当前仓库**仅实现了本地沙箱执行客户端（Sandbox）**，尚未实现交易所模拟盘（Testnet / Demo）与正式盘（Mainnet Live）执行客户端，各层现状如下：

| 层次与文件 | 当前实现状态 | 缺口（补充模拟盘/正式盘所需） |
|---|---|---|
| `crates/core/src/run_spec.rs`<br>`crates/core/src/config/input.rs` | `ExecutionMode` 仅含 `Sandbox`；`DataEnvironment` 仅含 `Live`；`ExecutionSpec` 仅含 `id/mode/venue/product/account_binding`；`validate_static` 硬限制仅允许 `TradingProfile::Paper + ExecutionMode::Sandbox`。 | 扩展 `DataEnvironment::Testnet \| Demo`、`ExecutionMode::Venue`、`ExecutionEnvironment`（`Testnet \| Demo \| Live`）、`credential_ref`、合约账户模式（`oms_mode` / `margin_mode` / `leverage` / `use_ws_trading`）、对账策略及 `live_approval_ref`。 |
| `crates/nautilus/Cargo.toml`<br>`crates/nautilus/src/capabilities.rs` | 仅有 `binance-usdm-data` 特性；`Capability::BinanceVenueExecution` 仅作占位枚举，`compiled_capabilities()` 刻意不暴露任何交易所执行能力。 | 拆出独立 opt-in 特性 `binance-usdm-exec`（模拟盘 Testnet/Demo）与 `binance-usdm-live-exec`（正式盘 Live，默认关闭）；精细化能力声明，防止误编译/误启用实盘。 |
| `crates/nautilus/src/builders.rs` | 仅实现 `build_paper_execution_client` -> `BuiltSimulatedExecutionClient`（固定构造 `SandboxExecutionClientFactory` + `SandboxExecutionClientConfig`，硬编码 `account_binding == "paper:btc"`、`BINANCE-PAPER`、`10_000 USDT` 零手续费本地撮合）。 | 新增 `build_binance_venue_execution_client` -> `BuiltVenueExecutionClient`，支持 `Testnet` / `Demo` / `Live`；扩展 `build_data_client_with_transport` 支持 `Testnet` / `Demo` 行情端点。 |
| `crates/nautilus/src/node/mod.rs`<br>`crates/nautilus/src/observed_client.rs`<br>`crates/nautilus/src/readiness.rs` | 仅调用 `LiveNodeBuilder::add_simulated_exec_client`；仅有 `ObservedDataClientFactory`；Readiness 阶段仅包含 `DataConnected -> InstrumentReady -> StrategyStarted -> FirstMarketData -> Ready`，无执行连接与对账门禁。 | 接入 `LiveNodeBuilder::add_exec_client`、`with_reconciliation(true)`、`with_exec_engine_config`、`with_risk_engine_config`；新增零改上游的 `ObservedExecutionClientFactory` 装饰器及 `ExecutionConnected` / `Reconciled` Readiness 阶段。 |
| `crates/worker/src/secrets.rs` | 仅定义 `SecretPurpose::MarketData` 与 `SecretProvider` trait（仅测试 fake 实现）；`required_secret_requests` 硬拒绝非 `Paper + Sandbox`。 | 扩展 `SecretPurpose::Execution`；落地受控生产 `SecretProvider`（按 `(profile, environment, account_binding)` 严格 scope 校验与 `Zeroizing` 生命周期管理）。 |
| `crates/trading/src/lib.rs`<br>`crates/control/src/wire.rs` | `mountainsea-trading` 硬拒绝 `Live`；`WorkerCommandV1` 仅含 `StartPaperRun`（`ApiPaperExecutionInputV1`），无审批/Arming 协议与 Worker 心跳租约。 | 扩展统一的 `TradingProfile` / `VenueExecution` 编排；控制面新增 `StartVenueRun`、Live 审批/Arming（`POST /v1/runs/{id}/approve`）、Worker 心跳租约、SQLite 持久化与远程 HTTP CLI。 |

> 注：历史 `crates/nautilus/examples/client_build_spike.rs` 仅在 TASK1 阶段验证过 `BinanceExecutionClientFactory` / `add_exec_client` 的纯编译 API 签名，从未接入生产路径。

---

### 1.2 `../nautilus_trader` v0.70.0（`09036241d0`）Binance USDⓈ-M 执行源码核验结论

经直接核验 `../nautilus_trader/crates/adapters/binance/` 与 `crates/live/` 源码，上游已完整提供纯 Rust、零 Python 的 Binance USDⓈ-M 模拟盘与正式盘执行能力，**无需修改上游任何代码**。关键源码事实与必须规避的工程陷阱如下：

1. **三套环境与官方端点（`common/enums.rs:133`、`common/consts.rs:52-169`、`common/urls.rs:39-220`）**：
   - `BinanceEnvironment::Live`（正式盘）：
     - REST：`https://fapi.binance.com`
     - 行情 WS：`wss://fstream.binance.com/market/ws`（`kline`/`aggTrade`）与 `wss://fstream.binance.com/public/ws`（`bookTicker`/`depth`）
     - 用户数据流 WS：`wss://fstream.binance.com/private/ws?listenKey=...`
     - WS Trading API：`wss://ws-fapi.binance.com/ws-fapi/v1`
   - `BinanceEnvironment::Testnet`（传统合约测试网）：
     - REST：`https://testnet.binancefuture.com`
     - 行情/用户流 WS：`wss://fstream.binancefuture.com/ws`
     - WS Trading API：`wss://testnet.binancefuture.com/ws-fapi/v1`
   - `BinanceEnvironment::Demo`（币安新版 Demo Trading 模拟盘）：
     - REST：`https://demo-fapi.binance.com`
     - 行情/用户流 WS：`wss://demo-fstream.binance.com/ws`
   - ⚠️ **源码关键踩坑点（Demo + `use_ws_trading`）**：上游 `futures/execution.rs:268-273` 在 `BinanceEnvironment::Demo` 且 `use_ws_trading = true`、未设 `base_url_ws_trading` 时，默认回退到 `wss://testnet.binancefuture.com/ws-fapi/v1`（Testnet 地址），连接失败时虽会降级 HTTP（`execution.rs:2121-2126`），但会造成启动延迟与跨环境握手隐患。**MountainSea 规则：`Demo` 环境默认强制 `use_ws_trading = false`（使用签名 REST 下单 + `demo-fstream` 用户数据流 WS），除非显式提供匹配的 `base_url_ws_trading`。**

2. **凭证与签名机制（`common/credential.rs:57-116, 305-388`）**：
   - `BinanceFuturesHttpClient` 与 `BinanceFuturesWsTradingClient` 统一使用 `SigningCredential::new(api_key, api_secret)`，**自动识别 Ed25519 PKCS#8（PEM/DER Base64）与 HMAC-SHA256**，两种币安 API Key 均原生支持（合约不强制 SBE/Ed25519）。
   - ⚠️ **源码安全踩坑点（环境变量静默回退）**：当 `BinanceExecutionClientConfig.api_key` 或 `api_secret` 为 `None` 时，上游 `resolve_credentials` 会自动读取进程环境变量（`BINANCE_API_KEY`、`BINANCE_FUTURES_TESTNET_API_KEY`、`BINANCE_DEMO_API_KEY`）。**MountainSea 规则：builder 必须强制要求 `SecretLease` 显式提供非空 `(api_key, api_secret)` 并写入 `SecretString`，严禁传 `None` 触发上游环境变量隐式回退！**

3. **代理全链路支持（`config.rs:400`、`futures/execution.rs:239-286, 1972-1985`）**：
   - `BinanceExecutionClientConfig.proxy_url: Option<SecretString>` 同时注入 `BinanceFuturesHttpClient`（签名 REST / listenKey / 对账）、用户数据流 WS（`build_and_connect_user_stream`）与 `BinanceFuturesWsTradingClient`，且 `Debug` 自动脱敏为 `[REDACTED]`。本地开发可通过 `MOUNTAINSEA_DATA_PROXY_URL`（或统一部署代理）直连 Binance Testnet / Demo 完成端到端验证。

4. **工厂装配与连接期行为（`factories.rs:145-212`、`futures/execution.rs:1829-2157`）**：
   - `BinanceExecutionClientFactory::new()` 根据 `BinanceProductType::UsdM` 构建 `BinanceFuturesExecutionClient`（`AccountType::Margin`，`oms_type` 默认 `OmsType::Netting`，双向持仓可设 `OmsType::Hedging`）。
   - `connect()` 自动执行：查询交易所 `dual_side_position`（Hedge/One-way 模式）→ 按 `instrument_provider.load_ids` 加载合约精度 → 应用 `futures_leverages` 与 `futures_margin_types` → 申请 `listenKey` 并建立用户数据流 WS + 30 分钟 keepalive + 断线恢复驱动 → 拉取初始 `AccountState` 并等待账户注册 → 可选连接 WS Trading API。
   - ⚠️ **持仓模式一致性风险**：上游在交易所 `dual_side_position` 与 `oms_type` 不一致时仅打 `warn` 日志（`execution.rs:1881-1887`），后续下单易触发 `-4531` 或仓位方向错配。**MountainSea 规则：接入层需将账户持仓模式与 `oms_mode` 校验纳入启动门禁/告警审计。**

5. **启动对账与运行期巡检（`crates/live/src/node/mod.rs:484-566`、`crates/live/src/node/config.rs:407-527`）**：
   - `LiveNode::start()` 原生顺序：`connect_data_phase -> flush instruments -> connect_exec_phase -> perform_startup_reconciliation -> start_trader`，对账失败自动 `abort_startup`。
   - `LiveExecutionEngineConfig` 原生支持：`reconciliation = true`、`reconciliation_lookback_mins`、`reconciliation_instrument_ids`、`inflight_check_*`、`submission_recovery_policy`、`open_check_interval_secs`（建议 10s）、`position_check_interval_secs`（建议 30s）；配合 `LiveRiskEngineConfig { full_position_exit_venues: vec![*BINANCE_VENUE], .. }` 支持条件全平单。

---

## 2. 三类执行模式产品定位与隔离矩阵

为彻底避免“沙箱 / 交易所模拟盘 / 正式盘”概念混淆，M5 统一采用如下三层执行模型：

| 模式 | 产品定位 | `trading_profile` | `execution.mode` | `data/exec.environment` | Nautilus 执行客户端 | 凭证与安全门禁 |
|---|---|---|---|---|---|---|
| **1. 本地沙箱（已实现）** | 零账户快速验证策略与实时行情接线 | `paper` | `sandbox` | `data=live` / `exec=N/A` | `SandboxExecutionClient` (`add_simulated_exec_client`) | 零凭证、零交易所下单出口；保持 100% 向后兼容 |
| **2. 交易所模拟盘（M5.2）** | 真实交易所撮合/挂单/资金/对账/断线恢复全链路演练 | `paper` | `venue` | `testnet` 或 `demo`（Data 与 Exec 强制一致） | `BinanceFuturesExecutionClient` (`add_exec_client`) | 仅限 `testnet`/`demo` scope 凭证；必须开启启动对账与 `PlatformRiskGuard`；禁止读取 `live` 凭证 |
| **3. 正式盘（M5.3，独立审批门）** | 真实资金生产交易 | `live` | `venue` | `live`（Data 与 Exec 强制一致） | `BinanceFuturesExecutionClient` (`add_exec_client`) | **四重门禁**：独立编译特性 `binance-usdm-live-exec` + 控制面审批/Arming + 部署账户/标的白名单 + 强制非空 `risk.limits` + 独立 `live` scope 凭证 |

---

## 3. M5 分阶段任务拆解（M5.1 → M5.5）

```mermaid
flowchart LR
  M51["M5.1 多环境执行领域模型与受控 SecretProvider"] --> M52["M5.2 Binance USD-M 模拟盘 Testnet/Demo 执行客户端与对账"]
  M52 --> M53["M5.3 Binance USD-M 正式盘 Live 执行客户端与四重审批门禁"]
  M51 --> M54["M5.4 控制面升级：SQLite 持久化 / Worker 心跳租约 / 远程 HTTP CLI"]
  M52 --> M55["M5.5 隔离部署模板、故障演练与 Linux 宿主签收"]
  M53 --> M55
  M54 --> M55
```

---

### M5.1：多环境执行领域模型、能力门控与受控 Worker `SecretProvider`

**目标**：在不触碰任何外部网络与真实下单的前提下，完成模拟盘/正式盘的配置 schema、静态兼容矩阵、wire 协议与生产级 worker 侧凭证租约解析边界（所有旧 Sandbox TOML/JSON 100% 向后兼容）。

**涉及包与改动点**：
- `crates/core`（零 Nautilus）
  - 扩展 `DataEnvironment`：`Live | Testnet | Demo`；
  - 扩展 `ExecutionMode`：`Sandbox | Venue`；新增 `ExecutionEnvironment`（`Testnet | Demo | Live`）、`ExecutionOmsMode`（`Netting | Hedging`）、`ExecutionMarginMode`（`Cross | Isolated`）、`StopExecutionPolicy`（`KeepPositions | CancelOpenOrders | CancelAndFlatten`）与 `ReconciliationSpec`（`enabled`, `lookback_mins`, `open_check_interval_secs`, `position_check_interval_secs`）；
  - 扩展 `ExecutionSpec`（新增 `#[serde(default, skip_serializing_if = "Option::is_none")]` 字段：`environment`、`credential_ref`、`oms_mode`、`margin_mode`、`default_leverage`、`use_ws_trading`、`reconciliation`、`on_stop_policy`、`live_approval_ref`），确保旧 Sandbox 配置的 `spec_hash` 零漂移；
  - 升级 `validate_static(&RunSpec)` 强制校验三类模式矩阵：
    - `paper + sandbox`：拒绝 `execution.environment` / `credential_ref` / `live_approval_ref`，要求 `data.environment == Live`；
    - `paper + venue`：强制 `execution.environment ∈ {Testnet, Demo}`、`data.environment` 与执行环境一致、必须提供 `execution.credential_ref`、拒绝 `live_approval_ref`；
    - `live + venue`：强制 `execution.environment == Live`、`data.environment == Live`、必须提供 `execution.credential_ref` 与 `live_approval_ref`、且 `risk_limits` 必须完整声明 `max_order_notional_usdt` / `max_position_notional_usdt` / `max_daily_loss_usdt` / `max_orders_per_minute`（缺项直接静态拒绝）。
- `crates/control`（零 Nautilus）
  - 扩展 `wire.rs`：`ApiExecutionInputV1` 向后兼容新增可选执行字段；`WorkerCommandV1` 新增 `StartVenueRun`（与 `StartPaperRun` 物理分型，明确携带 `execution_environment`、`approval_ref` 与 `spec_hash`）；
  - 新增审批领域模型与控制面存储接口预留（`LiveApprovalRecordV1`：`run_id`、`generation`、`spec_hash`、`approved_by`、`expires_at_unix_ms`、`reason`）。
- `crates/worker`
  - `secrets.rs`：扩展 `SecretPurpose::Execution { venue, product, environment, account_binding }` 与结构化 `VenueApiCredentialLease`（`Zeroizing` 包裹 `api_key` + `api_secret`，禁止 `Clone`/`Serialize`/`Debug` 暴露原文）；
  - 新增受控 `ScopedFileSecretProvider` / `ScopedEnvSecretProvider`：通过部署级只读映射文件（`0600` 权限检查）或受控变量前缀将 `SecretRef` 绑定到精确的 `(trading_profile, environment, account_binding)` 作用域；**跨环境解析（如 `paper/testnet` 请求 `live` key，或 `live` 请求 `testnet` key）直接返回 `SecretError::ScopeMismatch`**。

**验收标准**：
- [x] `mountainsea-core` / `mountainsea-control` / `mountainsea-cli` 覆盖全部正反向矩阵测试（Sandbox 兼容、`spec_hash` 稳定性、Demo 默认 `use_ws_trading = false`、Testnet/Demo 缺凭证拒绝、Data/Exec 环境错配拒绝、Live 缺审批/缺硬风控限额拒绝、`StartVenueRun` 物理分型、`LiveApprovalRecordV1` 校验，以及 CLI 精确回报缺失 `binance-usdm-exec` / `binance-usdm-live-exec` 特性）；
- [x] `mountainsea-worker` 凭证边界单测（`ScopedFileSecretProvider` + `VenueApiCredentialLease` + `trading_secret_preflight`）：验证 HMAC 与 Ed25519 PEM 解析、Unix `0600` 文件权限门禁、跨环境/跨账户 scope 隔离、租约过期拒绝、Drop 清零、错误/日志/序列化零哨兵密钥泄露；
- [x] 6 项依赖隔离门、8 个 crate 格式检查与 9 组严格 `clippy -D warnings` 全部通过。

---

### M5.2：Binance USDⓈ-M 交易所模拟盘（Testnet / Demo）执行客户端与对账接线

**目标**：打通 **Binance USDⓈ-M 交易所模拟盘（`Testnet` / `Demo`）** 完整交易闭环——真实模拟行情 + 真实交易所下单/撤单/成交回报 + 启动对账 + 周期巡检 + 平台硬风控 + 运行期控制命令（`Pause`/`Resume`/`CancelOpenOrders`/`FlattenPositions`），并在本地代理下实测跑通。

**涉及包与改动点**：
- `crates/nautilus`
  - `Cargo.toml`：新增 opt-in 特性 **`binance-usdm-exec`**（依赖 `binance-usdm-data` + `paper-live-node`，保持 `backtest-worker` 零引入）；
  - `capabilities.rs`：新增 `Capability::BinanceUsdmTestnetDemoExecution`（由 `binance-usdm-exec` 开启），同时保持正式盘能力未开启；
  - `builders.rs`：
    - 扩展 `build_data_client_with_transport` 支持 `DataEnvironment::Testnet | Demo` 映射至 `BinanceEnvironment::Testnet | Demo`；
    - 新增 `build_binance_venue_execution_client(&ExecutionSpec, &VenueCredentialsInput, &DataTransportOptions) -> Result<BuiltVenueExecutionClient, BuilderError>`：
      - 映射 `BinanceExecutionClientConfig`：`product_type = UsdM`、`environment = Testnet | Demo`、显式注入 `SecretString` 凭证（绝不传 `None` 触发上游 env fallback）、透传 `proxy_url`、`instrument_provider = load_ids`、`oms_type`、`futures_leverages`、`futures_margin_types`、`recv_window_ms = 5_000`、`treat_expired_as_canceled = true`；
      - **`Demo` 环境默认 `use_ws_trading = false`**（规避上游 `Demo` 回退至 `testnet.binancefuture.com/ws-fapi/v1` 的端点错配问题）；`Testnet` 允许按配置开启或关闭 `use_ws_trading`；
      - 显式调用 `config.validate()` 并构造 `BinanceExecutionClientFactory::new()`。
  - `observed_client.rs` & `readiness.rs`：
    - 新增零改上游的 **`ObservedExecutionClientFactory` / `ObservedExecutionClient`** 装饰器，捕获 `ExecutionClient::connect()` 成功/失败与 `generate_mass_status` 执行对账信号；
    - 扩展 `ReadinessTracker` 支持可选的 `ExecutionConnected` 与 `Reconciled` 阶段（`Sandbox` 自动保持原路径兼容；`Venue` 模式必须等到执行客户端连接与启动对账均完成，才允许推进至 `Ready`）。
  - `node/mod.rs` & `runtime.rs`：
    - 泛化 `PaperNodeRegistrations` 为 `TradingNodeRegistrations`（保留兼容别名），对 `ExecutionMode::Venue` 调用 `LiveNodeBuilder::add_exec_client(...)`、`with_reconciliation(true)`、`with_reconciliation_lookback_mins(...)`、`with_exec_engine_config(LiveExecutionEngineConfig { open_check_interval_secs, position_check_interval_secs, ... })` 及 `with_risk_engine_config(LiveRiskEngineConfig { full_position_exit_venues: vec![*BINANCE_VENUE], .. })`；
    - 保持现有 `PlatformRiskGuard`（`risk_engine_queue_execute` 拦截器）、`MountainSeaRuntimeObserver` 与运行期控制命令 100% 统一生效；
    - 停机时按 `on_stop_policy` 执行可控收尾（`cancel_open_orders` / `cancel_and_flatten` 经由具体类型策略动作闭包 + 等待残余回报落盘），超时明确回报 `StopIncomplete`。
- `crates/trading` / `crates/worker` / `crates/cli` / `examples/`
  - `mountainsea-trading` 新增 `validate_venue_paper_profile` / `prepare_venue_paper_run`；
  - `mountainsea-trading-worker` 支持解析受控 `SecretProvider` 并运行 `paper + venue (testnet/demo)`（含 `control-run` 闭环）；
  - 新增无秘密示例配置：`examples/binance-usdm-btc-testnet-demo.toml`（仅含 `credential_ref`，零明文密钥）。

**验收标准**：
- [x] 离线契约与集成测试：验证 `BinanceExecutionClientConfig` 映射（含 `Demo` 默认 `use_ws_trading = false`、代理注入、哨兵密钥零泄露、拒绝 `Live` 环境）、`ObservedExecutionClient` 连接失败/对账失败中止启动（真实 `LiveNode` 集成测试 `venue_execution_lifecycle` 3/3 通过）、`claim_venue_start` 隔离、`ScopedFileSecretProvider` + `prepare_venue_paper_worker` 闭环及 6 项 `cargo tree` 依赖隔离门；
- [ ] **本地代理实网验收（Binance Futures Testnet / Demo，`127.0.0.1:7897`）**：完整操作流程、注意事项与签收表已整理至 [M5.2 Binance USDⓈ-M 模拟盘本地代理实网验证手册](data-execution-clients/binance-testnet-demo-validation-runbook.md)，等待你用测试网/模拟盘 API Key 统一验证。

---

### M5.3：Binance USDⓈ-M 正式盘（Mainnet Live）执行客户端与四重审批门禁（承接 TASK8）

> **安全红线**：本阶段代码实现与离线安全门禁测试可按计划推进，但**任何连接 Binance Mainnet 提交真实订单的操作均严禁自动执行**，必须由用户在生产前单独确认资金限额、账户白名单与审批流程后人工开启。

**目标**：在 M5.2 模拟盘验证稳定的同一执行通道之上，叠加生产级四重安全门禁，补齐正式盘（`trading_profile = "live"` + `environment = "live"`）执行能力。

**涉及包与改动点**：
- `crates/nautilus`
  - `Cargo.toml` & `capabilities.rs`：新增显式独立特性 **`binance-usdm-live-exec`**（依赖 `binance-usdm-exec`，**默认关闭**）；未启用该特性时，即使配置合法，builder 亦直接返回 `FeatureUnavailable { required_feature: "binance-usdm-live-exec" }`，从编译产物层面隔离实盘能力。
- `crates/control`
  - 实现正式盘审批/Arming 协议：
    - `POST /v1/runs/{id}/approve`（与 `cli control approve`）：记录审批人、理由、TTL 有效期，并与精确的 `(run_id, generation, spec_hash)` 绑定，写入只追加审计日志；
    - 提交/派发 `live` run 前强校验审批有效、未过期、且 `spec_hash` 未变更；任一不满足返回 `403 live_approval_required` / `409 approval_spec_mismatch`。
- `crates/worker` & `crates/trading`
  - **四重运行期门禁（全部在 `LiveNode::build()` 前 fail-fast）**：
    1. 编译特性门：`Capability::BinanceUsdmLiveExecution` 必须已编译；
    2. 控制面审批门：校验 `LiveApprovalRecordV1` 与当前 `(run_id, generation, spec_hash)` 精确匹配且未过期；
    3. 部署级 Arming 与白名单门：必须显式设置 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true` 且 `(account_binding, instruments)` 命中部署只读 allowlist；
    4. 硬风控底线门：强制校验 `max_order_notional_usdt`、`max_position_notional_usdt`、`max_daily_loss_usdt`、`max_orders_per_minute` 全部显式配置且在部署硬顶（hard ceiling）之内；
  - 账户持仓模式强对齐校验：连接后若 Binance 实盘 `dual_side_position` 与 `oms_mode` 不一致，立即中止启动并记录审计事件，禁止在错误持仓模式下交易；
  - 故障注入测试套件：模拟断线重连、未知下单结果（依赖 `inflight_check` + `reconciliation` 查单而非盲目重试）、部分成交、停机 `cancel_open_orders` / `keep_positions` 策略。

**验收标准**：
- [x] 离线安全负向全覆盖测试（`crates/worker/tests/live_safety_gates.rs`、`crates/trading/src/live_gates.rs`、`crates/control` SQLite migration `0002_live_approvals_v1.sql`、`crates/cli/tests/cli_control.rs`）：覆盖未编译 `binance-usdm-live-exec`、缺审批、过期审批、`spec_hash` 变更、未设 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`、账户/标的越权、缺风控限额或超部署上限、使用非 `live` scope 凭证、普通 `control-run` 不误领 Live 任务、持仓模式不匹配——全部在连接/下单前 100% 拒绝、零密钥回显并留痕审计；
- [x] 离线故障注入测试（`crates/nautilus/tests/venue_execution_lifecycle.rs`）：真实 `LiveNode` 覆盖持仓模式错配立刻断连并在策略启动前以 `ReadinessFailure::PositionModeMismatch` 中止、持仓模式探针失败以 `ExecutionConnection` 中止、连接/对账失败中止、对齐后启动对账与多代幂等重启；
- [x] 正式盘人工上线清单（[M5.3 Binance USDⓈ-M 正式盘人工上线与应急操作手册](data-execution-clients/binance-live-launch-runbook.md)）与零密钥策略白名单模板（`ops/binance-live-policy.example.json`）就绪；**未获用户独立书面授权前，不执行任何 Mainnet 下单**。

---

### M5.4：控制面运维能力升级（SQLite 持久化、Worker 心跳租约、远程 HTTP CLI）

**目标**：让控制面具备支撑模拟盘/正式盘长期无人值守运行的可靠性与远程运维体验，避免 JSON 单文件并发瓶颈与双活 Worker 并发下单风险。

**涉及包与改动点**：
- `crates/control`（零 Nautilus）
  - **Worker 心跳与租约（Lease / Fencing）**：
    - 定义 `WorkerLeaseV1`（`run_id`、`generation`、`worker_instance_id`、`acquired_at_unix_ms`、`heartbeat_at_unix_ms`、`lease_ttl_ms`）；
    - 新增 `POST /v1/runs/{id}/heartbeat`（续租 + 附带最新观测摘要）；超过 `lease_ttl_ms` 无心跳自动标记 run 为 `Degraded`（暴露 `worker_lease_expired = true`），防止旧 Worker 假死后新旧双活同时下单；
  - **结构化持久化后端（可选 `sqlite` 特性）**：
    - 在现有 `RunStore` / `AuditLog` / `TelemetryStore` trait 之下新增 `SqliteRunStore` / `SqliteAuditLog`（WAL 模式 + 事务原子更新，保持 `JsonFileRunStore` 零额外依赖作为默认轻量后端）；
    - 增加 `migrations/` SQL 版本化迁移脚本。
- `crates/worker`
  - `trading-worker control-run` 支持通过 HTTP 直连 `mountainsea-control-api`（`--api-url` + Bearer token）领取命令、定时续租心跳、推送遥测增量与终态结果（保留 `--state-dir` 本地文件模式兼容）。
- `crates/cli`
  - `mountainsea-cli control` 新增 `--api-url <http://host:port>`（+ `MOUNTAINSEA_CONTROL_API_TOKEN`）远程操作模式，支持本机 CLI 远程执行 `submit` / `approve` / `status` / `telemetry` / `orders` / `fills` / `pause` / `resume` / `cancel-orders` / `flatten` / `stop` / `audit`，无需 SSH 触碰服务器本地状态目录。

**验收标准**：
- [x] `mountainsea-control` 租约与心跳单测：覆盖租约独占、并发 Worker 冲突拦截（`WorkerLeaseConflict` / `409 worker_lease_conflict`）、过期自动降级（`Degraded` + `worker_lease_expired = true` + 幂等审计）、过期接管恢复与旧 generation 续租被 `409 stale_generation` 拒绝；
- [x] `SqliteRunStore` / `SqliteAuditLog` / `SqliteTelemetryStore`（WAL 模式 + 版本化 SQL 迁移 `crates/control/migrations/0001_control_plane_v1.sql`）与 `JsonFileRunStore` / `JsonlAuditLog` / `JsonlTelemetryStore` 共享契约测试全部通过；
- [x] `mountainsea-cli control --api-url` -> `mountainsea-control-api` -> `mountainsea-trading-worker control-run --api-url` 全链路离线集成测试（含 Bearer Token 鉴权、心跳租约、遥测、运行期控制与停机）及 7 项依赖隔离门禁全部通过。

---

### M5.5：环境隔离部署模板、Linux 宿主签收与收口

**目标**：将模拟盘/正式盘部署隔离落地到 Linux 生产模板，并完成 `VM-0-14-ubuntu` 目标主机编译与端到端签收。

**涉及包与改动点**：
- `deploy/systemd/` & `ops/`：
  - 新增 `mountainsea-trading-worker-testnet@.service`（仅授权 Testnet/Demo secret 文件，独立状态目录）；
  - 新增 `mountainsea-trading-worker-live@.service`（独立系统用户、`0600` Live secret 映射文件、独立 `MOUNTAINSEA_LIVE_EXECUTION_ARMED` 开关与审计目录、明确禁止与回测/模拟盘共享凭证）；
  - 新增 `ops/binance-testnet-secrets.example` 与 `ops/binance-live-secrets.example`（零真实密钥占位模板）。
- `deploy/scripts/verify-mvp-linux.sh`：
  - 补充依赖隔离检查（确认默认 `mountainsea-trading-worker` 未开启 `binance-usdm-live-exec`、确认 `backtest-worker` 零 `binance-usdm-exec` / 零实盘凭证）；
  - 在 `VM-0-14-ubuntu` 执行离线全量构建、测试、Clippy 与 Testnet/Demo 端到端实测签收，并回填 [mvp-v1-linux-deployment-runbook.md](mvp-v1-linux-deployment-runbook.md)。

**验收标准**：
- [x] 新增隔离 systemd 模板（`deploy/systemd/mountainsea-trading-worker-testnet@.service`、`deploy/systemd/mountainsea-trading-worker-live@.service`，含独立用户与 `InaccessiblePaths=` 跨域隔离）、零密钥模板（`ops/binance-live-secrets.example`、`ops/trading-worker-testnet.env.example`、`ops/trading-worker-live.env.example`、`examples/binance-usdm-btc-live.example.toml`）与升级版 7 阶段 `deploy/scripts/verify-mvp-linux.sh`（LF 换行、零私钥、零默认 `ARMED=true`、8 项依赖/特性隔离门与非 Live 二进制拒收实盘验证）全部就绪并本地校验通过；
- [ ] 目标 Linux 宿主 `VM-0-14-ubuntu` 全量构建、离线脚本复验与 Testnet/Demo 模拟盘运行签收（待同步至目标 Linux 服务器执行并回填 [mvp-v1-linux-deployment-runbook.md](mvp-v1-linux-deployment-runbook.md)）。

---

## 4. 实施节奏与追踪清单

> 已确认推进顺序：`M5.1 -> M5.2 -> M5.4 -> M5.3 -> M5.5`（先跑通 Binance Testnet/Demo 模拟盘，再补齐心跳租约/SQLite/远程 HTTP CLI 运维底座，随后叠加正式盘四重安全门禁，最后完成隔离部署模板与 Linux 宿主签收）。

| 子阶段 | 核心交付 | 依赖前置 | 安全门禁 | 状态 |
|---|---|---|---|---|
| **M5.1** | 多环境执行领域模型（Sandbox / Testnet / Demo / Live）+ 静态矩阵校验 + 受控只读映射文件 `SecretProvider` | M4.5 | 零联网、零下单 | ✅ 已完成（离线全量测试、9 组 Clippy 与 6 项隔离门全通过） |
| **M5.2** | `binance-usdm-exec` + Binance USDⓈ-M 模拟盘（Testnet/Demo 双支持）执行客户端 + 对账 + `ObservedExecutionClient` | M5.1 | 仅模拟盘，禁止 Live 凭证 | ✅ 离线实现与验收完成（待提供 Testnet/Demo API Key 执行代理实网联调） |
| **M5.4** | Worker 心跳租约 + SQLite 持久化后端 + 远程 HTTP CLI / Worker 模式 | M5.1 | 零 Nautilus 渗透控制面 | ✅ 已完成（离线单测、SQLite 契约测试、远程 HTTP 端到端集成测试、严格 Clippy 与 7 项隔离门全通过） |
| **M5.3** | `binance-usdm-live-exec` + Binance USDⓈ-M 正式盘执行客户端 + 四重审批/白名单/风控门禁 + 持仓模式强对齐（原 TASK8） | M5.2、M5.4 | **需独立人工审批，严禁自动实盘下单** | ✅ 离线实现、负向门禁/故障注入测试与人工上线手册完成（零 Mainnet 联网） |
| **M5.5** | Testnet/Live 隔离 systemd 模板 + 零密钥模板 + 7 阶段 `verify-mvp-linux.sh` 升级 + Linux 手册更新 | M5.2、M5.3、M5.4 | 最小权限、零真实密钥入库 | ✅ 模板/脚本/文档本地交付完成（待 `VM-0-14-ubuntu` 实机签收） |

---

## 5. 已确认决策

1. **模拟盘对接环境（选项 A）**：同时支持 `testnet`（`testnet.binancefuture.com`）与 `demo`（`demo-fapi.binance.com`），均映射自 `nautilus_trader` 原生 `BinanceEnvironment`；其中 `demo` 默认关闭 `use_ws_trading` 走稳定签名 REST 下单 + `demo-fstream` 用户数据流。
2. **M5 推进顺序**：按 `M5.1 -> M5.2 -> M5.4 -> M5.3 -> M5.5` 依次推进，每个子阶段独立完成代码、离线测试、严格 Clippy/依赖隔离验收及本地 `dev` commit。
3. **首版 Worker `SecretProvider`**：采用部署级只读映射文件（Unix 下强检 `0600` 权限，按 `SecretRef -> { api_key, api_secret, allowed_profile, allowed_environment, allowed_account_binding }` 显式绑定并支持 HMAC 与 Ed25519 PEM/Base64），同时保留 `SecretProvider` trait 便于未来扩展 Vault / AWS KMS。
