# M4 开发任务规划：策略、数据与风控产品化

> 状态：M4.1、M4.2、M4.3 已完成并验证通过（M4.3 落地零改上游的 MessageBus 统一硬风控拦截器 `PlatformRiskGuard`、原生/共享策略统一运行期控制命令 `Pause`/`Resume`/`CancelOpenOrders`/`FlattenPositions` 及 HTTP/CLI/Worker 全链路闭环）；下一步待推进 M4.4。
> 创建日期：2026-12-17
> 架构依据：[trading-platform-architecture.md](trading-platform-architecture.md)
> 硬红线（全程不可破坏）：
> - 纯 Rust、零 Python（`cargo tree --workspace --all-features` 禁止出现 `pyo3`/`python`）；
> - 零改动同级 `../nautilus_trader`（锁定 `09036241d0c2bd98b4d24fa779945d01394769ec` / v0.70.0）；
> - 保持 `mountainsea-core`、`mountainsea-control`、`mountainsea-strategy` 零 Nautilus 依赖，保持 `backtest-worker` 与 `trading-worker` 独立进程及特征隔离；
> - 严禁启用 TASK8 实盘下单或提交任何真实凭证；所有新增能力均须通过离线测试 + 本地代理 Paper 复验。

---

## 1. M4 目标与总览

MVP v1 已打通“配置校验 -> 控制面入队 -> 离线 CSV 回测 / 代理实网 Sandbox Paper -> 实时观测与优雅停机”闭环，但当前仍受限于：
1. 仅支持单标的 `BTCUSDT-PERP.BINANCE` 与 Quote 级驱动（无多标的、无 K 线 Bar 订阅/回放）；
2. `SignalStrategy` 仅支持简单市价单，缺乏 `LimitOrder` / `reduce_only` / 撤单 / 强平及真实业务策略；
3. 缺少平台级硬风控护栏（日亏熔断、敞口上限、限流）与运行期应急控制命令（`Pause`/`Resume`/`CancelOpenOrders`/`FlattenPositions`）；
4. 回测仅支持内存 CSV（`BacktestEngine`），尚未接入大规模历史数据的 `ParquetDataCatalog` + `BacktestNode` 流式分块回测；
5. 回测报告尚缺标准绩效指标（Sharpe/Sortino、最大回撤、胜率、盈亏比、资金曲线）及可分享的独立 HTML 报告。

M4 将上述能力拆为 **5 个可独立编译、测试、提交的垂直切片（M4.1 → M4.5）**：

```mermaid
flowchart LR
  M41["M4.1 多标的与 Bar K 线管线"] --> M42["M4.2 原生 Nautilus 策略模块与观测宿主"]
  M42 --> M43["M4.3 平台风控护栏与运行期控制命令"]
  M41 --> M44["M4.4 Parquet Catalog 与 BacktestNode 流式回测"]
  M42 --> M45["M4.5 增强绩效指标与独立 HTML 报告"]
  M44 --> M45
```

---

## 2. 分阶段任务拆解与验收标准

### M4.1：多标的（Multi-Instrument）与 K 线（Bar）数据管线

**目标**：解除单标的硬编码，打通 Binance USDⓈ-M 多标的与 K 线（Bar）在 Backtest 与 Paper 模拟盘的统一驱动（已核验上游 `nautilus-binance` 原生支持 `<symbol>@kline_<interval>` 的 `subscribe_bars`/`unsubscribe_bars`，支持分钟及以上周期、拒绝秒级）。

**涉及包与改动点**：
- `crates/core`
  - 扩展 `DataSubscription`：在 `Quotes`、`Trades` 之外新增 `Bars(BarSpec)`（周期 `1m`/`3m`/`5m`/`15m`/`30m`/`1h`/`4h`/`1d`，价格类型 `last`/`mid`，明确拒绝 Binance Futures 不支持的 `1s`）；
  - 扩展 `BacktestDataFormat`：新增 `BarCsv`（头字段 `ts_event_ns,open,high,low,close,volume`，单调递增时间戳与 OHLC 合理性校验）；
  - 放开 Binance USDⓈ-M 规范 `InstrumentId` 静态校验规则（如 `<BASE>USDT-PERP.BINANCE`，仍严格拒绝非规范后缀与重复标的）。
- `crates/control`
  - 扩展 `ApiDataClientInputV1` / `WorkerRunSpecV1` 与 wire 映射（向后兼容旧 `quotes`/`trades`，支持 `bars:<spec>`，确保规范化 `spec_hash` 稳定）。
- `crates/strategy`
  - 新增纯值类型 `BarSnapshot`（`instrument_id`, `bar_spec`, `open`, `high`, `low`, `close`, `volume`, `ts_event_ns`）；
  - 扩展 `SignalStrategy`：新增带默认空实现的 `on_bar(&mut self, bar: &BarSnapshot) -> Vec<StrategyIntent>`（旧 Quote 策略零破坏兼容）。
- `crates/nautilus`
  - `builders.rs`：解除 `BTCUSDT-PERP.BINANCE` 单标的限制，按校验通过的 `spec.instruments` 列表构建 `load_ids`；
  - `shared_strategy.rs`：支持多标的注册与订阅、`subscribe_bars` / `on_bar` 转发、多标的 `PaperPositionSnapshot` 周期快照；
  - `backtest.rs`：支持 `bar_csv` 加载与回放，保留 `quote_csv` 全量兼容。
- `examples/`：新增多标的/Bar 示例配置与小样本 `bar_csv` fixture。

**验收标准**：
- [x] `mountainsea-core` / `mountainsea-control` 覆盖多标的与 `Bars` 合法/非法解析、去重、schema 与 `spec_hash` 单测；
- [x] `mountainsea-nautilus` 新增 **Bar 级 Backtest/Paper Parity** 集成测试（同策略在 `BacktestEngine` 与 Sandbox `LiveNode` 收到相同 Bar 序列产出一致成交）；
- [x] 本地代理实网验证同时订阅 `BTCUSDT-PERP.BINANCE` 与 `ETHUSDT-PERP.BINANCE`（含 `1m` K 线与报价）正常就绪、接收实时闭合 `1m` K 线（`bars=2`）并优雅停机（`exit_code=0`）。

---

### M4.2：原生 Nautilus 自定义策略模块与平台观测宿主底座

**源码调研结论（基于 `../nautilus_trader` v0.70.0 / `09036241d0`）**：
1. `LiveNode::add_strategy<T>` 与 `BacktestEngine::add_strategy<T>` 均要求具体类型 `T: Strategy + StrategyNative + DataActorNative + Component + Debug + 'static`；`DataActor::subscribe_*` 与 `Trader` 均按具体类型 `T` 通过 `try_get_actor_unchecked::<T>` 从全局 `ActorRegistry` 取出策略实例，因此**不能**把原生策略塞进 `Box<dyn Strategy>` 或转发 `S::on_start` 的外层代理结构，而应让自定义策略直接以具体类型注册。
2. 原生 Nautilus `Strategy`（配合 `nautilus_strategy!` 宏）已完整提供 `OrderApi`（市价/限价/止损/`reduce_only`/`post_only`/OCO/Bracket）、`submit_order` / `cancel_all_orders` / `close_all_positions` / `market_exit`、`Cache`、`Portfolio`、`Clock` 定时器及全套 `on_order_*` / `on_position_*` 回调，无需再平行设计 `StrategyIntent` DSL。
3. `Trader` 支持同一节点内注册多个不同 `StrategyId` 与 `order_id_tag` 的策略，且 `nautilus_common::msgbus` 公开了 `subscribe_order_events` / `subscribe_position_events` 与 `StrategyNative::portfolio_rc()`；因此可通过一个无下单的平台观测策略 **`MountainSeaRuntimeObserver`**（独立 `StrategyId = MOUNTAINSEA-OBS`）自动旁路订阅目标自定义策略的订单/持仓/行情事件，零样板接入 Readiness、Telemetry（`orders.jsonl`/`fills.jsonl`/净值/持仓）与 Backtest 成交指标采集。

**目标**：建立可长期维护自定义原生 Nautilus 策略的 `crates/strategy/src/strategies/` 模块与静态注册体系，消除平行 `StrategyIntent` 扩张成本，同时保持默认特性零 Nautilus 隔离。

**涉及包与改动点**：
- `crates/strategy`
  - `Cargo.toml`：默认特性保持零 Nautilus（仅元数据 `StrategyDescriptor` 与参数 schema 校验，供 `cli validate` / `trading` / `backtest` 静态校验使用）；新增 opt-in `nautilus` 特性（仅依赖已锁定的 `nautilus-common` / `nautilus-core` / `nautilus-model` / `nautilus-trading` / `anyhow` / `log`，零 `nautilus-live`/`nautilus-backtest`/`nautilus-binance`/Python，100% 支持离线构建）；
  - 新增 `NativeStrategyLaunchContext` 与 `NativeStrategyRegistrar` trait（统一向 `LiveNode` 与 `BacktestEngine` 注册具体原生策略类型 `T`）；
  - 建立 `crates/strategy/src/strategies/` 目录与统一静态注册入口 `register_native_strategy` / `is_native_strategy`；
  - 落地标准原生模板策略 **`native.bar-ema@1.0.0`**（`crates/strategy/src/strategies/native_bar_ema.rs`）：直接使用 `StrategyCore`、`nautilus_strategy!`、`DataActor`、`self.order().market(...)`（含 `reduce_only` 反向平仓）、`self.portfolio().net_position(...)`、`self.close_all_positions(...)` 与多标的隔离状态，作为后续所有自定义策略的维护范本；
  - 保留既有 `smoke.exec-tester@1.0.0` 与 `trend.ema-cross@1.0.0` 100% 向后兼容。
- `crates/nautilus`
  - `Cargo.toml`：`paper-live-node` 与 `backtest-engine` 特性开启 `mountainsea-strategy/nautilus`；
  - 新增 `crates/nautilus/src/observer.rs`（`MountainSeaRuntimeObserver`）：按目标 `StrategyId` 自动旁路观测所有订单生命周期事件、成交明细、账户净值、多标的持仓与 Readiness，并在 `on_stop` 干净退订 msgbus handler；
  - 为 `LiveNode` 与 `BacktestEngine` 实现 `NativeStrategyRegistrar`，在 `runtime.rs`（Paper）与 `backtest.rs`（Backtest）自动路由原生自定义策略 + `MountainSeaRuntimeObserver`；
- `crates/backtest` / `crates/trading` / `examples/`
  - `validate_backtest_spec`、`validate_paper_profile` 统一基于 `static_strategy` 支持任意注册的原生策略；
  - 新增原生模板策略的 Backtest 与 Paper 示例配置（`examples/binance-usdm-btc-backtest-native-bar.toml`、`examples/binance-usdm-multi-paper-native.toml`）。

**验收标准**：
- [x] 依赖隔离门：`cargo tree -p mountainsea-core -p mountainsea-control -p mountainsea-strategy`（默认特性）零 Nautilus；`cargo tree --workspace --all-features` 零 Python；`backtest-worker` 零 `nautilus-live`/`nautilus-binance`/`mountainsea-trading`；
- [x] `native.bar-ema@1.0.0` 覆盖参数校验单测、离线 `bar_csv` 确定性回测（`bars=60`、`orders=7`、`fills=7`、`blake3:8361403b...` 两次运行字节级一致）与 **原生策略 Backtest/Paper Parity** 集成测试（验证 `MountainSeaRuntimeObserver` 在 Backtest 与 Sandbox Paper 下完整捕获订单、成交、USDT 净值与仓位，且策略源码零平台样板）；
- [x] 本地代理实网跑通 `examples/binance-usdm-multi-paper-native.toml`（双标的 `BTCUSDT-PERP.BINANCE` + `ETHUSDT-PERP.BINANCE`、`quotes=6421`、`bars=2` 闭合 `1m` K 线、USDT 账户净值与持仓观测及 `control stop` 优雅停机 `phase=Stopped`）。

---

### M4.3：平台级硬风控护栏（Risk Guard）与运行期控制命令

**目标**：在 Nautilus `RiskEngine` 之外提供统一口径、不可被策略绕过的平台级硬风控，以及控制面可下发、可审计的运行期应急控制命令。

**涉及包与改动点**：
- `crates/core`
  - 定义版本化、强类型 `RiskLimitsSpec`（与 `risk_profile` 预设绑定，并允许在 RunSpec 中显式覆写）：
    - `max_order_notional_usdt`（单笔最大名义金额）
    - `max_position_notional_usdt`（单标的最大净名义敞口）
    - `max_daily_loss_usdt`（单日最大亏损熔断阈值，含已实现 + 未实现）
    - `max_orders_per_minute`（滚动窗口下单频率上限）
    - `allowed_sides`（`both` / `long_only` / `short_only`）
  - 保持纯领域无 I/O，并将 `RiskLimitsSpec` 纳入 `spec_hash`。
- `crates/nautilus`
  - 新增 `risk_guard.rs`：`PlatformRiskGuard`（纯确定性硬风控状态机）与零改上游的 MessageBus 拦截器（挂接公开端点 `MessagingSwitchboard::risk_engine_queue_execute()`，Backtest 与 Paper 同口径执行，同时统一覆盖原生自定义 Nautilus 策略与历史 `NautilusSharedStrategy`）：
    - 计入 `Portfolio` 净持仓及 `Cache` 同向在途/挂单剩余量（`orders_open` / `orders_inflight` / `orders_active_local`，排除已拒单），拦截超额、超频、禁向开仓并通过重入安全路径（Live 经 `try_get_exec_event_sender()`、Backtest 经 `exec_engine_process()`）回派结构化 `OrderDenied`（`platform_risk:*`）写入 `orders.jsonl` 与观测快照；
    - 触及 `max_daily_loss_usdt` 自动触发 **Kill Switch（软熔断）**：禁止一切新开仓，仅无条件放行 `reduce_only` 平仓与撤单，且锁定 `ResumeStrategy` 直至开启新 generation。
  - 在 `LiveNodeStrategyRegistrar::register_strategy<T>` 捕获具体类型 `T` 的 `cancel_all_orders` 与 `close_all_positions(..., reduce_only = Some(true))` 动作闭包，结合 `RuntimeControlHandle` 与 `Clock` 100ms 周期定时器，在 `MountainSeaRuntimeObserver` 与 `NautilusSharedStrategy` 统一支持运行期命令：
    - `PauseStrategy`（暂停策略新开仓意图，保留行情连接与观测，放行 `reduce_only` 平仓）
    - `ResumeStrategy`（恢复策略意图；若已触发日亏硬熔断则拒绝恢复并提示开启新 generation）
    - `CancelOpenOrders`（撤销全部未完结挂单）
    - `FlattenPositions`（对所有非零持仓提交 `reduce_only` 市价平仓单，独立于 `StopRun`）
- `crates/control` / `crates/trading` / `crates/worker` / `crates/cli`
  - `wire.rs` / `service.rs` / `telemetry.rs` / `http.rs`：扩展 `WorkerCommandV1`（全量带 `generation` fencing + `idempotency_key` + 只追加审计），扩展 `ControlTelemetrySummary`（`strategy_paused` / `risk_kill_switch_tripped` / `risk_denials`），暴露 HTTP 路由：
    - `POST /v1/runs/{id}/pause`
    - `POST /v1/runs/{id}/resume`
    - `POST /v1/runs/{id}/cancel-orders`
    - `POST /v1/runs/{id}/flatten`
  - `trading-worker control-run`：通过 `PaperControlHooks::on_runtime_control_tick` 轮询并派发上述运行期控制命令，执行后回写 ACK、风险状态观测与只追加审计事件；
  - `cli control`：新增 `pause`、`resume`、`cancel-orders`、`flatten` 子命令并在 `status`/`telemetry` 展示风控状态行。

**验收标准**：
- [x] `PlatformRiskGuard` 单测与原生 Backtest 集成测试：覆盖单笔名义额、净敞口（含同向在途订单）、滚动 60s 下单频控、允许方向、`reduce_only` 无条件豁免及日亏熔断与恢复锁定；
- [x] `mountainsea-control` HTTP/Service 与 `mountainsea-cli` 测试：覆盖 4 个新命令的幂等重放、`409 stale_generation` 拒绝、outbox 展示与只追加审计记录；
- [x] 离线 Sandbox 集成测试（`paper_sandbox_runtime_control_pause_cancel_flatten_resume_and_stop`）：完整验证 `Running -> 开仓 -> Pause（拦截新信号）-> CancelOpenOrders -> FlattenPositions（reduce_only 净仓归零）-> Resume（恢复开仓）-> Stop（phase=Stopped）`；
- [x] 本地代理 Paper 实测（`127.0.0.1:7897` + `mountainsea-control-api` + `mountainsea-cli` + `mountainsea-trading-worker`，双标的 `native.bar-ema@1.0.0` + `[risk.limits]`）：完整验证实时行情、`POST /pause` 与幂等重放、`strategy_paused=true` 观测、`POST /cancel-orders`、`cli control flatten`、`POST /resume`、`strategy_paused=false` 观测、`409 stale_generation`、`POST /stop` 优雅停机（`exit_code=0`、`finalization_completed=true`）及 4 条 `runtime_control_executed` 审计记录。

---

### M4.4：Parquet Catalog 与 `BacktestNode` 流式大数据回测

**目标**：支持大规模历史 Tick/Bar 数据的分块流式回测与数据资产管理，同时严格隔离 DataFusion/Parquet 编译依赖边界。

**前置架构约束（已核验上游 `../nautilus_trader` v0.70.0）**：
- `nautilus-backtest` 的 `streaming` 特性依赖 `nautilus-persistence`（默认特性为空，**零 Python / 零 `pyo3`**），提供 `ParquetDataCatalog` + `BacktestNode` + `BacktestRunConfig` + `chunk_size`；
- 为避免拖慢核心包和污染交易 Worker，采用**独立 opt-in Cargo 特性 `parquet-catalog`**（仅在 `mountainsea-nautilus` / `mountainsea-backtest` / `mountainsea-worker` / `mountainsea-cli` 按需开启，`mountainsea-core`/`control`/`strategy` 与 `mountainsea-trading-worker` 零引入）。

**涉及包与改动点**：
- Workspace `Cargo.toml` 及下游 `Cargo.toml`：新增 `nautilus-persistence`（`default-features = false`）与 `parquet-catalog` 特性转发；
- `crates/core`
  - 扩展 `BacktestDataSpec`：支持 `format = "parquet_catalog"`、`catalog_path`、`data_type`（`quote_tick` / `bar`）、`chunk_size` 与时间窗（`start_ts_ns` / `end_ts_ns`）；
  - 定义 `DatasetManifestV1`（数据集 ID、标的、时间范围、行数、文件列表与 BLAKE3 内容校验和）。
- `crates/nautilus`
  - 在 `#[cfg(feature = "parquet-catalog")]` 下封装 `BacktestNode` + `ParquetDataCatalog` 流式执行器，复用同一 `NautilusSharedStrategy` 与 `BacktestExecutionOutput` 结构；
  - 提供离线导入工具函数：将 `quote_csv` / `bar_csv` 写入本地 `ParquetDataCatalog` 并输出 `manifest.json`。
- `crates/cli` / `crates/worker`
  - `mountainsea-cli` 新增 `catalog import` / `catalog inspect` 离线子命令；
  - `mountainsea-backtest-worker` 根据 `BacktestDataSpec.format` 自动路由 `BacktestEngine`（CSV）或 `BacktestNode`（Parquet 分块回放）。

**验收标准**：
- [ ] 依赖隔离检查：`cargo tree --workspace --all-features` 零 `pyo3`/`python`，`mountainsea-worker --features paper-live-node` 零 `nautilus-persistence`/`datafusion`；
- [ ] **CSV vs Parquet 等价性测试**：同份历史数据集经 `quote_csv`（`BacktestEngine`）与 `parquet_catalog`（`BacktestNode`，`chunk_size = 50`）跑出**完全一致的成交记录与统计指标**；
- [ ] `cli catalog import -> control submit-backtest -> backtest-worker run-control-job` 端到端离线闭环通过。

---

### M4.5：回测报告增强（完整绩效指标、仿真参数与独立 HTML 报告）

**目标**：让回测产出可直接用于策略评估、参数对比与离线归档。

**涉及包与改动点**：
- `crates/core` & `crates/nautilus`
  - 在 `BacktestVenueSpec` 新增可选仿真参数：`slippage_bps`（滑点）、`latency_ms`（撮合延迟）、`default_leverage`（初始杠杆），纳入 `spec_hash`；
  - 从 Nautilus `BacktestEngine`/`Portfolio`/`Analyzer` 提取资金曲线点列（`equity_curve`）与按日收益序列。
- `crates/backtest`
  - 扩展 `BacktestReportV1`（向后兼容旧字段，通过 `#[serde(default)]` 追加 `metrics_version = 1` 的结构化 `PerformanceMetricsV1`）：
    - 净收益、总收益率、年化收益率；
    - 最大回撤（金额与百分比）及最长回撤持续期；
    - Sharpe Ratio、Sortino Ratio；
    - 总交易回合数、胜率、盈亏比（Profit Factor）、平均单笔盈亏、总手续费；
    - `equity_curve`（时间-净值-回撤点列）与按日统计切片；
  - 纯 Rust 实现零外部 CDN 依赖的 **自包含 HTML 报告渲染器**（内嵌 SVG 资金曲线/回撤折线图、核心指标卡片、参数与 Spec/Digest 溯源、逐笔成交表及模拟免责声明）；
  - 升级 `diff_backtest_reports`：支持直接对比收益率、最大回撤、Sharpe、胜率与手续费差异。
- `crates/worker` & `crates/cli`
  - `mountainsea-backtest-worker run-backtest` 新增可选 `--html <report.html>`；`run-control-job` 自动在 `artifacts/<run_id>/gen-<n>/` 额外生成 `report.html`；
  - `mountainsea-cli` 新增 `report-html <report.json> --out <report.html>` 命令。

**验收标准**：
- [ ] 绩效指标确定性单测（手工构造确定性成交与权益曲线，精确验证总收益、最大回撤、胜率、盈亏比、Sharpe）；
- [ ] HTML 报告单测：验证合法 UTF-8 HTML、包含 SVG 曲线与关键指标、无任何外部网络资源 URL（`http://`/`https://` 脚本或样式外链）；
- [ ] 更新 [verify-mvp-linux.sh](file:///d:/opensource/mountainsea/mountainsea/deploy/scripts/verify-mvp-linux.sh) 与 [docs/README.md](file:///d:/opensource/mountainsea/mountainsea/docs/README.md)，全套离线验证与 `clippy -D warnings` 全部通过。

---

## 3. 实施节奏与追踪清单

| 子阶段 | 核心交付 | 依赖前置 | 状态 |
|---|---|---|---|
| **M4.1** | 多标的 + Bar K 线数据管线（Backtest/Paper 双端） | MVP v1 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.2** | 原生 Nautilus 自定义策略模块（`strategies/`）+ 平台观测宿主底座 + 模板策略 | M4.1 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.3** | 平台级硬风控护栏 + `Pause`/`Resume`/`Cancel`/`Flatten` 运行期命令 | M4.2 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.4** | `parquet-catalog` 特性 + `BacktestNode` 分块回测 + `cli catalog` | M4.1 | ⏳ 待启动 |
| **M4.5** | 完整绩效指标 + 滑点/延迟参数 + 独立 SVG HTML 报告 + 增强 `diff-reports` | M4.2、M4.4 | ⏳ 待启动 |

---

## 4. 已确认决策

1. **自定义策略实现模式**：所有后续自定义策略统一采用原生 `nautilus_trader` Rust `Strategy` 实现，集中维护于 `crates/strategy/src/strategies/`（通过 `nautilus` 特性隔离默认零 Nautilus 校验边界），不再另造平行 `StrategyIntent` DSL；平台公共观测与风控由独立宿主/观测层统一承接；
2. **推进顺序**：按 `M4.1 -> M4.2 -> M4.3 -> M4.4 -> M4.5` 依次推进，每个子阶段独立完成代码、离线单测/集成测试、本地代理实网验证及本地 `dev` commit。
