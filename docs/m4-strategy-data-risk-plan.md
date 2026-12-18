# M4 开发任务规划：策略、数据与风控产品化

> 状态：M4 全阶段（M4.1 → M4.5）已完成并验证通过（M4.5 落地滑点/延迟/杠杆仿真参数、纯 Rust 完整绩效指标 `PerformanceMetricsV1`、零外链内联 `<svg>` 独立 HTML 报告、增强版 `diff_backtest_reports` 以及 `cli report-html` / `backtest-worker --html`）。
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

### M4.4：Parquet Catalog 与 `BacktestNode` 流式大数据回测（原生对接 `catalog_capture`）

**目标**：支持大规模历史 Tick/Bar/深度数据的分块流式回测与数据资产管理，原生只读消费外部采集项目 `catalog_capture` 产出的 Nautilus Rust `ParquetDataCatalog`（`rust_canonical_only`），同时严格隔离 DataFusion/Parquet 编译依赖边界。

**前置架构约束（已核验上游 `../nautilus_trader` v0.70.0 与 `../catalog_capture`）**：
- `nautilus-backtest` 的 `streaming` 特性依赖 `nautilus-persistence`（默认特性为空，**零 Python / 零 `pyo3`**），提供 `ParquetDataCatalog` + `BacktestNode` + `BacktestRunConfig` + `BacktestDataConfig` + `chunk_size`；
- `catalog_capture` 与本仓库完全对齐 `nautilus-persistence 0.70.0` / `arrow 60.2.0` / `parquet 60.2.0` / `datafusion 56.0.0` 及官方 `rust_canonical_only` 目录布局（`{root}/data/{type}/{instrument_id}/{start}_{end}.parquet`）；两项目**不建立 Rust 代码依赖**，仅通过只读 Catalog 目录契约松耦合对接；
- 为避免拖慢核心包和污染交易 Worker，采用**独立 opt-in Cargo 特性 `parquet-catalog`**（仅在 `mountainsea-nautilus` / `mountainsea-backtest` / `mountainsea-worker` / `mountainsea-cli` 按需开启，`mountainsea-core`/`control`/`strategy` 与 `mountainsea-trading-worker` 零引入）。

**涉及包与改动点**：
- Workspace `Cargo.toml` 及下游 `Cargo.toml`：新增 `nautilus-persistence`（`default-features = false`）与 `parquet-catalog` 特性转发（在 `mountainsea-nautilus` 启用 `nautilus-backtest/streaming`、`nautilus-persistence`、`parquet`，零 `pyo3`/`python`）；
- `crates/core`（零 Nautilus）
  - 扩展 `BacktestDataFormat`：新增 `ParquetCatalog`（`format = "parquet_catalog"`）；
  - 扩展 `BacktestDataSourceSpec`：支持 `data_types` 多数据族联合回放（`quote_tick` / `trade_tick` / `bar` / `order_book_delta` / `mark_price` / `index_price` / `funding_rate`）、`chunk_size`（可选分块大小，默认流式分块或全量）、`book_type`（`l1_mbp` / `l2_mbp`），路径同时兼容本地相对/绝对路径与 `file://...` URI，且纳入规范化 `spec_hash`；
  - 定义 `DatasetManifestV1`（`schema_version`、Catalog 路径、标的/数据族/文件列表、时间范围、总字节数、BLAKE3 内容校验和、未封片 `*.parquet.part` 活跃文件提示，以及 `catalog_capture` `native_frames_v1` 连续采集窗口与缺口检测摘要）。
- `crates/nautilus`（`#[cfg(feature = "parquet-catalog")]`）
  - 新增 `catalog.rs`：
    - 封装 `BacktestNode` + `ParquetDataCatalog` 流式执行器，直接加载 Catalog 内真实采集的 `InstrumentAny`（合约精度/保证金元数据零漂移），并在 `node.build()` 后向引擎挂载统一的原生自定义策略 / `NautilusSharedStrategy`、`MountainSeaRuntimeObserver` 与 `PlatformRiskGuard`，产出与 CSV 路径一致的 `BacktestExecutionOutput`；
    - 离线导入工具 `import_csv_to_parquet_catalog`：将 `quote_csv` / `bar_csv` 及标准 `CryptoPerpetual` 合约写入 `ParquetDataCatalog`（`rust_canonical_only` 布局）并输出 `DatasetManifestV1`；
    - 只读盘点工具 `inspect_parquet_catalog`：扫描 `{root}/data/` 下已封片 `*.parquet`、计算 BLAKE3 校验和、安全忽略但汇报未封片 `*.parquet.part` 活跃切片，并解析 `catalog_capture` Arrow Schema Metadata（`capture_contract = "native_frames_v1"`、`capture_window_id`、`capture_segment_index`、`capture_initialization_rows`）汇报连续窗口与段序缺口。
- `crates/backtest` / `crates/control` / `crates/worker` / `crates/cli`
  - `mountainsea-backtest` 与 `mountainsea-backtest-worker`：根据 `BacktestDataFormat` 自动路由 `BacktestEngine`（`quote_csv` / `bar_csv`）或 `BacktestNode`（`parquet_catalog`，若未启用 `parquet-catalog` 特性则返回明确提示）；
  - `mountainsea-cli`：新增 `catalog import` / `catalog inspect` 离线子命令，支持 JSON/文本输出及可选 `--manifest <path>` 导出；
  - 新增示例配置 `examples/binance-usdm-btc-backtest-parquet.toml`（含对接 `catalog_capture` 产出目录的注释说明）。

**验收标准**：
- [x] 依赖隔离检查：`cargo tree -p mountainsea-core -p mountainsea-control -p mountainsea-strategy` 零 Nautilus；`cargo tree --workspace --all-features` 零 `pyo3`/`python`；`mountainsea-worker --no-default-features --features paper-live-node` 零 `nautilus-persistence`/`datafusion`/`parquet`；`mountainsea-worker --no-default-features --features backtest-engine` 零 `nautilus-persistence`/`datafusion`；`mountainsea-worker --no-default-features --features parquet-catalog` 零 `nautilus-live`/`nautilus-binance`/`mountainsea-trading`/`python`；
- [x] **CSV vs Parquet 等价性测试**：`catalog::tests` 与 `backtest_worker` 集成测试覆盖 Quote（`trend.ema-cross@1.0.0`，`chunk_size = 50`）与原生 Bar（`native.bar-ema@1.0.0`，`chunk_size = 20`），验证 `BacktestEngine`（CSV）与 `BacktestNode`（Parquet 分块）产出**完全一致的成交记录、`canonical_result_digest` 与统计指标**，且 `PlatformRiskGuard`（单笔名义额与 `LongOnly`）同口径生效；
- [x] **`catalog_capture` 布局与并发采集兼容测试**：构造带 `rust_canonical_only` 路径、`file://` URI、双标的（`BTCUSDT-PERP` + `ETHUSDT-PERP`）与多数据族（`quotes` + `bars` + `crypto_perpetual`）、活跃未封片 `*.parquet.part`、忽略 `metadata/` 及 `native_frames_v1` Arrow metadata（含连续窗口与段序缺口 `missing=[1]`）的仿真 Catalog，验证 `inspect_parquet_catalog` 与多标的流式 `BacktestNode` 全部通过；
- [x] `cli catalog import -> cli catalog inspect -> control submit-backtest -> backtest-worker run-control-job` 端到端离线闭环及全特性矩阵严格 `clippy -D warnings` 全部零告警通过。

---

### M4.5：回测报告增强（完整绩效指标、仿真参数与独立 HTML 报告）

**目标**：让回测产出可直接用于策略评估、参数对比与离线归档。

**涉及包与改动点**：
- `crates/core` & `crates/nautilus`
  - 在 `BacktestVenueSpec` 新增可选仿真参数：`slippage_bps`（滑点，`0..=10000` bps）、`latency_ms`（撮合延迟，`0..=60000` ms）、`default_leverage`（初始杠杆，`(0, 125]`），缺省省略以保持 100% 向后兼容 `spec_hash`，显式配置时纳入规范化 `spec_hash`；
  - `BacktestEngine` 接入确定性按 tick 对齐的 `BpsSlippageFillModel`、`StaticLatencyModel` 与 `default_leverage`；`BacktestNode`（`parquet-catalog`）接入 `OneTickSlippageFillModel`、`StaticLatencyModel` 与 `default_leverage`；
  - 从 `MountainSeaRuntimeObserver` / `NautilusSharedStrategy`、`Portfolio::total_pnls` 与 `PortfolioAnalyzer::trade_pnl_records` 提取 mark-to-market 资金曲线点列（`equity_points`）与平仓回合盈亏（`closed_trade_pnls`）。
- `crates/backtest`（零 Nautilus）
  - 新增 `metrics.rs`：扩展 `BacktestReportV1`（向后兼容旧字段，通过 `#[serde(default)]` 追加 `slippage_bps` / `latency_ms` / `default_leverage` / `risk_denials` 与 `metrics_version = 1` 的结构化 `PerformanceMetricsV1`）：
    - 净收益、总收益率、年化收益率；
    - 最大回撤（金额与百分比）及最长回撤持续期；
    - Sharpe Ratio、Sortino Ratio；
    - 总交易回合数、胜率、盈亏比（Profit Factor）、平均单笔盈亏、总毛盈利/毛亏损、总手续费；
    - `equity_curve`（保峰谷降采样 `<= 1000` 点的时间-净值-回撤点列）与纯 Rust UTC `daily_stats` 按日统计切片；
  - 新增 `html_report.rs`：纯 Rust 零外部 CDN 依赖的 **自包含 UTF-8 HTML5 报告渲染器**（内嵌 CSS、内联 `<svg>` 资金曲线与水下回撤折线图、核心 KPI 卡片、逐日切片表、Spec/Digest/仿真参数溯源、策略参数、逐笔成交表、XSS 转义与模拟免责声明）；
  - 升级 `diff_backtest_reports`：新增 `performance_deltas` 结构化差值与 Markdown 表格对比（收益率、最大回撤、Sharpe/Sortino、胜率、盈亏比与手续费等）。
- `crates/worker` & `crates/cli`
  - `mountainsea-backtest-worker run-backtest` 新增可选 `--html <report.html>`；`run-control-job` 自动在 `artifacts/<run_id>/gen-<n>/` 额外生成 `report.html`；
  - `mountainsea-cli` 新增离线命令 `report-html <report.json> --out <report.html>`（零引擎特性依赖）。

**验收标准**：
- [x] 绩效指标确定性单测：`metrics::tests` 精确验证手工构造权益曲线与成交回合的总收益、年化收益、最大回撤金额/比例/持续期、胜率、盈亏比、Sharpe/Sortino 及 UTC 日期闰年转换；`mountainsea-nautilus` 单测 `simulation_slippage_latency_leverage_and_equity_extraction_work_deterministically` 验证滑点/延迟/杠杆生效与权益点提取；
- [x] HTML 报告与对比单测：`mountainsea-backtest`、`mountainsea-cli` 与 `mountainsea-worker` 集成测试覆盖 `report-html`、`run-backtest --html` 及 `run-control-job` 自动产出 `report.html`，验证合法 UTF-8 HTML5、内联 `<svg>` 曲线、XSS 转义、关键指标与零外部 URL（无 `http://`/`https://`）及增强版 `performance_deltas` 对比；
- [x] 已更新 [verify-mvp-linux.sh](file:///d:/opensource/mountainsea/mountainsea/deploy/scripts/verify-mvp-linux.sh)、[docs/README.md](file:///d:/opensource/mountainsea/mountainsea/docs/README.md) 与 [README.md](file:///d:/opensource/mountainsea/mountainsea/README.md)，全工作区离线测试、CSV vs Parquet 等价性测试、6 项依赖隔离门及 9 组严格 `clippy -D warnings` 全部零告警通过。

---

## 3. 实施节奏与追踪清单

| 子阶段 | 核心交付 | 依赖前置 | 状态 |
|---|---|---|---|
| **M4.1** | 多标的 + Bar K 线数据管线（Backtest/Paper 双端） | MVP v1 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.2** | 原生 Nautilus 自定义策略模块（`strategies/`）+ 平台观测宿主底座 + 模板策略 | M4.1 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.3** | 平台级硬风控护栏 + `Pause`/`Resume`/`Cancel`/`Flatten` 运行期命令 | M4.2 | ✅ 已完成（本地离线 + 代理实网验证通过） |
| **M4.4** | `parquet-catalog` 特性 + `BacktestNode` 分块回测 + `catalog_capture` 原生对接 + `cli catalog` | M4.1 | ✅ 已完成（离线等价性、兼容与隔离全通过） |
| **M4.5** | 完整绩效指标 + 滑点/延迟/杠杆参数 + 独立 SVG HTML 报告 + 增强 `diff-reports` | M4.2、M4.4 | ✅ 已完成（离线指标/SVG HTML/Worker/CLI/Parquet 等价与隔离全通过） |

---

## 4. 已确认决策

1. **自定义策略实现模式**：所有后续自定义策略统一采用原生 `nautilus_trader` Rust `Strategy` 实现，集中维护于 `crates/strategy/src/strategies/`（通过 `nautilus` 特性隔离默认零 Nautilus 校验边界），不再另造平行 `StrategyIntent` DSL；平台公共观测与风控由独立宿主/观测层统一承接；
2. **推进顺序**：按 `M4.1 -> M4.2 -> M4.3 -> M4.4 -> M4.5` 依次推进，每个子阶段独立完成代码、离线单测/集成测试、本地代理实网验证及本地 `dev` commit。
