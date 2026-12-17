# M4 开发任务规划：策略、数据与风控产品化

> 状态：M4.1 已完成并验证通过；待进入 M4.2（M4.2 首个业务策略待用户提供具体规则后再锁定，或先推进 M4.3 平台风控/运行期命令）。  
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
  M41["M4.1 多标的与 Bar K 线管线"] --> M42["M4.2 意图扩展与首个业务策略"]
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

### M4.2：策略执行意图扩展与首个真实业务策略

**目标**：让 `mountainsea-strategy` 支持真实趋势/波段策略所需的订单类型、仓位上下文与指标预热，落地首个可实网 Paper 跟踪的业务策略。

**涉及包与改动点**：
- `crates/strategy`
  - 扩展 `StrategyIntent`：
    - `SubmitMarketOrder { instrument_id, side, quantity, reduce_only }`
    - `SubmitLimitOrder { instrument_id, side, quantity, price, post_only, reduce_only }`
    - `CancelAllOrders { instrument_id }`
    - `ClosePosition { instrument_id }`
  - 新增只读值对象 `StrategyContext`（当前标的净持仓方向/数量、未完结挂单数、账户可用余额；纯 Rust 无 Nautilus 类型），并在 `on_quote`/`on_bar` 或上下文更新钩子中提供；
  - 沉淀确定性指标原语（EMA 簇、ATR、Donchian 通道/波段高低点、显式预热计数器 `is_warmed_up()`）；
  - 实现并静态注册**首个真实业务策略**（架构基线候选：`trend.gmma-sr@1.0.0` 多组均线 + 支撑阻力突破与 ATR 止损/追踪止盈，**具体策略以用户确认为准**），支持严格参数校验、预热期禁开仓、`reduce_only` 止损平仓与干净 `reset()`。
- `crates/nautilus`
  - `shared_strategy.rs`：`execute_intent` 完整映射 `MarketOrder(reduce_only)`、`LimitOrder(post_only/reduce_only)`、`cancel_all_orders`、`close_all_positions`，并通过 Nautilus `Cache`/`Portfolio` 只读生成 `StrategyContext`。
- `examples/`：新增该业务策略的 Backtest 与 Paper 双套示例 TOML。

**验收标准**：
- [ ] 策略纯 Rust 单测：参数边界校验、预热期零发单、开仓/止损/反向平仓（`reduce_only=true`）与 `reset()` 确定性；
- [ ] `backtest_paper_parity` 验证新业务策略在 Backtest 与 Sandbox Paper 下订单类型、方向、数量与成交完全对齐；
- [ ] 本地代理实网跑通新策略 Paper 运行，观测 `orders.jsonl` / `fills.jsonl` 与持仓盈亏更新正常。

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
  - 新增 `PlatformRiskGuard`（纯确定性状态机，在 `NautilusSharedStrategy` 意图出口统一拦截，Backtest 与 Paper 同口径执行）：
    - 拒绝超额/超频/禁向开仓并记录结构化风控拒绝原因（写入 `orders.jsonl` / 审计）；
    - 触及 `max_daily_loss_usdt` 自动触发 **Kill Switch（软熔断）**：禁止一切新开仓，仅放行 `reduce_only` 平仓与撤单。
  - 在 `PaperNodeCoordinator` / `NautilusSharedStrategy` 中接入线程安全控制通道，支持运行期命令：
    - `PauseStrategy`（暂停策略新意图，保留行情连接与观测）
    - `ResumeStrategy`（恢复策略意图；若已触发日亏硬熔断，须显式复位或开新 generation）
    - `CancelOpenOrders`（撤销全部未完结挂单）
    - `FlattenPositions`（对所有非零持仓提交 `reduce_only` 市价平仓单，独立于 `StopRun`）
- `crates/control` / `crates/worker` / `crates/cli`
  - `wire.rs` / `service.rs` / `http.rs`：扩展 `WorkerCommandV1`（全量带 `generation` fencing + `idempotency_key` + 只追加审计），暴露 HTTP 路由：
    - `POST /v1/runs/{id}/pause`
    - `POST /v1/runs/{id}/resume`
    - `POST /v1/runs/{id}/cancel-orders`
    - `POST /v1/runs/{id}/flatten`
  - `trading-worker control-run`：轮询并执行上述运行期控制命令，回写 ACK 与审计事件；
  - `cli control`：新增 `pause`、`resume`、`cancel-orders`、`flatten` 子命令。

**验收标准**：
- [ ] `PlatformRiskGuard` 单测：覆盖单笔名义额、净敞口、下单频控、允许方向、`reduce_only` 豁免及日亏熔断；
- [ ] `mountainsea-control` HTTP/Service 测试：覆盖 4 个新命令的幂等重放、`409 stale_generation` 拒绝与审计记录；
- [ ] 离线 Sandbox 集成测试：完整验证 `Running -> Pause（忽略新信号）-> CancelOpenOrders -> FlattenPositions（净仓归零）-> Resume -> Stop（exit_code=0）`；
- [ ] 本地代理 Paper 实测通过上述 HTTP/CLI 运行期命令。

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
| **M4.2** | 意图扩展（Limit/`reduce_only`/撤单/平仓）+ 首个真实业务策略（策略规格待用户提供） | M4.1 | ⏳ 待启动 |
| **M4.3** | 平台级硬风控护栏 + `Pause`/`Resume`/`Cancel`/`Flatten` 运行期命令 | M4.2 | ⏳ 待启动 |
| **M4.4** | `parquet-catalog` 特性 + `BacktestNode` 分块回测 + `cli catalog` | M4.1 | ⏳ 待启动 |
| **M4.5** | 完整绩效指标 + 滑点/延迟参数 + 独立 SVG HTML 报告 + 增强 `diff-reports` | M4.2、M4.4 | ⏳ 待启动 |

---

## 4. 已确认决策

1. **M4.2 首个业务策略**：先待定，待 M4.1 完成后由用户提供具体业务策略规格再锁定实现；
2. **推进顺序**：按 `M4.1 -> M4.2 -> M4.3 -> M4.4 -> M4.5` 依次推进，每个子阶段独立完成代码、离线单测/集成测试、本地代理实网验证及本地 `dev` commit。
