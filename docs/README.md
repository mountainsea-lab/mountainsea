# MountainSea 架构与设计文档

## 功能设计与实施计划

- [数据客户端与执行客户端：配置驱动构建设计方案](data-execution-clients/config-driven-client-builders.md)（已确认方案，M1 Paper 垂直切片主体已落地）
- [数据客户端与执行客户端配置驱动构建开发任务计划](data-execution-clients/config-driven-client-builders-implementation-plan.md)（M1 收口完成，待 V5 人工 Ctrl-C / 服务器复验；TASK8 未开始）
- [Nautilus Rust API Spike 记录](data-execution-clients/nautilus-api-spike.md)（TASK1 完成）
- [Paper 验收记录与边界说明](data-execution-clients/paper-acceptance.md)
- [Paper 服务器逐项验证手册](data-execution-clients/server-validation-runbook.md)
- [MVP v1 Linux 部署与运维手册](mvp-v1-linux-deployment-runbook.md)（`deploy/systemd/` 模板、`ops/*.env.example`、`deploy/scripts/verify-mvp-linux.sh` 与 `VM-0-14-ubuntu` 签收表）
- [M4 开发任务规划：策略、数据与风控产品化](m4-strategy-data-risk-plan.md)（M4.1 多标的与 Bar 管线 ✅、M4.2 原生 Nautilus 自定义策略模块与观测宿主 ✅、M4.3 硬风控与运行期控制命令、M4.4 Parquet Catalog 流式回测、M4.5 增强指标与独立 HTML 报告）
- [Paper Readiness 生命周期接线设计](superpowers/specs/2026-12-14-paper-readiness-wiring-design.md)（TASK7 V6 纯 MountainSea 零改上游设计）
- [TASK1–TASK3 伪代码实现草案](data-execution-clients/config-driven-client-builders-tasks-1-3-pseudocode.md)（历史审查草案）

## 初始架构基线
- [MountainSea 纯 Rust 交易应用平台：架构基线](trading-platform-architecture.md)

本文档源自已审查的架构提案。当前项目已完成：
- **阶段 0 / M1（Binance USDⓈ-M Paper 垂直切片）**：版本化配置与 `mountainsea-control` wire DTO 映射、静态客户端构建、`mountainsea-trading` 编排边界、worker secret preflight、零改上游的 V6 readiness 生命周期接线、V7 bounded shutdown coordinator、本地 ConPTY 阶段 A–I 真实 `Ctrl-C` 停机验收与离线 Sandbox 故障注入回归（仅待将提交同步至目标 Linux 服务器 `VM-0-14-ubuntu` 复验）。
- **M2（离线确定性 Backtest + 共享策略闭环）**：`mountainsea-core` 版本化 `BacktestRunSpec` 与 `RunSpec.strategy_parameters`、`mountainsea-strategy` 零 Nautilus `SignalStrategy` 共享决策契约与 `trend.ema-cross@1.0.0`、`mountainsea-nautilus` 统一 `NautilusSharedStrategy`（Backtest 与 Paper/Sandbox 双端配置化共用）+ `BacktestEngine` 封装与 Backtest/Paper Strategy Parity 集成测试、`mountainsea-backtest` 编排、逐笔成交明细（`BacktestFillRecord` / CSV）、版本化 `BacktestReportV1`（BLAKE3 canonical digest）与 `diff_backtest_reports` 对比、`mountainsea-cli`（`validate-backtest` / `report-summary` / `diff-reports`），以及独立的 `mountainsea-backtest-worker` 二进制与可复现示例配置（`examples/binance-usdm-btc-backtest.toml`、`examples/binance-usdm-btc-paper-ema-cross.toml`）。
- **M3（本地控制面持久化、HTTP API、运行期观测投影、Worker 命令消费闭环与只追加审计日志）**：零 Nautilus 依赖的 `mountainsea-control` 提供 `RunStore` 端口与原子落盘 `JsonFileRunStore`、`AuditLog` 端口与只追加 `JsonlAuditLog`、`TelemetryStore` 端口与只追加 `JsonlTelemetryStore`（`orders.jsonl` / `fills.jsonl` 与账户净值/持仓/PnL 快照）、`LocalRunControl`（幂等 Paper/Backtest 提交、单调 generation fencing、`spec_hash` 绑定 command outbox、带过期校验的 `claim_paper_start` / `claim_backtest_job`、fenced `poll_stop_command`、worker 状态/运行期订单成交账户观测/回测与 Paper 结果投影、无秘密审计）以及纯 Rust `std::net` HTTP/1.1 控制面服务 `mountainsea-control-api`（`/healthz`、`/v1/runs`、`/v1/runs/backtest`、`/v1/runs/{id}`、`/v1/runs/{id}/telemetry`、`/v1/runs/{id}/orders`、`/v1/runs/{id}/fills`、`/v1/runs/{id}/stop`、`/v1/outbox`、`/v1/audit`，支持可选 `MOUNTAINSEA_CONTROL_API_TOKEN` Bearer 鉴权）；`mountainsea-cli control` 提供含 `telemetry` / `orders` / `fills` 在内的完整本地运维命令；`mountainsea-backtest-worker run-control-job` 与 `mountainsea-trading-worker control-run` 支持直接消费控制面 outbox 命令、自动写回生命周期状态/运行期观测/制品/终态结果，并响应 HTTP/CLI `stop` 与 `Ctrl-C` 停机。
- **MVP v1 Linux 部署套件**：`deploy/systemd/`（`mountainsea-control-api.service`、`mountainsea-trading-worker@.service` 与 `PrivateNetwork=true` 无网 `mountainsea-backtest-worker@.service`）、`ops/*.env.example`（零真实密钥模板）、`deploy/scripts/verify-mvp-linux.sh`（离线验证脚本）及 [MVP v1 Linux 部署与运维手册](mvp-v1-linux-deployment-runbook.md)。
- **M4.1（多标的与 Bar K 线数据管线）**：`mountainsea-core` / `mountainsea-control` 新增 `BarInterval`（分钟至月线，拒绝 Binance 合约不支持的秒线）、`DataSubscription::Bars(BarInterval)`、`<BASE>USDT-PERP.BINANCE` 多标的校验与 `bar_csv` 回测格式；`mountainsea-strategy` 扩展 `SignalStrategy::on_bar`、`BarSnapshot` 与按标的隔离状态的多标的/K 线 `EmaCrossStrategy`；`mountainsea-nautilus`、`mountainsea-backtest`、`mountainsea-worker`、`mountainsea-cli` 全面打通多标的与 K 线订阅/回放/观测、Bar 级 Backtest/Paper Parity 集成测试与 `examples/binance-usdm-btc-backtest-bars.toml` / `examples/binance-usdm-multi-paper.toml`。
- **M4.2（原生 Nautilus 自定义策略模块与平台观测宿主底座）**：`mountainsea-strategy` 保持默认特性零 Nautilus 隔离并新增 opt-in `nautilus` 特性，建立 `crates/strategy/src/strategies/` 自定义原生策略目录、`NativeStrategyLaunchContext` / `NativeStrategyRegistrar` 具体类型注册契约及模板策略 `native.bar-ema@1.0.0`（原生 `StrategyCore` + `OrderApi` `reduce_only` + `PortfolioApi` + `close_all_positions`，零平台样板）；`mountainsea-nautilus` 新增无下单旁路观测策略 `MountainSeaRuntimeObserver`（自动订阅目标策略 `MessageBus` 订单/持仓事件与行情，统一驱动 Readiness / Telemetry / Backtest 指标）并在 `LiveNode` 与 `BacktestEngine` 两侧自动接线，补充原生策略 Backtest/Paper Parity 集成测试及 `examples/binance-usdm-btc-backtest-native-bar.toml` / `examples/binance-usdm-multi-paper-native.toml`。
- **后续阶段**：M4.3–M4.5（平台硬风控与运行期控制命令、Parquet Catalog 流式回测、增强指标与独立 HTML 报告，见 [m4-strategy-data-risk-plan.md](m4-strategy-data-risk-plan.md)）、目标 Linux 宿主（`VM-0-14-ubuntu`）签收、M5 持久化/远程 CLI/心跳租约以及 Live 执行（TASK8）。
