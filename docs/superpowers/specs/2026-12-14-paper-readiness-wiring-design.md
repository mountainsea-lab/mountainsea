# Paper Readiness Lifecycle Wiring Design

## Goal and scope

接通 TASK7 的生产 Paper readiness 观测路径：将现有 `PaperReadiness` phase model 与 Nautilus LiveNode runtime 的真实、可观测事件关联，并由离线 local fixture 验证回调到状态推进的映射。仅覆盖 readiness，不实现 TASK7 bounded shutdown，也不进行公网 Binance 验收或 TASK8 Live execution。

## Current API evidence

当前 sibling Nautilus checkout 为 workspace 实际依赖，且保持第三方源码**零修改**。`LiveNode` 的 `run_with_mode()` 独占可变借用使外层 runtime 无法同时借用 kernel，`LiveNodeHandle::state() == Running` 只表示 node lifecycle 已进入 Running。但 Nautilus `DataClientFactory` 与 `DataClient` 均为公开 Rust trait，`LiveNode`/`DataEngine` 全程通过 `Box<dyn DataClient>` 调用而从不做 `downcast`。因此本设计在 `mountainsea-nautilus` 内部实现薄装饰器 `ObservedDataClientFactory` + `ObservedDataClient`，包装任意上游 `DataClientFactory`（生产 `BinanceDataClientFactory` 或离线 `FixtureFactory`），直接观测每个客户端真实的 `connect().await` 返回值、`is_connected()` 状态以及连接 future 被超时/中止取消时的失败事件，通过 MountainSea 自有的 `DataConnectionObserver`（`tokio::sync::watch`）发布聚合连接结果。

Nautilus `DataActor` 提供真实的 `on_instrument(&InstrumentAny)`、`on_quote(&QuoteTick)`、`on_trade(&TradeTick)` callbacks，且 `DataActor::cache()` 可在 `on_start` 检查启动连接阶段已刷入缓存的合约；这些共同用于确认策略实际拿到配置 instrument 与第一条市场数据。

## Proposed architecture

1. 将 readiness observation/reporting handle 作为 runtime-owned shared state，由 worker/runtime 建立并传入 Paper strategy adapter。策略侧只接收窄接口 `StrategyReadinessReporter`（仅接收 `on_start`/`on_instrument`/`on_quote`/`on_trade` 与回调错误），不暴露可以由任意外部调用者直接推进 `DataConnected` 或 `Ready` 的通用 API。
2. `assemble_paper_node`（以及离线测试 fixture）使用 `ObservedDataClientFactory::wrap(...)` 装饰每个 data client factory，并将共享 `DataConnectionObserver` 传给 `PaperNodeCoordinator`。只有当所有期望 data client 实际完成 `connect().await` 且 `inner.is_connected() == true`、无失败记录时，才发布 `DataConnectionOutcome::Connected`；连接返回错误、`connect()` future 因超时被 drop（RAII `ConnectCancelGuard`）或启动失败时发布 `Failed`。外层 coordinator 通过 `observer.wait()` 获得事件，不并行借用 LiveNode，也无需修改 `nautilus_trader`。Connected 描述启动连接屏障结果，不承诺未来持续断线通知。
3. strategy 的 `on_start` 检查 Cache 中已存在的规范 instrument ID 并订阅只读行情流，`on_instrument` 在收到 RunSpec 请求的 canonical instrument ID 时报告 `InstrumentReady`。未请求的 instrument 不推进状态。
4. strategy `on_quote` 或 `on_trade` 收到请求 instrument 的第一条实际 data callback 时报告 `FirstMarketData`；后续重复事件不重复推进。策略启动使用真实 `on_start` callback 报告 `StrategyStarted`。
5. `Ready` 仅由内部 orchestrator 在 node constructed、DataConnected、InstrumentReady、StrategyStarted、FirstMarketData 均已实际观测且按状态机顺序成立时发布。现有 `PaperReadiness` 对跳阶段、重复阶段和 terminal failure 的拒绝语义保持。
6. readiness report 可供 worker/supervisor 通过只读 `PaperReadinessHandle` 查询或异步等待；本切片只保证本进程 runtime 的状态报告，不承诺远程 API 持久化、跨重启恢复或连接断开后的连续健康监测。

## Ordering and failure behavior

连接事件来源于 `ObservedDataClient` 对真实 `inner.connect().await` 与 `inner.is_connected()` 的观测，不是 `NodeState::Running` 推断。`DataConnectionObserver` 使用 `tokio::sync::watch::Sender::send_replace`，事件先于 waiter 建立时仍可立即读取，不会丢通知。worker readiness orchestrator 缓存事实并按 `PaperReadiness` 合法顺序推进，策略 callbacks 可早于/晚于 connection waiter，异步到达不得导致跳阶段或丢失事实。Connected 是 startup barrier snapshot；不将其描述为持续连接健康保证。

node build/runtime error、data connection error/timeout、未置 `is_connected() == true` 的客户端、instrument/data callback error 应向 readiness 记录相应的 fatal phase failure（当状态机允许时），并保持不 Ready。

## Testing

- 单元测试 orchestration 与 observer：乱序到达时缓存事实并仅按模型顺序推进；缺少任一事实不能 Ready；错误 client/instrument 不推进；失败后拒绝进度；重复 quote/trade 不改变 Ready 语义；`ConnectCancelGuard` 在 future drop 时正确记录失败；迟到订阅者不会丢失状态。
- MountainSea 离线 local Sandbox fixture（`crates/nautilus/tests/paper_sandbox_acceptance.rs`）使用真实 Hosted LiveNode、`ObservedDataClientFactory` 装饰的 test-only local DataClient 和 strategy callbacks，覆盖：正常连接 + instrument + quote 达到 `Ready` + Sandbox fill + 停机、真实连接报错、真实连接超时、返回 `Ok(())` 但 `is_connected() == false` 绝不误报 `DataConnected`、以及真实断开延迟超时。fixture 不注册 Binance adapter、不访问网络、不用手工 observation 直接推进生产 wiring。
- worker tests 验证 readiness/transport 边界，Paper prepare/rejection 和 secret boundary 不回归。
- 运行 runbook V6 指定的 Nautilus lib/tests 与 worker offline tests。

## Risks and explicit limits

- 无需修改第三方 `nautilus_trader` 源码，上线与升级只需同步 `mountainsea` 单仓库。
- `ObservedDataClient` 显式转发 `DataClient` trait 的所有非 defi 默认方法；若未来升级 Nautilus 时 `DataClient` 新增方法且业务需要调用，需在 `crates/nautilus/src/observed_client.rs` 同步补一行转发。
- 现有示例 smoke strategy 与 acceptance test strategy 的区别必须保留；生产 `NautilusSmokeStrategy` 保持只读、无下单；测试 fixture 行为不得伪装成 Binance production runtime evidence。

## Approval gate

本设计已按用户确认切换为零改动第三方库 `nautilus_trader` 的 `ObservedDataClient` 装饰器方案并完成实现与离线验证。该批准不包含 Live execution（TASK8）。