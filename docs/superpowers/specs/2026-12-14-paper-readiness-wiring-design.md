# Paper Readiness Lifecycle Wiring Design

## Goal and scope

接通 TASK7 的生产 Paper readiness 观测路径：将现有 `PaperReadiness` phase model 与 Nautilus LiveNode runtime 的真实、可观测事件关联，并由离线 local fixture 验证回调到状态推进的映射。仅覆盖 readiness，不实现 TASK7 bounded shutdown，也不进行公网 Binance 验收或 TASK8 Live execution。

## Current API evidence

当前 sibling Nautilus checkout 为 workspace 实际依赖。`NautilusKernel::data_engine()` 返回 DataEngine；`DataEngine::check_connected()` 检查已注册 data clients 的 `is_connected()`，`client_connection_failures()` 返回最近一批连接失败 client IDs。`LiveNode` 内部在 data connection phase 后使用这些 API，但未发现向外部消费者提供的 per-client connected push callback/event。`LiveNodeHandle::state() == Running` 只表示 node lifecycle 已进入 Running，不能单独作为行情连接证据。

Nautilus `DataActor` 提供真实的 `on_instrument(&InstrumentAny)`、`on_quote(&QuoteTick)`、`on_trade(&TradeTick)` callbacks；这些可用于确认策略实际收到配置 instrument 与第一条市场数据。

## Proposed architecture

1. 将 readiness observation/reporting handle 作为 runtime-owned shared state，由 worker/runtime 建立并传入 Paper strategy adapter。该 handle 仅接收内部 typed observations，不暴露可以由任意外部调用者直接推进状态的通用 API。
2. 在 LiveNode 已完成其 startup/client connection sequence、node 进入运行阶段后，由 runtime 通过可用 Nautilus kernel/data engine seam 读取 data client connection 状态。仅当 `check_connected()` 为 true 且失败 client 列表为空时报告 `DataConnected`。若连接状态不满足，记录明确 failure 或保持未就绪；不以 node started/running 替代。
3. strategy 的 `on_instrument` 仅在收到 RunSpec 请求的 canonical instrument ID 时报告 `InstrumentReady`。未请求的 instrument 不推进状态。
4. strategy `on_quote` 或 `on_trade` 收到请求 instrument 的第一条实际 data callback 时报告 `FirstMarketData`；后续重复事件不重复推进。策略启动使用真实 `on_start` callback 报告 `StrategyStarted`。
5. `Ready` 仅由内部 orchestrator 在 node constructed、DataConnected、InstrumentReady、StrategyStarted、FirstMarketData 均已实际观测且按状态机顺序成立时发布。现有 `PaperReadiness` 对跳阶段、重复阶段和 terminal failure 的拒绝语义保持。
6. readiness report 可供 worker/supervisor 查询或接收；本切片只保证本进程 runtime 的状态报告，不承诺远程 API 持久化、跨重启恢复或连接断开后的连续健康监测。

## Ordering and failure behavior

连接状态检查是启动序列中对实际 Nautilus client `is_connected()` 状态的采样，不是 per-client push event，也不保证发布后永远保持连接。策略 callback 可能在 supervisor 完成 connection sample 之前发生，因此内部 orchestrator 必须缓存已观察事实并在每个 observation 到达时尝试按合法顺序推进，不能因异步先后误报失败或直接跳过阶段。只有对应事实具备证据后才可推进。

node build/runtime error、data connection error、instrument/data callback error 应向 readiness 记录相应的 fatal phase failure（当状态机允许时），并保持不 Ready。stop/shutdown 生命周期及超时分类不在本设计范围内。

## Testing

- 单元测试 orchestration：乱序到达时缓存事实并仅按模型顺序推进；缺少任一事实不能 Ready；错误 client/instrument 不推进；失败后拒绝进度；重复 quote/trade 不改变 Ready 语义。
- 离线 local Sandbox fixture 使用真实 Nautilus Hosted LiveNode、test-only local DataClient 和 strategy callbacks。fixture 必须从 data client `connect()` 的真实 connected state 采样，并通过实际 enqueue/dispatch 的 Instrument 与 Quote/Trade callback 触发 readiness；断言完整 phase 顺序和 Ready。fixture 不注册 Binance adapter、不访问网络、不使用手工合成 readiness observation 直接驱动生产 wiring。
- worker tests 验证 readiness state/report 被 runtime 暴露，Paper prepare/rejection 和 secret boundary 不回归。
- 运行 runbook V6 指定的 Nautilus lib、worker offline tests，以及 sandbox acceptance integration test。未完成公网日志验收时不更新 V5 为 PASS。

## Risks and explicit limits

- 如果 `LiveNode` 在 node build 后不向外部公开 kernel/data engine seam，需在现有 runtime 内选取合法 API boundary；不得依赖 Nautilus 私有字段或修改 sibling dependency 来假造 callback。
- 当前 Nautilus per-client connected push callback 未发现；采用 engine/client 状态采样并明确其快照性质。若未来需要断线后 readiness 降级或持续连接变化通知，应另行设计真实 lifecycle event seam。
- 现有示例 smoke strategy 与 acceptance test strategy 的区别必须保留；测试 fixture 行为不得伪装成 Binance production runtime evidence。

## Approval gate

本设计仅覆盖 TASK7 readiness wiring。用户审阅并批准本文档后才开始实现。该批准不包含 bounded shutdown、联网验收或 Live execution。