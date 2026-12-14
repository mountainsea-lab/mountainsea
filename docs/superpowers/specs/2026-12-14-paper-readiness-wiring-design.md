# Paper Readiness Lifecycle Wiring Design

## Goal and scope

接通 TASK7 的生产 Paper readiness 观测路径：将现有 `PaperReadiness` phase model 与 Nautilus LiveNode runtime 的真实、可观测事件关联，并由离线 local fixture 验证回调到状态推进的映射。仅覆盖 readiness，不实现 TASK7 bounded shutdown，也不进行公网 Binance 验收或 TASK8 Live execution。

## Current API evidence

当前 sibling Nautilus checkout 为 workspace 实际依赖。`LiveNode` 内部拥有 kernel/data engine，并在 data connection phase 调用真实连接逻辑，但 `run()` 独占可变借用使外层 runtime 无法同时读取 kernel；`LiveNodeHandle::state() == Running` 只表示 node lifecycle 已进入 Running。没有现成 per-client connected push callback/event。因此本设计新增一个最小 Nautilus-owned seam：LiveNode 在自身连接阶段完成后，通过克隆共享的 `LiveNodeHandle` 发布 data-client aggregate connection result 和可等待通知。事件必须只在 `DataEngine::connect` 成功且 `check_connected()` 为 true、失败列表为空时报告 Connected；连接错误/超时发布失败结果。

Nautilus `DataActor` 提供真实的 `on_instrument(&InstrumentAny)`、`on_quote(&QuoteTick)`、`on_trade(&TradeTick)` callbacks；这些可用于确认策略实际收到配置 instrument 与第一条市场数据。

## Proposed architecture

1. 将 readiness observation/reporting handle 作为 runtime-owned shared state，由 worker/runtime 建立并传入 Paper strategy adapter。该 handle 仅接收内部 typed observations，不暴露可以由任意外部调用者直接推进状态的通用 API。
2. 在 Nautilus `LiveNode::connect_data_phase` 的真实连接 Future 完成点，由 LiveNode-owned seam 向克隆共享的 `LiveNodeHandle` 发布一次聚合 data-client connection outcome（包含 configured/connected client IDs 或 safe failure IDs）。只有 connect future 成功、`DataEngine::check_connected()` 为 true 且 failure list 为空时标记 Connected。外层 worker/runtime 通过 handle 的 async wait/state query 获得事件，不并行借用 LiveNode。Connected 描述该次 startup connection barrier 的结果，不承诺未来不会断线；本 seam 不声称提供持续断线通知。
3. strategy 的 `on_instrument` 仅在收到 RunSpec 请求的 canonical instrument ID 时报告 `InstrumentReady`。未请求的 instrument 不推进状态。
4. strategy `on_quote` 或 `on_trade` 收到请求 instrument 的第一条实际 data callback 时报告 `FirstMarketData`；后续重复事件不重复推进。策略启动使用真实 `on_start` callback 报告 `StrategyStarted`。
5. `Ready` 仅由内部 orchestrator 在 node constructed、DataConnected、InstrumentReady、StrategyStarted、FirstMarketData 均已实际观测且按状态机顺序成立时发布。现有 `PaperReadiness` 对跳阶段、重复阶段和 terminal failure 的拒绝语义保持。
6. readiness report 可供 worker/supervisor 查询或接收；本切片只保证本进程 runtime 的状态报告，不承诺远程 API 持久化、跨重启恢复或连接断开后的连续健康监测。

## Ordering and failure behavior

Nautilus-owned connection event 来源于 data engine connect future 和实际 client `is_connected()` 状态检查，不是 `NodeState::Running` 推断。handle notification 必须支持在事件先于 waiter 建立时仍可读（watch/state snapshot 或等价不会丢通知的原语）。worker readiness orchestrator 缓存事实并按 PaperReadiness 合法顺序推进，策略 callbacks 可早于/晚于 connection waiter，异步到达不得导致跳阶段或丢失事实。Connected 是 startup barrier snapshot；不将其描述为持续连接健康保证。

node build/runtime error、data connection error、instrument/data callback error 应向 readiness 记录相应的 fatal phase failure（当状态机允许时），并保持不 Ready。stop/shutdown 生命周期及超时分类不在本设计范围内。

## Testing

- 单元测试 orchestration：乱序到达时缓存事实并仅按模型顺序推进；缺少任一事实不能 Ready；错误 client/instrument 不推进；失败后拒绝进度；重复 quote/trade 不改变 Ready 语义。
- Nautilus tests 使用真实 LiveNode + test-only DataClient：验证连接成功时 handle 对 waiter 暴露真实 aggregate Connected，连接失败/超时不发布 Connected，连接完成早于订阅者时不会丢失状态。测试不访问网络。
- MountainSea 离线 local Sandbox fixture 使用真实 Hosted LiveNode、test-only local DataClient 和 strategy callbacks；从公开 LiveNodeHandle 接收连接事件，通过真实 enqueue/dispatch 的 requested Instrument 与 Quote/Trade callback 完成 readiness，断言合法 phase 顺序和 Ready。fixture 不注册 Binance adapter、不访问网络、不用手工 observation 直接推进生产 wiring。
- worker tests 验证 readiness state/report 被 runtime 暴露，Paper prepare/rejection 和 secret boundary 不回归。
- 运行 runbook V6 指定的 Nautilus lib、worker offline tests，以及 sandbox acceptance integration test。未完成公网日志验收时不更新 V5 为 PASS。

## Risks and explicit limits

- 该 seam 是对 sibling Nautilus checkout 的源码改动，需验证本仓库 sibling path dependency 能编译并实际消费新增公开 API；MountainSea 与 Nautilus 变更应各自在对应 repository 形成可审查提交，不得把其中一个仓库的未提交状态当作已固定的集成依赖。若现有 deployment/build 无法保证 sibling revision 一致，应先记录 revision/lock 策略再宣称可复现。
- 新增 API 先采用 aggregate startup connection outcome；不新增持续 reconnect/disconnect stream。若 aggregation/event 无法在 Nautilus public API 和离线 tests 中验证，停止该路线并回退到明确命名的 observed-data readiness，绝不冒称 DataConnected。
- 现有示例 smoke strategy 与 acceptance test strategy 的区别必须保留；测试 fixture 行为不得伪装成 Binance production runtime evidence。

## Approval gate

本设计仅覆盖 TASK7 readiness wiring。用户审阅并批准本文档后才开始实现。该批准不包含 bounded shutdown、联网验收或 Live execution。