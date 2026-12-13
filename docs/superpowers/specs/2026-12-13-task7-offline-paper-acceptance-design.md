# TASK7 Offline Paper Integration Acceptance Design

> 状态：用户已批准；离线集成已在 `crates/nautilus/tests/paper_sandbox_acceptance.rs` 验证本地 Nautilus `LiveNode`、test-only data client 和 Sandbox order/fill。worker prepare 边界另由 `crates/worker/tests/paper_live_node.rs` 验证。公网 Binance acceptance 仍未运行。

> API 核验：固定 Nautilus checkout 提供 `LiveNode::run_with_mode(NodeRunMode::Hosted)`、公开 `LiveNodeHandle::stop()` 与 Sandbox simulated execution factory。本测试通过 Nautilus public `DataClient`/factory 和 `EventSender<DataEvent>` 注入 synthetic instrument/quote；不使用 Binance data/execution factory，不测试 Binance wire protocol。

## Goal

补全 `docs/data-execution-clients/config-driven-client-builders-implementation-plan.md` 中 TASK7 的自动化/离线验收部分：使用本地可控 harness 验证 Paper/Sandbox 生命周期、readiness、受界定的 shutdown，以及仅在 Nautilus Sandbox matching engine 内发生的 simulated order/fill 回调。该规格不把真实交易所连接或公网 Paper acceptance 视为自动化测试。

## Scope

- 不修改或暂存当前用户未提交的 `README.md`。
- 不执行真实 Binance 公共行情命令，不联网，不读取任何真实凭证。
- 运行 profile 固定 Paper，execution 固定 Nautilus Sandbox simulated execution；禁止 Binance live execution factory/config/order path。
- 测试订单只能由 test-only strategy 在 Sandbox 测试生命周期中产生，并确认 order/fill 留在本地 simulated execution engine。
- 生产 `smoke.exec-tester@1.0.0` 继续保持无订阅、无订单行为。若需要触发订单，新增仅测试目标可调用的策略/harness，不能把下单行为塞进生产 smoke adapter。
- 本次不实现 TASK8 Live execution，不加代理配置产品功能，不声称完成人工公网 acceptance。

## Architecture

### 1. Local deterministic integration harness

优先使用固定 Nautilus checkout 已公开的 Rust test facilities、Sandbox execution client 和可控 injected test components。测试不得使用外网。若 Binance live data adapter 无法安全地指向本地 fake HTTP/WebSocket server，使用 Nautilus deterministic test data source/actor 注入等价的 canonical instrument 和 market-data events，并在验收文档中明确这测试的是 Nautilus kernel/engine 组合，不是 Binance wire protocol。禁止通过启动一个无法严格证明不会出网的真实 Binance client 来“模拟”离线测试。

`crates/nautilus/tests/paper_sandbox_acceptance.rs` 驱动真实 Nautilus Hosted event loop、test-only local data client、test strategy 和 Sandbox matching engine。策略收到固定行情后提交唯一订单，Sandbox 生成 fill 并回调该策略。此节点不是 production Binance registration 生成的节点。worker 层 `prepare_local_public_paper` 的 identity/profile/credential rejection 由 `crates/worker/tests/paper_live_node.rs` 单独验证；prepare 只静态构造 Binance factory/config 并注册到尚未 build 的 builder，不创建或启动 Binance client。

### 2. Readiness model

在 worker/trading 边界定义有限、可观察、单调推进的 Paper run phases：

`Prepared -> NodeConstructed -> DataConnected -> InstrumentReady -> StrategyStarted -> FirstMarketData -> Ready`

当前 phase model 是纯转换状态，不连接 Nautilus event sources；调用者仍可传入 `PaperObservation::Ready`。它的单测只证明显式观察序列规则，不能证明真实 readiness。只有完成 runtime wiring 并从真实 connection/instrument/strategy/market-data callback 生成观察后，才能宣称 readiness acceptance。

### 3. Bounded shutdown

fixture 在收到公开 handle stop 后，以 Tokio 2 秒 timeout 等待 Hosted `run_with_mode` future 完成；成功路径已观测完成。当前 timeout 会导致测试失败，但不会继续证明活动 runner 已停止或保证安全 teardown；运行/发布阶段的提前错误同样尚无 unconditional cleanup guard。生产 Paper runner 仍无独立 bounded-stop coordinator。

### 4. Test-only order/fill path

测试策略与 production smoke strategy 严格隔离，测试只通过 Nautilus 的本地 Sandbox execution client 生成一笔确定性订单。测试使用固定 instrument、quote、数量和唯一 client order ID，断言 strategy market-data callback、唯一 submission、Sandbox fill callback 和仅 local fixture/Sandbox client identities。测试代码没有 Binance client factory；命令使用 Cargo `--offline`。这不是部署级 egress 抓包证据。

### 5. Human public-data acceptance remains separate

`docs/data-execution-clients/paper-acceptance.md` 用 checklist 记录人工公网验收。后来识别出的 `test001.txt` 历史日志只证明 Binance 公共 WebSocket、Sandbox client 和策略/event loop 启动，不含首条行情、instrument readiness 或完整停机，因此公网验收仍未完成；当前复验受本地代理路由阻塞。离线 Sandbox harness 本身不运行 `paper-run`。

## Failure and security requirements

- credential reference、authenticated market-data profile、非 Paper/Sandbox profile 在任何 Nautilus node build 前拒绝。
- build/data connect/instrument readiness/strategy startup/first market data/order/fill/stop 各阶段的失败保持可区分且错误脱敏。
- readiness deadline 到期返回未 ready/失败，不自动降级。
- stop deadline 到期返回不完整状态，不伪报 `Stopped`。
- integration test 使用临时本机资源并在 test teardown 无条件释放；测试失败时不得留下后台 server/task/node。
- 测试不自动访问公网、不读真实 secret、不把测试策略编译进生产 Paper binary（除非通过独立明确的 test-only cfg/dependency boundary）。

## Validation criteria

1. 离线 integration test 在没有网卡访问和真实凭证的环境中可重复运行。
2. fixture 可观察断言覆盖本地 client connection、instrument/quote 到策略、strategy start 和 stop；readiness phase 模型独立测试顺序和跳跃拒绝。生产 coordinator 集成及每阶段故障注入仍未实现。
3. Test-only strategy 的一笔 Sandbox order 产生 fill，fill callback 返回该策略；确认没有 venue execution factory/真实下单通路。
4. 真实 Hosted node 在 2 秒 deadline 内停止；readiness 模型测试 timeout 映射到 `StopIncomplete`。独立生产 coordinator 的故障注入仍未实现。
5. Paper-run CLI 仍只在显式调用时执行真实 runtime；本规格验证本身不触发 CLI 实际运行。
6. 公网人工 acceptance 文档状态诚实标为未完成，直到用户在网络/代理可用时明确执行并记录。
7. 保持默认 workspace feature 不启动 node；默认/feature-on tests、fmt、strict Clippy 和 diff 检查通过。

## Out of scope

- 修复或接管用户机器上的本地代理/VPN配置。
- 加入任意 HTTP/WebSocket proxy configuration 或代理 credential feature。
- Binance live execution、真实账户授权、TASK8。
- 在 CI 中依赖外网行情或真实交易所 API。
