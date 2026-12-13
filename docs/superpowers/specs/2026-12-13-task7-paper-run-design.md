# TASK7 Paper Run Design

> 状态：已实现；自动化验证未启动 node 或联网，公网 smoke 需显式运行验收。

## Goal

在 MountainSea 的显式 trading worker 命令中增加可运行的本地 Paper/Sandbox smoke vertical slice：按已校验配置组装 Binance 公共行情和 Nautilus Sandbox simulated execution，build Paper node，挂载 `smoke.exec-tester@1.0.0`，然后运行 node。

## Scope and safety

- 只有用户显式运行 `mountainsea-trading-worker paper-run <run-spec.toml>` 时才启动并连接行情；默认命令、静态 validate 和自动化测试均不启动 node、不联网。
- profile 必须是 Paper，execution 必须是 Sandbox。不得注册 Binance live execution client。
- 示例配置不带 credential reference；本命令只接受无凭证公共行情配置。发现任何 data/execution credential reference 时，在构造 Nautilus runtime 对象前拒绝。
- Smoke strategy 只验证静态注册/运行生命周期，不订阅行情、不创建或提交订单。
- 不实现 TASK8、command transport、live execution、控制面或其他策略。

## Architecture

1. 复用现有纯静态解析与验证。
2. 复用 `prepare_paper_worker` 的 fenced preflight 和 builder registrations，提供仅用于本地公共行情 smoke 的明确无凭证入口；不制造伪造 controller fence 或 secret provider。
3. TASK7 在单独 runtime API 消费已准备的 `PaperNodeRegistrations`：先转换成 `LiveNodeBuilder` 并调用 `build()`，再把构造好的 native smoke strategy 通过固定 Nautilus revision 的公开 `LiveNode::add_strategy` 挂到 build 后仍为 Idle 的 node，最后调用 node 的公开运行 API。
4. runtime API 的策略挂载和节点生命周期测试使用安全可控的 test node/factory 或 upstream 支持的无网络配置。真实 Binance 公共行情只通过显式 CLI 命令连接，不作为默认测试行为。
5. CLI 在启动前打印清晰的 Paper/Sandbox、公开行情、无凭证提示；错误安全脱敏。运行失败返回非零状态。

## Error handling

静态配置错误、非 Paper/Sandbox profile、credential reference、未注册 strategy、builder/build/add_strategy/run 错误均 fail closed。不得因运行时错误回退到 live execution、移除 Sandbox 限制或打印 secret material。

## Validation

- 单元测试证明非法 profile / credential ref 不进入 node build/runtime。
- 测试证明策略只在 build 后挂载，且 smoke adapter 不含订单提交行为。
- CLI 参数测试区分 `validate-paper` 与显式 `paper-run`，遗漏/未知参数不会启动节点。
- Cargo 测试与 Clippy 不自动联网；`paper-run` 的公网连接由人工显式操作，本次实现不执行该命令。
