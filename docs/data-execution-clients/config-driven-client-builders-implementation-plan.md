# 数据客户端与执行客户端配置驱动构建开发任务计划

> **For agentic workers:** 执行此计划前必须先获得用户对设计方案和本计划的明确批准。建议使用 `superpowers:subagent-driven-development`，或使用 `superpowers:executing-plans` 按任务执行。每项使用 checkbox 跟踪。本文当前仅为开发计划，不表示已实施。

**Goal:** 在 MountainSea 中实现基于版本化配置、静态 venue builders 和 worker-local assembly 的 Nautilus 数据/执行客户端构建，首个可运行切片为 Binance USDⓈ-M BTC 真实行情 + Sandbox Paper execution。

**Architecture:** 本地 TOML、API DTO 和 worker command DTO 通过显式 mapping 归一为领域 `RunSpec`。静态配置检查生成 `ValidatedRunPlan`；worker 在通过 generation/授权检查后单独解析短期 `SecretLease`。`mountainsea-nautilus` 使用 feature-gated enum + `match` 将有效规格映射为 Nautilus typed factory/config，worker 内的 LiveNode assembler 注册 data client 和 Paper simulated execution client。首期禁止 live venue 下单；API spike 和 Paper 安全验收通过后，再以单独阶段实现 Live execution。

**Tech Stack:** Rust workspace、Serde、TOML、Nautilus Trader Rust APIs、Cargo features、现有 MountainSea packages (`core`, `control`, `nautilus`, `strategy`, `trading`, `worker`, `cli`)。

> TASK7 状态（2026-12-13）：离线 local Sandbox order/fill harness、per-run fixture state/barrier、顺序重复调用及 worker static prepare acceptance 已验证。readiness phase model 仍只有 transition-model unit coverage，尚未接入真实 production lifecycle callbacks。生产 bounded worker stop 未实现：固定 Nautilus `run_with_mode` future 负责驱动 event loop 和 `finalize_stop()`，取消该 future 不能作为安全超时清理。历史 `paper-run` 部分证明 Binance 公共 WebSocket 与 Sandbox client 已连接，但未记录首条行情、instrument readiness 或完整停机，当前复验受本地代理路由阻塞。详见 [`paper-acceptance.md`](paper-acceptance.md)。

服务器后续逐项验证请按 [`server-validation-runbook.md`](server-validation-runbook.md) 执行并记录。该手册将静态/离线测试、需人工批准的公网 Paper runtime，以及尚待实现的 readiness/shutdown 测试分开列出。

---

## 执行规则与当前前置条件

- 本计划来源于 `docs/data-execution-clients/config-driven-client-builders.md` 和 `docs/trading-platform-architecture.md`。
- 已确认的决策必须保持：方案 A；本地 TOML 与独立版本化 API/worker DTO；配置驱动支持 Backtest/Paper/Live 运行模式的 client/node 构建；公共行情可匿名且 data/execution credentials 隔离；同一规格的环境差异显式表达；稳定显式 client ID 和独立 account binding；Nautilus 源码复用项目同级当前 checkout，不复制第二份。
- 用户确认 TASK1/后续集成版本先与当前 `nautilus_trader` checkout 保持一致（当前观测 full SHA: `c44835296360074146b048771897d9de09563926`）。`catalog_capture` CI 的 repository/ref (`graceyangfan/nautilus_trader` / `995d80b95bdee8cc133647f8ded08a5ba9a36a72`) 仅作为最初候选；用户随后明确选择当前同级 checkout，因此以 `c448…` 为准。Nautilus feature 仅使用 Rust API 所需的非 Python features，并在 spike 中用实际 feature tree 核验。
- 若锁定的 revision 无法用 Rust public API 实现 Paper vertical slice，停止后续 client wiring，回到设计审查；不得静默引入 Python、Python bindings 或 live execution 作为替代。
- 当前工作区的 MountainSea `crates/backtest/Cargo.toml` 是已存在文件；本计划不需要修改它。执行者不得覆盖、移动或删除任何计划清单外的用户/agent 文件。
- 生产交易、真实账户订单及任何会产生资金风险的验收，不属于本计划自动执行范围。即使 Live 阶段代码完成，真实账户启用也需独立人工批准。

## 文件结构与职责

### 预期新增文件

- `crates/core/src/config/mod.rs`：RunSpec 的配置输入映射与配置模块导出。
- `crates/core/src/config/input.rs`：本地 TOML input DTO 与 parse errors。
- `crates/core/src/config/migration.rs`：本地 TOML input schema 的 version dispatch 与 migration。
- `crates/core/src/run_spec.rs`：版本化领域运行规格、profile、data/execution spec、account binding、稳定 client ID。
- `crates/core/src/config/tests.rs`：TOML parsing、schema、静态验证与 secret non-disclosure 测试。
- `crates/control/src/dto/mod.rs`：控制面 API/worker command DTO 模块导出。
- `crates/control/src/dto/run.rs`：版本化 wire DTO 与领域 RunSpec 的显式映射；command 带 run generation/spec hash，不携带 secret material。
- `crates/nautilus/src/capabilities.rs`：从当前 feature-gated builder 集合导出的 `compiled_capabilities()`。
- `crates/nautilus/src/data/mod.rs`、`crates/nautilus/src/data/binance.rs`：Data spec 分派与 Binance Nautilus config mapping。
- `crates/nautilus/src/execution/mod.rs`、`crates/nautilus/src/execution/sandbox.rs`：Paper simulated execution config mapping；首期不创建 Binance live execution 注册路径。
- `crates/nautilus/src/node/mod.rs`、`crates/nautilus/src/node/live.rs`：LiveNode 装配和 data/simulated execution 注册。
- `crates/worker/src/bootstrap.rs`：worker command generation 检查、运行 preflight、secret lease 获取、builder/node 装配协调。
- `crates/worker/tests/paper_profile.rs`：profile 与真实/模拟 client 注册契约测试。
- `examples/binance-usdm-btc-paper.toml`：无秘密、可 parse 的 Paper 示例。
- `docs/data-execution-clients/README.md` 可选：如功能目录索引需要独立于 workspace 总 docs 索引维护，则只加入方案与计划链接。

### 预期修改文件

- `Cargo.toml`：Nautilus sibling/path dependency 版本由 Task 1 锁定后接入 workspace dependencies；增加最小且明确的 `toml`/Serde 依赖及 workspace feature policy。
- `crates/core/Cargo.toml`、`crates/control/Cargo.toml`、`crates/nautilus/Cargo.toml`、`crates/trading/Cargo.toml`、`crates/worker/Cargo.toml`：仅添加职责实际需要的依赖和 feature forwarding。
- `crates/core/src/lib.rs`：导出 RunSpec 与 config API。
- `crates/control/src/lib.rs`：导出 wire DTO 映射。
- `crates/nautilus/src/lib.rs`：导出 capabilities、builders、node assembly facade。
- `crates/trading/src/lib.rs`：实现/导出 Paper profile 兼容校验与启动装配委托。
- `crates/worker/src/lib.rs`、`crates/worker/Cargo.toml`、`crates/worker/src/bin/trading-worker.rs`：引入 Paper worker bootstrap；维持 backtest/trading 为不同 binaries。
- `crates/cli/src/main.rs`、`crates/cli/Cargo.toml`：增加纯静态 `validate <config>` 命令；不读取 secrets、不联网、不构造 node。
- `Cargo.lock`：使用锁定 revision 和当前 toolchain 更新。

如果现有实际 crate API 与清单有差异，先检查已有文件并微调计划目标，不得覆盖并发用户改动或扩大到无关重构。

## Task 1: Nautilus revision 锁定与 Rust-only API spike

**Files:**
- Create: `crates/nautilus/examples/client_build_spike.rs`（仅在共享 crate feature graph 下无法验证时，创建临时 spike crate；不得提交仅依赖任意本地未锁定 checkout 的代码）
- Create: `docs/data-execution-clients/nautilus-api-spike.md`
- Modify: `Cargo.toml`（只有当 URL/SHA/features 决策通过 spike 后才接入依赖）
- Modify: `crates/nautilus/Cargo.toml`（同上）

- [x] **Step 1: 记录选定源码与 feature 能力**

  核对了当前 sibling checkout（用户选择）与 `catalog_capture` CI pin（仅作比较证据），检查 Nautilus Binance/Sandbox/Live/Backtest Cargo manifests 与 Rust examples。full SHA、数据/执行/回测 API、feature 和 license 元数据记录在 spike 文档。

- [x] **Step 2: 编写 Rust-only multi-profile API spike**

  只构造并类型检查 Binance USDⓈ-M data factory/config、Sandbox simulated execution factory/config、Binance live execution factory/config、`LiveNodeBuilder` 的 data/simulated/live registration APIs，以及 Backtest config 与 `BacktestNode` builder。所有 node/build/run 和网络调用均不执行。`cargo check` 禁用 Python features。

- [x] **Step 3: 检查 Paper 订单路径（API 路径完成，部署级 egress 检验留到后续）**

  已静态追踪 Sandbox factory 注册后订单发往本地 matching engine。TASK1 只验证候选 API 和 factory registration surface，不声称完成部署级 egress/secret policy 验收；相关运行时要求在 Paper 实现任务中测试。

- [x] **Step 4: 固定 MountainSea dependency decision**

  用户决定复用项目同级当前 Nautilus checkout，不额外复制仓库。候选 full SHA、路径与 feature set 记录在 `nautilus-api-spike.md`。这是项目当前开发 checkout 选择，不是部署/CI 对 sibling 分支漂移的解决方案；后者须由后续复现性工作处理。

- [x] **Step 5a: 验证 compile-only API matrix 与 feature graph**

  已在 `docs/data-execution-clients/nautilus-api-spike.md` 记录：使用项目同级当前 checkout 的精确 full SHA 执行独立 Rust-only `cargo check`，覆盖 data、Paper、Live execution registration 与 Backtest 配置/节点 builder API。检查实际 feature graph 未出现 Python 或 examples feature。该临时 manifest 的绝对 path 仅用于本机 spike。

- [ ] **Step 5b: 后续实现时验证 workspace integration**

  Run: `cargo check --workspace --no-default-features --features <locked-paper-features>`
  Expected: Nautilus public builder/config API 编译成功，无 Python feature，无 Binance live execution feature；若 feature 命名不匹配，以固定 revision Cargo manifest 为准并将精确 feature 写进 spike 记录。

- [x] **Gate（API 可行性）:** Rust-only Binance data、Sandbox simulated execution、Binance live execution registration 和 Backtest config/node public APIs 均通过 compile-only spike。没有实现任何 production builder/runtime；Paper egress policy、secret handling 和 Live safety 属后续运行时任务验收。

## Task 2: RunSpec 与本地 TOML 输入 DTO

**Files:**
- Create: `crates/core/src/run_spec.rs`
- Create: `crates/core/src/config/mod.rs`
- Create: `crates/core/src/config/input.rs`
- Create: `crates/core/src/config/migration.rs`
- Create: `crates/core/src/config/tests.rs`
- Modify: `crates/core/Cargo.toml`
- Modify: `crates/core/src/lib.rs`
- Test: `crates/core/src/config/tests.rs`

- [x] **Step 1: 写 profile 兼容失败测试**

  测试 Backtest/Paper/Live run kind、显式 client ID、逻辑 account binding、venue/product/environment、data subscriptions 和 execution mode；至少覆盖 paper + venue execution 被拒绝、首版跨 venue/product 被拒绝、重复 client ID 被拒绝。测试使用最小 TOML fixtures，不访问外部服务。

- [x] **Step 2: 验证测试失败**

  Run: `cargo test -p mountainsea-core config::tests`
  Expected: 因 schema/types/parser 尚不存在而失败。

- [x] **Step 3: 实现纯领域 RunSpec**

  定义与 Nautilus 无关的 typed RunSpec：schema version、run kind/profile、StrategyRef、data client specs、execution profile、logical account binding、risk profile。ClientId 和 AccountBinding 采用不同 newtype；领域 crate 不依赖 Nautilus adapter crates。

- [x] **Step 4: 实现 input DTO 和显式解析映射**

  为 TOML 文件定义 `deny_unknown_fields` 输入结构，显式 schema version dispatch；将 strings 映射到 typed domain values。不要把 TOML DTO 直接等同于 API/worker DTO 或 Nautilus config。

- [x] **Step 5: 实现纯静态 profile/route validation**

  validator 验证 client IDs 唯一、首版同 venue/product、paper execution mode 为 sandbox、公共行情 credential optional、执行凭证 reference 类型正确。validator 不读取 secret、不联网、不创建 Nautilus node。

- [x] **Step 6: 运行测试并提交**

  Run: `cargo test -p mountainsea-core`
  Expected: profile matrix、schema rejection、migration dispatch、unknown field 和 ID uniqueness tests pass。

## Task 3: 版本化 API/worker DTO 与 RunSpec 映射

**Files:**
- Create: `crates/control/src/dto/mod.rs`
- Create: `crates/control/src/dto/run.rs`
- Create: `crates/control/src/dto/tests.rs`
- Modify: `crates/control/Cargo.toml`
- Modify: `crates/control/src/lib.rs`
- Test: `crates/control/src/dto/tests.rs`

- [x] **Step 1: 写 wire version/hash/generation tests**

  覆盖：支持的 DTO version 转换到 RunSpec；未知 version 被拒绝；worker command 包含 `run_id`、generation/fencing token、spec hash 与最小 RunSpec payload；command 不包含 secret bytes、provider URI 或 Nautilus types。

- [x] **Step 2: 实现分离 DTO**

  API submission DTO 与 worker command DTO 分开定义，分别显式版本化。至少 worker command 包含 `protocol_version`、`run_id`、`generation`、规范化 RunSpec 或受控引用、`spec_hash`、审批/授权引用；不复用 TOML DTO。

- [x] **Step 3: 实现规范化 hash**

  在 core/control 的 owned serializable RunSpec 上使用确定性规范化编码，测试字段顺序无关并定义 secret reference ID/version 的 hash 规则。绝不 hash 或持久化 secret material。

- [x] **Step 4: 运行测试**

  Run: `cargo test -p mountainsea-control`
  Expected: version compatibility、hash stability、generation fencing fields 和 no-secret contract tests pass。

## Task 4: capability manifest 与静态 client builder

**Files:**
- Create: `crates/nautilus/src/capabilities.rs`
- Create: `crates/nautilus/src/builders.rs`
- Create: `crates/nautilus/src/tests/config_mapping.rs`
- Modify: `Cargo.toml`
- Modify: `crates/nautilus/Cargo.toml`
- Modify: `crates/nautilus/src/lib.rs`

- [x] **Step 1: 测试 compiled capability 来源**

  对当前 build feature set 断言 `compiled_capabilities()` 恰好包含已编译的 Binance USDⓈ-M data 与 Sandbox execution 支持；不包含尚未启用的 Binance live execution。相同结果供 CLI help/validate 和 builder resolution 使用。

- [x] **Step 2: 实现最小静态 dispatch**

  在 Nautilus boundary 定义 feature-gated `VenueDataSpec::BinanceUsdm` 和 `VenueExecutionSpec::Sandbox`，用 `match` 分派；不要在 core 中添加 adapter feature-gated Nautilus types，不创建通用插件 registry 或 builder trait。

- [x] **Step 3: 实现 Binance data config mapping**

  将 validated product/environment、明确 instrument IDs、public/credential policy 与受控 provider defaults 映射到固定 SHA 的 `BinanceDataClientConfig`。所有 Nautilus secret wrapper 独立创建；不得把普通 string secret 放入 RunSpec 或 typed spec。instrument provider 返回的 canonical InstrumentId 必须在 spike 中验证。

- [x] **Step 4: 实现 Sandbox execution config mapping**

  将 Paper profile 映射到 Nautilus Sandbox simulated execution config；显式 account mapping、模拟账户/撮合参数和 risk defaults。此 builder 不接受 venue execution `SecretLease`，避免 Paper secret 流入。

- [x] **Step 5: 添加映射契约测试**

  使用 sentinel credential 检查 Debug/errors/serialized RunSpec 不出现 sentinel；检查 product/environment/provider/instrument/default policy；对不支持的 product、transport、subscription 返回带字段路径的 error。

- [x] **Step 6: 验证 feature matrix**

  Run: `cargo check -p mountainsea-nautilus --no-default-features --features binance-usdm-data`
  Run: `cargo check -p mountainsea-nautilus --no-default-features`
  Expected: Paper feature set 编译；关闭 Binance feature 时 capability manifest 不列 Binance 且 builder 返回明确 `FeatureUnavailable`，不在领域层引入死代码。

## Task 5: worker secret lease 与纯静态 validate 命令

**Files:**
- Create: `crates/worker/src/secrets/mod.rs`
- Create: `crates/worker/src/secrets/provider.rs`
- Create: `crates/worker/src/bootstrap.rs`
- Create: `crates/worker/tests/secret_boundary.rs`
- Modify: `crates/worker/Cargo.toml`
- Modify: `crates/worker/src/lib.rs`
- Modify: `crates/cli/Cargo.toml`
- Modify: `crates/cli/src/main.rs`
- Test: `crates/worker/tests/secret_boundary.rs`

- [x] **Step 1: 写 secret boundary tests**

  建立 fake `SecretProvider`，只返回测试 sentinel bytes；验证 RunSpec/API DTO/worker command 不含 material，静态 CLI validate 不调用 provider，worker Paper bootstrap 不请求 live execution secret，secret failure 在 Nautilus node build 前返回。

- [x] **Step 2: 定义 secret reference 和 lease 生命周期**

  `SecretRef` 是受控 opaque identifier；worker `SecretLease` 不实现通用 Serialize/Debug/Clone，不进入 event/log。Paper profile 类型不能持有 live execution credential；live-only provider capability 需待 Live 阶段单独添加。

- [x] **Step 3: 写纯静态 CLI validate**

  实现 `mountainsea-cli validate <path>`：读取 TOML、迁移、typed parse、领域 validation、根据当前 binary `compiled_capabilities()` 检查 adapter/product 支持，报告字段路径和缺失 Cargo feature。命令不能读取 secrets、请求账户 API、连接 venue 或创建 node。

- [x] **Step 4: 执行 secret tests 与 CLI tests**

  Run: `cargo test -p mountainsea-worker -p mountainsea-cli`
  Expected: fake provider call count、Paper secret deny、redaction、静态 validation 无 IO contracts pass。

  Implementation: `crates/worker/src/secrets.rs`, `crates/worker/src/task5_tests.rs`, `crates/cli/src/lib.rs`, `crates/cli/src/main.rs`, and `crates/cli/tests/cli_validate.rs`.
  CLI's `binance-usdm-data` feature is opt-in and defaults off; a binary without that compiled builder reports the missing feature instead of enabling it implicitly.

## Task 6: Paper LiveNode assembler 与 trading worker wiring

**Files:**
- Create: `crates/nautilus/src/node/mod.rs`
- Create: `crates/nautilus/src/node/live.rs`
- Create: `crates/worker/tests/paper_profile.rs`
- Create: `examples/binance-usdm-btc-paper.toml`
- Modify: `crates/nautilus/src/lib.rs`
- Modify: `crates/trading/src/lib.rs`
- Modify: `crates/trading/Cargo.toml`
- Modify: `crates/worker/src/bootstrap.rs`
- Modify: `crates/worker/src/bin/trading-worker.rs`

- [ ] **Step 1: 写 node registration contract tests**

  使用 fake factories/registration recorder 验证 Paper profile 注册一个 Binance data client 和一个 Sandbox simulated execution client；不注册任何 venue execution client；重复 client ID 和 route ambiguity 在 LiveNode build/run 前失败。

- [ ] **Step 2: 实现 LiveNode assembler**

  assembler 接收 `ValidatedRunPlan` 与已构造 factory/config；调用固定 Nautilus revision 的 `add_data_client[_with_routing]` 和 `add_simulated_exec_client` public API。assembler 不解析 TOML、不读取环境变量、不取 secret，也不接受 run-time 热切换。

- [ ] **Step 3: 接入 smoke strategy**

  使用 MountainSea 自己的公共 `mountainsea-strategy` crate 中 smoke strategy，以静态 registry 注册；策略接收相同版本化参数。Paper path 不能使用 Python controller/import path。

- [ ] **Step 4: 接入独立 trading worker binary**

  `mountainsea-trading-worker` 读取明确配置/worker command，执行 generation/hash/profile preflight，完成 client/node build，向 supervisor 暴露阶段状态。未配置可信 secret provider 时，匿名行情 Paper 可以运行；不允许任何默认 live execution fallback。

- [ ] **Step 5: 加入示例与文档说明**

  示例仅包含 Paper profile、USDⓈ-M、经锁定 provider 验证的 canonical instrument 和 public market data，不含 credential。README 标注示例不会下单，Paper 结果不等于实盘撮合。

- [ ] **Step 6: 运行 Paper profile tests**

  Run: `cargo test -p mountainsea-nautilus -p mountainsea-trading -p mountainsea-worker`
  Expected: factory registration, strategy wiring, Paper secret isolation 和 profile validation tests pass。

## Task 7: Paper 安全集成验收与 readiness/stop

**Files:**
- Create: `crates/worker/tests/paper_live_node.rs`
- Create: `docs/data-execution-clients/paper-acceptance.md`
- Modify: `crates/worker/src/bootstrap.rs`
- Modify: `crates/trading/src/lib.rs`
- Test: `crates/worker/tests/paper_live_node.rs`

- [x] **Step 1: 写可控集成验收 harness（离线 Sandbox fixture）**

  `crates/nautilus/tests/paper_sandbox_acceptance.rs` 使用 test-only public `DataClient`/factory、Hosted `LiveNode` 和 Sandbox simulated execution，不注册 Binance data/execution factory。worker prepare rejection 由单独的 `crates/worker/tests/paper_live_node.rs` 覆盖；它不是驱动该 fixture node 的 production registration。

- [x] **Step 2: 实现明确 readiness 状态模型**

  `crates/nautilus/src/readiness.rs` 的独立状态转换模型单测覆盖顺序推进、跳阶段拒绝、重复 `FirstMarketData` 不会推进到 Ready、失败与 stop terminal 状态。当前它仍接受显式 caller observation，未绑定真实 fixture callbacks 或生产 worker runtime；真实 readiness acceptance 尚未完成。

- [ ] **Step 3: 实现生产 shutdown contract**

  离线 fixture 通过公开 node handle 请求停止，并以 2 秒 timeout 等待 Hosted `run_with_mode` 完成；超时不算通过。生产 worker reusable bounded-stop coordinator、策略停止新命令约束和 timeout 故障注入尚未实现。

- [x] **Step 4: 执行离线集成测试**

  已通过 `cargo test -p mountainsea-nautilus --features paper-live-node --test paper_sandbox_acceptance --offline`，验证 test-only local data client callback、instrument event enqueue、test strategy quote callback、唯一订单、Sandbox fill callback，以及 stop 请求后 2 秒内 Hosted run future 正常完成的路径。worker prepare 另通过 `cargo test -p mountainsea-worker --features paper-live-node --test paper_live_node --offline`。当前 fixture 使用进程级 sender/counters 与固定短延迟，未证明同进程重复运行或超时后的安全teardown；这不验证 Binance wire protocol、公网连接或生产 Binance data client runtime。

- [ ] **Step 5: 人工 Paper acceptance gate**

  状态：历史 `paper-run` 日志已补录为部分证据，连接与启动已观测，但首条行情、instrument readiness 和 shutdown 未观测；当前复验受本地代理路由阻塞。记录与待执行清单见 `paper-acceptance.md`。TASK8 保持未开始。

## Task 8: Live execution 准备与安全实现（独立批准门）

> 此任务超出已确认的首版 Paper vertical slice。不得自动开始；需要 Paper 验收通过、单独 Live 设计审查和用户明确批准。

**Files（批准后确定）：**
- `crates/nautilus/src/execution/binance.rs`
- `crates/worker/src/secrets/provider.rs`
- `crates/trading/src/live_profile.rs`
- `crates/worker/tests/live_profile.rs`
- live-specific deployment/egress policy 与审计配置文件。

- [ ] 锁定支持的 Binance USDⓈ-M account/position mode、credential scopes、reconciliation API 与 test environment；确认具体字段对应的固定 Nautilus SHA。
- [ ] 设计单独的 live approval/arming protocol、account allowlist、risk limits、generation fencing、secret lease 和审计存储。
- [ ] 测试 live profile 缺审批、缺 credential、错误 account binding、错 venue/product 时在连接/下单前拒绝。
- [ ] 在受控 sandbox/test account 做 auth、连接、reconciliation、拒单、timeout/未知结果、断线重连、订单重复提交保护和 stop/drain 故障注入。
- [ ] 真实账户交易验收必须由用户另行明确批准，遵守独立资金风险检查单；本计划本身不授权发送真实订单。

## Task 9: workspace 验收与交付检查

**Files:**
- Modify: `docs/README.md`
- Modify: `docs/data-execution-clients/README.md`（如果存在该索引）
- Modify: `Cargo.lock`

- [ ] 检查 workspace metadata 和 feature graph；确认 backtest/trading binaries 是独立进程入口。
- [ ] 检查依赖树不含 Python runtime/bindings，Paper feature set 不含 Binance live execution adapter。
- [ ] 运行格式化、所有 workspace tests、Clippy 和 cargo-deny（如果 CI 要求）。
- [ ] 搜索所有配置样例、测试输出、错误、Debug 和日志中的 sentinel secret 与真实凭证格式，确认没有泄漏。
- [ ] 记录 Nautilus full SHA、Cargo feature 集、Paper acceptance 结果、已知限制；更新 `docs/README.md` 指向功能设计与计划。
- [ ] 审查 `git diff --check`、`rtk git status --short`，只提交该计划所对应的 MountainSea 文件；保留其他 agent/user 未跟踪改动。

## 计划完成验收标准

- 首版 Paper 配置只经 TOML/版本化 DTO 映射为 RunSpec，并经静态 feature/profile validation。
- 客户端构造只通过静态、feature-gated per-venue builders；无动态插件框架、无 builder trait 先期抽象。
- Paper 注册真实行情 data client 与 Nautilus Sandbox simulated execution client，且没有 venue execution client/secret/真实 order egress。
- client ID、route 和 account binding 分离；首版 data/execution 同 venue/product 的非法配置在 node build 前拒绝。
- API/worker wire DTO 有独立版本，包含 run generation/hash，不与 TOML schema 共用序列化结构。
- 静态 `validate` 无 secret/network side effects；运行时 secret 仅存在于独立短期 worker lease。
- Nautilus URL/full SHA/features 已由 API spike 锁定并记录；不依赖 Python。
- `cargo fmt --all -- --check`、`cargo check --workspace`、`cargo test --workspace`、`cargo clippy --workspace --all-targets` 通过；feature matrix 的正反向测试通过。
- 方案要求的 Paper acceptance 证据通过人工审查后，才可规划 Live execution 阶段。
