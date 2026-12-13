# 数据客户端与执行客户端：配置驱动构建设计方案

> 状态：TASK1–TASK7 的 Paper vertical slice 已实现；TASK7 离线 Sandbox order/fill 与 worker prepare 边界自动化验证已通过。生产 readiness coordinator 和可复用 bounded worker shutdown 尚未实现；历史 `paper-run` 仅部分证明 Binance 公共 WebSocket 与 Sandbox client 已连接，未记录首条行情、instrument readiness 或完整停机，受本地代理路由阻塞而尚未复验；TASK8 未开始。证据见 `paper-acceptance.md`。
> 项目：MountainSea。  
> 参考：`catalog_capture` 配置驱动数据客户端和 Nautilus Trader sibling checkout 中的 Rust `LiveNode`/venue adapter API。  
> 目标：以一个版本化、不可变的运行规格，在 worker 内构造匹配的 data/execution clients，供 backtest、paper 和 live 运行时装配。

## TASK6–TASK7 已实现范围

- `mountainsea-nautilus` 的 `paper-live-node` feature 暴露静态 factory/config 校验与 `LiveNodeBuilder` 注册入口；注册只使用 public data factory 和 Sandbox simulated execution factory，不调用上游 `.build()`（上游 build 会立即调用 factory `create` 并初始化 client 对象）。
- `smoke.exec-tester@1.0.0` 静态注册于 `mountainsea-strategy`，schema v1 只接受空参数。原生 smoke adapter 不订阅行情、不创建或提交订单。
- `mountainsea-trading-worker validate-paper <path>` 仍只解析并静态验证。显式 `paper-run <path>` 才会执行本地无凭证 Paper prepare、build LiveNode、在 Idle 状态挂载 smoke strategy 并运行节点；该命令会连接配置指定的 Binance 公共行情。
- 本地 `paper-run` 只接受 Paper + Sandbox、PublicStream 且无 credential reference 的运行规格，不注册 Binance live execution client。错误不会回退到 live execution。
- TASK7 readiness 状态转换模型的单测已覆盖有序推进、跳阶段拒绝、重复行情不能代替 Ready 和 stop terminal 状态；真实 Nautilus fixture 尚未使用该模型，生产 readiness coordinator 及其观测来源仍未实现。
- worker prepare 生成的 production Binance registrations 没有在 local Sandbox fixture node 中运行；fixture 不注册 Binance data/execution factory。
- 公网 Binance Paper acceptance：[`test001.txt`](test001.txt) 记录了一次历史 `paper-run`，其中 Binance 两条公共 WebSocket 和 Sandbox execution client 已连接，但没有首条行情、instrument readiness、退出码或完整停机证据，因此只算部分观测，不算验收完成。当前复验受本地代理路由阻塞。TASK8 未开始，详见 `paper-acceptance.md`。
- 服务器逐项复验命令、配置、预期证据与结果记录模板见 [`server-validation-runbook.md`](server-validation-runbook.md)。

## 1. 摘要与推荐方案

建议采用**静态、配置驱动、worker 本地组装**方案：外部配置描述运行类型、环境 profile、venue/product、数据订阅、账户绑定和策略/risk profile；配置解析生成不含 secret material 的规范化 `RunSpec`。worker 领取带 generation/fencing token 的任务后重新验证授权上下文与 spec hash，仅在进程内解析 secret references，再由 Nautilus adapter builder 映射为 factory/config，最后交给 Live/Backtest assembler 注册。运行时 build inputs 用 `ValidatedRunPlan` 与单独的 `SecretLease` 表达，二者不组成可序列化或持久化 DTO。

编译期使用静态 registry 和 Cargo feature gates。每个 venue builder 只负责该 venue 的 Nautilus factory/config 映射；Live/Backtest assembler 负责 node 级的 client 注册、routing、strategy 与生命周期。控制面只校验/持久化声明与 secret reference，不创建 Nautilus 对象、不接触明文凭证，也不代理实时行情和订单事件。

已确认的首版范围：Binance USDⓈ-M BTC 的 Paper vertical slice 使用 Binance 公共行情和 Nautilus Sandbox simulated execution。Paper 不读取 execution credentials，不注册交易所 execution adapter，也不向交易所发送订单。Live 下单路径不属于当前实现范围。

## 2. 设计目标与非目标

### 目标

- 每个 RunSpec 定义执行语义（Backtest/Paper/Live）；解析器将空/默认 profile 展开为明确的 profile version，避免部署默认值静默改变策略语义。普通静态 `validate` 仅针对 capability manifest 和显式运行类型，不声称能验证当前环境的 secret 可读、网络可达或账户就绪。
- 同一配置解析流程覆盖 data 与 execution clients，做到 fail-fast、错误定位、可审计和可复现。
- 按 Nautilus Rust public API 构造客户端，不在 MountainSea 重写交易所协议、DataEngine、ExecutionEngine 或模拟撮合。
- 清晰隔离 `paper` 与 `live` 的 client、secret、网络权限及 run generation；运行中的 node 不热切换环境或客户端。
- 保持 worker 侧秘密解析与客户端构造边界，任何明文 secret 不进入 `RunSpec`、数据库、普通日志或报告。
- 允许同一策略 crate 和策略版本由回测与交易运行复用，环境差异只发生在运行时装配与执行语义。

### 非目标

- 首版实现任意 venue、任意组合的插件市场或运行时动态加载。
- 允许 API/控制面直接创建、持有或调用 Nautilus kernel/client。
- 通过配置文件暴露每一个 Nautilus adapter 字段，或直接把 Nautilus config struct 当产品 schema。
- 首版支持运行时替换 venue、账户、执行 client、Paper/Live profile。
- 自建订单协议、代理传输层或撮合引擎。

## 3. 参考源码的结论

### 3.1 `catalog_capture` 可直接借鉴的模式

`catalog_capture/crates/catalog-capture-cli/src/config/` 将外部 TOML schema、venue 专用解析、默认值、feature gate、重复 ID 校验和有效配置分层；`resolve_config` 生成 typed `EffectiveConfig`，验证配置后 runner 才组装 Nautilus 对象。runner 针对 `VenueRuntimeConfig` 做静态 match，逐一构造 venue factory/config，再调用 `LiveNodeBuilder::add_data_client`。凭证由独立的 credentials adapter 从环境或运行时来源取得，不打印秘密。

值得沿用：

1. 原始 schema 与 runtime typed enum 分开，避免 runner 到处处理字符串。
2. unknown/非法选项在启动前失败，错误包含配置路径、venue/client ID 和字段。
3. feature 不存在时给出要求启用的 Cargo feature，而不是运行到 builder 才失败。
4. client ID 显式并验证唯一；多 client/多产品的 route 在组装前检查。
5. provider 只加载运行 spec 所需 instrument；必要时保留 venue 默认 refresh 行为。
6. factory/config 的构造放在 Nautilus integration 边界，runner 只做环境级组合。

`catalog_capture` 主要生产实现的是 data client 配置驱动。当前 execution client 主要由 Predict 专用 hosted node/profile 代码和测试驱动，并非一个已经通用化的 data+execution registry。因此，MountainSea 可以复用配置层和组装模式，但执行配置应结合 Nautilus `ExecutionClientFactory`、`ExecutionClientConfig`、reconciliation 及 Sandbox API 单独设计，不应声称 catalog_capture 已提供通用执行客户端框架。

### 3.2 trader 目录的 Nautilus 源码观察

本机可见 `nautilus_trader_quantity_commission` checkout，当前 revision 为 `c448352963`。它提供 Binance `BinanceDataClientConfig`、`BinanceExecutionClientConfig` 以及 `LiveNodeBuilder::add_data_client`、`add_exec_client`、`add_simulated_exec_client` 等 Rust API。配置字段远多于 MountainSea 产品需要暴露的字段，且包含 secret 值、底层传输和 venue 特定细节。因此 MountainSea 应提供自己的稳定、窄 schema，由 adapter builder 显式映射，不应序列化 Nautilus config 作为持久化产品 API。

此源码 revision 是本机观察结果，不应自动视为 MountainSea 固定依赖版本。实施前需确定 MountainSea 实际使用的 Nautilus URL、分支和 SHA，并在该 SHA 上核对 struct 字段、factory 构造函数、feature、LiveNode API、Sandbox API、routing 和 reconciliation 语义。

### 3.3 独立审查结论

审查后保留“配置驱动 + 编译期静态 adapter + worker 本地构建”的总体方向，但建议对原设计做以下收敛和修正：

1. **运行计划与凭证分型。** RunSpec 可以持有受控的 secret reference（它是授权敏感元数据，但不是 secret material）；worker 只把解析出的短生命周期 `SecretLease` 作为独立、不可序列化参数传入 builder。运行时 build inputs 用 `ValidatedRunPlan` 与单独的 `SecretLease` 表达，不组合成可序列化或持久化 DTO。
2. **把静态校验与运行时 preflight 分开。** `validate` 命令只做 schema、feature、组合、routing 和公开 instrument metadata 可验证的检查，不应为了“验证配置”而读取 secret、联网或产生交易副作用。worker start 前另做带 deadline 的 secret authorization/resolve、adapter config validation、连接和 readiness 检查。
3. **不预先抽象通用 builder trait/registry 框架。** 首版优先使用 `VenueDataSpec`/`VenueExecutionSpec` enum 和 feature-gated `match`，由窄的 per-venue mapping 函数返回 Nautilus typed factory/config；只有第二个真实 adapter 显示重复结构且存在替换/测试收益时再引入 trait。避免接口比实际 adapter 多态更复杂。
4. **分开声明 client ID、venue route 和账户身份。** 配置的稳定 client ID 用于注册/诊断；Instrument/venue routing 决定 data 命令目标；account binding 是独立授权实体，并在 worker 内映射至 Nautilus AccountId。不要把 `account_ref` 当作 Nautilus AccountId，也不要假设数据 client ID 与 execution client ID 相同。
5. **能力矩阵不得重复硬编码。** 最小实现可由 feature-gated adapter enum/builder match 导出 `compiled_capabilities()` 清单，validate/help 与 node assembler 读取同一能力来源；避免再维护一份可漂移的 venue 配置表。具体 venue/product 操作支持仍由 builder validate 并以锁定 revision 测试为准。
6. **配置文件与产品 API 不应强行共用同一序列化 DTO。** 可共用领域 `RunSpec` 语义，但本地 TOML、控制面 API DTO 和 worker command 都是有版本边界的输入/传输层，经显式映射得到 RunSpec；worker command 只带必要、owned、generation-fenced 数据。
7. **首版把 data+execution 组合进一步收窄为一条可测 vertical slice。** 先完成 Paper 的真实行情 + Sandbox execution；只有 API spike 和 Paper 安全验收通过后再加 live execution adapter/order path。不能把“支持 live profile”描述成第一阶段已可运行的能力。

## 4. 方案比较

| 方案 | 描述 | 优点 | 风险/代价 |
|---|---|---|---|
| A. worker 内静态 registry + per-venue builders（已确认） | TOML/JSON -> typed spec -> feature-gated builder enum -> Nautilus factory/config -> node | 符合 Rust/Nautilus 静态 factory 模型；清楚控制依赖；易测试与审计；配置不绑定 Nautilus 类型 | 新 venue 需新增 builder、feature、测试和 schema 映射 |
| B. 通用动态插件/字符串工厂 registry | 运行时从名称发现 adapter 插件 | 看似便于扩展 | Nautilus client factories 和 config 由 Cargo features 静态编译；动态插件需额外定义 ABI/版本/安全协议，且不能替代 Nautilus 的静态 Rust 类型边界，首版无实际收益 |
| C. RunSpec 直接内嵌 Nautilus config JSON | 配置 parser 反序列化为 Nautilus config | 初期代码量可能较小 | 公共 API 被上游字段/serde 变化绑定；泄漏 secret/config 细节；难做领域校验、迁移与多 venue 统一语义 |

**已确认采用方案 A。** 配置驱动意味着配置选择已编译进 binary 的 adapter，不是运行时热插拔；首版用 feature-gated enum + `match` 分派，不引入通用动态插件框架或预先抽象的 builder trait。新 adapter 需随 binary 编译，并补齐配置映射、capability 信息和测试。

## 5. 组件与依赖边界

```mermaid
flowchart LR
  File[RunSpec file / API DTO] --> Parse[core config: deserialize + migrate]
  Parse --> Spec[versioned RunSpec, no secret material]
  Spec --> Control[control: authorize + persist + dispatch]
  Control --> Cmd[owned worker command + generation]
  Cmd --> Worker[worker supervisor]
  Worker --> Resolve[resolve secret references locally]
  Spec --> Resolve
  Resolve --> Check[validate capabilities, profiles, routes]
  Check --> Registry[feature-gated static builder registry]
  Registry --> Data[venue DataClientFactory + Config]
  Registry --> Exec[venue ExecutionClientFactory + Config]
  Registry --> Sim[Sandbox simulated execution config]
  Data --> Node[LiveNode / Backtest assembler]
  Exec --> Node
  Sim --> Node
  Node --> N[Nautilus engines and strategy]
```

- `core`：稳定领域类型和 RunSpec，不依赖 Nautilus、数据库或网络框架。
- `control`：请求授权、RunSpec 版本/hash、generation、命令 outbox、secret reference 的授权校验；没有 secret material 和 Nautilus types。
- `worker`：领取 command，验证 generation/hash，解析 secret references，构造运行时，管理信号/生命周期，汇报 readiness/error。
- `nautilus`：venue-specific data/execution builders、Nautilus version facade、client routing 和 Live/Backtest node assembly 的 Nautilus 边界。
- `trading`：paper/live profile 的组合规则、账户权限门禁、readiness/reconciliation 和安全停机流程；调用 nautilus facade，不直接解析外部 TOML。
- `backtest`：配置历史 data client/catalog reader 与 simulated execution/fill model，使用同一策略契约；不允许接收 live secret。
- `strategy`：策略 crate，不拥有 venue credential 或 node builder。

第一阶段保持现有 workspace packages；不为 data client、execution client 或每个 venue 新增空壳 package。按已确认架构，细分 builder 先放在 `nautilus` 内部模块。

## 6. 配置模型

### 6.1 配置层次

将信息拆为三个明确阶段和三类不同类型，避免将 user intent、deployment secret 和上游 adapter struct 混在一起：

1. **输入 DTO**：本地配置文件首版采用 TOML；控制面 API 请求/响应与 control-to-worker command 各自使用版本化 DTO（至少显式带 schema/protocol version），不把 TOML 文件原样当作 RPC 消息。每种输入 DTO 均有自己的版本迁移/兼容规则，并通过显式 mapping 转换为同一领域 `RunSpec`。因此，本地 TOML schema 可为运维体验演进，worker wire DTO 可为服务兼容性演进，二者不得直接耦合；worker command 只承载执行所需的最小字段、RunSpec hash、generation/fencing token 与授权引用。
2. **不可变 `RunSpec`（可持久、可散列）**：策略、venue/product、profile、数据订阅、execution mode、逻辑 account binding、risk profile、配置版本。可包含授权敏感的 opaque secret reference，但不得包含 credential material、provider URI、proxy credential 或 Nautilus config。RunSpec hash 对规范化的非秘密字段计算；secret reference 的标识/版本是否纳入审计 hash 必须明确，建议纳入稳定 opaque reference/version，而不是 secret value。
3. **worker build inputs（进程内、不可序列化）**：`ValidatedRunPlan` 表示经过 capability/routing 检查的 typed 配置；`SecretLease` 或窄 credential handle 是独立参数；最终 Nautilus typed config 也只在 builder 到 factory 注册的短生命周期中存在。避免构造一个可被 Debug/serde/clone 的“resolved spec”同时携带明文 secret。

另有部署绑定：secret reference 到 provider URI、worker allowlist、网络 egress policy、profile/account authorization 由部署与控制面管理。控制面仅保存 reference/授权元数据，provider URI 与环境凭证属于 worker deployment binding。secret reference 应与 `trading_profile`、venue、account、权限 scope、rotation/version metadata 绑定；具体 Secret Provider 由 worker adapter 决定。

### 6.2 TOML 示意

以下仅表达配置边界，不是已锁定的 schema，也不承诺特定字段当前已存在：

```toml
schema_version = 1
run_id = "example-btc-paper"
trading_profile = "paper" # paper | live；backtest 使用独立 run kind

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"
parameters = { instrument_id = "BTCUSDT-PERP.BINANCE" }

[[clients.data]]
id = "binance-usdm-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "trades"]
# public stream 不需要凭证；认证 transport 才配置单独的 credential_ref

[clients.execution]
mode = "sandbox" # paper: sandbox; live: venue
venue = "binance"
product = "usd_m"
account_binding = "paper:btc-sim" # 逻辑账户绑定，不是 Nautilus AccountId
# Paper profile 不接受 venue execution credential_ref

[risk]
profile = "paper-conservative"
```

示意中的 Binance InstrumentId 必须按目标 Nautilus revision 的 instrument provider definitions 核实；不能根据 symbol 习惯猜测。Paper 的 `trading_profile=paper` 不等于 `nautilus_environment=Sandbox`：既有决策要求 LiveNode 使用实时行情并接入 Sandbox simulated execution client，RunSpec 必须分别表达产品级 profile 与 Nautilus 实际 node environment。

已确认的凭证策略：公共行情默认允许匿名访问；只有所选 Nautilus adapter/transport 明确要求认证时，才配置该 data client 独立的 secret reference。Data credential 与 execution credential 分开授权、解析和审计，不因同 venue 或同账户而隐式共享。

### 6.3 Data client 配置字段组

- `id`：MountainSea 稳定、显式且唯一的 client ID，用于 Nautilus 注册名、日志和诊断；不是 venue、InstrumentId 或 account ID。
- `venue`、`product`、`environment`：由 schema enum/venue product 类型解析，不使用任意字符串下传。
- `market_data_profile`：公共/认证 transport 的产品级选择（仅在 adapter 支持多个 transport 时出现）。
- `instrument selectors`、`subscriptions`：规范化 InstrumentId、数据 family、必要 provider options。
- `credential_ref`：可选 secret reference，不含 secret。
- `transport profile`：普通 RunSpec 只引用经管理员 allowlist 的 profile 名称；endpoint/proxy/TLS/retry 细节由 worker 部署绑定提供。只有公开、非敏感且用户确实需要的 transport 选择才进入 RunSpec。
- `provider policy`：目标 instruments 或明确 load-all；刷新间隔由受控 profile/default 提供。

### 6.4 Execution client 配置字段组

- `id`：稳定、显式且唯一的 execution client ID，用于 Nautilus 注册和诊断；不充当账户主键。
- `mode`：`sandbox` 或 `venue`；与顶层 `trading_profile` 组合后需有唯一合法解释。
- `venue`、`product`、`environment` 和逻辑 `account_binding`：账户/交易环境不可由 data client 隐式继承；worker 将授权后的 binding 映射为 Nautilus AccountId。
- `credential_ref`：只允许真实 venue execution adapter 使用，paper sandbox 不得解析 live execution credential。
- `position_mode`/OMS type、账户映射、订单能力策略：仅暴露会影响平台语义且经目标 adapter 验证的字段。
- `reconciliation policy`：live execution 启动要求；具体配置映射以 Nautilus/adapter 公共 API 为准。
- `risk_profile`、live arming/approval：平台安全门禁，不直接等同于 Nautilus RiskEngine 字段。

## 7. 加载、解析与构建时序

1. **读取/解析输入**：本地 `validate` 接受明确配置路径；worker start 接受控制面下发的版本化 DTO 和 command generation。限制文件权限/大小，错误包含来源和字段路径。
2. **schema migration**：输入 DTO 显式迁移到当前版本；未知版本/未知字段失败，不静默丢弃安全字段。
3. **映射与规范化**：将 DTO 映射为不可变 `RunSpec`，字符串变 enum/ID/金额类型，应用安全默认值并计算 canonical hash。
4. **纯静态 validation**：不访问 Secret Provider、不联网、不创建 node。检查运行类型、venue/product/environment/subscription、编译进来的 capability manifest、ID 唯一、不支持组合、route 唯一性和基本 data/execution 一致性。validate 命令的成功只表示静态合法，不代表密钥、网络或账户可用。
5. **worker fencing/authorization preflight**：验证 generation、spec hash、live approval、account binding 与 secret reference scope。发现 stale generation 时拒绝构建。
6. **resolve secrets（仅 worker）**：按最小权限与 deadline 获取有生命周期的 credential handle；公共 data client 不因 execution client 存在而自动获得私密凭证。失败在 node 创建前返回。
7. **运行时 capability/config validation**：per-venue builder 校验受支持的 adapter options、credential requirements、provider/instrument mapping 和 routing；可调用 Nautilus config 的纯本地 `validate`，不做 order side effect。
8. **构造 Nautilus configs**：builder 使用 typed spec + 独立 credential handle 构造 adapter-specific config。错误带 `run_id/client_id/field/adapter` 上下文并脱敏。
9. **装配 node**：Data clients 使用 `add_data_client[_with_routing]`；live venue execution 使用 `add_exec_client[_with_routing]`；paper simulated client 使用 Nautilus public simulated registration API（当前 checkout 可见 `add_simulated_exec_client`，固定 SHA 必须再确认）。在 node build/run 之前注册 strategy、risk、routing 和 store config。
10. **readiness**：分别观测 node constructed、data connected、instrument loaded、execution connected、live reconciliation complete、strategy started、first market data。产品 `READY/RUNNING` 按 profile 门禁定义，不以 node 构建成功冒充交易就绪。
11. **运行与退出**：停止先拒绝新订单，再执行经授权的 cancel/flatten policy（如配置），等待节点 disconnect/drain、reconciliation/audit flush；credential lease 在 worker 生命周期结束时释放。

## 8. 校验规则与配置兼容矩阵

| 运行 profile | Data client | Execution client | Credential policy | readiness 要求 |
|---|---|---|---|---|
| Backtest | 历史 catalog/data reader；如需补充实时 client 则不可默认 | Backtest simulated venue/fill model | 不解析交易所 live secret | data snapshot/coverage、engine/strategy 初始化 |
| Paper | 允许真实 public/credentialed live market data，profile 显式限定 | Nautilus Sandbox simulated client | 不解析任何 live execution credential；data secret 如有需要须单独 reference | data connected、instrument loaded、strategy started、首个有效行情（若策略需要） |
| Live | 交易所 data client，instrument/route 与 execution 对齐 | 对应 venue execution client | 必须是 live scope credential，账户白名单、live arm/approval、secret provider authorization | data+execution connected、账户/订单 reconciliation 完成、risk/strategy initialized |

所有 profile 在构建之前拒绝：

- 同一 client ID 冲突或隐式默认路由歧义。
- 选用未编译 adapter feature，或 venue/product/environment 超出 capability manifest / adapter 支持范围。
- live profile 缺少 live execution reference/审批/风险限制；paper profile 尝试注册真实 venue execution client、读取 live secret 或授予 live egress。
- data/execution venue、product、account mapping 或 InstrumentId 无法兼容。
- 映射到 Nautilus 的产品配置无法通过 adapter 自身 validate，或存在不允许的默认值。
- `instrument selector` 不在 provider 可解析范围、重复/不规范 ID，或 subscription 不支持。
- 任意用户 RunSpec 试图直接指定未经 allowlist 的 endpoint/proxy，或携带疑似 secret material。可含认证信息的 transport/endpoint 只来自受控 worker deployment binding。

已确认首版兼容性规则：data 与 execution 必须属于同一 venue 和 product；首版拒绝跨 venue 或跨 product 配置。未来如有明确需求，再以显式 capability matrix、instrument mapping 和独立测试扩展，不通过隐式 routing 支持。

## 9. Builder 与类型边界建议

首版不要求先定义通用 object-safe builder trait。建议以具体 enum 和静态 match 表达已编译能力：

```rust,ignore
enum VenueDataSpec {
    #[cfg(feature = "venue-binance")]
    BinanceUsdm(BinanceDataSpec),
}

enum VenueExecutionSpec {
    #[cfg(feature = "venue-binance")]
    BinanceUsdm(BinanceExecutionSpec),
    Sandbox(SandboxExecutionSpec),
}

fn build_data_client(spec: &ValidatedDataSpec, secrets: &SecretLeases)
    -> Result<BuiltDataClient>;
fn build_execution_client(spec: &ValidatedExecutionSpec, secrets: &SecretLeases)
    -> Result<BuiltExecutionClient>;
```

上面是边界示意，不是最终签名。schema parser 负责 DTO -> domain spec；纯 `validate` 生成 `ValidatedRunPlan`/capability report；worker preflight 独立解析 secret lease；`nautilus` 中 per-venue mapping 函数将 validated typed config 映射为 Nautilus factory/config。只有在第二个真实 adapter 出现重复且 trait 明确减少复杂度时，再抽象共享 builder interface。避免在整个 domain 中添加 `#[cfg(feature = ...)]`：feature-gated Nautilus adapter enum 应尽量留在 `nautilus` integration crate，domain RunSpec 可以是序列化的稳定 venue/product enum/string newtype，feature/capability 检查在边界 crate 执行。

builder 应满足：

- 不持有 node、全局可变配置或运行时 client state；只生产 factory/config/route 描述。
- `supports/validate` 是无副作用的；不连接网络、不验证真实 API credentials，不读取市场数据。
- `ValidatedRunPlan`、factory/config 和 `SecretLease` 均不实现通用 `Serialize`/持久化 API；特别的 adapter config 在必要时禁止 Debug 或使用严格脱敏 Debug。
- Nautilus adapter 的 typed config 对秘密字段应使用 Nautilus 提供的 secret 类型；MountainSea 不额外 clone 成普通 String，也不假设 adapter 的 Debug 已脱敏，需在目标 SHA 验证并避免记录其 Debug 输出。
- Nautilus type 不泄漏到 `core`、`control` 的外部 DTO。
- adapter 的具体默认值显式测试，避免 `..Default::default()` 隐式改变产品行为；可继承安全默认，但将影响复现的非秘密有效参数单独投影到 run metadata。

LiveNode assembler 接收通过校验的 `ValidatedRunPlan` 和已构建 clients，执行 node 级注册；它不解析 TOML、不读取环境变量、不选择 Secret Provider。Worker bootstrap 负责把依赖装配到 builder context。

## 10. 错误、安全与可观测性

### 错误分类

- `ConfigRead/Deserialize/SchemaVersion`
- `DomainValidation`（字段路径、profile、venue/client ID）
- `FeatureUnavailable`（缺 Cargo feature/adapter）
- `CapabilityMismatch`（venue/product/env/transport/operation 不支持）
- `AuthorizationDenied/SecretReferenceUnavailable/SecretScopeMismatch`
- `AdapterConfigInvalid`（Nautilus config validate）
- `ClientRegistrationConflict/RoutingAmbiguous`
- `NodeBuildFailed`
- `ClientConnectionFailed`（DNS/TCP/TLS/auth 等阶段若 adapter 暴露）
- `ReadinessDeadlineExceeded/ReconciliationFailed`
- `ShutdownIncomplete`

错误显示安全字段与来源路径，不显示 credential、签名、完整认证 URL 或 headers。连接阶段日志区分配置构建成功、client 连接、instrument bootstrap、订阅、reconciliation 和数据首达；不要把 Cargo/Git proxy 成功推断为 venue runtime proxy 成功。

### 安全原则

1. Secret reference 与 secret material 分离；secret 只由 worker provider 读取。
2. Paper worker 不挂载 live execution secret，不获得 live order egress；启动校验应从配置、credential scope 与部署权限三方验证。
3. Live start 要求 account allowlist、显式审批/armed 状态、风险限额、generation fencing 和审计记录。
4. 密钥 rotation 不得原地改变当前 run 配置；新 generation/restart 才应用新 version，具体 adapter 是否支持安全重认证需 spike 验证。
5. 只记录 credential presence/reference 的脱敏标识或 version，不能记录 key 值、私钥、signature、signed request。
6. 订单提交失败若结果不确定，先经 execution state/reconciliation 确认，不因重试而重复非幂等下单。

### 可观测性

每个 run/client 记录 `run_id`、generation、client ID、adapter kind、product/environment、profile、配置 schema version/hash、worker image 和 Nautilus SHA。secret 仅记录是否解析成功及 provider reference 的脱敏 ID。Metrics 至少含 build/connection/readiness 阶段耗时、重连、订阅/route 数、last market data time、execution reconciliation、订单拒绝/ack delay 和 shutdown/drain 结果。

## 11. 测试与验收方案

### 纯配置单元测试

- TOML/JSON 合法解析、schema 版本迁移、必填项/default、未知字段拒绝、非法 enum/数值及错误路径。
- RunSpec canonical serialization/hash 对字段顺序稳定；secret material 不可表达或被拒绝；opaque secret reference 的 ID/version hash 规则明确。
- Paper/live/backtest 配置兼容矩阵正反向测试。
- client ID 唯一性、instrument parser、同 venue 多 client routing ambiguity。
- features 关闭时错误明确要求 feature，不产生编译死路或静默忽略。

### Builder 契约测试

- 对目标 Nautilus revision 为 Binance DataClientConfig、ExecutionClientConfig、Sandbox config 建立代表性映射测试；检查 product/environment、provider IDs、account/OMS/reconciliation、transport 和 default policy，检查错误与诊断不暴露 config Debug secret fields。
- 使用 fake credential provider 验证仅 worker builder 请求 reference；控制面/RunSpec 绝不取得 secret bytes；错误/Debug/日志字符串不含 sentinel secret。
- 用 Nautilus factory 注册 node builder，验证重复 client、route 歧义、缺配置和构造错误在 `run()`/连接前失败。
- Fake data/execution factories 记录注册种类和 profile，证明 paper 只注册 simulated exec、live 才注册 venue exec、backtest 不取得 live credentials。

### 集成/API spike

固定 Nautilus SHA 后，建立 Rust-only spike 验证：

- Binance Futures data factory/config 与 execution factory/config 的实际 API、feature、credentials 类型和 `validate`。
- `LiveNodeBuilder` 的 data、execution、simulated execution 注册、client name 与 routing 行为。
- Paper 的真实 data + Sandbox simulated execution 的 strategy/order/fill smoke path，确认没有真实下单 endpoint/secret/egress。
- Live 在可控 sandbox/test environment 中的 credentials、connection、account mapping、reconciliation、拒单与断线恢复；未通过安全门禁前禁止真实账户订单。
- 启停、停止 drain、worker crash/restart、generation fencing 与重复 start/stop command。
- adapter 对 proxy、network timeout、retry、connection error source 的实际支持；不以 config field 存在推断其端到端生效。

验收底线：不依赖 Python；所有运行时 clients 由已版本化配置经静态 builder 构造；控制面无 Nautilus kernel；secret 不进入普通持久化/log；paper/live 构造差异可从测试和 resolved profile 明确观察；所有 unsupported combinations 在连接/下单前失败。

## 12. 分阶段实施建议（待审查）

### 阶段 0：revision/API spike

- 锁定 MountainSea 的 Nautilus checkout URL/SHA 和 feature 方案。
- 用最小 Rust 程序确认 Binance USDⓈ-M data/execution factories、Sandbox simulated factory、LiveNode API、instrument/provider 行为、reconciliation 和 licensing。
- 从真实 adapter/config 中列出 MVP 所需与明确禁止暴露的字段，验证 Paper 不触发 venue order path。

### 阶段 1：核心配置与 Paper wiring

- 定义 `RunSpec`、data/execution profile 和 schema 版本；只支持 Binance USDⓈ-M BTC 指定 instrument，InstrumentId 从实际 provider 核验。
- 完成 parser/typed validation、public-market-data credentials policy、secret-reference port、feature-gated Binance builder。
- 完成 Paper `LiveNode` 真实行情 + Sandbox simulated execution + smoke strategy，及无 live secret/effect 的测试。

### 阶段 2：Live execution

- 增加 Binance execution config mapping、live account binding、secret provider、approval/arming、risk gates、routing、reconciliation 和审计。
- 先在受控交易所 sandbox/test account 做故障注入和订单生命周期验收；转真实账户必须单独审批和执行安全检查清单。

### 阶段 3：多 venue 与扩展 profiles

- 每增加 venue/product，要求同时提供 feature mapping、data/execution capability matrix、配置 migration、builder contract tests 和运行 smoke tests。
- 仅在多个真实消费者/安全生命周期或依赖隔离确有需要时拆新的 Cargo package；不自动扩为插件服务。

## 13. 已确认决策基线

以下七项已由用户逐项确认，作为方案基线：

1. 构建方式采用方案 A：worker 内静态 adapter registry/per-venue builders；首版使用 feature-gated enum + `match`，不引入动态插件或预先抽象 builder trait。
2. 本地配置首版采用 TOML；控制面 API 与 worker command 使用独立版本化 DTO，再映射为领域 RunSpec。
3. 首版完成 Binance USDⓈ-M BTC Paper vertical slice：真实行情 + Nautilus Sandbox simulated execution；通过 API spike 与 Paper 安全验收后再设计/启用 live order path。
4. 公共行情默认允许匿名访问；只有 adapter/transport 明确要求认证时才配置独立 data secret reference，且与 execution credential 分离。
5. 首版 data 与 execution 必须是同 venue、同 product；拒绝跨 venue/product 组合。
6. 使用稳定、显式的 data/execution client ID；`account_binding` 是独立平台账户身份，由 worker adapter 映射到 Nautilus AccountId。
7. Nautilus 依赖：MountainSea 将在 API spike 后单独锁定 upstream/fork URL、精确 SHA 与 Cargo feature 集，并记录来源及验证结果；不自动跟随相邻目录 checkout 或 `catalog_capture` CI pin。

实现前的技术核验仍按阶段 0 执行：这里确认的是依赖治理策略，不是预先批准某个具体 URL/SHA 或 Cargo feature 集。


## 14. 源码参考索引

- `/Volumes/wdata/trader/catalog_capture/crates/catalog-capture-cli/src/config/mod.rs`：`CliConfigFile`、`EffectiveConfig`、`load_config`、`resolve_config`。
- `/Volumes/wdata/trader/catalog_capture/crates/catalog-capture-cli/src/config/venues.rs`：原始 venue schema、feature-gated `VenueRuntimeConfig`、解析/默认值。
- `/Volumes/wdata/trader/catalog_capture/crates/catalog-capture-cli/src/runner.rs`：venue-specific factory/config -> `LiveNodeBuilder::add_data_client`。
- `/Volumes/wdata/trader/catalog_capture/crates/catalog-capture-cli/src/predict_node.rs`：Predict 专用 execution node/profile 组装参考，不视作通用框架。
- `/Volumes/wdata/trader/catalog_capture/crates/catalog-capture-cli/src/credentials.rs`：credential lookup 边界（MountainSea 仍需以 worker-side secret reference 替换/扩展）。
- `/Volumes/wdata/trader/catalog_capture/Cargo.toml`、`crates/catalog-capture-cli/Cargo.toml`、`.github/workflows/ci.yml`：Nautilus path dependency、features 和 CI pin。
- 本机 Nautilus checkout（观察 revision `c448352963`）：`crates/adapters/binance/src/config.rs` 的 Binance data/execution config；`crates/live/src/node/builder.rs` 的 data/exec/simulated client registration API；`crates/adapters/binance/examples/futures/node_exec_tester.rs` 的 native Rust data+execution node wiring。
- MountainSea 已确认基线：`docs/trading-platform-architecture.md` 的配置/orchestrator 边界、paper/live 语义、secret worker-side boundary、Nautilus kernel process isolation 与 stage 0 API spike 要求。

---

**审查范围提示：** 优先审查本文 3.3 节列出的修正、配置/秘密生命周期、Paper/Live 安全约束、首版 venue scope 与 Nautilus revision 策略。用户确认文档前不开始实现计划或改动客户端代码。
