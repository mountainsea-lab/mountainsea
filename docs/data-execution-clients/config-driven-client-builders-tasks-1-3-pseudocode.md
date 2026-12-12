# TASK1–TASK3 伪代码实现草案

> 状态：供用户逐项审查。本文是语言中立的伪代码与数据流说明，不是可编译 Rust，也不授权直接实现。  
> 对应开发计划：[`config-driven-client-builders-implementation-plan.md`](config-driven-client-builders-implementation-plan.md)  
> 设计基线：[`config-driven-client-builders.md`](config-driven-client-builders.md)

## 审查顺序

请依次审查 TASK1、TASK2、TASK3。每个任务单独标记为“通过 / 修改后通过 / 需要重新设计”。后续任务依赖前序任务的输出，尤其 TASK1 的 Nautilus URL/SHA/API 结论不得预先假定。

## 共同设计约束

- 所有代码块均为伪代码，用 Rust-like notation 表达数据所有权和错误路径，但不承诺具体 Rust type/API 名称。
- 配置解析、领域 RunSpec、API DTO、worker command DTO、Nautilus config 是不同边界类型，禁止相互直接复用。
- RunSpec 可以包含 opaque secret reference，不包含 secret material、provider URI 或 Nautilus config。
- 静态 validate 不访问 Secret Provider、不联网、不创建 Nautilus node、不产生订单副作用。
- Paper 首版只注册真实行情 data client 与 Sandbox simulated execution；不构造或注册 venue execution client，不读取 live execution credentials。
- 首版 data/execution 必须是同 venue、同 product。client ID、InstrumentId、account binding 是不同概念。
- 实际 Nautilus adapter/factory/config API 仅在 TASK1 固定并核验的 URL/full SHA/features 下确定。

---

# TASK1：Nautilus revision 锁定与 Rust-only API spike

## 目标

以一个最小 Rust-only spike 判断已选定的 Nautilus revision 能否实现 Paper vertical slice，并输出可复核的依赖锁定记录。TASK1 的成功不是“当前目录恰好能编译”，而是源码来源、full SHA、Cargo features、public API、license 和无 live order path 证据均明确。

## 输入

```text
CandidateSource = {
    upstream_or_fork_url,
    candidate_revision,
    candidate_features,
    evidence_source // local checkout, candidate branch, CI pin, etc.
}

SpikeTarget = {
    binance_usdm_data_config,
    sandbox_simulated_execution_config,
    live_node_public_builder_api,
    rust_only_build
}
```

候选列表允许包含本机 Nautilus checkout 和 `catalog_capture` CI pin，但两者只是证据来源。不能在没有用户确认/项目依赖审查的情况下自动选择任一候选作为 MountainSea pin。

## 伪代码：revision 调研与候选验证

```text
function inspect_candidate(candidate): Result<RevisionEvidence> {
    source = checkout_read_only(candidate.url, candidate.revision)
    full_sha = source.resolve_commit(candidate.revision)

    manifests = read_manifests(
        source.binance_adapter_manifest,
        source.sandbox_adapter_manifest,
        source.live_manifest,
        source.workspace_manifest
    )

    api_symbols = inspect_rust_public_api(
        BinanceDataClientFactory,
        BinanceDataClientConfig,
        SandboxExecutionClientFactory,
        SandboxExecutionClientConfig,
        LiveNodeBuilder.add_data_client,
        LiveNodeBuilder.add_simulated_exec_client
    )

    license = inspect_licenses_and_required_notices(source)
    return RevisionEvidence(full_sha, manifests.features, api_symbols, license)
}
```

## 伪代码：Rust-only build spike

```text
function typecheck_paper_spike(evidence): Result<SpikeBuildResult> {
    assert evidence.full_sha is immutable
    assert feature_set excludes PythonBindings
    assert feature_set includes BinanceUsdmData
    assert feature_set includes SandboxSimulatedExecution
    assert feature_set excludes BinanceVenueExecution

    data_config = construct_public_binance_usdm_data_config(
        environment = LiveMarketData,
        product = Usdm,
        instruments = [instrument_id_from_provider_fixture],
        credentials = None // only if the selected transport permits anonymous public data
    )
    data_config.validate_without_network()? 

    simulated_exec_config = construct_sandbox_config(
        account_mapping = PaperAccountFixture,
        fill_model = ExplicitPaperDefaults
    )

    node_builder = LiveNodeBuilder::new(trader_id_fixture, Environment::Live)
        .add_data_client(stable_data_client_id, BinanceDataFactory, data_config)?
        .add_simulated_exec_client(stable_paper_client_id,
                                   SandboxFactory,
                                   simulated_exec_config)?
        .add_strategy(SmokeStrategyFixture)?

    // Type-check/build only. Do not call node.run() against a real venue.
    compile_and_link(node_builder)
}
```

> `LiveNodeBuilder` method signatures、Sandbox factory config 类型、feature 名称和 InstrumentId 都是待 TASK1 从锁定 revision 验证的符号。伪代码故意不填未经核验的真实方法参数。

## 伪代码：Paper 订单路径与安全检查

```text
function prove_paper_order_path(source, feature_set): Result<PaperSafetyEvidence> {
    assert not feature_set.contains(BinanceVenueExecution)
    assert source.graph.contains(SandboxSimulatedExecutionFactory)
    assert source.graph.does_not_register(BinanceExecutionClientFactory)

    order_path = trace_public_source_from(
        strategy_order_command,
        execution_engine_dispatch,
        sandbox_client_or_matching_engine
    )

    assert order_path.terminal_component == LocalSandboxMatchingEngine
    assert order_path.has_no_call_to(VenueOrderEndpoint)
    assert paper_bootstrap.does_not_request(LiveExecutionSecretRef)
    assert paper_deployment_policy.denies(LiveOrderEgress)

    return evidence_with_source_locations(order_path, feature_graph)
}
```

如果无法从 source/API/feature graph 证明 order path 留在 Sandbox，或 Paper feature set 间接拉入真实 Binance execution client，spike 必须失败并阻塞 TASK2 之后的 runtime wiring。不能用“配置上写 paper”作为网络隔离证据。

## 输出文档结构

```text
NautilusApiSpikeRecord {
    repository_url,
    full_commit_sha,
    license_and_notice_summary,
    exact_cargo_feature_set,
    verified_rust_symbols,
    minimal_build_command,
    paper_order_path_evidence,
    canonical_instrument_id_evidence,
    unsupported_or_unknown_api,
    decision: Accepted | Rejected | Blocked
}
```

MountainSea dependency URL/full SHA/features 只有在 API spike 和 license/source review 通过后记录为项目 pin。构建命令须以实际 workspace 和实际 feature 名为准。

## TASK1 审查重点

1. 是否要求 spike 只做 typecheck/link，不连接真实 Binance？建议是。
2. Paper 安全路径是否需要 source-level order-path 证据和 feature graph 双重证明？建议是。
3. 哪些 spike 输出必须纳入版本控制？建议保存 full SHA、features、license 结论和代码引用路径；临时 API 验证代码可在验证后移除，避免维护第二套 client 实现。

---

# TASK2：RunSpec 与本地 TOML 输入 DTO

## 目标

把本地 TOML 显式解析为稳定、可验证、可散列的领域 RunSpec。TOML 只负责本地 operator input；它不是 worker RPC schema，也不直接包含 Nautilus config。

## 核心类型草案

```text
type SchemaVersion = Integer

enum RunKind {
    Backtest,
    Trading { profile: TradingProfile }
}

enum TradingProfile { Paper, Live }

newtype RunId(String)
newtype StrategyKey(String)
newtype ClientId(String)
newtype AccountBinding(String)
newtype InstrumentId(String)
newtype SecretRef(OpaqueString)

enum Venue { Binance }
enum Product { Usdm }
enum DataEnvironment { Live }
enum DataSubscription { Quotes, Trades }
enum MarketDataProfile { PublicStream, AuthenticatedStream }
enum ExecutionMode { Sandbox }

struct StrategyRef {
    key: StrategyKey,
    version: String
}

struct DataClientSpec {
    id: ClientId,
    venue: Venue,
    product: Product,
    environment: DataEnvironment,
    market_data_profile: MarketDataProfile,
    instruments: NonEmptyList<InstrumentId>,
    subscriptions: NonEmptySet<DataSubscription>,
    credential_ref: Optional<SecretRef>
}

struct PaperExecutionSpec {
    id: ClientId,
    venue: Venue,
    product: Product,
    account_binding: AccountBinding,
    mode: ExecutionMode // Sandbox only in the first vertical slice
}

struct RunSpec {
    schema_version: SchemaVersion,
    run_id: RunId,
    kind: RunKind,
    strategy: StrategyRef,
    data_clients: NonEmptyList<DataClientSpec>,
    execution: PaperExecutionSpec,
    risk_profile: String,
    secret_reference_versions: Set<OpaqueReferenceVersion>
}
```

`RunSpec` 的 serializable domain type 可以承载受控 `SecretRef`，但没有 credential bytes、provider URI、proxy credential 或任何 Nautilus config。`SecretLease`、已构造 factory/config 和运行中的 Nautilus client 不属于本类型。

## 本地 TOML input DTO 草案

```text
struct LocalRunFileV1 {
    schema_version: Integer,
    run_id: String,
    trading_profile: String,
    strategy: StrategyFileV1,
    clients: ClientsFileV1,
    risk: RiskFileV1
}

struct DataClientFileV1 {
    id: String,
    venue: String,
    product: String,
    environment: String,
    market_data_profile: Optional<String> = default("public_stream"),
    instruments: List<String>,
    subscriptions: List<String>,
    credential_ref: Optional<String>
}

struct ExecutionClientFileV1 {
    id: String,
    mode: String,
    venue: String,
    product: String,
    account_binding: String
    // V1 paper schema deliberately has no venue execution credential field.
}
```

示例（InstrumentId 在 TASK1 以 canonical provider definition 核验后替换）：

```toml
schema_version = 1
run_id = "example-btc-paper"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"
parameters = { instrument_id = "<verified-canonical-instrument-id>" }

[clients]
[[clients.data]]
id = "binance-usdm-md"
venue = "binance"
product = "usd_m"
environment = "live"
market_data_profile = "public_stream"
instruments = ["<verified-canonical-instrument-id>"]
subscriptions = ["quotes", "trades"]

[clients.execution]
id = "binance-paper-sim"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc-sim"

[risk]
profile = "paper-conservative"
```

## 伪代码：TOML version dispatch -> domain

```text
function parse_local_run_file(text): Result<RunSpec> {
    raw_header = parse_toml_header(text)?

    match raw_header.schema_version {
        1 => {
            input = deserialize_strict<LocalRunFileV1>(text)?
            validate_no_unknown_fields(input)?
            return map_v1_to_runspec(input)
        }
        unsupported => return Error::UnsupportedSchemaVersion(unsupported)
    }
}

function map_v1_to_runspec(input): Result<RunSpec> {
    profile = parse_enum<TradingProfile>(input.trading_profile)
        .at_path("trading_profile")?

    data_clients = input.clients.data
        .map_with_index(|item, i| map_data_client(item, path("clients.data", i)))?

    execution = map_paper_execution(input.clients.execution)
        .at_path("clients.execution")?

    spec = RunSpec {
        schema_version: CURRENT_RUN_SPEC_VERSION,
        run_id: RunId::parse(input.run_id).at_path("run_id")?,
        kind: RunKind::Trading { profile },
        strategy: map_strategy(input.strategy)?,
        data_clients,
        execution,
        risk_profile: validate_risk_profile_ref(input.risk.profile)?,
        secret_reference_versions: collect_opaque_ref_versions(data_clients, execution)
    }

    validate_static(spec)?
    return spec
}
```

## 伪代码：纯静态 profile validation

```text
function validate_static(spec: RunSpec): Result<()> {
    require_all_client_ids_unique(spec.data_clients, spec.execution.id)?
    require_non_empty_instruments_and_subscriptions(spec.data_clients)?
    require_supported_v1_venue_product(spec.data_clients, spec.execution)?
    require_same_venue_and_product(spec.data_clients, spec.execution)?

    match spec.kind {
        Trading(Paper) => {
            require(spec.execution.mode == Sandbox)
            reject_venue_execution_credential_field_if_present()
            // Do not read or resolve data credential_ref here.
        }
        Trading(Live) => return Error::LiveNotImplementedInV1
        Backtest => return Error::BacktestSchemaNotInPaperV1
    }

    for data in spec.data_clients {
        if data.market_data_profile == PublicStream {
            require(data.credential_ref is None)
        }
        if data.market_data_profile == AuthenticatedStream {
            require(data.credential_ref is Some)
        }
    }

    return Ok
}
```

注意：如果未来某个 public adapter 允许“有凭证的 public stream”，应把 credential policy 定义成 adapter capability，而不是把 `public_stream` 一概禁止 credential。首版 Binance profile 具体规则以 TASK1 固定 revision 核实后收窄。

## 伪代码：canonical RunSpec hash

```text
function canonical_spec_hash(spec: RunSpec): Hash {
    normalized = canonical_encode(
        sort_by_stable_id(spec.data_clients),
        sort_each_set(spec.subscriptions),
        normalize_enum_spellings(spec),
        include_schema_version(spec),
        include_opaque_secret_reference_id_and_version(spec),
        exclude_all_secret_material(spec)
    )
    return sha256(normalized)
}
```

哈希必须只输入规范化 RunSpec 的确定性字段，不含读取后的 secret bytes、secret provider URI、Nautilus config defaults 或临时运行状态。对 RunSpec 的每个字段是否参与 hash 应有单测；opaque secret reference/version 是否纳入 hash 在此草案按“纳入稳定引用及版本、不纳入值”处理，供用户审查。

## TASK2 错误模型草案

```text
enum ConfigError {
    ReadFailure { path, source },
    TomlSyntax { line, column, source },
    UnsupportedSchemaVersion { actual, supported },
    MissingField { path },
    UnknownField { path },
    InvalidValue { path, safe_value_summary },
    DuplicateClientId { id },
    UnsupportedProfileCombination { path, reason },
    CrossVenueOrProduct { data_client_id, execution_client_id },
    LiveProfileUnavailableInV1
}
```

错误必须可定位，但不得回显疑似 credential 的原始值。`validate` 阶段不把网络/secret/provider 故障误报为 schema error。

## TASK2 审查重点

1. 首版 TOML DTO 是否明确限制为 Paper，Live/Backtest 字段是否应在首版直接拒绝？建议明确拒绝，避免未实现路径被配置出来。
2. `RunSpec.schema_version` 与 TOML `schema_version` 是否要相同？建议两者独立，input version 迁移后写入 domain version。
3. secret reference ID/version 是否纳入 canonical spec hash？本稿建议纳入 opaque reference/version，但不纳入 secret material。
4. 每个 run 是否允许多个 data clients？架构支持明确 routes，但首版 Paper 若只需要一个 Binance data client，可 validation 限制为一个，避免提前实现多 client routing。

---

# TASK3：版本化 API/worker DTO 与 RunSpec 映射

## 目标

为 API 请求和 control-to-worker command 定义各自独立的 versioned wire DTO。两种 DTO 可引用同一领域 RunSpec 的语义，但不得直接复用本地 TOML DTO；worker command 只传最少的 owned 数据、spec hash 和 fencing 信息，不含 secret material 或 Nautilus types。

## API submission DTO 草案

```text
struct ApiSubmitRunRequestV1 {
    api_schema_version: 1,
    idempotency_key: OpaqueId,
    requested_run: ApiRunInputV1
}

struct ApiRunInputV1 {
    run_id: String,
    trading_profile: ApiTradingProfile,
    strategy: ApiStrategyRef,
    data_clients: List<ApiDataClientInput>,
    execution: ApiPaperExecutionInput,
    risk_profile: String
}

struct ApiDataClientInput {
    client_id: String,
    venue: ApiVenue,
    product: ApiProduct,
    instruments: List<String>,
    subscriptions: List<ApiSubscription>,
    credential_reference_id: Optional<OpaqueId>
}

struct ApiPaperExecutionInput {
    client_id: String,
    mode: "sandbox",
    venue: ApiVenue,
    product: ApiProduct,
    account_binding_id: OpaqueId
}
```

API DTO 从认证主体/授权服务校验 account binding 和 credential reference 是否可被调用者使用，再映射为 domain RunSpec。明文 secret 由 API DTO schema 完全不可表达；API DTO 不接受 provider URI、API key、Nautilus config JSON 或任意 endpoint。

## Worker command DTO 草案

```text
struct WorkerCommandEnvelopeV1 {
    protocol_version: 1,
    command_id: OpaqueId,
    idempotency_key: OpaqueId,
    run_id: String,
    generation: UnsignedInteger,
    expires_at: Timestamp,
    spec_hash: Sha256,
    command: WorkerCommandV1
}

enum WorkerCommandV1 {
    StartPaperRun { run_spec: WorkerRunSpecV1, authorization_refs: List<OpaqueId> },
    StopRun { stop_policy: WorkerStopPolicyV1 }
}

struct WorkerRunSpecV1 {
    spec_schema_version: 1,
    trading_profile: "paper",
    strategy: WorkerStrategyRefV1,
    data_clients: List<WorkerDataClientV1>,
    execution: WorkerSandboxExecutionV1,
    risk_profile: String
}
```

WorkerRunSpecV1 是 DTO，不是 RunSpec；它不携带 run-time credentials。live command 在 Live 阶段未批准前不定义可执行 variant。`authorization_refs` 只是不透明授权上下文标识，worker 使用它们调用本地配置的授权/secret provider port；不把 secret bytes 放进 command queue。

## 伪代码：API -> RunSpec -> control persistence/outbox

```text
function submit_run(auth_context, request_bytes): Result<AcceptedRun> {
    request = decode<ApiSubmitRunRequestV1>(request_bytes)?
    require(request.api_schema_version is supported)?
    require_idempotency_key(request.idempotency_key)?

    actor = authorize_subject(auth_context)?
    validate_account_bindings(actor, request.requested_run)?
    validate_credential_reference_permissions(actor, request.requested_run)?

    spec = map_api_v1_to_domain_runspec(request.requested_run)?
    validate_static(spec)?
    hash = canonical_spec_hash(spec)

    begin transaction
        existing = lookup_idempotency(actor, request.idempotency_key)
        if existing exists:
            require(existing.spec_hash == hash)?
            return existing.accepted_run

        run = insert_run(spec, hash, generation = 1, state = Queued)
        outbox.insert(WorkerCommandEnvelopeV1 {
            protocol_version: 1,
            command_id: new_id(),
            idempotency_key: request.idempotency_key,
            run_id: run.id,
            generation: run.generation,
            expires_at: command_deadline(),
            spec_hash: hash,
            command: StartPaperRun {
                run_spec: map_spec_to_worker_v1(spec),
                authorization_refs: map_secret_refs_to_opaque_authorization_refs(spec)
            }
        })
    commit transaction

    return AcceptedRun(run.id, run.generation, Queued)
}
```

事务中 API 只写 RunSpec（含 opaque secret reference）和 outbox，不解析 secret material。相同 idempotency key + 相同 spec 返回既有结果；同 key + 不同 spec 返回冲突，不覆盖已有 run。

## 伪代码：worker command decode/fencing -> RunSpec

```text
function receive_worker_command(bytes): Result<WorkerAction> {
    envelope = decode<WorkerCommandEnvelopeV1>(bytes)?
    require(envelope.protocol_version is supported)?
    require(now() < envelope.expires_at)?

    current = control_port.load_run_fence(envelope.run_id)?
    require(envelope.generation == current.generation, StaleGeneration)?
    require(envelope.spec_hash == current.spec_hash, SpecHashMismatch)?

    match envelope.command {
        StartPaperRun { run_spec: wire_spec, authorization_refs } => {
            domain_spec = map_worker_v1_to_domain_runspec(wire_spec)?
            validate_static(domain_spec)?
            require(canonical_spec_hash(domain_spec) == envelope.spec_hash)?
            require(domain_spec.profile == Paper)?
            return WorkerAction::StartPaper {
                run: domain_spec,
                authorization_refs
            }
        }
        StopRun { stop_policy } => return WorkerAction::Stop(stop_policy)
    }
}
```

worker 接受 command 后，在独立 preflight 中根据 `authorization_refs` 和 `SecretRef` 解析必要的 data secret lease。Paper execution builder 类型不接受 live execution lease。处理重复 command 由 `(run_id, generation, command_id/idempotency_key)` 幂等记录决定，不因至少一次投递重复创建 node。

## 伪代码：DTO version 与迁移边界

```text
function decode_api_request(bytes): Result<ApiSubmitRunRequestCurrent> {
    header = decode_version_header(bytes)?
    match header.api_schema_version {
        1 => map_api_v1_to_current(decode_strict<ApiSubmitRunRequestV1>(bytes)?),
        other => Error::UnsupportedApiVersion(other)
    }
}

function decode_worker_command(bytes): Result<WorkerCommandEnvelopeCurrent> {
    header = decode_version_header(bytes)?
    match header.protocol_version {
        1 => map_worker_v1_to_current(decode_strict<WorkerCommandEnvelopeV1>(bytes)?),
        other => Error::UnsupportedWorkerProtocol(other)
    }
}
```

本地 TOML schema migration 由 TASK2 的 `core::config::migration` 负责；API DTO migration 属于 API boundary；worker protocol migration 属于 worker command boundary。三者可映射到同一当前 RunSpec，但不能共享原始 DTO 或把一套版本号强制当作全系统版本号。

## TASK3 审查重点

1. `StartPaperRun` 是否应该是专用 command variant，而不是传入通用 RunSpec 后由 worker 断言 paper？本稿采用显式 Paper command，减少首版误触 live；后续 Live 需新增独立审批过的 variant。
2. `run_spec` 是否随 worker command 完整传输，还是只传不可变 spec URI + hash？本稿采用 owned 最小 DTO，便于 worker 自包含重试；若 spec 体积大再考虑 artifact URI，但仍需 hash 验证。
3. worker 是否必须在线向 control port 查询最新 generation/hash，还是 command envelope 自带由 outbox fencing 的 token 并由 worker 本地 lease 验证？本稿示例使用查询 port，需结合最终 worker/control transport 决定一致性与网络依赖。
4. API DTO 与 worker wire DTO 可否采用同一种 JSON 编码，但仍保持不同 Rust types/schema version？建议可以；格式相同不代表 DTO/演进生命周期相同。

---

## TASK1–TASK3 依赖关系

```text
TASK1: pin evidence + Rust public API + Paper order-path proof
  └─ 通过后才能开始 TASK4 Nautilus client mappings

TASK2: TOML input DTO -> typed RunSpec + pure validation
  └─ 输出被 TASK3 映射；同时为 CLI validate 和 Nautilus builder 提供领域输入

TASK3: API DTO / worker command DTO -> RunSpec mappings + idempotency/fencing contract
  └─ 输出被 worker bootstrap/secret preflight 使用

TASK1、TASK2、TASK3 均通过审查和自动测试后，才进入 TASK4 client config builders。
```

## 本文审查记录

| 任务 | 用户状态 | 审查结论 |
|---|---|---|
| TASK1 Nautilus API spike | 待审查 |  |
| TASK2 RunSpec 与 TOML DTO | 待审查 |  |
| TASK3 API/worker DTO | 待审查 |  |

审查结论由用户逐项确认后再填入；在此之前不把伪代码视为实现契约。
