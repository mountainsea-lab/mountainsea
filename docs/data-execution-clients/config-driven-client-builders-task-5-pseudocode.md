# TASK5：Worker SecretLease 与纯静态 validate 伪代码

> 状态：供用户审查。本文是语言中立、Rust-like 的实现过程伪代码，不是可编译 Rust，也不授权直接实施 TASK5。  
> 对应开发计划：[`config-driven-client-builders-implementation-plan.md`](config-driven-client-builders-implementation-plan.md) 的 Task 5。  
> 设计基线：[`config-driven-client-builders.md`](config-driven-client-builders.md)。  
> 前置设计：[`config-driven-client-builders-task-4-pseudocode.md`](config-driven-client-builders-task-4-pseudocode.md)。

## 1. 目标与范围

TASK5 建立两个相互隔离的边界：

1. **运行时 worker secret boundary**：定义 opaque `SecretRef` 的最小授权解析接口和短生命周期 `SecretLease`。只有 worker bootstrap 可以请求 lease；领域 RunSpec、API DTO、worker command、CLI 输出和持久化模型不接收 secret material。
2. **本地纯静态配置验证命令**：实现 `mountainsea-cli validate <path>`，读取 TOML 并调用 core parser/static validator，再按 TASK4 的 compiled capability 来源报告编译能力。该命令不解析 `SecretRef`、不调用 `SecretProvider`、不联网、不构造 Nautilus config/node。

TASK5 为后续 TASK6 提供 worker-local secret port 和静态 CLI 检查能力，但不接入 Nautilus node，不连接行情端点，也不启动策略或订单路径。当前 Paper vertical slice 可以在不配置任何 data credential reference 的情况下验证匿名公开行情配置；如果规格要求 authenticated data secret，静态 validate 仍只验证引用形状/策略一致性，不验证其可访问性。

## 2. 安全与类型边界

```text
Persisted / serializable:
    RunSpec { opaque SecretRef only }
    ApiSubmitRunRequestV1 { opaque credential reference ID only }
    WorkerCommandEnvelopeV1 { opaque authorization refs only }

Worker process memory only:
    SecretProvider port
    SecretLease (non-Serialize, non-Clone, redacted/no Debug)
    Nautilus secret wrapper (only at adapter boundary, later TASK6 wiring)

Static CLI validate:
    TOML -> LocalRunFileV1 -> RunSpec -> static report
    no SecretProvider, SecretLease, network client, Nautilus config, or node
```

强制不变量：

- `SecretRef` 是受控的不透明标识，不是 provider URI、文件路径、API key 或 secret bytes。
- reference 的授权必须绑定调用方/worker identity、用途（data/execution）、profile、venue/account scope 和可选版本/rotation metadata；不得仅凭“同一 venue”推导权限。
- `SecretLease` 只在 worker 进程内短期存在；不得实现通用 `Serialize`、`Deserialize`、`Clone`、`Copy` 或可输出明文的 `Debug`，不得进入事件、日志、错误、RunSpec、worker command 或 CLI report。
- lease 的释放/过期必须可表达；不把 lease 生命周期扩展到 node 外或持久化层。
- TASK5 只为首版 Paper data 认证需求定义最小接口。Paper execution 不获取、不接受 venue execution credential。Live-only secret capability/approval 不在本任务中实现。
- secret resolution 必须发生在任何 Nautilus config/node 构造之前，并受明确 deadline、scope 和最小权限约束。
- SecretProvider failure 返回安全错误类别和 reference 的不可逆/受控诊断标识，不把 provider 原始错误、secret bytes 或 URI 向上传播。

## 3. 伪代码：Worker SecretProvider 与 SecretLease

```text
enum SecretPurpose {
    MarketData { venue: Venue, product: Product },
    // V1 Paper bootstrap 禁止请求 VenueExecution purpose。
}

struct SecretRequest {
    run_id: RunId,
    client_id: ClientId,
    reference: SecretRef,
    purpose: SecretPurpose,
    profile: TradingProfile,
    deadline: MonotonicDeadline,
    authorization_ref: OpaqueAuthorizationRef,
}

trait SecretProvider: Send + Sync {
    // 返回有期限的 worker-only lease，不返回 String/Vec<u8> 给调用者。
    fn resolve(request: SecretRequest) -> Result<SecretLease, SecretError>
}

struct SecretLease { /* private, zeroize-on-drop backing storage */ }

impl SecretLease {
    fn with_secret<T>(&self, use_secret: impl FnOnce(SecretMaterialView) -> T) -> T
    fn expires_at(&self) -> Instant
}

impl Drop for SecretLease {
    fn drop(&mut self) {
        zeroize_backing_storage_if_supported()
    }
}
```

以上 API 是语义草案。Rust 实现需检查当前 toolchain、目标 Nautilus secret wrapper 所需的所有权形式与可用 zeroization 能力，再决定是借用受限 view、受控复制到 Nautilus secret type，还是提供窄 adapter closure。不得为了方便实现一个可公开读取明文的 `as_string()`，也不得假设上游 secret wrapper 会自动 zeroize。

`SecretLease` 建议通过 `with_secret`/adapter callback 在短作用域内消费，避免暴露 Clone 字节或普通 `String`。若目标 Nautilus API 必须取得 owned secret wrapper，应在 `nautilus` boundary 中完成一次明确、可审查的转换，并验证其 Debug/serialization 行为；TASK5 本身不构造 Nautilus config。

## 4. 伪代码：Paper secret scope 与解析策略

```text
function required_secret_requests(spec: RunSpec,
                                  auth: WorkerAuthorizationContext)
    -> Result<List<SecretRequest>>
{
    require(spec.kind == Trading)?
    require(spec.trading_profile == Paper)?
    require(spec.execution.mode == Sandbox)?

    requests = []
    for data_client in spec.data_clients {
        match (data_client.market_data_profile, data_client.credential_ref) {
            (PublicStream, None) => continue,
            (PublicStream, Some(_)) => return PolicyViolation {
                path: "clients.data.credential_ref",
                reason: "public stream does not request a credential in Paper V1",
            },
            (AuthenticatedStream, Some(reference)) => {
                requests.push(SecretRequest {
                    run_id: spec.run_id,
                    client_id: data_client.id,
                    reference,
                    purpose: MarketData(data_client.venue, data_client.product),
                    profile: Paper,
                    deadline: auth.secret_deadline,
                    authorization_ref: auth.reference_for(data_client.id)?,
                })
            }
            (AuthenticatedStream, None) => return MissingCredentialReference { safe_path },
        }
    }

    // Paper execution spec has no credential field and this function must never synthesize one.
    assert not requests.contains_purpose(VenueExecution)
    return requests
}

function resolve_required_secrets(provider, requests)
    -> Result<SecretLeaseSet>
{
    leases = SecretLeaseSet::empty()
    for request in requests {
        lease = provider.resolve(request)?
        require(lease.expires_at > now())?
        leases.insert(request.client_id, lease)
    }
    return leases
}
```

TASK2 当前 V1 static config 规则对 `PublicStream + credential_ref` 拒绝，并要求 `AuthenticatedStream` 有 reference；TASK4 伪代码则建议首个 Binance builder 只支持匿名 public stream。TASK5 的职责是定义 worker secret port 和测试契约，不擅自扩大 TASK4 builder 的 transport 能力。若首版最终只接受 public stream，则 `required_secret_requests` 对 authenticated profile 返回 feature/policy unsupported，SecretProvider port 仍可通过 fake provider 测试，但无需被 Paper runtime 调用。该组合须在 TASK5 实施前由 TASK4 审查结论定稿。

## 5. 伪代码：Worker bootstrap preflight 边界

TASK5 定义 bootstrap 的 secret/error 顺序，但把 generation/hash transport 查询和 Nautilus build/运行接线留给 TASK6。

```text
function paper_secret_preflight(command: WorkerCommandEnvelopeV1,
                                current_fence: RunFence,
                                authorization: WorkerAuthorizationContext,
                                provider: SecretProvider)
    -> Result<PaperPreflight>
{
    // fencing 在任何 secret lookup 前执行，避免 stale command 触发 provider side effect。
    require(command.protocol_version is supported)?
    require(command.expires_at > now())?
    require(command.generation == current_fence.generation, StaleGeneration)?
    require(command.spec_hash == current_fence.spec_hash, SpecHashMismatch)?

    spec = map_worker_v1_to_domain_runspec(command.command.start_payload)?
    validate_static_domain(spec)?
    require(canonical_spec_hash(spec) == command.spec_hash)?
    require(spec.trading_profile == Paper && spec.execution.mode == Sandbox)?

    requested = required_secret_requests(spec, authorization)?
    leases = resolve_required_secrets(provider, requested)?

    // 防止 lease 到期后继续开始后续构建。实际 build 阶段由 TASK6 再次检查。
    require_all_leases_valid(leases, now())?
    return PaperPreflight { spec, spec_hash: command.spec_hash, leases }
}
```

不得在此实现 node build 或调用任何 Nautilus factory。TASK6 可以消费 `PaperPreflight`，但必须继续满足：

- 在构造 Nautilus config 之前完成所有授权/reference scope/deadline 检查。
- Paper Sandbox builder API 类型上不接受 execution lease。
- 发生 stale generation、hash mismatch、授权拒绝或 secret resolve failure 时，不调用 adapter builder/node builder。
- 错误路径丢弃/释放已经解析的其他 leases；不返回部分可运行 plan。

`PaperPreflight` 是非序列化的进程内类型，不应实现 `Debug`（除非自定义严格 redact）或 `Clone`。测试可检查其中的 lease 数量与 purpose metadata，但不得读取或打印 sentinel 明文。

## 6. 错误模型与脱敏

```text
enum SecretError {
    AuthorizationDenied { safe_reference_id },
    ReferenceNotFound { safe_reference_id },
    ScopeMismatch { safe_reference_id, expected_purpose },
    ProviderUnavailable { retryable: bool },
    DeadlineExceeded,
    LeaseExpired,
    InvalidProviderResponse,
}

enum StaticValidationError {
    ConfigRead { safe_path, kind },
    TomlSyntax { line, column, safe_message },
    UnsupportedSchemaVersion { actual, supported },
    DomainValidation { path, safe_reason },
    FeatureUnavailable { capability, required_feature },
}
```

要求：

- `safe_reference_id` 若可能泄露租户/secret 命名信息，必须使用脱敏/稳定摘要，而不是原始 reference。
- provider 的底层错误不得使用无筛选的 `source.to_string()` 附加到用户可见错误；内部 telemetry 也必须确认不含响应 body、URI query 或 secret bytes。
- parser 错误不得原样回显疑似 secret value。格式错误响应保留行列与字段路径，内容使用安全摘要。
- CLI 错误只说明静态 schema/profile/feature 问题，不显示“凭证有效/无效”或账户 API 状态，因为 CLI validate 不会做此类检查。

## 7. 伪代码：纯静态 CLI `validate`

```text
function main(args) -> ExitCode {
    match parse_cli(args) {
        Validate { config_path } => return run_static_validate(config_path),
        Help => { print_help(); return Success },
        InvalidArgs(error) => { print_safe_cli_error(error); return UsageError },
    }
}

function run_static_validate(path) -> ExitCode {
    text = read_config_with_size_limit(path)
        .map_err(|error| StaticValidationError::ConfigRead {
            safe_path: redact_path_if_needed(path),
            kind: classify_io_error(error),
        })?

    spec = core::config::parse_local_run_file(text)?
    core::config::validate_static(&spec)?

    // 只读取编译期能力。调用必须是纯内存操作，不触及 worker SecretProvider。
    capabilities = mountainsea_nautilus::compiled_capabilities()
    capability_report = validate_requested_capabilities(spec, capabilities)?

    print_success_report {
        run_id: safe(spec.run_id),
        profile: spec.trading_profile,
        data_clients: summarize_ids_and_routes(spec),
        execution: summarize_sandbox_mode(spec),
        capabilities: capability_report,
        notice: "static validation only; credentials, network, accounts and readiness were not checked",
    }
    return Success
}
```

CLI 行为约束：

- 命令形式为 `mountainsea-cli validate <path>`；缺参数、多余参数和未知子命令返回非零 usage exit code。
- 输入文件大小应有合理上限，读取只针对用户明确传入路径；错误不泄露环境变量、home/private mount 路径等不必要信息。
- 解析使用 TASK2 `parse_local_run_file` 的严格 schema/version/unknown-field 语义，并调用静态 validator。不得另写 TOML schema 或复制 domain rules。
- capability 查询走 TASK4 对外提供的只读 `compiled_capabilities()` 接口。接口名字/模块路径待 TASK4 审查实现后固定；若 CLI feature set 不包含 Nautilus adapter，应报告该 binary 编译能力缺失，而不是偷偷打开默认 feature。
- success 输出描述静态合法与当前 binary capability；不得称为 credentials valid、exchange connected、account ready、node ready 或 order safe。
- 不读取 `.env`、环境变量中的 key/secret，不构造 SecretProvider，不请求账户 endpoint，不实例化 Nautilus config/factory/node。
- 若 TOML 包含 opaque reference，正常输出仅显示“configured/reference present”或不输出 reference，不显示原始值。

## 8. 伪代码：测试策略

### 8.1 SecretLease 类型与生命周期

```text
#[test]
function lease_is_not_serializable_cloneable_or_plain_debuggable() {
    assert compile_time_trait_check(SecretLease, not Serialize)
    assert compile_time_trait_check(SecretLease, not Clone)
    assert compile_time_trait_check(SecretLease, not Debug)
}

#[test]
function lease_redacts_material_and_drops_backing_storage() {
    lease = test_lease(SECRET_SENTINEL)
    assert format_safe_diagnostics(lease).does_not_contain(SECRET_SENTINEL)
    drop(lease)
    assert test_zeroize_observer.was_cleared()
}
```

如果实现依赖的底层 secret container 不便做 compile-fail trait assertion，使用 `static_assertions` 等已有/经批准的轻量测试方式，或以编译期 helper trait negative assertions 表达；不得为了测试新增不必要的大型依赖。zeroize 断言只在实际 backing storage 支持并有可观察测试接口时要求，不伪称 Rust drop 能保证物理内存绝对清除。

### 8.2 Fake provider scope/call count

```text
struct FakeSecretProvider {
    calls: Mutex<List<SafeRequestSummary>>,
    response: FakeResponse,
}

impl SecretProvider for FakeSecretProvider {
    fn resolve(request) -> Result<SecretLease, SecretError> {
        calls.push(redacted_summary(request))
        assert request.deadline is bounded
        assert request.authorization_ref is present
        assert request.purpose is MarketData
        return response.into_test_lease(SECRET_SENTINEL)
    }
}

#[test]
function anonymous_paper_run_never_calls_secret_provider() {
    preflight = paper_secret_preflight(public_paper_command(), fake_provider)
    assert fake_provider.call_count == 0
    assert preflight.lease_count == 0
}

#[test]
function paper_execution_never_requests_venue_execution_secret() {
    result = required_secret_requests(paper_spec_with_public_data(), auth)
    assert result.all_purposes_are(MarketData)
    assert not fake_provider.calls.any(VenueExecution)
}

#[test]
function provider_failure_prevents_any_builder_or_node_creation() {
    fake_provider.response = ProviderUnavailable
    result = paper_secret_preflight(authenticated_data_command(), fence, auth, fake_provider)
    assert result is Err(SecretError::ProviderUnavailable)
    assert fake_data_builder.calls == 0
    assert fake_sandbox_builder.calls == 0
    assert fake_node_builder.calls == 0
}
```

### 8.3 Serialization/no-secret 契约

```text
#[test]
function persisted_and_wire_types_only_contain_opaque_refs() {
    spec_json = serialize(public_or_authenticated_spec_with_reference())
    command_json = serialize(worker_command_with_authorization_reference())
    assert not spec_json.contains(SECRET_SENTINEL)
    assert not command_json.contains(SECRET_SENTINEL)
    assert not command_json.contains(provider_uri_sentinel)
}

#[test]
function secret_provider_error_does_not_leak_underlying_message() {
    fake_provider.response = Error("failed at https://user:password@host/?token=SENTINEL")
    rendered = render_safe_error(resolve_request())
    assert not rendered.contains("password")
    assert not rendered.contains("token=SENTINEL")
}
```

### 8.4 CLI 静态副作用边界

```text
#[test]
function cli_validate_parses_and_checks_capabilities_without_provider_or_network() {
    result = run_cli_validate(valid_public_paper_fixture())
    assert result.exit_code == Success
    assert fake_provider.call_count == 0
    assert network_probe.call_count == 0
    assert fake_node_builder.calls == 0
    assert result.stdout.contains("static validation only")
}

#[test]
function cli_validate_reports_missing_compiled_capability() {
    result = run_cli_validate_with_capabilities(valid_fixture, CapabilitySet::empty())
    assert result.exit_code != Success
    assert result.stderr.contains("required feature")
    assert fake_provider.call_count == 0
}

#[test]
function cli_validate_rejects_unknown_schema_and_fields_without_secret_echo() {
    result = run_cli_validate(malformed_fixture_with_sentinel())
    assert result.exit_code != Success
    assert result.stderr.contains(safe_field_path_or_line_column)
    assert not result.stderr.contains(SECRET_SENTINEL)
}
```

`run_cli_validate_with_capabilities` 仅是测试注入点；生产 CLI 仍读取真实 compile-time capability manifest。禁止测试为了省事 mock 掉 parser/static validator 主流程。

## 9. 实施顺序与验收命令

1. **先写 worker secret boundary tests**：FakeProvider call count、Paper purpose allowlist、resolve failure 时 builder 未被触发、lease 不可序列化/克隆/打印。
2. **定义 lease/provider/error 接口**：明确 byte ownership、deadline、scope、redaction、drop/zeroize 能力；接口不提供公开明文 getter。
3. **实现 Paper-only request planner**：从 `RunSpec` 与授权 context 生成最小 data secret requests；execution credential 不可表达/不可请求。
4. **实现纯静态 CLI tests**：CLI 成功/失败、未知字段/版本、缺 feature、无 provider/network/node side effects。
5. **实现 CLI `validate`**：重用 core parser/static validator，读取 TASK4 capability manifest，输出静态结果与限制声明。
6. **检查依赖方向**：CLI 可依赖 core 与只读 capability API；core 不依赖 worker/CLI/Nautilus；worker 不把 lease 放进 control DTO。
7. **运行目标测试**：`cargo test -p mountainsea-worker -p mountainsea-cli`；必要时分别运行具体 integration test target。TASK4 feature matrix 由 TASK4 验收命令单独覆盖。
8. **运行安全静态检查**：format、Clippy 对受影响 packages、`git diff --check`；用 sentinel 搜索测试输出和错误投影，确认无泄漏。

## 10. TASK5 验收标准

- `SecretRef` 仍只是 opaque metadata；secret material 只能在 worker lease/adapter 短作用域内存在。
- `SecretLease` 无通用 Serialize/Clone/明文 Debug；生命周期与到期检查明确，释放路径受测且不声称不可验证的内存保证。
- provider 请求按 worker authorization context、client、用途、profile、venue/product/account scope 和 deadline 收窄；Paper request planner 不产生任何 venue execution secret 请求。
- provider failure、scope mismatch、过期或 stale fence 均在 Nautilus config/node builder 之前失败；部分成功取得的 lease 在失败路径释放。
- CLI `validate <path>` 只做文件读取、严格 parse、domain static validation 和 compiled capability 检查；不初始化 SecretProvider、不读取环境 secret、不联网、不创建 Nautilus config/node。
- CLI 输出清楚声明静态检查不证明凭证、网络、账户或 readiness 可用；错误有字段位置且不回显疑似 secret。
- Fake provider、fake builder、network probe 断言关键副作用次数；匿名 Paper fixture 的 provider 调用数必须为 0。
- `cargo test -p mountainsea-worker -p mountainsea-cli` 通过；相关格式、Clippy 与 diff 检查通过。

## 11. 待审查问题

请逐项标注“通过 / 修改后通过 / 需要重新设计”：

1. TASK5 是否只定义 Paper data credential lease，不定义或实现 Live execution credential capability？
2. 是否认可 `SecretLease` 不提供普通 `String` getter，优先用短作用域 callback/受控 adapter conversion？如果当前 Nautilus secret wrapper 强制 owned bytes，应由 TASK4/TASK6 明确转换点并审查 Debug/zeroize 行为。
3. 对当前首版 anonymous Binance public data，是否要求 FakeProvider 调用次数严格为 0；authenticated data profile 是否在 TASK4 实现确认前保持静态拒绝？
4. CLI capability check 是否直接依赖 TASK4 对外暴露的 compiled manifest；如果 CLI binary 不包含对应 feature，则返回 feature unavailable，而不隐式启用 feature？
5. `SecretLease` drop/zeroize 的验收应要求哪些可验证性质，避免把普通 allocator/drop 误述成物理内存安全保证？
6. worker fencing 查询和 idempotent node creation 属 TASK6；TASK5 bootstrap 伪代码只规定 secret resolution 前必须通过 fence/check，这个边界是否清晰？

---

## 审查记录

| 任务 | 用户状态 | 结论 |
|---|---|---|
| TASK5 worker SecretLease 与静态 CLI validate | 用户确认实施 | 已实现并验证；仅 Paper market-data lease planning/preflight 与静态 validate；authenticated data 仅存在 worker port，无 TASK4 Binance authenticated adapter wiring。 |
