# TASK4：Capability manifest 与静态 client builder 伪代码

> 状态：供用户审查。本文是语言中立、Rust-like 的实现过程伪代码，不是可编译 Rust，也不授权直接实施 TASK4。  
> 对应开发计划：[`config-driven-client-builders-implementation-plan.md`](config-driven-client-builders-implementation-plan.md) 的 Task 4。  
> 设计基线：[`config-driven-client-builders.md`](config-driven-client-builders.md)。  
> API 证据：[`nautilus-api-spike.md`](nautilus-api-spike.md)，目标 Nautilus sibling checkout SHA 为 `c44835296360074146b048771897d9de09563926`。

## 1. 范围与目标

TASK4 在 MountainSea 的 `nautilus` 边界实现编译期 capability 描述和纯静态客户端配置映射。输入是 TASK2 的领域规格，输出是短生命周期、feature-gated 的 Nautilus factory/config 组合；TASK4 不装配或启动 node，也不解析 TOML、API/worker DTO 或 secret reference。

首个实现切片限定为：

- Binance USD-M 实时行情 data config/factory。
- Paper profile 的 Sandbox simulated execution config/factory。
- 同一 compiled capability 来源驱动 builder 分派和 CLI/validate capability 查询。
- feature 缺失、profile 不兼容、route 不支持和 config 构造错误在 node build 前明确失败。

Backtest node、Live venue execution builder、worker SecretLease 获取、网络连接、Nautilus node 构造/运行和订单处理均不属于 TASK4。

## 2. 已有证据与实现期边界

TASK1 spike 已对当前 sibling checkout 的 API 做 compile-only 核验：

- `BinanceDataClientConfig` 与 `BinanceDataClientFactory` 可构造；USD-M 与 Live data environment 可配置。
- `SandboxExecutionClientConfig` 与 `SandboxExecutionClientFactory` 可构造；Sandbox 配置要求显式账户、venue、starting balance、account/OMS 参数和 fee model。
- `LiveNodeBuilder` 存在 data client 和 simulated execution client 注册 API，但 TASK4 不创建或运行 node。
- canonical instrument fixture 为 `BTCUSDT-PERP.BINANCE`。
- Binance public USD-M data 可匿名访问，示例配置中的 API key/secret 均为 `None`。
- Binance adapter crate 同时包含 data 和 venue execution 实现，当前没有仅保留 data 的 Cargo feature。feature graph 中出现 Binance adapter 不等价于 Paper 注册真实 execution client；Paper 安全边界必须通过本任务的 factory 选择契约及后续 TASK6 实际注册测试验证。

实现时仍需从锁定 checkout 再核对依赖声明、实际 Rust 字段/构造函数、Config validate 方法和 Cargo feature graph。伪代码不把未核验的 Nautilus 符号或字段名当作最终 API。

## 3. 设计约束

1. `core` 不依赖 Nautilus crate，也不出现 Nautilus 类型或 feature cfg。
2. `RunSpec`、本地 TOML DTO、API DTO、worker DTO、Nautilus config 是不同边界类型；TASK4 只接收已校验的 domain spec/plan。
3. capability manifest 必须由实际编译进 binary 的 builder/feature 导出，不能另建独立、手工维护的支持矩阵。
4. 首版使用小型 enum + 静态 `match`。不增加动态插件 registry、字符串工厂发现或预先抽象的通用 builder trait。
5. builder 只做纯本地 mapping/config validation，不联网、不 resolve secret、不构造 node、不产生订单副作用。
6. Paper execution builder 的输入类型不接受 venue execution credential/SecretLease，输出只能是 simulated execution factory/config。
7. 禁止记录 Nautilus config 的未经审查 Debug 输出。错误只包含安全的 run/client/field/adapter 上下文，不回显 credential 或疑似敏感配置值。
8. 无 feature 编译时仍应能构建 `mountainsea-nautilus` 的基础 crate，并能返回明确的 `FeatureUnavailable`，不能依赖运行时死路分支或领域层 cfg。

## 4. 能力与 builder 边界类型

```text
enum Capability {
    Data { venue: Venue, product: Product, environment: DataEnvironment },
    Execution { mode: ExecutionMode },
}

struct CapabilitySet {
    entries: Set<Capability>,
}

enum VenueDataSpec {
    #[cfg(feature = "binance-usdm-data")]
    BinanceUsdm(ValidatedBinanceUsdmData),
}

enum VenueExecutionSpec {
    Sandbox(ValidatedSandboxExecution),
}

struct ValidatedBinanceUsdmData {
    client_id: ClientId,
    instruments: NonEmptyList<InstrumentId>,
    subscriptions: NonEmptySet<DataSubscription>,
    market_data_profile: MarketDataProfile,
    // credential handle 不属于此静态 DTO；运行时凭证接口在后续 worker task 单独设计。
}

struct ValidatedSandboxExecution {
    client_id: ClientId,
    account_binding: AccountBinding,
    venue: Venue,
    product: Product,
    // Sandbox 参数由版本化、显式的 platform defaults/profile 提供。
}

struct BuiltDataClient {
    factory: NautilusDataClientFactory,
    config: NautilusClientConfig,
    client_id: ClientId,
}

struct BuiltSimulatedExecutionClient {
    factory: NautilusSimulatedExecutionFactory,
    config: NautilusClientConfig,
    client_id: ClientId,
}
```

> 上述 `NonEmptyList`、`Validated*`、factory/config union 是伪代码边界，不代表当前仓库已有 Rust 类型。Rust 实现可沿用项目现有错误和拥有类型风格，但必须保持“已校验 spec”与“已构造 Nautilus config”的责任分离。

## 5. 伪代码：compiled capabilities 单一来源

```text
function compiled_capabilities(): CapabilitySet {
    capabilities = empty_set()

    #[cfg(feature = "binance-usdm-data")]
    capabilities.insert(Data {
        venue: Binance,
        product: UsdM,
        environment: Live,
    })

    // Sandbox builder 不依赖 Binance adapter feature。
    capabilities.insert(Execution { mode: Sandbox })

    return CapabilitySet(capabilities)
}

function require_capability(capabilities, requested): Result<()> {
    if capabilities.contains(requested) {
        return Ok
    }

    return Err(FeatureUnavailable {
        capability: requested,
        required_feature: feature_name_for(requested),
    })
}
```

规则：

- feature 声明名必须根据实际 Nautilus dependency feature graph 和 MountainSea feature forwarding 核实；`binance-usdm-data` 在此仅为 MountainSea 侧示意名称。
- capability 构造分支与对应 builder 的编译条件必须一致，避免 manifest 宣称支持但 builder 未编译，或 builder 编译存在但 manifest 漏报。
- `compiled_capabilities()` 是 CLI 静态 validate、builder resolution 和诊断输出唯一读取来源；不得维护第二张 hard-coded capability table。
- Binance crate 同时编译 data/live execution 代码的事实需在能力报告或文档中说明；TASK4 的 capability 是 MountainSea 可用的构造/注册能力，不是 Cargo 依赖里所有上游代码的精确枚举。

## 6. 伪代码：RunSpec 到 validated adapter specs

```text
function validate_and_lower(spec: RunSpec,
                            capabilities: CapabilitySet)
    -> Result<ValidatedRunPlan>
{
    require(spec.schema_version is supported)?
    require(spec.kind == Trading)?
    require(spec.trading_profile == Paper)?
    require(spec.execution.mode == Sandbox)?
    require(spec.data_clients.count == 1)?

    data = spec.data_clients.single()
    require(data.venue == Binance && data.product == UsdM)?
    require(spec.execution.venue == data.venue)?
    require(spec.execution.product == data.product)?
    require(data.environment == Live)?
    require(data.instruments is non_empty)?
    require(data.subscriptions is non_empty)?

    require_capability(capabilities, Data {
        venue: data.venue,
        product: data.product,
        environment: data.environment,
    })?
    require_capability(capabilities, Execution { mode: Sandbox })?

    data_spec = match (data.venue, data.product) {
        (Binance, UsdM) => lower_binance_usdm_data(data)?,
        unsupported => return CapabilityMismatch {
            path: "clients.data",
            safe_summary: unsupported,
        },
    }

    execution_spec = match (spec.trading_profile, spec.execution.mode) {
        (Paper, Sandbox) => lower_sandbox_execution(spec.execution)?,
        unsupported => return UnsupportedProfileCombination {
            path: "clients.execution.mode",
            safe_summary: unsupported,
        },
    }

    return ValidatedRunPlan {
        run_id: spec.run_id,
        spec_hash: canonical_spec_hash(spec),
        profile: Paper,
        data: data_spec,
        execution: execution_spec,
        strategy: spec.strategy,
        risk_profile: spec.risk_profile,
    }
}
```

此处重新验证 domain 约束是因为 `RunSpec` 可由非 TOML 边界构造；不能假设只有 TOML parser 能创建它。该函数不自行复制 TASK2 的规则实现：优先调用/共享 core 的 domain static validation，再补充仅属于 Nautilus 编译能力和 adapter-specific mapping 的检查。具体 API 需在设计审查后根据现有 `core::config::validate_static` 可见性决定。

## 7. 伪代码：Binance USD-M data config mapping

```text
function build_binance_usdm_data(validated: ValidatedBinanceUsdmData)
    -> Result<BuiltDataClient>
{
    require_compiled_feature("<核实后的 MountainSea feature>")?
    require(validated.instruments are canonical provider InstrumentIds)?
    require_all_subscriptions_supported(validated.subscriptions)?

    credentials = match validated.market_data_profile {
        PublicStream => {
            // TASK1 已证明当前目标 revision 的 public USD-M config 可无 key/secret。
            assert validated.static_spec.credential_ref is None
            None
        }
        AuthenticatedStream => {
            // TASK4 不解析 SecretRef。若首版决定支持认证 data transport，必须待 worker
            // SecretLease 类型与传递边界在 TASK5 设计后再扩展此 builder 签名。
            return Err(CapabilityMismatch {
                path: "clients.data.market_data_profile",
                safe_summary: "authenticated transport is not enabled in TASK4",
            })
        }
    }

    config = NautilusBinanceDataConfig {
        product: UsdM,
        environment: Live,
        instruments: validated.instruments,
        api_key: None,
        api_secret: None,
        // 所有会影响连接/复现的其他 config 值显式选择并由测试固定；
        // 实际字段名和默认值以目标 SHA 核验后为准。
    }
    config.validate_locally_without_network()?

    return BuiltDataClient {
        factory: BinanceDataClientFactory::new(),
        config: config.into_client_config(),
        client_id: validated.client_id,
    }
}
```

特别说明：TASK2 当前领域类型允许 `AuthenticatedStream` 与 opaque `credential_ref`，但 TASK5 才定义 worker secret lease。TASK4 不得把 `SecretRef(String)` 当 API key/secret 传给 Nautilus，也不得自行解析环境变量。若设计希望 TASK4 同时支持认证 data client，必须先明确 builder 的非序列化 credential 输入接口与 TASK5 依赖；伪代码默认 TASK4 只实现已验证的匿名 public path。

InstrumentId mapping 使用 provider canonical ID（TASK1 已核实 `BTCUSDT-PERP.BINANCE`），不在 builder 中通过 symbol 猜测、大小写转换或隐式拼接生成 ID。未来需支持更多 instrument 时，需说明 provider lookup 属静态 metadata 还是 worker runtime 网络流程；TASK4 不加入网络 lookup。

## 8. 伪代码：Paper Sandbox execution config mapping

```text
function build_paper_sandbox(validated: ValidatedSandboxExecution)
    -> Result<BuiltSimulatedExecutionClient>
{
    require(validated.profile == Paper)?
    require(validated.mode == Sandbox)?
    require(validated.venue == Binance && validated.product == UsdM)?

    // 本函数签名没有 SecretLease / venue credential 参数。
    sandbox_account = map_authorized_paper_binding_to_sandbox_account(
        validated.account_binding,
        approved_paper_account_profile,
    )?

    config = NautilusSandboxExecutionConfig {
        account_id: sandbox_account,
        venue: Binance,
        starting_balances: explicit_paper_balances,
        account_type: explicit_paper_account_type,
        oms_type: explicit_oms_type,
        fee_model: explicit_fee_model,
        // 具体字段和合法 enum 值按目标 SHA 的 sandbox API 确认。
    }
    config.validate_locally_without_network()?

    return BuiltSimulatedExecutionClient {
        factory: SandboxExecutionClientFactory::new(),
        config: config.into_client_config(),
        client_id: validated.client_id,
    }
}
```

`AccountBinding` 是平台逻辑标识，不能未经授权直接 parse 成 Nautilus `AccountId`。其到 Sandbox account 的映射来自明确的 Paper account profile/defaults。starting balance、account/OMS type、fee model 等会改变模拟结果的值必须显式固定并测试，不依赖不透明 `Default::default()`。

该函数只能返回 simulated execution factory。即使 Binance live execution config/factory 在 spike 中可编译，也不得从此函数创建、返回、注册或隐式 fallback 到 `BinanceExecutionClientFactory`。

## 9. 伪代码：顶层构造分派及错误边界

```text
function build_paper_clients(plan: ValidatedRunPlan)
    -> Result<BuiltPaperClients>
{
    require(plan.profile == Paper)?
    require(plan.data_client_count == 1)?

    data_client = match plan.data {
        #[cfg(feature = "binance-usdm-data")]
        BinanceUsdm(data) => build_binance_usdm_data(data)?,

        #[cfg(not(feature = "binance-usdm-data"))]
        BinanceUsdm(_) => return FeatureUnavailable {
            capability: BinanceUsdmPublicData,
            required_feature: "<核实后的 feature 名>",
        },
    }

    execution_client = match plan.execution {
        Sandbox(execution) => build_paper_sandbox(execution)?,
    }

    assert data_client.client_id != execution_client.client_id
    assert execution_client.factory.kind == SimulatedExecution
    assert no_venue_execution_client_was_constructed()

    return BuiltPaperClients { data_client, execution_client }
}
```

错误类型至少区分：

```text
enum BuilderError {
    FeatureUnavailable { capability, required_feature },
    CapabilityMismatch { path, safe_summary },
    UnsupportedProfileCombination { path, safe_summary },
    InvalidInstrument { client_id, path, safe_summary },
    InvalidAdapterConfig { client_id, adapter, safe_summary },
    AccountBindingUnavailable { client_id },
}
```

错误不携带 config Debug、credential value、provider URI 或原始敏感值。调用边界可以附加 `run_id/client_id`；展示层负责安全格式化。

## 10. 测试过程伪代码

### 10.1 Capability 来源与 feature matrix

```text
#[test]
function paper_build_feature_set_reports_exact_task4_capabilities() {
    caps = compiled_capabilities()
    assert caps.contains(Binance + UsdM + LiveData)
    assert caps.contains(SandboxExecution)
    assert not caps.contains(BinanceVenueExecution)
}

#[test]
function build_without_binance_feature_returns_feature_unavailable() {
    caps = compiled_capabilities_without("<binance data feature>")
    result = resolve_binance_usdm_data(paper_fixture, caps)
    assert result.error == FeatureUnavailable { required_feature: "<feature>" }
}

#[test]
function validate_and_builder_consume_the_same_capability_source() {
    for capability in known_capabilities {
        assert validate_reports(capability) == builder_resolution(capability)
    }
}
```

Feature 列表以 MountainSea 实际 feature graph 命名；正向和负向命令必须在实现时从 Cargo manifest 确认，不能照抄占位字符串。由于上游 Binance crate 混合 data/live implementation，测试的“无 Binance venue execution”指 MountainSea 没有为 Paper 构造或注册 live execution factory，不声称上游 adapter 代码未被链接。

### 10.2 Data config mapping

```text
#[test]
function public_usdm_data_maps_verified_instrument_and_anonymous_credentials() {
    built = build_binance_usdm_data(public_btc_fixture())
    config = inspect_safe_test_projection(built.config)
    assert config.product == UsdM
    assert config.environment == Live
    assert config.instruments == ["BTCUSDT-PERP.BINANCE"]
    assert config.api_key_is_absent
    assert config.api_secret_is_absent
}

#[test]
function unsupported_product_or_subscription_has_field_path() {
    result = lower_data_spec(spot_or_unsupported_subscription_fixture())
    assert result.error.path identifies the invalid field
}
```

### 10.3 Sandbox execution isolation and defaults

```text
#[test]
function paper_execution_maps_explicit_sandbox_defaults() {
    built = build_paper_sandbox(paper_execution_fixture())
    assert built.factory.kind == SimulatedExecution
    assert safe_projection(built.config).account == expected_paper_account
    assert safe_projection(built.config).starting_balances == explicit_fixture_balances
    assert safe_projection(built.config).fee_model == explicit_fixture_fee_model
}

#[test]
function paper_execution_builder_has_no_venue_credential_input_or_factory_output() {
    assert function_signature(build_paper_sandbox) has no SecretLease parameter
    assert result_type(build_paper_sandbox) is BuiltSimulatedExecutionClient
    assert result_type(build_paper_sandbox) is not VenueExecutionClient
}
```

### 10.4 Secret redaction

```text
#[test]
function mapping_errors_and_diagnostics_do_not_leak_sentinel_values() {
    result = map_invalid_fixture_with_sentinel_reference()
    output = format_error_and_safe_debug_projection(result)
    assert not output.contains(secret_sentinel)
    assert not output.contains(provider_uri_sentinel)
}
```

测试不得把真实 secret 放入 fixture。若 TASK4 builder 暂不接收任何 SecretLease，则 sentinel 测试聚焦 domain reference、错误输出和 Nautilus config projection 不出现引用/材料；worker SecretLease 的生命周期测试属于 TASK5。

## 11. 实施步骤与检查点

1. **先写 capability 测试**：正向断言 feature build 的 data/Sandbox 能力；负向 feature build 断言明确 `FeatureUnavailable`。
2. **建立窄的 adapter 内部类型**：定义 feature-gated data enum、Sandbox execution enum、safe error 类型和 built factory/config 容器，不更改 `core::RunSpec`。
3. **实现 spec lowering**：从领域 spec 验证 Paper + Sandbox + Binance USD-M 路径；与 core static validation 复用规则，避免两套 route policy 漂移。
4. **实现 Binance data mapping**：只支持当前已验证 anonymous public path；固定 canonical fixture 与显式 config 参数。真实 Nautilus 字段逐一按 SHA 核验。
5. **实现 Sandbox mapping**：明确 account mapping、starting balance、OMS/account/fee 参数，确认输出为 simulated factory/config。
6. **完成 mapping/redaction tests**：验证默认值、instrument、unsupported inputs、safe errors 和 execution factory 类型。
7. **运行 feature matrix**：`no-default-features + paper feature set` 和 `no-default-features` 两条路径分别 check/test；确切命令按实际 Cargo feature 声明确定。
8. **审查依赖树**：确认不启用 Python/examples；记录 Binance adapter 混合 data/live 源码的限制，不把依赖树存在误报成 Paper 已注册 live client。

## 12. TASK4 验收标准

TASK4 只有满足以下条件才算完成：

- `compiled_capabilities()` 来自实际编译 builder 分支；CLI/validator 与 builder resolution 共用它。
- Paper data mapping 对应已锁定 SHA 的 Binance USD-M Live data config/factory，使用 canonical instrument，不需要匿名 public data 凭证。
- Paper execution mapping 对应 Sandbox simulated config/factory，显式固定影响模拟语义的参数，不构造 venue execution factory。
- unsupported product/subscription/profile、缺 feature、非法 account mapping 都在 node build 前失败，错误路径清晰且安全脱敏。
- builder 和 config validate 没有网络、secret lookup、node build/run 或订单副作用。
- feature 开/关矩阵通过；Python 和 examples features 未启用。
- 正确记录 Nautilus adapter crate 含 live execution 实现、但 Paper factory mapping 不注册 live execution 的事实和后续 TASK6 安全测试要求。

## 13. 设计审查问题

请审查并逐项标注“通过 / 修改后通过 / 需要重新设计”：

1. TASK4 是否只实现匿名 public Binance USD-M data；`AuthenticatedStream + SecretRef` 是否明确推迟到 TASK5 定义 worker-local SecretLease 后再接入 builder？
2. `compiled_capabilities()` 是否作为 `mountainsea-nautilus` 唯一能力来源，并供 CLI/static validation 查询？
3. Sandbox starting balance、account/OMS type、fee model 是否由显式版本化 Paper defaults profile 提供，而不由 `AccountBinding` 字符串推断？
4. capability 中的“未提供 Binance live execution builder”是否与上游 Binance crate 仍包含 execution 代码的依赖事实明确区分？
5. feature 缺失时 API 是否应返回统一 `FeatureUnavailable` 领域错误，还是要求在 cfg-disabled enum variant 上保留可调用的 resolver 分支？
6. `ValidatedRunPlan` 应在 TASK4 由 `nautilus` crate 私有定义，还是留给后续 `trading`/worker 协调层定义并仅向 Nautilus 传 validated adapter specs？

---

## 审查记录

| 任务 | 用户状态 | 结论 |
|---|---|---|
| TASK4 capability manifest 与静态 client builder | 待审查 |  |
