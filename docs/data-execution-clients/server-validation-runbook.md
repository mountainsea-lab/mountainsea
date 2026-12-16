# Paper Runtime Server Validation Runbook

本手册供在目标服务器上逐项执行和记录 Paper 验证。每个步骤单独运行，保存完整 stdout/stderr、退出码、UTC 时间、主机/部署标识和配置 SHA-256。不要把“进程启动”当作行情 readiness，也不要把本地 Sandbox 集成测试当作 Binance 网络验收。

## 当前状态与执行顺序

| ID | 验证项 | 当前状态 | 执行要求 |
|---|---|---|---|
| V1 | Rust/Cargo、feature 与构建环境 | 构建已验证；服务器正式构建/commit/feature tree 待复验补录 | 离线/构建检查 |
| V2 | 示例 Paper spec 静态验证 | 已在服务器与本地通过（`validate-paper` 与 spec hash） | 不联网，可先执行 |
| V3 | worker Paper prepare/rejection | 已在服务器与本地通过（`mountainsea-worker` 29/29，含部署代理校验） | 在构建机或服务器离线执行 |
| V4 | 本地 Nautilus Sandbox order/fill fixture | 本地已通过（5/5，覆盖完整 readiness + 故障注入 + 停机清理），待服务器复验 | 只使用测试 fixture，不访问 Binance |
| V5 | Binance public data + Sandbox runtime | 2026-12-16 本地经 `MOUNTAINSEA_DATA_PROXY_URL` + 隔离 ConPTY 真实 `Ctrl-C` 已完整跑通阶段 A–I（含首条行情、`PaperPhase::Ready`、优雅停机 `Stopped` 与退出码 `0`）；待同步至目标服务器 `VM-0-14-ubuntu` 复验 | 仅在代理/出口已确认的环境人工执行 |
| V6 | readiness lifecycle wiring | 已通过纯 MountainSea `ObservedDataClient` 装饰器实现（**零改动 `nautilus_trader`**），本地离线验证通过（36/36 unit + 5/5 integration），待服务器复验 | 离线测试通过后在服务器复验 |
| V7 | bounded shutdown 与失败清理 | 已实现并完成本地离线故障注入验证（正常 stop、deadline 超时 `StopIncomplete`、grace 清理、挂起 future dispose、早/中段失败、重复 stop），待服务器复验 | 离线测试通过后在服务器复验 |
| V8 | Live execution / TASK8 | 未开始 | 本手册范围之外，不执行 |

推荐顺序：V1 → V2 → V3 → V4 → V6/V7（离线回归）→ V5（人工公网复验）。无需修改第三方 `nautilus_trader`，上线只需同步 `mountainsea` 仓库；V8 保持禁止执行。

### 本地代理说明（开发环境）

- `nautilus-network` 的 HTTP 客户端默认可读取系统代理，但 **WebSocket 客户端在 `proxy_url = None` 时不会自动读取 `HTTP_PROXY` / `HTTPS_PROXY` 或系统代理**，且 WebSocket 隧道仅支持 `http://` / `https://`（拒绝 `socks*`）。
- Cargo 下载依赖时在 shell 设置 `HTTP_PROXY` / `HTTPS_PROXY`（如 `http://127.0.0.1:7897`）。
- 运行 `mountainsea-trading-worker paper-run` 如需走本地 HTTP 代理，通过显式 worker 部署环境变量 `MOUNTAINSEA_DATA_PROXY_URL=http://127.0.0.1:7897` 传入（该变量不会写入 `RunSpec`，不会在日志回显，且静态 `validate-paper` / `mountainsea-cli validate` 不会读取它）。
- 本地 Windows PowerShell 交互终端补录 Stage I（`Ctrl-C` 优雅停机 + 退出码 `0`）参考命令：

```powershell
$env:MOUNTAINSEA_DATA_PROXY_URL = "http://127.0.0.1:7897"
.\target\debug\mountainsea-trading-worker.exe paper-run examples\binance-usdm-btc-paper.toml
# 看到 "Paper runtime reached Ready" 后按 Ctrl-C，确认打印 "Paper runtime stopped cleanly"
$LASTEXITCODE
```

## 通用准备

在服务器仓库根目录执行：

```sh
git rev-parse HEAD
git status --short
git -C ../nautilus_trader rev-parse HEAD
git -C ../nautilus_trader status --short
rustc --version
cargo --version
sha256sum examples/binance-usdm-btc-paper.toml
```

记录 `mountainsea` 与同级 `../nautilus_trader`（须保持零改动；v0.70.0，本地验证 SHA `09036241d0c2bd98b4d24fa779945d01394769ec` / 原始 spike SHA `c44835296360074146b048771897d9de09563926`）的 commit、工作树状态、工具链版本和 spec hash。部署应使用已审查的 commit；不要在包含未审查改动的工作树中执行联网步骤。

构建 Paper worker：

```sh
cargo build -p mountainsea-worker \
  --features paper-live-node \
  --bin mountainsea-trading-worker --offline
```

若服务器没有所需依赖缓存，先在允许的构建环境准备依赖包；不要为了通过离线构建而静默去掉 `--offline`。记录完整构建命令和退出码。

## V1. 编译 feature 与构建环境

目的：确认 Paper worker binary 可由当前源码和锁文件构建。此步骤不会启动节点或连接 Binance。

```sh
cargo build -p mountainsea-worker \
  --features paper-live-node \
  --bin mountainsea-trading-worker --offline
```

通过条件：退出码为 0，产物为 `target/debug/mountainsea-trading-worker`（release 部署可按部署流程使用 release profile）。失败时保存首个编译错误和 toolchain 信息，不继续 V5。

可选依赖边界记录：

```sh
cargo tree -p mountainsea-worker --features paper-live-node -e features
```

这只是依赖/feature 观察，不构成网络安全或 egress 证明。

## V2. Paper spec 静态校验

使用仓库示例文件 [binance-usdm-btc-paper.toml](../../examples/binance-usdm-btc-paper.toml)。该文件当前声明 Paper profile、Binance USD-M public data、`environment = "live"`，以及 `mode = "sandbox"` execution；文件不包含 credential reference。

```sh
./target/debug/mountainsea-trading-worker \
  validate-paper examples/binance-usdm-btc-paper.toml
```

通过条件：退出码为 0，并输出 `static configuration validated ... (no network or runtime started)`。该命令只验证静态配置，不证明网络可达、行情到达或 instrument ready。

测试输出：
root@VM-0-14-ubuntu:~/trader/mountainsea# ./target/debug/mountainsea-trading-worker \
validate-paper examples/binance-usdm-btc-paper.toml
static configuration validated for run example-btc-paper (no network or runtime started)

同时检查配置内容和 hash：

```sh
sha256sum examples/binance-usdm-btc-paper.toml
cat examples/binance-usdm-btc-paper.toml
```

联网运行前逐项确认：`trading_profile = "paper"`、数据 profile 为匿名 public stream、`credential_ref` 未配置、执行 `mode = "sandbox"`、没有 live execution client。不要在命令行或配置文件中传入真实交易凭证。
测试输出：
root@VM-0-14-ubuntu:~/trader/mountainsea# sha256sum examples/binance-usdm-btc-paper.toml
9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2  examples/binance-usdm-btc-paper.toml
root@VM-0-14-ubuntu:~/trader/mountainsea# cat examples/binance-usdm-btc-paper.toml
schema_version = 1
run_id = "example-btc-paper"
trading_profile = "paper"

[strategy]
key = "smoke.exec-tester"
version = "1.0.0"

[clients]
[[clients.data]]
id = "binance-usdm-md"
venue = "binance"
product = "usd_m"
environment = "live"
instruments = ["BTCUSDT-PERP.BINANCE"]
subscriptions = ["quotes", "trades"]

[clients.execution]
id = "binance-paper-sim"
mode = "sandbox"
venue = "binance"
product = "usd_m"
account_binding = "paper:btc"

[risk]
profile = "paper-conservative"

### V2 负向配置拒绝检查

负向测试由自动化测试覆盖，不要为了这项手工验证而编辑正式部署 spec。运行：

```sh
cargo test -p mountainsea-core --offline
cargo test -p mountainsea-worker \
  --features paper-live-node \
  --test paper_live_node --offline
```

覆盖 credential reference、authenticated data profile、非 Paper/Sandbox 和不支持运行类型的拒绝。以每条测试成功和退出码 0 为通过。若需验证部署包中的拒绝行为，应使用临时副本，并在副本中一次只改一个字段；不要把负向副本传给 `paper-run`。

## V3. Worker prepare 与拒绝边界自动化测试

```sh
cargo test -p mountainsea-worker \
  --features paper-live-node \
  --test paper_live_node --offline

cargo test -p mountainsea-worker \
  --features paper-live-node --offline
```

通过条件：两条命令退出码均为 0。测试只准备静态 Binance data factory/config 并检查 client identities 与拒绝边界，不创建或启动 Binance data client。

测试输出：

warning: `nautilus-network` (lib) generated 4 warnings
Compiling mountainsea-worker v0.1.0 (/root/trader/mountainsea/crates/worker)
Finished `test` profile [unoptimized + debuginfo] target(s) in 31.22s
Running tests/paper_live_node.rs (target/debug/build/mountainsea-worker/7882edd9d6b790a2/out/paper_live_node-7882edd9d6b790a2)

running 5 tests
test rejects_authenticated_profile_before_building_registrations ... ok
test rejects_credential_references_without_echoing_the_reference ... ok
test rejects_non_paper_and_non_sandbox_profiles_before_node_construction ... ok
test rejects_non_trading_runs_before_node_construction ... ok
test prepare_exposes_only_public_data_and_simulated_execution_identities ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

## V4. 本地 Nautilus Sandbox order/fill fixture

```sh
cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --test paper_sandbox_acceptance --offline
```

此测试使用 test-only local data client、Hosted `LiveNode` 和 Sandbox simulated execution。它在同一测试进程中串行运行 fixture 两次。每次预期：本地 instrument/quote event、strategy `on_start`、一笔 test-only order、一笔 Sandbox fill callback，以及 stop request 后 Hosted run future 完成。

通过条件：测试退出码为 0；失败时保存 panic、timeout 和最后日志。`--offline` 必须保留。该步骤不连接 Binance，也不运行生产 `paper-run`。

## V5. Binance 公共行情 + Sandbox Paper runtime（人工联网步骤）

### 前置门

只有满足以下所有条件才执行：

1. 已确认本服务器的网络出口策略和代理路由允许访问所需 Binance **公共行情** WebSocket。
2. 已检查待运行 spec 的 SHA-256 与内容，确定 Paper + anonymous public data + Sandbox execution。
3. 没有向进程环境、命令行或配置注入交易凭证。
4. 终端会话可持续观察日志，并且操作者能够发送 Ctrl-C、等待进程退出并记录退出码。
5. 明确本命令会访问公网并启动 Paper runtime；本项不属于离线自动化测试。

运行前重新记录：

```sh
date -u +%Y-%m-%dT%H:%M:%SZ
sha256sum examples/binance-usdm-btc-paper.toml
./target/debug/mountainsea-trading-worker \
  validate-paper examples/binance-usdm-btc-paper.toml
```

只有静态校验通过且配置符合上述边界，才启动：

```sh
./target/debug/mountainsea-trading-worker \
  paper-run examples/binance-usdm-btc-paper.toml
```

本命令会连接配置指定的 Binance public data 并运行 Nautilus node。不要加 `--offline` 来误以为它会限制 runtime 网络访问；Cargo 的 `--offline` 只控制 Cargo 依赖解析/下载。

### 逐阶段观测与判定

按顺序记录，不要跳过未观察到的阶段：

| 阶段 | 需要保存的证据 | 判定 |
|---|---|---|
| A. client registration | data client ID `binance-usdm-md`；execution client ID `binance-paper-sim` | 必须同时与审查过的配置相符 |
| B. public data connection | Binance Futures market/public WebSocket connected 与 data client connected 日志 | 只能证明连接建立，不能证明收到行情 |
| C. Sandbox execution | `binance-paper-sim` / `BINANCE-PAPER` / Sandbox client connected | 必须确认是 Nautilus Sandbox；出现 Binance venue execution client 即停止并判失败 |
| D. startup reconciliation | reconciliation 完成；记录 order/fill/position 数 | 记录实际数值，不推断未记录内容 |
| E. instrument 可用 | 实际 instrument registration/availability 日志及 instrument ID | 没有可识别证据则记为“未观测”，不记通过 |
| F. 首条行情 | 带时间戳的第一条 quote/trade 或订阅回调证据 | 没有首条 market data 则 public-data acceptance 不通过 |
| G. strategy startup | 策略启动日志；确认生产 smoke strategy 仅做只读行情订阅且不提交订单 | 启动不等于 Ready；须同时确认进入 `Paper runtime reached Ready` 且无订单产生 |
| H. execution safety | Sandbox identity；没有真实 venue execution client；测试订单数量为零 | 不通过任何真实订单验证；不要提交真实订单 |
| I. stop/shutdown | Ctrl-C 后 stop、client disconnect、node stopped/退出日志 | 只有看到完成证据并记录 exit code 才算停机通过 |

如果在任一步骤失败，记录最后成功阶段、错误/日志尾部、UTC 时间和退出码；安全停止进程，不自动重试。不要把“进程仍运行”解释成行情正常或 readiness 成功。

### 本地开发环境实测记录（2026-12-16 Windows ConPTY + 显式部署代理，A–I 全阶段通过）

```text
Run ID: example-btc-paper (local dev ConPTY verification)
UTC start: 2026-12-16T07:43:15Z
Server/deployment: local Windows 10 (x86_64-pc-windows-msvc), explicit worker deployment proxy MOUNTAINSEA_DATA_PROXY_URL (redacted)
Commit: M1 close-out working tree (prior to M1 commit); ../nautilus_trader HEAD 09036241d0c2bd98b4d24fa779945d01394769ec (0 modifications)
Rust/Cargo versions: rustc 1.100.1 (20ddd0171 2026-11-25)
Spec path: examples/binance-usdm-btc-paper.toml
Spec SHA-256: 9a5e74fe057183446035424f5fd27e7c532496ce8df50ede63a54bb880346ab2 (LF)
Proxy/egress evidence reference: local HTTP CONNECT proxy http://127.0.0.1:7897 via MOUNTAINSEA_DATA_PROXY_URL
Command: mountainsea-trading-worker.exe paper-run examples\binance-usdm-btc-paper.toml (isolated ConPTY, real 0x03 Ctrl-C)
Exit code: 0
Data client registered (ID/evidence): Registered DataClient-binance-usdm-md
Public WebSocket connected (evidence): Binance Futures market & public WebSocket connected; Connected: client_id=binance-usdm-md
Sandbox client connected (ID/account/evidence): ExecutionClient-binance-paper-sim; Sandbox execution client connected: venue=BINANCE (BINANCE-PAPER)
Reconciliation result: reconciled=0, external=0, external_open=0, fills=0, positions=0, in_sync=0, filtered=0 (0.00s)
Instrument ready (evidence or Not observed): Paper smoke strategy observed instrument ready (cache): instrument_id=BTCUSDT-PERP.BINANCE
First market data (timestamp/instrument/evidence or Not observed): 2026-12-16T07:43:24.557Z trade BTCUSDT-PERP.BINANCE price=44429.30 size=0.058; Paper runtime reached Ready
Strategy startup (evidence): SMOKE-001 started (order-free, read-only subscriptions)
Any order/fill/position observed: 0 orders, 0 fills, 0 positions
Stop requested at: 2026-12-16T07:43:25.068Z (Received Ctrl-C; requesting bounded Paper node shutdown...)
Shutdown completed (evidence or Not observed): Awaiting residual events (2s) -> Sandbox & binance-usdm-md disconnected -> All engine clients disconnected -> kernel: Disposed -> Paper runtime stopped cleanly: phase=Stopped data_clients=["binance-usdm-md"] ready_instruments=["BTCUSDT-PERP.BINANCE"] first_market_data=true
UTC end: 2026-12-16T07:43:27Z
Result: PASS (local dev environment; target Linux server VM-0-14-ubuntu rerun pending sync)
Failure stage and log reference: None (earlier run caught delay_post_stop 10s vs stop_deadline 10s race; aligned Paper LiveNode to delay_post_stop=2s, timeout_disconnection=5s, stop_deadline=15s)
Operator notes: Real ConPTY Ctrl-C verified bounded shutdown end-to-end with exit code 0.
```

### 本次服务器运行记录（逐次复制填写）

```text
Run ID:
UTC start:
Server/deployment:
Commit:
Rust/Cargo versions:
Spec path:
Spec SHA-256:
Proxy/egress evidence reference:
Command:
Exit code:
Data client registered (ID/evidence):
Public WebSocket connected (evidence):
Sandbox client connected (ID/account/evidence):
Reconciliation result:
Instrument ready (evidence or Not observed):
First market data (timestamp/instrument/evidence or Not observed):
Strategy startup (evidence):
Any order/fill/position observed:
Stop requested at:
Shutdown completed (evidence or Not observed):
UTC end:
Result: PASS / PARTIAL / FAIL / BLOCKED
Failure stage and log reference:
Operator notes:
```

## V6. Readiness lifecycle implementation and verification（已实现，待服务器复验）

已完成以下接线并在本地离线验证通过（**零改动 `nautilus_trader` 源码**，36/36 unit tests + 5/5 `paper_sandbox_acceptance`）：

- `crates/nautilus/src/observed_client.rs` 实现纯 MountainSea 侧的 `ObservedDataClientFactory` / `ObservedDataClient` 装饰器与 `DataConnectionObserver`，在真实 `connect().await`、`is_connected()` 与超时取消（`ConnectCancelGuard`）处发布 `DataConnectionOutcome`。
- `crates/nautilus/src/readiness.rs` 补全 `ReadinessTracker`、`ReadinessReport`、`PaperReadinessHandle` 与只接受策略回调的窄 `StrategyReadinessReporter`（外部无法伪造 `DataConnected` 或 `Ready`）。
- `crates/nautilus/src/smoke.rs` 保持无下单（order-free），在 `on_start` 中检查 Cache 中已加载的规范 instrument 并按 `RunSpec` 做只读 `quotes`/`trades`/`instrument` 订阅，在 `on_instrument`/`on_quote`/`on_trade` 上报真实观测。
- `crates/nautilus/tests/paper_sandbox_acceptance.rs` 通过真实 Hosted `LiveNode` 验证 `NodeConstructed → DataConnected → InstrumentReady → StrategyStarted → FirstMarketData → Ready`、连接失败/超时/未置 connected 均归类为 `Failed(DataConnection)` 以及迟到等待者不丢失状态。

服务器复验命令（同步 `mountainsea` 仓库后执行）：

```sh
cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --lib --tests --offline

cargo test -p mountainsea-worker \
  --features paper-live-node --offline
```

第一个测试输出：
running 22 tests
test readiness::tests::lifecycle_events_can_arrive_out_of_order_without_skipping_readiness_gates ... ok
test readiness::tests::readiness_advances_only_through_ordered_observations ... ok
test readiness::tests::readiness_marks_fatal_failure_and_rejects_later_progress ... ok
test readiness::tests::readiness_rejects_skipped_or_repeated_phases ... ok
test readiness::tests::repeated_market_data_is_not_a_ready_transition ... ok
test readiness::tests::shutdown_timeout_never_reports_stopped ... ok
test runtime::tests::failed_build_prevents_strategy_registration ... ok
test runtime::tests::lifecycle_registers_strategy_only_after_successful_build ... ok
test tests::config_mapping::authenticated_data_is_rejected_until_worker_secret_lease_is_available ... ok
test tests::config_mapping::capabilities_match_compiled_builders_without_claiming_live_execution_support ... ok
test tests::config_mapping::duplicate_instrument_ids_are_rejected_before_adapter_config_creation ... ok
test tests::config_mapping::noncanonical_instrument_is_rejected_without_guessing_provider_mapping ... ok
test tests::config_mapping::paper_execution_builds_only_sandbox_and_uses_explicit_account_defaults ... ok
test tests::config_mapping::public_binance_data_config_is_anonymous_and_loads_only_requested_instruments ... ok
test tests::config_mapping::unsupported_paper_account_binding_is_rejected_instead_of_ignored ... ok
test tests::config_mapping::unsupported_routes_fail_with_safe_field_path ... ok
test tests::live_assembler::paper_assembler_records_static_clients_without_creating_or_starting_them ... ok
test tests::live_assembler::paper_assembler_rejects_ambiguous_multiple_data_routes_before_build ... ok
test tests::live_assembler::paper_assembler_rejects_duplicate_ids_before_registration ... ok
test tests::live_assembler::paper_assembler_rejects_non_sandbox_execution ... ok
test tests::live_assembler::paper_assembler_rejects_unregistered_strategy_version ... ok
test tests::profile_selection_does_not_change_the_platform_profile ... ok

test result: ok. 22 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

第二个测试输出：
running 19 tests
test task5_tests::authorization_context_cannot_be_reused_for_another_run_or_live_profile ... ok
test task5_tests::expired_command_is_rejected_before_secret_provider_side_effect ... ok
test task5_tests::anonymous_paper_run_creates_no_secret_request_or_provider_call ... ok
test task5_tests::paper_authenticated_data_request_is_scoped_to_market_data_only ... ok
test task5_tests::missing_client_authorization_is_denied_before_secret_resolution ... ok
test task5_tests::provider_failure_is_mapped_to_safe_error_and_no_partial_preflight ... ok
test task5_tests::secret_lease_is_redacted_and_expires_without_serializable_or_clone_contracts ... ok
test task5_tests::secret_request_carries_deadline_and_opaque_authorization_scope ... ok
test task5_tests::public_stream_with_credential_reference_is_rejected_without_echo ... ok
test task5_tests::spec_hash_mismatch_is_rejected_before_secret_provider_side_effect ... ok
test task5_tests::static_domain_validation_failure_precedes_any_secret_provider_lookup ... ok
test task5_tests::stale_generation_is_rejected_before_secret_provider_side_effect ... ok
test task6_tests::stale_generation_stops_before_factory_build_or_secret_resolution ... ok
test task7_tests::local_paper_prepare_accepts_anonymous_public_sandbox_spec ... ok
test task6_tests::anonymous_paper_bootstrap_holds_static_registration_without_starting_node_or_resolving_secrets ... ok
test task7_tests::local_paper_prepare_rejects_any_data_credential_reference ... ok
test task7_tests::local_paper_prepare_rejects_authenticated_data_profile_without_reading_credentials ... ok
test task7_tests::local_paper_prepare_rejects_non_paper_execution_before_registration ... ok
test tests::backtest_and_trading_are_distinct_process_roles ... ok

test result: ok. 19 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.05s

     Running unittests src/bin/backtest-worker.rs (target/debug/build/mountainsea-worker/e6edd4cbb2dbc348/out/mountainsea_backtest_worker-e6edd4cbb2dbc348)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running unittests src/bin/trading-worker.rs (target/debug/build/mountainsea-worker/40aecb6bf91c737b/out/mountainsea_trading_worker-40aecb6bf91c737b)

running 3 tests
test tests::parses_explicit_paper_run_without_starting_it ... ok
test tests::parses_static_validation_without_runtime_side_effects ... ok
test tests::rejects_unknown_missing_and_extra_arguments ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/paper_live_node.rs (target/debug/build/mountainsea-worker/7882edd9d6b790a2/out/paper_live_node-7882edd9d6b790a2)

running 5 tests
test rejects_authenticated_profile_before_building_registrations ... ok
test rejects_credential_references_without_echoing_the_reference ... ok
test rejects_non_paper_and_non_sandbox_profiles_before_node_construction ... ok
test rejects_non_trading_runs_before_node_construction ... ok
test prepare_exposes_only_public_data_and_simulated_execution_identities ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.05s

Doc-tests mountainsea_worker

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

## V7. Bounded shutdown 与错误/超时清理（已实现，待服务器复验）

`crates/nautilus/src/runtime.rs` 已实现基于 `LiveNode::run_with_mode(NodeRunMode::Hosted)` 的 `PaperNodeCoordinator`、`PaperShutdownHandle`、`ShutdownConfig` 与 `PaperRunOutcome`：

- `request_stop()` 幂等；收到停止或 `Ctrl-C` 后标记 `Stopping` 并调用 `LiveNodeHandle::stop()`，持续驱动 `run_with_mode` 直至 `finalize_stop()` 完成。
- 在 `stop_deadline` 前正常完成并确认 `!is_running()` 且执行 `dispose()` 才报告 `Stopped`。
- `stop_deadline` 到期立即锁存 `StopIncomplete`（绝不伪报 `Stopped`），并在 `finalization_grace` 内继续让 `finalize_stop()` 收尾，最后无条件调用 `dispose()` 并释放进程级 `LiveNode` 锁。
- 离线故障注入测试已覆盖：正常 stop、deadline 前完成、deadline 到期仍允许 grace finalize 并报告 `StopIncomplete`、挂起 future 强制清理并报告 `StopIncomplete`、`finalize_stop` 返回错误、启动早期错误、运行中错误、重复 stop，以及真实 `LiveNode` 断开延迟超时场景。

服务器复验命令：

```sh
cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --lib --tests --offline

cargo test -p mountainsea-worker \
  --features paper-live-node --offline
```

## V8. 不执行项

- 不切换到 Binance venue/live execution，不提交真实订单。
- 不提供、读取或打印真实 credential。
- 不将 `paper-run` 作为自动化测试或在无代理/出口批准时执行。
- 不开始 TASK8 Live execution。

## 完整离线回归（发布前）

```sh
cargo test --workspace --offline

cargo test -p mountainsea-cli \
  --features binance-usdm-data --offline

cargo test -p mountainsea-nautilus \
  --features 'paper-live-node binance-usdm-data' \
  --lib --tests --offline

cargo test -p mountainsea-trading \
  --features 'paper-live-node binance-usdm-data' --offline

cargo test -p mountainsea-worker \
  --features paper-live-node --offline

cargo fmt --all -- --check

cargo clippy --workspace --all-targets --offline -- -D warnings

cargo clippy -p mountainsea-nautilus -p mountainsea-trading -p mountainsea-worker \
  --features 'paper-live-node binance-usdm-data' \
  --lib --bins --tests --offline -- -D warnings
```

记录每条命令的完整参数、开始/结束时间和退出码。Clippy feature 集启用 Binance adapter 代码编译，但所有这些 Cargo test/clippy 命令都带 `--offline`，不会运行人工 `paper-run`。

## 相关证据

- 历史部分联网运行日志（2026-12-14 `VM-0-14-ubuntu`）：[test001.txt](test001.txt)
- 历史结果与当前证据矩阵：[paper-acceptance.md](paper-acceptance.md)
- Readiness 接线设计：[2026-12-14-paper-readiness-wiring-design.md](../superpowers/specs/2026-12-14-paper-readiness-wiring-design.md)
- 当前 Paper 配置：[binance-usdm-btc-paper.toml](../../examples/binance-usdm-btc-paper.toml)
- 本地 Sandbox integration：[paper_sandbox_acceptance.rs](../../crates/nautilus/tests/paper_sandbox_acceptance.rs)
- Worker prepare/rejection integration：[paper_live_node.rs](../../crates/worker/tests/paper_live_node.rs)
