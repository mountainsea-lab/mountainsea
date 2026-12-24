# Polymarket 交易所扩展集成设计方案与分期实施计划

> **状态**：**Phase P1 – P4 全部工程交付已完成 ✅**（P1 公共行情/Paper Sandbox 已实网代理验证 `23f56c4`；P2 多字段钱包凭据与四重门禁 Live 执行已 100% 离线验证 `5a6fef4`；P3 原生策略 `native.polymarket-quote-mm@1.0.0` 与 `BinaryOption`/`Cash (pUSD)`/`L2Mbp` 回测与 Parity 已完成 `e02f88b`；P4 隔离 Docker/systemd 部署套件与运维验收手册已落地）。  
> **上游基线**：`../nautilus_trader` v0.70.0 (`crates/adapters/polymarket`) — **零改上游原则**。  
> **设计目标**：严格沿用 MountainSea 既有 Binance USDⓈ-M 集成的分层抽象、配置驱动、编译特性物理隔离、Worker 内存密钥租约与四重实盘安全门禁体系，保持多交易所扩展一致性。

---

## 1. 上游 `nautilus_trader` Polymarket 适配能力审计结论

经逐文件审计 `../nautilus_trader/crates/adapters/polymarket` 及 `../nautilus_trader/docs/integrations/polymarket.md`，确认上游已内置**完整、生产级、纯 Rust 的 Polymarket 适配器**（`#![deny(unsafe_code)]`，默认启用 `high-precision`，零 Python / PyO3 依赖），MountainSea **无需修改任何一行上游源码**：

| 维度 | 上游 `nautilus-polymarket` v0.70.0 实现状态 | 关键类型与源码位置 |
|---|---|---|
| **协议版本** | 同时支持 Polymarket **v1**（CTF / Neg Risk CTF Exchange，EIP-712 domain `"2"`）与 **v2**（`ExchangeV3` / `PositionManager`，EIP-712 domain `"3"`，2026-04-22 切换），基于 Gamma/CLOB 市场元数据自动识别 | `src/common/consts.rs`, `src/execution/order_builder.rs` |
| **公共行情客户端** | 完整实现 Gamma API 市场发现、CLOB REST 快照、CLOB WebSocket 公共流（`quotes`、`trades`、`book_deltas` L2_MBP 完整性/快照恢复、`instrument_status`、`instrument_close`）、新市场监控、结算轮询与可选 PolyBolt 参考价 | `PolymarketDataClientFactory`, `PolymarketDataClientConfig`, `PolymarketInstrumentProviderConfig` (`src/config.rs`, `src/factories.rs`, `src/data/`) |
| **市场发现机制** | 支持**显式精确范围**（`load_ids`、`event_slugs`、`market_slugs`、`series_ids`、Gamma `filters`）与**滚动短周期 Up/Down 构造器**（`PolymarketUpDownEventSlugConfig`，按 `{asset}-updown-{interval_mins}m-{unix_ts}` 生成周期 slug） | `PolymarketInstrumentProviderConfig`, `PolymarketUpDownEventSlugConfig` (`src/config.rs`) |
| **执行客户端** | 完整实现 EIP-712 链下签名（`alloy`）、CLOB L2 HMAC 鉴权、限价单（`GTC`/`GTD`/`IOC`/`FOK`）与市价单（`IOC`/`FOK`）、批量下单（单批 `<=15`）、启动对账与周期对账、碎股归整（`0.01` shares 阈值）、链上结算状态跟踪（`Matched` -> `Mined` -> `Confirmed`） | `PolymarketExecutionClientFactory`, `PolymarketExecutionClientConfig`, `PolymarketExecutionClient` (`src/execution/`) |
| **钱包签名模式** | 完整支持全部 4 种 EIP-712 签名类型 + 2 种签名角色：`Eoa (0)`、`PolyProxy (1)`、`PolyGnosisSafe (2)`、`Poly1271 (3)`（2026-05-04 后新账户 Deposit Wallet）与 `PolymarketSignerType::Owner / Session` | `PolymarketSignatureType`, `PolymarketSignerType` (`src/common/enums.rs`) |
| **HTTP/WS 代理支持** | 原生 `proxy_url: Option<SecretString>` 统一贯通 Gamma HTTP、CLOB HTTP、Data API HTTP、Market WS、User WS、PolyBolt WS 全部传输通道，并在错误路径自动脱敏凭据 | `config.rs:393`, `config.rs:705`, `factories.rs:106-154` |
| **资产与账户模型** | `Venue("POLYMARKET")`、`AccountType::Cash`、`OmsType::Netting`、`Currency::pUSD()`（6 位小数，Polygon 链上 USDC 抵押封装）、无杠杆/无保证金、支持 `BinaryOption` 合约 | `factories.rs:201-214`, `common/consts.rs:39` |
| **运维配套工具** | 上游自带只读 CLI 与仓位客户端：`PolymarketPositionClient`（split/merge/redeem）、`PolymarketSessionKeyClient`，以及 `polymarket-create-api-key`、`polymarket-set-allowances`、`polymarket-updown-markets`、`polymarket-search-markets`、`polymarket-event-discovery` | `Cargo.toml:141-182`, `src/position.rs`, `src/session.rs` |

---

## 2. Polymarket 与 Binance USDⓈ-M 核心差异及平台封装约束

为保证 MountainSea 在扩展 Polymarket 时既保持架构一致性、又避免把合约期货语义错误套用到预测市场，必须显式建模以下 8 项差异：

| 对比维度 | Binance USDⓈ-M（已落地） | Polymarket Prediction（本方案） | MountainSea 封装要求 |
|---|---|---|---|
| **领域标识** | `Venue::Binance` + `Product::UsdM` | `Venue::Polymarket` + `Product::Prediction` | `mountainsea-core` 显式拆分 `venue` 与 `product`，拒绝任何跨组合（如 `polymarket + usd_m`） |
| **环境矩阵** | `Live` / `Testnet` / `Demo`（`Paper + Sandbox`、`Paper + Venue(testnet/demo)`、`Live + Venue(live)`） | **无官方 Testnet/Demo CLOB**（仅 Mainnet）：`Paper + Sandbox`（真实公共行情 + 本地 Cash pUSD 撮合）与 `Live + Venue(live)`（四重门禁实盘） | `validate_static` 硬拒 `Polymarket + testnet/demo` 及 `Polymarket + Paper + Venue` |
| **标的 ID 规范** | `<BASE>USDT-PERP.BINANCE` | `<0x + 64位十六进制 condition_id>-<十进制 uint256 token_id>.POLYMARKET` | `is_canonical_polymarket_instrument` 严格对齐上游 `validated_condition_id` 校验逻辑 |
| **标的发现范围** | 仅需显式 `instruments`（`load_all = false`） | 严禁 `load_all = true`（71,000+ 市场会阻塞启动）；**同时支持**显式标的/slug（`instruments` / `event_slugs` / `market_slugs` / `series_ids`）与滚动 Up/Down（`polymarket_discovery.updown`） | `DataClientSpec.polymarket_discovery` 使用 `#[serde(default, skip_serializing_if = "Option::is_none")]`，确保所有既有 Binance `spec_hash` **字节级零变化** |
| **行情订阅类型** | `quotes` / `trades` / `bars:<interval>` / `book_deltas` | `quotes` / `trades` / `book_deltas`（`BookType::L2_MBP`）；**不支持原生 `bars:*`** | `validate_static` 静态拒绝 `Polymarket + bars:*`；`Readiness`、`Smoke`、`Observer`、`SharedStrategy` 统一接线 `book_deltas` |
| **账户与风控货币** | `AccountType::Margin`、`USDT`、支持 `Netting`/`Hedging`、`default_leverage`、`margin_mode` | `AccountType::Cash`、`Currency::pUSD()`、仅 `Netting`、无杠杆无保证金、禁止裸卖空 | Sandbox 按 `(venue, product)` 构造 `Cash + pUSD + use_reduce_only=false`；`PlatformRiskGuard` 广义识别 `USDT / pUSD / USDC / USD`；静态拒绝 Polymarket 配置杠杆/保证金/Hedging |
| **下单与平仓规则** | 市价单按基础数量；平仓可传 `reduce_only = true` + `Gtc` | 上游 `order_builder.rs` **硬拒 `reduce_only = true`**；市价 BUY 须 `quote_quantity = true`（pUSD 预算）+ `IOC/FOK`；市价 SELL 须 `quote_quantity = false`（shares）+ `IOC/FOK`；最小下单通常 `5 shares` | `LiveNodeStrategyRegistrar` 与 `NautilusSharedStrategy` 在 `POLYMARKET` 标的平仓时自动使用 `TimeInForce::Ioc` + `reduce_only = Some(false)` |
| **凭据与停机超时** | 双字段 `api_key` + `api_secret`；停机默认 5s | 多字段钱包凭据：`private_key`、`api_key`、`api_secret`（URL-safe base64）、`passphrase`、可选 `funder` + `signature_type (0..=3)` + `signer_type (owner/session)`；上游要求实盘停机 `timeout_disconnection_secs = 30`、`delay_post_stop_secs = 30`，默认 `heartbeat_enabled = false` | 全部密钥强制显式 `Some(...)` 注入，禁止静默读取 `POLYMARKET_*` 环境变量；仅驻留 Worker 内存 `ScopedFileSecretProvider` |

---

## 3. 已确认架构决策

1. **分期推进顺序**：先完成本设计文档，再严格按 **Phase P1 → Phase P2 → Phase P3 → Phase P4** 纵向垂直切片推进，每期交付可编译、可测试、特性隔离清晰的闭环。
2. **市场发现范围**：同时支持：
   - **显式事件/市场定位**：`instruments`（canonical `<condition_id>-<token_id>.POLYMARKET`）、`polymarket_discovery.event_slugs`、`polymarket_discovery.market_slugs`、`polymarket_discovery.series_ids`；
   - **滚动短周期 Up/Down 市场**：`polymarket_discovery.updown = { assets = ["btc", "eth"], interval_mins = 5, periods = 3, start_offset_periods = 0 }`，1:1 映射上游 `PolymarketUpDownEventSlugConfig`。
3. **钱包签名模式**：P2 完整支持全部 4 种 `signature_type`（`eoa = 0`、`poly_proxy = 1`、`poly_gnosis_safe = 2`、`poly_1271 = 3`）及 `signer_type`（`owner` / `session`）；示例模板与文档推荐新老钱包分别选用 `poly_1271`（2026-05-04 后 Deposit Wallet）/ `poly_gnosis_safe`（历史 Safe Proxy + `funder`），同时给出 `eoa` 说明。

---

## 4. 编译特性物理隔离设计（与 Binance 完全对称）

为确保回测 Worker、纯 Binance 交易 Worker、Polymarket 行情 Paper Worker、Polymarket 实盘 Worker 之间实现编译级物理隔离：

| Cargo Feature | 归属 Crate 传播链 | 暴露 `Capability` | 允许的行为边界 |
|---|---|---|---|
| `polymarket-data` | `nautilus` -> `trading` -> `worker` / `cli` | `Capability::PolymarketPublicData` | 仅接入 `PolymarketDataClientFactory`（匿名公共行情 + 本地 `Sandbox` Cash/pUSD 撮合）；**永不暴露实盘执行能力** |
| `polymarket-live-exec`（P2） | `nautilus` -> `trading` -> `worker` / `cli` | `Capability::PolymarketLiveExecution` | 默认关闭；显式启用后才暴露 Polymarket Mainnet 执行构建器，并强绑四重 Live 安全门禁 |

> 注：与 `binance-usdm-data` 相同，上游 `nautilus-polymarket` 单 crate 同时包含数据与执行实现；MountainSea 严格通过自身构建器与 `compiled_capabilities()` 控制对外能力，绝不因依赖链接而自动开启实盘下单。

---

## 5. 分期实施路线图（Phase P1 – P4）

### Phase P1：领域模型扩展 + Polymarket 公共行情 + Paper/Sandbox 垂直切片（已完成 ✅，`23f56c4`）

- **目标**：不引入任何钱包私钥，跑通「配置校验 -> 控制面提交 -> Polymarket 真实公共行情（含代理支持与显式/UpDown 发现） -> 本地 Cash (`pUSD`) Sandbox 撮合与观测」全链路。
- **涉及模块与交付物**：
  1. `Cargo.toml`：workspace 引入 `nautilus-polymarket`（`default-features = false, features = ["high-precision"]`）。
  2. `crates/core`：
     - 新增 `Venue::Polymarket`、`Product::Prediction`、`DataSubscription::BookDeltas`（`"book_deltas"`）；
     - 新增 `is_canonical_polymarket_instrument`、`PolymarketUpDownSpec`、`PolymarketDiscoverySpec` 与可选字段 `DataClientSpec.polymarket_discovery`（`skip_serializing_if = "Option::is_none"`）；
     - `config/migration.rs` 规范化 `polymarket_discovery` 排序去重，并保证既有 Binance `spec_hash` 零变化；
     - `config/input.rs` 扩展静态校验矩阵：支持 `(Polymarket, Prediction)`，拒绝 `testnet`/`demo`、`bars:*`、期货杠杆/保证金/Hedging 参数、空范围（无 `instruments` 且无 `polymarket_discovery`），并拒绝 Binance 配置 `polymarket_discovery`。
  3. `crates/control`：`wire.rs` 映射 `"polymarket"`、`"prediction"`、`"book_deltas"` 及可选 `polymarket_discovery`（`skip_serializing_if = "Option::is_none"`），保持既有 Binance wire 协议完全兼容。
  4. `crates/nautilus`：
     - 新增 `polymarket-data` 特性与 `Capability::PolymarketPublicData` / `Capability::PolymarketLiveExecution`；
     - `builders.rs`：`build_data_client_with_transport` 按 `(venue, product)` 分发，支持 `PolymarketDataClientConfig` + `PolymarketInstrumentProviderConfig`（`load_all: false`, `load_ids`, `event_slugs`, `market_slugs`, `event_slug_builder`, `series_ids`）+ `proxy_url` + `PolymarketDataClientFactory`；`build_paper_execution_client` 支持 `(Polymarket, Prediction, "paper:polymarket")` 构建 `AccountType::Cash` + `Currency::pUSD()` + `Venue("POLYMARKET")` + `use_reduce_only: false` 的 Sandbox；
     - `risk_guard.rs`：广义化 `extract_usd_total_pnl` 支持 `USDT` / `pUSD` / `USDC` / `USD`；
     - `readiness.rs` / `smoke.rs` / `observer.rs` / `shared_strategy.rs` / `runtime.rs`：接入 `DataSubscription::BookDeltas`（`L2_MBP` 订阅、回调与 Readiness 触发），并针对 `POLYMARKET` 标的平仓自动切换 `TimeInForce::Ioc` + `reduce_only = Some(false)`；
     - `backtest.rs` / `catalog.rs` / `crates/backtest`：补齐 `Venue::Polymarket` / `Product::Prediction` 穷举分支（维持既有回测默认兼容，P3 再正式开放预测市场回测）。
  5. `crates/trading` / `crates/worker` / `crates/cli`：
     - 传播 `polymarket-data` 特性；
     - `trading` 允许 `(Polymarket, Prediction, Live)` 走 `Paper + Sandbox` 编排；
     - `worker/secrets.rs` 扩展解析 `allowed_venue = "polymarket"`、`allowed_product = "prediction"`（Paper 仍严格零凭据）；
     - `cli` 扩展 `validate_capabilities` 与 `capability_labels`。
  6. 示例与测试：新增零密钥示例 `examples/polymarket-paper-smoke.toml`，补齐各 crate 单测（含特性开/关双矩阵与既有 Binance `spec_hash` 回归锁），通过 `cargo test` 与 `cargo clippy -- -D warnings`。
  7. **实网代理验收记录（2026-12-24，本地代理 `MOUNTAINSEA_DATA_PROXY_URL=http://127.0.0.1:7897`）**：
     - `mountainsea-cli validate examples/polymarket-paper-smoke.toml` 通过（`capabilities=["sandbox-execution", "polymarket-public-data"]`）；
     - `mountainsea-cli control submit-paper` + `mountainsea-trading-worker control-run` 经本地代理连上 Polymarket Gamma API 与 CLOB WebSocket，成功发现 `presidential-election-winner-2028` 合约并收到实时盘口报价（`bid=0.0850 / ask=0.0860`），到达 `Ready -> Running`，控制面成功投影 `venue=POLYMARKET` `10000.000000 pUSD` Cash 账户遥测与轮转日志，响应 `mountainsea-cli control stop` 后优雅停机（退出码 `0`）；
     - 同步加固 Windows 主线程栈大小（`crates/worker/src/bin/trading-worker.rs` 使用 16 MiB Worker 线程栈，解决 Windows 默认 1 MiB 栈在 Debug 模式下 `PolymarketDataClient::connect()` 栈溢出问题）。

### Phase P2：钱包多字段凭据体系 + Polymarket Live 执行客户端 + 四重安全门禁（已完成 ✅，`5a6fef4`，100% 离线验收）

- **目标**：在不泄露任何私钥的前提下，对齐 Binance M5.3 安全标准，落地 Polymarket Mainnet Live 执行客户端。
- **关键交付物**：
  1. `crates/worker/src/secrets.rs`：扩展 `ScopedFileSecretProvider`（支持可选 `private_key`、`passphrase`、`funder`、`signature_type`、`signer_type` 字段与 `PolymarketWalletCredentialLease`，`Zeroizing` 擦除、Unix `0600` 强检、`allowed_venue = "polymarket"` + `allowed_product = "prediction"` + `allowed_environment = "live"` 隔离，拒绝 Binance 条目混入钱包字段与非法签名/funder 组合）；新增零密钥模板 `ops/polymarket-live-secrets.example`（展示推荐 `poly_1271` Deposit Wallet、`poly_gnosis_safe`、委托 `session` 密钥与 `eoa` 样例）。
  2. `crates/nautilus`：
     - 新增默认关闭的独立编译特性 `polymarket-live-exec`（仅启用时暴露 `Capability::PolymarketLiveExecution`，与 `binance-usdm-live-exec` / `polymarket-data` 双向物理隔离）与零拷贝擦除载体 `PolymarketExecutionCredentials` / `LiveExecutionCredentials`；
     - 新增 `build_polymarket_live_execution_client` 与 `build_live_clients_for_venue_with_transport`：离线密码学校验 `EvmPrivateKey` + `OrderSigner` + `PolymarketCredential`（URL-safe base64），完整映射全部 4 种 `PolymarketSignatureType`（`eoa`/`poly_proxy`/`poly_gnosis_safe`/`poly_1271`）与 `PolymarketSignerType`（`owner`/`session`），强制显式注入 `private_key`/`api_key`/`api_secret`/`passphrase`/`funder`（`eoa` 自动派生 `funder = signer_address`）以彻底禁止读取 `POLYMARKET_*` 环境变量，共享 `PolymarketInstrumentProviderConfig` 对账范围，透传 `proxy_url`，默认 `heartbeat_enabled = false`；
     - `assemble_paper_node` 针对 Polymarket Live 自动配置 `timeout_disconnection_secs = 30`、`delay_post_stop_secs = 30` 与 `full_position_exit_venues = ["POLYMARKET"]`，`trading-worker` 同步将 Polymarket Live 的有界停机预算放宽至 `stop_deadline = 45s` + `finalization_grace = 10s`。
  3. `crates/trading/src/live_gates.rs`、`crates/worker` 与 `crates/cli`：广义化四重 Live 安全门禁支持 `(Binance, UsdM)` 与 `(Polymarket, Prediction)` 双向独立特性门（`binance-usdm-live-exec` vs `polymarket-live-exec`），在 Gate 3 强制要求显式白名单 `instruments` 且拒绝通过动态 `polymarket_discovery` 绕过标的白名单；新增零密钥模板 `ops/polymarket-live-policy.example.json` 与 `examples/polymarket-live.example.toml`；全程 100% 离线通过 `nautilus` / `trading` / `worker` / `cli` 特性开/关与双向隔离安全矩阵测试及严格 Clippy 验收（严禁自动连 Mainnet CLOB 发单）。

### Phase P3：Polymarket 原生策略框架 + 预测市场离线回测支持（已完成 ✅，`e02f88b`）

- **目标**：提供贴合二元事件概率定价（`0.001..=0.999`）、盘口价差、最小下单份数（`>=5 shares`）、`quote_quantity` 市价买单及事件到期自动清仓的原生策略模板与回测闭环。
- **关键交付物**：
  1. `crates/core`：`BacktestInstrumentSpec` 新增向后兼容的可选二元合约字段 `outcome`、`activation_ns`、`expiration_ns`（`skip_serializing_if = "Option::is_none"`，既有 Binance `spec_hash` 零变化）；`config/backtest.rs` 开放 `(Venue::Polymarket, Product::Prediction)` 静态校验，强制 `AccountType::Cash`、`OmsType::Netting`、`pUSD` 计价结算、禁止杠杆/保证金/Hedging 与 `BarCsv`/`Bar`/`MarkPrice`/`IndexPrice`/`FundingRate`，允许 `QuoteCsv` 与 `ParquetCatalog`（含 `L2Mbp` / `order_book_delta`）。
  2. `crates/strategy`：新增纯 Rust 决策引擎 + 原生 Nautilus 策略 `native.polymarket-quote-mm@1.0.0`（注册于 `/v1/strategies` 元数据目录），覆盖概率区间入场、最大盘口价差过滤、止盈/止损、Polymarket `5 shares` 最小下单校验、Cash 仅做多库存上限、`LimitGtc`/`LimitIoc`/`MarketIoc`（含可选 `quote_quantity` 计价买单）、事件临期 `expiry_guard_secs` 自动撤单平仓及可选动态 `on_instrument` 滚动 Up/Down 订阅，全链路严守 `reduce_only = false`。
  3. `crates/nautilus` 与 `crates/cli`：`backtest.rs` 与 `catalog.rs` 新增 `InstrumentAny::BinaryOption` 构建器、Cash (`pUSD`) 仿真撮合配置（`use_reduce_only: false`、`bar_execution: false`、`support_contingent_orders: false`、`allow_cash_borrowing: false`）、`L2Mbp` `OrderBookDeltas` 回测与 `ParquetDataCatalog` 流式回放、`BpsSlippageFillModel` 价格上限钳制；`observer.rs` / `readiness.rs` / `node/mod.rs` / `runtime.rs` 支持无条件 `L2Mbp` 观测与 opt-in Paper 动态发现；`mountainsea-cli catalog import` 支持规范 Polymarket 标的。
  4. 示例与验收记录：新增可复现离线样例 `examples/data/polymarket-sample-quotes.csv`、`examples/polymarket-backtest-quote-mm.toml` 与 `examples/polymarket-paper-quote-mm.toml`；通过 `polymarket_binary_option_quote_l2_and_expiry_backtest_is_deterministic`、`polymarket_parquet_catalog_l2_mbp_binary_option_backtest`、`polymarket_native_quote_mm_backtest_and_paper_sandbox_parity`（Backtest 与 Cash `pUSD` Sandbox 4 笔成交方向/数量/价格逐笔一致）、`mountainsea-backtest-worker run-backtest examples/polymarket-backtest-quote-mm.toml`（`fills=4`, `canonical_digest=blake3:1ff60ac890c728842feb7163d35e1ab22d44957dd8e210145195b276a4c1b60b`）、`cli_validate` 与全仓严格 Clippy 验收。

### Phase P4：部署套件与运维验收手册（已完成 ✅）

- **目标**：与既有 Binance Docker / systemd 运维体系完全对齐，并实现与 Binance 及 Paper/Live 之间的全面物理隔离。
- **关键交付物**：
  1. `deploy/docker/`：保留既有 Binance 模拟盘 `Dockerfile` / `docker-compose.yml` 零改动，新增物理隔离的 `Dockerfile.polymarket`（三个独立构建/运行目标：`control-api-polymarket` `uid 10001`、`trading-worker-polymarket-paper` `uid 10003` 仅编译 `paper-live-node,polymarket-data`、`trading-worker-polymarket-live` `uid 10004` 仅编译 `polymarket-live-exec` 且默认 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`）、`Dockerfile.polymarket.dockerignore`、`docker-compose.polymarket.yml`（`paper` / `paper-direct` / `live` profile、独立端口 `18081`、独立轮转日志 `./logs-polymarket/`、Live `stop_grace_period=65s` 与 RAM-only `tmpfs /run/mountainsea` `0600`/`0440` 密钥与策略文件桥接）、零密钥模板 `.env.polymarket.example` 及全套脚本（`render-polymarket-spec.sh`、`entrypoint-polymarket-paper.sh`、`entrypoint-polymarket-live.sh`、`up-polymarket-paper.sh`、`up-polymarket-live.sh`、`ctl-polymarket.sh`）。
  2. `deploy/systemd/` 与 `ops/`：新增物理隔离的 `mountainsea-trading-worker-polymarket-paper@.service`（`mountainsea-pm-paper`、`TimeoutStopSec=35s`、零私钥）与 `mountainsea-trading-worker-polymarket-live@.service`（`mountainsea-pm-live`、`TimeoutStopSec=60s`、默认 `ARMED=false`、`InaccessiblePaths=` 封锁 Paper/Binance/Control DB/Datasets），新增零密钥模板 `ops/trading-worker-polymarket-paper.env.example` 与 `ops/trading-worker-polymarket-live.env.example`，并同步扩展 `deploy/scripts/verify-mvp-linux.sh` 覆盖 Polymarket 模板 LF/零私钥检查与 `polymarket-data` / `polymarket-live-exec` / `binance-usdm-live-exec` 双向依赖隔离检查。
  3. 运维手册：编写 [docs/polymarket-deployment-runbook.md](polymarket-deployment-runbook.md)（覆盖代理配置、上游 `polymarket-search-markets` / `polymarket-event-discovery` / `polymarket-updown-markets` / `polymarket-create-api-key` / `polymarket-set-allowances --features allowances` 选品开户授权、4 种签名模式选型、离线回测、Docker 与 `systemd` Paper 观察及 Live 审批上线、四级应急处置、排错表与人工验收签收表），同步更新 `docs/README.md`、`deploy/README.md` 与 `deploy/docker/README.md`。

---

## 6. 验收与安全红线

1. **零改上游**：`../nautilus_trader` 保持 `git status` 100% 干净。
2. **Binance 零回归**：所有既有 Binance `RunSpec` 的 `spec_hash` 保持字节级一致；不启用 `polymarket-data` 时编译产物与能力位零变化。
3. **零私钥泄露**：仓库、配置模板、审计日志、控制面 DB、错误信息严禁出现任何钱包私钥、API Secret、Passphrase 或代理口令。
4. **纯 Rust 零 unsafe**：全 workspace 维持 `#![forbid(unsafe_code)]`，零 Python 运行时依赖。
