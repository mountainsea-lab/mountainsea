# M5.3 Binance USDⓈ-M 正式盘（Mainnet Live）人工上线与应急操作手册

> **严正安全红线**：
> 1. 本文档仅用于已获书面批准的人工实盘发布流程；**默认构建产物与默认配置永久禁用 Mainnet 实盘执行**；
> 2. 严禁将任何真实 API Key/Secret 提交至 Git 仓库、TOML 运行配置、控制面数据库、日志文件或聊天记录；
> 3. 严禁与回测（`backtest-worker`）或模拟盘（`Testnet`/`Demo`）共用系统用户、状态目录或密钥映射文件；
> 4. 首次实盘上线前，**必须**先完成 [M5.2 Binance USDⓈ-M 模拟盘本地代理实网验证手册](binance-testnet-demo-validation-runbook.md) 的全部签收项。

---

## 1. 四重安全门禁与持仓模式强校验架构

MountainSea 正式盘执行（`trading_profile = "live"` + `execution.mode = "venue"` + `execution.environment = "live"`）在 **`LiveNode::build()` 与任何交易所网络连接之前** 依次执行四重 fail-fast 门禁，连接后立刻执行第五道持仓模式对齐门禁：

| 层级 | 门禁位置 | 强制条件 | 违规行为（零联网、零下单） |
|---|---|---|---|
| **Layer 1：编译特性门** | `mountainsea-nautilus` / `trading` / `worker` / `cli` | 必须显式使用 `--features binance-usdm-live-exec` 编译（默认关闭） | `FeatureUnavailable { required_feature: "binance-usdm-live-exec" }`；Worker 不领取 outbox 命令 |
| **Layer 2：控制面审批门** | `mountainsea-control`（SQLite migration `0002_live_approvals_v1.sql`）+ `trading` | 必须存在未过期 `LiveApprovalRecordV1`，且 `(approval_ref, run_id, generation, spec_hash)` 精确匹配 | 提交阶段 `403 live_approval_required` / `403 live_approval_expired` / `409 approval_spec_mismatch`；领取及 Worker 准备阶段再次复核 |
| **Layer 3：部署 Arming 与白名单门** | `mountainsea-trading` + `mountainsea-trading-worker live-control-run` | 进程环境变量显式 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`；`--live-policy-file` 校验 `account_binding` 与全部 `instruments` 均在部署只读白名单内 | `NotArmed` / `AccountNotAllowlisted` / `InstrumentNotAllowlisted`；不触碰密钥文件、不领取任务 |
| **Layer 4：硬风控底线与部署硬顶门** | `mountainsea-core` + `mountainsea-trading` + `PlatformRiskGuard` | `risk.limits` 必须完整声明 `max_order_notional_usdt`、`max_position_notional_usdt`、`max_daily_loss_usdt`、`max_orders_per_minute`，且全部 ≤ `hard_ceiling` | `MissingRiskLimit` / `RiskLimitExceedsHardCeiling`；运行期由 `PlatformRiskGuard` 实时拦截并触发日亏 Kill Switch |
| **Layer 5：凭证隔离 + 持仓模式对齐门** | `ScopedFileSecretProvider` + `ObservedExecutionClient` | 密钥文件条目必须满足 `allowed_profile = "live"`、`allowed_environment = "live"`、`allowed_account_binding` 精确匹配（Unix `0600`）；连接后立刻调用 `query_hedge_mode()` 校验 `dual_side_position` 与 `oms_mode` 一致 | 跨环境凭证报 `SecretError::ScopeMismatch`；持仓模式不匹配立刻 `disconnect()` 并以 `ReadinessFailure::PositionModeMismatch` 中止启动（策略 `on_start` 永不执行） |

---

## 2. 上线前准备清单（Pre-Flight）

### 2.1 Binance Mainnet 账户与 API Key 最小权限检查
- [ ] **独立子账户**：为量化实盘使用独立 Binance 子账户，与个人资金物理隔离，仅转入本次试运行允许承受全损的最小保证金。
- [ ] **API Key 权限最小化**：
  - 开启：`Enable Reading`、`Enable Futures`
  - **严格关闭**：`Enable Withdrawals`、`Enable Internal Transfer`、`Enable Universal Transfer`、`Enable Spot & Margin Trading`
  - **强制开启**：IP 访问白名单（仅允许运行 `live-worker` 的固定出口 IP）
- [ ] **持仓模式核对**：在 Binance USDⓈ-M 合约设置确认账户持仓模式与 `RunSpec` 中 `clients.execution.oms_mode` 一致：
  - 单向持仓（One-way Mode，`dualSidePosition = false`）↔ `oms_mode = "netting"`
  - 双向持仓（Hedge Mode，`dualSidePosition = true`）↔ `oms_mode = "hedging"`
- [ ] **保证金与杠杆核对**：确认目标合约无未平历史仓位与历史挂单（或已明确知晓启动对账会接管它们）。

### 2.2 部署级只读文件（严禁放入 Git 仓库）

1. **部署策略白名单与硬顶文件**（参考模板 [ops/binance-live-policy.example.json](../../ops/binance-live-policy.example.json)）：
   - 存放于仓库外路径（如 `/etc/mountainsea/live/live-policy.json`），设置只读权限 `chmod 0440`；
   - `allowed_account_bindings` 仅填本次允许的逻辑账户标识（如 `["live:btc-main"]`）；
   - `allowed_instruments` 仅填本次允许的规范合约（如 `["BTCUSDT-PERP.BINANCE"]`）；
   - `hard_ceiling` 设置为不可逾越的绝对风险上限。

2. **独立 Live 密钥映射文件**（禁止与 `testnet-secrets.toml` 混用）：
   - 存放于仓库外路径（如 `/etc/mountainsea/live/live-secrets.toml`），Linux/macOS 强制 `chmod 0600`：
   ```toml
   schema_version = 1

   [secrets."secret:binance:live:btc-main"]
   api_key = "<REPLACE_WITH_MAINNET_API_KEY>"
   api_secret = "<REPLACE_WITH_MAINNET_HMAC_OR_ED25519_SECRET>"
   allowed_profile = "live"
   allowed_environment = "live"
   allowed_account_binding = "live:btc-main"
   allowed_venue = "binance"
   allowed_product = "usd_m"
   allowed_purpose = "execution"
   ```

3. **控制面 SQLite 持久化与 Bearer Token**：
   - 使用 `--features sqlite` 启动 `mountainsea-control-api --storage sqlite`，并设置强随机 `MOUNTAINSEA_CONTROL_API_TOKEN`（自动执行 migration `0001_control_plane_v1.sql` 与 `0002_live_approvals_v1.sql`）。

---

## 3. 编译独立的 Live Worker 二进制

仅在目标生产构建环境中显式开启 `binance-usdm-live-exec`（切勿覆盖默认 Paper/Testnet 二进制，也勿与 `backtest-worker` 混用）：

```bash
# 1. 控制面（SQLite WAL，零 Nautilus）
cargo build --release --offline -p mountainsea-control --features sqlite --bin mountainsea-control-api

# 2. 操作 CLI（开启 Live 静态校验能力）
cargo build --release --offline -p mountainsea-cli --features "binance-usdm-live-exec backtest-engine" --bin mountainsea-cli

# 3. 独立正式盘 Trading Worker（显式 opt-in binance-usdm-live-exec）
cargo build --release --offline -p mountainsea-worker --no-default-features --features binance-usdm-live-exec --bin mountainsea-trading-worker
```

先执行纯离线静态校验（零联网、不触碰密钥）：

```bash
mountainsea-cli validate /etc/mountainsea/live/live-stage1-smoke.toml
```

---

## 4. 分阶段人工上线流程（Stage 1 → Stage 2）

### Stage 1：零下单连通性 / 持仓模式 / 启动对账验证（推荐必做）

使用零下单策略 `smoke.exec-tester@1.0.0`（合约约定 `on_quote`/`on_bar` 永不发单），验证 Mainnet 鉴权、`query_hedge_mode()` 持仓模式强校验、启动对账、用户数据流、控制面心跳租约与优雅停机：

```bash
export MOUNTAINSEA_CONTROL_API_TOKEN="<control-api-bearer-token>"
CONTROL_URL="http://127.0.0.1:8080"

# Step 1: 审批精确 spec_hash（建议 TTL 15 分钟 = 900000ms）
mountainsea-cli control approve /etc/mountainsea/live/live-stage1-smoke.toml \
  --generation 1 \
  --approved-by "<operator-name>" \
  --reason "Stage-1 order-free mainnet connectivity and position-mode check" \
  --ttl-ms 900000 \
  --api-url "$CONTROL_URL"

# Step 2: 核对审批记录与 spec_hash
mountainsea-cli control approvals --api-url "$CONTROL_URL"

# Step 3: 提交已审批 Live 任务（仅在精确匹配 spec_hash 且未过期时入队）
mountainsea-cli control submit-live /etc/mountainsea/live/live-stage1-smoke.toml \
  --generation 1 \
  --idempotency-key "live-stage1-gen1" \
  --api-url "$CONTROL_URL"

# Step 4: 显式武装并启动独立 Live Worker（未设 MOUNTAINSEA_LIVE_EXECUTION_ARMED=true 会立即 fail-fast）
MOUNTAINSEA_LIVE_EXECUTION_ARMED=true \
mountainsea-trading-worker live-control-run \
  --api-url "$CONTROL_URL" \
  --live-policy-file /etc/mountainsea/live/live-policy.json \
  --secrets-file /etc/mountainsea/live/live-secrets.toml \
  --worker-id "live-worker-btc-main-1" \
  --lease-ttl-ms 15000
```

确认 Stage 1 观测指标全部正常：
- `mountainsea-cli control status <run-id> --api-url "$CONTROL_URL"` 显示 `observed_state: running`、`worker_lease` 活跃且 `expired=false`；
- `telemetry` 收到行情且 `orders_submitted=0`；
- 发送优雅停机 `mountainsea-cli control stop <run-id> --generation 1 --idempotency-key "stop-stage1-1" --api-url "$CONTROL_URL"`，确认进程退出码为 `0` 且 `observed_state: stopped`。

### Stage 2：最小名义金额策略灰度上线

仅在 Stage 1 签收通过后，切换至目标业务策略（例如 `native.bar-ema@1.0.0`，`on_stop_policy = "cancel_open_orders"`，最小 `trade_size`，保守 `risk.limits` ≤ `hard_ceiling`）：
1. 重新走完整的 `validate -> control approve (新 generation / 新 spec_hash) -> control submit-live -> live-control-run`；
2. 持续观察 `control telemetry`、`control orders`、`control fills` 与 `control audit`；
3. 核对 Binance 网页端/App 实际委托、成交、手续费与持仓同控制面观测一致。

---

## 5. 运行期紧急处置与回滚（Kill Switch / 撤单 / 平仓 / 停机）

> 所有运行期应急命令均带 `generation` fencing、幂等键和只追加审计。

1. **立即暂停策略新开仓（保留现有持仓与挂单以便人工核查）**：
   ```bash
   mountainsea-cli control pause <run-id> --generation <gen> --idempotency-key "emerg-pause-1" --reason "manual risk pause" --api-url "$CONTROL_URL"
   ```
2. **撤销全部交易所挂单**：
   ```bash
   mountainsea-cli control cancel-orders <run-id> --generation <gen> --idempotency-key "emerg-cancel-1" --reason "cancel open orders" --api-url "$CONTROL_URL"
   ```
3. **紧急市价全平仓位（`reduce_only` 豁免风控限额）**：
   ```bash
   mountainsea-cli control flatten <run-id> --generation <gen> --idempotency-key "emerg-flatten-1" --reason "emergency flatten" --api-url "$CONTROL_URL"
   ```
4. **有序停止 Worker（按 `on_stop_policy` 收尾并落盘终态）**：
   ```bash
   mountainsea-cli control stop <run-id> --generation <gen> --idempotency-key "emerg-stop-1" --policy graceful --reason "operator stop" --api-url "$CONTROL_URL"
   ```
5. **极端兜底（若控制面不可达或 Worker 失联 / `worker_lease_expired=true`）**：
   - 先终止 `live-worker` 进程（`systemctl stop mountainsea-trading-worker-live@...` 或 `SIGTERM`），严禁同时拉起第二个同账户 Worker；
   - 立即登录 Binance 官网/App 人工核查并撤销挂单/平仓；
   - 必要时在 Binance API 管理后台**立刻吊销/禁用该 Live API Key**；
   - 导出审计日志（`control audit`）与 SQLite 状态文件归档复盘，排查清楚前禁止重新 `approve`。

---

## 6. 正式盘上线人工签收表

| 验收项 | 验收结论（通过/未通过） | 审批/操作人 | 日期（UTC） | 备注 / 审计序号 |
|---|---|---|---|---|
| M5.2 Testnet/Demo 代理实网全链路签收完成 | | | | |
| M5.3 离线四重安全门禁负向测试 & `LiveNode` 故障注入测试全通过 | | | | |
| Mainnet 独立子账户、最小 API 权限（禁用提现 + IP 白名单）核对完成 | | | | |
| 账户持仓模式（One-way / Hedge）与 `oms_mode` 核对一致 | | | | |
| `live-policy.json` 白名单与 `hard_ceiling` 经风险负责人复核 | | | | |
| Stage 1 零下单 `smoke.exec-tester` 连通性、对账与优雅停机签收 | | | | |
| Stage 2 最小名义金额灰度实盘首单/撤单/风控/审计核对签收 | | | | |
