# Polymarket 预测市场部署、钱包开户授权与运维验收手册

> **严正安全红线**：
> 1. **Polymarket 没有官方 Testnet / Demo CLOB**。无资金风险验证一律走 **Paper / Cash (`pUSD`) Sandbox 模式**（真实 Gamma/CLOB 公共行情 + 本地虚拟撮合，**严格零私钥**）；
> 2. 所有 Mainnet Live 执行均直接操作 Polygon 链上真实 USDC / `pUSD` 资金，**默认构建产物与默认配置永久失闭（`MOUNTAINSEA_LIVE_EXECUTION_ARMED=false`）**；
> 3. 严禁将任何钱包私钥、CLOB API Secret、Passphrase、`.env.polymarket` 或实盘密钥文件提交至 Git 仓库、TOML 运行配置、控制面数据库或日志；
> 4. MountainSea 全链路通过显式 `Some(...)` 注入凭据，**严禁回退读取环境变量 `POLYMARKET_*`**；Paper、Live、Binance 与回测 Worker 必须按独立系统用户、独立二进制特性与独立目录物理隔离。

---

## 1. 运行模式与物理隔离矩阵

| 运行模式 | 编译特性（Worker） | 凭据要求 | 撮合 / 资金边界 | Docker 服务 / systemd 单元 |
|---|---|---|---|---|
| **Offline Backtest** | `--no-default-features --features backtest-engine`（或 `parquet-catalog`） | 零凭据、零联网 | 本地 `BinaryOption` + `Cash (pUSD)` + `L1Mbp`/`L2Mbp` 回放 | `mountainsea-backtest-worker@.service` |
| **Paper / Sandbox** | `--no-default-features --features "paper-live-node,polymarket-data"` | **零钱包私钥、零 CLOB 密钥** | 真实 Polymarket Gamma/CLOB 公共行情 + 本地 `10,000 pUSD` Sandbox（`use_reduce_only=false`） | `trading-worker-polymarket-paper` / `mountainsea-trading-worker-polymarket-paper@.service` |
| **Mainnet Live** | `--no-default-features --features polymarket-live-exec` | `ScopedFileSecretProvider`（`0600`，`allowed_venue="polymarket"`） | **真实 Polygon 链上资金**，必须全部通过四重安全门禁与 30s 停机收尾 | `trading-worker-polymarket-live` / `mountainsea-trading-worker-polymarket-live@.service` |

---

## 2. 网络与代理配置要求

若本地或服务器无法直连 `gamma-api.polymarket.com` / `clob.polymarket.com` / `ws-subscriptions-clob.polymarket.com`：

- 仅支持显式 **HTTP / HTTPS CONNECT** 代理（`http://...` 或 `https://...`），**`socks5://` 会被静态拒绝**；
- 代理 URL 统一经环境变量 `MOUNTAINSEA_DATA_PROXY_URL` 注入，绝不写入 `RunSpec`、`spec_hash` 或审计日志，且错误日志自动脱敏认证信息；
- **宿主机直跑 / systemd**：`MOUNTAINSEA_DATA_PROXY_URL=http://127.0.0.1:7897`；
- **Docker 容器内访问宿主机代理**：必须改为 `MOUNTAINSEA_DATA_PROXY_URL=http://host.docker.internal:7897`（并确保宿主机 Clash / Mihomo 开启 **Allow LAN**）。

---

## 3. 市场发现与钱包开户准备（使用上游 `../nautilus_trader` 配套工具）

MountainSea 遵守零改上游原则，开户、链上授权与日常选品可直接复用同级仓库 `../nautilus_trader`（`nautilus-polymarket` v0.70.0）内置的纯 Rust CLI 工具：

### 3.1 查找目标合约规范 ID（`<condition_id>-<token_id>.POLYMARKET`）

```bash
# 从 mountainsea 同级目录进入 ../nautilus_trader（如需代理先 export HTTPS_PROXY=http://127.0.0.1:7897）
cd ../nautilus_trader

# 1) 按关键词检索活跃预测市场与 canonical InstrumentId
cargo run --release -p nautilus-polymarket --bin polymarket-search-markets -- --query "bitcoin"

# 2) 按 Gamma 事件发现列出事件 slug 与二元合约
cargo run --release -p nautilus-polymarket --bin polymarket-event-discovery

# 3) 查看当前滚动短周期 Up/Down（如 BTC/ETH 5m/15m）窗口与合约 ID
cargo run --release -p nautilus-polymarket --bin polymarket-updown-markets
```

规范标的格式为 `<0x + 64位十六进制 condition_id>-<十进制 uint256 token_id>.POLYMARKET`，例如：
`0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET`

### 3.2 钱包签名模式选型（全部 4 种模式均已支持）

| `signature_type` | `signer_type` | `funder` 要求 | 适用场景 |
|---|---|---|---|
| **`poly_1271`（推荐，2026-05-04 后新账户）** | `owner` 或 `session` | **必填**（Deposit Wallet 合约地址） | Polymarket 新版 ERC-1271 Deposit Wallet；支持 `owner` 主签名或权限收敛的委托 `session` Key |
| **`poly_gnosis_safe`（历史账户推荐）** | `owner` | **必填**（Polymarket Safe Proxy 地址） | 2026-05-04 前创建的 Gnosis Safe 代理钱包 |
| `poly_proxy` | `owner` | **必填**（Magic Link Proxy 地址） | Magic Link / 邮箱登录创建的传统代理钱包 |
| `eoa` | `owner` | **留空**（自动由私钥派生） | 直接持币的 EOA 钱包（需自行持有 POL 支付 Gas 并完成链上授权） |

### 3.3 派生 CLOB L2 API 凭据与设置链上 Allowances（仅 Mainnet Live 需要）

> **注意**：以下工具仅在一次性初始化钱包时于受控离线/隔离终端运行，运行完毕后立刻清理临时 shell 环境变量（`unset POLYMARKET_PRIVATE_KEY`），并将生成的 `api_key` / `api_secret`（URL-safe base64）/ `passphrase` 写入 `0600` 权限的密钥文件。

```bash
cd ../nautilus_trader

# 1) 派生或创建 CLOB L2 API Key / Secret / Passphrase
#    （按工具提示设置临时签名私钥环境变量，切勿写入 shell 历史：前加空格或用 read -s）
cargo run --release -p nautilus-polymarket --bin polymarket-create-api-key

# 2) 为 Polygon 链上 USDC.e / CTF / NegRisk / ExchangeV3 合约设置交易授权（需显式开启 allowances 特性）
cargo run --release -p nautilus-polymarket --features allowances --bin polymarket-set-allowances
```

---

## 4. 第一步：离线确定性回测验证（零联网、零凭据）

上线前务必先离线跑通内置策略 `native.polymarket-quote-mm@1.0.0`：

```bash
# 1) 静态校验回测配置
cargo run -p mountainsea-cli --features backtest-engine -- \
  validate-backtest examples/polymarket-backtest-quote-mm.toml

# 2) 运行离线确定性回测并生成零外链独立 HTML 报告
cargo run -p mountainsea-worker --features backtest-engine --bin mountainsea-backtest-worker -- \
  run-backtest examples/polymarket-backtest-quote-mm.toml --html

# 3) （可选）导入真实报价 CSV 到 Parquet Catalog 并校验（需 parquet-catalog 特性）
cargo run -p mountainsea-cli --features parquet-catalog -- \
  catalog import \
  --input examples/data/polymarket-sample-quotes.csv \
  --out ./data/polymarket-catalog \
  --instrument 0x7ad403c3508f8e3912940fd1a913f227591145ca0614074208e0b962d5fcc422-16040015440196279900485035793550429453516625694844857319147506590755961451627.POLYMARKET \
  --format quote_csv
```

---

## 5. 第二步：Docker Compose 部署（与 Binance 模拟盘栈完全隔离）

Polymarket Docker 套件使用独立的 `Dockerfile.polymarket`、`docker-compose.polymarket.yml`（项目名 `mountainsea-polymarket`、默认控制面端口 `127.0.0.1:18081`、独立日志目录 `./logs-polymarket/`），**可与现有 Binance Testnet/Demo Docker 栈并存且零干扰**。

### 5.1 准备 `.env.polymarket`

```bash
cd deploy/docker
cp .env.polymarket.example .env.polymarket
chmod 0600 .env.polymarket
chmod +x scripts/*.sh
```

编辑 `.env.polymarket`（**Paper 模式仅需填写 Control Token 与可选代理，严禁填写钱包私钥**）：

```dotenv
MOUNTAINSEA_CONTROL_API_TOKEN=<openssl rand -hex 32 生成>
POLYMARKET_CONTROL_API_PORT=18081
POLYMARKET_PAPER_PRESET=quote-mm           # quote-mm 或 smoke
POLYMARKET_PAPER_RUN_ID=example-polymarket-paper-quote-mm
# 可选代理（容器访问宿主机代理必须用 host.docker.internal）
MOUNTAINSEA_DATA_PROXY_URL=http://host.docker.internal:7897
# 保持失闭
MOUNTAINSEA_LIVE_EXECUTION_ARMED=false
```

若需在 Paper 模式下观察滚动短周期 Up/Down 市场，可取消注释并配置：

```dotenv
POLYMARKET_UPDOWN_ASSETS=btc,eth
POLYMARKET_UPDOWN_INTERVAL_MINS=5
POLYMARKET_UPDOWN_PERIODS=3
POLYMARKET_UPDOWN_START_OFFSET=0
```

### 5.2 启动与观测 Paper / Sandbox（零私钥）

```bash
# 完整控制面模式：源码构建 -> control-api-polymarket -> 渲染校验提交 -> 启动 paper worker
./scripts/up-polymarket-paper.sh

# 或仅先跑 5 分钟零下单连通性冒烟（不启动控制面）
./scripts/up-polymarket-paper.sh --direct --preset smoke

# 观测运行状态、Cash pUSD 账户净值、盘口遥测、成交明细与轮转日志
./scripts/ctl-polymarket.sh status
./scripts/ctl-polymarket.sh telemetry
./scripts/ctl-polymarket.sh orders 50
./scripts/ctl-polymarket.sh fills 50
./scripts/ctl-polymarket.sh audit 50
./scripts/ctl-polymarket.sh log-files
./scripts/ctl-polymarket.sh tail paper

# 运行期热控制与优雅停机
./scripts/ctl-polymarket.sh pause
./scripts/ctl-polymarket.sh resume
./scripts/ctl-polymarket.sh stop
```

### 5.3 启动 Mainnet Live（独立 `--profile live` + 四重安全门禁）

仅在完成 **Paper 长期观察签收**、钱包链上授权与小资金隔离后执行：

1. 在 `.env.polymarket` 中补齐第 4 节实盘字段，并将 `POLYMARKET_LIVE_ALLOWED_INSTRUMENTS` 设为明确的规范 `<condition_id>-<token_id>.POLYMARKET` 白名单（Live V1 严禁动态发现绕过白名单），确认全部 `POLYMARKET_LIVE_CEILING_*` 硬顶保守且 `MOUNTAINSEA_LIVE_EXECUTION_ARMED=true`；
2. **Stage 1（必做，零下单连通性 + 对账 + 30s 优雅停机验证）**：
   ```bash
   ./scripts/up-polymarket-live.sh \
     --preset live-stage1 \
     --generation 1 \
     --approved-by "<operator-name>" \
     --reason "Stage-1 order-free Polymarket Mainnet connectivity and reconciliation check"
   ```
3. 检查状态与日志：
   ```bash
   ./scripts/ctl-polymarket.sh --live status
   ./scripts/ctl-polymarket.sh --live telemetry
   ./scripts/ctl-polymarket.sh tail live
   ```
   确认 `observed_state: running`、`orders_submitted=0`、账户 `pUSD` 余额与 Polymarket 网页端一致后，执行优雅停机并验证退出码 `0`：
   ```bash
   ./scripts/ctl-polymarket.sh --live stop 1
   ```
4. **Stage 2（小资金策略灰度）**：
   基于 [examples/polymarket-live.example.toml](../examples/polymarket-live.example.toml) 复制出仓库外配置（如 `/etc/mountainsea-pm-live/pm-live-quote-mm.toml`），切换 `[strategy]` 为 `native.polymarket-quote-mm@1.0.0`（最小份额 `order_shares = "5"`、`max_position_shares = "5"`、`on_stop_policy = "cancel_open_orders"`），以新 `--generation 2` 重新审批启动：
   ```bash
   ./scripts/up-polymarket-live.sh \
     --spec /etc/mountainsea-pm-live/pm-live-quote-mm.toml \
     --generation 2 \
     --approved-by "<operator-name>" \
     --reason "Stage-2 minimal 5-share live canary"
   ```

---

## 6. 第三步：Linux `systemd` 生产物理隔离托管

在生产 Linux 宿主机（如 `VM-0-14-ubuntu`）上，将 Polymarket Paper 与 Live 分别运行于独立系统用户、独立二进制目录与独立配置目录，并复用已有的 `mountainsea-control-api.service`（SQLite WAL）：

### 6.1 创建隔离用户与目录

```bash
# Paper 隔离用户与目录（零密钥）
sudo useradd --system --create-home --home-dir /var/lib/mountainsea-pm-paper --shell /usr/sbin/nologin mountainsea-pm-paper
sudo install -d -o root -g mountainsea-pm-paper -m 0750 /etc/mountainsea-pm-paper /opt/mountainsea-pm-paper/bin
sudo install -d -o mountainsea-pm-paper -g mountainsea-pm-paper -m 0750 /var/lib/mountainsea-pm-paper /var/lib/mountainsea-pm-paper/logs

# Live 隔离用户与目录（高敏私钥）
sudo useradd --system --create-home --home-dir /var/lib/mountainsea-pm-live --shell /usr/sbin/nologin mountainsea-pm-live
sudo install -d -o root -g mountainsea-pm-live -m 0750 /etc/mountainsea-pm-live /opt/mountainsea-pm-live/bin
sudo install -d -o mountainsea-pm-live -g mountainsea-pm-live -m 0750 /var/lib/mountainsea-pm-live /var/lib/mountainsea-pm-live/logs
```

### 6.2 编译物理隔离二进制（严禁混放）

```bash
# 1) Polymarket Paper Worker（仅 public data，永久不含 polymarket-live-exec / binance-usdm-exec / binance-usdm-live-exec）
cargo build --release -p mountainsea-worker --no-default-features \
  --features "paper-live-node,polymarket-data" --bin mountainsea-trading-worker
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea-pm-paper/bin/mountainsea-trading-worker

# 2) Polymarket Live Worker（仅 polymarket-live-exec，独立目录）
cargo build --release -p mountainsea-worker --no-default-features \
  --features polymarket-live-exec --bin mountainsea-trading-worker
sudo install -m 0755 target/release/mountainsea-trading-worker /opt/mountainsea-pm-live/bin/mountainsea-trading-worker

# 3) CLI（含 Polymarket 静态校验与审批提交能力）
cargo build --release -p mountainsea-cli --features "polymarket-live-exec,backtest-engine" --bin mountainsea-cli
sudo install -m 0755 target/release/mountainsea-cli /opt/mountainsea/bin/mountainsea-cli
```

### 6.3 安装配置模板与 `systemd` 单元

```bash
# 安装 env / policy / secrets 模板（填写后严格锁定权限！）
sudo install -o root -g mountainsea-pm-paper -m 0640 ops/trading-worker-polymarket-paper.env.example /etc/mountainsea-pm-paper/trading-worker-polymarket-paper.env
sudo install -o root -g mountainsea-pm-live  -m 0640 ops/trading-worker-polymarket-live.env.example  /etc/mountainsea-pm-live/trading-worker-polymarket-live.env
sudo install -o root -g mountainsea-pm-live  -m 0440 ops/polymarket-live-policy.example.json        /etc/mountainsea-pm-live/polymarket-live-policy.json
sudo install -o mountainsea-pm-live -g mountainsea-pm-live -m 0600 ops/polymarket-live-secrets.example /etc/mountainsea-pm-live/polymarket-live-secrets.toml

# 安装 systemd 模板
sudo install -m 0644 deploy/systemd/mountainsea-trading-worker-polymarket-paper@.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mountainsea-trading-worker-polymarket-live@.service  /etc/systemd/system/
sudo systemctl daemon-reload
```

### 6.4 启停流程（Paper 与 Live）

```bash
# Paper 示例：提交后启动对应 run_id 实例
mountainsea-cli control submit-paper examples/polymarket-paper-quote-mm.toml \
  --generation 1 --idempotency-key pm-paper-gen1 --api-url http://127.0.0.1:8080
sudo systemctl start mountainsea-trading-worker-polymarket-paper@example-polymarket-paper-quote-mm.service

# Live Stage-1 示例（仅在人工完成 env 中 ARMED=true 与 0600 密钥核对后执行）：
mountainsea-cli validate /etc/mountainsea-pm-live/pm-live-stage1.toml
mountainsea-cli control approve /etc/mountainsea-pm-live/pm-live-stage1.toml \
  --generation 1 --approved-by "<operator>" --reason "Stage-1 connectivity check" \
  --ttl-ms 900000 --api-url http://127.0.0.1:8080
mountainsea-cli control submit-live /etc/mountainsea-pm-live/pm-live-stage1.toml \
  --generation 1 --idempotency-key pm-live-stage1-gen1 --api-url http://127.0.0.1:8080
sudo systemctl start mountainsea-trading-worker-polymarket-live@example-polymarket-live-stage1.service
```

> **重要**：`mountainsea-trading-worker-polymarket-live@.service` 将 `TimeoutStopSec=60s`、`KillSignal=SIGINT`、`Restart=no`，以完整覆盖 Polymarket 上游 30s 链上撤单/断连与 30s 停机后结算宽限（`stop_deadline=45s + finalization_grace=10s`）。严禁随意使用 `SIGKILL` 强杀实盘进程。

---

## 7. 运行期应急处置与常见问题排查

### 7.1 四级应急处置（Docker 与 systemd 通用）

| 级别 | 目的 | Docker 命令 | 原生 CLI 命令 |
|---|---|---|---|
| 1 | 暂停新开仓（保留持仓供排查） | `./scripts/ctl-polymarket.sh --live pause` | `mountainsea-cli control pause <run-id> --generation <g> --idempotency-key <k> --reason "..." --api-url <url>` |
| 2 | 撤销全部 CLOB 未成交挂单 | `./scripts/ctl-polymarket.sh --live cancel-orders` | `mountainsea-cli control cancel-orders <run-id> --generation <g> --idempotency-key <k> --reason "..." --api-url <url>` |
| 3 | 紧急 IOC 市价卖出全平多仓（`reduce_only=false`） | `./scripts/ctl-polymarket.sh --live flatten` | `mountainsea-cli control flatten <run-id> --generation <g> --idempotency-key <k> --reason "..." --api-url <url>` |
| 4 | 有序停机（按 `on_stop_policy` 撤单并落盘终态） | `./scripts/ctl-polymarket.sh --live stop` | `mountainsea-cli control stop <run-id> --generation <g> --idempotency-key <k> --policy graceful --reason "..." --api-url <url>` |

### 7.2 常见问题排查表

| 现象 / 报错 | 原因 | 解决方法 |
|---|---|---|
| `FeatureUnavailable { required_feature: "polymarket-live-exec" }` | 使用了 Paper 或 Binance 二进制尝试运行 Live | 切换至 `--features polymarket-live-exec` 编译的独立 Live 二进制/容器 |
| `Gate 3: live polymarket run must specify explicit allowlisted instruments` | Live 配置开启了 `polymarket_discovery` 企图动态选品 | Live V1 强制在 `instruments` 与 `live-policy.json` 中显式列出规范标的 ID |
| `SecretError::ScopeMismatch` 或 `funder is required` | `signature_type` 与 `funder`/`signer_type` 组合不合法，或 `allowed_account_binding` 不一致 | 核对 3.2 节矩阵：`poly_1271`/`poly_gnosis_safe`/`poly_proxy` 必填 `funder`；`session` 仅支持 `poly_1271` |
| 下单被 CLOB 拒绝 `order size below minimum` / `not enough balance / allowance` | 份数 `< 5 shares` 或 Polygon 链上 USDC.e/CTF allowance 未授权 | 保持 `order_shares >= 5`（策略内已校验），并先运行 `polymarket-set-allowances --features allowances` |
| `Unsupported proxy scheme` 或容器连不上 `127.0.0.1:7897` | 使用了 `socks5://` 或容器内写了 `127.0.0.1` | 改为 `http://host.docker.internal:7897`（宿主机开 Allow LAN） |
| 停机耗时 30–45s | 上游 Polymarket 实盘要求 `timeout_disconnection_secs=30` + `delay_post_stop_secs=30` 等待链上终态 | 正常行为；保持 `TimeoutStopSec=60s` / `stop_grace_period=65s`，等待自动退出码 `0` |

---

## 8. 人工验收签收表

| 序号 | 验收项 | 预期结果 | 执行人 / 日期 | 状态 |
|---|---|---|---|---|
| 1 | 离线回测 `examples/polymarket-backtest-quote-mm.toml` | `fills=4`、确定性 `canonical_digest`、独立 HTML 报告无外链 | | [ ] |
| 2 | 特性隔离检查（`bash deploy/scripts/verify-mvp-linux.sh` Stage 1–2） | `polymarket-data` 零 `polymarket-live-exec` / `binance-usdm-*exec`；`binance-usdm-live-exec` 零 `nautilus-polymarket`；模板全 LF 且零私钥 | | [ ] |
| 3 | Paper / Sandbox 实网代理验证（Docker 或 `systemd`） | 发现目标合约、收到实时报价、投影 `10000 pUSD` Cash 账户、优雅停机退出码 `0` | | [ ] |
| 4 | Mainnet Live Stage-1 零下单连通性验证（选做，需人工审批） | 4 重门禁生效、鉴权与启动对账通过、`orders_submitted=0`、30s 窗口内优雅停机退出码 `0` | | [ ] |
| 5 | 应急演练（`pause` / `cancel-orders` / `flatten` / `stop`） | 控制面审计逐条记录，Worker 实时响应 | | [ ] |
