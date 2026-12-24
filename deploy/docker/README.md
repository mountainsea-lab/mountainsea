# MountainSea Docker Compose 模拟盘（Testnet / Demo）源码构建与部署指南

> **Polymarket 预测市场 Docker 部署**：同目录已提供完全隔离的 Polymarket Docker 套件（`Dockerfile.polymarket`、`docker-compose.polymarket.yml`、`.env.polymarket.example`、`scripts/up-polymarket-paper.sh`、`scripts/up-polymarket-live.sh`、`scripts/ctl-polymarket.sh`，默认端口 `127.0.0.1:18081`，可与本 Binance 模拟盘栈同时运行零冲突），详见 [Polymarket 部署、钱包开户授权与运维验收手册](../../docs/polymarket-deployment-runbook.md)。
>
> **目录位置**：`deploy/docker/`（例如 macOS 下 `/Volumes/wdata/trader/mountainsea/deploy/docker`，Linux 下 `/opt/src/mountainsea/deploy/docker`）。
>
> **核心特性与安全设计**：
> 1. **纯源码多阶段镜像构建**：`Dockerfile` 从本地源码构建 `mountainsea-control-api`（含 `sqlite` WAL）、`mountainsea-cli` 与 `mountainsea-trading-worker`（**严格仅开启 `--features binance-usdm-exec`**，编译期与运行期永久阻断 Mainnet 实盘下单）。
> 2. **密钥统一由 `.env` 注入并经内存 `tmpfs` 安全桥接**：
>    - `.env` 已被 `.gitignore` 忽略，**严禁提交 Git**；
>    - `control-api` 容器绝不接收币安 API Key/Secret；
>    - `trading-worker-testnet` 容器入口脚本启动时仅在 **纯内存 `tmpfs`（`/run/mountainsea/testnet-secrets.toml`，`0600`）** 中生成作用域受限的 `ScopedFileSecretProvider` 文件，并在 `exec` 启动 Rust Worker 前立即 `unset` 所有 `BINANCE_*` 环境变量（进程环境与磁盘均不残留明文密钥）。
> 3. **隔离与加固**：两个服务分别使用独立非 root 用户（`uid 10001` / `uid 10002`）、只读根文件系统（`read_only: true`）、`cap_drop: ALL`（兼容 Ubuntu AppArmor）、`STOPSIGNAL SIGINT` 优雅停机（35s 宽限期）与 `restart: "no"`（防止交易进程盲目重启，须通过控制面递增 `generation`）。

---

## 1. 目录结构与构建前置条件

### 1.1 源码目录布局要求（重要）

因为 `mountainsea/Cargo.toml` 通过相对路径引用同级兄弟仓库 `../nautilus_trader`，源码镜像构建要求父目录下同时存在两个目录（例如 `/Volumes/wdata/trader/`）：

```text
/Volumes/wdata/trader/                # 默认 Docker 构建上下文（MOUNTAINSEA_BUILD_CONTEXT=../../..）
├── mountainsea/
│   └── deploy/
│       └── docker/
│           ├── Dockerfile
│           ├── Dockerfile.dockerignore
│           ├── docker-compose.yml
│           ├── .env.example
│           ├── .env                  # 你本地创建，已 gitignore，权限 0600
│           ├── README.md
│           └── scripts/
│               ├── entrypoint-testnet-worker.sh
│               ├── render-run-spec.sh
│               ├── up-testnet.sh
│               └── ctl.sh
└── nautilus_trader/                  # 未修改的 v0.70.0 源码目录
```

> `Dockerfile.dockerignore` 采用白名单机制，仅把 `mountainsea/` 与 `nautilus_trader/` 的 Rust 源码送入 BuildKit 上下文，自动排除 `target/`、`.git/`、`.env`、`docs/strategy/` 及 Python 目录。

### 1.2 宿主机前置要求

- **Docker Engine >= 24** + **Docker Compose v2**（macOS Docker Desktop / Linux Docker 均支持 BuildKit 缓存加速）；
- 建议分配给 Docker 的内存 **>= 8 GB**（若 4–8 GB，保持 `.env` 中 `CARGO_BUILD_JOBS=2` 防 OOM）；
- 币安模拟盘账户提前确认：
  - API Key 已开通 **合约交易（Futures Trading）**；
  - 模拟盘合约网页端为 **单向持仓（One-way Mode）**（对应默认 `oms_mode = "netting"`）。

---

## 2. 准备 `.env` 密钥与策略配置

进入 `deploy/docker` 目录：

```bash
cd /Volumes/wdata/trader/mountainsea/deploy/docker
cp .env.example .env
chmod 0600 .env
```

编辑 `.env`，重点填写以下 4 组变量：

```dotenv
# 1) 币安模拟盘环境与密钥（二选一：testnet 或 demo，必须与你申请 Key 的控制台一致！）
#    - Binance Futures Testnet (testnet.binancefuture.com) -> testnet
#    - Binance Demo Trading    (demo-fapi.binance.com)     -> demo
BINANCE_SIM_ENV=testnet
BINANCE_SIM_API_KEY=<替换为你的模拟盘_API_KEY>
BINANCE_SIM_API_SECRET=<替换为你的模拟盘_API_SECRET>

# 2) 选择策略与运行 ID（默认 s2，监控 BTC/ETH/BNB/LINK/XRP 五币种、多空双向）：
#    - s2    : native.ewo-lambo (ls_dca, 5 币种, 5m->4h, 3 级 DCA，默认)
#    - s1    : native.ewo-lambo (ls_atr, 5 币种, 5m->4h, 无 DCA)
#    - smoke : native.bar-ema   (BTC 1m 均线, 几分钟快速验证下单链路)
MOUNTAINSEA_STRATEGY_PRESET=s2
MOUNTAINSEA_RUN_ID=example-btc-testnet-ewo-lambo-s2
MOUNTAINSEA_INSTRUMENTS=          # 留空使用默认 5 币种，或填逗号分隔自定义列表
MOUNTAINSEA_SHORT_ENABLED=true    # 默认 true（多空双向）；设为 false 切回仅做多

# 3) 控制面随机鉴权 Token（执行 `openssl rand -hex 32` 生成）
MOUNTAINSEA_CONTROL_API_TOKEN=<替换为随机_64_位十六进制_Token>

# 4) 网络代理（如宿主机开 Clash/Mihomo 7897 端口并开启 Allow LAN）
#    注意：容器内访问宿主机代理必须用 host.docker.internal，不能写 127.0.0.1！
MOUNTAINSEA_DATA_PROXY_URL=http://host.docker.internal:7897
# 若源码镜像构建阶段（apt / crates.io）也需要走代理：
BUILD_HTTP_PROXY=http://host.docker.internal:7897
BUILD_HTTPS_PROXY=http://host.docker.internal:7897
```

> **Ed25519 PEM 密钥写法**：如果使用 Ed25519 私钥，可将 PEM 压缩为单行并用 `\n` 表示换行（例如 `BINANCE_SIM_API_SECRET="-----BEGIN PRIVATE KEY-----\nMC4C...\n-----END PRIVATE KEY-----"`），入口脚本会自动还原为多行 TOML 字符串。

---

## 3. 源码构建镜像并启动（两种模式）

首次确保脚本有执行权限（如从 Windows/压缩包同步过来）：

```bash
chmod +x scripts/*.sh
```

### 模式 A：完整控制面模式（推荐长期运行与运维）

一键完成 **源码构建镜像 → 启动 `control-api`（SQLite WAL）→ 渲染并静态校验策略配置 → 提交 `generation=1` → 启动 `trading-worker-testnet`**：

```bash
./scripts/up-testnet.sh
```

常用参数组合：

```bash
# 切换运行 s1 策略（建议同时将 .env 中 MOUNTAINSEA_RUN_ID 改为 example-btc-testnet-ewo-lambo-s1）
./scripts/up-testnet.sh --preset s1 --no-build

# 优雅停机后重新启动同一 run_id（必须递增 generation！）
./scripts/up-testnet.sh --generation 2 --no-build

# 仅执行源码镜像重新构建（升级代码后）
./scripts/ctl.sh build
```

### 模式 B：单容器直跑冒烟模式（`venue-paper-run`，无需控制面）

适合拿到模拟盘密钥后 5 分钟内快速验证连通性、对账与下单：

```bash
# 使用 smoke（1m 均线）快速冒烟
./scripts/up-testnet.sh --direct --preset smoke

# 查看实时日志
./scripts/ctl.sh logs trading-worker-direct

# 按 Ctrl-C 退出日志后，优雅停止并清理直跑容器（触发 SIGINT 撤单收尾）
docker compose --env-file .env --profile direct stop trading-worker-direct
```

---

## 4. 日常观测、日志排查与运行期控制

所有运维操作统一在 `deploy/docker/` 目录下通过 `./scripts/ctl.sh` 执行（自动读取 `.env` 中的 `MOUNTAINSEA_RUN_ID` 与 Token）。

### 4.1 运行状态、净值、持仓与容器健康观测

```bash
cd ~/trader/mountainsea/deploy/docker

# 1. 查询运行状态、当前 generation、spec_hash 与 Worker 心跳租约（关注 observed_state=running、expired=false）
./scripts/ctl.sh status

# 2. 查询实时账户权益、各币种持仓/浮盈、行情与 K 线计数、风控状态（paused / kill_switch / denials）
./scripts/ctl.sh telemetry

# 3. 持续刷新观测（每 10 秒自动刷新一次 telemetry，按 Ctrl-C 退出）
watch -n 10 ./scripts/ctl.sh telemetry

# 4. 查看容器存活状态与 CPU/内存资源占用
docker ps --filter "name=mountainsea-"
docker stats --no-stream mountainsea-control-api mountainsea-trading-worker-testnet
```

### 4.2 策略心跳、信号、持久化日志文件与异常筛选

两个容器默认已将系统日志持久化到宿主机 `deploy/docker/logs/`（可通过 `.env` 中 `MOUNTAINSEA_HOST_LOG_DIR` 修改目录，已自动 `.gitignore`，并内置按体积轮转防占满磁盘）：
- **交易 Worker 日志**（Nautilus 原生异步轮转，默认单文件 `50 MB × 10` 备份）：`logs/trading-worker/trading-worker-<run_id>_*.log`
- **控制面日志**（记录启动、状态变更、任务提交、运行期控制与 4xx/5xx 报错，自动跳过高频 `/healthz` 与心跳噪声）：`logs/control-api/control-api.log`

```bash
# 查看所有已落盘的系统日志文件及大小
./scripts/ctl.sh log-files

# 直接跟踪宿主机上最新的持久化日志文件（不依赖 docker logs）
./scripts/ctl.sh tail worker
./scripts/ctl.sh tail control

# 或继续查看 Docker stdout 实时日志
./scripts/ctl.sh logs
./scripts/ctl.sh logs control-api

# 筛选策略每小时指标心跳、开仓 / DCA 加仓 / 平仓、成交与告警日志（直接查落盘文件）
grep -iE "native\.ewo-lambo|heartbeat|live-ready|entering|adding|exiting|FILLED|CLOSED|DENIED|REJECTED|skipped" \
  logs/trading-worker/*.log | tail -n 50

# 启动后核对高精度模式、4h/5m 历史预热与对账结果
grep -E "precision:|historical warmup|Reconciliation complete|reached Ready" \
  logs/trading-worker/*.log | tail -n 30

# 仅检查最近是否存在 WARN / ERROR / 风控拦截
grep -iE "WARN|ERROR|platform_risk|denied|rejected" \
  logs/trading-worker/*.log | tail -n 50
```

### 4.3 订单、成交明细与审计轨迹查询

```bash
# 查看最近 50 条持久化订单事件（orders.jsonl / SQLite）
./scripts/ctl.sh orders 50

# 查看最近 50 笔实际成交明细（方向、数量、成交价、手续费）
./scripts/ctl.sh fills 50

# 查看只追加控制面审计日志（提交、认领、运行期控制、异常与停机全记录）
./scripts/ctl.sh audit 50

# 列出控制面全部运行任务摘要
./scripts/ctl.sh list
```

### 4.4 运行期应急控制（不停机）与优雅停机

```bash
# 运行期热控制（不传 generation 时自动读取当前 generation）
./scripts/ctl.sh pause          # 暂停新开仓（豁免 reduce_only 平仓，适合行情异常时先止新增）
./scripts/ctl.sh cancel-orders  # 撤销全部模拟盘未成交挂单
./scripts/ctl.sh flatten        # 紧急市价全平仓
./scripts/ctl.sh resume         # 恢复策略开仓

# 远程优雅停机（推荐：触发 StopExecutionPolicy 撤单、写回终态并退出码 0）
./scripts/ctl.sh stop

# 停止并移除全部容器（保留 control-api SQLite 持久化卷 mountainsea_control_data）
./scripts/ctl.sh down
```

---

## 5. 代码更新与滚动升级步骤

1. 先向运行中的模拟盘发送优雅停机指令，等待 Worker 正常退出（状态变为 `stopped`）：
   ```bash
   ./scripts/ctl.sh stop
   ./scripts/ctl.sh status
   ```
2. 在宿主机拉取最新代码（`/Volumes/wdata/trader/mountainsea`）：
   ```bash
   git -C /Volumes/wdata/trader/mountainsea pull
   ```
3. 重新源码构建并递增 `generation` 启动新一轮运行（例如上一次为 `1`，本次传 `--generation 2`）：
   ```bash
   cd /Volumes/wdata/trader/mountainsea/deploy/docker
   ./scripts/up-testnet.sh --generation 2
   ```

---

## 6. 常见问题排查

| 现象 / 报错 | 原因 | 解决方法 |
|---|---|---|
| `source build context '...' must contain both 'mountainsea/' and 'nautilus_trader/'` | `MOUNTAINSEA_BUILD_CONTEXT` 未指向同时包含两套源码的父目录 | 确认 `/Volumes/wdata/trader/` 下同时有 `mountainsea/` 和 `nautilus_trader/`，或在 `.env` 修正 `MOUNTAINSEA_BUILD_CONTEXT` |
| 构建阶段编译 OOM（Exit 137） | Docker 内存偏小且并发编译数过高 | 在 `.env` 将 `CARGO_BUILD_JOBS=1` 或调大 Docker Desktop 内存至 `>= 8 GB` |
| 容器内连不上宿主机代理 `127.0.0.1:7897` | 容器内的 `127.0.0.1` 指向容器自身 | 将 `.env` 中 `MOUNTAINSEA_DATA_PROXY_URL` 改为 `http://host.docker.internal:7897`，并在宿主机代理软件开启 **Allow LAN / 允许局域网连接** |
| `secret scope does not match request` | 密钥来自 Demo 但 `.env` 写了 `BINANCE_SIM_ENV=testnet`（或反之） | 核对发密钥的币安控制台，将 `.env` 中 `BINANCE_SIM_ENV` 改为正确值后递增 `--generation` 重启 |
| Worker 退出提示 `generation` 冲突或未认领任务 | 上一代任务已处于 `stopped`，未提交新 `generation` | 执行 `./scripts/up-testnet.sh --generation <N+1> --no-build` |
| `-4061 Order's position side does not match user's setting` | 币安模拟盘网页端持仓模式为双向持仓 | 在币安模拟盘网页端合约设置改为 **单向持仓（One-way Mode）** |
| `-1021 Timestamp for this request is outside of the recvWindow` | 宿主机 / Docker VM 时钟漂移 | 重启 Docker Desktop 同步 VM 时钟或同步宿主机 NTP |
