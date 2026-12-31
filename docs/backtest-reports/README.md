# 回测与策略优化报告目录 (`docs/backtest-reports/`)

本目录归档 MountainSea / MountainSea-Alpha 策略在不同时间周期、币种池、门控配置与多策略组合下的历史回测与 L3 `nautilus_trader` 精确撮合验证报告。

## 报告索引

| 日期 | 报告 | 标的池与样本区间 | 核心结论 |
|---|---|---|---|
| `2026-12-31` | [EWO-Lambo Gated 180 天多周期回测、消融与双策略组合诊断报告](2026-12-31-ewo-lambo-gated-180d-optimization.md) | Binance USD-M 30 币 / `2026-07-01 .. 2026-12-31`（180 天，含真实 8H 资金费率，同期 BTC `-12.88%`） | ① `15m/4h S2 Long-Only + BlockBL + $250×8`（方案 B）L3 净收益 `+$284.32`（现网 `5m` 的 **11.9×**，Sharpe `4.11`，MaxDD `1.51%`，4 段 OOS 零亏损），已滚动上线；② 叠加 `1h/4h S1 StrictWL Both`（`ρ=+0.03`）后 L3 净收益升至 `+$425.96 ~ +$455.35`（`+8.52% ~ +9.11%`），日内 MaxDD 维持 `1.53% ~ 1.55%`，Sharpe `4.70`；③ 实测排除现版 `cs-chanlun-alpha`（`4h`/`1h` L3 分别亏 `-8.91%`/`-8.16%`，Sharpe `-0.79`/`-0.73`） |
