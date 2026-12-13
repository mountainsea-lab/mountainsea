//! Compile-only API matrix for Binance USD-M data/live execution, Sandbox simulated
//! execution, and catalog-driven backtests.
//!
//! 本文件只用于验证当前 Nautilus revision 的 Rust public API 能否通过类型检查。
//! 不要运行该 binary：Live builder 虽然未启动，但 live config/factory 仅用于
//! API 编译验证，不能被误当作可直接运行的安全示例。

use nautilus_backtest::{
    config::{BacktestDataConfig, BacktestRunConfig, BacktestVenueConfig},
    node::BacktestNode,
};
use nautilus_binance::{
    common::{
        consts::BINANCE_CLIENT_ID,
        enums::{BinanceEnvironment, BinanceProductType},
    },
    config::{BinanceDataClientConfig, BinanceExecutionClientConfig},
    factories::{BinanceDataClientFactory, BinanceExecutionClientFactory},
};
use nautilus_common::enums::Environment;
use nautilus_live::node::LiveNode;
use nautilus_model::{
    enums::{AccountType, BookType, OmsType},
    identifiers::{AccountId, TraderId, Venue},
    types::{Currency, Money},
};
use nautilus_sandbox::{SandboxExecutionClientConfig, SandboxExecutionClientFactory};
use rust_decimal::Decimal;

fn main() -> anyhow::Result<()> {
    // Binance USD-M 公共行情允许匿名连接。此 config 只构造，不会建立 WebSocket。
    let data_config = BinanceDataClientConfig {
        product_type: BinanceProductType::UsdM,
        environment: BinanceEnvironment::Live,
        api_key: None,
        api_secret: None,
        ..Default::default()
    };

    // 正式盘执行配置只验证类型和 factory API。这里没有 API 凭证，也不会启动 client。
    let usd = Currency::USD();
    let live_execution_config = BinanceExecutionClientConfig {
        account_id: AccountId::from("BINANCE-LIVE-ACCOUNT"),
        product_type: BinanceProductType::UsdM,
        environment: BinanceEnvironment::Live,
        ..Default::default()
    };
    let live_execution_factory = BinanceExecutionClientFactory::new();

    // Paper 使用本地 Sandbox matching engine，与 Binance venue execution factory 分离。
    // 初始余额、账户/OMS、杠杆和 order book 类型均显式填入，避免依赖隐式假设。
    let paper_config = SandboxExecutionClientConfig {
        account_id: AccountId::from("BINANCE-PAPER"),
        venue: Venue::new("BINANCE"),
        starting_balances: vec![Money::new(10_000.0, usd)],
        base_currency: Some(usd),
        oms_type: OmsType::Netting,
        account_type: AccountType::Margin,
        default_leverage: Decimal::ONE,
        leverages: Default::default(),
        book_type: BookType::L1_MBP,
        ..Default::default()
    };

    // 保留一次独立 factory/config 类型检查，避免把 Live execution 混入 Paper 注册列表。
    let _live_registration = (
        Some((*BINANCE_CLIENT_ID).to_string()),
        live_execution_factory,
        live_execution_config.clone(),
    );

    // Backtest 使用本地 catalog 的历史 QuoteTick 和模拟账户；路径仅为占位符。
    // 本 spike 不读取 catalog，也不调用 BacktestNode::build/run。
    let backtest_venue = BacktestVenueConfig::builder()
        .name(ustr::Ustr::from("BINANCE"))
        .oms_type(OmsType::Netting)
        .account_type(AccountType::Margin)
        .book_type(BookType::L1_MBP)
        .starting_balances(vec!["10_000 USD".to_string()])
        .build()?;
    let backtest_data = BacktestDataConfig::builder()
        .data_type(nautilus_model::data::NautilusDataType::QuoteTick)
        .catalog(nautilus_persistence::config::DataCatalogConfig::new(
            "./catalog".to_string(),
            None,
            None,
        ))
        .instrument_id(nautilus_model::identifiers::InstrumentId::from(
            "BTCUSDT-PERP.BINANCE",
        ))
        .build()?;
    let backtest_run = BacktestRunConfig::builder()
        .id("spike-backtest".to_string())
        .venues(vec![backtest_venue])
        .data(vec![backtest_data])
        .build()?;
    // BacktestNode 的 public module 在当前版本由 `streaming` feature 暴露。
    // 构造 builder 只检查 API，不触发目录访问或回测执行。
    let _backtest_node_builder = BacktestNode::builder(vec![backtest_run]);

    // Paper profile：只注册 Binance 行情和 Sandbox 模拟执行。
    // 这里只构造 LiveNodeBuilder，不调用 build、run 或任何 client start 方法。
    let _builder = LiveNode::builder(TraderId::from("SPIKE-001"), Environment::Live)?
        .add_data_client(
            Some((*BINANCE_CLIENT_ID).to_string()),
            Box::new(BinanceDataClientFactory::new()),
            Box::new(data_config),
        )?
        .add_simulated_exec_client(
            Some("BINANCE-PAPER-SIM".to_string()),
            Box::new(SandboxExecutionClientFactory::new()),
            Box::new(paper_config),
        )?;

    // Live profile 单独验证 add_exec_client 注册签名；不与 Paper builder 共用，
    // 不调用 build/run，不连接 Binance，也不读取或提供真实执行凭证。
    let _live_builder = LiveNode::builder(TraderId::from("SPIKE-LIVE"), Environment::Live)?
        .add_exec_client(
            Some("BINANCE-LIVE-EXECUTION".to_string()),
            Box::new(BinanceExecutionClientFactory::new()),
            Box::new(live_execution_config),
        )?;
    Ok(())
}
