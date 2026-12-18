#![cfg(feature = "parquet-catalog")]

use std::{fs, path::PathBuf, process::Command};

use mountainsea_core::{CANONICAL_PARQUET_LAYOUT_V1, DatasetManifestV1};

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mountainsea-cli"))
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
}

#[test]
fn cli_catalog_import_inspect_and_validate_parquet_backtest_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let catalog_dir = dir.path().join("native-bar-catalog");
    let manifest_path = dir.path().join("manifest.json");
    let state_dir = dir.path().join("control-state");

    let csv_spec = workspace_root()
        .join("examples")
        .join("binance-usdm-btc-backtest-native-bar.toml");

    // 1. Import CSV backtest dataset + instrument into canonical ParquetDataCatalog.
    let import = cli()
        .args(["catalog", "import", "--from-spec"])
        .arg(&csv_spec)
        .arg("--catalog")
        .arg(&catalog_dir)
        .args(["--dataset-id", "cli-native-bars-1m", "--manifest"])
        .arg(&manifest_path)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        import.status.success(),
        "catalog import failed: {}",
        String::from_utf8_lossy(&import.stderr)
    );
    let imported: DatasetManifestV1 = serde_json::from_slice(&import.stdout).unwrap();
    assert_eq!(imported.dataset_id, "cli-native-bars-1m");
    assert_eq!(imported.layout, CANONICAL_PARQUET_LAYOUT_V1);
    assert!(
        imported
            .instruments
            .contains(&"BTCUSDT-PERP.BINANCE".to_owned())
    );
    assert!(imported.data_families.contains(&"bars".to_owned()));
    assert!(imported.total_rows >= 60);
    assert!(manifest_path.exists());

    // 2. Simulate concurrent catalog_capture active segment file and inspect via file:// URI.
    let active_part = catalog_dir
        .join("data")
        .join("bars")
        .join("BTCUSDT-PERP.BINANCE-1-MINUTE-LAST-EXTERNAL")
        .join("in-progress.parquet.part");
    fs::write(&active_part, b"unsealed-active-segment").unwrap();

    let catalog_posix = catalog_dir.to_string_lossy().replace('\\', "/");
    let file_uri = if catalog_posix.starts_with('/') {
        format!("file://{catalog_posix}")
    } else {
        format!("file:///{catalog_posix}")
    };

    let inspect = cli()
        .args(["catalog", "inspect", &file_uri])
        .output()
        .unwrap();
    assert!(
        inspect.status.success(),
        "catalog inspect failed: {}",
        String::from_utf8_lossy(&inspect.stderr)
    );
    let inspect_stdout = String::from_utf8_lossy(&inspect.stdout);
    assert!(inspect_stdout.contains("layout: rust_canonical_only"));
    assert!(inspect_stdout.contains("active_part_files (1 unsealed"));
    assert!(inspect_stdout.contains(&imported.manifest_blake3_hex));

    // 3. Validate and submit a parquet_catalog backtest TOML pointing to the catalog.
    let parquet_spec_path = dir.path().join("parquet-native-bar.toml");
    let parquet_spec = format!(
        r#"
schema_version = 1
run_id = "cli-parquet-native-bar"
trading_profile = "backtest"

[strategy]
key = "native.bar-ema"
version = "1.0.0"

[strategy.parameters]
fast_period = 5
slow_period = 15
trade_size = "0.010"
reduce_only_exit = true
close_on_stop = false

[venue]
venue = "binance"
product = "usd_m"
oms_type = "netting"
account_type = "margin"
book_type = "l1_mbp"
starting_balance = "10000.00"
base_currency = "USDT"
maker_fee_bps = "2"
taker_fee_bps = "5"

[instrument]
id = "BTCUSDT-PERP.BINANCE"
raw_symbol = "BTCUSDT"
base_currency = "BTC"
quote_currency = "USDT"
settlement_currency = "USDT"
price_precision = 2
size_precision = 3
price_increment = "0.10"
size_increment = "0.001"

[data]
format = "parquet_catalog"
path = "{file_uri}"
data_types = ["bar"]
bar_interval = "1m"
chunk_size = 25

[risk]
profile = "backtest-default"
"#
    );
    fs::write(&parquet_spec_path, parquet_spec).unwrap();

    let validate = cli()
        .arg("validate-backtest")
        .arg(&parquet_spec_path)
        .output()
        .unwrap();
    assert!(
        validate.status.success(),
        "validate-backtest failed: {}",
        String::from_utf8_lossy(&validate.stderr)
    );
    assert!(String::from_utf8_lossy(&validate.stdout).contains("parquet-catalog"));

    let submit = cli()
        .args(["control", "submit-backtest"])
        .arg(&parquet_spec_path)
        .args(["--idempotency-key", "cli-pq-submit-1", "--state-dir"])
        .arg(&state_dir)
        .output()
        .unwrap();
    assert!(
        submit.status.success(),
        "control submit-backtest failed: {}",
        String::from_utf8_lossy(&submit.stderr)
    );
    assert!(String::from_utf8_lossy(&submit.stdout).contains("run_id=cli-parquet-native-bar"));
}
