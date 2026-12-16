use std::{env, ffi::OsString, path::PathBuf};

use mountainsea_backtest::{format_spec_hash_hex, validate_backtest_spec};
use mountainsea_core::config::{canonical_backtest_spec_hash, parse_backtest_run_file_safe};
use mountainsea_worker::WorkerRole;

#[derive(Debug, PartialEq, Eq)]
enum Command {
    ValidateBacktest(PathBuf),
    RunBacktest {
        spec_path: PathBuf,
        report_path: Option<PathBuf>,
        fills_csv_path: Option<PathBuf>,
    },
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Command, &'static str> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Err("missing command");
    };
    let Some(path) = args.next() else {
        return Err("missing backtest-spec path");
    };
    match command.to_str() {
        Some("validate-backtest") => {
            if args.next().is_some() {
                return Err("unexpected argument");
            }
            Ok(Command::ValidateBacktest(PathBuf::from(path)))
        }
        Some("run-backtest") => {
            let mut report_path = None;
            let mut fills_csv_path = None;
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--report") => {
                        if report_path.is_some() {
                            return Err("duplicate --report argument");
                        }
                        let Some(output) = args.next() else {
                            return Err("missing path after --report");
                        };
                        report_path = Some(PathBuf::from(output));
                    }
                    Some("--fills-csv") => {
                        if fills_csv_path.is_some() {
                            return Err("duplicate --fills-csv argument");
                        }
                        let Some(output) = args.next() else {
                            return Err("missing path after --fills-csv");
                        };
                        fills_csv_path = Some(PathBuf::from(output));
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            Ok(Command::RunBacktest {
                spec_path: PathBuf::from(path),
                report_path,
                fills_csv_path,
            })
        }
        _ => Err("unknown command"),
    }
}

fn main() {
    let _role = WorkerRole::Backtest;
    if let Err(error) = run() {
        eprintln!("mountainsea backtest worker: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args_os();
    let _program = args.next();
    let command = parse_args(args).map_err(|_| {
        "usage: mountainsea-backtest-worker <validate-backtest|run-backtest> <backtest-spec.toml> [--report <output.json>] [--fills-csv <fills.csv>]"
    })?;
    match command {
        Command::ValidateBacktest(path) => {
            let text = std::fs::read_to_string(path)?;
            let spec = parse_backtest_run_file_safe(&text)?;
            validate_backtest_spec(&spec)?;
            let hash_hex = format_spec_hash_hex(canonical_backtest_spec_hash(&spec));
            println!(
                "static backtest configuration validated for run {} strategy={}@{} spec_hash={} (no dataset loaded, no engine started)",
                spec.run_id.0, spec.strategy.key, spec.strategy.version, hash_hex
            );
            Ok(())
        }
        Command::RunBacktest {
            spec_path,
            report_path,
            fills_csv_path,
        } => run_backtest(spec_path, report_path, fills_csv_path),
    }
}

#[cfg(feature = "backtest-engine")]
fn run_backtest(
    spec_path: PathBuf,
    report_path: Option<PathBuf>,
    fills_csv_path: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let report = mountainsea_backtest::execute_backtest_file(&spec_path)?;
    if let Some(output_path) = report_path {
        let json = report.to_pretty_json()?;
        write_artifact(&output_path, &json)?;
    }
    if let Some(csv_path) = fills_csv_path {
        let csv = report.render_fills_csv();
        write_artifact(&csv_path, &csv)?;
    }
    println!(
        "backtest completed: run_id={} strategy={}@{} quotes={} orders={} fills={} spec_hash={} canonical_digest={}",
        report.run_id,
        report.strategy_key,
        report.strategy_version,
        report.quotes_processed,
        report.total_orders,
        report.fills_observed,
        report.spec_hash_hex,
        report.canonical_result_digest
    );
    Ok(())
}

#[cfg(feature = "backtest-engine")]
fn write_artifact(path: &std::path::Path, content: &str) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, content)
}

#[cfg(not(feature = "backtest-engine"))]
fn run_backtest(
    _spec_path: PathBuf,
    _report_path: Option<PathBuf>,
    _fills_csv_path: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "backtest-engine feature is not compiled; rebuild mountainsea-worker with --features backtest-engine"
            .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::{Command, parse_args};
    use std::{ffi::OsString, path::PathBuf};

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_validate_and_run_commands_with_optional_report() {
        assert_eq!(
            parse_args(args(&["validate-backtest", "bt.toml"])),
            Ok(Command::ValidateBacktest(PathBuf::from("bt.toml")))
        );
        assert_eq!(
            parse_args(args(&["run-backtest", "bt.toml"])),
            Ok(Command::RunBacktest {
                spec_path: PathBuf::from("bt.toml"),
                report_path: None,
                fills_csv_path: None,
            })
        );
        assert_eq!(
            parse_args(args(&[
                "run-backtest",
                "bt.toml",
                "--report",
                "out.json",
                "--fills-csv",
                "fills.csv"
            ])),
            Ok(Command::RunBacktest {
                spec_path: PathBuf::from("bt.toml"),
                report_path: Some(PathBuf::from("out.json")),
                fills_csv_path: Some(PathBuf::from("fills.csv")),
            })
        );
    }

    #[test]
    fn rejects_invalid_arguments_and_live_or_paper_commands() {
        assert!(parse_args(args(&["paper-run", "bt.toml"])).is_err());
        assert!(parse_args(args(&["live", "bt.toml"])).is_err());
        assert!(parse_args(args(&["validate-backtest", "bt.toml", "--report", "x"])).is_err());
        assert!(parse_args(args(&["run-backtest", "bt.toml", "--report"])).is_err());
        assert!(parse_args(args(&["run-backtest", "bt.toml", "--fills-csv"])).is_err());
        assert!(parse_args(args(&["run-backtest"])).is_err());
    }
}
