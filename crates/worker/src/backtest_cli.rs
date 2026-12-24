use std::{env, ffi::OsString, path::PathBuf};

use crate::WorkerRole;
use mountainsea_backtest::{format_spec_hash_hex, validate_backtest_spec};
use mountainsea_core::config::{canonical_backtest_spec_hash, parse_backtest_run_file_safe};

#[derive(Debug, PartialEq, Eq)]
enum Command {
    ValidateBacktest(PathBuf),
    RunBacktest {
        spec_path: PathBuf,
        report_path: Option<PathBuf>,
        fills_csv_path: Option<PathBuf>,
        html_path: Option<PathBuf>,
    },
    RunControlJob {
        state_dir: PathBuf,
        run_id: Option<String>,
        data_base_dir: Option<PathBuf>,
        artifact_dir: Option<PathBuf>,
    },
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Command, &'static str> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Err("missing command");
    };
    match command.to_str() {
        Some("validate-backtest") => {
            let Some(path) = args.next() else {
                return Err("missing backtest-spec path");
            };
            if args.next().is_some() {
                return Err("unexpected argument");
            }
            Ok(Command::ValidateBacktest(PathBuf::from(path)))
        }
        Some("run-backtest") => {
            let Some(path) = args.next() else {
                return Err("missing backtest-spec path");
            };
            let mut report_path = None;
            let mut fills_csv_path = None;
            let mut html_path = None;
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
                    Some("--html") => {
                        if html_path.is_some() {
                            return Err("duplicate --html argument");
                        }
                        let Some(output) = args.next() else {
                            return Err("missing path after --html");
                        };
                        html_path = Some(PathBuf::from(output));
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            Ok(Command::RunBacktest {
                spec_path: PathBuf::from(path),
                report_path,
                fills_csv_path,
                html_path,
            })
        }
        Some("run-control-job") => {
            let mut state_dir: Option<PathBuf> = None;
            let mut run_id: Option<String> = None;
            let mut data_base_dir: Option<PathBuf> = None;
            let mut artifact_dir: Option<PathBuf> = None;
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--state-dir") => {
                        if state_dir.is_some() {
                            return Err("duplicate --state-dir argument");
                        }
                        let Some(dir) = args.next() else {
                            return Err("missing path after --state-dir");
                        };
                        state_dir = Some(PathBuf::from(dir));
                    }
                    Some("--run-id") => {
                        if run_id.is_some() {
                            return Err("duplicate --run-id argument");
                        }
                        let Some(value) = args.next() else {
                            return Err("missing value after --run-id");
                        };
                        let value = value.into_string().map_err(|_| "non-utf8 --run-id")?;
                        if value.trim().is_empty() {
                            return Err("empty --run-id");
                        }
                        run_id = Some(value);
                    }
                    Some("--data-base-dir") => {
                        if data_base_dir.is_some() {
                            return Err("duplicate --data-base-dir argument");
                        }
                        let Some(dir) = args.next() else {
                            return Err("missing path after --data-base-dir");
                        };
                        data_base_dir = Some(PathBuf::from(dir));
                    }
                    Some("--artifact-dir") => {
                        if artifact_dir.is_some() {
                            return Err("duplicate --artifact-dir argument");
                        }
                        let Some(dir) = args.next() else {
                            return Err("missing path after --artifact-dir");
                        };
                        artifact_dir = Some(PathBuf::from(dir));
                    }
                    _ => return Err("unexpected argument"),
                }
            }
            let Some(state_dir) = state_dir else {
                return Err("missing required --state-dir");
            };
            Ok(Command::RunControlJob {
                state_dir,
                run_id,
                data_base_dir,
                artifact_dir,
            })
        }
        _ => Err("unknown command"),
    }
}

/// Executes the MountainSea backtest worker CLI using current process arguments, returning the
/// process exit code (`0` on success, `2` on error).
///
/// Open-Core host binaries (e.g. `alpha-backtest-worker`) call this after installing their
/// compile-time strategy providers once at startup.
#[must_use]
pub fn run_backtest_worker_from_env() -> i32 {
    let mut args = env::args_os();
    let _program = args.next();
    match run_backtest_worker_args(args) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("mountainsea backtest worker: {error}");
            2
        }
    }
}

/// Executes the MountainSea backtest worker CLI for an explicit argument iterator (excluding
/// `argv[0]`).
pub fn run_backtest_worker_args(
    args: impl IntoIterator<Item = OsString>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _role = WorkerRole::Backtest;
    let command = parse_args(args).map_err(|_| {
        "usage:\n  mountainsea-backtest-worker validate-backtest <backtest-spec.toml>\n  mountainsea-backtest-worker run-backtest <backtest-spec.toml> [--report <output.json>] [--fills-csv <fills.csv>] [--html <report.html>]\n  mountainsea-backtest-worker run-control-job --state-dir <dir> [--run-id <id>] [--data-base-dir <dir>] [--artifact-dir <dir>]"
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
            html_path,
        } => run_backtest(spec_path, report_path, fills_csv_path, html_path),
        Command::RunControlJob {
            state_dir,
            run_id,
            data_base_dir,
            artifact_dir,
        } => run_control_job(state_dir, run_id, data_base_dir, artifact_dir),
    }
}

#[cfg(feature = "backtest-engine")]
fn run_backtest(
    spec_path: PathBuf,
    report_path: Option<PathBuf>,
    fills_csv_path: Option<PathBuf>,
    html_path: Option<PathBuf>,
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
    if let Some(html_output) = html_path {
        let html = report.render_html();
        write_artifact(&html_output, &html)?;
    }
    println!(
        "backtest completed: run_id={} strategy={}@{} quotes={} bars={} orders={} fills={} spec_hash={} canonical_digest={}",
        report.run_id,
        report.strategy_key,
        report.strategy_version,
        report.quotes_processed,
        report.bars_processed,
        report.total_orders,
        report.fills_observed,
        report.spec_hash_hex,
        report.canonical_result_digest
    );
    Ok(())
}

#[cfg(feature = "backtest-engine")]
fn run_control_job(
    state_dir: PathBuf,
    run_id: Option<String>,
    data_base_dir: Option<PathBuf>,
    artifact_dir: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    use mountainsea_control::{BacktestOutcomeProjection, LocalRunControl, WorkerStateProjection};
    use mountainsea_core::{RunId, RunState};

    let control = LocalRunControl::in_state_dir(&state_dir);
    let target = run_id.map(RunId);
    let Some(claimed) = control.claim_backtest_job(target.as_ref())? else {
        println!("no pending backtest job to claim in control state");
        return Ok(());
    };

    let base_dir = data_base_dir.unwrap_or_else(|| {
        claimed
            .data_base_dir
            .as_deref()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    });
    let output_dir = artifact_dir.unwrap_or_else(|| {
        state_dir
            .join("artifacts")
            .join(&claimed.run_id.0)
            .join(format!("gen-{}", claimed.generation))
    });

    for (next_state, detail) in [
        (RunState::Starting, "initializing backtest engine"),
        (RunState::Ready, "backtest engine inputs validated"),
        (
            RunState::Running,
            "executing offline deterministic backtest",
        ),
    ] {
        control.record_worker_state(WorkerStateProjection {
            run_id: claimed.run_id.clone(),
            generation: claimed.generation,
            spec_hash: claimed.spec_hash,
            next_state,
            detail: Some(detail.into()),
            failure_reason: None,
        })?;
    }

    match mountainsea_backtest::execute_backtest_spec(&claimed.spec, &base_dir) {
        Ok(report) => {
            let report_path = output_dir.join("report.json");
            let fills_csv_path = output_dir.join("fills.csv");
            let html_report_path = output_dir.join("report.html");
            write_artifact(&report_path, &report.to_pretty_json()?)?;
            write_artifact(&fills_csv_path, &report.render_fills_csv())?;
            write_artifact(&html_report_path, &report.render_html())?;

            let record = control.record_backtest_outcome(BacktestOutcomeProjection {
                run_id: claimed.run_id.clone(),
                generation: claimed.generation,
                spec_hash: claimed.spec_hash,
                canonical_result_digest: report.canonical_result_digest.clone(),
                report_path: Some(report_path.display().to_string()),
                fills_csv_path: Some(fills_csv_path.display().to_string()),
                quotes_processed: report.quotes_processed,
                bars_processed: report.bars_processed,
                total_orders: report.total_orders,
                fills_observed: report.fills_observed,
            })?;
            println!(
                "control backtest completed: run_id={} generation={} command_id={} state={} quotes={} bars={} orders={} fills={} canonical_digest={} report_path={} fills_csv_path={}",
                record.run_id.0,
                record.generation,
                claimed.command_id,
                record.observed_state.as_str(),
                report.quotes_processed,
                report.bars_processed,
                report.total_orders,
                report.fills_observed,
                report.canonical_result_digest,
                report_path.display(),
                fills_csv_path.display()
            );
            Ok(())
        }
        Err(error) => {
            let reason = error.to_string();
            let _ = control.record_worker_state(WorkerStateProjection {
                run_id: claimed.run_id.clone(),
                generation: claimed.generation,
                spec_hash: claimed.spec_hash,
                next_state: RunState::Failed,
                detail: Some("offline backtest execution failed".into()),
                failure_reason: Some(reason.clone()),
            });
            Err(reason.into())
        }
    }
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
    _html_path: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "backtest-engine feature is not compiled; rebuild mountainsea-worker with --features backtest-engine"
            .into(),
    )
}

#[cfg(not(feature = "backtest-engine"))]
fn run_control_job(
    _state_dir: PathBuf,
    _run_id: Option<String>,
    _data_base_dir: Option<PathBuf>,
    _artifact_dir: Option<PathBuf>,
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
    fn parses_validate_run_and_control_job_commands() {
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
                html_path: None,
            })
        );
        assert_eq!(
            parse_args(args(&[
                "run-backtest",
                "bt.toml",
                "--report",
                "out.json",
                "--fills-csv",
                "fills.csv",
                "--html",
                "report.html"
            ])),
            Ok(Command::RunBacktest {
                spec_path: PathBuf::from("bt.toml"),
                report_path: Some(PathBuf::from("out.json")),
                fills_csv_path: Some(PathBuf::from("fills.csv")),
                html_path: Some(PathBuf::from("report.html")),
            })
        );
        assert_eq!(
            parse_args(args(&[
                "run-control-job",
                "--state-dir",
                "state",
                "--run-id",
                "bt-1",
                "--data-base-dir",
                "examples",
                "--artifact-dir",
                "artifacts"
            ])),
            Ok(Command::RunControlJob {
                state_dir: PathBuf::from("state"),
                run_id: Some("bt-1".into()),
                data_base_dir: Some(PathBuf::from("examples")),
                artifact_dir: Some(PathBuf::from("artifacts")),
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
        assert!(parse_args(args(&["run-backtest", "bt.toml", "--html"])).is_err());
        assert!(parse_args(args(&["run-backtest"])).is_err());
        assert!(parse_args(args(&["run-control-job"])).is_err());
        assert!(parse_args(args(&["run-control-job", "--state-dir"])).is_err());
        assert!(
            parse_args(args(&[
                "run-control-job",
                "--state-dir",
                "s",
                "--run-id",
                ""
            ]))
            .is_err()
        );
    }

    #[test]
    fn library_entrypoint_rejects_invalid_args_cleanly() {
        assert!(super::run_backtest_worker_args(args(&["unknown-cmd"])).is_err());
    }
}
