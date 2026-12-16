use std::{env, ffi::OsString, path::PathBuf};

#[derive(Debug, PartialEq, Eq)]
enum Command {
    ValidatePaper(PathBuf),
    PaperRun(PathBuf),
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Command, &'static str> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Err("missing command");
    };
    let Some(path) = args.next() else {
        return Err("missing run-spec path");
    };
    if args.next().is_some() {
        return Err("unexpected argument");
    }
    match command.to_str() {
        Some("validate-paper") => Ok(Command::ValidatePaper(PathBuf::from(path))),
        Some("paper-run") => Ok(Command::PaperRun(PathBuf::from(path))),
        _ => Err("unknown command"),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("mountainsea trading worker: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args_os();
    let _program = args.next();
    let command = parse_args(args).map_err(
        |_| "usage: mountainsea-trading-worker <validate-paper|paper-run> <run-spec.toml>",
    )?;
    match command {
        Command::ValidatePaper(path) => {
            let text = std::fs::read_to_string(path)?;
            let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
            mountainsea_core::config::validate_static(&spec)?;
            eprintln!(
                "static configuration validated for run {} (no network or runtime started)",
                spec.run_id.0
            );
        }
        Command::PaperRun(path) => run_paper(path)?,
    }
    Ok(())
}

fn parse_deployment_transport(
    proxy_env: Option<String>,
) -> Result<mountainsea_trading::DataTransportOptions, &'static str> {
    match proxy_env {
        None => Ok(mountainsea_trading::DataTransportOptions::new()),
        Some(raw) if raw.trim().is_empty() => Ok(mountainsea_trading::DataTransportOptions::new()),
        Some(raw) => {
            let proxy = mountainsea_trading::DataProxyUrl::parse(raw).map_err(
                |_| "invalid MOUNTAINSEA_DATA_PROXY_URL (expected http:// or https:// proxy URL)",
            )?;
            Ok(mountainsea_trading::DataTransportOptions::with_proxy(proxy))
        }
    }
}

fn run_paper(path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string(path)?;
    let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
    mountainsea_core::config::validate_static(&spec)?;
    let transport = parse_deployment_transport(env::var("MOUNTAINSEA_DATA_PROXY_URL").ok())?;
    let prepared =
        mountainsea_worker::bootstrap::prepare_local_public_paper_with_transport(spec, &transport)?;
    if transport.has_proxy() {
        eprintln!(
            "Using explicit worker deployment data proxy from MOUNTAINSEA_DATA_PROXY_URL (value redacted)."
        );
    }
    eprintln!(
        "Starting explicit Paper/Sandbox smoke run: Binance public market data only; no credentials; no live execution."
    );
    let outcome = prepared.into_prepared().run_blocking()?;
    match outcome {
        mountainsea_trading::PaperRunOutcome::Stopped { report } => {
            eprintln!(
                "Paper runtime stopped cleanly: phase={:?} data_clients={:?} ready_instruments={:?} first_market_data={}",
                report.phase,
                report.connected_data_clients,
                report.ready_instruments,
                report.first_market_data_observed
            );
            Ok(())
        }
        mountainsea_trading::PaperRunOutcome::StopIncomplete {
            report,
            finalization_completed,
        } => Err(format!(
            "Paper runtime shutdown incomplete: phase={:?} finalization_completed={finalization_completed}",
            report.phase
        )
        .into()),
        mountainsea_trading::PaperRunOutcome::Failed { failure, report } => Err(format!(
            "Paper runtime failed: failure={failure:?} phase={:?}",
            report.phase
        )
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, parse_args, parse_deployment_transport};
    use std::{ffi::OsString, path::PathBuf};

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_static_validation_without_runtime_side_effects() {
        assert_eq!(
            parse_args(args(&["validate-paper", "run.toml"])),
            Ok(Command::ValidatePaper(PathBuf::from("run.toml")))
        );
    }

    #[test]
    fn parses_explicit_paper_run_without_starting_it() {
        assert_eq!(
            parse_args(args(&["paper-run", "run.toml"])),
            Ok(Command::PaperRun(PathBuf::from("run.toml")))
        );
    }

    #[test]
    fn rejects_unknown_missing_and_extra_arguments() {
        assert!(parse_args(args(&["live", "run.toml"])).is_err());
        assert!(parse_args(args(&["paper-run"])).is_err());
        assert!(parse_args(args(&["paper-run", "run.toml", "extra"])).is_err());
    }

    #[test]
    fn parses_optional_deployment_proxy_without_echoing_invalid_credentials() {
        assert!(!parse_deployment_transport(None).unwrap().has_proxy());
        assert!(
            !parse_deployment_transport(Some("   ".into()))
                .unwrap()
                .has_proxy()
        );
        assert!(
            parse_deployment_transport(Some("http://127.0.0.1:7897".into()))
                .unwrap()
                .has_proxy()
        );
        let err =
            parse_deployment_transport(Some("socks5://user:TOP_SECRET@127.0.0.1:7897".into()))
                .unwrap_err();
        assert!(!err.contains("TOP_SECRET"));
    }
}
