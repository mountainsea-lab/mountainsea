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

fn run_paper(path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string(path)?;
    let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
    mountainsea_core::config::validate_static(&spec)?;
    let prepared = mountainsea_worker::bootstrap::prepare_local_public_paper(spec)?;
    eprintln!(
        "Starting explicit Paper/Sandbox smoke run: Binance public market data only; no credentials; no live execution."
    );
    let runtime = mountainsea_nautilus::get_nautilus_runtime();
    runtime.block_on(mountainsea_nautilus::run_paper_node(
        prepared.into_registrations(),
    ))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Command, parse_args};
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
}
