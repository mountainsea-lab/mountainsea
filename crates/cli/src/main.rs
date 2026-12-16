use std::process::ExitCode;

use mountainsea_cli::{
    CliError, diff_report_files, render_report_summary_file, validate_backtest_file, validate_file,
};

fn main() -> ExitCode {
    match run(std::env::args().skip(1).collect()) {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<String>) -> Result<String, CliError> {
    match args.as_slice() {
        [command, path] if command == "validate" => {
            let report = validate_file(path.as_ref())?;
            Ok(format!(
                "Static validation passed. run_id={} profile={} data_clients={:?} execution={} capabilities={:?}. {}",
                report.run_id,
                report.profile,
                report.data_client_ids,
                report.execution_client_id,
                report.capabilities,
                report.notice
            ))
        }
        [command, path] if command == "validate-backtest" => {
            let report = validate_backtest_file(path.as_ref())?;
            Ok(format!(
                "Static backtest validation passed. run_id={} profile={} strategy={}@{} instrument={} spec_hash={} capabilities={:?}. {}",
                report.run_id,
                report.profile,
                report.strategy_key,
                report.strategy_version,
                report.instrument_id,
                report.spec_hash_hex,
                report.capabilities,
                report.notice
            ))
        }
        [command, path] if command == "report-summary" => render_report_summary_file(path.as_ref()),
        [command, baseline, candidate] if command == "diff-reports" => {
            let (_diff, markdown) = diff_report_files(baseline.as_ref(), candidate.as_ref())?;
            Ok(markdown)
        }
        [command] if command == "--help" || command == "-h" => Ok(
            "Usage:\n  mountainsea-cli validate <paper-spec.toml>\n  mountainsea-cli validate-backtest <backtest-spec.toml>\n  mountainsea-cli report-summary <report.json>\n  mountainsea-cli diff-reports <baseline.json> <candidate.json>\nPerforms local offline validation and report inspection only.".into(),
        ),
        _ => Err(CliError::InvalidArguments),
    }
}
