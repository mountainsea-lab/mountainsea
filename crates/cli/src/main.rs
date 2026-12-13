use std::process::ExitCode;

use mountainsea_cli::{CliError, validate_file};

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
        [command] if command == "--help" || command == "-h" => Ok(
            "Usage: mountainsea-cli validate <path>\nPerforms local static validation only.".into(),
        ),
        _ => Err(CliError::InvalidArguments),
    }
}
