use std::{env, path::PathBuf, process::ExitCode};

use mountainsea_cli::{
    CliError, ControlTarget, DEFAULT_CONTROL_STATE_DIR, approve_live_run_file_with_target,
    diff_report_files, format_audit_text, format_dataset_manifest_text, format_fills_text,
    format_live_approval_text, format_live_approvals_text, format_orders_text, format_outbox_text,
    format_run_list_text, format_run_record_text, format_runtime_control_result_text,
    format_stop_result_text, format_submit_result_text, format_telemetry_text,
    get_run_status_with_target, import_catalog_from_csv, import_catalog_from_spec_file,
    inspect_catalog_path, list_control_audit_with_target, list_control_fills_with_target,
    list_control_orders_with_target, list_control_outbox_with_target,
    list_control_runs_with_target, list_live_approvals_with_target, record_backtest_report_file,
    record_worker_state_with_target, render_report_html_file, render_report_summary_file,
    request_runtime_control_with_target, request_stop_run_with_target,
    submit_backtest_run_with_target, submit_live_run_with_target, submit_paper_run_with_target,
    validate_backtest_file, validate_file,
};
use mountainsea_control::{RuntimeControlAction, WorkerStopPolicyV1};
use mountainsea_core::{BacktestDataFormat, BarInterval, RunState};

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
        [command, rest @ ..] if command == "report-html" => run_report_html(rest),
        [command, baseline, candidate] if command == "diff-reports" => {
            let (_diff, markdown) = diff_report_files(baseline.as_ref(), candidate.as_ref())?;
            Ok(markdown)
        }
        [command, rest @ ..] if command == "catalog" => run_catalog(rest),
        [command, rest @ ..] if command == "control" => run_control(rest),
        [command] if command == "--help" || command == "-h" => Ok(main_help().into()),
        _ => Err(CliError::InvalidArguments),
    }
}

fn main_help() -> &'static str {
    "Usage:\n  mountainsea-cli validate <paper-spec.toml>\n  mountainsea-cli validate-backtest <backtest-spec.toml>\n  mountainsea-cli report-summary <report.json>\n  mountainsea-cli report-html <report.json> --out <report.html>\n  mountainsea-cli diff-reports <baseline.json> <candidate.json>\n  mountainsea-cli catalog <import|inspect> ...\n  mountainsea-cli control <approve|approvals|submit-paper|submit-live|submit-backtest|stop|pause|resume|cancel-orders|flatten|record-state|record-backtest-report|status|telemetry|orders|fills|list|outbox|audit> ...\nPerforms local offline validation, report inspection, Parquet catalog management, and local control-plane state management."
}

fn run_report_html(args: &[String]) -> Result<String, CliError> {
    let Some((report_path, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut out_path: Option<PathBuf> = None;
    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--out" => {
                out_path = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let out_path = out_path.ok_or(CliError::InvalidArguments)?;
    let bytes = render_report_html_file(report_path.as_ref(), &out_path)?;
    Ok(format!(
        "Standalone HTML report written to {} ({bytes} bytes, zero external resources).",
        out_path.display()
    ))
}

fn catalog_help() -> &'static str {
    "Usage:\n  mountainsea-cli catalog import --from-spec <csv-backtest-spec.toml> --catalog <catalog-dir> [--dataset-id <id>] [--manifest <manifest.json>] [--json]\n  mountainsea-cli catalog import --csv <path.csv> --format <quote_csv|bar_csv> --instrument <ID> --catalog <catalog-dir> [--bar-interval <1m|...>] [--price-precision <n>] [--size-precision <n>] [--price-increment <dec>] [--size-increment <dec>] [--dataset-id <id>] [--manifest <manifest.json>] [--json]\n  mountainsea-cli catalog inspect <catalog-path-or-file-uri> [--dataset-id <id>] [--manifest <manifest.json>] [--json]"
}

fn run_catalog(args: &[String]) -> Result<String, CliError> {
    let Some((subcommand, rest)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    match subcommand.as_str() {
        "--help" | "-h" => Ok(catalog_help().into()),
        "import" => run_catalog_import(rest),
        "inspect" => run_catalog_inspect(rest),
        _ => Err(CliError::InvalidArguments),
    }
}

fn run_catalog_import(args: &[String]) -> Result<String, CliError> {
    let mut from_spec: Option<PathBuf> = None;
    let mut source_csv: Option<PathBuf> = None;
    let mut catalog_dir: Option<PathBuf> = None;
    let mut format: Option<BacktestDataFormat> = None;
    let mut instrument_id: Option<String> = None;
    let mut bar_interval: Option<BarInterval> = None;
    let mut price_precision: u8 = 2;
    let mut size_precision: u8 = 3;
    let mut price_increment = "0.10".to_owned();
    let mut size_increment = "0.001".to_owned();
    let mut dataset_id: Option<String> = None;
    let mut manifest_out: Option<PathBuf> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--from-spec" => {
                from_spec = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--csv" => {
                source_csv = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--catalog" => {
                catalog_dir = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--format" => {
                format = Some(match next_flag_value(args, &mut i)? {
                    "quote_csv" => BacktestDataFormat::QuoteCsv,
                    "bar_csv" => BacktestDataFormat::BarCsv,
                    _ => return Err(CliError::InvalidArguments),
                });
            }
            "--instrument" => {
                instrument_id = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--bar-interval" => {
                let raw = next_flag_value(args, &mut i)?;
                bar_interval =
                    Some(BarInterval::parse_label(raw).ok_or(CliError::InvalidArguments)?);
            }
            "--price-precision" => {
                price_precision = next_flag_value(args, &mut i)?
                    .parse::<u8>()
                    .map_err(|_| CliError::InvalidArguments)?;
            }
            "--size-precision" => {
                size_precision = next_flag_value(args, &mut i)?
                    .parse::<u8>()
                    .map_err(|_| CliError::InvalidArguments)?;
            }
            "--price-increment" => {
                price_increment = next_flag_value(args, &mut i)?.to_owned();
            }
            "--size-increment" => {
                size_increment = next_flag_value(args, &mut i)?.to_owned();
            }
            "--dataset-id" => {
                dataset_id = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--manifest" => {
                manifest_out = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let catalog_dir = catalog_dir.ok_or(CliError::InvalidArguments)?;
    let manifest = if let Some(spec_path) = from_spec {
        if source_csv.is_some() || format.is_some() || instrument_id.is_some() {
            return Err(CliError::InvalidArguments);
        }
        import_catalog_from_spec_file(
            &spec_path,
            &catalog_dir,
            dataset_id.as_deref(),
            manifest_out.as_deref(),
        )?
    } else {
        let source_csv = source_csv.ok_or(CliError::InvalidArguments)?;
        let format = format.ok_or(CliError::InvalidArguments)?;
        let instrument_id = instrument_id.ok_or(CliError::InvalidArguments)?;
        import_catalog_from_csv(
            &source_csv,
            &catalog_dir,
            format,
            &instrument_id,
            bar_interval,
            price_precision,
            size_precision,
            &price_increment,
            &size_increment,
            dataset_id.as_deref(),
            manifest_out.as_deref(),
        )?
    };

    if as_json {
        render_json_result(serde_json::to_string_pretty(&manifest))
    } else {
        Ok(format_dataset_manifest_text(&manifest))
    }
}

fn run_catalog_inspect(args: &[String]) -> Result<String, CliError> {
    let Some((catalog_spec, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut dataset_id: Option<String> = None;
    let mut manifest_out: Option<PathBuf> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--dataset-id" => {
                dataset_id = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--manifest" => {
                manifest_out = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let manifest =
        inspect_catalog_path(catalog_spec, dataset_id.as_deref(), manifest_out.as_deref())?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&manifest))
    } else {
        Ok(format_dataset_manifest_text(&manifest))
    }
}

fn control_help() -> &'static str {
    "Usage (local --state-dir <dir> OR remote --api-url <http://host:port>, optional env MOUNTAINSEA_CONTROL_API_TOKEN):\n  mountainsea-cli control approve <live-spec.toml> --generation <n> --approved-by <operator> --reason <text> [--approval-ref <ref>] [--ttl-ms <ms>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control approvals [--run-id <run-id>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control submit-paper <paper-spec.toml> --idempotency-key <key> [--generation <n>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control submit-live <live-spec.toml> --idempotency-key <key> --generation <n> [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control submit-backtest <backtest-spec.toml> --idempotency-key <key> [--generation <n>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control stop <run-id> --generation <n> --idempotency-key <key> [--policy graceful|immediate] [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control pause <run-id> --generation <n> --idempotency-key <key> [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control resume <run-id> --generation <n> --idempotency-key <key> [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control cancel-orders <run-id> --generation <n> --idempotency-key <key> [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control flatten <run-id> --generation <n> --idempotency-key <key> [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control record-state <run-id> --generation <n> --state <state> [--spec-hash <hex>] [--reason <text>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control record-backtest-report <report.json> --generation <n> [--fills-csv <path>] [--state-dir <dir>] [--json]\n  mountainsea-cli control status <run-id> [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control telemetry <run-id> [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control orders <run-id> [--generation <n>] [--limit <n>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control fills <run-id> [--generation <n>] [--limit <n>] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control list [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control outbox [--run-id <run-id>] [--all] [--state-dir <dir> | --api-url <url>] [--json]\n  mountainsea-cli control audit [--run-id <run-id>] [--limit <n>] [--state-dir <dir> | --api-url <url>] [--json]"
}

fn control_api_token_from_env() -> Option<String> {
    env::var("MOUNTAINSEA_CONTROL_API_TOKEN")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn run_control(args: &[String]) -> Result<String, CliError> {
    let Some((subcommand, rest)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    match subcommand.as_str() {
        "--help" | "-h" => Ok(control_help().into()),
        "approve" => run_approve_live(rest),
        "approvals" => run_list_approvals(rest),
        "submit-paper" => run_submit(rest, SubmitKind::Paper),
        "submit-live" => run_submit(rest, SubmitKind::Live),
        "submit-backtest" => run_submit(rest, SubmitKind::Backtest),
        "stop" => run_stop(rest),
        "pause" => run_runtime_control(rest, RuntimeControlAction::PauseStrategy),
        "resume" => run_runtime_control(rest, RuntimeControlAction::ResumeStrategy),
        "cancel-orders" => run_runtime_control(rest, RuntimeControlAction::CancelOpenOrders),
        "flatten" => run_runtime_control(rest, RuntimeControlAction::FlattenPositions),
        "flatten-unhedged" => run_runtime_control(rest, RuntimeControlAction::FlattenUnhedged),
        "record-state" => run_record_state(rest),
        "record-backtest-report" => run_record_backtest_report(rest),
        "status" => run_status(rest),
        "telemetry" => run_telemetry(rest),
        "orders" => run_orders(rest),
        "fills" => run_fills(rest),
        "list" => run_list(rest),
        "outbox" => run_outbox(rest),
        "audit" => run_audit(rest),
        _ => Err(CliError::InvalidArguments),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubmitKind {
    Paper,
    Live,
    Backtest,
}

const DEFAULT_LIVE_APPROVAL_TTL_MS: u64 = 15 * 60 * 1_000;

fn run_approve_live(args: &[String]) -> Result<String, CliError> {
    let Some((spec_path, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut approval_ref: Option<String> = None;
    let mut generation: Option<u64> = None;
    let mut approved_by: Option<String> = None;
    let mut ttl_ms: u64 = DEFAULT_LIVE_APPROVAL_TTL_MS;
    let mut reason: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--approval-ref" => {
                approval_ref = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--approved-by" => {
                approved_by = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--ttl-ms" => {
                ttl_ms = next_flag_value(flags, &mut i)?
                    .parse::<u64>()
                    .map_err(|_| CliError::InvalidArguments)?;
            }
            "--reason" => {
                reason = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let generation = generation.ok_or(CliError::InvalidArguments)?;
    let approved_by = approved_by.ok_or(CliError::InvalidArguments)?;
    let reason = reason.ok_or(CliError::InvalidArguments)?;
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let record = approve_live_run_file_with_target(
        &target,
        spec_path.as_ref(),
        approval_ref,
        generation,
        approved_by,
        ttl_ms,
        reason,
    )?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&record))
    } else {
        Ok(format_live_approval_text(&record))
    }
}

fn run_list_approvals(args: &[String]) -> Result<String, CliError> {
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut run_id: Option<String> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--run-id" => {
                run_id = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let records = list_live_approvals_with_target(&target, run_id.as_deref())?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&records))
    } else {
        Ok(format_live_approvals_text(&records))
    }
}

fn run_submit(args: &[String], kind: SubmitKind) -> Result<String, CliError> {
    let Some((spec_path, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut idempotency_key: Option<String> = None;
    let mut generation: u64 = 0;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--idempotency-key" => {
                idempotency_key = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = next_flag_value(flags, &mut i)?
                    .parse::<u64>()
                    .map_err(|_| CliError::InvalidArguments)?;
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let idempotency_key = idempotency_key.ok_or(CliError::InvalidArguments)?;
    if kind == SubmitKind::Live && generation == 0 {
        return Err(CliError::InvalidArguments);
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let result = match kind {
        SubmitKind::Backtest => submit_backtest_run_with_target(
            &target,
            spec_path.as_ref(),
            idempotency_key,
            generation,
        )?,
        SubmitKind::Paper => {
            submit_paper_run_with_target(&target, spec_path.as_ref(), idempotency_key, generation)?
        }
        SubmitKind::Live => {
            submit_live_run_with_target(&target, spec_path.as_ref(), idempotency_key, generation)?
        }
    };
    if as_json {
        render_json_result(serde_json::to_string_pretty(&serde_json::json!({
            "run_id": result.accepted.run_id.0,
            "generation": result.accepted.generation,
            "replayed": result.replayed,
            "command_id": result.command_id,
            "spec_hash_hex": result.spec_hash_hex,
            "record": result.record,
            "outbox_entry": result.outbox_entry,
        })))
    } else {
        Ok(format_submit_result_text(&result))
    }
}

fn run_stop(args: &[String]) -> Result<String, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut idempotency_key: Option<String> = None;
    let mut generation: Option<u64> = None;
    let mut stop_policy = WorkerStopPolicyV1::Graceful;
    let mut reason: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--idempotency-key" => {
                idempotency_key = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--policy" => {
                stop_policy = match next_flag_value(flags, &mut i)? {
                    "graceful" => WorkerStopPolicyV1::Graceful,
                    "immediate" => WorkerStopPolicyV1::Immediate,
                    _ => return Err(CliError::InvalidArguments),
                };
            }
            "--reason" => {
                reason = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let idempotency_key = idempotency_key.ok_or(CliError::InvalidArguments)?;
    let expected_generation = generation.ok_or(CliError::InvalidArguments)?;
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let accepted = request_stop_run_with_target(
        &target,
        run_id,
        expected_generation,
        idempotency_key,
        stop_policy,
        reason,
    )?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&serde_json::json!({
            "run_id": accepted.run_id.0,
            "generation": accepted.generation,
            "replayed": accepted.replayed,
            "command_id": accepted.command_id,
            "record": accepted.record,
        })))
    } else {
        Ok(format_stop_result_text(&accepted))
    }
}

fn run_runtime_control(args: &[String], action: RuntimeControlAction) -> Result<String, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut idempotency_key: Option<String> = None;
    let mut generation: Option<u64> = None;
    let mut reason: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--idempotency-key" => {
                idempotency_key = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--reason" => {
                reason = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let idempotency_key = idempotency_key.ok_or(CliError::InvalidArguments)?;
    let expected_generation = generation.ok_or(CliError::InvalidArguments)?;
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let accepted = request_runtime_control_with_target(
        &target,
        run_id,
        expected_generation,
        idempotency_key,
        action,
        reason,
    )?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&serde_json::json!({
            "run_id": accepted.run_id.0,
            "generation": accepted.generation,
            "action": accepted.action.as_str(),
            "replayed": accepted.replayed,
            "command_id": accepted.command_id,
            "record": accepted.record,
        })))
    } else {
        Ok(format_runtime_control_result_text(&accepted))
    }
}

fn run_record_state(args: &[String]) -> Result<String, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut generation: Option<u64> = None;
    let mut state: Option<RunState> = None;
    let mut spec_hash: Option<String> = None;
    let mut reason: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--state" => {
                let raw = next_flag_value(flags, &mut i)?;
                state = Some(RunState::parse_label(raw).ok_or(CliError::InvalidArguments)?);
            }
            "--spec-hash" => {
                spec_hash = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--reason" => {
                reason = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let generation = generation.ok_or(CliError::InvalidArguments)?;
    let next_state = state.ok_or(CliError::InvalidArguments)?;
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let record = record_worker_state_with_target(
        &target,
        run_id,
        generation,
        next_state,
        spec_hash.as_deref(),
        reason,
    )?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&record))
    } else {
        Ok(format_run_record_text(&record))
    }
}

fn run_record_backtest_report(args: &[String]) -> Result<String, CliError> {
    let Some((report_path, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir = PathBuf::from(DEFAULT_CONTROL_STATE_DIR);
    let mut generation: Option<u64> = None;
    let mut fills_csv_path: Option<PathBuf> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = PathBuf::from(next_flag_value(flags, &mut i)?);
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--fills-csv" => {
                fills_csv_path = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }

    let generation = generation.ok_or(CliError::InvalidArguments)?;
    let record = record_backtest_report_file(
        &state_dir,
        report_path.as_ref(),
        generation,
        fills_csv_path.as_deref(),
    )?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&record))
    } else {
        Ok(format_run_record_text(&record))
    }
}

fn run_status(args: &[String]) -> Result<String, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let record = get_run_status_with_target(&target, run_id)?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&record))
    } else {
        Ok(format_run_record_text(&record))
    }
}

fn run_list(args: &[String]) -> Result<String, CliError> {
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let runs = list_control_runs_with_target(&target)?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&runs))
    } else {
        Ok(format_run_list_text(&runs))
    }
}

fn run_outbox(args: &[String]) -> Result<String, CliError> {
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut run_id: Option<String> = None;
    let mut pending_only = true;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--run-id" => {
                run_id = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--all" => {
                pending_only = false;
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let entries = list_control_outbox_with_target(&target, run_id.as_deref(), pending_only)?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&entries))
    } else {
        Ok(format_outbox_text(&entries))
    }
}

fn run_audit(args: &[String]) -> Result<String, CliError> {
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut run_id: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(args, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--run-id" => {
                run_id = Some(next_flag_value(args, &mut i)?.to_owned());
            }
            "--limit" => {
                limit = Some(
                    next_flag_value(args, &mut i)?
                        .parse::<usize>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let events = list_control_audit_with_target(&target, run_id.as_deref(), limit)?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&events))
    } else {
        Ok(format_audit_text(&events))
    }
}

fn run_telemetry(args: &[String]) -> Result<String, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    let record = get_run_status_with_target(&target, run_id)?;
    if as_json {
        render_json_result(serde_json::to_string_pretty(&serde_json::json!({
            "run_id": record.run_id.0,
            "generation": record.generation,
            "observed_state": record.observed_state,
            "telemetry": record.telemetry,
        })))
    } else {
        Ok(format_telemetry_text(&record))
    }
}

struct TelemetryListArgs {
    run_id: String,
    target: ControlTarget,
    generation: Option<u64>,
    limit: Option<usize>,
    as_json: bool,
}

fn run_orders(args: &[String]) -> Result<String, CliError> {
    let parsed = parse_telemetry_list_args(args)?;
    let orders = list_control_orders_with_target(
        &parsed.target,
        &parsed.run_id,
        parsed.generation,
        parsed.limit,
    )?;
    if parsed.as_json {
        render_json_result(serde_json::to_string_pretty(&orders))
    } else {
        Ok(format_orders_text(&orders))
    }
}

fn run_fills(args: &[String]) -> Result<String, CliError> {
    let parsed = parse_telemetry_list_args(args)?;
    let fills = list_control_fills_with_target(
        &parsed.target,
        &parsed.run_id,
        parsed.generation,
        parsed.limit,
    )?;
    if parsed.as_json {
        render_json_result(serde_json::to_string_pretty(&fills))
    } else {
        Ok(format_fills_text(&fills))
    }
}

fn parse_telemetry_list_args(args: &[String]) -> Result<TelemetryListArgs, CliError> {
    let Some((run_id, flags)) = args.split_first() else {
        return Err(CliError::InvalidArguments);
    };
    let mut state_dir: Option<PathBuf> = None;
    let mut api_url: Option<String> = None;
    let mut generation: Option<u64> = None;
    let mut limit: Option<usize> = None;
    let mut as_json = false;
    let mut i = 0;
    while i < flags.len() {
        match flags[i].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(next_flag_value(flags, &mut i)?));
            }
            "--api-url" => {
                api_url = Some(next_flag_value(flags, &mut i)?.to_owned());
            }
            "--generation" => {
                generation = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<u64>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--limit" => {
                limit = Some(
                    next_flag_value(flags, &mut i)?
                        .parse::<usize>()
                        .map_err(|_| CliError::InvalidArguments)?,
                );
            }
            "--json" => {
                as_json = true;
            }
            _ => return Err(CliError::InvalidArguments),
        }
        i += 1;
    }
    let target = ControlTarget::resolve(state_dir, api_url, control_api_token_from_env())?;
    Ok(TelemetryListArgs {
        run_id: run_id.clone(),
        target,
        generation,
        limit,
        as_json,
    })
}

fn next_flag_value<'a>(flags: &'a [String], index: &mut usize) -> Result<&'a str, CliError> {
    *index += 1;
    flags
        .get(*index)
        .map(String::as_str)
        .ok_or(CliError::InvalidArguments)
}

fn render_json_result(result: Result<String, serde_json::Error>) -> Result<String, CliError> {
    result.map_err(|_| CliError::InvalidReport {
        reason: "failed to render JSON output".into(),
    })
}
