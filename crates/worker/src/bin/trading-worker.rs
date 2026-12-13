use std::{env, path::Path};

fn main() {
    if let Err(error) = run() {
        eprintln!("mountainsea trading worker: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args_os();
    let _program = args.next();
    let Some(command) = args.next() else {
        return Err("usage: mountainsea-trading-worker validate-paper <run-spec.toml>".into());
    };
    let Some(path) = args.next() else {
        return Err("usage: mountainsea-trading-worker validate-paper <run-spec.toml>".into());
    };
    if args.next().is_some() || command != "validate-paper" {
        return Err("usage: mountainsea-trading-worker validate-paper <run-spec.toml>".into());
    }
    let text = std::fs::read_to_string(Path::new(&path))?;
    let spec = mountainsea_core::config::parse_local_run_file_safe(&text)?;
    mountainsea_core::config::validate_static(&spec)?;
    eprintln!(
        "static configuration validated for run {}; runtime start requires a versioned worker command",
        spec.run_id.0
    );
    Ok(())
}
