use std::{
    env,
    ffi::OsString,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};

use mountainsea_control::{ControlHttpConfig, ControlHttpServer, LocalRunControl};

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageBackend {
    Json,
    Sqlite,
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    state_dir: PathBuf,
    bind: String,
    storage: StorageBackend,
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Args, &'static str> {
    let mut args = args.into_iter();
    let mut state_dir: Option<PathBuf> = None;
    let mut bind = DEFAULT_BIND_ADDR.to_owned();
    let mut storage = StorageBackend::Json;

    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--state-dir") => {
                if state_dir.is_some() {
                    return Err("duplicate --state-dir");
                }
                let Some(dir) = args.next() else {
                    return Err("missing path after --state-dir");
                };
                state_dir = Some(PathBuf::from(dir));
            }
            Some("--bind") => {
                let Some(addr) = args.next() else {
                    return Err("missing address after --bind");
                };
                let addr = addr.into_string().map_err(|_| "non-utf8 --bind")?;
                if addr.trim().is_empty() {
                    return Err("empty --bind");
                }
                bind = addr;
            }
            Some("--storage") => {
                let Some(kind) = args.next() else {
                    return Err("missing backend after --storage (json|sqlite)");
                };
                storage = match kind.to_str() {
                    Some("json") => StorageBackend::Json,
                    Some("sqlite") => StorageBackend::Sqlite,
                    _ => return Err("invalid --storage backend (expected json or sqlite)"),
                };
            }
            Some("--help") | Some("-h") => {
                return Err("help");
            }
            _ => return Err("unexpected argument"),
        }
    }

    let Some(state_dir) = state_dir else {
        return Err("missing required --state-dir");
    };
    Ok(Args {
        state_dir,
        bind,
        storage,
    })
}

fn main() {
    if let Err(error) = run() {
        eprintln!("mountainsea control api: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args_os();
    let _program = args.next();
    let parsed = parse_args(args).map_err(|_| {
        "usage: mountainsea-control-api --state-dir <dir> [--bind <127.0.0.1:8080>] [--storage <json|sqlite>]\nOptional env:\n  MOUNTAINSEA_CONTROL_API_TOKEN  (operator Bearer auth on /v1/*)\n  MOUNTAINSEA_CONTROL_READ_TOKEN (read-only monitoring Bearer auth on safe GET /v1/* routes)"
    })?;

    let bearer_token = env::var("MOUNTAINSEA_CONTROL_API_TOKEN")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let read_only_token = env::var("MOUNTAINSEA_CONTROL_READ_TOKEN")
        .ok()
        .filter(|value| !value.trim().is_empty());
    if let (Some(op), Some(ro)) = (&bearer_token, &read_only_token)
        && op == ro
    {
        return Err(
            "MOUNTAINSEA_CONTROL_READ_TOKEN must be distinct from MOUNTAINSEA_CONTROL_API_TOKEN"
                .into(),
        );
    }
    let auth_label = match (&bearer_token, &read_only_token) {
        (Some(_), Some(_)) => "operator+read-only-enabled (redacted)",
        (Some(_), None) => "operator-bearer-enabled (redacted)",
        (None, Some(_)) => "read-only-bearer-enabled (redacted)",
        (None, None) => "unauthenticated",
    };

    let shutdown = AtomicBool::new(false);
    match parsed.storage {
        StorageBackend::Json => {
            let control = Arc::new(LocalRunControl::in_state_dir(&parsed.state_dir));
            let server = ControlHttpServer::bind(
                &parsed.bind,
                control,
                ControlHttpConfig {
                    bearer_token,
                    read_only_token,
                    storage_backend: Some("json".into()),
                },
            )?;
            eprintln!(
                "mountainsea-control-api listening on http://{} state_dir={} storage=json auth={}",
                server.local_addr(),
                parsed.state_dir.display(),
                auth_label
            );
            server.serve_until(&shutdown);
        }
        StorageBackend::Sqlite => {
            #[cfg(feature = "sqlite")]
            {
                let control = Arc::new(LocalRunControl::in_sqlite_dir(&parsed.state_dir)?);
                let server = ControlHttpServer::bind(
                    &parsed.bind,
                    control,
                    ControlHttpConfig {
                        bearer_token,
                        read_only_token,
                        storage_backend: Some("sqlite".into()),
                    },
                )?;
                eprintln!(
                    "mountainsea-control-api listening on http://{} state_dir={} storage=sqlite auth={}",
                    server.local_addr(),
                    parsed.state_dir.display(),
                    auth_label
                );
                server.serve_until(&shutdown);
            }
            #[cfg(not(feature = "sqlite"))]
            {
                return Err(
                    "sqlite storage backend is not compiled into this binary; rebuild with --features sqlite"
                        .into(),
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Args, DEFAULT_BIND_ADDR, StorageBackend, parse_args};
    use std::{ffi::OsString, path::PathBuf};

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn parses_state_dir_and_optional_bind_address() {
        assert_eq!(
            parse_args(args(&["--state-dir", "control-state"])),
            Ok(Args {
                state_dir: PathBuf::from("control-state"),
                bind: DEFAULT_BIND_ADDR.into(),
                storage: StorageBackend::Json,
            })
        );
        assert_eq!(
            parse_args(args(&[
                "--state-dir",
                "state",
                "--bind",
                "127.0.0.1:9090",
                "--storage",
                "sqlite",
            ])),
            Ok(Args {
                state_dir: PathBuf::from("state"),
                bind: "127.0.0.1:9090".into(),
                storage: StorageBackend::Sqlite,
            })
        );
    }

    #[test]
    fn rejects_missing_state_dir_or_bad_flags() {
        assert!(parse_args(args(&[])).is_err());
        assert!(parse_args(args(&["--state-dir"])).is_err());
        assert!(parse_args(args(&["--state-dir", "s", "--bind", ""])).is_err());
        assert!(parse_args(args(&["--state-dir", "s", "--unknown"])).is_err());
    }
}
