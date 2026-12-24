//! Deployment-only runtime logging configuration for Nautilus `LiveNode` workers.
//!
//! Reads worker deployment environment variables (never part of `RunSpec`, never hashed into
//! `spec_hash`) and builds a validated Nautilus [`LoggerConfig`] with optional size-based
//! rotating file output via [`FileWriterConfig`].

use log::LevelFilter;
use nautilus_common::logging::{logger::LoggerConfig, writer::FileWriterConfig};

const BYTES_PER_MIB: u64 = 1024 * 1024;
const DEFAULT_MAX_FILE_SIZE_MB: u64 = 50;
const MIN_MAX_FILE_SIZE_MB: u64 = 1;
const MAX_MAX_FILE_SIZE_MB: u64 = 1024;
const DEFAULT_MAX_BACKUP_COUNT: u32 = 10;
const MIN_MAX_BACKUP_COUNT: u32 = 1;
const MAX_MAX_BACKUP_COUNT: u32 = 100;
const MAX_RUN_ID_TAG_LEN: usize = 48;

/// Resolved worker deployment logging options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeLoggingOptions {
    pub stdout_level: LevelFilter,
    pub file_dir: Option<String>,
    pub file_level: LevelFilter,
    /// `None` writes plain `.log` files; `Some("json")` writes `.jsonl` files.
    pub file_format: Option<String>,
    pub max_file_size_bytes: u64,
    pub max_backup_count: u32,
    pub is_colored: bool,
}

impl Default for RuntimeLoggingOptions {
    fn default() -> Self {
        Self {
            stdout_level: LevelFilter::Info,
            file_dir: None,
            file_level: LevelFilter::Off,
            file_format: None,
            max_file_size_bytes: DEFAULT_MAX_FILE_SIZE_MB * BYTES_PER_MIB,
            max_backup_count: DEFAULT_MAX_BACKUP_COUNT,
            is_colored: true,
        }
    }
}

impl RuntimeLoggingOptions {
    /// Resolves logging options from the current process environment.
    ///
    /// Supported environment variables:
    /// - `MOUNTAINSEA_LOG_DIR`: directory for persistent rotating log files (disabled if unset/empty).
    /// - `MOUNTAINSEA_LOG_LEVEL` (fallback `RUST_LOG`, default `info`): stdout log level.
    /// - `MOUNTAINSEA_LOG_FILE_LEVEL` (fallback to stdout level, default `info`): file log level.
    /// - `MOUNTAINSEA_LOG_FORMAT`: `plain` (default, `.log`) or `json` (`.jsonl`).
    /// - `MOUNTAINSEA_LOG_MAX_SIZE_MB`: max size per file before rotation (default `50`, `1..=1024`).
    /// - `MOUNTAINSEA_LOG_MAX_BACKUPS`: rotated backup files retained (default `10`, `1..=100`).
    /// - `NO_COLOR` / `MOUNTAINSEA_LOG_COLOR`: disable ANSI colors on stdout.
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_env_with(|key| std::env::var(key).ok())
    }

    #[must_use]
    pub fn from_env_with<F>(get_env: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let stdout_level = get_env("MOUNTAINSEA_LOG_LEVEL")
            .or_else(|| get_env("RUST_LOG"))
            .and_then(|raw| parse_level_filter(&raw))
            .unwrap_or(LevelFilter::Info);

        let file_dir = get_env("MOUNTAINSEA_LOG_DIR")
            .map(|raw| raw.trim().to_owned())
            .filter(|dir| !dir.is_empty());

        let file_level = if file_dir.is_some() {
            get_env("MOUNTAINSEA_LOG_FILE_LEVEL")
                .and_then(|raw| parse_level_filter(&raw))
                .unwrap_or_else(|| {
                    if stdout_level == LevelFilter::Off {
                        LevelFilter::Info
                    } else {
                        stdout_level
                    }
                })
        } else {
            LevelFilter::Off
        };

        let file_format = get_env("MOUNTAINSEA_LOG_FORMAT")
            .map(|raw| raw.trim().to_ascii_lowercase())
            .and_then(|fmt| match fmt.as_str() {
                "json" | "jsonl" => Some("json".to_owned()),
                _ => None,
            });

        let max_size_mb = get_env("MOUNTAINSEA_LOG_MAX_SIZE_MB")
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_MAX_FILE_SIZE_MB)
            .clamp(MIN_MAX_FILE_SIZE_MB, MAX_MAX_FILE_SIZE_MB);

        let max_backup_count = get_env("MOUNTAINSEA_LOG_MAX_BACKUPS")
            .and_then(|raw| raw.trim().parse::<u32>().ok())
            .unwrap_or(DEFAULT_MAX_BACKUP_COUNT)
            .clamp(MIN_MAX_BACKUP_COUNT, MAX_MAX_BACKUP_COUNT);

        let no_color = get_env("NO_COLOR").is_some_and(|raw| !raw.trim().is_empty());
        let color_override = get_env("MOUNTAINSEA_LOG_COLOR").and_then(|raw| parse_bool(&raw));
        let is_colored = match color_override {
            Some(explicit) => explicit,
            None => !no_color,
        };

        Self {
            stdout_level,
            file_dir,
            file_level,
            file_format,
            max_file_size_bytes: max_size_mb * BYTES_PER_MIB,
            max_backup_count,
            is_colored,
        }
    }

    /// Builds a validated Nautilus [`LoggerConfig`] for `run_id`.
    #[must_use]
    pub fn build_nautilus_logger_config(&self, run_id: &str) -> LoggerConfig {
        let mut config = LoggerConfig {
            stdout_level: self.stdout_level,
            fileout_level: LevelFilter::Off,
            is_colored: self.is_colored,
            // Userspace BufWriter still flushes every 100ms; avoid fsync stalls on small VPS disks.
            fileout_sync_on_flush: false,
            ..Default::default()
        };

        if let Some(ref dir) = self.file_dir
            && self.file_level != LevelFilter::Off
        {
            let file_name = format!("trading-worker-{}", sanitize_filename_tag(run_id));
            let file_config = FileWriterConfig::new(
                Some(dir.clone()),
                Some(file_name),
                self.file_format.clone(),
                Some((self.max_file_size_bytes, self.max_backup_count)),
            );
            config.fileout_level = self.file_level;
            config.file_config = Some(file_config);
        }

        config
    }

    /// Human-readable one-line summary when persistent file logging is enabled.
    #[must_use]
    pub fn file_logging_summary(&self, run_id: &str) -> Option<String> {
        let dir = self.file_dir.as_deref()?;
        if self.file_level == LevelFilter::Off {
            return None;
        }
        let ext = if self.file_format.as_deref() == Some("json") {
            "jsonl"
        } else {
            "log"
        };
        let prefix = format!("trading-worker-{}", sanitize_filename_tag(run_id));
        let max_mb = self.max_file_size_bytes / BYTES_PER_MIB;
        Some(format!(
            "dir={dir} prefix={prefix}_*.{ext} level={} rotate={}MBx{}",
            self.file_level, max_mb, self.max_backup_count
        ))
    }
}

fn parse_level_filter(raw: &str) -> Option<LevelFilter> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Support both direct levels ("info") and RUST_LOG-style comma lists ("info,hyper=warn").
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.contains('=') {
            continue;
        }
        if let Some(level) = parse_single_level(token) {
            return Some(level);
        }
    }
    // Fallback: if all tokens are key=value pairs, inspect the first value.
    trimmed
        .split(',')
        .filter_map(|part| part.split_once('='))
        .find_map(|(_, val)| parse_single_level(val.trim()))
}

fn parse_single_level(token: &str) -> Option<LevelFilter> {
    match token.to_ascii_lowercase().as_str() {
        "off" => Some(LevelFilter::Off),
        "error" => Some(LevelFilter::Error),
        "warn" | "warning" => Some(LevelFilter::Warn),
        "info" => Some(LevelFilter::Info),
        "debug" => Some(LevelFilter::Debug),
        "trace" => Some(LevelFilter::Trace),
        _ => None,
    }
}

fn parse_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn sanitize_filename_tag(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_sep = false;
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
            prev_sep = false;
        } else if !prev_sep && !out.is_empty() {
            out.push('_');
            prev_sep = true;
        }
        if out.len() >= MAX_RUN_ID_TAG_LEN {
            break;
        }
    }
    let cleaned = out.trim_matches(['_', '-']);
    if cleaned.is_empty() {
        "run".to_owned()
    } else {
        cleaned.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use log::LevelFilter;

    use super::{BYTES_PER_MIB, RuntimeLoggingOptions};

    fn from_pairs(pairs: &[(&str, &str)]) -> RuntimeLoggingOptions {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        RuntimeLoggingOptions::from_env_with(|key| map.get(key).cloned())
    }

    #[test]
    fn defaults_to_stdout_info_without_file_writer() {
        let opts = from_pairs(&[]);
        assert_eq!(opts.stdout_level, LevelFilter::Info);
        assert_eq!(opts.file_dir, None);
        assert_eq!(opts.file_level, LevelFilter::Off);
        assert!(opts.is_colored);

        let cfg = opts.build_nautilus_logger_config("example-btc-testnet-ewo-lambo-s2");
        assert_eq!(cfg.stdout_level, LevelFilter::Info);
        assert_eq!(cfg.fileout_level, LevelFilter::Off);
        assert!(cfg.file_config.is_none());
        assert!(cfg.validate().is_ok());
        assert!(opts.file_logging_summary("run").is_none());
    }

    #[test]
    fn enables_rotating_file_logging_when_log_dir_is_set() {
        let opts = from_pairs(&[
            ("MOUNTAINSEA_LOG_DIR", "/var/log/mountainsea"),
            ("RUST_LOG", "info,hyper=warn"),
            ("MOUNTAINSEA_LOG_FILE_LEVEL", "debug"),
            ("MOUNTAINSEA_LOG_MAX_SIZE_MB", "25"),
            ("MOUNTAINSEA_LOG_MAX_BACKUPS", "7"),
            ("NO_COLOR", "1"),
        ]);
        assert_eq!(opts.stdout_level, LevelFilter::Info);
        assert_eq!(opts.file_level, LevelFilter::Debug);
        assert!(!opts.is_colored);

        let cfg = opts.build_nautilus_logger_config("btc/test:run@1");
        assert_eq!(cfg.stdout_level, LevelFilter::Info);
        assert_eq!(cfg.fileout_level, LevelFilter::Debug);
        assert!(!cfg.is_colored);
        assert!(!cfg.fileout_sync_on_flush);
        assert!(cfg.validate().is_ok());

        let fc = cfg.file_config.expect("file_config should be populated");
        assert_eq!(fc.directory.as_deref(), Some("/var/log/mountainsea"));
        assert_eq!(
            fc.file_name.as_deref(),
            Some("trading-worker-btc_test_run_1")
        );
        assert_eq!(fc.file_format, None);
        let rot = fc.file_rotate.expect("rotation should be enabled");
        assert_eq!(rot.max_file_size, 25 * BYTES_PER_MIB);
        assert_eq!(rot.max_backup_count, 7);

        let summary = opts
            .file_logging_summary("btc/test:run@1")
            .expect("summary should exist");
        assert!(summary.contains("dir=/var/log/mountainsea"));
        assert!(summary.contains("trading-worker-btc_test_run_1_*.log"));
        assert!(summary.contains("rotate=25MBx7"));
    }

    #[test]
    fn supports_json_format_and_clamps_rotation_bounds() {
        let opts = from_pairs(&[
            ("MOUNTAINSEA_LOG_DIR", "  ./logs  "),
            ("MOUNTAINSEA_LOG_FORMAT", "JSON"),
            ("MOUNTAINSEA_LOG_MAX_SIZE_MB", "0"),
            ("MOUNTAINSEA_LOG_MAX_BACKUPS", "999"),
        ]);
        let cfg = opts.build_nautilus_logger_config("s2");
        assert!(cfg.validate().is_ok());
        let fc = cfg.file_config.expect("file_config");
        assert_eq!(fc.directory.as_deref(), Some("./logs"));
        assert_eq!(fc.file_format.as_deref(), Some("json"));
        let rot = fc.file_rotate.expect("rotation");
        assert_eq!(rot.max_file_size, BYTES_PER_MIB);
        assert_eq!(rot.max_backup_count, 100);
    }
}
