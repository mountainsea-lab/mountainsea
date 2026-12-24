//! Lightweight, zero-dependency, size-rotating UTC log file writer for `mountainsea-control-api`.
//!
//! Never depends on Nautilus or external logging crates so `mountainsea-control` remains fast and
//! self-contained while still persisting human-readable `.log` files alongside stderr output.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

const BYTES_PER_MIB: u64 = 1024 * 1024;
pub const DEFAULT_CONTROL_LOG_MAX_SIZE_MB: u64 = 20;
pub const DEFAULT_CONTROL_LOG_MAX_BACKUPS: u32 = 5;

#[derive(Debug)]
struct RotatingFileLogInner {
    path: PathBuf,
    writer: BufWriter<File>,
    current_size: u64,
    max_file_size_bytes: u64,
    max_backups: u32,
}

impl RotatingFileLogInner {
    fn open(path: PathBuf, max_file_size_bytes: u64, max_backups: u32) -> io::Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let current_size = file.metadata().map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            path,
            writer: BufWriter::new(file),
            current_size,
            max_file_size_bytes: max_file_size_bytes.max(1024),
            max_backups: max_backups.clamp(1, 50),
        })
    }

    fn backup_path(&self, index: u32) -> PathBuf {
        let stem = self
            .path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("control-api");
        let ext = self.path.extension().and_then(|e| e.to_str());
        let file_name = match ext {
            Some(ext) if !ext.is_empty() => format!("{stem}.{index}.{ext}"),
            _ => format!("{stem}.{index}"),
        };
        match self.path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(file_name),
            _ => PathBuf::from(file_name),
        }
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.writer.flush()?;
        for idx in (1..=self.max_backups).rev() {
            let dst = self.backup_path(idx);
            if idx == self.max_backups && dst.exists() {
                let _ = fs::remove_file(&dst);
            }
            let src = if idx == 1 {
                self.path.clone()
            } else {
                self.backup_path(idx - 1)
            };
            if src.exists() {
                fs::rename(&src, &dst)?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(file);
        self.current_size = 0;
        Ok(())
    }

    fn write_formatted(&mut self, line: &str) {
        let bytes = line.as_bytes();
        if self.current_size > 0
            && self.current_size.saturating_add(bytes.len() as u64) > self.max_file_size_bytes
            && let Err(err) = self.rotate()
        {
            eprintln!("mountainsea-control-api log rotation warning: {err}");
        }
        if self.writer.write_all(bytes).is_ok() {
            let _ = self.writer.flush();
            self.current_size = self.current_size.saturating_add(bytes.len() as u64);
        }
    }
}

/// Thread-safe handle to a size-rotating plain-text UTC log file.
#[derive(Clone, Debug)]
pub struct RotatingFileLog {
    inner: Arc<Mutex<RotatingFileLogInner>>,
    path: PathBuf,
}

impl RotatingFileLog {
    /// Opens `<dir>/<file_name>` in append mode, creating `<dir>` if missing.
    pub fn open(
        dir: &Path,
        file_name: &str,
        max_file_size_bytes: u64,
        max_backups: u32,
    ) -> io::Result<Self> {
        let path = dir.join(file_name);
        let inner = RotatingFileLogInner::open(path.clone(), max_file_size_bytes, max_backups)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            path,
        })
    }

    /// Convenience builder sized in MiB (clamped to `1..=512` MiB and `1..=50` backups).
    pub fn open_mb(
        dir: &Path,
        file_name: &str,
        max_size_mb: u64,
        max_backups: u32,
    ) -> io::Result<Self> {
        let max_bytes = max_size_mb.clamp(1, 512).saturating_mul(BYTES_PER_MIB);
        Self::open(dir, file_name, max_bytes, max_backups.clamp(1, 50))
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Formats and appends one sanitized UTC log line.
    pub fn write_line(&self, level: &str, component: &str, message: &str) {
        let ts = format_utc_now();
        let clean = sanitize_message(message);
        let line = format!("{ts} [{level}] {component}: {clean}\n");
        if let Ok(mut guard) = self.inner.lock() {
            guard.write_formatted(&line);
        }
    }
}

fn sanitize_message(raw: &str) -> String {
    raw.chars()
        .map(|ch| {
            if ch == '\r' || ch == '\n' || ch.is_control() {
                ' '
            } else {
                ch
            }
        })
        .collect()
}

fn format_utc_now() -> String {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format_unix_millis_utc(dur.as_secs(), dur.subsec_millis())
}

/// Formats UTC seconds + milliseconds into ISO-8601 `YYYY-MM-DDTHH:MM:SS.mmmZ`.
fn format_unix_millis_utc(unix_secs: u64, millis: u32) -> String {
    let days = (unix_secs / 86_400) as i64;
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Howard Hinnant's civil-from-days algorithm (Gregorian UTC calendar, zero external crates).
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{RotatingFileLog, format_unix_millis_utc};

    #[test]
    fn formats_known_utc_timestamps_accurately() {
        assert_eq!(format_unix_millis_utc(0, 0), "1970-01-01T00:00:00.000Z");
        // 2026-12-22T04:30:00.123Z -> 1797913800
        assert_eq!(
            format_unix_millis_utc(1_797_913_800, 123),
            "2026-12-22T04:30:00.123Z"
        );
    }

    #[test]
    fn writes_sanitized_lines_and_rotates_on_size_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let log = RotatingFileLog::open(dir.path(), "control-api.log", 1024, 2).expect("open log");

        for i in 0..30 {
            log.write_line("INFO", "control-api", &format!("event #{i}\nwith-newline"));
        }

        let active = fs::read_to_string(dir.path().join("control-api.log")).expect("active log");
        assert!(active.contains("[INFO] control-api: event #29 with-newline"));
        assert!(dir.path().join("control-api.1.log").exists());
        assert!(!dir.path().join("control-api.3.log").exists());
    }
}
