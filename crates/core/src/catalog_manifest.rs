//! Pure domain dataset manifest types for offline Parquet Catalog inspection and lineage.
//!
//! Zero Nautilus or I/O dependencies; designed to represent both locally imported datasets and
//! externally captured Nautilus Rust `ParquetDataCatalog` layouts (`rust_canonical_only`, such as
//! `catalog_capture` output including optional `native_frames_v1` continuity metadata and active
//! unsealed `*.parquet.part` segment files).

use serde::{Deserialize, Serialize};

pub const DATASET_MANIFEST_SCHEMA_VERSION_V1: u32 = 1;
pub const CANONICAL_PARQUET_LAYOUT_V1: &str = "rust_canonical_only";

/// Single sealed Parquet file discovered under `{catalog_root}/data/...`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetFileEntryV1 {
    /// Catalog family directory under `data/` (e.g. `quotes`, `bars`, `trades`,
    /// `order_book_deltas`, `mark_prices`, `index_prices`, `funding_rate_update`,
    /// `crypto_perpetual`, or `custom/<TypeName>`).
    pub family: String,
    /// Partition identifier (e.g. `BTCUSDT-PERP.BINANCE` or
    /// `BTCUSDT-PERP.BINANCE-1-MINUTE-LAST-EXTERNAL`).
    pub identifier: String,
    /// Forward-slash normalized path relative to the catalog root.
    pub relative_path: String,
    pub size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ts_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ts_ns: Option<u64>,
    /// Hex-encoded BLAKE3 digest of the Parquet file bytes.
    pub blake3_hex: String,
    /// Optional `catalog_capture` continuity contract marker (e.g. `"native_frames_v1"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_contract: Option<String>,
    /// Optional `catalog_capture` window identifier (`capture_window_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_window_id: Option<String>,
    /// Optional monotonic segment ordinal within a capture window (`capture_segment_index`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_segment_index: Option<u64>,
    /// Optional local bootstrap row count carried by a segment (`capture_initialization_rows`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_initialization_rows: Option<u64>,
}

/// Continuity and gap summary for a `catalog_capture` `native_frames_v1` capture window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureWindowSummaryV1 {
    pub family: String,
    pub identifier: String,
    pub window_id: String,
    pub segment_count: usize,
    pub min_segment_index: u64,
    pub max_segment_index: u64,
    pub has_segment_gaps: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_segment_indices: Vec<u64>,
    pub total_rows: u64,
    pub initialization_rows: u64,
}

/// Versioned, self-contained dataset manifest describing a Nautilus Rust `ParquetDataCatalog`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetManifestV1 {
    pub schema_version: u32,
    pub dataset_id: String,
    pub catalog_path: String,
    pub layout: String,
    pub instruments: Vec<String>,
    pub data_families: Vec<String>,
    pub total_files: usize,
    pub total_rows: u64,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ts_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ts_ns: Option<u64>,
    /// Unsealed active segment files (`*.parquet.part`) discovered while capture is in progress.
    /// Excluded from backtest queries and manifest content hash.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_part_files: Vec<String>,
    /// Continuity window summaries derived from `catalog_capture` `native_frames_v1` metadata.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capture_windows: Vec<CaptureWindowSummaryV1>,
    pub files: Vec<DatasetFileEntryV1>,
    /// Deterministic BLAKE3 digest across all sorted sealed file entries.
    pub manifest_blake3_hex: String,
}
