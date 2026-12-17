//! The unified physical model: seven tables every format is normalised into
//! (spec §4). Rows are plain structs; M2 persists them as Parquet tables.

use serde::{Deserialize, Serialize};

use crate::error::Warning;
use crate::keycodec::KeyKind;

/// Table format of the scanned dataset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Parquet,
    Iceberg,
    Lance,
    Delta,
}

/// Whether orphan / retention analysis (R8, R9) may be trusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", content = "reason", rename_all = "snake_case")]
pub enum OrphanAnalysis {
    Enabled,
    Disabled(String),
}

/// `dataset_meta`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatasetMeta {
    pub dataset_id: String,
    pub format: Format,
    /// Parquet: `"1"`/`"2"` page format majority; Iceberg: `format-version`; Lance: data storage version.
    pub format_version: String,
    /// Scrubbed location.
    pub location: String,
    /// How the current metadata was found (Iceberg / Lance).
    pub metadata_resolution: Option<String>,
    pub scanned_at_ms: i64,
    pub current_snapshot_id: Option<i64>,
    pub reader_feature_flags: Option<u64>,
    pub writer_feature_flags: Option<u64>,
    pub orphan_analysis: OrphanAnalysis,
    /// Grace period applied to unreferenced files, in hours.
    pub orphan_grace_hours: u64,
    pub warnings: Vec<Warning>,
    /// Probe counters of the scan that produced this dataset.
    #[serde(default)]
    pub telemetry: crate::probe::ProbeTelemetry,
    /// True when the probe budget stopped the scan early.
    #[serde(default)]
    pub partial: bool,
    /// `"safe"` or `"redacted"`.
    #[serde(default = "default_redaction")]
    pub redaction: String,
    /// Query keys the table declares about itself (sort order, identifier
    /// fields, scalar indices).
    #[serde(default)]
    pub table_keys: Vec<crate::keys::TableKey>,
}

fn default_redaction() -> String {
    "safe".into()
}

/// `snapshots`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRow {
    pub snapshot_id: i64,
    pub parent_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub timestamp_ms: Option<i64>,
    pub operation: Option<String>,
    pub is_current: bool,
    /// Branch / tag names pointing at this snapshot.
    pub refs: Vec<String>,
}

/// `fields`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldRow {
    pub field_id: i32,
    pub name: String,
    /// Dotted path from the root.
    pub path: String,
    pub physical_type: String,
    pub logical_type: Option<String>,
    pub is_system_lineage: bool,
    pub is_tombstoned: bool,
    pub key_kind: KeyKind,
    /// Bytes of this column in data files modelled from their manifest
    /// entries without a chunk for it (large Iceberg tables).
    #[serde(default)]
    pub extra_bytes: u64,
}

/// `fragments` (Parquet: one per file; Iceberg: one per data file with its
/// delete files attached; Lance: one per fragment).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FragmentRow {
    pub fragment_id: u64,
    /// Partition values as JSON, when known.
    pub partition: Option<String>,
    pub row_count: u64,
    pub deleted_rows: u64,
    /// `None` when the format has no index concept or no index exists.
    pub has_index_coverage: Option<bool>,
}

/// What a file is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    Data,
    PositionDelete,
    EqualityDelete,
    DeletionVector,
    LanceDeletion,
    Manifest,
    Metadata,
    Index,
    Other,
}

/// Reachability class (spec §3.3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reachability {
    Active,
    HistoricalOnly,
    UnreferencedOrphan,
    UnreferencedRecent,
    /// Analysis disabled or the file was not listed.
    Unknown,
}

/// Encryption state of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Encryption {
    #[default]
    None,
    /// Parquet `PAR1` footer with `encryption_algorithm` set.
    PlaintextFooter,
    /// Parquet `PARE` footer.
    EncryptedFooter,
}

/// Outcome of probing one file. Serialized as a flat string:
/// `not_probed`, `ok`, `zero_byte`, `skipped:<reason>`, `failed:<code>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(into = "String", try_from = "String")]
pub enum ProbeStatus {
    #[default]
    NotProbed,
    Ok,
    ZeroByte,
    Skipped(String),
    Failed(String),
}

impl From<ProbeStatus> for String {
    fn from(p: ProbeStatus) -> String {
        match p {
            ProbeStatus::NotProbed => "not_probed".into(),
            ProbeStatus::Ok => "ok".into(),
            ProbeStatus::ZeroByte => "zero_byte".into(),
            ProbeStatus::Skipped(r) => format!("skipped:{r}"),
            ProbeStatus::Failed(c) => format!("failed:{c}"),
        }
    }
}

impl TryFrom<String> for ProbeStatus {
    type Error = String;
    fn try_from(s: String) -> Result<Self, String> {
        Ok(match s.as_str() {
            "not_probed" => Self::NotProbed,
            "ok" => Self::Ok,
            "zero_byte" => Self::ZeroByte,
            _ => match s.split_once(':') {
                Some(("skipped", r)) => Self::Skipped(r.into()),
                Some(("failed", c)) => Self::Failed(c.into()),
                _ => return Err(format!("unknown probe status {s}")),
            },
        })
    }
}

/// `files`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRow {
    pub file_id: u64,
    pub fragment_id: Option<u64>,
    /// Scrubbed path or key.
    pub path: String,
    pub kind: FileKind,
    pub reachability: Reachability,
    pub size_bytes: u64,
    /// Bytes of footer/metadata at the end of the file, when probed.
    pub meta_bytes: Option<u64>,
    pub row_count: Option<u64>,
    pub mtime_ms: Option<i64>,
    /// `created_by` / writer string.
    pub writer: Option<String>,
    /// File-level format version (`"1"`, `"2"`, `"2.1"`, …).
    pub format_version: Option<String>,
    pub encryption: Encryption,
    /// Lance: dead column bytes — field id `-2`, or a field id no longer in
    /// the current schema (metadata-only `drop_columns`, `alter_columns`).
    pub tombstoned_bytes: u64,
    /// Lance: bytes of hidden row lineage columns.
    pub lineage_bytes: u64,
    pub probe: ProbeStatus,
}

/// `chunks`: one row per (file, storage unit, field). The unit is a Parquet
/// row group or a whole Lance column.
/// `files.probe` of a data or delete file held only by a branch or tag
/// other than the current snapshot: kept, but not part of the table
/// queries read.
pub const PINNED_BY_REF: &str = "pinned by ref";

impl FileRow {
    /// A data file of the table as queries read it: active, and not held
    /// only by another branch or tag.
    pub fn is_live_data(&self) -> bool {
        self.kind == FileKind::Data
            && self.reachability == Reachability::Active
            && !matches!(&self.probe, ProbeStatus::Skipped(r) if r == PINNED_BY_REF)
    }

    /// A file of any kind held only by a branch or tag other than the
    /// current snapshot.
    pub fn is_pinned(&self) -> bool {
        matches!(&self.probe, ProbeStatus::Skipped(r) if r == PINNED_BY_REF)
    }

    /// A data file held only by a branch or tag other than the current
    /// snapshot.
    pub fn is_ref_pinned(&self) -> bool {
        self.kind == FileKind::Data
            && matches!(&self.probe, ProbeStatus::Skipped(r) if r == PINNED_BY_REF)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkRow {
    pub file_id: u64,
    pub unit_ordinal: u32,
    pub field_id: i32,
    pub row_count: u64,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: Option<u64>,
    /// Bytes of the values before any encoding or compression, from
    /// Parquet `SizeStatistics` (`BYTE_ARRAY` columns; no lengths or
    /// levels): what R2 judges compression by when every chunk of a
    /// column has it.
    #[serde(default)]
    pub unencoded_bytes: Option<u64>,
    pub codec: Option<String>,
    pub encodings: Vec<String>,
    /// Share of data pages that are PLAIN; `None` without `encoding_stats`.
    pub data_page_plain_ratio: Option<f64>,
    pub dict_present: bool,
    pub null_count: Option<u64>,
    pub distinct_count: Option<u64>,
    #[serde(with = "opt_hex")]
    pub min_sort_key: Option<Vec<u8>>,
    #[serde(with = "opt_hex")]
    pub max_sort_key: Option<Vec<u8>>,
    pub min_display: Option<String>,
    pub max_display: Option<String>,
    pub has_bloom: bool,
    pub has_page_index: bool,
    /// Dense rank of `min_sort_key` among all keys of the field (filled when archived).
    #[serde(default)]
    pub min_rank: Option<u64>,
    #[serde(default)]
    pub max_rank: Option<u64>,
}

/// `table_indices`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableIndexRow {
    pub index_id: String,
    pub name: String,
    pub kind: String,
    pub fields: Vec<i32>,
    pub covered_fragments: u64,
    pub uncovered_fragments: u64,
    pub size_bytes: Option<u64>,
}

/// One dataset in the unified model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Dataset {
    pub meta: DatasetMeta,
    pub snapshots: Vec<SnapshotRow>,
    pub fields: Vec<FieldRow>,
    pub fragments: Vec<FragmentRow>,
    pub files: Vec<FileRow>,
    pub chunks: Vec<ChunkRow>,
    pub indices: Vec<TableIndexRow>,
}

impl Dataset {
    pub fn file(&self, id: u64) -> Option<&FileRow> {
        self.files.iter().find(|f| f.file_id == id)
    }
    pub fn field_by_name(&self, name: &str) -> Option<&FieldRow> {
        self.fields
            .iter()
            .find(|f| f.name == name || f.path == name)
    }
    /// Files of a kind and reachability.
    pub fn files_where(&self, kind: FileKind, r: Reachability) -> impl Iterator<Item = &FileRow> {
        self.files
            .iter()
            .filter(move |f| f.kind == kind && f.reachability == r)
    }
}

mod opt_hex {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(b) => s.serialize_some(&hex::encode(b)),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let o: Option<String> = Option::deserialize(d)?;
        o.map(|s| hex::decode(s).map_err(serde::de::Error::custom))
            .transpose()
    }
}
