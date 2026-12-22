//! The unified physical model: seven tables every format is normalised into
//! (spec §4). Rows are plain structs; M2 persists them as Parquet tables.

use serde::{Deserialize, Serialize};

pub use crate::compact::{EncList, KeyBytes, OptU64, SmallStr, Sym};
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
    /// True when the probe budget stopped the scan early, or a live file or
    /// a manifest could not be read.
    #[serde(default)]
    pub partial: bool,
    /// `"safe"` or `"redacted"`.
    #[serde(default = "default_redaction")]
    pub redaction: String,
    /// Query keys the table declares about itself (sort order, identifier
    /// fields, scalar indices).
    #[serde(default)]
    pub table_keys: Vec<crate::keys::TableKey>,
    /// What maintenance scripts need of the table's own settings (7.0+).
    #[serde(default, skip_serializing_if = "Maintenance::is_default")]
    pub maintenance: Maintenance,
}

/// Table settings a maintenance script must respect (Iceberg).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Maintenance {
    /// `history.expire.max-snapshot-age-ms`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_max_age_ms: Option<u64>,
    /// `history.expire.min-snapshots-to-keep`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_snapshots: Option<u64>,
    /// The default partition spec's fields.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub partition_fields: Vec<PartitionField>,
}

impl Maintenance {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// One field of an Iceberg partition spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionField {
    pub name: String,
    pub source_id: i32,
    /// `identity`, `day`, `bucket[16]`, …
    pub transform: String,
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
    /// Whether every index covers it (before 7.0: any index). `None` when
    /// the format has no index concept or no index exists.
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

    /// A live Lance blob sidecar (`data/<stem>/*.blob`): column bytes of
    /// its fragment's data file kept beside it.
    pub fn is_blob_sidecar(&self) -> bool {
        self.kind == FileKind::Other
            && self.reachability == Reachability::Active
            && self.fragment_id.is_some()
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
    pub uncompressed_bytes: OptU64,
    /// Bytes of the values before any encoding or compression, from
    /// Parquet `SizeStatistics` (`BYTE_ARRAY` columns; no lengths or
    /// levels): what R2 judges compression by when every chunk of a
    /// column has it.
    #[serde(default)]
    pub unencoded_bytes: OptU64,
    /// Interned: reads as `&str`.
    pub codec: Option<Sym>,
    /// Interned: reads as `[Sym]`.
    pub encodings: EncList,
    /// Share of data pages that are PLAIN; `None` without `encoding_stats`.
    pub data_page_plain_ratio: Option<f64>,
    pub dict_present: bool,
    pub null_count: OptU64,
    pub distinct_count: OptU64,
    /// Inline up to 14 bytes: reads as `[u8]`.
    #[serde(with = "opt_hex")]
    pub min_sort_key: Option<KeyBytes>,
    #[serde(with = "opt_hex")]
    pub max_sort_key: Option<KeyBytes>,
    /// Inline up to 14 bytes: reads as `&str`. Not derivable from the sort
    /// key alone (a geometry's box shows a y the key does not hold).
    pub min_display: Option<SmallStr>,
    pub max_display: Option<SmallStr>,
    pub has_bloom: bool,
    pub has_page_index: bool,
    /// Dense rank of `min_sort_key` among all keys of the field (filled when archived).
    #[serde(default)]
    pub min_rank: OptU64,
    #[serde(default)]
    pub max_rank: OptU64,
}

/// `chunk_pages`: how one query-key column chunk's pages prune, from its
/// Parquet page index (ColumnIndex and OffsetIndex). Kept beside the
/// chunks, not in them: only key columns have one, and only for files
/// whose footer was read.
///
/// `point_share` is the share of the chunk's bytes a point lookup reads
/// once the row group is chosen: the value drawn from the chunk's rows
/// (uniform within each page's bounds), every page whose bounds hold it
/// read. Sorted pages give about `1 / pages`; pages that each span the
/// chunk give 1. Null-only pages are never read by a lookup.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkPages {
    pub file_id: u64,
    pub unit_ordinal: u32,
    pub field_id: i32,
    /// Data pages of the chunk.
    pub pages: u32,
    /// Rounded to six decimals when measured.
    pub point_share: f64,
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
    /// Live rows inside and outside the index (7.0+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub covered_rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncovered_rows: Option<u64>,
    /// Bytes every query through the index scans beside it: the fragments
    /// it does not cover, whole for a scalar index (measured: Lance reads
    /// every selected column there), the vector column for a vector one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncovered_bytes: Option<u64>,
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
    /// Page statistics of query-key column chunks (6.0+; empty in older
    /// archives and for files whose page index was not read).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pages: Vec<ChunkPages>,
}

impl Dataset {
    /// Rough bytes the dataset holds in memory: its rows and their strings
    /// (a chunk's sort keys and texts are inline, as most are).
    pub fn approx_bytes(&self) -> u64 {
        use std::mem::size_of;
        let strs = |v: &[Option<&String>]| v.iter().flatten().map(|s| s.capacity()).sum::<usize>();
        let files: usize = self
            .files
            .iter()
            .map(|f| {
                size_of::<FileRow>()
                    + f.path.capacity()
                    + strs(&[f.writer.as_ref(), f.format_version.as_ref()])
            })
            .sum();
        let fields: usize = self
            .fields
            .iter()
            .map(|f| size_of::<FieldRow>() + f.name.capacity() + f.path.capacity())
            .sum();
        let other = self.snapshots.len() * size_of::<SnapshotRow>()
            + self.fragments.len() * size_of::<FragmentRow>()
            + self.indices.len() * size_of::<TableIndexRow>()
            + self.pages.len() * size_of::<ChunkPages>();
        let spilled: u64 = self
            .chunks
            .iter()
            .map(|c| {
                let key = |k: &Option<crate::compact::KeyBytes>| {
                    k.as_deref()
                        .map_or(0, |v| crate::compact::spilled_bytes(v.len()))
                };
                let text = |t: &Option<crate::compact::SmallStr>| {
                    t.as_deref()
                        .map_or(0, |v| crate::compact::spilled_bytes(v.len()))
                };
                key(&c.min_sort_key)
                    + key(&c.max_sort_key)
                    + text(&c.min_display)
                    + text(&c.max_display)
            })
            .sum();
        (self.chunks.capacity() * size_of::<ChunkRow>() + files + fields + other) as u64 + spilled
    }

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

    use super::KeyBytes;

    pub fn serialize<S: Serializer>(v: &Option<KeyBytes>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(b) => s.serialize_some(&hex::encode(b)),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<KeyBytes>, D::Error> {
        let o: Option<std::borrow::Cow<'de, str>> = Option::deserialize(d)?;
        o.map(|s| {
            hex::decode(s.as_bytes())
                .map(KeyBytes::from)
                .map_err(serde::de::Error::custom)
        })
        .transpose()
    }
}
