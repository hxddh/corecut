//! Diagnostics R1–R10, the health score and the evidence SQL behind every
//! number (spec §5.3, §6).
//!
//! Every finding carries an `evidence_sql_id`; running that query in the
//! sandbox over the archive reproduces the finding's affected bytes.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::keycodec::KeyKind;
use crate::metrics::{self, ColumnOverlap, PartitionOverlap, fixed6};
use crate::model::{
    ChunkRow, Dataset, FileKind, FileRow, Format, OptU64, OrphanAnalysis, ProbeStatus, Reachability,
};

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// Thresholds (spec §6 defaults).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuleConfig {
    pub r1_plain_ratio: f64,
    pub r2_min_column_bytes: u64,
    pub r2_min_compression_ratio: f64,
    pub r3_ebsf_floor: f64,
    pub r3_ebsf_chunk_factor: f64,
    pub r3_min_depth: f64,
    pub r3_low_cardinality: u64,
    pub r3_min_chunks: usize,
    pub r4_min_files: usize,
    pub r4_target_file_bytes: u64,
    pub r4_small_row_group_bytes: u64,
    pub r4_min_row_groups: usize,
    pub r5_uncovered_row_ratio: f64,
    pub r6_delete_ratio: f64,
    pub r7_min_ratio: f64,
    pub r7_min_bytes: u64,
    pub r8_min_ratio: f64,
    /// R10: a shredded variant column whose residual `value` holds at
    /// least this share of its value bytes.
    pub r10_residual_ratio: f64,
    /// R10: a `typed_value` sub-column at least this null is shredded to a
    /// type the data does not have.
    pub r10_typed_null_ratio: f64,
    /// R10 judges variant columns of at least this many bytes.
    pub r10_min_column_bytes: u64,
    /// Partitions are judged with partition-sized thresholds (inside
    /// partitions and when one partition is in view): R2's column floor
    /// becomes `r2_min_partition_column_bytes` and R4 drops its
    /// table-size guard.
    pub partition_scaled: bool,
    pub r2_min_partition_column_bytes: u64,
    /// R4 fires only on data at least this many target files large.
    pub r4_min_total_targets: u64,
    /// Query keys declared by the user (column paths): the columns queries
    /// filter on. Empty: the table's own declarations, else its layout.
    pub keys: Vec<String>,
}

impl RuleConfig {
    /// The thresholds one partition is judged with.
    pub fn for_partition(&self) -> RuleConfig {
        if !self.partition_scaled {
            return self.clone();
        }
        RuleConfig {
            r2_min_column_bytes: self
                .r2_min_column_bytes
                .min(self.r2_min_partition_column_bytes),
            r10_min_column_bytes: self
                .r10_min_column_bytes
                .min(self.r2_min_partition_column_bytes),
            r4_min_total_targets: 0,
            ..self.clone()
        }
    }
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            r1_plain_ratio: 0.5,
            r2_min_column_bytes: 64 * MIB,
            r2_min_compression_ratio: 1.05,
            r3_ebsf_floor: 0.25,
            r3_ebsf_chunk_factor: 4.0,
            r3_min_depth: 2.0,
            r3_low_cardinality: 16,
            r3_min_chunks: 3,
            r4_min_files: 8,
            r4_target_file_bytes: 512 * MIB,
            r4_small_row_group_bytes: 16 * MIB,
            r4_min_row_groups: 32,
            r5_uncovered_row_ratio: 0.05,
            r6_delete_ratio: 0.10,
            r7_min_ratio: 0.01,
            r7_min_bytes: GIB,
            r8_min_ratio: 0.20,
            r10_residual_ratio: 0.5,
            r10_typed_null_ratio: 0.9,
            r10_min_column_bytes: 16 * MIB,
            partition_scaled: true,
            r2_min_partition_column_bytes: 4 * MIB,
            r4_min_total_targets: 0,
            keys: Vec::new(),
        }
    }
}

/// Rule identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RuleId {
    R1,
    R2,
    R3,
    R4,
    R5,
    R6,
    R7,
    R8,
    R9,
    R10,
}

impl RuleId {
    pub const ALL: [RuleId; 10] = [
        Self::R1,
        Self::R2,
        Self::R3,
        Self::R4,
        Self::R5,
        Self::R6,
        Self::R7,
        Self::R8,
        Self::R9,
        Self::R10,
    ];

    /// Health score weight (spec §5.3).
    pub fn weight(self) -> f64 {
        match self {
            Self::R1 => 0.30,
            Self::R2 => 0.20,
            Self::R3 => 0.40,
            Self::R4 => 0.30,
            Self::R5 => 0.10,
            Self::R6 => 0.30,
            Self::R7 => 0.20,
            Self::R8 => 0.15,
            Self::R9 => 0.25,
            Self::R10 => 0.15,
        }
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::R1 => "Dictionary encoding degraded to PLAIN",
            Self::R2 => "Large columns stored uncompressed or with a weak codec",
            Self::R3 => "Out-of-order data: overlapping zone maps",
            Self::R4 => "Small files / small row groups",
            Self::R5 => "Index coverage gap",
            Self::R6 => "Accumulated deletes",
            Self::R7 => "Dead column bytes (tombstoned or dropped)",
            Self::R8 => "Snapshot retention bloat",
            Self::R9 => "Orphan files",
            Self::R10 => "Variant shredding waste",
        }
    }

    pub fn evidence_id(self) -> String {
        format!("ev.{}", format!("{self:?}").to_ascii_lowercase())
    }
}

/// Severity from the rule's weighted impact `w × x`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Low,
    Medium,
    High,
    Critical,
}

impl Severity {
    /// The most a finding about `bytes` can be: impact alone would rank a
    /// kilobyte table above a large one.
    pub fn cap_for_bytes(bytes: u64) -> Self {
        if bytes < GIB {
            Self::Low
        } else if bytes < 10 * GIB {
            Self::Medium
        } else if bytes < 100 * GIB {
            Self::High
        } else {
            Self::Critical
        }
    }

    /// The most a finding about `n` surplus files can be.
    pub fn cap_for_files(n: u64) -> Self {
        if n < 1_000 {
            Self::Low
        } else if n < 10_000 {
            Self::Medium
        } else if n < 100_000 {
            Self::High
        } else {
            Self::Critical
        }
    }

    /// The most a finding of this severity takes off the health score: the
    /// top of its impact band. A finding capped by size counts no more than
    /// its severity says.
    pub fn max_penalty(self) -> f64 {
        match self {
            Self::Low => 0.03,
            Self::Medium => 0.1,
            Self::High => 0.2,
            Self::Critical => 1.0,
        }
    }

    pub fn from_impact(v: f64) -> Self {
        if v >= 0.2 {
            Self::Critical
        } else if v >= 0.1 {
            Self::High
        } else if v >= 0.03 {
            Self::Medium
        } else {
            Self::Low
        }
    }
}

/// One diagnosis.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Finding {
    pub rule: RuleId,
    pub title: String,
    pub severity: Severity,
    /// Bytes the rule applies to.
    pub affected_bytes: u64,
    /// The denominator used for `ratio`.
    pub base_bytes: u64,
    /// `x_r` of the health score, in `[0, 1]`.
    #[serde(with = "fixed6")]
    pub ratio: f64,
    /// Bytes a maintenance action could free.
    pub reclaimable_bytes: Option<u64>,
    pub field_ids: Vec<i32>,
    /// Paths of `field_ids`, filled for reports (not stored in archives).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    pub file_count: u64,
    /// Up to 20 example file ids.
    pub sample_file_ids: Vec<u64>,
    /// Every file the finding points at (computed, never stored).
    #[serde(skip)]
    pub file_ids: Vec<u64>,
    /// Rule-specific numbers (never business values).
    pub detail: serde_json::Value,
    pub evidence_sql_id: String,
}

impl Finding {
    /// What the finding takes off the health score, of 1.
    pub fn penalty(&self) -> f64 {
        (self.rule.weight() * self.ratio).min(self.severity.max_penalty())
    }
}

/// A named query over the archive tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceQuery {
    pub id: String,
    pub title: String,
    pub sql: String,
}

/// Physical summary of one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub field_id: i32,
    pub path: String,
    pub key_kind: KeyKind,
    pub chunks: usize,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: Option<u64>,
    /// Share of all chunk bytes.
    #[serde(with = "fixed6")]
    pub share: f64,
    #[serde(with = "fixed6::opt")]
    pub compression_ratio: Option<f64>,
    /// Bytes-weighted PLAIN data page share, when encoding stats exist.
    #[serde(with = "fixed6::opt")]
    pub plain_ratio: Option<f64>,
    pub dict_present: bool,
    pub codecs: Vec<String>,
    pub is_dead: bool,
    pub is_system_lineage: bool,
    pub overlap: ColumnOverlap,
    /// Overlap inside partitions, when the dataset has two or more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intra: Option<PartitionOverlap>,
    /// Overlap of whole files (inside partitions when there are two or
    /// more): the share of data a query filtering on this column opens
    /// when files are pruned by their bounds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<FileOverlap>,
}

/// Overlap of whole files on one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileOverlap {
    /// Files with bounds on the column.
    pub files: usize,
    /// Expected share of data bytes in the files a query opens.
    #[serde(with = "fixed6::opt")]
    pub ebsf: Option<f64>,
    /// The share when files do not overlap.
    #[serde(with = "fixed6::opt")]
    pub ideal: Option<f64>,
    /// Mean overlap depth of whole files on the column.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub mean_overlap_depth: Option<f64>,
}

/// Everything derived from a dataset.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Assessment {
    /// Rules firing inside each partition taken alone (computed when the
    /// snapshot is made or opened, never stored); `None` when not
    /// computed.
    #[serde(skip)]
    pub partitions: Option<Vec<(String, Finding)>>,
    /// 0 when not [`Self::assessed`].
    pub health_score: u32,
    /// False when there is no health score: see [`Self::unscored`].
    #[serde(default = "yes")]
    pub assessed: bool,
    /// Why there is no health score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unscored: Option<Unscored>,
    /// The scan did not read all of the table ([`DatasetMeta::partial`]).
    ///
    /// [`DatasetMeta::partial`]: crate::model::DatasetMeta::partial
    #[serde(default)]
    pub partial: bool,
    pub findings: Vec<Finding>,
    pub columns: Vec<ColumnStats>,
    pub evidence: Vec<EvidenceQuery>,
    pub totals: Totals,
    pub config: RuleConfig,
    /// The query keys order was judged on.
    #[serde(default)]
    pub keys: crate::keys::QueryKeys,
    /// The rules this assessment was made with ([`RULES_VERSION`]); older
    /// assessments are made again when their archive is opened.
    #[serde(default)]
    pub rules_version: u32,
}

/// Why a table has no health score.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unscored {
    /// Nothing of the table could be read: no finding means nothing.
    Unread,
    /// Part of the table was not read.
    Partial,
    /// No query is known: no key was declared, and the table has no sort
    /// order and no index. Whether its layout is good depends on them.
    NoQueries,
}

impl Unscored {
    /// In English.
    pub fn text(self) -> &'static str {
        match self {
            Self::Unread => "nothing of the table could be read",
            Self::Partial => "part of the table was not read",
            Self::NoQueries => "no query is known: name a column queries filter on with --key",
        }
    }
}

pub(crate) fn yes() -> bool {
    true
}

/// Whether there is anything to give a score to: some unit of a live file
/// was read or modelled, or the table is known to be empty.
fn is_assessable(ds: &Dataset, t: &Totals) -> bool {
    if t.active_data_files == 0 {
        // No live file and an incomplete read: the list of files itself is
        // what could not be read.
        return !ds.meta.partial;
    }
    t.units > 0
        || ds
            .files
            .iter()
            .filter(|f| f.is_live_data())
            .all(|f| f.probe == ProbeStatus::Ok && f.row_count == Some(0))
}

/// Version of the rules: 3 judges order on query keys only and caps
/// severity by size (Corecut 3.0); 4 judges a composite sort order by its
/// first column, reads overlapping files as opened (not read), counts
/// only mergeable small files and leaves ref-pinned files out (3.2); 7
/// bounds a finding's penalty by its severity, counts live rows and gives
/// unreadable tables no score; 8 scores only tables read whole whose queries
/// are known, and reports large vector columns without an index.
pub const RULES_VERSION: u32 = 8;

/// Dataset-level byte and row totals.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Totals {
    pub active_data_files: u64,
    pub active_data_bytes: u64,
    /// Rows queries see: deleted rows are not counted (equality deletes,
    /// whose matches are not known, are).
    pub rows: u64,
    /// Rows still stored but deleted (by delete files, vectors, Lance
    /// deletions).
    #[serde(default)]
    pub deleted_rows: u64,
    pub chunk_bytes: u64,
    /// Distinct storage units (row groups / Lance columns) with chunks.
    #[serde(default)]
    pub units: u64,
    pub delete_files: u64,
    pub delete_bytes: u64,
    pub historical_bytes: u64,
    pub orphan_bytes: u64,
    pub recent_unreferenced_bytes: u64,
    pub dead_column_bytes: u64,
    pub probe_wire_bytes: u64,
    /// Probe bytes read / active data bytes.
    #[serde(with = "fixed6")]
    pub probe_ratio: f64,
}

fn ratio(n: u64, d: u64) -> f64 {
    if d == 0 {
        0.0
    } else {
        (n as f64 / d as f64).clamp(0.0, 1.0)
    }
}

/// Median with linear interpolation (DuckDB `median`).
fn median(mut v: Vec<u64>) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2] as f64
    } else {
        (v[n / 2 - 1] as f64 + v[n / 2] as f64) / 2.0
    })
}

/// A delete file whose rows are not charged on their own: it applies to no
/// live data file, or its rows are already charged to several.
fn uncharged(f: &FileRow) -> bool {
    use crate::formats::iceberg::{DANGLING, SPREAD};
    matches!(&f.probe, ProbeStatus::Skipped(r) if r == DANGLING || r == SPREAD)
}

fn is_delete(k: FileKind) -> bool {
    matches!(
        k,
        FileKind::PositionDelete
            | FileKind::EqualityDelete
            | FileKind::DeletionVector
            | FileKind::LanceDeletion
    )
}

/// Rows the live data files hold, deleted ones included.
pub fn stored_rows(ds: &Dataset) -> u64 {
    ds.fragments.iter().map(|f| f.row_count).sum()
}

/// Rows of live position delete files that name no single data file.
fn unattributed_deletes(ds: &Dataset) -> u64 {
    ds.files
        .iter()
        .filter(|f| {
            is_delete(f.kind)
                && f.kind != FileKind::EqualityDelete
                && f.reachability == Reachability::Active
                && f.fragment_id.is_none()
                && !uncharged(f)
                && !f.is_pinned()
        })
        .filter_map(|f| f.row_count)
        .sum()
}

pub fn totals(ds: &Dataset) -> Totals {
    let mut t = Totals::default();
    for f in &ds.files {
        match (f.kind, f.reachability) {
            (FileKind::Data, Reachability::Active) if !f.is_live_data() => {}
            (FileKind::Data, Reachability::Active) => {
                t.active_data_files += 1;
                t.active_data_bytes += f.size_bytes;
                t.dead_column_bytes += f.tombstoned_bytes;
            }
            (k, Reachability::Active) if is_delete(k) && !f.is_pinned() => {
                t.delete_files += 1;
                t.delete_bytes += f.size_bytes;
            }
            _ if f.is_blob_sidecar() => t.active_data_bytes += f.size_bytes,
            _ => {}
        }
        match f.reachability {
            Reachability::HistoricalOnly => t.historical_bytes += f.size_bytes,
            Reachability::UnreferencedOrphan => t.orphan_bytes += f.size_bytes,
            Reachability::UnreferencedRecent => t.recent_unreferenced_bytes += f.size_bytes,
            _ => {}
        }
    }
    let stored = stored_rows(ds);
    let attributed: u64 = ds.fragments.iter().map(|f| f.deleted_rows).sum();
    t.deleted_rows = (attributed + unattributed_deletes(ds)).min(stored);
    t.rows = stored - t.deleted_rows;
    t.chunk_bytes = ds.chunks.iter().map(|c| c.compressed_bytes).sum();
    t.units = ds
        .chunks
        .iter()
        .map(|c| (c.file_id, c.unit_ordinal))
        .collect::<BTreeSet<_>>()
        .len() as u64;
    t.probe_wire_bytes = ds.meta.telemetry.wire_bytes;
    t.probe_ratio = ratio(t.probe_wire_bytes, t.active_data_bytes);
    t
}

/// The partition of each data file's fragment (`""` when unknown).
pub fn file_partitions(ds: &Dataset) -> BTreeMap<u64, String> {
    let parts: BTreeMap<u64, &str> = ds
        .fragments
        .iter()
        .map(|f| (f.fragment_id, f.partition.as_deref().unwrap_or("")))
        .collect();
    ds.files
        .iter()
        .filter(|f| f.kind == FileKind::Data)
        .map(|f| {
            let p = f
                .fragment_id
                .and_then(|id| parts.get(&id))
                .copied()
                .unwrap_or("");
            (f.file_id, p.to_string())
        })
        .collect()
}

/// Per-column statistics, ordered by compressed bytes (largest first).
pub fn column_stats(ds: &Dataset) -> Vec<ColumnStats> {
    let extra: BTreeMap<i32, u64> = ds
        .fields
        .iter()
        .filter(|f| f.extra_bytes > 0)
        .map(|f| (f.field_id, f.extra_bytes))
        .collect();
    let total: u64 =
        ds.chunks.iter().map(|c| c.compressed_bytes).sum::<u64>() + extra.values().sum::<u64>();
    let mut by_field: BTreeMap<i32, Vec<&ChunkRow>> = BTreeMap::new();
    for c in &ds.chunks {
        by_field.entry(c.field_id).or_default().push(c);
    }
    for id in extra.keys() {
        by_field.entry(*id).or_default();
    }
    let fields: BTreeMap<i32, &crate::model::FieldRow> =
        ds.fields.iter().map(|f| (f.field_id, f)).collect();
    let partition_of = file_partitions(ds);
    let partitioned = partition_of.values().collect::<BTreeSet<_>>().len() >= 2;
    // Files modelled from their manifest entries have one chunk for the
    // whole file: row-group overlap is measured on the files whose footers
    // were read (when there are any), whole-file overlap on all of them.
    let modelled = modelled_files(ds);
    let file_bytes: BTreeMap<u64, u64> = ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::Data)
        .map(|f| (f.file_id, f.size_bytes))
        .collect();
    let mut out: Vec<ColumnStats> = by_field
        .into_iter()
        .map(|(fid, cs)| {
            let f = fields.get(&fid);
            let kind = f.map(|f| f.key_kind).unwrap_or(KeyKind::Unsupported);
            let compressed: u64 = cs.iter().map(|c| c.compressed_bytes).sum::<u64>()
                + extra.get(&fid).copied().unwrap_or(0);
            let mut uncomp_sum = 0u64;
            let mut uncomp_comp_sum = 0u64;
            let mut has_uncomp = false;
            for c in &cs {
                if let Some(u) = c.uncompressed_bytes.get() {
                    uncomp_sum += u;
                    uncomp_comp_sum += c.compressed_bytes;
                    has_uncomp = true;
                }
            }
            let uncompressed = has_uncomp.then_some(uncomp_sum);
            let (mut pn, mut pd) = (0f64, 0f64);
            for c in &cs {
                if let Some(r) = c.data_page_plain_ratio {
                    pn += r * c.compressed_bytes as f64;
                    pd += c.compressed_bytes as f64;
                }
            }
            let codecs: BTreeSet<crate::model::Sym> = cs.iter().filter_map(|c| c.codec).collect();
            let sortable = !matches!(kind, KeyKind::Unsupported);
            let view = UnitView::new(&cs, &modelled);
            ColumnStats {
                field_id: fid,
                path: f
                    .map(|f| f.path.clone())
                    .unwrap_or_else(|| format!("<field {fid}>")),
                key_kind: kind,
                chunks: cs.len(),
                compressed_bytes: compressed,
                uncompressed_bytes: uncompressed,
                share: ratio(compressed, total),
                compression_ratio: uncompressed
                    .filter(|_| uncomp_comp_sum > 0)
                    .map(|u| u as f64 / uncomp_comp_sum as f64),
                plain_ratio: (pd > 0.0).then_some(pn / pd),
                dict_present: cs.iter().any(|c| c.dict_present),
                codecs: codecs.into_iter().map(String::from).collect(),
                is_dead: f.is_some_and(|f| f.is_tombstoned),
                is_system_lineage: f.is_some_and(|f| f.is_system_lineage),
                overlap: if sortable {
                    view.overlap(&cs)
                } else {
                    metrics::column_overlap(&[])
                },
                files: sortable
                    .then(|| file_overlap(&cs, &file_bytes, &partition_of, partitioned))
                    .flatten(),
                intra: (sortable && partitioned)
                    .then(|| {
                        let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
                        for &c in &cs {
                            let p = partition_of.get(&c.file_id).map_or("", String::as_str);
                            groups.entry(p).or_default().push(c);
                        }
                        metrics::partition_overlap_by(
                            &groups.into_values().collect::<Vec<_>>(),
                            &|g| view.overlap(g),
                        )
                    })
                    .flatten(),
            }
        })
        .collect();
    out.sort_by(|a, b| {
        b.compressed_bytes
            .cmp(&a.compressed_bytes)
            .then(a.field_id.cmp(&b.field_id))
    });
    out
}

/// Files modelled from manifest statistics (one whole-file interval per
/// column), not from a footer read.
pub fn modelled_files(ds: &Dataset) -> BTreeSet<u64> {
    ds.files
        .iter()
        .filter(|f| {
            matches!(&f.probe, crate::model::ProbeStatus::Skipped(r)
                if r == crate::formats::manifest_stats::MANIFEST)
        })
        .map(|f| f.file_id)
        .collect()
}

/// The chunks row-group overlap is measured on: those of files whose
/// footers were read, unless none were. What a lookup reads goes through
/// [`UnitView`], so every view agrees with R3.
pub fn units_of<'a>(cs: &[&'a ChunkRow], modelled: &BTreeSet<u64>) -> Vec<&'a ChunkRow> {
    let detailed: Vec<&'a ChunkRow> = cs
        .iter()
        .copied()
        .filter(|c| !modelled.contains(&c.file_id))
        .collect();
    if detailed.is_empty() {
        cs.to_vec()
    } else {
        detailed
    }
}

/// Each file's chunks as one interval (their union, their bytes), and the
/// files with a chunk of unknown bounds.
fn file_intervals(cs: &[&ChunkRow]) -> (BTreeMap<u64, ChunkRow>, BTreeSet<u64>) {
    let mut per_file: BTreeMap<u64, ChunkRow> = BTreeMap::new();
    let mut unknown: BTreeSet<u64> = BTreeSet::new();
    for c in cs {
        let (Some(lo), Some(hi)) = (&c.min_sort_key, &c.max_sort_key) else {
            let all_null = c.row_count > 0 && c.null_count == Some(c.row_count);
            if !all_null {
                unknown.insert(c.file_id);
            }
            continue;
        };
        let e = per_file.entry(c.file_id).or_insert_with(|| ChunkRow {
            unit_ordinal: 0,
            row_count: 0,
            compressed_bytes: 0,
            min_sort_key: Some(lo.clone()),
            max_sort_key: Some(hi.clone()),
            distinct_count: OptU64::NONE,
            ..(*c).clone()
        });
        e.row_count += c.row_count;
        e.compressed_bytes += c.compressed_bytes;
        if e.min_sort_key.as_ref().is_some_and(|m| lo < m) {
            e.min_sort_key = Some(lo.clone());
        }
        if e.max_sort_key.as_ref().is_some_and(|m| hi > m) {
            e.max_sort_key = Some(hi.clone());
        }
    }
    (per_file, unknown)
}

/// How a lookup prunes one column's storage units. Where footers were read
/// for a sample only, the sample's row groups alone would put a floor of
/// `1 / sampled files` under every figure: files are then weighed by their
/// own bounds (every file's, when the metadata has them), and the sample
/// only says how much of a file its row groups leave to read.
#[derive(Debug)]
pub struct UnitView<'a> {
    /// The chunks of the files whose footers were read ([`units_of`]).
    pub units: Vec<&'a ChunkRow>,
    sample: Option<Sample>,
}

#[derive(Debug)]
struct Sample {
    /// Share of a file a point lookup reads once the file is opened.
    inside: f64,
    /// Row groups per file.
    per_file: f64,
    /// Files of the table per file with bounds.
    files: f64,
}

type Inner<'f> = Option<&'f dyn Fn(&ChunkRow, f64) -> f64>;

impl<'a> UnitView<'a> {
    pub fn new(cs: &[&'a ChunkRow], modelled: &BTreeSet<u64>) -> Self {
        let units = units_of(cs, modelled);
        let sampled: BTreeSet<u64> = units.iter().map(|c| c.file_id).collect();
        if modelled.is_empty() || units.iter().all(|c| modelled.contains(&c.file_id)) {
            return Self {
                units,
                sample: None,
            };
        }
        let mut by_file: BTreeMap<u64, Vec<&ChunkRow>> = BTreeMap::new();
        for c in &units {
            by_file.entry(c.file_id).or_default().push(c);
        }
        let (mut inside, mut n, mut w, mut files) = (0.0, 0usize, 0.0, 0usize);
        for g in by_file.values() {
            let o = metrics::column_overlap(g);
            if let Some(e) = o.ebsf {
                inside += e * o.total_bytes as f64;
                w += o.total_bytes as f64;
                n += o.intervals;
                files += 1;
            }
        }
        let bounded = cs
            .iter()
            .any(|c| modelled.contains(&c.file_id) && c.min_sort_key.is_some());
        let sample = Sample {
            inside: if w > 0.0 { inside / w } else { 1.0 },
            per_file: n as f64 / files.max(1) as f64,
            files: if bounded {
                1.0
            } else {
                (sampled.len() + modelled.len()) as f64 / sampled.len() as f64
            },
        };
        Self {
            units,
            sample: Some(sample),
        }
    }

    /// [`metrics::range_fraction_with`] of `group` (all the column's chunks,
    /// or one partition's).
    pub fn read(&self, group: &[&ChunkRow], width: f64, inner: Inner<'_>) -> Option<f64> {
        let Some(s) = &self.sample else {
            return match inner {
                None => metrics::range_fraction(group, width),
                Some(f) => metrics::range_fraction_with(group, width, f),
            };
        };
        let page = inner.map_or(1.0, |f| {
            let (mut sum, mut w) = (0.0, 0.0);
            for c in &self.units {
                sum += f(c, 0.0) * c.compressed_bytes as f64;
                w += c.compressed_bytes as f64;
            }
            if w > 0.0 { sum / w } else { 1.0 }
        });
        let inside = s.inside * page;
        let files = file_intervals(group).0;
        let rows: Vec<&ChunkRow> = files.values().collect();
        let at = |w| metrics::range_fraction_with(&rows, w, &|_, rel| (inside + rel).min(1.0));
        let read = at(width)?;
        if s.files <= 1.0 {
            return Some(read);
        }
        // Only sampled files have bounds. A value always hits its own file:
        // that part shrinks as the files are more; how often it hits another
        // file does not.
        let sum = |f: fn(&ChunkRow) -> u64| rows.iter().map(|c| f(c) as f64).sum::<f64>();
        let (m, b) = (sum(|c| c.row_count), sum(|c| c.compressed_bytes));
        let own: f64 = rows
            .iter()
            .map(|c| c.row_count as f64 * c.compressed_bytes as f64)
            .sum::<f64>()
            / (m * b).max(f64::MIN_POSITIVE);
        let point = at(0.0)?;
        if own >= 1.0 {
            return Some(read);
        }
        let other = ((point - inside * own) / (1.0 - own)).max(0.0);
        let own_all = own / s.files;
        let table = inside * own_all + (1.0 - own_all) * other;
        Some((read - (point - table).max(0.0)).clamp(0.0, 1.0))
    }

    /// [`metrics::column_overlap`] of `group`.
    pub fn overlap(&self, group: &[&ChunkRow]) -> ColumnOverlap {
        let Some(s) = &self.sample else {
            return metrics::column_overlap(group);
        };
        let files = file_intervals(group).0;
        let o = metrics::column_overlap(&files.values().collect::<Vec<_>>());
        ColumnOverlap {
            intervals: (o.intervals as f64 * s.per_file * s.files).round() as usize,
            ebsf: self.read(group, 0.0, None),
            mean_overlap_depth: o
                .mean_overlap_depth
                .map(|d| d * (s.per_file * s.inside).max(1.0)),
            unknown_bytes: group
                .iter()
                .filter(|c| c.min_sort_key.is_none() || c.max_sort_key.is_none())
                .map(|c| c.compressed_bytes)
                .sum(),
            ..o
        }
    }
}

/// [`FileOverlap`] of one column's chunks: each file becomes one interval
/// (its chunks' union) weighted by the file's bytes.
fn file_overlap(
    cs: &[&ChunkRow],
    file_bytes: &BTreeMap<u64, u64>,
    partition_of: &BTreeMap<u64, String>,
    partitioned: bool,
) -> Option<FileOverlap> {
    let (mut per_file, unknown) = file_intervals(cs);
    for (id, c) in &mut per_file {
        c.compressed_bytes = file_bytes.get(id).copied().unwrap_or(0);
    }
    for id in &unknown {
        per_file.remove(id);
    }
    let rows: Vec<&ChunkRow> = per_file.values().collect();
    if rows.is_empty() {
        return None;
    }
    let (ebsf, ideal, mean_overlap_depth) = if partitioned {
        let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
        for c in &rows {
            let p = partition_of.get(&c.file_id).map_or("", String::as_str);
            groups.entry(p).or_default().push(c);
        }
        if let Some(p) = metrics::partition_overlap(&groups.into_values().collect::<Vec<_>>()) {
            (p.ebsf, p.ideal_ebsf, p.mean_overlap_depth)
        } else {
            let o = metrics::column_overlap(&rows);
            (
                o.ebsf,
                Some(1.0 / o.intervals.max(1) as f64),
                o.mean_overlap_depth,
            )
        }
    } else {
        let o = metrics::column_overlap(&rows);
        (
            o.ebsf,
            Some(1.0 / o.intervals.max(1) as f64),
            o.mean_overlap_depth,
        )
    };
    Some(FileOverlap {
        files: rows.len(),
        ebsf,
        ideal,
        mean_overlap_depth,
    })
}

struct Ctx<'a> {
    ds: &'a Dataset,
    cfg: &'a RuleConfig,
    t: &'a Totals,
    cols: &'a [ColumnStats],
    /// Dropped or tombstoned columns: R7's, and no other rule's.
    dead: BTreeSet<i32>,
    /// The columns R3 judges.
    keys: &'a crate::keys::QueryKeys,
    /// Data files modelled from manifest statistics (no footer read):
    /// encoding rules judge the files with footers and scale to the table.
    modelled: BTreeSet<u64>,
}

impl Ctx<'_> {
    /// Whether the chunk comes from a footer (encodings, codecs, pages).
    fn detailed(&self, c: &ChunkRow) -> bool {
        !self.modelled.contains(&c.file_id)
    }

    /// Footer and index bytes over data bytes: what opening a file costs,
    /// as a share of reading it (files without a footer read take the
    /// average of those with one).
    fn meta_share(&self) -> f64 {
        let (mut meta, mut with) = (0u64, 0u64);
        let mut files = 0u64;
        for f in &self.ds.files {
            if f.is_live_data() {
                files += 1;
                if let Some(m) = f.meta_bytes {
                    meta += m;
                    with += 1;
                }
            }
        }
        if with == 0 || self.t.active_data_bytes == 0 {
            return 0.0;
        }
        let est = meta as f64 / with as f64 * files as f64;
        (est / self.t.active_data_bytes as f64).min(1.0)
    }

    /// Bytes of every column of every live data file.
    fn all_column_bytes(&self) -> u64 {
        self.t.chunk_bytes + self.ds.fields.iter().map(|f| f.extra_bytes).sum::<u64>()
    }

    /// All column bytes over the bytes of the chunks that have footer
    /// detail: what a finding measured on the detailed chunks scales by.
    fn detail_scale(&self) -> f64 {
        if self.modelled.is_empty() {
            return 1.0;
        }
        let detail: u64 = self
            .ds
            .chunks
            .iter()
            .filter(|c| self.detailed(c))
            .map(|c| c.compressed_bytes)
            .sum();
        let all = self.all_column_bytes();
        if detail == 0 {
            0.0
        } else {
            all as f64 / detail as f64
        }
    }
}

fn finding(rule: RuleId, affected: u64, base: u64, x: f64) -> Finding {
    Finding {
        rule,
        title: rule.title().into(),
        severity: Severity::from_impact(rule.weight() * x).min(Severity::cap_for_bytes(affected)),
        affected_bytes: affected,
        base_bytes: base,
        ratio: x.clamp(0.0, 1.0),
        reclaimable_bytes: None,
        field_ids: Vec::new(),
        columns: Vec::new(),
        file_count: 0,
        sample_file_ids: Vec::new(),
        file_ids: Vec::new(),
        detail: serde_json::Value::Null,
        evidence_sql_id: rule.evidence_id(),
    }
}

fn with_files(mut f: Finding, ids: impl IntoIterator<Item = u64>) -> Finding {
    let ids: BTreeSet<u64> = ids.into_iter().collect();
    f.file_count = ids.len() as u64;
    f.sample_file_ids = ids.iter().copied().take(20).collect();
    f.file_ids = ids.into_iter().collect();
    f
}

const DELETE_KINDS_SQL: &str =
    "('position_delete','equality_delete','deletion_vector','lance_deletion')";

fn r1(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let t = c.cfg.r1_plain_ratio;
    // Degraded means a column a dictionary serves well in some chunks fell
    // back to PLAIN in others. A column that falls back everywhere (random
    // ids, hashes) is too unique for a dictionary: PLAIN is right for it.
    let dict_fields: BTreeSet<i32> =
        c.ds.chunks
            .iter()
            .filter(|x| x.dict_present && x.data_page_plain_ratio.is_some_and(|r| r < t))
            .map(|x| x.field_id)
            .collect();
    let hits: Vec<&ChunkRow> =
        c.ds.chunks
            .iter()
            .filter(|x| {
                x.data_page_plain_ratio.is_some_and(|r| r >= t)
                    && dict_fields.contains(&x.field_id)
                    && !c.dead.contains(&x.field_id)
            })
            .collect();
    let ev = EvidenceQuery {
        id: RuleId::R1.evidence_id(),
        title: "Chunks whose data pages are mostly PLAIN on dictionary-encoded columns".into(),
        sql: format!(
            "SELECT f.path AS column_path, c.file_id, c.unit_ordinal, c.compressed_bytes, c.data_page_plain_ratio\n\
             FROM chunks c JOIN fields f USING (field_id)\n\
             WHERE c.data_page_plain_ratio >= {t} AND NOT f.is_tombstoned\n  \
             AND c.field_id IN (SELECT field_id FROM chunks WHERE dict_present AND data_page_plain_ratio < {t})\n\
             ORDER BY c.compressed_bytes DESC"
        ),
    };
    if hits.is_empty() {
        return (None, ev);
    }
    let measured: u64 = hits.iter().map(|x| x.compressed_bytes).sum();
    // Measured on the files with footers, scaled to the table.
    let scale = c.detail_scale();
    let base = c.all_column_bytes();
    let bytes = ((measured as f64 * scale).round() as u64).min(base);
    let mut f = finding(RuleId::R1, bytes, base, ratio(bytes, base));
    f.field_ids = hits
        .iter()
        .map(|x| x.field_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    f.detail = serde_json::json!({ "chunks": hits.len(), "threshold": t });
    (Some(with_files(f, hits.iter().map(|x| x.file_id))), ev)
}

/// Codecs ZSTD usually beats: a column they barely shrink may still
/// compress. Under a strong codec (ZSTD, GZIP, BROTLI) a column that does
/// not shrink is incompressible, and rewriting it gains nothing.
const WEAK_CODECS: [&str; 5] = ["UNCOMPRESSED", "SNAPPY", "LZ4", "LZ4_RAW", "LZO"];

/// Stored bytes over the values' own, above which an encoding costs space
/// (page headers alone stay far below).
const R2_INFLATED: f64 = 1.02;

fn r2(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let cfg = c.cfg;
    let mut by_field: BTreeMap<i32, Vec<&ChunkRow>> = BTreeMap::new();
    for x in c.ds.chunks.iter().filter(|x| c.detailed(x)) {
        by_field.entry(x.field_id).or_default().push(x);
    }
    let scale = c.detail_scale();
    let kinds: BTreeMap<i32, KeyKind> =
        c.ds.fields
            .iter()
            .map(|f| (f.field_id, f.key_kind))
            .collect();
    let mut hit_fields = Vec::new();
    let mut bytes = 0u64;
    let mut files = BTreeSet::new();
    for (fid, cs) in &by_field {
        if kinds.get(fid) == Some(&KeyKind::Bool) || c.dead.contains(fid) {
            continue;
        }
        let comp: u64 = cs.iter().map(|x| x.compressed_bytes).sum();
        let Some(unc) = cs
            .iter()
            .map(|x| x.uncompressed_bytes.get())
            .sum::<Option<u64>>()
        else {
            continue;
        };
        // The column's size in the whole table (measured on the files
        // with footers when the rest are modelled from manifests).
        let col_bytes = (comp as f64 * scale).round() as u64;
        if cs.iter().any(|x| x.codec.is_none()) || col_bytes < cfg.r2_min_column_bytes {
            continue;
        }
        let all_unc = cs
            .iter()
            .all(|x| x.codec.as_deref() == Some("UNCOMPRESSED"));
        let dict_only = cs.iter().all(|x| x.data_page_plain_ratio == Some(0.0));
        let can_gain = cs
            .iter()
            .all(|x| x.codec.as_deref().is_some_and(|k| WEAK_CODECS.contains(&k)));
        // Size statistics give the values' real PLAIN size: compression
        // and encoding (a dictionary) are judged together on it. Without
        // them the encoded size is all there is, and a dictionary-only
        // column is given the benefit of the doubt.
        let real: Option<u64> = cs.iter().map(|x| x.unencoded_bytes.get()).sum();
        let weak = match real {
            Some(r) => (r as f64) < cfg.r2_min_compression_ratio * comp as f64,
            None => (unc as f64) < cfg.r2_min_compression_ratio * comp as f64 && !dict_only,
        };
        // More bytes than the bare values: whatever the codec, the encoding
        // (a dictionary of values that never repeat) costs instead of saves.
        let inflated = real.is_some_and(|r| comp as f64 > R2_INFLATED * r as f64);
        if (all_unc && !dict_only) || (weak && (can_gain || inflated)) {
            hit_fields.push(*fid);
            bytes += col_bytes;
            files.extend(cs.iter().map(|x| x.file_id));
        }
    }
    let min_measured = ((cfg.r2_min_column_bytes as f64) / scale.max(1.0)).floor() as u64;
    let ev = EvidenceQuery {
        id: RuleId::R2.evidence_id(),
        title: "Large columns stored uncompressed, or barely smaller under a weak codec".into(),
        sql: format!(
            "SELECT f.path AS column_path, sum(c.compressed_bytes) AS compressed_bytes,\n       \
             sum(c.uncompressed_bytes) AS uncompressed_bytes, bool_and(c.codec = 'UNCOMPRESSED') AS all_uncompressed\n\
             FROM chunks c JOIN fields f USING (field_id)\n\
             WHERE f.key_kind <> 'bool' AND NOT f.is_tombstoned\n  \
             AND c.codec IS NOT NULL AND c.uncompressed_bytes IS NOT NULL\n\
             GROUP BY f.path, c.field_id\n\
             HAVING sum(c.compressed_bytes) >= {min_measured}\n   \
             AND ((bool_and(c.codec = 'UNCOMPRESSED') AND NOT bool_and(coalesce(c.data_page_plain_ratio = 0, false)))\n     \
             OR (bool_and(c.codec IN ('{weak}'))\n         \
             OR CASE WHEN count(c.unencoded_bytes) = count(*) THEN sum(c.compressed_bytes)::DOUBLE > {inflated} * sum(c.unencoded_bytes) ELSE false END)\n       \
             AND CASE WHEN count(c.unencoded_bytes) = count(*) THEN sum(c.unencoded_bytes)::DOUBLE < {r} * sum(c.compressed_bytes)\n        \
             ELSE sum(c.uncompressed_bytes)::DOUBLE < {r} * sum(c.compressed_bytes) AND NOT bool_and(coalesce(c.data_page_plain_ratio = 0, false)) END)\n\
             ORDER BY compressed_bytes DESC",
            r = cfg.r2_min_compression_ratio,
            weak = WEAK_CODECS.join("', '"),
            inflated = R2_INFLATED,
        ),
    };
    if hit_fields.is_empty() {
        return (None, ev);
    }
    let base = c.all_column_bytes();
    let bytes = bytes.min(base);
    let mut f = finding(RuleId::R2, bytes, base, ratio(bytes, base));
    f.field_ids = hit_fields;
    (Some(with_files(f, files)), ev)
}

/// A column R3 can judge: sortable, live, not a lineage column.
pub fn r3_eligible(col: &ColumnStats) -> bool {
    !(matches!(col.key_kind, KeyKind::Bool | KeyKind::Unsupported)
        || col.is_dead
        || col.is_system_lineage)
}

/// R3's thresholds on one group of a column's chunks taken alone (one
/// partition): the group's EBSF when they hold. A partition's disorder
/// counts even when clean partitions dilute the table-wide mean below the
/// floor.
pub fn r3_local(cfg: &RuleConfig, chunks: &[&ChunkRow]) -> Option<f64> {
    let o = metrics::column_overlap(chunks);
    let n = o.intervals;
    if n < cfg.r3_min_chunks
        || (o.distinct_endpoints as u64 <= cfg.r3_low_cardinality && o.distinct_endpoints < n)
    {
        return None;
    }
    let max_distinct = chunks
        .iter()
        .map(|x| x.distinct_count.get())
        .collect::<Option<Vec<u64>>>()
        .and_then(|v| v.into_iter().max());
    if max_distinct.is_some_and(|d| d <= cfg.r3_low_cardinality) {
        return None;
    }
    let (e, d) = (o.ebsf?, o.mean_overlap_depth?);
    let threshold = cfg.r3_ebsf_floor.max(cfg.r3_ebsf_chunk_factor / n as f64);
    (e > threshold && d >= cfg.r3_min_depth).then_some(e)
}

fn r3(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let cfg = c.cfg;
    let mut hits = Vec::new();
    let mut detail = Vec::new();
    // The share of data a query on the worst key reads beyond the ideal.
    let mut excess = 0f64;
    for col in c.cols {
        // Order only matters for the columns queries filter on: a table is
        // sorted by one key, and every other high-cardinality column looks
        // out of order.
        if !c.keys.contains(col.field_id) || !r3_eligible(col) {
            continue;
        }
        let o = &col.overlap;
        let n = o.intervals;
        // Low-cardinality guard: few endpoints only mean few values when
        // they repeat across chunks (an enum column), not when a handful of
        // chunks each have distinct bounds.
        let repeated_few = match &col.intra {
            Some(p) => {
                p.max_distinct_endpoints as u64 <= cfg.r3_low_cardinality && p.endpoints_repeat
            }
            None => {
                o.distinct_endpoints as u64 <= cfg.r3_low_cardinality && o.distinct_endpoints < n
            }
        };
        let max_distinct =
            c.ds.chunks
                .iter()
                .filter(|x| x.field_id == col.field_id)
                .map(|x| x.distinct_count.get())
                .collect::<Option<Vec<u64>>>()
                .and_then(|v| v.into_iter().max());
        if repeated_few || max_distinct.is_some_and(|d| d <= cfg.r3_low_cardinality) {
            continue;
        }
        let threshold = |ideal: f64| cfg.r3_ebsf_floor.max(cfg.r3_ebsf_chunk_factor * ideal);
        // Row groups (zone maps). On a partitioned table, order is judged
        // inside partitions: ranges that overlap only across partitions are
        // pruned by the partition filter, not by zone maps.
        let (e, d, ideal) = match &col.intra {
            Some(p) => (p.ebsf, p.mean_overlap_depth, p.ideal_ebsf),
            None => (o.ebsf, o.mean_overlap_depth, Some(1.0 / n.max(1) as f64)),
        };
        let units = match (e, d, ideal) {
            (Some(e), Some(d), Some(i)) if n >= cfg.r3_min_chunks => {
                (e > threshold(i) && d >= cfg.r3_min_depth).then_some((e, i))
            }
            _ => None,
        };
        // Whole files: what file pruning (manifest bounds) opens. Files
        // sorted inside but spanning the whole range keep row groups apart
        // and still open every file.
        let files = col.files.as_ref().and_then(|f| {
            let (fe, fi) = (f.ebsf?, f.ideal?);
            let depth_ok = f.mean_overlap_depth.is_none_or(|fd| fd >= cfg.r3_min_depth);
            (f.files >= cfg.r3_min_chunks && fe > threshold(fi) && depth_ok).then_some((fe, fi))
        });
        if units.is_none() && files.is_none() {
            continue;
        }
        // What a query reads beyond the ideal. Row groups say how much data
        // is read; files that merely overlap are opened (footer and
        // indexes read) but their data is skipped by row group, so they
        // cost their metadata, not their bytes.
        let read_excess = match (e, ideal) {
            (Some(e), Some(i)) => (e - i).max(0.0),
            _ => files.map_or(0.0, |(fe, fi)| (fe - fi).max(0.0)),
        };
        let open_excess = files.map_or(0.0, |(fe, fi)| (fe - fi).max(0.0) * c.meta_share());
        let col_excess = read_excess.max(open_excess);
        excess = excess.max(col_excess);
        hits.push(col);
        let mut item = serde_json::json!({
            "field_id": col.field_id,
            "intervals": n,
            "excess": metrics::ratio_str(col_excess),
            "read_excess": metrics::ratio_str(read_excess),
        });
        if let (Some(e), Some(i)) = (e, ideal) {
            item["ebsf"] = metrics::ratio_str(e).into();
            item["threshold"] = metrics::ratio_str(threshold(i)).into();
        }
        if let Some(d) = d {
            item["mean_overlap_depth"] = metrics::ratio_str(d).into();
        }
        if let Some(f) = &col.files {
            item["files"] = f.files.into();
            if let Some(fe) = f.ebsf {
                item["file_ebsf"] = metrics::ratio_str(fe).into();
            }
        }
        if let Some(k) = c.keys.keys.iter().find(|k| k.field_id == col.field_id) {
            item["key_source"] = serde_json::to_value(k.source).unwrap_or_default();
        }
        if let Some(p) = &col.intra {
            item["scope"] = "partition".into();
            item["partitions"] = p.partitions.into();
            if let Some(g) = o.ebsf {
                item["global_ebsf"] = metrics::ratio_str(g).into();
            }
        }
        detail.push(item);
    }
    let ids: Vec<i32> = hits.iter().map(|h| h.field_id).collect();
    let id_list = if ids.is_empty() {
        "NULL".to_string()
    } else {
        ids.iter()
            .map(i32::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ev = EvidenceQuery {
        id: RuleId::R3.evidence_id(),
        title: "Zone-map intervals of the query keys out of order, by rank".into(),
        sql: format!(
            "SELECT f.path AS column_path, c.file_id, c.unit_ordinal, c.min_rank, c.max_rank, c.compressed_bytes\n\
             FROM chunks c JOIN fields f USING (field_id)\n\
             WHERE c.field_id IN ({id_list})\n\
             ORDER BY f.path, c.min_rank, c.max_rank"
        ),
    };
    if hits.is_empty() {
        return (None, ev);
    }
    let base = c.t.active_data_bytes;
    let x = excess.clamp(0.0, 1.0);
    let mut f = finding(RuleId::R3, (x * base as f64) as u64, base, x);
    f.field_ids = ids.clone();
    f.detail = serde_json::Value::Array(detail);
    let files =
        c.ds.chunks
            .iter()
            .filter(|x| ids.contains(&x.field_id))
            .map(|x| x.file_id);
    (Some(with_files(f, files)), ev)
}

fn r4(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let cfg = c.cfg;
    let target = cfg.r4_target_file_bytes;
    let small_limit = target / 4;
    let data: Vec<&crate::model::FileRow> =
        c.ds.files.iter().filter(|f| f.is_live_data()).collect();
    let total: u64 = data.iter().map(|f| f.size_bytes).sum();
    let med = median(data.iter().map(|f| f.size_bytes).collect());
    // Files compaction would leave (it never merges across partitions):
    // worth it when it merges at least 4:1.
    let ideal_files = ideal_file_count(c.ds, target);
    let files_hit = data.len() >= cfg.r4_min_files
        && med.is_some_and(|m| m < small_limit as f64)
        && data.len() as u64 >= 4 * ideal_files
        && total / target.max(1) >= cfg.r4_min_total_targets;
    // Small files where compaction can merge them (4:1 inside their
    // partition): a partition of one small file has nothing to merge.
    let mergeable: BTreeSet<u64> = compactable_groups(c.ds, target)
        .values()
        .filter(|g| g.worth_it(2))
        .flat_map(|g| g.files.iter().copied())
        .collect();
    let small: Vec<&&crate::model::FileRow> = data
        .iter()
        .filter(|f| f.size_bytes < small_limit && mergeable.contains(&f.file_id))
        .collect();
    let x_files = if files_hit {
        ratio(
            small.iter().map(|f| f.size_bytes).sum(),
            c.t.active_data_bytes,
        )
    } else {
        0.0
    };

    let mut units: BTreeMap<(u64, u32), u64> = BTreeMap::new();
    // Row groups are known where footers were read.
    if matches!(
        c.ds.meta.format,
        Format::Parquet | Format::Iceberg | Format::Delta
    ) {
        for x in c.ds.chunks.iter().filter(|x| c.detailed(x)) {
            *units.entry((x.file_id, x.unit_ordinal)).or_default() += x.compressed_bytes;
        }
    }
    let rg_med = median(units.values().copied().collect());
    // Row groups are merged inside their file: one per started 4 × the
    // small-row-group size in each file (a file of one row group is a
    // small-file matter, not a row-group one).
    let mut file_unit_bytes: BTreeMap<u64, u64> = BTreeMap::new();
    for ((fid, _), b) in &units {
        *file_unit_bytes.entry(*fid).or_default() += b;
    }
    let ideal_units: u64 = file_unit_bytes
        .values()
        .map(|b| b.div_ceil((4 * cfg.r4_small_row_group_bytes).max(1)).max(1))
        .sum::<u64>()
        .max(1);
    let rg_hit = units.len() >= cfg.r4_min_row_groups
        && units.len() as u64 >= 4 * ideal_units
        && rg_med.is_some_and(|m| m < cfg.r4_small_row_group_bytes as f64)
        && c.all_column_bytes() / target.max(1) >= cfg.r4_min_total_targets;
    let small_rg: u64 = units
        .values()
        .filter(|b| **b < cfg.r4_small_row_group_bytes)
        .sum();
    let unit_bytes: u64 = units.values().sum();
    let x_rg = if rg_hit {
        ratio(small_rg, unit_bytes)
    } else {
        0.0
    };

    let ev = EvidenceQuery {
        id: RuleId::R4.evidence_id(),
        title: "Active data file sizes and row group sizes".into(),
        sql: format!(
            "SELECT 'files' AS unit, count(*) AS n, median(size_bytes) AS median_bytes, sum(size_bytes) AS total_bytes,\n       \
             coalesce(sum(size_bytes) FILTER (WHERE size_bytes < {small_limit}), 0) AS small_bytes\n\
             FROM files WHERE kind = 'data' AND reachability = 'active' AND probe <> 'skipped:pinned by ref'\n\
             UNION ALL\n\
             SELECT 'row_groups', count(*), median(b), sum(b), coalesce(sum(b) FILTER (WHERE b < {rg}), 0)\n\
             FROM (SELECT sum(c.compressed_bytes) AS b FROM chunks c JOIN files fi USING (file_id)\n      \
             WHERE (SELECT format FROM dataset_meta) IN ('parquet', 'iceberg', 'delta') AND fi.probe = 'ok'\n      \
             GROUP BY c.file_id, c.unit_ordinal)",
            rg = cfg.r4_small_row_group_bytes
        ),
    };
    if !files_hit && !rg_hit {
        return (None, ev);
    }
    let (affected, base, x) = if x_files >= x_rg {
        (
            small.iter().map(|f| f.size_bytes).sum(),
            c.t.active_data_bytes,
            x_files,
        )
    } else {
        let all = c.all_column_bytes();
        ((x_rg * all as f64).round() as u64, all, x_rg)
    };
    let mut f = finding(RuleId::R4, affected, base, x);
    // Small files cost requests and planning, not bytes: rank by how many
    // files (or row groups) compaction would remove.
    let surplus = if x_files >= x_rg {
        (data.len() as u64).saturating_sub(ideal_files)
    } else {
        // Measured on the files with footers, scaled to every data file.
        let detailed_files = file_unit_bytes.len().max(1) as f64;
        (((units.len() as u64).saturating_sub(ideal_units)) as f64 * data.len() as f64
            / detailed_files)
            .round() as u64
    };
    f.severity =
        Severity::from_impact(RuleId::R4.weight() * x).min(Severity::cap_for_files(surplus));
    f.detail = serde_json::json!({
        "surplus": surplus,
        "active_files": data.len(),
        "median_file_bytes": med,
        "small_files": small.len(),
        "row_groups": units.len(),
        "median_row_group_bytes": rg_med,
        "target_file_bytes": target,
        "files_triggered": files_hit,
        "row_groups_triggered": rg_hit,
    });
    let ids: Vec<u64> = if x_files >= x_rg {
        small.iter().map(|f| f.file_id).collect()
    } else {
        units
            .iter()
            .filter(|(_, b)| **b < cfg.r4_small_row_group_bytes)
            .map(|((fid, _), _)| *fid)
            .collect()
    };
    (Some(with_files(f, ids)), ev)
}

/// Files a compaction to `target` would leave: one per started target in
/// each partition.
pub fn ideal_file_count(ds: &Dataset, target: u64) -> u64 {
    compactable_groups(ds, target)
        .values()
        .map(|g| g.ideal)
        .sum::<u64>()
        .max(1)
}

/// The active data files of one partition, and how many a compaction would
/// leave.
#[derive(Debug, Default)]
pub struct CompactionGroup {
    pub files: Vec<u64>,
    pub bytes: u64,
    pub ideal: u64,
}

impl CompactionGroup {
    /// Compaction merges at least 4:1 (and touches several files).
    pub fn worth_it(&self, min_files: usize) -> bool {
        self.files.len() >= min_files.max(2) && self.files.len() as u64 >= 4 * self.ideal
    }
}

/// Active data files grouped by partition (`""` when unpartitioned).
pub fn compactable_groups(ds: &Dataset, target: u64) -> BTreeMap<String, CompactionGroup> {
    let parts = file_partitions(ds);
    let mut out: BTreeMap<String, CompactionGroup> = BTreeMap::new();
    for f in &ds.files {
        if !f.is_live_data() {
            continue;
        }
        let g = out
            .entry(parts.get(&f.file_id).cloned().unwrap_or_default())
            .or_default();
        g.files.push(f.file_id);
        g.bytes += f.size_bytes;
    }
    for g in out.values_mut() {
        g.ideal = g.bytes.div_ceil(target.max(1)).max(1);
    }
    out
}

fn data_bytes_of_fragments(ds: &Dataset, frags: &BTreeSet<u64>) -> (u64, Vec<u64>) {
    let mut bytes = 0;
    let mut ids = Vec::new();
    for f in &ds.files {
        if f.fragment_id.is_none_or(|x| !frags.contains(&x)) {
            continue;
        }
        if f.is_blob_sidecar() {
            bytes += f.size_bytes;
        } else if f.kind == FileKind::Data && f.reachability == Reachability::Active {
            bytes += f.size_bytes;
            ids.push(f.file_id);
        }
    }
    (bytes, ids)
}

/// Bytes a query scans beside its index before the gap is reported however
/// few its rows are.
const R5_MIN_SCAN: u64 = 16 * MIB;

/// R5 where the scan counted each index's rows (7.0+): what a query through
/// the worst index scans beside it, every time.
fn r5_by_rows(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let ev = EvidenceQuery {
        id: RuleId::R5.evidence_id(),
        title: "Rows each index misses, and the bytes a query through it scans for them".into(),
        sql: "SELECT name AS index_name, kind, covered_rows, uncovered_rows, uncovered_bytes AS data_bytes\n\
              FROM table_indices\n\
              WHERE uncovered_rows > 0\n\
              ORDER BY data_bytes DESC, index_name"
            .into(),
    };
    let share = |i: &crate::model::TableIndexRow| {
        let u = i.uncovered_rows.unwrap_or(0);
        ratio(u, u + i.covered_rows.unwrap_or(0))
    };
    let mut gaps: Vec<&crate::model::TableIndexRow> =
        c.ds.indices
            .iter()
            .filter(|i| i.uncovered_rows.is_some_and(|r| r > 0))
            .collect();
    gaps.sort_by(|a, b| {
        b.uncovered_bytes
            .cmp(&a.uncovered_bytes)
            .then_with(|| a.name.cmp(&b.name))
    });
    let fires = |i: &&crate::model::TableIndexRow| {
        share(i) >= c.cfg.r5_uncovered_row_ratio || i.uncovered_bytes.unwrap_or(0) >= R5_MIN_SCAN
    };
    let Some(worst) = gaps.first().filter(|_| gaps.iter().any(fires)) else {
        return (None, ev);
    };
    let missed: BTreeSet<u64> =
        c.ds.fragments
            .iter()
            .filter(|f| f.has_index_coverage == Some(false))
            .map(|f| f.fragment_id)
            .collect();
    let (_, ids) = data_bytes_of_fragments(c.ds, &missed);
    let scan = worst.uncovered_bytes.unwrap_or(0);
    let mut f = finding(
        RuleId::R5,
        scan,
        c.t.active_data_bytes,
        ratio(scan, c.t.active_data_bytes),
    );
    f.severity = scan_severity(scan);
    let mut fields: Vec<i32> = gaps.iter().flat_map(|i| i.fields.iter().copied()).collect();
    fields.sort_unstable();
    fields.dedup();
    f.field_ids = fields;
    f.detail = serde_json::json!({
        "uncovered_fragments": missed.len(),
        "uncovered_rows": gaps.iter().filter_map(|i| i.uncovered_rows).max(),
        "rows": c.t.rows,
        "scan_bytes_per_query": scan,
        "indexes": gaps.iter().map(|i| serde_json::json!({
            "name": i.name,
            "kind": i.kind,
            "vector": crate::sim::funnel::is_vector_index(&i.kind),
            "covered_rows": i.covered_rows,
            "uncovered_rows": i.uncovered_rows,
            "scan_bytes_per_query": i.uncovered_bytes,
        })).collect::<Vec<_>>(),
    });
    (Some(with_files(f, ids)), ev)
}

/// A Lance table is read through its indexes, so a gap in one leads, unless
/// something is more severe.
fn lead_with_index_gap(findings: &mut Vec<Finding>) {
    let Some(gap) = findings.iter().position(|f| f.rule == RuleId::R5) else {
        return;
    };
    let f = findings.remove(gap);
    let first = findings
        .iter()
        .position(|o| o.severity <= f.severity)
        .unwrap_or(findings.len());
    findings.insert(first, f);
}

/// Vector columns of a Lance table no index holds, largest first: a search
/// reads every one of their bytes.
pub fn unindexed_vectors(ds: &Dataset) -> Vec<(i32, u64)> {
    if ds.meta.format != Format::Lance {
        return Vec::new();
    }
    let live: BTreeSet<u64> = ds
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.file_id)
        .collect();
    let mut bytes: BTreeMap<i32, u64> = ds
        .fields
        .iter()
        .filter(|f| {
            !f.is_tombstoned
                && crate::workload::is_vector_type(f.logical_type.as_deref().unwrap_or(""))
                && !ds.indices.iter().any(|i| i.fields.contains(&f.field_id))
        })
        .map(|f| (f.field_id, 0))
        .collect();
    if bytes.is_empty() {
        return Vec::new();
    }
    for c in &ds.chunks {
        if let Some(b) = bytes.get_mut(&c.field_id)
            && live.contains(&c.file_id)
        {
            *b += c.compressed_bytes;
        }
    }
    let mut out: Vec<(i32, u64)> = bytes
        .into_iter()
        .filter(|(_, b)| *b >= R5_MIN_SCAN)
        .collect();
    out.sort_by_key(|(id, b)| (std::cmp::Reverse(*b), *id));
    out
}

/// R5 on a vector column with no index at all. Whether anyone searches it is
/// not known: never more than medium unless it was named as a query key.
fn r5_no_index(c: &Ctx<'_>) -> Option<(Finding, EvidenceQuery)> {
    let columns = unindexed_vectors(c.ds);
    let (first, scan) = *columns.first()?;
    let ids: Vec<String> = columns.iter().map(|(id, _)| id.to_string()).collect();
    let ev = EvidenceQuery {
        id: RuleId::R5.evidence_id(),
        title: "Vector columns without an index, and the bytes every search of them reads".into(),
        sql: format!(
            "SELECT f.path AS column_name, f.logical_type, sum(c.compressed_bytes) AS data_bytes\n\
             FROM chunks c JOIN fields f USING (field_id) JOIN files fi USING (file_id)\n\
             WHERE f.field_id IN ({}) AND fi.kind = 'data' AND fi.reachability = 'active' AND fi.probe <> 'skipped:pinned by ref'\n\
             GROUP BY f.path, f.logical_type\n\
             ORDER BY data_bytes DESC, column_name",
            ids.join(", ")
        ),
    };
    let holds: BTreeSet<u64> =
        c.ds.chunks
            .iter()
            .filter(|x| x.field_id == first)
            .map(|x| x.file_id)
            .collect();
    let files: Vec<u64> =
        c.ds.files
            .iter()
            .filter(|f| f.is_live_data() && holds.contains(&f.file_id))
            .map(|f| f.file_id)
            .collect();
    let mut f = finding(
        RuleId::R5,
        scan,
        c.t.active_data_bytes,
        ratio(scan, c.t.active_data_bytes),
    );
    f.title = "Vector column without an index".into();
    let named = columns.iter().any(|(id, _)| c.keys.contains(*id));
    f.severity = scan_severity(scan);
    if !named {
        f.severity = f.severity.min(Severity::Medium);
    }
    f.field_ids = columns.iter().map(|(id, _)| *id).collect();
    f.detail = serde_json::json!({
        "rows": c.t.rows,
        "scan_bytes_per_query": scan,
        "without_index": columns.iter().map(|(id, b)| serde_json::json!({
            "field_id": id,
            "scan_bytes_per_query": b,
        })).collect::<Vec<_>>(),
    });
    Some((with_files(f, files), ev))
}

/// Not a one-time cost: every query pays it.
fn scan_severity(scan: u64) -> Severity {
    if scan < 16 * MIB {
        Severity::Low
    } else if scan < 256 * MIB {
        Severity::Medium
    } else if scan < 4 * GIB {
        Severity::High
    } else {
        Severity::Critical
    }
}

/// The gap of an index that exists, else the vectors that have none.
fn r5(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let (gap, gap_ev) = r5_gap(c);
    let Some((mut none, none_ev)) = r5_no_index(c) else {
        return (gap, gap_ev);
    };
    let Some(mut gap) = gap else {
        return (Some(none), none_ev);
    };
    // Both: the one that costs a query more leads, and its detail names both.
    let scan = |f: &Finding| f.detail["scan_bytes_per_query"].as_u64();
    if (gap.severity, scan(&gap)) >= (none.severity, scan(&none)) {
        gap.detail["without_index"] = none.detail["without_index"].take();
        (Some(gap), gap_ev)
    } else {
        none.detail["indexes"] = gap.detail["indexes"].take();
        (Some(none), none_ev)
    }
}

fn r5_gap(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    if !c.ds.indices.is_empty() && c.ds.indices.iter().all(|i| i.uncovered_rows.is_some()) {
        return r5_by_rows(c);
    }
    let ev = EvidenceQuery {
        id: RuleId::R5.evidence_id(),
        title: "Fragments not covered by any index".into(),
        sql: "SELECT fr.fragment_id, fr.row_count, sum(fi.size_bytes) AS data_bytes\n\
              FROM fragments fr JOIN files fi ON fi.fragment_id = fr.fragment_id\n  \
              AND fi.kind = 'data' AND fi.reachability = 'active' AND fi.probe <> 'skipped:pinned by ref'\n\
              WHERE fr.has_index_coverage = false\n\
              GROUP BY fr.fragment_id, fr.row_count\n\
              ORDER BY fr.fragment_id"
            .into(),
    };
    if c.ds.indices.is_empty() {
        return (None, ev);
    }
    let uncovered: BTreeSet<u64> =
        c.ds.fragments
            .iter()
            .filter(|f| f.has_index_coverage == Some(false))
            .map(|f| f.fragment_id)
            .collect();
    let rows_unc: u64 =
        c.ds.fragments
            .iter()
            .filter(|f| uncovered.contains(&f.fragment_id))
            .map(|f| f.row_count)
            .sum();
    let stored = stored_rows(c.ds);
    if stored == 0
        || uncovered.is_empty()
        || (rows_unc as f64) < c.cfg.r5_uncovered_row_ratio * stored as f64
    {
        return (None, ev);
    }
    let (bytes, ids) = data_bytes_of_fragments(c.ds, &uncovered);
    let mut f = finding(
        RuleId::R5,
        bytes,
        c.t.active_data_bytes,
        ratio(bytes, c.t.active_data_bytes),
    );
    f.detail = serde_json::json!({ "uncovered_fragments": uncovered.len(), "uncovered_rows": rows_unc, "rows": stored });
    (Some(with_files(f, ids)), ev)
}

fn r6(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let attributed: u64 = c.ds.fragments.iter().map(|f| f.deleted_rows).sum();
    let unattributed = unattributed_deletes(c.ds);
    let stored = stored_rows(c.ds);
    // Equality deletes count delete keys, not rows: reported, not charged.
    let equality: u64 = c
        .ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::EqualityDelete && f.reachability == Reachability::Active)
        .filter_map(|f| f.row_count)
        .sum();
    let dangling = c
        .ds
        .files
        .iter()
        .filter(|f| {
            f.reachability == Reachability::Active
                && matches!(&f.probe, ProbeStatus::Skipped(r) if r == crate::formats::iceberg::DANGLING)
        })
        .count();
    let deleted = attributed + unattributed;
    let ev = EvidenceQuery {
        id: RuleId::R6.evidence_id(),
        title: "Deleted rows relative to live rows".into(),
        sql: format!(
            "SELECT coalesce((SELECT sum(deleted_rows) FROM fragments), 0) AS attributed_deleted_rows,\n       \
             coalesce((SELECT sum(row_count) FROM files WHERE reachability = 'active'\n                 \
             AND kind IN {DELETE_KINDS_SQL} AND kind <> 'equality_delete' AND fragment_id IS NULL\n                 \
             AND probe NOT IN ('skipped:dangling', 'skipped:spread', 'skipped:pinned by ref')), 0) AS unattributed_delete_rows,\n       \
             (SELECT sum(row_count) FROM fragments) AS rows,\n       \
             (SELECT count(*) FROM files WHERE reachability = 'active' AND kind IN {DELETE_KINDS_SQL}\n                 AND probe <> 'skipped:pinned by ref') AS delete_files"
        ),
    };
    if stored == 0 || (deleted as f64) < c.cfg.r6_delete_ratio * stored as f64 {
        return (None, ev);
    }
    let frags: BTreeSet<u64> =
        c.ds.fragments
            .iter()
            .filter(|f| f.deleted_rows > 0)
            .map(|f| f.fragment_id)
            .collect();
    let (bytes, ids) = data_bytes_of_fragments(c.ds, &frags);
    let share = unattributed as f64 / stored as f64 * c.t.active_data_bytes as f64;
    let affected = (bytes as f64 + share).min(c.t.active_data_bytes as f64) as u64;
    let mut f = finding(
        RuleId::R6,
        affected,
        c.t.active_data_bytes,
        ratio(affected, c.t.active_data_bytes),
    );
    f.reclaimable_bytes = Some(c.t.delete_bytes);
    f.detail = serde_json::json!({
        "deleted_rows": deleted,
        "attributed_deleted_rows": attributed,
        "unattributed_delete_rows": unattributed,
        "equality_delete_keys": equality,
        "dangling_delete_files": dangling,
        "rows": stored,
        "delete_ratio": metrics::ratio_str(deleted as f64 / stored as f64),
    });
    (Some(with_files(f, ids)), ev)
}

fn r7(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let dead = c.t.dead_column_bytes;
    let ev = EvidenceQuery {
        id: RuleId::R7.evidence_id(),
        title: "Bytes of tombstoned or dropped columns still stored in data files".into(),
        sql: "SELECT file_id, path, tombstoned_bytes, size_bytes\n\
              FROM files WHERE kind = 'data' AND reachability = 'active' AND probe <> 'skipped:pinned by ref' AND tombstoned_bytes > 0\n\
              ORDER BY tombstoned_bytes DESC"
            .into(),
    };
    let base = c.t.active_data_bytes;
    if dead == 0 || ((dead as f64) < c.cfg.r7_min_ratio * base as f64 && dead < c.cfg.r7_min_bytes)
    {
        return (None, ev);
    }
    let mut f = finding(RuleId::R7, dead, base, ratio(dead, base));
    f.reclaimable_bytes = Some(dead);
    let ids =
        c.ds.files
            .iter()
            .filter(|x| x.is_live_data() && x.tombstoned_bytes > 0)
            .map(|x| x.file_id);
    f.field_ids =
        c.ds.fields
            .iter()
            .filter(|x| x.is_tombstoned)
            .map(|x| x.field_id)
            .collect();
    (Some(with_files(f, ids)), ev)
}

fn r8(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let hist = c.t.historical_bytes;
    let ev = EvidenceQuery {
        id: RuleId::R8.evidence_id(),
        title: "Files held only by retained historical snapshots".into(),
        sql: "SELECT kind, count(*) AS files, sum(size_bytes) AS bytes\n\
              FROM files WHERE reachability = 'historical_only'\n\
              GROUP BY kind ORDER BY bytes DESC"
            .into(),
    };
    if hist == 0 || (hist as f64) < c.cfg.r8_min_ratio * c.t.active_data_bytes as f64 {
        return (None, ev);
    }
    let base = c.t.active_data_bytes + hist;
    let mut f = finding(RuleId::R8, hist, base, ratio(hist, base));
    f.reclaimable_bytes = Some(hist);
    f.detail = serde_json::json!({ "snapshots": c.ds.snapshots.len() });
    let ids =
        c.ds.files
            .iter()
            .filter(|x| x.reachability == Reachability::HistoricalOnly)
            .map(|x| x.file_id);
    (Some(with_files(f, ids)), ev)
}

fn r9(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let orphan = c.t.orphan_bytes;
    let ev = EvidenceQuery {
        id: RuleId::R9.evidence_id(),
        title: "Unreferenced files past the grace period (and recent ones, protected)".into(),
        sql: "SELECT reachability, kind, count(*) AS files, sum(size_bytes) AS bytes\n\
              FROM files WHERE reachability IN ('unreferenced_orphan', 'unreferenced_recent')\n\
              GROUP BY reachability, kind ORDER BY reachability, bytes DESC"
            .into(),
    };
    if c.ds.meta.orphan_analysis != OrphanAnalysis::Enabled || orphan == 0 {
        return (None, ev);
    }
    let base = c.t.active_data_bytes + orphan;
    let mut f = finding(RuleId::R9, orphan, base, ratio(orphan, base));
    f.reclaimable_bytes = Some(orphan);
    f.detail = serde_json::json!({
        "grace_hours": c.ds.meta.orphan_grace_hours,
        "recent_unreferenced_bytes": c.t.recent_unreferenced_bytes,
    });
    let ids =
        c.ds.files
            .iter()
            .filter(|x| x.reachability == Reachability::UnreferencedOrphan)
            .map(|x| x.file_id);
    (Some(with_files(f, ids)), ev)
}

/// Whether a field is a variant column (a Parquet group annotated
/// `VARIANT`, an Iceberg `variant`).
pub fn is_variant(f: &crate::model::FieldRow) -> bool {
    f.logical_type
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("variant"))
}

/// What one sub-column of a shredded variant holds: its last path segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VariantPart {
    /// `metadata`: the dictionary of field names.
    Metadata,
    /// `value`: values left unshredded (binary variant encoding).
    Residual,
    /// `typed_value`: values shredded into a typed column.
    Typed,
}

fn variant_part(group: &str, path: &str) -> Option<VariantPart> {
    let rest = path.strip_prefix(group)?.strip_prefix('.')?;
    match rest.rsplit('.').next()? {
        "typed_value" => Some(VariantPart::Typed),
        "value" => Some(VariantPart::Residual),
        "metadata" if rest == "metadata" => Some(VariantPart::Metadata),
        _ => None,
    }
}

/// R10: a variant column shredded into typed sub-columns pays for them only
/// when values land there. Bytes left in the residual `value` are parsed
/// by every query; `typed_value` columns that are almost all null were
/// shredded to a type the data does not have.
fn r10(c: &Ctx<'_>) -> (Option<Finding>, EvidenceQuery) {
    let cfg = c.cfg;
    let ev = EvidenceQuery {
        id: RuleId::R10.evidence_id(),
        title: "Bytes of shredded variant columns left in the residual value, and typed sub-columns that are mostly null".into(),
        sql: "SELECT g.path AS variant_column,\n       \
              sum(CASE WHEN f.path LIKE '%.value' THEN c.compressed_bytes ELSE 0 END) AS residual_bytes,\n       \
              sum(CASE WHEN f.path LIKE '%.typed_value' THEN c.compressed_bytes ELSE 0 END) AS typed_bytes,\n       \
              sum(CASE WHEN f.path LIKE '%.typed_value' THEN c.null_count ELSE 0 END) AS typed_nulls,\n       \
              sum(CASE WHEN f.path LIKE '%.typed_value' THEN c.row_count ELSE 0 END) AS typed_rows\n\
              FROM fields g JOIN fields f ON left(f.path, length(g.path) + 1) = g.path || '.'\n\
              JOIN chunks c ON c.field_id = f.field_id\n\
              WHERE lower(g.logical_type) = 'variant' AND NOT g.is_tombstoned\n\
              GROUP BY g.path ORDER BY residual_bytes DESC"
            .into(),
    };
    let groups: Vec<&crate::model::FieldRow> =
        c.ds.fields
            .iter()
            .filter(|f| is_variant(f) && !f.is_tombstoned && !c.dead.contains(&f.field_id))
            .collect();
    if groups.is_empty() {
        return (None, ev);
    }
    let path_of: BTreeMap<i32, &str> =
        c.ds.fields
            .iter()
            .map(|f| (f.field_id, f.path.as_str()))
            .collect();
    let scale = c.detail_scale();
    let mut affected = 0f64;
    let mut ids = Vec::new();
    let mut files = BTreeSet::new();
    let mut detail = Vec::new();
    for g in groups {
        // (bytes, rows, nulls) per sub-column.
        let mut parts: BTreeMap<i32, (VariantPart, u64, u64, Option<u64>)> = BTreeMap::new();
        let mut group_files = BTreeSet::new();
        for x in c.ds.chunks.iter().filter(|x| c.detailed(x)) {
            let Some(part) = path_of
                .get(&x.field_id)
                .and_then(|p| variant_part(&g.path, p))
            else {
                continue;
            };
            let e = parts.entry(x.field_id).or_insert((part, 0, 0, Some(0)));
            e.1 += x.compressed_bytes;
            e.2 += x.row_count;
            e.3 = e.3.zip(x.null_count.get()).map(|(a, b)| a + b);
            group_files.insert(x.file_id);
        }
        let sum = |want: VariantPart| -> u64 {
            parts.values().filter(|p| p.0 == want).map(|p| p.1).sum()
        };
        let (residual, typed) = (sum(VariantPart::Residual), sum(VariantPart::Typed));
        let total = residual + typed + sum(VariantPart::Metadata);
        // Not shredded at all: nothing to judge.
        if !parts.values().any(|p| p.0 == VariantPart::Typed)
            || ((total as f64 * scale) as u64) < cfg.r10_min_column_bytes
        {
            continue;
        }
        let share = ratio(residual, residual + typed);
        let null_typed: Vec<(i32, u64)> = parts
            .iter()
            .filter(|(_, p)| p.0 == VariantPart::Typed && p.2 > 0)
            .filter(|(_, p)| {
                p.3.is_some_and(|n| n as f64 >= cfg.r10_typed_null_ratio * p.2 as f64)
            })
            .map(|(id, p)| (*id, p.1))
            .collect();
        let unshredded = share >= cfg.r10_residual_ratio;
        if !unshredded && null_typed.is_empty() {
            continue;
        }
        let wasted =
            if unshredded { residual } else { 0 } + null_typed.iter().map(|(_, b)| b).sum::<u64>();
        affected += wasted as f64 * scale;
        ids.push(g.field_id);
        files.extend(group_files);
        detail.push(serde_json::json!({
            "field_id": g.field_id,
            "residual_bytes": residual,
            "typed_bytes": typed,
            "residual_share": metrics::ratio_str(share),
            "mostly_null_typed_columns": null_typed.len(),
        }));
    }
    if ids.is_empty() {
        return (None, ev);
    }
    let base = c.all_column_bytes();
    let bytes = (affected.round() as u64).min(base);
    let mut f = finding(RuleId::R10, bytes, base, ratio(bytes, base));
    f.field_ids = ids;
    f.detail = serde_json::Value::Array(detail);
    (Some(with_files(f, files)), ev)
}

/// Standard queries present in every archive.
fn base_evidence() -> Vec<EvidenceQuery> {
    vec![
        EvidenceQuery {
            id: "ev.overview".into(),
            title: "Bytes and files by kind and reachability".into(),
            sql: "SELECT kind, reachability, count(*) AS files, sum(size_bytes) AS bytes,\n       \
                  sum(row_count) AS rows, sum(tombstoned_bytes) AS dead_column_bytes\n\
                  FROM files GROUP BY kind, reachability ORDER BY bytes DESC"
                .into(),
        },
        EvidenceQuery {
            id: "ev.columns".into(),
            title: "Compressed bytes, codecs and PLAIN share per column".into(),
            sql: "SELECT f.path AS column_path, f.key_kind, count(*) AS chunks,\n       \
                  sum(c.compressed_bytes) AS compressed_bytes, sum(c.uncompressed_bytes) AS uncompressed_bytes,\n       \
                  list(DISTINCT c.codec) AS codecs, avg(c.data_page_plain_ratio) AS avg_plain_ratio\n\
                  FROM chunks c JOIN fields f USING (field_id)\n\
                  GROUP BY f.path, f.key_kind ORDER BY compressed_bytes DESC"
                .into(),
        },
    ]
}

/// Run all rules.
pub fn assess(ds: &Dataset, cfg: &RuleConfig) -> Assessment {
    assess_with(ds, cfg, None)
}

/// Run all rules, judging order on `keys` when given (a slice of a dataset
/// keeps the keys of the whole), else on the keys resolved for `ds`.
pub fn assess_with(
    ds: &Dataset,
    cfg: &RuleConfig,
    keys: Option<&crate::keys::QueryKeys>,
) -> Assessment {
    let t = totals(ds);
    let cols = column_stats(ds);
    let keys = match keys {
        Some(k) => k.clone(),
        None => crate::keys::resolve(ds, cfg, &cols),
    };
    let ctx = Ctx {
        keys: &keys,
        modelled: ds
            .files
            .iter()
            .filter(|f| {
                matches!(&f.probe, ProbeStatus::Skipped(r)
                    if r == crate::formats::manifest_stats::MANIFEST)
            })
            .map(|f| f.file_id)
            .collect(),
        ds,
        cfg,
        t: &t,
        cols: &cols,
        dead: ds
            .fields
            .iter()
            .filter(|f| f.is_tombstoned)
            .map(|f| f.field_id)
            .collect(),
    };
    let mut findings = Vec::new();
    let mut evidence = base_evidence();
    for (f, ev) in [
        r1(&ctx),
        r2(&ctx),
        r3(&ctx),
        r4(&ctx),
        r5(&ctx),
        r6(&ctx),
        r7(&ctx),
        r8(&ctx),
        r9(&ctx),
        r10(&ctx),
    ] {
        evidence.push(ev);
        if let Some(f) = f {
            findings.push(f);
        }
    }
    let score = findings
        .iter()
        .fold(1.0f64, |acc, f| acc * (1.0 - f.penalty()));
    let unscored = if !is_assessable(ds, &t) {
        Some(Unscored::Unread)
    } else if ds.meta.partial {
        Some(Unscored::Partial)
    } else if t.rows > 0 && keys.is_empty() && ds.indices.is_empty() {
        Some(Unscored::NoQueries)
    } else {
        None
    };
    let assessed = unscored.is_none();
    findings.sort_by(|a, b| {
        (b.rule.weight() * b.ratio)
            .total_cmp(&(a.rule.weight() * a.ratio))
            .then(a.rule.cmp(&b.rule))
    });
    if ds.meta.format == Format::Lance {
        for f in &mut findings {
            match f.rule {
                RuleId::R4 => f.title = "Small fragments".into(),
                RuleId::R6 => f.title = "Deleted rows still stored in fragments".into(),
                _ => {}
            }
        }
        lead_with_index_gap(&mut findings);
    }
    Assessment {
        partitions: None,
        health_score: if assessed {
            (100.0 * score).round().clamp(0.0, 100.0) as u32
        } else {
            0
        },
        assessed,
        unscored,
        partial: ds.meta.partial,
        findings,
        columns: cols,
        evidence,
        totals: t,
        config: cfg.clone(),
        keys,
        rules_version: RULES_VERSION,
    }
}

/// Dense rank of each sort key within its field: `(min_rank, max_rank)` per
/// chunk, in chunk order. Ranks preserve ordering without revealing values.
pub fn chunk_ranks(ds: &Dataset) -> Vec<(Option<u64>, Option<u64>)> {
    // One field at a time: its distinct keys sorted, a key's rank its
    // place among them (what a sorted set of every key would number).
    let mut by_field: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    for (i, c) in ds.chunks.iter().enumerate() {
        if c.min_sort_key.is_some() || c.max_sort_key.is_some() {
            by_field.entry(c.field_id).or_default().push(i);
        }
    }
    let mut out = vec![(None, None); ds.chunks.len()];
    let mut keys: Vec<&[u8]> = Vec::new();
    for idx in by_field.values() {
        keys.clear();
        for &i in idx {
            let c = &ds.chunks[i];
            keys.extend(c.min_sort_key.as_deref());
            keys.extend(c.max_sort_key.as_deref());
        }
        keys.sort_unstable();
        keys.dedup();
        let rank = |k: Option<&[u8]>| {
            k.and_then(|k| keys.binary_search(&k).ok())
                .map(|r| r as u64)
        };
        for &i in idx {
            let c = &ds.chunks[i];
            out[i] = (
                rank(c.min_sort_key.as_deref()),
                rank(c.max_sort_key.as_deref()),
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn severity_and_median() {
        assert_eq!(Severity::from_impact(0.25), Severity::Critical);
        assert_eq!(Severity::from_impact(0.01), Severity::Low);
        assert_eq!(median(vec![4, 1, 3, 2]), Some(2.5));
        assert_eq!(median(vec![]), None);
        assert_eq!(RuleId::R7.evidence_id(), "ev.r7");
    }
}
