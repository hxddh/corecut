//! Report views shared by the CLI, MCP and GUI, and the
//! `corecut.report/v1` JSON envelope (spec §8.3).

use std::collections::{BTreeMap, BTreeSet};

use crate::sim::coded::{self, Coded};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::archive::{Archive, Snapshot};
use crate::error::{CoreError, ErrorInfo, Result, Warning, warn};
use crate::metrics::{self, ColumnOverlap, Skyline, fixed6};
use crate::model::{ChunkRow, Dataset, FileRow, Format, OrphanAnalysis};
use crate::probe::ProbeTelemetry;
use crate::rules::{Assessment, ColumnStats, Finding, RuleId, Totals};

pub const REPORT_SCHEMA: &str = "corecut.report/v1";

/// The JSON envelope of every `--json` output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub schema: String,
    pub command: String,
    pub ok: bool,
    pub partial: bool,
    pub data: serde_json::Value,
    pub probe_telemetry: Option<ProbeTelemetry>,
    pub warnings: Vec<Warning>,
    pub error: Option<ErrorInfo>,
}

impl Envelope {
    pub fn ok(command: &str, data: impl Serialize) -> Self {
        Self {
            schema: REPORT_SCHEMA.into(),
            command: command.into(),
            ok: true,
            partial: false,
            data: serde_json::to_value(data).unwrap_or(serde_json::Value::Null),
            probe_telemetry: None,
            warnings: Vec::new(),
            error: None,
        }
    }

    pub fn err(command: &str, e: &CoreError) -> Self {
        Self {
            schema: REPORT_SCHEMA.into(),
            command: command.into(),
            ok: false,
            partial: false,
            data: serde_json::Value::Null,
            probe_telemetry: None,
            warnings: Vec::new(),
            error: Some(e.to_info()),
        }
    }
}

/// Short dataset description.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatasetSummary {
    pub dataset_id: String,
    pub format: Format,
    pub format_version: String,
    pub location: String,
    pub current_snapshot_id: Option<i64>,
    pub snapshots: usize,
    pub orphan_analysis: OrphanAnalysis,
    pub redaction: String,
    pub partial: bool,
}

pub fn summary(ds: &Dataset) -> DatasetSummary {
    DatasetSummary {
        dataset_id: ds.meta.dataset_id.clone(),
        format: ds.meta.format,
        format_version: ds.meta.format_version.clone(),
        location: ds.meta.location.clone(),
        current_snapshot_id: ds.meta.current_snapshot_id,
        snapshots: ds.snapshots.len(),
        orphan_analysis: ds.meta.orphan_analysis.clone(),
        redaction: ds.meta.redaction.clone(),
        partial: ds.meta.partial,
    }
}

/// View 1 / `get_overview_and_findings`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Overview {
    pub dataset: DatasetSummary,
    /// 0 when not `assessed`.
    pub health_score: u32,
    /// False when there is no health score: see `unscored`.
    #[serde(default = "crate::rules::yes")]
    pub assessed: bool,
    /// Why there is no health score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unscored: Option<crate::rules::Unscored>,
    /// What typical queries read, when nobody named any: a lookup, a vector
    /// search, a shuffled batch (8.0).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub typical: Vec<crate::workload::QueryView>,
    pub totals: Totals,
    pub findings: Vec<Finding>,
    pub columns: Vec<ColumnStats>,
    /// Bytes maintenance could free: orphans, historical-only files, dead columns.
    pub reclaimable: Reclaimable,
    pub cost: Option<CostEstimate>,
    pub warnings: Vec<Warning>,
    /// Each warning's text by its code, for a client in another language;
    /// `None` where an older version worded it (7.0).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warning_codes: Vec<Option<Coded>>,
    /// Partitions where rules fire on their own (the table-wide findings
    /// may not show them), most bytes first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hotspots: Vec<Hotspot>,
    /// The query keys order was judged on.
    #[serde(default)]
    pub keys: crate::keys::QueryKeys,
    /// Live data files by size, in powers of two (empty buckets between
    /// the smallest and the largest included).
    #[serde(default)]
    pub file_sizes: Vec<SizeBucket>,
}

/// Live data files whose size is in `[lo, hi)` bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizeBucket {
    pub lo: u64,
    pub hi: u64,
    pub files: u64,
    pub bytes: u64,
}

/// The live data files of `ds` by size, one bucket per power of two from
/// the smallest file's to the largest's.
pub fn file_sizes(ds: &Dataset) -> Vec<SizeBucket> {
    let sizes: Vec<u64> = ds
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.size_bytes.max(1))
        .collect();
    let (Some(&min), Some(&max)) = (sizes.iter().min(), sizes.iter().max()) else {
        return Vec::new();
    };
    let lo_exp = 63 - min.leading_zeros();
    let hi_exp = 63 - max.leading_zeros();
    let mut out: Vec<SizeBucket> = (lo_exp..=hi_exp)
        .map(|e| SizeBucket {
            lo: 1u64 << e,
            hi: (1u64 << e).saturating_mul(2),
            files: 0,
            bytes: 0,
        })
        .collect();
    for s in sizes {
        let e = 63 - s.leading_zeros();
        let b = &mut out[(e - lo_exp) as usize];
        b.files += 1;
        b.bytes += s;
    }
    out
}

/// One partition where rules fire on its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hotspot {
    /// The partition's JSON (`Scope::Partition`'s value).
    pub partition: String,
    /// `k=v/…`.
    pub label: String,
    pub rules: Vec<RuleId>,
    /// Columns the partition's findings name.
    pub columns: Vec<String>,
    /// Files and bytes the findings point at.
    pub files: u64,
    pub bytes: u64,
}

/// Most hotspots an overview lists.
pub const MAX_HOTSPOTS: usize = 20;

/// The partitions where rules fire alone, from `s.assessment.partitions`.
pub fn hotspots(s: &Snapshot) -> Vec<Hotspot> {
    let Some(local) = &s.assessment.partitions else {
        return Vec::new();
    };
    let size: BTreeMap<u64, u64> = s
        .dataset
        .files
        .iter()
        .map(|f| (f.file_id, f.size_bytes))
        .collect();
    // Per partition: rules, field ids, file ids.
    type Acc = (BTreeSet<RuleId>, BTreeSet<i32>, BTreeSet<u64>);
    let mut by: BTreeMap<&str, Acc> = BTreeMap::new();
    for (p, f) in local {
        let e = by.entry(p.as_str()).or_default();
        e.0.insert(f.rule);
        e.1.extend(f.field_ids.iter().copied());
        e.2.extend(f.file_ids.iter().copied());
    }
    let mut out: Vec<Hotspot> = by
        .into_iter()
        .map(|(p, (rules, fields, files))| Hotspot {
            partition: p.to_string(),
            label: crate::scope::partition_label(p),
            rules: rules.into_iter().collect(),
            columns: fields
                .iter()
                .filter_map(|id| s.dataset.fields.iter().find(|x| x.field_id == *id))
                .map(|x| x.path.clone())
                .collect(),
            files: files.len() as u64,
            bytes: files.iter().filter_map(|id| size.get(id)).sum(),
        })
        .collect();
    out.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.label.cmp(&b.label)));
    out.truncate(MAX_HOTSPOTS);
    out
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reclaimable {
    pub orphan_bytes: u64,
    pub historical_bytes: u64,
    pub dead_column_bytes: u64,
    pub total_bytes: u64,
}

pub fn overview(s: &Snapshot, prices: Option<&PriceProfile>) -> Overview {
    let a = &s.assessment;
    let t = &a.totals;
    let r = Reclaimable {
        orphan_bytes: t.orphan_bytes,
        historical_bytes: t.historical_bytes,
        dead_column_bytes: t.dead_column_bytes,
        total_bytes: t.orphan_bytes + t.historical_bytes + t.dead_column_bytes,
    };
    Overview {
        dataset: summary(&s.dataset),
        health_score: a.health_score,
        assessed: a.assessed,
        unscored: a.unscored,
        typical: crate::workload::typical(s),
        totals: t.clone(),
        findings: a
            .findings
            .iter()
            .map(|f| with_columns(f, &s.dataset))
            .collect(),
        columns: a.columns.clone(),
        cost: prices.map(|p| p.estimate(t, &s.dataset.meta.telemetry)),
        reclaimable: r,
        warnings: s.dataset.meta.warnings.clone(),
        warning_codes: coded::of_warnings(&s.dataset.meta.warnings),
        hotspots: hotspots(s),
        keys: a.keys.clone(),
        file_sizes: file_sizes(&s.dataset),
    }
}

/// A finding with the paths of the columns it names.
pub fn with_columns(f: &Finding, ds: &Dataset) -> Finding {
    let mut f = f.clone();
    f.columns = f
        .field_ids
        .iter()
        .map(|id| {
            ds.fields
                .iter()
                .find(|x| x.field_id == *id)
                .map_or_else(|| format!("<field {id}>"), |x| x.path.clone())
        })
        .collect();
    f
}

// ---------------------------------------------------------------------------
// Column physics (view 2 / inspect --column)
// ---------------------------------------------------------------------------

/// One chunk as shown in the zone-map strip.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkView {
    pub file_id: u64,
    pub path: String,
    pub unit_ordinal: u32,
    pub row_count: u64,
    pub compressed_bytes: u64,
    pub min_rank: Option<u64>,
    pub max_rank: Option<u64>,
    /// Position of the bounds on the skyline axis, in `[0, 1]`.
    pub x0: Option<f64>,
    pub x1: Option<f64>,
    /// Truncated display values; absent for agents and redacted archives.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_display: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_display: Option<String>,
    pub writer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnPhysics {
    pub column: ColumnStats,
    pub overlap: ColumnOverlap,
    pub skyline: Skyline,
    /// Chunks in file order.
    pub chunks: Vec<ChunkView>,
    /// The widest intervals (by rank span), most suspicious first.
    pub widest: Vec<ChunkView>,
    /// Share of the column's bytes in chunks with a Parquet page index and
    /// with a Bloom filter (Parquet and Iceberg only).
    #[serde(default, with = "fixed6::opt")]
    pub page_index_ratio: Option<f64>,
    #[serde(default, with = "fixed6::opt")]
    pub bloom_ratio: Option<f64>,
    /// Lance 2.1+: the column's bytes per structural encoding
    /// (`mini-block`, `full-zip`, `constant`, `blob`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub structural_encodings: BTreeMap<String, u64>,
}

/// `(file_id, unit_ordinal, field_id)`.
type ChunkKey = (u64, u32, i32);
/// `(min_rank, max_rank)`.
type RankPair = (Option<u64>, Option<u64>);

fn find_column<'a>(s: &'a Snapshot, column: &str) -> Result<&'a ColumnStats> {
    let ds = &s.dataset;
    let fid = ds
        .field_by_name(column)
        .map(|f| f.field_id)
        .or_else(|| column.parse::<i32>().ok())
        .ok_or_else(|| CoreError::InvalidArgument(format!("unknown column `{column}`")))?;
    s.assessment
        .columns
        .iter()
        .find(|c| c.field_id == fid)
        .ok_or_else(|| CoreError::InvalidArgument(format!("column `{column}` has no chunks")))
}

/// Zone-map strip and skyline of one column. `with_values` controls display values.
pub fn column_physics(
    s: &Snapshot,
    column: &str,
    buckets: usize,
    with_values: bool,
) -> Result<ColumnPhysics> {
    let col = find_column(s, column)?.clone();
    let ds = &s.dataset;
    let all: Vec<&ChunkRow> = ds
        .chunks
        .iter()
        .filter(|c| c.field_id == col.field_id)
        .collect();
    let view = crate::rules::UnitView::new(&all, &crate::rules::modelled_files(ds));
    let chunks = &view.units;
    let mut sky = metrics::skyline(chunks, buckets);
    // The axis's span is a difference of statistic values (max − min):
    // without values, positions are kept in [0, 1] only.
    if !with_values {
        sky.x_min = 0.0;
        sky.x_max = 1.0;
    }
    let overlap = view.overlap(&all);
    let files: BTreeMap<u64, &FileRow> = ds.files.iter().map(|f| (f.file_id, f)).collect();
    let span = (sky.x_max - sky.x_min).max(f64::MIN_POSITIVE);
    let axis = metrics::Axis::of(chunks);
    let pos = |k: &Option<crate::model::KeyBytes>| {
        k.as_ref().map(|k| {
            if sky.degenerate {
                0.5
            } else {
                ((axis.pos(k) - sky.x_min) / span).clamp(0.0, 1.0)
            }
        })
    };
    let ranks = crate::rules::chunk_ranks(ds);
    let rank_of: BTreeMap<ChunkKey, RankPair> = ds
        .chunks
        .iter()
        .zip(ranks)
        .map(|(c, r)| ((c.file_id, c.unit_ordinal, c.field_id), r))
        .collect();
    let views: Vec<ChunkView> = chunks
        .iter()
        .map(|c| {
            let f = files.get(&c.file_id);
            let (lo, hi) = rank_of
                .get(&(c.file_id, c.unit_ordinal, c.field_id))
                .copied()
                .unwrap_or((None, None));
            ChunkView {
                file_id: c.file_id,
                path: f.map(|f| f.path.clone()).unwrap_or_default(),
                unit_ordinal: c.unit_ordinal,
                row_count: c.row_count,
                compressed_bytes: c.compressed_bytes,
                min_rank: c.min_rank.get().or(lo),
                max_rank: c.max_rank.get().or(hi),
                x0: pos(&c.min_sort_key),
                x1: pos(&c.max_sort_key),
                min_display: if with_values {
                    c.min_display.as_deref().map(str::to_string)
                } else {
                    None
                },
                max_display: if with_values {
                    c.max_display.as_deref().map(str::to_string)
                } else {
                    None
                },
                writer: f.and_then(|f| f.writer.clone()),
            }
        })
        .collect();
    let mut widest = views.clone();
    widest.sort_by(|a, b| {
        let w = |v: &ChunkView| v.x1.zip(v.x0).map(|(h, l)| h - l).unwrap_or(-1.0);
        w(b).total_cmp(&w(a)).then(a.file_id.cmp(&b.file_id))
    });
    widest.truncate(10);
    let parquet = matches!(
        ds.meta.format,
        Format::Parquet | Format::Iceberg | Format::Delta
    );
    let total: u64 = chunks.iter().map(|c| c.compressed_bytes).sum();
    let share = |has: fn(&ChunkRow) -> bool| {
        let b: u64 = chunks
            .iter()
            .filter(|c| has(c))
            .map(|c| c.compressed_bytes)
            .sum();
        (parquet && total > 0).then_some(b as f64 / total as f64)
    };
    Ok(ColumnPhysics {
        column: col,
        overlap,
        skyline: sky,
        chunks: views,
        widest,
        page_index_ratio: share(|c| c.has_page_index),
        bloom_ratio: share(|c| c.has_bloom),
        structural_encodings: chunks
            .iter()
            .filter_map(|c| Some((crate::formats::lance::chunk_layout(c)?, c.compressed_bytes)))
            .fold(BTreeMap::new(), |mut m, (l, b)| {
                *m.entry(l.to_string()).or_default() += b;
                m
            }),
    })
}

/// `inspect --file-id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileDetail {
    pub file: FileRow,
    pub chunks: Vec<ChunkRow>,
}

pub fn file_detail(s: &Snapshot, file_id: u64, with_values: bool) -> Result<FileDetail> {
    let file = s
        .dataset
        .file(file_id)
        .cloned()
        .ok_or_else(|| CoreError::InvalidArgument(format!("unknown file id {file_id}")))?;
    let chunks = s
        .dataset
        .chunks
        .iter()
        .filter(|c| c.file_id == file_id)
        .cloned()
        .map(|mut c| {
            if !with_values {
                c.min_display = None;
                c.max_display = None;
                c.min_sort_key = None;
                c.max_sort_key = None;
            }
            c
        })
        .collect();
    Ok(FileDetail { file, chunks })
}

// ---------------------------------------------------------------------------
// Diff (view 4)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiffSide {
    pub dataset: DatasetSummary,
    pub health_score: u32,
    #[serde(default = "crate::rules::yes")]
    pub assessed: bool,
    pub totals: Totals,
}

/// Signed `after − before` values.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DiffDelta {
    pub health_score: i64,
    pub active_data_bytes: i64,
    pub active_data_files: i64,
    pub rows: i64,
    pub delete_bytes: i64,
    pub historical_bytes: i64,
    pub orphan_bytes: i64,
    pub dead_column_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDiff {
    pub path: String,
    pub before_bytes: Option<u64>,
    pub after_bytes: Option<u64>,
    pub delta_bytes: i64,
    #[serde(with = "fixed6::opt")]
    pub before_compression_ratio: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub after_compression_ratio: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub before_ebsf: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub after_ebsf: Option<f64>,
    /// `after − before`; negative means fewer bytes scanned.
    #[serde(with = "fixed6::opt")]
    pub ebsf_delta: Option<f64>,
    /// EBSF inside partitions, when either side is partitioned (an
    /// unpartitioned side counts as one partition).
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub before_intra_ebsf: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub after_intra_ebsf: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub intra_ebsf_delta: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiffReport {
    pub before: DiffSide,
    pub after: DiffSide,
    pub delta: DiffDelta,
    pub columns: Vec<ColumnDiff>,
    pub resolved: Vec<RuleId>,
    pub introduced: Vec<RuleId>,
    pub persisting: Vec<RuleId>,
    pub warnings: Vec<Warning>,
    /// Each warning's text by its code, for a client in another language;
    /// `None` where an older version worded it (7.0).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warning_codes: Vec<Option<Coded>>,
    /// Who made it worse: the writers and partitions of the files the
    /// after snapshot added, per metric that got worse (6.0). `None` when
    /// nothing got worse or file paths are not comparable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribution: Option<crate::attribution::Attribution>,
}

fn d(a: u64, b: u64) -> i64 {
    b as i64 - a as i64
}

/// Compare two archives strictly in the given `[before, after]` order.
pub fn diff(before: &Archive, after: &Archive) -> DiffReport {
    let (b, a) = (&before.snapshot, &after.snapshot);
    let mut warnings = Vec::new();
    let redacted = |x: &Archive| x.manifest.redaction == "redacted";
    let comparable_names = match (redacted(before), redacted(after)) {
        (false, false) => true,
        (true, true) => {
            before.manifest.salt_fingerprint.is_some()
                && before.manifest.salt_fingerprint == after.manifest.salt_fingerprint
        }
        _ => false,
    };
    if !comparable_names {
        warnings.push(Warning::new(
            warn::DIFF_UNMATCHED_IDENTIFIERS,
            "column names are not comparable (redaction salts differ); only dataset totals are compared",
        ));
    }
    // Both sides are judged on the same query keys: a rewrite that changed
    // which column the layout follows must not read as an improvement.
    let key_paths = |s: &Snapshot| -> Vec<String> {
        s.assessment
            .keys
            .keys
            .iter()
            .map(|k| k.path.clone())
            .collect()
    };
    // Judged again, the after snapshot's assessment only: its dataset is
    // not copied (millions of chunk rows on a wide table).
    let aligned;
    let aa: &crate::rules::Assessment = if comparable_names
        && !key_paths(b).is_empty()
        && key_paths(a) != key_paths(b)
    {
        let cfg = crate::rules::RuleConfig {
            keys: key_paths(b),
            ..a.assessment.config.clone()
        };
        // As `Snapshot::with_keys` judges it.
        let x = if a.assessment.config.keys == cfg.keys {
            a.assessment.clone()
        } else {
            let mut x = crate::rules::assess(&a.dataset, &cfg);
            crate::scope::ensure_partitions(&a.dataset, &mut x);
            x
        };
        warnings.push(Warning::new(
            warn::DIFF_KEYS_ALIGNED,
            format!(
                "the after snapshot is judged on the before snapshot's query keys ({}); on its own it was judged on {}",
                key_paths(b).join(", "),
                if key_paths(a).is_empty() {
                    "none".to_string()
                } else {
                    key_paths(a).join(", ")
                }
            ),
        ));
        aligned = x;
        &aligned
    } else {
        &a.assessment
    };
    // Without a key nobody said the order matters, but its loss is news.
    if comparable_names
        && b.assessment.keys.is_empty()
        && let Some(k) = &b.assessment.keys.layout
        && let Some(now) = aa.columns.iter().find(|c| c.path == k.path)
        && let Some(was) = b.assessment.columns.iter().find(|c| c.path == k.path)
        && let (Some(x), Some(y)) = (was.overlap.ebsf, now.overlap.ebsf)
        && y > 2.0 * x
        && now.overlap.intervals > 1
    {
        warnings.push(Warning::new(
            warn::DIFF_ORDER_CHANGED,
            format!(
                "the data was written in `{}` order and no longer is: a lookup on it goes from {:.0}% to {:.0}% of the data. Declare it with --key if queries filter on it",
                k.path,
                x * 100.0,
                y * 100.0
            ),
        ));
    }
    let (bt, at) = (&b.assessment.totals, &aa.totals);
    if b.dataset.meta.format != a.dataset.meta.format {
        warnings.push(Warning::new(
            warn::DIFF_FORMAT_CHANGED,
            "the two snapshots have different table formats",
        ));
    }
    let mut columns = Vec::new();
    if comparable_names {
        let bm: BTreeMap<&str, &ColumnStats> = b
            .assessment
            .columns
            .iter()
            .map(|c| (c.path.as_str(), c))
            .collect();
        let am: BTreeMap<&str, &ColumnStats> =
            aa.columns.iter().map(|c| (c.path.as_str(), c)).collect();
        let names: BTreeSet<&str> = bm.keys().chain(am.keys()).copied().collect();
        for n in names {
            let (x, y) = (bm.get(n), am.get(n));
            let be = x.and_then(|c| c.overlap.ebsf);
            let ae = y.and_then(|c| c.overlap.ebsf);
            let partitioned =
                x.is_some_and(|c| c.intra.is_some()) || y.is_some_and(|c| c.intra.is_some());
            let intra = |c: Option<&&ColumnStats>| {
                c.and_then(|c| c.intra.as_ref().map_or(c.overlap.ebsf, |p| p.ebsf))
            };
            let (bi, ai) = if partitioned {
                (intra(x), intra(y))
            } else {
                (None, None)
            };
            columns.push(ColumnDiff {
                path: n.to_string(),
                before_bytes: x.map(|c| c.compressed_bytes),
                after_bytes: y.map(|c| c.compressed_bytes),
                delta_bytes: d(
                    x.map(|c| c.compressed_bytes).unwrap_or(0),
                    y.map(|c| c.compressed_bytes).unwrap_or(0),
                ),
                before_compression_ratio: x.and_then(|c| c.compression_ratio),
                after_compression_ratio: y.and_then(|c| c.compression_ratio),
                before_ebsf: be,
                after_ebsf: ae,
                ebsf_delta: be.zip(ae).map(|(p, q)| q - p),
                before_intra_ebsf: bi,
                after_intra_ebsf: ai,
                intra_ebsf_delta: bi.zip(ai).map(|(p, q)| q - p),
            });
        }
        // Columns whose overlap moved come first (largest move first), then
        // byte changes (largest saving first), then names.
        let moved = |c: &ColumnDiff| {
            c.intra_ebsf_delta
                .into_iter()
                .chain(c.ebsf_delta)
                .map(f64::abs)
                .fold(0.0, f64::max)
        };
        columns.sort_by(|p, q| {
            let (mp, mq) = (moved(p), moved(q));
            (mq >= 0.01)
                .cmp(&(mp >= 0.01))
                .then(if mp >= 0.01 && mq >= 0.01 {
                    mq.total_cmp(&mp)
                } else {
                    std::cmp::Ordering::Equal
                })
                .then(p.delta_bytes.cmp(&q.delta_bytes))
                .then(p.path.cmp(&q.path))
        });
    }
    let rules =
        |x: &crate::rules::Assessment| x.findings.iter().map(|f| f.rule).collect::<BTreeSet<_>>();
    let (br, ar) = (rules(&b.assessment), rules(aa));
    let attribution = if comparable_names {
        crate::attribution::attribute(b, a, &key_paths(b), &columns)
    } else {
        None
    };
    DiffReport {
        before: DiffSide {
            dataset: summary(&b.dataset),
            health_score: b.assessment.health_score,
            assessed: b.assessment.assessed,
            totals: bt.clone(),
        },
        after: DiffSide {
            dataset: summary(&a.dataset),
            health_score: aa.health_score,
            assessed: aa.assessed,
            totals: at.clone(),
        },
        delta: DiffDelta {
            // No score on either side: no change to report.
            health_score: if aa.assessed && b.assessment.assessed {
                i64::from(aa.health_score) - i64::from(b.assessment.health_score)
            } else {
                0
            },
            active_data_bytes: d(bt.active_data_bytes, at.active_data_bytes),
            active_data_files: d(bt.active_data_files, at.active_data_files),
            rows: d(bt.rows, at.rows),
            delete_bytes: d(bt.delete_bytes, at.delete_bytes),
            historical_bytes: d(bt.historical_bytes, at.historical_bytes),
            orphan_bytes: d(bt.orphan_bytes, at.orphan_bytes),
            dead_column_bytes: d(bt.dead_column_bytes, at.dead_column_bytes),
        },
        columns,
        resolved: br.difference(&ar).copied().collect(),
        introduced: ar.difference(&br).copied().collect(),
        persisting: br.intersection(&ar).copied().collect(),
        warning_codes: coded::of_warnings(&warnings),
        warnings,
        attribution,
    }
}

// ---------------------------------------------------------------------------
// Cost (spec §5.4)
// ---------------------------------------------------------------------------

/// `--price-profile` TOML.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceProfile {
    /// Price per GiB-month of storage.
    pub storage_per_gib_month: Decimal,
    /// Price per 1000 GET requests.
    pub get_per_1k: Decimal,
    /// Price per 1000 LIST requests.
    pub list_per_1k: Decimal,
    pub currency: String,
}

/// Money as decimal strings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CostEstimate {
    pub currency: String,
    pub storage_per_month: String,
    pub reclaimable_per_month: String,
    pub probe_requests: String,
}

impl PriceProfile {
    pub fn parse(toml_text: &str) -> Result<Self> {
        toml::from_str(toml_text)
            .map_err(|e| CoreError::InvalidArgument(format!("price profile: {e}")))
    }

    pub fn estimate(&self, t: &Totals, tel: &ProbeTelemetry) -> CostEstimate {
        let gib = Decimal::from(1u64 << 30);
        let money = |bytes: u64| {
            (Decimal::from(bytes) / gib * self.storage_per_gib_month)
                .round_dp(4)
                .to_string()
        };
        let stored = t.active_data_bytes
            + t.delete_bytes
            + t.historical_bytes
            + t.orphan_bytes
            + t.recent_unreferenced_bytes;
        let reclaim = t.orphan_bytes + t.historical_bytes + t.dead_column_bytes;
        let k = Decimal::from(1000u64);
        let probe = Decimal::from(tel.get) / k * self.get_per_1k
            + Decimal::from(tel.list) / k * self.list_per_1k;
        CostEstimate {
            currency: self.currency.clone(),
            storage_per_month: money(stored),
            reclaimable_per_month: money(reclaim),
            probe_requests: probe.round_dp(6).to_string(),
        }
    }
}

/// Build a snapshot from a dataset (assess + optional redaction).
pub fn snapshot(
    mut dataset: Dataset,
    cfg: &crate::rules::RuleConfig,
    redactor: Option<&crate::redact::Redactor>,
) -> Snapshot {
    let mut assessment: Assessment = crate::rules::assess(&dataset, cfg);
    if let Some(r) = redactor {
        r.dataset(&mut dataset, &mut assessment);
    }
    // After redaction: partition keys as the dataset spells them.
    crate::scope::ensure_partitions(&dataset, &mut assessment);
    Snapshot {
        dataset,
        assessment,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_profile() {
        let p = PriceProfile::parse(
            "storage_per_gib_month = \"0.023\"\nget_per_1k = \"0.0004\"\nlist_per_1k = \"0.005\"\ncurrency = \"USD\"\n",
        )
        .unwrap();
        let t = Totals {
            active_data_bytes: 10 << 30,
            orphan_bytes: 1 << 30,
            ..Totals::default()
        };
        let tel = ProbeTelemetry {
            get: 2000,
            list: 1000,
            ..ProbeTelemetry::default()
        };
        let c = p.estimate(&t, &tel);
        assert_eq!(c.storage_per_month, "0.253");
        assert_eq!(c.reclaimable_per_month, "0.023");
        assert_eq!(c.probe_requests, "0.0058");
    }
}
