//! Relayout simulator (spec §7).
//!
//! Stage 1 projects a rewrite from the snapshot alone (no data read).
//! Stage 2 ([`sample`]) reads a stratified sample of row groups, rewrites it
//! twice (baseline and target layout) and replaces the stage-1 coefficients
//! with measured ones.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::keycodec::KeyKind;
use crate::metrics::fixed6;
use crate::model::{ChunkRow, Format};
use crate::rules::ColumnStats;
pub use auto::{AutoPlan, Candidate, auto_plan};
pub use funnel::{DeleteReads, Funnel, Predicate, PredicatePruning, QueryOp, QueryShape};
pub use surgical::Surgical;

pub mod auto;
pub mod curve;
pub mod funnel;
pub mod lance;
mod layout;
pub mod sample;
pub mod scripts;
pub mod surgical;

const MIB: u64 = 1 << 20;

/// Why a one-row-group layout scores EBSF 1.000 whatever its order.
pub const SINGLE_UNIT_NOTE: &str = "the target layout is a single row group: every lookup reads it, so EBSF is 1.000 whatever the order; sorting pays off once the table spans several row groups";

/// The same, partition by partition.
pub const SINGLE_UNIT_PARTITIONS_NOTE: &str = "every partition ends up as one row group: a lookup without a partition filter still opens each of them, whatever the order";

/// What statistics cannot say about a key, until a sample is read.
pub const SKEW_NOTE: &str = "not calibrated: how many rows share one value is not visible in the statistics, and a value many rows share reads more than this (--sample-mb measures it)";

/// A plan saving less than this share of what the query reads saves
/// nothing.
pub const MIN_SAVING: f64 = 0.01;

/// Clustering strategy for the sort columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Curve {
    /// Lexicographic `ORDER BY`.
    #[default]
    None,
    ZOrder,
    Hilbert,
}

impl std::str::FromStr for Curve {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().replace(['-', '_'], "").as_str() {
            "" | "none" | "lex" | "lexicographic" => Ok(Self::None),
            "zorder" | "z" | "morton" => Ok(Self::ZOrder),
            "hilbert" => Ok(Self::Hilbert),
            _ => Err(CoreError::InvalidArgument(format!(
                "unknown curve `{s}` (zorder|hilbert)"
            ))),
        }
    }
}

/// The CLI spelling (`none`, `zorder`, `hilbert`).
impl std::fmt::Display for Curve {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::ZOrder => "zorder",
            Self::Hilbert => "hilbert",
        })
    }
}

/// Target codec, e.g. `zstd:3`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodecSpec {
    /// Upper-case Parquet codec name.
    pub name: String,
    pub level: Option<i32>,
}

impl std::str::FromStr for CodecSpec {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        let (n, l) = match s.split_once([':', '(']) {
            Some((n, l)) => (n, Some(l.trim_end_matches(')'))),
            None => (s, None),
        };
        let name = n.trim().to_ascii_uppercase();
        let name = match name.as_str() {
            "NONE" => "UNCOMPRESSED".to_string(),
            "LZ4" => "LZ4_RAW".to_string(),
            _ => name,
        };
        if ![
            "UNCOMPRESSED",
            "SNAPPY",
            "GZIP",
            "BROTLI",
            "LZ4_RAW",
            "ZSTD",
        ]
        .contains(&name.as_str())
        {
            return Err(CoreError::InvalidArgument(format!("unknown codec `{s}`")));
        }
        let level = l
            .map(|l| {
                l.trim()
                    .parse::<i32>()
                    .map_err(|_| CoreError::InvalidArgument(format!("bad codec level in `{s}`")))
            })
            .transpose()?;
        Ok(Self { name, level })
    }
}

impl std::fmt::Display for CodecSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.level {
            Some(l) => write!(f, "{}({l})", self.name),
            None => f.write_str(&self.name),
        }
    }
}

/// How much of the table a rewrite touches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rewrite {
    /// The whole table.
    #[default]
    Full,
    /// Only the partitions (or, unpartitioned, the files) a finding points
    /// at, best return first (spec §7.4).
    Dirty,
}

impl std::str::FromStr for Rewrite {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "full" | "all" => Ok(Self::Full),
            "dirty" | "surgical" => Ok(Self::Dirty),
            _ => Err(CoreError::InvalidArgument(format!(
                "unknown rewrite `{s}` (full|dirty)"
            ))),
        }
    }
}

/// What to simulate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimPlan {
    pub order_by: Vec<String>,
    pub curve: Curve,
    pub codec: Option<CodecSpec>,
    pub bloom: Vec<String>,
    pub target_file_mb: u64,
    #[serde(default)]
    pub rewrite: Rewrite,
    /// The query the pruning funnel follows.
    #[serde(default)]
    pub query: QueryShape,
}

impl Default for SimPlan {
    fn default() -> Self {
        Self {
            order_by: Vec::new(),
            curve: Curve::None,
            codec: None,
            bloom: Vec::new(),
            target_file_mb: 512,
            rewrite: Rewrite::Full,
            query: QueryShape::default(),
        }
    }
}

/// Conservative size of a codec relative to ZSTD(3) (stage 1 only; stage 2 measures).
pub fn codec_factor(name: &str) -> f64 {
    match name {
        "UNCOMPRESSED" => 3.0,
        "SNAPPY" | "LZ4" | "LZ4_RAW" | "LZO" => 1.35,
        "GZIP" => 1.05,
        "BROTLI" => 0.95,
        _ => 1.0,
    }
}

/// Layout before or after.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Layout {
    pub files: u64,
    /// Row groups (Parquet) or fragments × columns (Lance).
    pub units: u64,
    pub data_bytes: u64,
    pub metadata_bytes: u64,
    /// Requests to read every footer once.
    pub footer_requests: u64,
}

/// Bytes a rewrite plus maintenance frees.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Freed {
    pub dead_column_bytes: u64,
    pub deleted_row_bytes: u64,
    pub delete_file_bytes: u64,
    pub orphan_bytes: u64,
    pub historical_bytes: u64,
    pub total_bytes: u64,
}

/// Per-column projection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnProjection {
    pub field_id: i32,
    pub path: String,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// `bytes_after / bytes_before`.
    #[serde(with = "fixed6")]
    pub gamma: f64,
    #[serde(with = "fixed6::opt")]
    pub ebsf_before: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub ebsf_after: Option<f64>,
    pub sort_position: Option<usize>,
    pub bloom: bool,
    /// EBSF inside partitions (row-weighted), on a partitioned table: what a
    /// lookup that also names its partition reads of it. `ebsf_*` is the
    /// lookup without one.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub intra_ebsf_before: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub intra_ebsf_after: Option<f64>,
}

/// Where the projection's coefficients come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Basis {
    /// Stage 1: codec coefficient table and ideal sort.
    Estimated,
    /// Stage 2: sample rewrites.
    Measured,
}

/// Simulation result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Projection {
    pub plan: SimPlan,
    pub basis: Basis,
    pub before: Layout,
    pub after: Layout,
    pub freed: Freed,
    pub columns: Vec<ColumnProjection>,
    /// Bytes read plus written by the rewrite.
    pub rewrite_bytes: u64,
    /// Bytes the plan's query reads before and after: whole rows, what the
    /// funnel leaves plus the delete files read with it.
    pub scan_bytes_before: Option<u64>,
    pub scan_bytes_after: Option<u64>,
    /// Queries until the rewrite pays for itself: `rewrite_bytes` over the
    /// bytes each of the plan's queries saves (spec §5.4).
    pub payback_queries: Option<u64>,
    pub payback_note: Option<String>,
    pub notes: Vec<String>,
    /// The selection of a surgical rewrite (`rewrite = dirty`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surgical: Option<Surgical>,
    /// Bytes left after each pruning stage for the plan's query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funnel: Option<Funnel>,
    /// The model's assumptions this projection rests on, and which ones
    /// stage 2 measured.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumptions: Vec<Assumption>,
}

/// One number the projection assumes rather than reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assumption {
    /// `codec`, `sort`, `dictionary`, `bloom_fpp`, `lance_page_rows`,
    /// `page_index`, `row_spread`, `independence`.
    pub key: String,
    /// What is assumed, in words and numbers.
    pub value: String,
    /// Stage 2 measured it on sampled row groups.
    pub measured: bool,
}

/// The assumptions behind `p` (filled by [`project`]).
fn assumptions(s: &Snapshot, p: &Projection, measured: Option<&Measured>) -> Vec<Assumption> {
    let plan = &p.plan;
    let mut out = Vec::new();
    let a = |key: &str, value: String, measured: bool| Assumption {
        key: key.into(),
        value,
        measured,
    };
    let gamma_measured = measured.is_some_and(|m| !m.gamma.is_empty());
    let lance = s.dataset.meta.format == Format::Lance;
    if !lance {
        let current: BTreeSet<&str> = s
            .assessment
            .columns
            .iter()
            .filter_map(|c| c.codecs.first().map(String::as_str))
            .collect();
        let target = plan.codec.as_ref().map(|c| c.name.as_str());
        for c in &current {
            let t = match target {
                Some(t) => t,
                None if *c == "UNCOMPRESSED" => "ZSTD",
                None => continue,
            };
            if t != *c {
                out.push(a(
                    "codec",
                    format!(
                        "{c} → {t}: bytes × {:.2}",
                        codec_factor(t) / codec_factor(c)
                    ),
                    gamma_measured,
                ));
            }
        }
    }
    if let Some(c) = plan.order_by.first() {
        out.push(a(
            "sort",
            format!(
                "`{c}` sorted inside each partition: a lookup opens one row group of every partition whose range holds its value, and more where one value fills more than one"
            ),
            measured.is_some_and(|m| !m.ebsf_sample.is_empty()),
        ));
    }
    if p.surgical
        .as_ref()
        .is_some_and(|g| g.selected.iter().any(|r| r.codec_gain_bytes > 0))
    {
        out.push(a(
            "dictionary",
            format!(
                "a regained dictionary saves {:.0}% of a PLAIN chunk",
                surgical::DICT_GAIN * 100.0
            ),
            false,
        ));
    }
    if let Some(f) = &p.funnel {
        out.push(a(
            "row_spread",
            "rows are spread evenly between a chunk's bounds; lookups hit values that exist".into(),
            false,
        ));
        if f.predicates.len() > 1 {
            out.push(a(
                "independence",
                format!(
                    "the query's {} columns are independent: their pruning multiplies",
                    f.predicates.len()
                ),
                false,
            ));
        }
        if f.notes.iter().any(|n| n.contains("1% false-positive")) {
            out.push(a(
                "bloom_fpp",
                "Bloom filters: 1% false positives".into(),
                false,
            ));
        }
        if f.stages.iter().any(|st| st.stage == "pages") {
            out.push(a(
                "page_index",
                "inside a row group a lookup reads only the pages whose bounds hold its value, and the other columns' pages at those rows (their offset indexes locate them)".into(),
                false,
            ));
        }
        if lance && f.notes.iter().any(|n| n == lance::INDEXED_NOTE) {
            out.push(a(
                "lance_page_rows",
                format!(
                    "a Lance BTREE index reads one page of {} entries",
                    lance::INDEX_PAGE_ROWS
                ),
                false,
            ));
        }
    }
    out
}

fn find<'a>(cols: &'a [ColumnStats], name: &str) -> Option<&'a ColumnStats> {
    cols.iter()
        .find(|c| c.path == name || c.path.rsplit('.').next() == Some(name))
}

/// Validate the plan against the snapshot.
/// The largest target file size a plan takes (1 TiB).
pub const MAX_TARGET_FILE_MB: u64 = 1 << 20;

pub fn validate(s: &Snapshot, plan: &SimPlan) -> Result<()> {
    if plan.target_file_mb == 0 || plan.target_file_mb > MAX_TARGET_FILE_MB {
        return Err(CoreError::InvalidArgument(format!(
            "--target-file-mb must be between 1 and {MAX_TARGET_FILE_MB}"
        )));
    }
    for c in plan.order_by.iter().chain(&plan.bloom) {
        let col = find(&s.assessment.columns, c)
            .ok_or_else(|| CoreError::InvalidArgument(format!("unknown column `{c}`")))?;
        if plan.order_by.contains(c) && matches!(col.key_kind, KeyKind::Unsupported) {
            return Err(CoreError::InvalidArgument(format!(
                "column `{c}` has no sortable type"
            )));
        }
    }
    for p in &plan.query.predicates {
        if find(&s.assessment.columns, &p.column).is_none() {
            return Err(CoreError::InvalidArgument(format!(
                "unknown column `{}` in the query",
                p.column
            )));
        }
    }
    if plan.curve != Curve::None && plan.order_by.len() < 2 {
        return Err(CoreError::InvalidArgument(
            "space-filling curves need at least two --order-by columns".into(),
        ));
    }
    if s.dataset.meta.format == Format::Lance {
        let why = if !plan.order_by.is_empty() {
            "Lance has no in-place sort: lookups go through indexes, not row order, and a sorted copy would drop every index and version. Leave --order-by out: compact_files and optimize_indices are what make a Lance table read less"
        } else if plan.codec.is_some() {
            "Lance files have per-page encodings; --codec applies to Parquet, Iceberg and Delta"
        } else if !plan.bloom.is_empty() {
            "Lance keeps no Bloom filters in its files: create a scalar index instead of --bloom"
        } else {
            return Ok(());
        };
        return Err(CoreError::InvalidArgument(why.into()));
    }
    Ok(())
}

/// Measured coefficients from stage 2, keyed by column path.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Measured {
    pub gamma: BTreeMap<String, f64>,
    /// EBSF of each sort column in the rewritten sample.
    pub ebsf_sample: BTreeMap<String, SampleEbsf>,
}

/// EBSF of one sort column in the sample, before and after the rewrite.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SampleEbsf {
    pub base: f64,
    pub opt: f64,
    /// Row groups the rewritten sample was written as.
    pub groups: u64,
}

/// A sample measurement carried to the full table: what sorting `units` row
/// groups costs a lookup (`cost`) and the share values of many rows add to
/// it (`excess`).
///
/// A sample written as `G` row groups cannot score below the ideal for `G`
/// units, so its EBSF is not comparable to the table's directly. In a
/// lexicographic sort what it scores above `1/G` is the share the values
/// themselves own, which no number of row groups divides. On a curve the
/// excess is the curve's own inefficiency, a factor on `units^(-1/k)`.
fn carried(m: Option<&SampleEbsf>, k: u32, units: u64) -> (f64, f64) {
    let ideal = |n: u64| (n.max(1) as f64).powf(-1.0 / f64::from(k.max(1)));
    match m {
        None => (ideal(units), 0.0),
        Some(m) if k <= 1 => (ideal(units), (m.opt - ideal(m.groups)).clamp(0.0, 1.0)),
        Some(m) => (ideal(units) * (m.opt / ideal(m.groups)).max(1.0), 0.0),
    }
}

/// A partition after the rewrite.
#[derive(Debug, Clone, Copy)]
struct PartAfter {
    files: u64,
    units: u64,
}

/// DuckDB's own row group size: small enough to skip well.
const DUCKDB_GROUP_ROWS: u64 = 122_880;

/// Rows per row group of a plain Parquet rewrite, whose script (DuckDB)
/// sets them: what the table has today, at least DuckDB's default, and at
/// most `target` or 128 MiB. Merging row groups further would leave a
/// lookup less to skip. `None` where the engine fills row groups by bytes.
fn row_group_rows(s: &Snapshot, data_bytes: f64, target: u64) -> Option<u64> {
    let t = &s.assessment.totals;
    if s.dataset.meta.format != Format::Parquet || t.rows == 0 {
        return None;
    }
    let fit = target.min(128 * MIB) as f64 / (data_bytes / t.rows as f64).max(0.01);
    let today = t.rows / t.units.max(1);
    // DuckDB fills row groups in vectors of 2,048 rows.
    let rows = (fit as u64).min(today.max(DUCKDB_GROUP_ROWS)).max(2048);
    Some(rows.div_ceil(2048) * 2048)
}

/// `data_bytes` rewritten to `target`-byte files: each partition on its own,
/// at least one file (and row group) each. An unpartitioned table is one
/// partition.
fn parts_after<'a>(
    s: &Snapshot,
    parts: &'a BTreeMap<u64, String>,
    data_bytes: f64,
    target: u64,
) -> BTreeMap<&'a str, PartAfter> {
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    for f in s.dataset.files.iter().filter(|f| f.is_live_data()) {
        *by.entry(parts.get(&f.file_id).map_or("", String::as_str))
            .or_default() += f.size_bytes;
    }
    if by.is_empty() {
        by.insert("", 1);
    }
    let total = by.values().sum::<u64>().max(1) as f64;
    let rg_target = row_group_rows(s, data_bytes, target)
        .map_or(target.min(128 * MIB) as f64, |rows| {
            rows as f64 * data_bytes / s.assessment.totals.rows.max(1) as f64
        });
    by.into_iter()
        .map(|(p, b)| {
            let bytes = data_bytes * b as f64 / total;
            let files = ((bytes / target as f64).ceil() as u64).max(1);
            let units = ((bytes / rg_target).ceil() as u64).max(files);
            (p, PartAfter { files, units })
        })
        .collect()
}

/// Whether `other` rises with `lead` today, row group by row group: sorting
/// by `lead` keeps the order `other` has.
fn follows(lead: &[&ChunkRow], other: &[&ChunkRow]) -> bool {
    let of: BTreeMap<(u64, u32), &[u8]> = other
        .iter()
        .filter_map(|c| Some(((c.file_id, c.unit_ordinal), c.min_sort_key.as_deref()?)))
        .collect();
    let mut both: Vec<(&[u8], &[u8])> = lead
        .iter()
        .filter_map(|c| {
            let k = of.get(&(c.file_id, c.unit_ordinal))?;
            Some((c.min_sort_key.as_deref()?, *k))
        })
        .collect();
    both.sort_unstable();
    let pairs = both.len().saturating_sub(1);
    let up = both.windows(2).filter(|w| w[0].1 <= w[1].1).count();
    pairs > 0 && up as f64 >= 0.95 * pairs as f64
}

/// The read shares of column `field` once `plan` is carried out: `after`
/// holds the rewritten partitions, every other one stays as it is.
fn column_after(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: &Prepared<'_>,
    parts: &BTreeMap<u64, String>,
    after: &BTreeMap<&str, PartAfter>,
    c: &ColumnProjection,
) -> Option<layout::ReadShare> {
    let modelled = crate::rules::modelled_files(&s.dataset);
    let of = |field: i32| -> Vec<&ChunkRow> {
        crate::rules::units_of(prep.chunks_of(field).unwrap_or(&[]), &modelled)
    };
    let chunks = of(c.field_id);
    let k = plan.order_by.len() as u32;
    let leads = |c: &ColumnProjection| match (plan.curve, c.sort_position) {
        (_, None) => false,
        (Curve::None, Some(pos)) => pos == 0,
        _ => true,
    };
    let kind = s
        .assessment
        .columns
        .iter()
        .find(|x| x.field_id == c.field_id)
        .map_or(KeyKind::Unsupported, |x| x.key_kind);
    let keeps = !leads(c) && {
        let lead = plan
            .order_by
            .first()
            .and_then(|o| find(&s.assessment.columns, o));
        lead.is_none_or(|l| l.field_id != c.field_id && follows(&of(l.field_id), &chunks))
    };
    let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
    for x in &chunks {
        groups
            .entry(parts.get(&x.file_id).map_or("", String::as_str))
            .or_default()
            .push(*x);
    }
    let groups: Vec<(Vec<&ChunkRow>, layout::After)> = groups
        .into_iter()
        .map(|(p, g)| {
            let to = match after.get(p) {
                None => layout::After::Keep,
                Some(_) if keeps => layout::After::Keep,
                Some(a) if leads(c) => {
                    let k = if plan.curve == Curve::None { 1 } else { k };
                    let m = measured.and_then(|m| m.ebsf_sample.get(&c.path));
                    let (cost, excess) = carried(m, k, a.units);
                    layout::After::Sorted {
                        units: a.units,
                        cost,
                        excess,
                    }
                }
                Some(_) => layout::After::Shuffled,
            };
            (g, to)
        })
        .collect();
    layout::read_share(&groups, layout::known_distinct(&chunks, kind))
}

/// Sets what each ordered or queried column reads after the plan.
fn set_reads(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: &Prepared<'_>,
    parts: &BTreeMap<u64, String>,
    after: &BTreeMap<&str, PartAfter>,
    cols: &mut [ColumnProjection],
) {
    if plan.order_by.is_empty() {
        return;
    }
    for c in cols.iter_mut() {
        if prep.chunks_of(c.field_id).is_none() {
            continue;
        }
        // A secondary ORDER BY column improves within ties of the first:
        // by the factor a sample measured, else not at all.
        let secondary = (plan.curve == Curve::None && c.sort_position.is_some_and(|p| p > 0))
            .then(|| measured?.ebsf_sample.get(&c.path))
            .flatten()
            .filter(|m| m.base > 0.0)
            .map(|m| m.opt / m.base);
        if let Some(f) = secondary {
            c.ebsf_after = c.ebsf_before.map(|e| (e * f).clamp(0.0, 1.0));
            c.intra_ebsf_after = c.intra_ebsf_before.map(|e| (e * f).clamp(0.0, 1.0));
            continue;
        }
        let Some(r) = column_after(s, plan, measured, prep, parts, after, c) else {
            continue;
        };
        c.ebsf_after = Some(r.all);
        c.intra_ebsf_after = c.intra_ebsf_before.map(|_| r.inside);
    }
}

/// Stage 1 (or stage 1 with measured coefficients). A surgical plan is
/// projected on the partitions (or files) it selects.
pub fn project(s: &Snapshot, plan: &SimPlan, measured: Option<&Measured>) -> Result<Projection> {
    project_with(s, plan, measured, None)
}

/// Bytes by codec of the columns written with more than one codec (where
/// footers say); a column of one codec needs no count.
pub(crate) type ByCodec<'a> = BTreeMap<i32, BTreeMap<&'a str, u64>>;

fn by_codec<'a>(
    s: &'a Snapshot,
    wanted: &[i32],
) -> (ByCodec<'a>, BTreeMap<i32, Vec<&'a ChunkRow>>) {
    let mixed: BTreeSet<i32> = s
        .assessment
        .columns
        .iter()
        .filter(|c| c.codecs.len() > 1)
        .map(|c| c.field_id)
        .collect();
    let mut by: ByCodec<'_> = BTreeMap::new();
    let mut chunks: BTreeMap<i32, Vec<&ChunkRow>> =
        wanted.iter().map(|f| (*f, Vec::new())).collect();
    if mixed.is_empty() && wanted.is_empty() {
        return (by, chunks);
    }
    for c in &s.dataset.chunks {
        if let Some(v) = chunks.get_mut(&c.field_id) {
            v.push(c);
        }
        if mixed.contains(&c.field_id)
            && let Some(codec) = c.codec.as_deref()
        {
            *by.entry(c.field_id).or_default().entry(codec).or_default() += c.compressed_bytes;
        }
    }
    (by, chunks)
}

/// What projecting many plans on one snapshot reads from every chunk,
/// read once: the codec bytes of mixed-codec columns, and the chunks of
/// the columns a query filters on.
pub(crate) struct Prepared<'a> {
    codecs: ByCodec<'a>,
    chunks: BTreeMap<i32, Vec<&'a ChunkRow>>,
}

impl<'a> Prepared<'a> {
    /// For `s`, keeping the chunks of `fields`.
    pub(crate) fn new(s: &'a Snapshot, fields: &[i32]) -> Self {
        let (codecs, chunks) = by_codec(s, fields);
        Self { codecs, chunks }
    }

    /// For one plan: the columns it orders and the ones its query and the
    /// table's keys filter on.
    fn for_plan(s: &'a Snapshot, plan: &SimPlan) -> Self {
        let cols = &s.assessment.columns;
        let keys = &s.assessment.keys;
        let mut fields: Vec<i32> = plan
            .order_by
            .iter()
            .chain(plan.query.predicates.iter().map(|p| &p.column))
            .filter_map(|n| find(cols, n).map(|c| c.field_id))
            .chain(keys.keys.iter().chain(&keys.layout).map(|k| k.field_id))
            .collect();
        fields.sort_unstable();
        fields.dedup();
        Self::new(s, &fields)
    }

    /// The chunks of `field`, when kept.
    pub(crate) fn chunks_of(&self, field: i32) -> Option<&[&'a ChunkRow]> {
        self.chunks.get(&field).map(Vec::as_slice)
    }
}

/// [`project`], with the chunks it reads already gathered (`prep` is of
/// `s`).
pub(crate) fn project_with(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: Option<&Prepared<'_>>,
) -> Result<Projection> {
    validate(s, plan)?;
    if s.dataset.meta.format == Format::Lance {
        let mut p = lance::project(s, plan);
        p.assumptions = assumptions(s, &p, None);
        settle(s, &mut p);
        return Ok(p);
    }
    let original = plan;
    // A rewrite without a sort column writes rows in whatever order the
    // engine packs them, which loses the order the data has: it sorts by
    // the first query key instead, else by the column the data is written
    // by.
    let keyed;
    let plan = match default_order(s, plan) {
        Some(k) => {
            keyed = SimPlan {
                order_by: vec![k],
                ..plan.clone()
            };
            &keyed
        }
        None => plan,
    };
    let own;
    let prep = match prep {
        Some(p) => p,
        None => {
            own = Prepared::for_plan(s, plan);
            &own
        }
    };
    let mut p = project_plan(s, plan, measured, prep)?;
    if let Some(k) = default_order(s, original) {
        p.notes.push(if s.assessment.keys.is_empty() {
            format!(
                "no --order-by: `{k}` is the order the data is written in, and the rewrite keeps it; whether queries filter on it is not known (--key says so)"
            )
        } else {
            format!(
                "no --order-by: sorted by the query key `{k}`, so the rewrite keeps the order queries filter on"
            )
        });
    }
    settle(s, &mut p);
    Ok(p)
}

/// The one payback there is: the bytes the rewrite reads and writes over
/// the bytes each query saves, both whole rows as the funnel counts them.
fn settle(s: &Snapshot, p: &mut Projection) {
    let Some(f) = &p.funnel else {
        p.payback_note = Some("no column has bounds a query could prune by".into());
        return;
    };
    let (before, after) = (f.read_before(), f.read_after());
    p.scan_bytes_before = Some(before);
    p.scan_bytes_after = Some(after);
    let what = describe(&f.query, &f.column);
    let known = !p.plan.order_by.is_empty()
        || !f.query.predicates.is_empty()
        || !s.assessment.keys.is_empty()
        || !s.dataset.indices.is_empty();
    if !known {
        p.payback_note = Some(
            "no query is known, so there is nothing to pay back: name one (--query) or a column queries filter on (--key)".into(),
        );
        return;
    }
    p.payback_queries = payback(p.rewrite_bytes, before, after);
    if p.payback_queries.is_none() {
        p.payback_note = Some(format!(
            "{what} reads {} now and {} after: the rewrite does not pay back for it",
            mib(before),
            mib(after)
        ));
    }
}

/// Queries until `rewrite` bytes are saved, when a query saves enough to
/// count ([`MIN_SAVING`]).
pub fn payback(rewrite: u64, before: u64, after: u64) -> Option<u64> {
    let saved = before.saturating_sub(after);
    (saved > 0 && saved as f64 >= MIN_SAVING * before as f64).then(|| rewrite.div_ceil(saved))
}

/// The query in words, on `column` when it names none.
fn describe(q: &QueryShape, column: &str) -> String {
    let one = |c: &str, op: QueryOp, pct: u32| match op {
        QueryOp::Point => format!("a lookup on `{c}`"),
        QueryOp::Range => format!("a {pct}% range on `{c}`"),
    };
    let mut s = if q.predicates.is_empty() {
        one(column, q.op, q.range_pct)
    } else {
        q.predicates
            .iter()
            .map(|p| one(&p.column, p.op, p.range_pct))
            .collect::<Vec<_>>()
            .join(" with ")
    };
    if q.partition_filter {
        s.push_str(" in one partition");
    }
    s
}

pub(crate) fn mib(b: u64) -> String {
    if b < MIB {
        format!("{:.1} KiB", b as f64 / 1024.0)
    } else {
        format!("{:.1} MiB", b as f64 / MIB as f64)
    }
}

/// The column a plan without a sort column sorts by: the first query key,
/// else the column the data is written by (none for Lance, whose compaction
/// keeps row order, or when neither is known).
pub fn default_order(s: &Snapshot, plan: &SimPlan) -> Option<String> {
    if !plan.order_by.is_empty() || s.dataset.meta.format == Format::Lance {
        return None;
    }
    let keys = &s.assessment.keys;
    let k = keys.keys.first().or(keys.layout.as_ref())?;
    s.assessment
        .columns
        .iter()
        .any(|c| c.field_id == k.field_id && !matches!(c.key_kind, KeyKind::Unsupported))
        .then(|| k.path.clone())
}

fn project_plan(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: &Prepared<'_>,
) -> Result<Projection> {
    let sg = match plan.rewrite {
        Rewrite::Full => None,
        Rewrite::Dirty => {
            let sg = surgical::surgical(s, plan);
            if sg.file_ids.is_empty() {
                return Err(CoreError::InvalidArgument(
                    "no partition or file has a finding to fix: nothing to rewrite surgically (order counts only on query keys: --key names one)"
                        .into(),
                ));
            }
            Some(sg)
        }
    };
    // A selection no statement can name is rewritten with everything else:
    // the projection says what the script does.
    if let Some(sg) = &sg
        && let Some(why) = scripts::unnameable(s, sg)
    {
        let full = SimPlan {
            rewrite: Rewrite::Full,
            ..effective_plan(plan, Some(sg))
        };
        let mut p = project_plan(s, &full, measured, prep)?;
        p.notes.push(format!(
            "projected as a full rewrite, which is what the script does: {why}"
        ));
        return Ok(p);
    }
    let Some(mut sg) = sg else {
        let mut p = project_layout(s, plan, measured, prep)?;
        p.funnel = funnel::funnel_with(s, &p, plan, Some(prep));
        note_skew(s, &mut p, prep);
        p.assumptions = assumptions(s, &p, measured);
        return Ok(p);
    };
    let plan = &effective_plan(plan, Some(&sg));
    // The automatic sort column may be one the caller did not gather.
    let own;
    let prep = if plan
        .order_by
        .iter()
        .filter_map(|o| find(&s.assessment.columns, o))
        .any(|c| prep.chunks_of(c.field_id).is_none())
    {
        own = Prepared::for_plan(s, plan);
        &own
    } else {
        prep
    };
    let part = crate::scope::subset(s, &sg.file_ids);
    let rewritten = project_layout(&part, plan, measured, &Prepared::for_plan(&part, plan))?;
    sg.files_after = rewritten.after.files;
    let mut p = compose(s, &part, rewritten, plan, measured, prep)?;
    if let Some(c) = sg.auto_order_by.first() {
        p.notes.push(format!(
            "no --order-by: the selected partitions are sorted by `{c}`, the column most out of order in them"
        ));
    }
    let of = format!(
        "surgical rewrite: {} {} ({} files, {:.1}% of the bytes)",
        sg.selected.len(),
        if sg.partitioned {
            "partitions"
        } else {
            "groups of dirty files"
        },
        sg.selected_files,
        sg.share * 100.0,
    );
    let saved_ratio = (sg.overlap_removed, sg.deleted_rows_removed);
    p.surgical = Some(sg);
    p.funnel = funnel::funnel_with(s, &p, plan, Some(prep));
    // What the selection removes, said only where the projection shows it:
    // no "excess scan removed" next to reads that stay.
    let mut gains = Vec::new();
    let saves = p
        .funnel
        .as_ref()
        .is_some_and(|f| payback(1, f.read_before(), f.read_after()).is_some());
    if saves && saved_ratio.0 > 0.0 {
        gains.push(format!("{:.0}% of the excess scan", saved_ratio.0 * 100.0));
    }
    if saved_ratio.1 > 0.0 {
        gains.push(format!("{:.0}% of the deleted rows", saved_ratio.1 * 100.0));
    }
    p.notes.push(if gains.is_empty() {
        of
    } else {
        format!("{of} remove {}", gains.join(" and "))
    });
    note_skew(s, &mut p, prep);
    p.assumptions = assumptions(s, &p, measured);
    Ok(p)
}

/// Says that skew is unknown where the projection leans on a column whose
/// statistics hold no count of distinct values and no sample was read.
fn note_skew(s: &Snapshot, p: &mut Projection, prep: &Prepared<'_>) {
    if p.basis == Basis::Measured || p.after.units < 2 {
        return;
    }
    let unknown = p.columns.iter().any(|c| {
        (c.bloom || c.sort_position == Some(0))
            && prep.chunks_of(c.field_id).is_none_or(|v| {
                let kind = s
                    .assessment
                    .columns
                    .iter()
                    .find(|x| x.field_id == c.field_id)
                    .map_or(KeyKind::Unsupported, |x| x.key_kind);
                layout::known_distinct(v, kind).is_none()
            })
    });
    if unknown {
        p.notes.push(SKEW_NOTE.into());
    }
}

/// The plan a projection and its scripts follow: a surgical selection's
/// automatic sort column fills an empty `order_by`.
pub fn effective_plan(plan: &SimPlan, sg: Option<&Surgical>) -> SimPlan {
    let mut p = plan.clone();
    if p.order_by.is_empty()
        && let Some(sg) = sg
    {
        p.order_by = sg.auto_order_by.clone();
    }
    p
}

/// A surgical projection over the whole table: the untouched files as they
/// are, plus the rewritten selection (`rewritten`, projected on `part`).
/// Rewrite bytes and freed bytes are the selection's alone.
fn compose(
    s: &Snapshot,
    part: &Snapshot,
    rewritten: Projection,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: &Prepared<'_>,
) -> Result<Projection> {
    let whole = project_layout(s, plan, measured, prep)?;
    let (b, pb, pa) = (&whole.before, &rewritten.before, &rewritten.after);
    let keep = |w: u64, x: u64, y: u64| w.saturating_sub(x) + y;
    let after = Layout {
        files: keep(b.files, pb.files, pa.files),
        units: keep(b.units, pb.units, pa.units),
        data_bytes: keep(b.data_bytes, pb.data_bytes, pa.data_bytes),
        metadata_bytes: keep(b.metadata_bytes, pb.metadata_bytes, pa.metadata_bytes),
        footer_requests: keep(b.footer_requests, pb.footer_requests, pa.footer_requests),
    };
    let mut columns = whole
        .columns
        .iter()
        .map(|w| {
            let Some(x) = rewritten.columns.iter().find(|x| x.field_id == w.field_id) else {
                let mut unchanged = w.clone();
                unchanged.bytes_after = w.bytes_before;
                unchanged.gamma = 1.0;
                unchanged.ebsf_after = w.ebsf_before;
                unchanged.intra_ebsf_after = w.intra_ebsf_before;
                return unchanged;
            };
            let mut c = w.clone();
            c.bytes_after = keep(w.bytes_before, x.bytes_before, x.bytes_after);
            c.gamma = if c.bytes_before > 0 {
                c.bytes_after as f64 / c.bytes_before as f64
            } else {
                1.0
            };
            c.ebsf_after = w.ebsf_before;
            c.intra_ebsf_after = w.intra_ebsf_before;
            c
        })
        .collect::<Vec<_>>();
    // The selected partitions rewritten, the others left as they are.
    let parts = crate::rules::file_partitions(&s.dataset);
    let target = plan.target_file_mb.max(1) * MIB;
    let after_parts = parts_after(part, &parts, pa.data_bytes as f64, target);
    set_reads(s, plan, measured, prep, &parts, &after_parts, &mut columns);
    // What maintenance frees: the selection's deletes and dead bytes, and
    // the table's orphans and history (snapshot expiry and orphan cleanup
    // run table-wide).
    let freed = Freed {
        orphan_bytes: whole.freed.orphan_bytes,
        historical_bytes: whole.freed.historical_bytes,
        ..rewritten.freed.clone()
    };
    let freed = Freed {
        total_bytes: freed.dead_column_bytes
            + freed.deleted_row_bytes
            + freed.delete_file_bytes
            + freed.orphan_bytes
            + freed.historical_bytes,
        ..freed
    };
    let mut notes = rewritten.notes.clone();
    notes.retain(|n| n != SINGLE_UNIT_NOTE && n != SINGLE_UNIT_PARTITIONS_NOTE);
    Ok(Projection {
        before: whole.before,
        after,
        columns,
        freed,
        notes,
        ..rewritten
    })
}

fn project_layout(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    prep: &Prepared<'_>,
) -> Result<Projection> {
    let ds = &s.dataset;
    let t = &s.assessment.totals;
    let target = plan.target_file_mb.max(1) * MIB;
    let mut notes = Vec::new();

    let data: Vec<&crate::model::FileRow> = ds.files.iter().filter(|f| f.is_live_data()).collect();
    let meta_before: u64 = data.iter().filter_map(|f| f.meta_bytes).sum();
    let meta_files: u64 = data.iter().filter(|f| f.meta_bytes.is_some()).count() as u64;
    let before = Layout {
        files: data.len() as u64,
        units: t.units,
        data_bytes: t.active_data_bytes,
        metadata_bytes: meta_before,
        footer_requests: data.len() as u64,
    };

    // Rows removed by materialising deletes.
    let deleted: u64 = ds.fragments.iter().map(|f| f.deleted_rows).sum();
    let keep = if t.rows > 0 {
        1.0 - (deleted as f64 / t.rows as f64).min(1.0)
    } else {
        1.0
    };

    let sort_ids: Vec<i32> = plan
        .order_by
        .iter()
        .filter_map(|o| find(&s.assessment.columns, o).map(|c| c.field_id))
        .collect();
    let bloom_ids: Vec<i32> = plan
        .bloom
        .iter()
        .filter_map(|o| find(&s.assessment.columns, o).map(|c| c.field_id))
        .collect();
    // Each column's bytes by codec (where footers say), so a rewrite to
    // ZSTD shrinks only what is uncompressed today.
    let by_codec = &prep.codecs;
    let mut cols = Vec::new();
    let mut after_bytes_total = 0f64;
    let extra_total: u64 = ds.fields.iter().map(|f| f.extra_bytes).sum();
    let accounted_chunks = t.chunk_bytes.saturating_add(extra_total);
    let chunk_total = accounted_chunks.max(1) as f64;
    let non_chunk = t.active_data_bytes.saturating_sub(accounted_chunks) as f64;
    for c in &s.assessment.columns {
        if c.is_dead || c.is_system_lineage {
            continue;
        }
        let gamma = match measured.and_then(|m| m.gamma.get(&c.path)) {
            Some(g) => *g,
            None => {
                let factor = |current: &str| match &plan.codec {
                    Some(k) => codec_factor(&k.name) / codec_factor(current),
                    // Without --codec the scripts write ZSTD: uncompressed
                    // bytes shrink, compressed ones are left as they are.
                    None if current == "UNCOMPRESSED" => {
                        codec_factor("ZSTD") / codec_factor(current)
                    }
                    None => 1.0,
                };
                match by_codec.get(&c.field_id) {
                    Some(m) if !m.is_empty() => {
                        let total: u64 = m.values().sum();
                        m.iter()
                            .map(|(codec, b)| factor(codec) * *b as f64)
                            .sum::<f64>()
                            / total.max(1) as f64
                    }
                    _ => factor(c.codecs.first().map(String::as_str).unwrap_or("ZSTD")),
                }
            }
        };
        let bytes_after = (c.compressed_bytes as f64 * gamma * keep).round();
        after_bytes_total += bytes_after;
        cols.push(ColumnProjection {
            field_id: c.field_id,
            path: c.path.clone(),
            bytes_before: c.compressed_bytes,
            bytes_after: bytes_after as u64,
            gamma,
            ebsf_before: c.overlap.ebsf,
            ebsf_after: c.overlap.ebsf,
            sort_position: sort_ids.iter().position(|id| *id == c.field_id),
            bloom: bloom_ids.contains(&c.field_id),
            intra_ebsf_before: c.intra.as_ref().and_then(|p| p.ebsf),
            intra_ebsf_after: c.intra.as_ref().and_then(|p| p.ebsf),
        });
    }
    // Footers, page indexes and other non-chunk bytes scale with the file count.
    let after_data =
        after_bytes_total + non_chunk * keep * (after_bytes_total / chunk_total).min(1.0);
    // A rewrite writes each partition on its own.
    let parts = crate::rules::file_partitions(ds);
    let after_parts = parts_after(s, &parts, after_data, target);
    let (files_after, units_after) = after_parts
        .values()
        .fold((0, 0), |(f, u), p| (f + p.files, u + p.units));
    let meta_after = meta_before
        .checked_div(meta_files)
        .map(|per| per * files_after)
        .unwrap_or(0);

    set_reads(s, plan, measured, prep, &parts, &after_parts, &mut cols);
    let k = plan.order_by.len();
    if plan.curve == Curve::None && k > 1 {
        notes.push(
            "secondary ORDER BY columns are assumed to order nothing on their own (conservative)"
                .into(),
        );
    }
    for c in &cols {
        if let (Some(b), Some(a)) = (c.ebsf_before, c.ebsf_after)
            && c.sort_position != Some(0)
            && a > b + 0.05
        {
            notes.push(format!(
                "`{}` loses the order it has today: a lookup on it goes from {:.0}% to {:.0}% of the data",
                c.path,
                b * 100.0,
                a * 100.0
            ));
        }
    }
    if k > 0 && after_parts.values().all(|p| p.units == 1) {
        notes.push(
            if after_parts.len() == 1 {
                SINGLE_UNIT_NOTE
            } else {
                SINGLE_UNIT_PARTITIONS_NOTE
            }
            .into(),
        );
    }

    let freed = Freed {
        dead_column_bytes: t.dead_column_bytes,
        deleted_row_bytes: ((t.active_data_bytes.saturating_sub(t.dead_column_bytes)) as f64
            * (1.0 - keep)) as u64,
        delete_file_bytes: t.delete_bytes,
        orphan_bytes: t.orphan_bytes,
        historical_bytes: t.historical_bytes,
        total_bytes: 0,
    };
    let freed = Freed {
        total_bytes: freed.dead_column_bytes
            + freed.deleted_row_bytes
            + freed.delete_file_bytes
            + freed.orphan_bytes
            + freed.historical_bytes,
        ..freed
    };
    let after = Layout {
        files: files_after,
        units: units_after,
        data_bytes: after_data.round() as u64,
        metadata_bytes: meta_after,
        footer_requests: files_after,
    };

    Ok(Projection {
        plan: plan.clone(),
        basis: if measured.is_some() {
            Basis::Measured
        } else {
            Basis::Estimated
        },
        before: before.clone(),
        after: after.clone(),
        freed,
        columns: cols,
        rewrite_bytes: before.data_bytes + after.data_bytes,
        scan_bytes_before: None,
        scan_bytes_after: None,
        payback_queries: None,
        payback_note: None,
        notes,
        surgical: None,
        funnel: None,
        assumptions: Vec::new(),
    })
}

/// One predicted number next to what the next snapshot shows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checked {
    pub predicted: f64,
    pub actual: f64,
    /// `(actual − predicted) / predicted` (`None` when nothing was predicted).
    #[serde(with = "crate::metrics::fixed6::opt")]
    pub error: Option<f64>,
    /// `error` is `actual − predicted` in points of a share, not relative.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_points: bool,
}

impl Checked {
    fn of(predicted: f64, actual: f64) -> Self {
        Checked {
            predicted,
            actual,
            in_points: false,
            error: (predicted.abs() > f64::EPSILON).then(|| (actual - predicted) / predicted),
        }
    }
}

/// A projection held against the snapshot taken after the rewrite: did
/// the maintenance do what the plan said? Works whoever ran it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionCheck {
    pub files: Checked,
    pub data_bytes: Checked,
    /// The share of data a query on the first sort column reads (inside
    /// partitions when there are two or more).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_read: Option<Checked>,
    /// The sort column `key_read` is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Every number within ±25% of the prediction.
    pub within: bool,
}

/// Bound for [`PredictionCheck::within`].
pub const CHECK_TOLERANCE: f64 = 0.25;

/// Holds `p` (projected on the snapshot before) against `after`.
pub fn check(p: &Projection, after: &Snapshot) -> PredictionCheck {
    let t = &after.assessment.totals;
    let files = Checked::of(p.after.files as f64, t.active_data_files as f64);
    let data_bytes = Checked::of(p.after.data_bytes as f64, t.active_data_bytes as f64);
    let lead = p.columns.iter().find(|c| c.sort_position == Some(0));
    let key_read = lead.and_then(|c| {
        let now = after.assessment.columns.iter().find(|x| x.path == c.path)?;
        match (c.intra_ebsf_after, now.intra.as_ref().and_then(|i| i.ebsf)) {
            (Some(pred), Some(act)) => Some(Checked::of(pred, act)),
            _ => Some(Checked::of(c.ebsf_after?, now.overlap.ebsf?)),
        }
    });
    let ok = |c: &Checked| match c.error {
        Some(e) => e.abs() <= CHECK_TOLERANCE,
        None => c.actual.abs() <= f64::EPSILON,
    };
    // A read share is judged and shown in points: within 2 points, or
    // within 25% of the prediction (0.01 → 0.02 doubles but is fine;
    // 0.008 → 0.042 is not).
    let key_read = key_read.map(|c| Checked {
        error: Some(c.actual - c.predicted),
        in_points: true,
        ..c
    });
    let key_ok = key_read.as_ref().is_none_or(|c| {
        let d = (c.actual - c.predicted).abs();
        d <= 0.02 || (c.predicted > 0.0 && d / c.predicted <= CHECK_TOLERANCE)
    });
    PredictionCheck {
        within: ok(&files) && ok(&data_bytes) && key_ok,
        files,
        data_bytes,
        key: lead.map(|c| c.path.clone()),
        key_read,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn curves_parse_every_spelling_and_print_the_cli_one() {
        for s in ["zorder", "z-order", "z_order", "Z_ORDER"] {
            assert_eq!(s.parse::<Curve>().unwrap(), Curve::ZOrder, "{s}");
        }
        // What the plan serializes to parses back.
        let json = serde_json::to_value(Curve::ZOrder).unwrap();
        assert_eq!(
            json.as_str().unwrap().parse::<Curve>().unwrap(),
            Curve::ZOrder
        );
        assert_eq!(Curve::ZOrder.to_string(), "zorder");
        assert_eq!(
            Curve::Hilbert.to_string().parse::<Curve>().unwrap(),
            Curve::Hilbert
        );
    }

    #[test]
    fn small_samples_do_not_floor_large_tables() {
        let m = |opt: f64, groups: u64| SampleEbsf {
            base: 1.0,
            opt,
            groups,
        };
        // A perfectly sorted 2-group sample scores 0.5; a 1000-unit table
        // still reaches 1/1000, not 0.5.
        assert_eq!(carried(Some(&m(0.5, 2)), 1, 1000), (0.001, 0.0));
        assert_eq!(carried(Some(&m(0.25, 4)), 1, 1000), (0.001, 0.0));
        // What a sort cannot remove is the share the values own: a constant
        // column reads everything however many row groups there are.
        assert_eq!(carried(Some(&m(1.0, 4)), 1, 1000), (0.001, 0.75));
        // Curves: the ideal is units^(-1/k), the sample's excess a factor.
        let (cost, excess) = carried(Some(&m(0.6, 4)), 2, 10_000);
        assert!((cost - 0.012).abs() < 1e-12 && excess == 0.0, "{cost}");
    }

    #[test]
    fn parse_plan_parts() {
        let c: CodecSpec = "zstd:3".parse().unwrap();
        assert_eq!(
            c,
            CodecSpec {
                name: "ZSTD".into(),
                level: Some(3)
            }
        );
        assert_eq!(c.to_string(), "ZSTD(3)");
        assert_eq!("ZSTD(9)".parse::<CodecSpec>().unwrap().level, Some(9));
        assert_eq!("lz4".parse::<CodecSpec>().unwrap().name, "LZ4_RAW");
        assert!("lzma".parse::<CodecSpec>().is_err());
        assert_eq!("z-order".parse::<Curve>().unwrap(), Curve::ZOrder);
        assert!("peano".parse::<Curve>().is_err());
    }
}
