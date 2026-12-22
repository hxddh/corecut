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
pub mod sample;
pub mod scripts;
pub mod surgical;

const MIB: u64 = 1 << 20;

/// Why a one-row-group layout scores EBSF 1.000 whatever its order.
pub const SINGLE_UNIT_NOTE: &str = "the target layout is a single row group: every lookup reads it, so EBSF is 1.000 whatever the order; sorting pays off once the table spans several row groups";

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
    /// EBSF inside partitions (row-weighted), on a partitioned table.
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
    /// Expected bytes scanned by an equality predicate on the first sort column.
    pub scan_bytes_before: Option<u64>,
    pub scan_bytes_after: Option<u64>,
    /// Queries until the rewrite pays for itself (spec §5.4).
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
                "`{c}` sorted: each row group holds a disjoint key range (EBSF → 1/row groups)"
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
        if f.notes.iter().any(|n| n.contains("page granularity")) {
            out.push(a(
                "lance_page_rows",
                format!(
                    "a Lance scalar index reads {} rows a page",
                    funnel::LANCE_PAGE_ROWS as u64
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
    if s.dataset.meta.format == Format::Lance && plan.codec.is_some() {
        return Err(CoreError::InvalidArgument(
            "Lance files have per-page encodings; --codec applies to Parquet and Iceberg".into(),
        ));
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

/// Project a sample measurement onto the full table.
///
/// A sample written as `G` row groups cannot score below the ideal for `G`
/// units (`G^(-1/k)`), however well it sorts, so its EBSF is not comparable to
/// the table's `units` directly. The sample's excess over its own ideal
/// (`eta >= 1`, from duplicate keys straddling groups or a weak curve) is what
/// carries over: the table reaches `eta` times its own ideal.
pub fn project_sampled_ebsf(m: &SampleEbsf, leading: bool, k: u32, units: u64, before: f64) -> f64 {
    let units = units.max(1) as f64;
    let groups = m.groups.max(1) as f64;
    let before = before.clamp(0.0, 1.0);
    if !leading {
        // A secondary ORDER BY column only improves within ties of the first.
        let f = if m.base > 0.0 { m.opt / m.base } else { 1.0 };
        return (before * f).clamp(1.0 / units, before.max(1.0 / units));
    }
    let k = f64::from(k.max(1));
    let eta = (m.opt / groups.powf(-1.0 / k)).max(1.0);
    (units.powf(-1.0 / k) * eta).clamp(1.0 / units, before.max(1.0 / units))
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
    let original = plan;
    // A rewrite without a sort column writes rows in whatever order the
    // engine packs them, which loses the order queries rely on: it sorts
    // by the first query key instead (Parquet and Iceberg).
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
    let mut p = project_plan(s, plan, measured, prep)?;
    if let Some(k) = default_order(s, original) {
        p.notes.push(format!(
            "no --order-by: sorted by the query key `{k}`, so the rewrite keeps the order queries filter on"
        ));
    }
    Ok(p)
}

/// The query key a plan without a sort column sorts by (none for Lance,
/// whose compaction does not sort, or when no key is known).
pub fn default_order(s: &Snapshot, plan: &SimPlan) -> Option<String> {
    if !plan.order_by.is_empty() || s.dataset.meta.format == Format::Lance {
        return None;
    }
    let k = s.assessment.keys.keys.first()?;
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
    prep: Option<&Prepared<'_>>,
) -> Result<Projection> {
    match plan.rewrite {
        Rewrite::Full => {
            let mut p = project_layout(s, plan, measured, prep.map(|x| &x.codecs))?;
            p.funnel = funnel::funnel_with(s, &p, plan, prep);
            p.assumptions = assumptions(s, &p, measured);
            Ok(p)
        }
        Rewrite::Dirty => {
            let mut sg = surgical::surgical(s, plan);
            if sg.file_ids.is_empty() {
                return Err(CoreError::InvalidArgument(
                    "no partition or file has a finding to fix: nothing to rewrite surgically"
                        .into(),
                ));
            }
            let plan = &effective_plan(plan, Some(&sg));
            let part = crate::scope::subset(s, &sg.file_ids);
            let rewritten = project_layout(&part, plan, measured, None)?;
            sg.files_after = rewritten.after.files;
            let mut p = compose(s, &part, rewritten, plan, measured, prep.map(|x| &x.codecs))?;
            if let Some(c) = sg.auto_order_by.first() {
                p.notes.push(format!(
                    "no --order-by: the selected partitions are sorted by `{c}`, the column most out of order in them"
                ));
            }
            // What the selection removes, said only where the projection
            // shows it: no "excess scan removed" next to reads that stay.
            let mut gains = Vec::new();
            if p.payback_queries.is_some() && sg.overlap_removed > 0.0 {
                gains.push(format!(
                    "{:.0}% of the excess scan",
                    sg.overlap_removed * 100.0
                ));
            }
            if sg.deleted_rows_removed > 0.0 {
                gains.push(format!(
                    "{:.0}% of the deleted rows",
                    sg.deleted_rows_removed * 100.0
                ));
            }
            p.notes.push(format!(
                "surgical rewrite: {} {} ({} files, {:.1}% of the bytes){}",
                sg.selected.len(),
                if sg.partitioned {
                    "partitions"
                } else {
                    "groups of dirty files"
                },
                sg.selected_files,
                sg.share * 100.0,
                if gains.is_empty() {
                    String::new()
                } else {
                    format!(" remove {}", gains.join(" and "))
                }
            ));
            p.surgical = Some(sg);
            p.funnel = funnel::funnel_with(s, &p, plan, prep);
            p.assumptions = assumptions(s, &p, measured);
            Ok(p)
        }
    }
}

/// Each partition's share of the active data bytes (empty without
/// partitions).
fn partition_shares(s: &Snapshot) -> Vec<f64> {
    let parts = crate::rules::file_partitions(&s.dataset);
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    for f in s.dataset.files.iter().filter(|f| f.is_live_data()) {
        *by.entry(parts.get(&f.file_id).map_or("", String::as_str))
            .or_default() += f.size_bytes;
    }
    let total: u64 = by.values().sum();
    if by.len() < 2 || total == 0 {
        return Vec::new();
    }
    by.values().map(|b| *b as f64 / total as f64).collect()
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
    codecs: Option<&ByCodec<'_>>,
) -> Result<Projection> {
    let whole = project_layout(s, plan, measured, codecs)?;
    let (b, pb, pa) = (&whole.before, &rewritten.before, &rewritten.after);
    let keep = |w: u64, x: u64, y: u64| w.saturating_sub(x) + y;
    let after = Layout {
        files: keep(b.files, pb.files, pa.files),
        units: keep(b.units, pb.units, pa.units),
        data_bytes: keep(b.data_bytes, pb.data_bytes, pa.data_bytes),
        metadata_bytes: keep(b.metadata_bytes, pb.metadata_bytes, pa.metadata_bytes),
        footer_requests: keep(b.footer_requests, pb.footer_requests, pa.footer_requests),
    };
    // Share of the table's rows rewritten: the weight of the selection in
    // a row-weighted EBSF.
    let rows = s.assessment.totals.rows;
    let r = if rows > 0 {
        (part.assessment.totals.rows as f64 / rows as f64).min(1.0)
    } else {
        pb.data_bytes as f64 / b.data_bytes.max(1) as f64
    };
    let columns = whole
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
            // The selection's own EBSF inside its partitions, before and after.
            let sel = |intra: Option<f64>, global: Option<f64>| intra.or(global);
            let (sb, sa) = (
                sel(x.intra_ebsf_before, x.ebsf_before),
                sel(x.intra_ebsf_after, x.ebsf_after),
            );
            match (w.intra_ebsf_before, sb, sa) {
                (Some(ib), Some(sb), Some(sa)) => {
                    let ia = (ib + r * (sa - sb)).clamp(0.0, ib);
                    c.intra_ebsf_after = Some(ia);
                    c.ebsf_after = w.ebsf_before.map(|g| {
                        if ib > 0.0 {
                            (g * ia / ib).clamp(0.0, g)
                        } else {
                            g
                        }
                    });
                }
                (None, Some(sb), Some(sa)) => {
                    c.ebsf_after = w.ebsf_before.map(|g| (g + r * (sa - sb)).clamp(0.0, g));
                }
                _ => c.ebsf_after = w.ebsf_before,
            }
            c
        })
        .collect::<Vec<_>>();
    let lead = columns.iter().find(|c| c.sort_position == Some(0));
    let (scan_before, scan_after, payback, note) = match lead {
        None => (
            None,
            None,
            None,
            Some("no --order-by column: scans do not change".to_string()),
        ),
        Some(c) => {
            let sb = c.ebsf_before.unwrap_or(1.0) * c.bytes_before as f64 + b.metadata_bytes as f64;
            let sa =
                c.ebsf_after.unwrap_or(1.0) * c.bytes_after as f64 + after.metadata_bytes as f64;
            let (fb, fa) = match (c.intra_ebsf_before, c.intra_ebsf_after) {
                (Some(b), Some(a)) => (b, a),
                _ => (c.ebsf_before.unwrap_or(1.0), c.ebsf_after.unwrap_or(1.0)),
            };
            if fa > 0.9 * fb {
                (
                    Some(sb as u64),
                    Some(sa as u64),
                    None,
                    Some(format!(
                        "sorting by `{}` does not reduce what a query on it reads (the target layout leaves {:.0}% of it to read)",
                        c.path,
                        fa * 100.0
                    )),
                )
            } else if sb <= sa {
                (
                    Some(sb as u64),
                    Some(sa as u64),
                    None,
                    Some("the target layout scans no fewer bytes".into()),
                )
            } else {
                let q = (rewritten.rewrite_bytes as f64 / (sb - sa).max(1.0)).ceil() as u64;
                (Some(sb as u64), Some(sa as u64), Some(q), None)
            }
        }
    };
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
    if after.units > 1 {
        notes.retain(|n| n != SINGLE_UNIT_NOTE);
    }
    Ok(Projection {
        before: whole.before,
        after,
        columns,
        freed,
        notes,
        scan_bytes_before: scan_before,
        scan_bytes_after: scan_after,
        payback_queries: payback,
        payback_note: note,
        ..rewritten
    })
}

fn project_layout(
    s: &Snapshot,
    plan: &SimPlan,
    measured: Option<&Measured>,
    codecs: Option<&ByCodec<'_>>,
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
        units: if ds.meta.format == Format::Lance {
            ds.fragments.len() as u64
        } else {
            t.units
        },
        data_bytes: t.active_data_bytes,
        metadata_bytes: meta_before,
        footer_requests: data.len() as u64,
    };

    // Rows removed by materialising deletes.
    let deleted: u64 = ds.fragments.iter().map(|f| f.deleted_rows).sum();
    let stored = crate::rules::stored_rows(ds);
    let keep = if stored > 0 {
        1.0 - (deleted as f64 / stored as f64).min(1.0)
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
    let counted;
    let by_codec = match codecs {
        Some(c) => c,
        None => {
            counted = by_codec(s, &[]).0;
            &counted
        }
    };
    let mut cols = Vec::new();
    let mut after_bytes_total = 0f64;
    let extra_total: u64 = ds.fields.iter().map(|f| f.extra_bytes).sum();
    let accounted_chunks = t.chunk_bytes.saturating_add(extra_total);
    let chunk_total = accounted_chunks.max(1) as f64;
    let non_chunk = t.active_data_bytes.saturating_sub(accounted_chunks) as f64;
    for c in &s.assessment.columns {
        if c.is_dead || (c.is_system_lineage && ds.meta.format != Format::Lance) {
            continue;
        }
        let gamma = match measured.and_then(|m| m.gamma.get(&c.path)) {
            Some(g) => *g,
            None => {
                let factor = |current: &str| match &plan.codec {
                    Some(k) => codec_factor(&k.name) / codec_factor(current),
                    // Without --codec the scripts write ZSTD: uncompressed
                    // bytes shrink, compressed ones are left as they are.
                    None if current == "UNCOMPRESSED" && ds.meta.format != Format::Lance => {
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
    let rg_target = target.min(128 * MIB) as f64;
    // A rewrite writes each partition on its own: at least one file (and
    // row group) per partition, each partition's bytes over the target.
    let shares = partition_shares(s);
    let (files_after, units_after) = if shares.len() >= 2 {
        shares.iter().fold((0u64, 0u64), |(f, u), share| {
            let b = after_data * share;
            let pf = ((b / target as f64).ceil() as u64).max(1);
            (f + pf, u + ((b / rg_target).ceil() as u64).max(pf))
        })
    } else {
        let f = ((after_data / target as f64).ceil() as u64).max(1);
        (f, ((after_data / rg_target).ceil() as u64).max(f))
    };
    let meta_after = meta_before
        .checked_div(meta_files)
        .map(|per| per * files_after)
        .unwrap_or(0);

    // Sort effect: the leading column reaches ~1/N'; curves share it across k columns.
    let k = plan.order_by.len();
    let partitions = s
        .assessment
        .columns
        .iter()
        .find_map(|c| c.intra.as_ref().map(|p| p.partitions));
    for c in &mut cols {
        let Some(pos) = c.sort_position else { continue };
        let ideal = match plan.curve {
            Curve::None if pos == 0 => 1.0 / units_after as f64,
            Curve::None => c.ebsf_before.unwrap_or(1.0),
            _ => (units_after as f64).powf(-1.0 / k as f64),
        };
        let projected = match measured.and_then(|m| m.ebsf_sample.get(&c.path)) {
            Some(m) => {
                let (leading, kk) = match plan.curve {
                    Curve::None => (pos == 0, 1),
                    _ => (true, k as u32),
                };
                project_sampled_ebsf(m, leading, kk, units_after, c.ebsf_before.unwrap_or(1.0))
            }
            None => ideal,
        };
        c.ebsf_after = Some(projected.min(c.ebsf_before.unwrap_or(1.0)).clamp(0.0, 1.0));
        // Inside partitions each one holds ~units/partitions units after the
        // rewrite.
        if let (Some(ib), Some(n)) = (c.intra_ebsf_before, partitions) {
            let per = (units_after as f64 / n as f64).max(1.0);
            let per_units = per.round().max(1.0) as u64;
            let ideal = match plan.curve {
                Curve::None if pos == 0 => 1.0 / per,
                Curve::None => ib,
                _ => per.powf(-1.0 / k as f64),
            };
            let projected = match measured.and_then(|m| m.ebsf_sample.get(&c.path)) {
                Some(m) => {
                    let (leading, kk) = match plan.curve {
                        Curve::None => (pos == 0, 1),
                        _ => (true, k as u32),
                    };
                    project_sampled_ebsf(m, leading, kk, per_units, ib)
                }
                None => ideal,
            };
            c.intra_ebsf_after = Some(projected.clamp(0.0, ib));
        }
    }
    if plan.curve == Curve::None && k > 1 {
        notes.push("secondary ORDER BY columns are assumed unchanged (conservative)".into());
    }
    if units_after == 1 && k > 0 {
        notes.push(SINGLE_UNIT_NOTE.into());
    }
    if ds.meta.format == Format::Lance && k > 0 {
        notes
            .push("Lance compaction does not sort; the script re-writes the dataset sorted".into());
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

    // Payback against the first sort column, only when a query on it reads
    // a clearly smaller share (inside partitions when there are two or
    // more): savings from compression alone are not a query getting faster.
    let lead = cols.iter().find(|c| c.sort_position == Some(0));
    let (scan_before, scan_after, payback, note) = match lead {
        None => (
            None,
            None,
            None,
            Some(if files_after < before.files {
                format!(
                    "no sort column: what a query reads does not change; a full scan opens {} files instead of {}",
                    files_after, before.files
                )
            } else {
                "no sort column: what a query reads does not change".to_string()
            }),
        ),
        Some(c) => {
            let sb = c.ebsf_before.unwrap_or(1.0) * c.bytes_before as f64 + meta_before as f64;
            let sa = c.ebsf_after.unwrap_or(1.0) * c.bytes_after as f64 + meta_after as f64;
            let rewrite = (before.data_bytes + after.data_bytes) as f64;
            let (fb, fa) = match (c.intra_ebsf_before, c.intra_ebsf_after) {
                (Some(b), Some(a)) => (b, a),
                _ => (c.ebsf_before.unwrap_or(1.0), c.ebsf_after.unwrap_or(1.0)),
            };
            if fa > 0.9 * fb {
                (
                    Some(sb as u64),
                    Some(sa as u64),
                    None,
                    Some(format!(
                        "sorting by `{}` does not reduce what a query on it reads (the target layout leaves {:.0}% of it to read)",
                        c.path,
                        fa * 100.0
                    )),
                )
            } else if sb <= sa {
                (
                    Some(sb as u64),
                    Some(sa as u64),
                    None,
                    Some("the target layout scans no fewer bytes".into()),
                )
            } else {
                let q = (rewrite / (sb - sa).max(1.0)).ceil() as u64;
                (Some(sb as u64), Some(sa as u64), Some(q), None)
            }
        }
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
        scan_bytes_before: scan_before,
        scan_bytes_after: scan_after,
        payback_queries: payback,
        payback_note: note,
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
        // A perfectly sorted 2-group sample scores 0.5; a 1000-unit table still
        // reaches 1/1000, not 0.5.
        let p = project_sampled_ebsf(&m(0.5, 2), true, 1, 1000, 1.0);
        assert!((p - 0.001).abs() < 1e-12, "{p}");
        let p = project_sampled_ebsf(&m(0.25, 4), true, 1, 1000, 1.0);
        assert!((p - 0.001).abs() < 1e-12, "{p}");
        // Overlap the sort cannot remove (duplicate keys) carries over as excess.
        let p = project_sampled_ebsf(&m(1.0, 4), true, 1, 1000, 1.0);
        assert!((p - 0.004).abs() < 1e-12, "{p}");
        // Monotone in the measured EBSF, never above the current EBSF.
        let mut last = 0.0;
        for opt in [0.25, 0.3, 0.5, 0.8, 1.0] {
            let p = project_sampled_ebsf(&m(opt, 4), true, 1, 1000, 1.0);
            assert!(p >= last, "{opt}: {p} < {last}");
            last = p;
        }
        assert_eq!(project_sampled_ebsf(&m(1.0, 4), true, 1, 3, 0.5), 0.5);
        // Curves: the ideal is units^(-1/k).
        let p = project_sampled_ebsf(&m(0.5, 4), true, 2, 10_000, 1.0);
        assert!((p - 0.01).abs() < 1e-12, "{p}");
        // Secondary columns keep the measured ratio.
        let p = project_sampled_ebsf(&m(0.5, 4), false, 1, 1000, 0.8);
        assert!((p - 0.4).abs() < 1e-12, "{p}");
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
