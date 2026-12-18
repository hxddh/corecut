//! The pruning funnel (spec §7.5): for one query shape, the bytes left
//! after each pruning stage — the table, partition pruning, zone-map
//! pruning, page-index pruning (when the key columns' page indexes were
//! read), then Bloom filters and indexes — before and after the planned
//! rewrite. Every factor comes from the scan's statistics under the
//! model's assumptions (rows uniform within a chunk's bounds, lookup values
//! drawn from the rows); none is a price or a benchmark.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

use super::{Curve, Projection, SimPlan};
use crate::archive::Snapshot;
use crate::keycodec::KeyKind;
use crate::metrics::{self, fixed6};
use crate::model::{ChunkRow, Format};
use crate::rules::{self, ColumnStats};

/// The predicate on a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryOp {
    /// `key = v`.
    #[default]
    Point,
    /// `key BETWEEN a AND b`, covering `range_pct` % of the key's span.
    Range,
}

fn default_pct() -> u32 {
    5
}

/// A predicate on one named column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Predicate {
    pub column: String,
    #[serde(default)]
    pub op: QueryOp,
    /// Width of a range predicate, in percent of the column's value span.
    #[serde(default = "default_pct")]
    pub range_pct: u32,
}

/// The query the funnel follows.
///
/// Without `predicates`, one predicate (`op`, `range_pct`) on the key
/// column (the first sort column, else the first query key). With them,
/// each names its column and the query is their conjunction; `op` and
/// `range_pct` then repeat the first one's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryShape {
    pub op: QueryOp,
    /// Width of a range predicate, in percent of the key's value span.
    pub range_pct: u32,
    /// The query also filters on one partition.
    pub partition_filter: bool,
    /// Predicates on named columns, combined with AND.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub predicates: Vec<Predicate>,
}

impl Default for QueryShape {
    fn default() -> Self {
        Self {
            op: QueryOp::Point,
            range_pct: 5,
            partition_filter: false,
            predicates: Vec::new(),
        }
    }
}

impl QueryShape {
    /// The same query with its single predicate pinned to `column` (a
    /// query that already names its columns is returned as it is).
    pub fn on(&self, column: &str) -> Self {
        if !self.predicates.is_empty() {
            return self.clone();
        }
        Self {
            predicates: vec![Predicate {
                column: column.to_string(),
                op: self.op,
                range_pct: self.range_pct,
            }],
            ..self.clone()
        }
    }
}

/// The CLI spelling, which parses back to the same shape.
impl std::fmt::Display for QueryShape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let one = |op: QueryOp, col: Option<&str>, pct: u32| match (op, col) {
            (QueryOp::Point, None) => "point".to_string(),
            (QueryOp::Point, Some(c)) => format!("point:{c}"),
            (QueryOp::Range, None) => format!("range:{pct}"),
            (QueryOp::Range, Some(c)) => format!("range:{c}:{pct}"),
        };
        let body = if self.predicates.is_empty() {
            one(self.op, None, self.range_pct)
        } else {
            self.predicates
                .iter()
                .map(|p| one(p.op, Some(&p.column), p.range_pct))
                .collect::<Vec<_>>()
                .join(",")
        };
        f.write_str(&body)?;
        if self.partition_filter {
            f.write_str("+partition")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for QueryShape {
    type Err = crate::CoreError;
    /// `point` or `range:5` (percent) on the key column; or predicates on
    /// named columns, comma separated: `point:user_id,range:ts:5`. Either
    /// optionally followed by `+partition`.
    fn from_str(s: &str) -> crate::Result<Self> {
        let t = s.trim();
        let (q, part) = match t.strip_suffix("+partition") {
            Some(q) => (q.trim(), true),
            None => (t, false),
        };
        let bad = || {
            crate::CoreError::InvalidArgument(format!(
                "unknown query `{s}` (point|range:<percent> on the key column, or per column \
                 point:<column>,range:<column>:<percent>; optionally +partition)"
            ))
        };
        let pct = |p: &str| -> Option<crate::Result<u32>> {
            let p: u32 = p.trim().trim_end_matches('%').parse().ok()?;
            Some(if p == 0 || p > 100 { Err(bad()) } else { Ok(p) })
        };
        let items: Vec<&str> = q.split(',').map(str::trim).collect();
        let mut unnamed: Option<(QueryOp, u32)> = None;
        let mut predicates = Vec::new();
        let mut named = |column: &str, op: QueryOp, range_pct: u32| -> crate::Result<()> {
            let column = column.trim();
            if column.is_empty() {
                return Err(bad());
            }
            predicates.push(Predicate {
                column: column.to_string(),
                op,
                range_pct,
            });
            Ok(())
        };
        for item in &items {
            let (op, rest) = match item.split_once(':') {
                Some((o, r)) => (o.trim(), Some(r)),
                None => (*item, None),
            };
            match (op, rest) {
                ("point", None) => unnamed = Some((QueryOp::Point, 5)),
                ("point", Some(c)) => named(c, QueryOp::Point, 5)?,
                ("range", None) => unnamed = Some((QueryOp::Range, 5)),
                ("range", Some(r)) => match pct(r) {
                    Some(p) => unnamed = Some((QueryOp::Range, p?)),
                    None => match r.rsplit_once(':').and_then(|(c, p)| Some((c, pct(p)?))) {
                        Some((c, p)) => named(c, QueryOp::Range, p?)?,
                        None => named(r, QueryOp::Range, 5)?,
                    },
                },
                _ => return Err(bad()),
            }
        }
        // An unnamed predicate stands alone: it means the key column.
        if unnamed.is_some() && items.len() > 1 {
            return Err(bad());
        }
        let (op, range_pct) = match (unnamed, predicates.first()) {
            (Some(u), _) => u,
            (None, Some(p)) => (p.op, p.range_pct),
            (None, None) => return Err(bad()),
        };
        Ok(Self {
            op,
            range_pct,
            partition_filter: part,
            predicates,
        })
    }
}

/// Bytes left after one stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunnelStage {
    /// `table`, `partitions`, `zone_maps`, `pages` (only when a predicate
    /// column has page statistics) or `indexes`.
    pub stage: String,
    pub before: u64,
    pub after: u64,
}

/// What one predicate of a multi-column query prunes on its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredicatePruning {
    pub column: String,
    pub op: QueryOp,
    pub range_pct: u32,
    /// Share of the data (inside the partition, when filtered) this
    /// column's zone maps leave, before and after the plan.
    #[serde(with = "fixed6")]
    pub zone_maps_before: f64,
    #[serde(with = "fixed6")]
    pub zone_maps_after: f64,
    /// The same once the column's page indexes prune inside the row
    /// groups left, when it has page statistics.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub pages_before: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fixed6::opt")]
    pub pages_after: Option<f64>,
}

/// Delete files a query reads beside the data files it keeps: position
/// delete files and deletion vectors of those data files, and equality
/// deletes (and position deletes no single data file owns) of the
/// partitions it reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteReads {
    /// Live delete files.
    pub files: u64,
    /// Their bytes.
    pub bytes: u64,
    /// Delete-file bytes a query reads, before and after the plan.
    pub before: u64,
    pub after: u64,
}

/// The four-stage funnel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Funnel {
    /// The key column the predicate is on (the first predicate's).
    pub column: String,
    pub query: QueryShape,
    pub stages: Vec<FunnelStage>,
    /// What the funnel assumes or leaves out.
    pub notes: Vec<String>,
    /// Each predicate's own pruning, for a query on named columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub predicates: Vec<PredicatePruning>,
    /// Delete files read beside the data, when the table has any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletes: Option<DeleteReads>,
}

impl Funnel {
    /// Bytes a query reads now: the data left after the last stage plus
    /// the delete files read with it.
    pub fn read_before(&self) -> u64 {
        self.stages.last().map_or(0, |s| s.before) + self.deletes.as_ref().map_or(0, |d| d.before)
    }

    /// Bytes a query reads after the plan.
    pub fn read_after(&self) -> u64 {
        self.stages.last().map_or(0, |s| s.after) + self.deletes.as_ref().map_or(0, |d| d.after)
    }
}

/// Rows a Lance scalar-index lookup reads at least: one page.
pub const LANCE_PAGE_ROWS: f64 = 8192.0;

/// The `index_type` of a Lance scalar index kind (`BTreeIndexDetails` …);
/// `None` for vector and unknown indexes.
pub fn scalar_index_type(kind: &str) -> Option<&'static str> {
    let k = kind.to_ascii_lowercase();
    [
        ("btree", "BTREE"),
        ("bitmap", "BITMAP"),
        ("labellist", "LABEL_LIST"),
        ("inverted", "INVERTED"),
        ("ngram", "NGRAM"),
        ("zonemap", "ZONEMAP"),
    ]
    .into_iter()
    .find(|(n, _)| k.starts_with(n))
    .map(|(_, t)| t)
}

/// The column a query without named predicates filters on: the first
/// sort column, else the first query key with bounds or a scalar index,
/// else a column with a scalar index (Lance), else the largest column
/// with bounds.
fn default_key<'a>(s: &'a Snapshot, plan: &SimPlan) -> Option<&'a ColumnStats> {
    let ds = &s.dataset;
    let cols = &s.assessment.columns;
    plan.order_by
        .first()
        .and_then(|o| super::find(cols, o))
        .or_else(|| {
            s.assessment.keys.keys.iter().find_map(|k| {
                cols.iter().find(|c| {
                    c.field_id == k.field_id
                        && !c.is_dead
                        && !c.is_system_lineage
                        && (c.overlap.intervals > 0
                            || ds.indices.iter().any(|i| {
                                i.fields.contains(&c.field_id)
                                    && scalar_index_type(&i.kind).is_some()
                            }))
                })
            })
        })
        .or_else(|| {
            // A lookup on a column with a scalar index (Lance).
            cols.iter().find(|c| {
                ds.indices
                    .iter()
                    .any(|i| i.fields == [c.field_id] && scalar_index_type(&i.kind).is_some())
            })
        })
        .or_else(|| {
            cols.iter()
                .filter(|c| {
                    !matches!(c.key_kind, KeyKind::Bool | KeyKind::Unsupported)
                        && !c.is_dead
                        && !c.is_system_lineage
                        && c.overlap.intervals > 0
                })
                .max_by(|a, b| {
                    a.compressed_bytes
                        .cmp(&b.compressed_bytes)
                        .then(b.field_id.cmp(&a.field_id))
                })
        })
}

/// One predicate's pruning factors.
struct Pruned {
    op: QueryOp,
    z_before: f64,
    z_after: f64,
    bloom_before: f64,
    bloom_after: f64,
    cover_before: f64,
    cover_after: f64,
    /// Probed key bytes, and those with a page index.
    probed_bytes: u64,
    page_index_bytes: u64,
    /// The zone-map factors with page-level pruning inside the row
    /// groups left (equal to them without page statistics).
    zp_before: f64,
    zp_after: f64,
    /// The column has page statistics.
    paged: bool,
    /// Mean pages per key chunk with page statistics (1 without).
    mean_pages: f64,
    /// Key bytes, and those with page statistics.
    key_bytes: u64,
    paged_bytes: u64,
}

/// Bloom filter false-positive rate the model assumes.
const BLOOM_FPP: f64 = 0.01;

/// Share of the bytes a query reads that delete files must add before
/// the funnel says so.
const MATERIAL_DELETES: f64 = 0.05;

/// Bytes are chunk bytes of the whole row; the funnel keeps one factor per
/// stage and applies it to active data bytes.
///
/// A query on several named columns prunes by each, and the factors
/// multiply: the columns are assumed independent, since nothing in the
/// metadata says how they correlate (the notes say so).
pub fn funnel(s: &Snapshot, proj: &Projection, plan: &SimPlan) -> Option<Funnel> {
    funnel_with(s, proj, plan, None)
}

/// [`funnel`], with the key columns' chunks already gathered (`prep` is
/// of `s`).
pub(crate) fn funnel_with(
    s: &Snapshot,
    proj: &Projection,
    plan: &SimPlan,
    prep: Option<&super::Prepared<'_>>,
) -> Option<Funnel> {
    let ds = &s.dataset;
    let cols = &s.assessment.columns;
    let q = &plan.query;
    let targets: Vec<(&ColumnStats, QueryOp, u32)> = if q.predicates.is_empty() {
        vec![(default_key(s, plan)?, q.op, q.range_pct)]
    } else {
        q.predicates
            .iter()
            .map(|p| Some((super::find(cols, &p.column)?, p.op, p.range_pct)))
            .collect::<Option<Vec<_>>>()?
    };
    let mut notes = Vec::new();

    // Partitions: the chance-weighted share of one partition, by rows.
    let parts = rules::file_partitions(ds);
    let active: Vec<&crate::model::FileRow> =
        ds.files.iter().filter(|f| f.is_live_data()).collect();
    let mut by_part: BTreeMap<&str, (f64, f64)> = BTreeMap::new();
    for f in &active {
        let e = by_part
            .entry(parts.get(&f.file_id).map_or("", String::as_str))
            .or_default();
        e.0 += f.row_count.unwrap_or(0) as f64;
        e.1 += f.size_bytes as f64;
    }
    let (rows, bytes): (f64, f64) = by_part
        .values()
        .fold((0.0, 0.0), |a, v| (a.0 + v.0, a.1 + v.1));
    let partitioned = by_part.len() >= 2;
    let use_parts = q.partition_filter && partitioned && rows > 0.0 && bytes > 0.0;
    if q.partition_filter && !partitioned {
        notes.push("the table is not partitioned: the partition filter prunes nothing".into());
    }
    let f_part = if use_parts {
        by_part
            .values()
            .map(|(r, b)| (r / rows) * (b / bytes))
            .sum::<f64>()
    } else {
        1.0
    };

    let modelled = crate::rules::modelled_files(ds);
    let probed_files: BTreeSet<u64> = active
        .iter()
        .filter(|f| f.probe == crate::model::ProbeStatus::Ok)
        .map(|f| f.file_id)
        .collect();
    let scalar = |i: &crate::model::TableIndexRow, field: i32| {
        i.fields.contains(&field) && scalar_index_type(&i.kind).is_some()
    };
    let prune = |key: &ColumnStats, op: QueryOp, pct: u32| -> Pruned {
        let w = match op {
            QueryOp::Point => 0.0,
            QueryOp::Range => f64::from(pct.min(100)) / 100.0,
        };
        // Zone maps on the column, inside the partition when filtered.
        let gathered;
        let all: &[&ChunkRow] = match prep.and_then(|p| p.chunks_of(key.field_id)) {
            Some(v) => v,
            None => {
                gathered = ds
                    .chunks
                    .iter()
                    .filter(|c| c.field_id == key.field_id)
                    .collect::<Vec<_>>();
                &gathered
            }
        };
        let key_chunks: Vec<&ChunkRow> = crate::rules::units_of(all, &modelled);
        let z_before = if use_parts {
            let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
            for c in &key_chunks {
                groups
                    .entry(parts.get(&c.file_id).map_or("", String::as_str))
                    .or_default()
                    .push(c);
            }
            let (mut acc, mut wsum) = (0.0, 0.0);
            for (p, g) in &groups {
                let r = by_part.get(p).map_or(0.0, |v| v.0);
                if let Some(x) = metrics::range_fraction(g, w) {
                    acc += r * x;
                    wsum += r;
                }
            }
            if wsum > 0.0 { acc / wsum } else { 1.0 }
        } else {
            metrics::range_fraction(&key_chunks, w).unwrap_or(1.0)
        };
        let col = proj.columns.iter().find(|c| c.field_id == key.field_id);
        let sorted = col.and_then(|c| c.sort_position);
        // Inside one partition: the projected EBSF within partitions, else
        // the table's spread over one partition's share.
        let point_after = if use_parts {
            col.and_then(|c| {
                c.intra_ebsf_after
                    .or(c.ebsf_after.map(|e| (e / f_part).min(1.0)))
            })
        } else {
            col.and_then(|c| c.ebsf_after)
        };
        let z_after = match (sorted, point_after) {
            (Some(pos), Some(p)) => {
                let spread = match (op, plan.curve) {
                    (QueryOp::Point, _) => 0.0,
                    (QueryOp::Range, Curve::None) if pos == 0 => w,
                    (QueryOp::Range, Curve::None) => 1.0,
                    // A 1D range of width w on one coordinate of a k-D curve
                    // covers volume w; the boundary overhead is already in `p`.
                    (QueryOp::Range, _) => w,
                };
                (p + spread).min(1.0).min(z_before)
            }
            _ => z_before,
        };
        // Page indexes: inside a row group the zone maps keep, a lookup
        // reads the pages whose bounds hold its value (the chunk's measured
        // point share), a range those its width covers besides.
        let pages: HashMap<(u64, u32), &crate::model::ChunkPages> = ds
            .pages
            .iter()
            .filter(|p| p.field_id == key.field_id)
            .map(|p| ((p.file_id, p.unit_ordinal), p))
            .collect();
        let paged_chunks: Vec<&ChunkRow> = key_chunks
            .iter()
            .copied()
            .filter(|c| pages.contains_key(&(c.file_id, c.unit_ordinal)))
            .collect();
        // Chunks of one page each prune nothing and say nothing of the
        // writer's page size: the stage needs a chunk of several pages.
        let split: Vec<&crate::model::ChunkPages> = paged_chunks
            .iter()
            .filter_map(|c| pages.get(&(c.file_id, c.unit_ordinal)).copied())
            .filter(|p| p.pages >= 2)
            .collect();
        let paged = !split.is_empty();
        let key_bytes: u64 = key_chunks.iter().map(|c| c.compressed_bytes).sum();
        let paged_bytes: u64 = paged_chunks.iter().map(|c| c.compressed_bytes).sum();
        let (zp_before, zp_after, mean_pages) = if paged {
            let inner = |c: &ChunkRow, rel: f64| -> f64 {
                pages
                    .get(&(c.file_id, c.unit_ordinal))
                    .map_or(1.0, |p| (p.point_share + rel).min(1.0))
            };
            let zp_before = if use_parts {
                let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
                for c in &key_chunks {
                    groups
                        .entry(parts.get(&c.file_id).map_or("", String::as_str))
                        .or_default()
                        .push(c);
                }
                let (mut acc, mut wsum) = (0.0, 0.0);
                for (p, g) in &groups {
                    let r = by_part.get(p).map_or(0.0, |v| v.0);
                    if let Some(x) = metrics::range_fraction_with(g, w, &inner) {
                        acc += r * x;
                        wsum += r;
                    }
                }
                if wsum > 0.0 { acc / wsum } else { 1.0 }
            } else {
                metrics::range_fraction_with(&key_chunks, w, &inner).unwrap_or(1.0)
            }
            .min(z_before);
            let n_pages: f64 = paged_chunks
                .iter()
                .filter_map(|c| pages.get(&(c.file_id, c.unit_ordinal)))
                .map(|p| f64::from(p.pages))
                .sum();
            let mean_pages = (n_pages / paged_chunks.len() as f64).max(1.0);
            // After a rewrite that sorts by the column, pages are sorted
            // too: a lookup reads its page out of the row groups' pages.
            // The writer's page size is read off the chunks it split into
            // several pages (their rows a page); files written as now keep
            // page indexes on the same share of the bytes.
            let split_pages: f64 = split.iter().map(|p| f64::from(p.pages)).sum();
            let split_rows: f64 = paged_chunks
                .iter()
                .filter(|c| {
                    pages
                        .get(&(c.file_id, c.unit_ordinal))
                        .is_some_and(|p| p.pages >= 2)
                })
                .map(|c| c.row_count as f64)
                .sum();
            let cover = if key_bytes > 0 {
                paged_bytes as f64 / key_bytes as f64
            } else {
                0.0
            };
            let zp_after = match (sorted, point_after) {
                (Some(pos), Some(p)) => {
                    let rows_per_page = (split_rows / split_pages).max(1.0);
                    let rows_per_unit =
                        s.assessment.totals.rows as f64 / proj.after.units.max(1) as f64;
                    let pages_after = (rows_per_unit / rows_per_page).max(1.0);
                    let spread = match (op, plan.curve) {
                        (QueryOp::Point, _) => 0.0,
                        (QueryOp::Range, Curve::None) if pos == 0 => w,
                        (QueryOp::Range, Curve::None) => 1.0,
                        (QueryOp::Range, _) => w,
                    };
                    let sorted_pages = (spread + p / pages_after).min(z_after);
                    let resorted = cover * sorted_pages + (1.0 - cover) * z_after;
                    // Only rewritten files get sorted pages; a surgical
                    // rewrite leaves the rest with the pages they have.
                    let kept = if z_before > 0.0 {
                        z_after * (zp_before / z_before)
                    } else {
                        z_after
                    };
                    let share = match (&proj.plan.rewrite, &proj.surgical) {
                        (super::Rewrite::Full, _) => 1.0,
                        (super::Rewrite::Dirty, Some(g)) if key_bytes > 0 => {
                            key_chunks
                                .iter()
                                .filter(|c| g.file_ids.contains(&c.file_id))
                                .map(|c| c.compressed_bytes)
                                .sum::<u64>() as f64
                                / key_bytes as f64
                        }
                        (super::Rewrite::Dirty, _) => 0.0,
                    };
                    share * resorted + (1.0 - share) * kept
                }
                _ if z_before > 0.0 => z_after * (zp_before / z_before),
                _ => z_after,
            };
            (zp_before, zp_after.min(z_after), mean_pages)
        } else {
            (z_before, z_after, 1.0)
        };
        let probed: Vec<&ChunkRow> = key_chunks
            .iter()
            .copied()
            .filter(|c| probed_files.contains(&c.file_id))
            .collect();
        let probed_bytes: u64 = probed.iter().map(|c| c.compressed_bytes).sum();
        let share = |f: fn(&ChunkRow) -> bool| -> (u64, f64) {
            let with: u64 = probed
                .iter()
                .filter(|c| f(c))
                .map(|c| c.compressed_bytes)
                .sum();
            (
                with,
                if probed_bytes > 0 {
                    with as f64 / probed_bytes as f64
                } else {
                    0.0
                },
            )
        };
        let (_, bloom_before) = share(|c| c.has_bloom);
        let (page_index_bytes, _) = share(|c| c.has_page_index);
        let bloom_after = if plan
            .bloom
            .iter()
            .any(|b| b == &key.path || key.path.rsplit('.').next() == Some(b))
        {
            1.0
        } else {
            bloom_before
        };
        // Lance: a scalar index on the column covering a share of
        // fragments. Compaction re-indexes the new fragments
        // (`optimize_indices`), and the script re-creates scalar indexes
        // after a sorted overwrite.
        let (cover_before, cover_after) = if ds.meta.format == Format::Lance {
            let before = ds
                .indices
                .iter()
                .filter(|i| scalar(i, key.field_id))
                .map(|i| {
                    let n = i.covered_fragments + i.uncovered_fragments;
                    if n > 0 {
                        i.covered_fragments as f64 / n as f64
                    } else {
                        0.0
                    }
                })
                .fold(0.0, f64::max);
            let after = if ds.indices.iter().any(|i| scalar(i, key.field_id)) {
                1.0
            } else {
                0.0
            };
            (before, after)
        } else {
            (0.0, 0.0)
        };
        Pruned {
            op,
            z_before,
            z_after,
            bloom_before,
            bloom_after,
            cover_before,
            cover_after,
            probed_bytes,
            page_index_bytes,
            zp_before,
            zp_after,
            paged,
            mean_pages,
            key_bytes,
            paged_bytes,
        }
    };
    let pruned: Vec<Pruned> = targets
        .iter()
        .map(|(k, op, pct)| prune(k, *op, *pct))
        .collect();

    let units_before = s.assessment.totals.units.max(1) as f64;
    let units_after = proj.after.units.max(1) as f64;
    // Independent columns: the zone-map factors multiply, down to the one
    // unit a query reads at least.
    let combine = |z: &dyn Fn(&Pruned) -> f64, units: f64| -> f64 {
        let product: f64 = pruned.iter().map(z).product();
        if pruned.len() < 2 {
            return product;
        }
        let least = pruned.iter().map(z).fold(1.0, f64::min);
        let floor = (1.0 / (units * f_part).max(1.0)).min(least);
        product.max(floor)
    };
    let z_before = combine(&|p| p.z_before, units_before);
    let z_after = combine(&|p| p.z_after, units_after);
    // With page indexes, down to one page a query reads at least.
    let paged = pruned.iter().any(|p| p.paged);
    let mean_pages = pruned.iter().map(|p| p.mean_pages).fold(1.0, f64::max);
    let zp_before = combine(&|p| p.zp_before, units_before * mean_pages).min(z_before);
    let zp_after = combine(&|p| p.zp_after, units_after * mean_pages).min(z_after);

    // Bloom filters and scalar indexes: point predicates only.
    let any_point = pruned.iter().any(|p| p.op == QueryOp::Point);
    let any_range = pruned.iter().any(|p| p.op == QueryOp::Range);
    let rows = s.assessment.totals.rows as f64;
    let after_index = |z: f64, units: f64, after: bool| -> f64 {
        if !any_point {
            return 1.0;
        }
        // Units surviving the zone maps: the one holding the value passes
        // every filter, any other one passes a column's Bloom filter at its
        // false-positive rate (where the column has one).
        let s = (units * f_part * z).max(1.0);
        let pass: f64 = pruned
            .iter()
            .filter(|p| p.op == QueryOp::Point)
            .map(|p| {
                let bloom = if after { p.bloom_after } else { p.bloom_before };
                1.0 - bloom * (1.0 - BLOOM_FPP)
            })
            .product();
        let by_bloom = ((1.0 + (s - 1.0) * pass) / s).min(1.0);
        // A scalar index finds the rows themselves: it reads the page that
        // holds the value out of the pages left.
        let pages = (rows * f_part * z / LANCE_PAGE_ROWS).ceil().max(1.0);
        let by_index = pruned
            .iter()
            .filter(|p| p.op == QueryOp::Point)
            .map(|p| {
                let cover = if after { p.cover_after } else { p.cover_before };
                1.0 - cover * (1.0 - 1.0 / pages)
            })
            .fold(1.0, f64::min);
        by_bloom.min(by_index)
    };
    let i_before = after_index(z_before, units_before, false);
    let i_after = after_index(z_after, units_after, true);
    let point = |f: fn(&Pruned) -> f64| pruned.iter().any(|p| p.op == QueryOp::Point && f(p) > 0.0);
    if point(|p| p.cover_before) || point(|p| p.cover_after) {
        notes.push(format!(
            "scalar indexes are modelled at page granularity ({} rows a page)",
            LANCE_PAGE_ROWS as u64
        ));
    }
    if !any_point {
        notes.push("Bloom filters and scalar indexes do not prune ranges".into());
    } else {
        if any_range {
            notes.push("Bloom filters and scalar indexes prune the point predicates only".into());
        }
        if point(|p| p.bloom_before) || point(|p| p.bloom_after) {
            notes.push("Bloom filters are assumed to have a 1% false-positive rate".into());
        }
    }
    if pruned.len() > 1 {
        notes.push(format!(
            "the {} predicates are combined as if their columns were independent: each one's pruning multiplies (the metadata says nothing of how columns correlate)",
            pruned.len()
        ));
    }
    let (probed, with_index) = pruned.iter().fold((0u64, 0u64), |a, p| {
        (a.0 + p.probed_bytes, a.1 + p.page_index_bytes)
    });
    let whose = if pruned.len() > 1 {
        "predicate columns'"
    } else {
        "key column's"
    };
    if paged {
        let (all, with) = pruned.iter().fold((0u64, 0u64), |a, p| {
            (a.0 + p.key_bytes, a.1 + p.paged_bytes)
        });
        notes.push(format!(
            "page indexes prune inside the row groups left: a lookup reads the pages whose bounds hold its value (each chunk's measured share of its pages), a range also the pages its width covers, and the other columns' pages at those rows. {:.0}% of the {whose} bytes have page statistics; the rest is read by whole row groups. After the plan, pages follow the sort order, as many rows a page as the chunks the writer split into pages",
            if all > 0 { with as f64 / all as f64 * 100.0 } else { 0.0 }
        ));
    } else if with_index > 0 && probed > 0 {
        notes.push(format!(
            "page indexes cover {:.0}% of the {whose} bytes but were not read (a scan reads them for query keys it knows: declared, the table's own, a file's sorting column); page-level pruning is not modelled",
            with_index as f64 / probed as f64 * 100.0,
        ));
    }

    let b0 = s.assessment.totals.active_data_bytes as f64;
    let a0 = proj.after.data_bytes as f64;
    let stage = |name: &str, fb: f64, fa: f64| FunnelStage {
        stage: name.into(),
        before: (b0 * fb).round() as u64,
        after: (a0 * fa).round() as u64,
    };
    let (keep_before, keep_after) = (f_part * zp_before * i_before, f_part * zp_after * i_after);
    let mut stages = vec![
        stage("table", 1.0, 1.0),
        stage("partitions", f_part, f_part),
        stage("zone_maps", f_part * z_before, f_part * z_after),
    ];
    if paged {
        stages.push(stage("pages", f_part * zp_before, f_part * zp_after));
    }
    stages.push(stage("indexes", keep_before, keep_after));
    let deletes = delete_reads(
        s,
        proj,
        if use_parts { f_part } else { 1.0 },
        keep_before,
        keep_after,
    );
    if let Some(d) = &deletes {
        let data = stages.last().map_or(0, |s| s.before);
        if d.before > 0 && d.before as f64 >= MATERIAL_DELETES * data.max(1) as f64 {
            notes.push(format!(
                "delete files add {:.0}% to what a query reads ({} live delete files are read beside the data files); a rewrite folds them into the data",
                d.before as f64 / data.max(1) as f64 * 100.0,
                d.files
            ));
        }
    }
    Some(Funnel {
        column: targets[0].0.path.clone(),
        query: q.clone(),
        stages,
        notes,
        predicates: if q.predicates.is_empty() {
            Vec::new()
        } else {
            targets
                .iter()
                .zip(&pruned)
                .map(|((c, op, pct), p)| PredicatePruning {
                    column: c.path.clone(),
                    op: *op,
                    range_pct: *pct,
                    zone_maps_before: p.z_before,
                    zone_maps_after: p.z_after,
                    pages_before: p.paged.then_some(p.zp_before),
                    pages_after: p.paged.then_some(p.zp_after),
                })
                .collect()
        },
        deletes,
    })
}

/// Delete files a query reads beside the data. A delete file one data
/// file owns (a position delete file, a deletion vector, a Lance deletion
/// file) is read when that file is, so with the share of data the query
/// keeps (`keep_*`); so is a deletion-vector file spread over several data
/// files, whose vectors are read one by one. An equality delete file, or a
/// position delete file no single data file owns, applies to its whole
/// partition: it is read whenever the query reads that partition (`part`,
/// the share of one partition when the query filters on one; 1 otherwise).
/// A full rewrite folds every delete into the data; a surgical one those
/// of the files it rewrites.
fn delete_reads(
    s: &Snapshot,
    proj: &Projection,
    part: f64,
    keep_before: f64,
    keep_after: f64,
) -> Option<DeleteReads> {
    use crate::formats::iceberg::{DANGLING, SPREAD};
    use crate::model::{FileKind, ProbeStatus, Reachability};
    let ds = &s.dataset;
    let live: Vec<&crate::model::FileRow> = ds
        .files
        .iter()
        .filter(|f| {
            matches!(
                f.kind,
                FileKind::PositionDelete
                    | FileKind::EqualityDelete
                    | FileKind::DeletionVector
                    | FileKind::LanceDeletion
            ) && f.reachability == Reachability::Active
                && !f.is_pinned()
                && !matches!(&f.probe, ProbeStatus::Skipped(r) if r == DANGLING)
        })
        .collect();
    if live.is_empty() {
        return None;
    }
    // Data files of each fragment, to tell owned delete files apart.
    let mut data_of: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for f in ds.files.iter().filter(|f| f.is_live_data()) {
        if let Some(fr) = f.fragment_id {
            data_of.entry(fr).or_default().push(f.file_id);
        }
    }
    let rewritten = |f: &crate::model::FileRow| match (&proj.plan.rewrite, &proj.surgical) {
        (super::Rewrite::Full, _) => true,
        (super::Rewrite::Dirty, Some(g)) => f
            .fragment_id
            .and_then(|fr| data_of.get(&fr))
            .is_some_and(|ids| ids.iter().any(|id| g.file_ids.contains(id))),
        (super::Rewrite::Dirty, None) => false,
    };
    let (mut before, mut after) = (0f64, 0f64);
    for f in &live {
        let owned = f.kind != FileKind::EqualityDelete
            && (f.fragment_id.is_some_and(|fr| data_of.contains_key(&fr))
                || matches!(&f.probe, ProbeStatus::Skipped(r) if r == SPREAD));
        let read = |keep: f64| {
            if keep <= 0.0 {
                0.0
            } else if owned {
                keep
            } else {
                part
            }
        };
        before += f.size_bytes as f64 * read(keep_before);
        if !rewritten(f) {
            after += f.size_bytes as f64 * read(keep_after);
        }
    }
    Some(DeleteReads {
        files: live.len() as u64,
        bytes: live.iter().map(|f| f.size_bytes).sum(),
        before: before.round() as u64,
        after: after.round() as u64,
    })
}
