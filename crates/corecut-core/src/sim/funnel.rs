//! The pruning funnel (spec §7.5): for one query shape, the bytes left
//! after each pruning stage — the table, partition pruning, zone-map
//! pruning, then Bloom filters and indexes — before and after the planned
//! rewrite. Every factor comes from the scan's statistics under the
//! model's assumptions (rows uniform within a chunk's bounds, lookup values
//! drawn from the rows); none is a price or a benchmark.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{Curve, Projection, SimPlan};
use crate::archive::Snapshot;
use crate::keycodec::KeyKind;
use crate::metrics;
use crate::model::{ChunkRow, FileKind, Format, Reachability};
use crate::rules;

/// The predicate on the key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryOp {
    /// `key = v`.
    #[default]
    Point,
    /// `key BETWEEN a AND b`, covering `range_pct` % of the key's span.
    Range,
}

/// The query the funnel follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryShape {
    pub op: QueryOp,
    /// Width of a range predicate, in percent of the key's value span.
    pub range_pct: u32,
    /// The query also filters on one partition.
    pub partition_filter: bool,
}

impl Default for QueryShape {
    fn default() -> Self {
        Self {
            op: QueryOp::Point,
            range_pct: 5,
            partition_filter: false,
        }
    }
}

impl std::str::FromStr for QueryShape {
    type Err = crate::CoreError;
    /// `point`, `range:5` (percent), each optionally followed by
    /// `+partition`.
    fn from_str(s: &str) -> crate::Result<Self> {
        let (q, part) = match s.trim().strip_suffix("+partition") {
            Some(q) => (q, true),
            None => (s.trim(), false),
        };
        let bad = || {
            crate::CoreError::InvalidArgument(format!(
                "unknown query `{s}` (point|range:<percent>[+partition])"
            ))
        };
        let (op, range_pct) = match q.split_once(':') {
            None if q == "point" => (QueryOp::Point, 5),
            None if q == "range" => (QueryOp::Range, 5),
            Some(("range", p)) => {
                let p: u32 = p.trim_end_matches('%').parse().map_err(|_| bad())?;
                if p == 0 || p > 100 {
                    return Err(bad());
                }
                (QueryOp::Range, p)
            }
            _ => return Err(bad()),
        };
        Ok(Self {
            op,
            range_pct,
            partition_filter: part,
        })
    }
}

/// Bytes left after one stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunnelStage {
    /// `table`, `partitions`, `zone_maps` or `indexes`.
    pub stage: String,
    pub before: u64,
    pub after: u64,
}

/// The four-stage funnel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Funnel {
    /// The key column the predicate is on.
    pub column: String,
    pub query: QueryShape,
    pub stages: Vec<FunnelStage>,
    /// What the funnel assumes or leaves out.
    pub notes: Vec<String>,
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

/// Bytes are chunk bytes of the whole row; the funnel keeps one factor per
/// stage and applies it to active data bytes.
pub fn funnel(s: &Snapshot, proj: &Projection, plan: &SimPlan) -> Option<Funnel> {
    let ds = &s.dataset;
    let cols = &s.assessment.columns;
    let key = plan
        .order_by
        .first()
        .and_then(|o| {
            cols.iter()
                .find(|c| &c.path == o || c.path.rsplit('.').next() == Some(o))
        })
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
        })?;
    let q = plan.query;
    let w = match q.op {
        QueryOp::Point => 0.0,
        QueryOp::Range => f64::from(q.range_pct.min(100)) / 100.0,
    };
    let mut notes = Vec::new();

    // Partitions: the chance-weighted share of one partition, by rows.
    let parts = rules::file_partitions(ds);
    let active: Vec<&crate::model::FileRow> = ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::Data && f.reachability == Reachability::Active)
        .collect();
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

    // Zone maps on the key column, inside the partition when filtered.
    let key_chunks: Vec<&ChunkRow> = ds
        .chunks
        .iter()
        .filter(|c| c.field_id == key.field_id)
        .collect();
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
    // Inside one partition: the projected EBSF within partitions, else the
    // table's spread over one partition's share.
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
            let spread = match (q.op, plan.curve) {
                (QueryOp::Point, _) => 0.0,
                (QueryOp::Range, Curve::None) if pos == 0 => w,
                (QueryOp::Range, Curve::None) => 1.0,
                // A 1D range of width w on one coordinate of a k-D curve covers
                // volume w; the boundary overhead is already in `p`.
                (QueryOp::Range, _) => w,
            };
            (p + spread).min(1.0).min(z_before)
        }
        _ => z_before,
    };

    // Bloom filters and scalar indexes: point lookups only.
    let units_before = s.assessment.totals.units.max(1) as f64;
    let units_after = proj.after.units.max(1) as f64;
    let probed_files: std::collections::BTreeSet<u64> = active
        .iter()
        .filter(|f| f.probe == crate::model::ProbeStatus::Ok)
        .map(|f| f.file_id)
        .collect();
    let probed_key_chunks: Vec<&ChunkRow> = key_chunks
        .iter()
        .copied()
        .filter(|c| probed_files.contains(&c.file_id))
        .collect();
    let bloom_before = {
        let total: u64 = probed_key_chunks.iter().map(|c| c.compressed_bytes).sum();
        let with: u64 = probed_key_chunks
            .iter()
            .filter(|c| c.has_bloom)
            .map(|c| c.compressed_bytes)
            .sum();
        if total > 0 {
            with as f64 / total as f64
        } else {
            0.0
        }
    };
    let bloom_after = if plan
        .bloom
        .iter()
        .any(|b| b == &key.path || key.path.rsplit('.').next() == Some(b))
    {
        1.0
    } else {
        bloom_before
    };
    // Lance: a scalar index on the key column covering a share of fragments.
    // Compaction re-indexes the new fragments (`optimize_indices`), and the
    // script re-creates scalar indexes after a sorted overwrite.
    let scalar = |i: &&crate::model::TableIndexRow| {
        i.fields.contains(&key.field_id) && scalar_index_type(&i.kind).is_some()
    };
    let (cover_before, cover_after) = if ds.meta.format == Format::Lance {
        let before = ds
            .indices
            .iter()
            .filter(scalar)
            .map(|i| {
                let n = i.covered_fragments + i.uncovered_fragments;
                if n > 0 {
                    i.covered_fragments as f64 / n as f64
                } else {
                    0.0
                }
            })
            .fold(0.0, f64::max);
        let after = if ds.indices.iter().any(|i| scalar(&i)) {
            1.0
        } else {
            0.0
        };
        (before, after)
    } else {
        (0.0, 0.0)
    };
    let rows = s.assessment.totals.rows as f64;
    let after_index = |z: f64, units: f64, bloom: f64, cover: f64| -> f64 {
        if q.op != QueryOp::Point {
            return 1.0;
        }
        // Units surviving the zone maps; a Bloom filter (1 % false
        // positives) keeps the one holding the value.
        let s = (units * f_part * z).max(1.0);
        let keep_unit = ((1.0 + 0.01 * (s - 1.0)) / s).min(1.0);
        let by_bloom = 1.0 - bloom * (1.0 - keep_unit);
        // A scalar index finds the rows themselves: it reads the page that
        // holds the value out of the pages left.
        let pages = (rows * f_part * z / LANCE_PAGE_ROWS).ceil().max(1.0);
        let by_index = 1.0 - cover * (1.0 - 1.0 / pages);
        by_bloom.min(by_index)
    };
    let i_before = after_index(z_before, units_before, bloom_before, cover_before);
    let i_after = after_index(z_after, units_after, bloom_after, cover_after);
    if q.op == QueryOp::Point && (cover_before > 0.0 || cover_after > 0.0) {
        notes.push(format!(
            "scalar indexes are modelled at page granularity ({} rows a page)",
            LANCE_PAGE_ROWS as u64
        ));
    }
    if q.op == QueryOp::Range {
        notes.push("Bloom filters and scalar indexes do not prune ranges".into());
    } else if bloom_before > 0.0 || bloom_after > 0.0 {
        notes.push("Bloom filters are assumed to have a 1% false-positive rate".into());
    }
    let page_cover = {
        let total: u64 = probed_key_chunks.iter().map(|c| c.compressed_bytes).sum();
        let with: u64 = probed_key_chunks
            .iter()
            .filter(|c| c.has_page_index)
            .map(|c| c.compressed_bytes)
            .sum();
        if total > 0 {
            with as f64 / total as f64
        } else {
            0.0
        }
    };
    if page_cover > 0.0 {
        notes.push(format!(
            "page indexes cover {:.0}% of the key column's bytes; page-level pruning is not modelled",
            page_cover * 100.0
        ));
    }

    let b0 = s.assessment.totals.active_data_bytes as f64;
    let a0 = proj.after.data_bytes as f64;
    let stage = |name: &str, fb: f64, fa: f64| FunnelStage {
        stage: name.into(),
        before: (b0 * fb).round() as u64,
        after: (a0 * fa).round() as u64,
    };
    Some(Funnel {
        column: key.path.clone(),
        query: q,
        stages: vec![
            stage("table", 1.0, 1.0),
            stage("partitions", f_part, f_part),
            stage("zone_maps", f_part * z_before, f_part * z_after),
            stage(
                "indexes",
                f_part * z_before * i_before,
                f_part * z_after * i_after,
            ),
        ],
        notes,
    })
}
