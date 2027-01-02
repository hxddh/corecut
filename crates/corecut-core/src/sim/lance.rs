//! What maintenance does to a Lance dataset: `compact_files` merges small
//! fragments and drops deleted rows, `optimize_indices` indexes the rows
//! the indexes miss. Nothing is sorted: lookups go through indexes, not
//! row order, so what a query reads is the rows it fetches, an index page,
//! and every fragment its index does not cover.

use std::collections::{BTreeMap, BTreeSet};

use super::funnel::{self, Funnel, FunnelStage, QueryOp};
use super::{Basis, ColumnProjection, Freed, Layout, Projection, SimPlan};
use crate::archive::Snapshot;
use crate::model::{Dataset, TableIndexRow};
use crate::rules::{self, ColumnStats, RuleId};
use crate::workload;

/// Entries on one page of a Lance BTREE index.
pub const INDEX_PAGE_ROWS: u64 = 4096;

/// Rows a nearest-neighbour search returns in the model.
const NEAREST_K: u32 = 10;

/// Lance's default share of deleted rows that makes a fragment worth
/// rewriting.
const DELETED_THRESHOLD: f64 = 0.1;

/// How an index lookup is counted.
pub const INDEXED_NOTE: &str = "an index lookup reads one page of its index and the matching rows; fragments the index does not cover are scanned whole. One row is assumed to match";

/// How a vector search is counted.
pub const VECTOR_NOTE: &str = "a nearest-neighbour search is counted as reading its whole index (nprobes decides the real share, the same before and after) and, in fragments the index does not cover, every vector";

/// How a search of vectors no index holds is counted.
pub const NO_VECTOR_INDEX_NOTE: &str = "no index on this vector column: every search reads every vector. An IVF_PQ index holds a short code of each, and a search reads some of those";

/// Bytes of an IVF_PQ index at Lance's defaults on `rows` vectors: a byte a
/// 16 dimensions each, their row ids and the codebook. Real ones came out up
/// to a quarter smaller.
pub fn vector_index_bytes(rows: u64, dimensions: u64) -> u64 {
    rows.saturating_mul(dimensions.div_ceil(16) + 28)
        .saturating_add(dimensions.saturating_mul(1024))
}

/// What `compact_files` would do.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Compaction {
    /// Rows a fragment is filled to.
    pub target_rows: u64,
    /// The fragments it rewrites.
    pub fragments: BTreeSet<u64>,
    /// Fragments of the dataset afterwards.
    pub after: u64,
}

/// Plans `compact_files` the way Lance does: neighbouring fragments under
/// the target (of the same index coverage) are merged, and a fragment with
/// over 10% of its rows deleted is rewritten on its own if need be.
pub fn compaction(ds: &Dataset, target_bytes: u64) -> Compaction {
    let rows: u64 = ds.fragments.iter().map(|f| f.row_count).sum();
    let bytes: u64 = ds
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.size_bytes)
        .sum();
    // Lance's own default (2^20 rows) unless the bytes say fewer.
    let target_rows = (target_bytes as f64 / (bytes as f64 / rows.max(1) as f64).max(1.0))
        .clamp(1.0, (1 << 20) as f64) as u64;
    let mut out = Compaction {
        target_rows,
        ..Compaction::default()
    };
    let mut frags: Vec<&crate::model::FragmentRow> = ds.fragments.iter().collect();
    frags.sort_by_key(|f| f.fragment_id);
    let deleted = |f: &crate::model::FragmentRow| {
        f.deleted_rows as f64 > DELETED_THRESHOLD * f.row_count.max(1) as f64
    };
    let mut bin: Vec<&crate::model::FragmentRow> = Vec::new();
    let mut close = |bin: &mut Vec<&crate::model::FragmentRow>| {
        if bin.len() >= 2 || bin.iter().any(|f| deleted(f)) {
            let live: u64 = bin
                .iter()
                .map(|f| f.row_count.saturating_sub(f.deleted_rows))
                .sum();
            out.after += live.div_ceil(target_rows);
            out.fragments.extend(bin.iter().map(|f| f.fragment_id));
        } else {
            out.after += bin.len() as u64;
        }
        bin.clear();
    };
    for f in frags {
        let candidate = deleted(f) || f.row_count < target_rows;
        if !candidate
            || bin
                .last()
                .is_some_and(|l| l.has_index_coverage != f.has_index_coverage)
        {
            close(&mut bin);
        }
        if candidate {
            bin.push(f);
        } else {
            // Left alone: a bin of one that needs nothing.
            bin.push(f);
            close(&mut bin);
        }
    }
    close(&mut bin);
    out
}

/// The projection of `compact_files` and `optimize_indices`.
pub(super) fn project(s: &Snapshot, plan: &SimPlan) -> Projection {
    let ds = &s.dataset;
    let t = &s.assessment.totals;
    let c = compaction(ds, plan.target_file_mb.max(1) << 20);
    let (mut data, mut meta, mut meta_files) = (0u64, 0u64, 0u64);
    let (mut inside, mut inside_live, mut dead) = (0u64, 0f64, 0u64);
    let mut files_kept = 0u64;
    let frags: BTreeMap<u64, &crate::model::FragmentRow> =
        ds.fragments.iter().map(|f| (f.fragment_id, f)).collect();
    for f in ds.files.iter().filter(|f| f.is_live_data()) {
        data += f.size_bytes;
        if let Some(m) = f.meta_bytes {
            meta += m;
            meta_files += 1;
        }
        let frag = f.fragment_id.and_then(|id| frags.get(&id));
        if !f.fragment_id.is_some_and(|id| c.fragments.contains(&id)) {
            files_kept += 1;
            continue;
        }
        inside += f.size_bytes;
        dead += f.tombstoned_bytes;
        let live = frag.map_or(1.0, |x| {
            1.0 - (x.deleted_rows as f64 / x.row_count.max(1) as f64).min(1.0)
        });
        inside_live += f.size_bytes.saturating_sub(f.tombstoned_bytes) as f64 * live;
    }
    let written = inside_live.round() as u64;
    let after_data = data - inside + written;
    let kept_frags = ds
        .fragments
        .iter()
        .filter(|f| !c.fragments.contains(&f.fragment_id))
        .count() as u64;
    let new_files = c.after.saturating_sub(kept_frags);
    let files_after = files_kept + new_files;
    let before = Layout {
        files: t.active_data_files,
        units: ds.fragments.len() as u64,
        data_bytes: data,
        metadata_bytes: meta,
        footer_requests: t.active_data_files,
    };
    let per_footer = meta.checked_div(meta_files).unwrap_or(0);
    let after = Layout {
        files: files_after,
        units: c.after,
        data_bytes: after_data,
        metadata_bytes: per_footer * files_after,
        footer_requests: files_after,
    };
    let scale = if data > dead {
        after_data as f64 / (data - dead) as f64
    } else {
        1.0
    }
    .min(1.0);
    let columns = s
        .assessment
        .columns
        .iter()
        .filter(|c| !c.is_dead)
        .map(|c| ColumnProjection {
            field_id: c.field_id,
            path: c.path.clone(),
            bytes_before: c.compressed_bytes,
            bytes_after: (c.compressed_bytes as f64 * scale).round() as u64,
            gamma: scale,
            ebsf_before: c.overlap.ebsf,
            ebsf_after: c.overlap.ebsf,
            sort_position: None,
            bloom: false,
            intra_ebsf_before: None,
            intra_ebsf_after: None,
        })
        .collect();
    // Indexing a row reads its column and writes an entry of about its size.
    let new_vectors: f64 = rules::unindexed_vectors(ds)
        .iter()
        .map(|(_, bytes)| 2.0 * *bytes as f64)
        .sum();
    let reindexed: f64 = ds
        .indices
        .iter()
        .map(|i| {
            let col: u64 = s
                .assessment
                .columns
                .iter()
                .filter(|c| i.fields.contains(&c.field_id))
                .map(|c| c.compressed_bytes)
                .sum();
            2.0 * col as f64 * (1.0 - coverage(i))
        })
        .sum::<f64>()
        + new_vectors;
    let deleted_row_bytes = inside.saturating_sub(dead).saturating_sub(written);
    let mut freed = Freed {
        dead_column_bytes: dead,
        deleted_row_bytes,
        delete_file_bytes: t.delete_bytes,
        orphan_bytes: t.orphan_bytes,
        historical_bytes: t.historical_bytes,
        total_bytes: 0,
    };
    freed.total_bytes = freed.dead_column_bytes
        + freed.deleted_row_bytes
        + freed.delete_file_bytes
        + freed.orphan_bytes
        + freed.historical_bytes;
    let mut notes = Vec::new();
    if c.fragments.is_empty() {
        notes.push("no fragment is small or deleted enough for compact_files to rewrite".into());
    } else {
        notes.push(format!(
            "compact_files rewrites {} of {} fragments",
            c.fragments.len(),
            ds.fragments.len()
        ));
    }
    let gap: u64 = ds
        .indices
        .iter()
        .filter_map(|i| i.uncovered_rows)
        .max()
        .unwrap_or(0);
    if gap > 0 {
        notes.push(format!(
            "optimize_indices indexes the {gap} rows an index misses"
        ));
    }
    let mut p = Projection {
        plan: SimPlan {
            rewrite: super::Rewrite::Full,
            ..plan.clone()
        },
        basis: Basis::Estimated,
        before,
        after,
        freed,
        columns,
        rewrite_bytes: inside + written + reindexed.round() as u64,
        scan_bytes_before: None,
        scan_bytes_after: None,
        payback_queries: None,
        payback_note: None,
        notes,
        surgical: None,
        funnel: None,
        assumptions: Vec::new(),
        note_codes: Vec::new(),
    };
    p.funnel = lance_funnel(s, &p, plan);
    p
}

/// Whether maintenance is worth running: rows to index, or a finding on
/// small fragments or deleted rows that `compact_files` acts on. (Merging
/// the last two healthy fragments is possible, and not worth a rewrite.)
pub fn helps(s: &Snapshot, target_file_mb: u64) -> bool {
    s.dataset.indices.iter().any(|i| i.uncovered_fragments > 0)
        || !crate::rules::unindexed_vectors(&s.dataset).is_empty()
        || s.assessment
            .findings
            .iter()
            .any(|f| matches!(f.rule, RuleId::R4 | RuleId::R6))
            && !compaction(&s.dataset, target_file_mb.max(1) << 20)
                .fragments
                .is_empty()
}

/// Share of the rows (or fragments, where rows were not counted) an index
/// covers.
pub fn coverage(i: &TableIndexRow) -> f64 {
    let (c, u) = match (i.covered_rows, i.uncovered_rows) {
        (Some(c), Some(u)) => (c, u),
        _ => (i.covered_fragments, i.uncovered_fragments),
    };
    if c + u == 0 {
        1.0
    } else {
        c as f64 / (c + u) as f64
    }
}

/// The index of `field` that covers the most.
fn index_of(ds: &Dataset, field: i32) -> Option<&TableIndexRow> {
    ds.indices
        .iter()
        .filter(|i| i.fields.first() == Some(&field))
        .max_by(|a, b| coverage(a).total_cmp(&coverage(b)))
}

fn lance_funnel(s: &Snapshot, p: &Projection, plan: &SimPlan) -> Option<Funnel> {
    let cols = &s.assessment.columns;
    let q = &plan.query;
    let targets: Vec<(&ColumnStats, QueryOp, u32)> = if q.predicates.is_empty() {
        // No query named: the one the widest index gap costs most.
        let gap = s
            .dataset
            .indices
            .iter()
            .filter(|i| i.uncovered_bytes.is_some_and(|b| b > 0))
            .max_by_key(|i| i.uncovered_bytes)
            .and_then(|i| i.fields.first().copied())
            .or_else(|| rules::unindexed_vectors(&s.dataset).first().map(|x| x.0))
            .and_then(|id| cols.iter().find(|c| c.field_id == id));
        vec![(
            gap.or_else(|| funnel::default_key(s, plan))?,
            q.op,
            q.range_pct,
        )]
    } else {
        q.predicates
            .iter()
            .map(|x| Some((super::find(cols, &x.column)?, x.op, x.range_pct)))
            .collect::<Option<Vec<_>>>()?
    };
    let mut notes = Vec::new();
    let mut note = |n: &str| {
        if !notes.iter().any(|x| x == n) {
            notes.push(n.to_string());
        }
    };
    let mut cost = |c: &ColumnStats, op: QueryOp, pct: u32| -> (u64, u64) {
        let index = index_of(&s.dataset, c.field_id);
        let vector = index.is_some_and(|i| funnel::is_vector_index(&i.kind))
            || index.is_none()
                && rules::unindexed_vectors(&s.dataset)
                    .iter()
                    .any(|(id, _)| *id == c.field_id);
        note(match (index, vector) {
            (Some(_), true) => VECTOR_NOTE,
            (Some(_), false) => INDEXED_NOTE,
            (None, true) => NO_VECTOR_INDEX_NOTE,
            (None, false) => {
                "no index on this column: its filter reads the whole column (and the narrow ones beside it), then the matching rows. A scalar index would read a page"
            }
        });
        workload::lance_reads(
            s,
            p,
            &c.path,
            (op == QueryOp::Range && !vector).then_some(pct),
            vector.then_some(NEAREST_K),
        )
        .unwrap_or((p.before.data_bytes, p.after.data_bytes))
    };
    // The most selective index leads; the other predicates filter the rows
    // it finds.
    let (before, after) = targets
        .iter()
        .map(|(c, op, pct)| cost(c, *op, *pct))
        .reduce(|a, b| (a.0.min(b.0), a.1.min(b.1)))?;
    let (b0, a0) = (p.before.data_bytes, p.after.data_bytes);
    let stage = |name: &str, before: u64, after: u64| FunnelStage {
        stage: name.into(),
        before,
        after,
    };
    if q.partition_filter {
        note("Lance datasets have no partitions: the partition filter prunes nothing");
    }
    Some(Funnel {
        column: targets[0].0.path.clone(),
        query: q.clone(),
        stages: vec![
            stage("table", b0, a0),
            stage("partitions", b0, a0),
            stage("zone_maps", b0, a0),
            stage("indexes", before.min(b0), after.min(a0)),
        ],
        notes,
        predicates: Vec::new(),
        deletes: None,
    })
}
