//! Surgical rewrites (spec §7.4): rewrite only the partitions — or, on an
//! unpartitioned table, only the files — that a finding points at, ranked
//! by return: `(excess scan bytes + reclaimable bytes) / bytes rewritten`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::SimPlan;
use crate::archive::Snapshot;
use crate::metrics::{self, fixed6};
use crate::model::{ChunkRow, FileKind, Reachability};
use crate::rules::{self, RuleId};
use crate::scope;

/// One partition (or the dirty files of an unpartitioned table).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionRoi {
    /// Partition JSON; empty for an unpartitioned table.
    pub partition: String,
    pub label: String,
    pub files: u64,
    pub bytes: u64,
    /// Bytes an equality lookup on the key columns reads beyond what a
    /// sorted layout would (summed over the key columns).
    pub excess_scan_bytes: u64,
    /// Deleted-row and dead-column bytes a rewrite frees.
    pub reclaim_bytes: u64,
    #[serde(with = "fixed6")]
    pub roi: f64,
    /// Bytes of files a finding points at.
    pub dirty_bytes: u64,
}

/// What a surgical rewrite selects and what it buys.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Surgical {
    pub partitioned: bool,
    /// Partitions with data (1 for an unpartitioned table).
    pub partitions: u64,
    /// The selection, best return first.
    pub selected: Vec<PartitionRoi>,
    /// Every partition by return, at most 50.
    pub ranking: Vec<PartitionRoi>,
    pub selected_files: u64,
    pub selected_bytes: u64,
    /// Files the selection is rewritten into.
    #[serde(default)]
    pub files_after: u64,
    /// Share of active data bytes rewritten.
    #[serde(with = "fixed6")]
    pub share: f64,
    /// Share of the table's excess scan bytes the selection removes.
    #[serde(with = "fixed6")]
    pub overlap_removed: f64,
    /// Share of the table's deleted rows the selection materialises.
    #[serde(with = "fixed6")]
    pub deleted_rows_removed: f64,
    /// The sort column chosen when the plan names none and the selection
    /// holds out-of-order data (Parquet and Iceberg).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_order_by: Vec<String>,
    /// The data files rewritten.
    #[serde(skip)]
    pub file_ids: BTreeSet<u64>,
}

/// Most columns a surgical plan ranks by when the plan names none.
pub const MAX_AUTO_KEYS: usize = 2;

/// Key columns: the plan's first sort column, else the columns R3 found
/// out of order in the table, else those out of order inside partitions
/// (worst `ebsf × bytes` first, at most [`MAX_AUTO_KEYS`]).
fn key_columns(s: &Snapshot, plan: &SimPlan) -> Vec<i32> {
    if let Some(c) = plan.order_by.first()
        && let Some(f) = s
            .assessment
            .columns
            .iter()
            .find(|x| &x.path == c || x.path.rsplit('.').next() == Some(c))
    {
        return vec![f.field_id];
    }
    if let Some(f) = s.assessment.findings.iter().find(|f| f.rule == RuleId::R3) {
        return f.field_ids.clone();
    }
    let mut score: BTreeMap<i32, f64> = BTreeMap::new();
    for l in scope::local_overlap(&s.dataset, &s.assessment) {
        *score.entry(l.field_id).or_default() += l.ebsf * l.bytes as f64;
    }
    let mut v: Vec<(i32, f64)> = score.into_iter().collect();
    v.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    v.into_iter().take(MAX_AUTO_KEYS).map(|(f, _)| f).collect()
}

/// The surgical selection for `plan` on `s`.
pub fn surgical(s: &Snapshot, plan: &SimPlan) -> Surgical {
    let ds = &s.dataset;
    let parts = rules::file_partitions(ds);
    let partitioned = parts.values().collect::<BTreeSet<_>>().len() >= 2;
    let dirty = scope::dirty_files(ds, &s.assessment);
    let frags: BTreeMap<u64, &crate::model::FragmentRow> =
        ds.fragments.iter().map(|f| (f.fragment_id, f)).collect();
    let active: Vec<&crate::model::FileRow> = ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::Data && f.reachability == Reachability::Active)
        .collect();
    // Groups: partitions, or the dirty files of an unpartitioned table.
    let mut groups: BTreeMap<String, Vec<&crate::model::FileRow>> = BTreeMap::new();
    for f in &active {
        if partitioned {
            groups
                .entry(parts.get(&f.file_id).cloned().unwrap_or_default())
                .or_default()
                .push(f);
        } else if dirty.contains_key(&f.file_id) {
            groups.entry(String::new()).or_default().push(f);
        }
    }
    let keys = key_columns(s, plan);
    let mut chunks_of: BTreeMap<u64, Vec<&ChunkRow>> = BTreeMap::new();
    for c in ds.chunks.iter().filter(|c| keys.contains(&c.field_id)) {
        chunks_of.entry(c.file_id).or_default().push(c);
    }
    let total_bytes: u64 = active.iter().map(|f| f.size_bytes).sum();
    let deleted_of = |f: &crate::model::FileRow| -> (u64, u64) {
        f.fragment_id
            .and_then(|i| frags.get(&i))
            .map_or((0, 0), |fr| (fr.deleted_rows, fr.row_count))
    };
    let mut ranking: Vec<PartitionRoi> = groups
        .iter()
        .map(|(p, files)| {
            let bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
            let mut excess = 0f64;
            for k in &keys {
                let cs: Vec<&ChunkRow> = files
                    .iter()
                    .flat_map(|f| chunks_of.get(&f.file_id).into_iter().flatten().copied())
                    .filter(|c| c.field_id == *k)
                    .collect();
                let o = metrics::column_overlap(&cs);
                if let Some(e) = o.ebsf {
                    let ideal = 1.0 / o.intervals.max(1) as f64;
                    excess += (e - ideal).max(0.0) * o.total_bytes as f64;
                }
            }
            let reclaim: u64 = files
                .iter()
                .map(|f| {
                    let (d, r) = deleted_of(f);
                    let del = if r > 0 {
                        (f.size_bytes as f64 * d as f64 / r as f64) as u64
                    } else {
                        0
                    };
                    del + f.tombstoned_bytes
                })
                .sum();
            PartitionRoi {
                partition: p.clone(),
                label: if partitioned {
                    scope::partition_label(p)
                } else {
                    "dirty files".into()
                },
                files: files.len() as u64,
                bytes,
                excess_scan_bytes: excess as u64,
                reclaim_bytes: reclaim,
                roi: if bytes > 0 {
                    (excess + reclaim as f64) / bytes as f64
                } else {
                    0.0
                },
                dirty_bytes: files
                    .iter()
                    .filter(|f| dirty.contains_key(&f.file_id))
                    .map(|f| f.size_bytes)
                    .sum(),
            }
        })
        .collect();
    ranking.sort_by(|a, b| {
        b.roi
            .total_cmp(&a.roi)
            .then(b.bytes.cmp(&a.bytes))
            .then(a.label.cmp(&b.label))
    });
    let selected: Vec<PartitionRoi> = ranking
        .iter()
        .filter(|r| r.dirty_bytes > 0 && r.roi > 0.0)
        .cloned()
        .collect();
    let chosen: BTreeSet<&str> = selected.iter().map(|r| r.partition.as_str()).collect();
    let file_ids: BTreeSet<u64> = groups
        .iter()
        .filter(|(p, _)| chosen.contains(p.as_str()))
        .flat_map(|(_, fs)| fs.iter().map(|f| f.file_id))
        .collect();
    let excess_all: u64 = ranking.iter().map(|r| r.excess_scan_bytes).sum();
    let excess_sel: u64 = selected.iter().map(|r| r.excess_scan_bytes).sum();
    let del_all: u64 = active.iter().map(|f| deleted_of(f).0).sum();
    let del_sel: u64 = active
        .iter()
        .filter(|f| file_ids.contains(&f.file_id))
        .map(|f| deleted_of(f).0)
        .sum();
    let selected_bytes: u64 = selected.iter().map(|r| r.bytes).sum();
    let ratio = |a: u64, b: u64| if b > 0 { a as f64 / b as f64 } else { 0.0 };
    ranking.truncate(50);
    let auto_order_by = match keys.first() {
        Some(k)
            if plan.order_by.is_empty()
                && excess_sel > 0
                && ds.meta.format != crate::model::Format::Lance =>
        {
            s.assessment
                .columns
                .iter()
                .filter(|c| c.field_id == *k)
                .map(|c| c.path.clone())
                .collect()
        }
        _ => Vec::new(),
    };
    Surgical {
        auto_order_by,
        partitioned,
        partitions: if partitioned { groups.len() as u64 } else { 1 },
        selected_files: file_ids.len() as u64,
        selected_bytes,
        files_after: 0,
        share: ratio(selected_bytes, total_bytes),
        overlap_removed: ratio(excess_sel, excess_all),
        deleted_rows_removed: ratio(del_sel, del_all),
        selected,
        ranking,
        file_ids,
    }
}
