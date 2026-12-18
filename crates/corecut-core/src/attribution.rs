//! Degradation attribution (6.0): which files changed between two snapshots
//! of a table, and which writers and partitions the metrics that got worse
//! come from. Files are matched by path; what a later snapshot added is
//! what is blamed. Also a small per-snapshot summary of writers and
//! partitions kept in the archive manifest, and the trend of a history of
//! them. Nothing here reads storage.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::archive::{ArchivePeek, Snapshot};
use crate::forensics::{footer_unread, writer_name};
use crate::metrics::fixed6;
use crate::model::{ChunkRow, Dataset, FileKind, FileRow, Reachability};
use crate::report::ColumnDiff;
use crate::scope::{UNKNOWN_WRITER, partition_label};

/// Writers and partitions named per cause.
const TOP: usize = 5;
/// Writers and partitions kept per snapshot summary.
pub const SUMMARY_TOP: usize = 10;
/// Smallest EBSF rise that counts as worse (one point).
const EBSF_STEP: f64 = 0.01;

/// A metric that got worse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    /// Live data files under a quarter of the target file size (count).
    SmallFiles,
    /// EBSF of a query key: share of the bytes a lookup reads.
    KeyOverlap,
    /// Delete-file bytes per live data byte.
    DeleteRatio,
    /// Orphan, historical-only and dead-column bytes.
    WastedBytes,
}

impl Metric {
    pub fn label(self) -> &'static str {
        match self {
            Self::SmallFiles => "small files",
            Self::KeyOverlap => "key overlap",
            Self::DeleteRatio => "delete ratio",
            Self::WastedBytes => "wasted bytes",
        }
    }
}

/// One writer's or partition's part in a cause.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Share {
    pub name: String,
    pub files: u64,
    pub bytes: u64,
    /// Of the cause's files (small files) or bytes (the others).
    #[serde(with = "fixed6")]
    pub share: f64,
}

/// A metric that got worse, and the files it is blamed on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cause {
    pub metric: Metric,
    /// The query key, for key overlap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// The metric on each side (a count, a ratio or bytes).
    #[serde(with = "fixed6")]
    pub before: f64,
    #[serde(with = "fixed6")]
    pub after: f64,
    /// The files blamed: added small files; added files whose key ranges
    /// overlap others (their bytes of that column); added delete files;
    /// files that became historical-only or orphaned.
    pub files: u64,
    pub bytes: u64,
    /// Most responsible first, at most five.
    pub writers: Vec<Share>,
    /// Empty for an unpartitioned table.
    pub partitions: Vec<Share>,
}

impl Cause {
    fn value(&self, v: f64) -> String {
        match self.metric {
            Metric::SmallFiles => format!("{v:.0}"),
            Metric::KeyOverlap | Metric::DeleteRatio => format!("{:.1}%", v * 100.0),
            Metric::WastedBytes => crate::document::bytes(v.max(0.0) as u64),
        }
    }

    /// One line naming the metric, its change and who is responsible
    /// (the CLI and CI annotations share it).
    pub fn sentence(&self) -> String {
        let what = match &self.column {
            Some(c) => format!("{} of {c}", self.metric.label()),
            None => self.metric.label().to_string(),
        };
        let mut s = format!(
            "{what} {} → {}: {} file{} ({})",
            self.value(self.before),
            self.value(self.after),
            self.files,
            if self.files == 1 { "" } else { "s" },
            crate::document::bytes(self.bytes)
        );
        let top = |label: &str, v: &[Share]| {
            v.first().map(|x| {
                format!(
                    "; {label} {} ({:.0}%, {} file{})",
                    x.name,
                    x.share * 100.0,
                    x.files,
                    if x.files == 1 { "" } else { "s" }
                )
            })
        };
        s.extend(top("writer", &self.writers));
        s.extend(top("partition", &self.partitions));
        s
    }
}

/// What changed between two snapshots, and who made it worse.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Attribution {
    /// Live data files of the after snapshot not live in the before one.
    pub added_files: u64,
    pub added_bytes: u64,
    /// Live data files of the before snapshot no longer live.
    pub removed_files: u64,
    pub removed_bytes: u64,
    /// Active delete files the after snapshot added.
    pub added_delete_files: u64,
    pub added_delete_bytes: u64,
    /// One per worse metric, in [`Metric`] order.
    pub causes: Vec<Cause>,
    /// Some blamed files were modelled from manifests without reading
    /// their footers: their writer is the commit's engine where the log
    /// records one, else `<unknown>`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sampled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

fn partitions(ds: &Dataset) -> BTreeMap<u64, String> {
    ds.fragments
        .iter()
        .filter_map(|f| f.partition.as_deref().map(|p| (f.fragment_id, p)))
        .filter(|(_, p)| !p.is_empty())
        .map(|(id, p)| (id, partition_label(p)))
        .collect()
}

fn partition_of(parts: &BTreeMap<u64, String>, f: &FileRow) -> Option<String> {
    f.fragment_id.and_then(|id| parts.get(&id)).cloned()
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

fn is_waste(r: Reachability) -> bool {
    matches!(
        r,
        Reachability::HistoricalOnly | Reachability::UnreferencedOrphan
    )
}

/// A blamed file: writer, partition, bytes.
struct Blame {
    writer: String,
    partition: Option<String>,
    bytes: u64,
    unread: bool,
}

fn tally<'a>(items: impl Iterator<Item = (&'a str, u64)>, by_files: bool) -> Vec<Share> {
    let mut m: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for (name, bytes) in items {
        let e = m.entry(name).or_default();
        e.0 += 1;
        e.1 += bytes;
    }
    let weight = |(files, bytes): (u64, u64)| if by_files { files } else { bytes };
    let total: u64 = m.values().map(|v| weight(*v)).sum();
    let mut v: Vec<Share> = m
        .into_iter()
        .map(|(name, (files, bytes))| Share {
            name: name.to_string(),
            files,
            bytes,
            share: if total == 0 {
                0.0
            } else {
                weight((files, bytes)) as f64 / total as f64
            },
        })
        .collect();
    v.sort_by(|a, b| {
        weight((b.files, b.bytes))
            .cmp(&weight((a.files, a.bytes)))
            .then(a.name.cmp(&b.name))
    });
    v.truncate(TOP);
    v
}

fn cause(
    metric: Metric,
    column: Option<String>,
    (before, after): (f64, f64),
    blamed: &[Blame],
) -> Cause {
    let by_files = metric == Metric::SmallFiles;
    let partitioned = blamed.iter().any(|b| b.partition.is_some());
    Cause {
        metric,
        column,
        before,
        after,
        files: blamed.len() as u64,
        bytes: blamed.iter().map(|b| b.bytes).sum(),
        writers: tally(
            blamed.iter().map(|b| (b.writer.as_str(), b.bytes)),
            by_files,
        ),
        partitions: if partitioned {
            tally(
                blamed
                    .iter()
                    .map(|b| (b.partition.as_deref().unwrap_or(UNPARTITIONED), b.bytes)),
                by_files,
            )
        } else {
            Vec::new()
        },
    }
}

const UNPARTITIONED: &str = "<none>";

fn ratio(n: u64, d: u64) -> f64 {
    if d == 0 { 0.0 } else { n as f64 / d as f64 }
}

/// A key interval inside a group (partition): (group, min, max).
type Interval<'a> = (&'a str, &'a [u8], &'a [u8]);

/// Which intervals of `cs` overlap another of their group.
fn overlapping(cs: &[Interval<'_>]) -> Vec<bool> {
    let mut out = vec![false; cs.len()];
    let mut order: Vec<usize> = (0..cs.len()).collect();
    order.sort_by(|&i, &j| {
        (cs[i].0, cs[i].1, cs[i].2)
            .cmp(&(cs[j].0, cs[j].1, cs[j].2))
            .then(i.cmp(&j))
    });
    for run in order.chunk_by(|&i, &j| cs[i].0 == cs[j].0) {
        // Sorted by min: an interval overlaps an earlier one when the
        // largest earlier max reaches its min, a later one when the next
        // min is within its max.
        let mut reach: Option<&[u8]> = None;
        for (p, &i) in run.iter().enumerate() {
            let (_, lo, hi) = cs[i];
            let prev = reach.is_some_and(|r| r >= lo);
            let next = run.get(p + 1).is_some_and(|&j| cs[j].1 <= hi);
            out[i] = prev || next;
            reach = Some(reach.map_or(hi, |r| r.max(hi)));
        }
    }
    out
}

/// Blame what got worse from `b` to `a` on the files `a` added. `keys`
/// are the query keys both sides were judged on; `columns` the diff's
/// per-column changes. `None` when nothing got worse.
pub fn attribute(
    b: &Snapshot,
    a: &Snapshot,
    keys: &[String],
    columns: &[ColumnDiff],
) -> Option<Attribution> {
    let (bd, ad) = (&b.dataset, &a.dataset);
    let (bt, at) = (&b.assessment.totals, &a.assessment.totals);
    let before_live: BTreeSet<&str> = bd
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.path.as_str())
        .collect();
    let after_live: BTreeSet<&str> = ad
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.path.as_str())
        .collect();
    let added: Vec<&FileRow> = ad
        .files
        .iter()
        .filter(|f| f.is_live_data() && !before_live.contains(f.path.as_str()))
        .collect();
    let removed: Vec<&FileRow> = bd
        .files
        .iter()
        .filter(|f| f.is_live_data() && !after_live.contains(f.path.as_str()))
        .collect();
    let live_delete = |f: &&FileRow| {
        is_delete(f.kind) && f.reachability == Reachability::Active && !f.is_pinned()
    };
    let before_deletes: BTreeSet<&str> = bd
        .files
        .iter()
        .filter(live_delete)
        .map(|f| f.path.as_str())
        .collect();
    let added_deletes: Vec<&FileRow> = ad
        .files
        .iter()
        .filter(live_delete)
        .filter(|f| !before_deletes.contains(f.path.as_str()))
        .collect();
    let (bparts, aparts) = (partitions(bd), partitions(ad));
    let blame = |f: &FileRow, bytes: u64| Blame {
        writer: writer_name(f),
        partition: partition_of(&aparts, f),
        bytes,
        unread: footer_unread(f),
    };

    let mut causes = Vec::new();
    let mut unread = 0u64;
    let mut blamed_total = 0u64;
    let mut push = |c: Cause, blamed: &[Blame]| {
        unread += blamed.iter().filter(|b| b.unread).count() as u64;
        blamed_total += blamed.len() as u64;
        causes.push(c);
    };

    // Small files.
    let small = a.assessment.config.r4_target_file_bytes / 4;
    let small_count = |ds: &Dataset| {
        ds.files
            .iter()
            .filter(|f| f.is_live_data() && f.size_bytes < small)
            .count() as u64
    };
    let (sb, sa) = (small_count(bd), small_count(ad));
    if sa > sb {
        let blamed: Vec<Blame> = added
            .iter()
            .filter(|f| f.size_bytes < small)
            .map(|f| blame(f, f.size_bytes))
            .collect();
        if !blamed.is_empty() {
            push(
                cause(Metric::SmallFiles, None, (sb as f64, sa as f64), &blamed),
                &blamed,
            );
        }
    }

    // Overlap of each query key: the added files whose key ranges overlap
    // another chunk's (inside their partition, when partitioned).
    let added_ids: BTreeMap<u64, &FileRow> = added.iter().map(|f| (f.file_id, *f)).collect();
    let live_ids: BTreeSet<u64> = ad
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.file_id)
        .collect();
    for key in keys {
        let Some(c) = columns.iter().find(|c| &c.path == key) else {
            continue;
        };
        let (before, after) = match (c.before_intra_ebsf, c.after_intra_ebsf) {
            (Some(x), Some(y)) => (x, y),
            _ => match (c.before_ebsf, c.after_ebsf) {
                (Some(x), Some(y)) => (x, y),
                _ => continue,
            },
        };
        if after - before < EBSF_STEP {
            continue;
        }
        let Some(field) = ad.field_by_name(key) else {
            continue;
        };
        let chunks: Vec<&ChunkRow> = ad
            .chunks
            .iter()
            .filter(|c| c.field_id == field.field_id && live_ids.contains(&c.file_id))
            .collect();
        let file_part: BTreeMap<u64, &str> = ad
            .files
            .iter()
            .filter(|f| live_ids.contains(&f.file_id))
            .map(|f| {
                (
                    f.file_id,
                    f.fragment_id
                        .and_then(|id| aparts.get(&id))
                        .map_or("", String::as_str),
                )
            })
            .collect();
        let ivs: Vec<(usize, Interval<'_>)> = chunks
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                Some((
                    i,
                    (
                        file_part.get(&c.file_id).copied().unwrap_or(""),
                        c.min_sort_key.as_deref()?,
                        c.max_sort_key.as_deref()?,
                    ),
                ))
            })
            .collect();
        let flags = overlapping(&ivs.iter().map(|x| x.1).collect::<Vec<_>>());
        let mut per_file: BTreeMap<u64, u64> = BTreeMap::new();
        for ((i, _), hit) in ivs.iter().zip(flags) {
            let ch = chunks[*i];
            if hit && added_ids.contains_key(&ch.file_id) {
                *per_file.entry(ch.file_id).or_default() += ch.compressed_bytes;
            }
        }
        let blamed: Vec<Blame> = per_file
            .into_iter()
            .map(|(id, bytes)| blame(added_ids[&id], bytes))
            .collect();
        if !blamed.is_empty() {
            push(
                cause(
                    Metric::KeyOverlap,
                    Some(key.clone()),
                    (before, after),
                    &blamed,
                ),
                &blamed,
            );
        }
    }

    // Delete ratio.
    let (db, da) = (
        ratio(bt.delete_bytes, bt.active_data_bytes),
        ratio(at.delete_bytes, at.active_data_bytes),
    );
    if da > db && !added_deletes.is_empty() {
        let blamed: Vec<Blame> = added_deletes
            .iter()
            .map(|f| blame(f, f.size_bytes))
            .collect();
        push(cause(Metric::DeleteRatio, None, (db, da), &blamed), &blamed);
    }

    // Wasted bytes: files that became historical-only or orphaned (dead
    // columns are not a file's).
    let waste = |t: &crate::rules::Totals| {
        t.orphan_bytes
            .saturating_add(t.historical_bytes)
            .saturating_add(t.dead_column_bytes)
    };
    let (wb, wa) = (waste(bt), waste(at));
    if wa > wb {
        let before_by_path: BTreeMap<&str, &FileRow> =
            bd.files.iter().map(|f| (f.path.as_str(), f)).collect();
        let blamed: Vec<Blame> = ad
            .files
            .iter()
            .filter(|f| is_waste(f.reachability))
            .filter(|f| {
                before_by_path
                    .get(f.path.as_str())
                    .is_none_or(|p| !is_waste(p.reachability))
            })
            .map(|f| {
                let was = before_by_path.get(f.path.as_str());
                Blame {
                    writer: f
                        .writer
                        .clone()
                        .or_else(|| was.and_then(|p| p.writer.clone()))
                        .unwrap_or_else(|| UNKNOWN_WRITER.into()),
                    partition: was
                        .and_then(|p| partition_of(&bparts, p))
                        .or_else(|| partition_of(&aparts, f)),
                    bytes: f.size_bytes,
                    unread: false,
                }
            })
            .collect();
        if !blamed.is_empty() {
            push(
                cause(Metric::WastedBytes, None, (wb as f64, wa as f64), &blamed),
                &blamed,
            );
        }
    }

    if causes.is_empty() {
        return None;
    }
    let sampled = unread > 0;
    Some(Attribution {
        added_files: added.len() as u64,
        added_bytes: added.iter().map(|f| f.size_bytes).sum(),
        removed_files: removed.len() as u64,
        removed_bytes: removed.iter().map(|f| f.size_bytes).sum(),
        added_delete_files: added_deletes.len() as u64,
        added_delete_bytes: added_deletes.iter().map(|f| f.size_bytes).sum(),
        causes,
        sampled,
        note: sampled.then(|| {
            format!(
                "{unread} of {blamed_total} blamed files were modelled from manifests without reading their footers: their writer is the commit's engine where the log records one, else {UNKNOWN_WRITER}"
            )
        }),
    })
}

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

/// One writer's or partition's live data in a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SummaryRow {
    pub name: String,
    pub files: u64,
    pub bytes: u64,
    pub small_files: u64,
}

/// The writers and partitions of a snapshot's live data, most small files
/// first (then bytes), ten of each: what a history timeline needs to show
/// who is making a table worse without opening every archive.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LayoutSummary {
    /// A small file is under this many bytes.
    pub small_file_bytes: u64,
    pub writers: Vec<SummaryRow>,
    /// Empty for an unpartitioned table.
    #[serde(default)]
    pub partitions: Vec<SummaryRow>,
    /// Some writers come from the commit log, not footers (see
    /// [`Attribution::sampled`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sampled: bool,
}

fn summary_rows<'a>(items: impl Iterator<Item = (&'a str, u64, bool)>) -> Vec<SummaryRow> {
    let mut m: BTreeMap<&str, SummaryRow> = BTreeMap::new();
    for (name, bytes, small) in items {
        let r = m.entry(name).or_insert_with(|| SummaryRow {
            name: name.to_string(),
            files: 0,
            bytes: 0,
            small_files: 0,
        });
        r.files += 1;
        r.bytes += bytes;
        r.small_files += u64::from(small);
    }
    let mut v: Vec<SummaryRow> = m.into_values().collect();
    v.sort_by(|a, b| {
        b.small_files
            .cmp(&a.small_files)
            .then(b.bytes.cmp(&a.bytes))
            .then(a.name.cmp(&b.name))
    });
    v.truncate(SUMMARY_TOP);
    v
}

/// The [`LayoutSummary`] of a snapshot.
pub fn layout_summary(s: &Snapshot) -> LayoutSummary {
    let ds = &s.dataset;
    let small = s.assessment.config.r4_target_file_bytes / 4;
    let parts = partitions(ds);
    let live: Vec<(&FileRow, String, Option<String>)> = ds
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| (f, writer_name(f), partition_of(&parts, f)))
        .collect();
    let partitioned = live.iter().any(|x| x.2.is_some());
    LayoutSummary {
        small_file_bytes: small,
        writers: summary_rows(
            live.iter()
                .map(|(f, w, _)| (w.as_str(), f.size_bytes, f.size_bytes < small)),
        ),
        partitions: if partitioned {
            summary_rows(live.iter().map(|(f, _, p)| {
                (
                    p.as_deref().unwrap_or(UNPARTITIONED),
                    f.size_bytes,
                    f.size_bytes < small,
                )
            }))
        } else {
            Vec::new()
        },
        sampled: live.iter().any(|x| footer_unread(x.0)),
    }
}

/// One writer or partition across a history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trend {
    pub name: String,
    /// One per snapshot, oldest first; `None` where the snapshot has no
    /// summary or the name is not among its top ten.
    pub small_files: Vec<Option<u64>>,
    pub bytes: Vec<Option<u64>>,
    /// Small files rose over at least three snapshots and never fell.
    pub growing: bool,
}

/// Writers and partitions over a history of snapshots.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryTrend {
    pub snapshots: usize,
    /// Snapshots with a summary (written by 6.0 or later).
    pub summarized: usize,
    /// Growing first, then most small files in the latest snapshot.
    pub writers: Vec<Trend>,
    pub partitions: Vec<Trend>,
    /// Writers whose small files keep growing.
    pub growing_writers: Vec<String>,
}

/// Names kept per trend list.
const TREND_TOP: usize = 20;

fn trends(
    summaries: &[Option<&LayoutSummary>],
    rows: fn(&LayoutSummary) -> &[SummaryRow],
) -> Vec<Trend> {
    let names: BTreeSet<&str> = summaries
        .iter()
        .flatten()
        .flat_map(|s| rows(s).iter().map(|r| r.name.as_str()))
        .collect();
    let mut out: Vec<Trend> = names
        .into_iter()
        .map(|name| {
            let pick = |f: fn(&SummaryRow) -> u64| -> Vec<Option<u64>> {
                summaries
                    .iter()
                    .map(|s| s.and_then(|s| rows(s).iter().find(|r| r.name == name).map(f)))
                    .collect()
            };
            let small_files = pick(|r| r.small_files);
            let known: Vec<u64> = small_files.iter().flatten().copied().collect();
            let growing = known.len() >= 3
                && known.windows(2).all(|w| w[1] >= w[0])
                && known.last() > known.first();
            Trend {
                name: name.to_string(),
                bytes: pick(|r| r.bytes),
                small_files,
                growing,
            }
        })
        .collect();
    let last = |t: &Trend| t.small_files.iter().rev().flatten().next().copied();
    out.sort_by(|a, b| {
        b.growing
            .cmp(&a.growing)
            .then(last(b).cmp(&last(a)))
            .then(a.name.cmp(&b.name))
    });
    out.truncate(TREND_TOP);
    out
}

/// Writer and partition trends of `peeks`, oldest first.
pub fn history_trend(peeks: &[ArchivePeek]) -> HistoryTrend {
    let summaries: Vec<Option<&LayoutSummary>> = peeks.iter().map(|p| p.summary.as_ref()).collect();
    let writers = trends(&summaries, |s| &s.writers);
    HistoryTrend {
        snapshots: peeks.len(),
        summarized: summaries.iter().flatten().count(),
        growing_writers: writers
            .iter()
            .filter(|t| t.growing)
            .map(|t| t.name.clone())
            .collect(),
        partitions: trends(&summaries, |s| &s.partitions),
        writers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_sweep() {
        let k = |s: &'static str| s.as_bytes();
        let cs = [
            ("", k("a"), k("c")),
            ("", k("d"), k("f")),
            ("", k("e"), k("g")),
            ("p", k("a"), k("z")),
        ];
        assert_eq!(overlapping(&cs), vec![false, true, true, false]);
    }

    #[test]
    fn tally_orders_by_weight_then_name() {
        let v = tally([("b", 10), ("a", 10), ("c", 1), ("a", 5)].into_iter(), true);
        assert_eq!(v[0].name, "a");
        assert_eq!(v[0].files, 2);
        assert_eq!(v[1].name, "b");
        assert!((v[0].share - 0.5).abs() < 1e-9);
    }
}
