//! Forensics (spec §5.6): who wrote the data and how the table evolved,
//! from what a scan already recorded — `files.writer`, `files.mtime_ms`,
//! the chunks' page-index and Bloom flags, and `snapshots` (operation,
//! parent, timestamp, refs). Also the fragment × column × index matrix of
//! view 2. Nothing here reads storage.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::archive::Snapshot;
use crate::keycodec::KeyKind;
use crate::metrics::{self, fixed6};
use crate::model::{ChunkRow, Dataset, Format};
use crate::scope::{self, UNKNOWN_WRITER};

/// Active data files written by one writer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriterCohort {
    pub writer: String,
    pub files: u64,
    pub bytes: u64,
    /// Share of active data bytes.
    #[serde(with = "fixed6")]
    pub share: f64,
    pub rows: u64,
    /// Median bytes of a storage unit (row group; a Lance file's column).
    pub median_unit_bytes: Option<u64>,
    pub codecs: Vec<String>,
    pub encodings: Vec<String>,
    /// Bytes-weighted PLAIN data-page share, where encoding stats exist.
    #[serde(with = "fixed6::opt")]
    pub plain_ratio: Option<f64>,
    /// Share of chunk bytes with a page index / Bloom filter (Parquet).
    #[serde(with = "fixed6::opt")]
    pub page_index_ratio: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub bloom_ratio: Option<f64>,
    /// EBSF of the key column inside the cohort.
    #[serde(with = "fixed6::opt")]
    pub ebsf: Option<f64>,
    pub first_mtime_ms: Option<i64>,
    pub last_mtime_ms: Option<i64>,
    /// Bytes a finding points at.
    pub dirty_bytes: u64,
}

/// A slice of time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimeBucket {
    pub start_ms: i64,
    pub end_ms: i64,
    /// Commits in the bucket, by operation (snapshot timelines).
    pub commits: u64,
    pub operations: BTreeMap<String, u64>,
    /// Active data files last modified in the bucket (file timelines).
    pub files: u64,
    pub bytes: u64,
}

/// Commit rate of a table with snapshots.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Commits {
    pub snapshots: u64,
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    pub operations: BTreeMap<String, u64>,
    /// Median and 10th percentile of the time between consecutive commits.
    pub median_interval_ms: Option<i64>,
    pub p10_interval_ms: Option<i64>,
    /// Most commits within any one hour.
    pub peak_commits_per_hour: u64,
    /// Twenty or more commits less than a minute apart (median): a
    /// streaming writer committing small batches.
    pub micro_commit_storm: bool,
}

/// A branch or tag holding an old snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PinnedRef {
    pub name: String,
    pub snapshot_id: i64,
    pub timestamp_ms: Option<i64>,
    /// How much older than the current snapshot.
    pub age_ms: Option<i64>,
}

/// Writer attribution and snapshot anatomy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Forensics {
    /// The column cohort EBSF is measured on: the largest sortable one.
    pub key_column: Option<String>,
    pub cohorts: Vec<WriterCohort>,
    /// `None` for datasets without snapshots (plain Parquet).
    pub commits: Option<Commits>,
    /// Up to 48 buckets over the snapshots' timestamps, or over the data
    /// files' modification times when there are no snapshots.
    pub timeline: Vec<TimeBucket>,
    /// `"snapshots"` or `"file_mtime"` (empty without times).
    pub timeline_basis: String,
    pub pinned: Vec<PinnedRef>,
    /// Historical bytes that snapshot expiry cannot free while refs pin
    /// old snapshots (all historical bytes when any ref is pinned).
    pub historical_bytes: u64,
    /// Bytes of active data/delete files kept alive exclusively by non-current
    /// refs (tags/branches) and not in the current snapshot.
    #[serde(default)]
    pub ref_pinned_bytes: u64,
    /// The cohorts are of the files whose footers were read, a sample of a
    /// table modelled from its manifests.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub writers_sampled: bool,
}

const BUCKETS: i64 = 48;

/// `YYYY-MM-DD HH:MM` (UTC) for a millisecond timestamp, `–` without one.
pub fn format_time(ms: Option<i64>) -> String {
    ms.and_then(chrono::DateTime::from_timestamp_millis)
        .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| "–".into())
}

/// The writer a file's cohort is named after: its footer's `created_by`,
/// else the engine the commit log records for it, else [`UNKNOWN_WRITER`].
pub fn writer_name(f: &crate::model::FileRow) -> String {
    f.writer.clone().unwrap_or_else(|| UNKNOWN_WRITER.into())
}

/// A data file modelled from its manifest entry without reading its footer
/// (a large Iceberg table): its writer, if any, comes from the commit log.
pub fn footer_unread(f: &crate::model::FileRow) -> bool {
    matches!(&f.probe, crate::model::ProbeStatus::Skipped(r)
        if r == crate::formats::manifest_stats::MANIFEST)
}

fn active_data(ds: &Dataset) -> impl Iterator<Item = &crate::model::FileRow> {
    ds.files.iter().filter(|f| f.is_live_data())
}

/// The largest sortable column (not Boolean, not a lineage column).
fn key_column(s: &Snapshot) -> Option<(i32, String)> {
    // The first query key; else the largest sortable column.
    if let Some(k) = s.assessment.keys.keys.first() {
        return Some((k.field_id, k.path.clone()));
    }
    s.assessment
        .columns
        .iter()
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
        .map(|c| (c.field_id, c.path.clone()))
}

fn median_u64(mut v: Vec<u64>) -> Option<u64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some(v[v.len() / 2])
}

fn share(part: u64, whole: u64) -> Option<f64> {
    (whole > 0).then(|| part as f64 / whole as f64)
}

/// Writer cohorts and snapshot anatomy of `s`.
pub fn forensics(s: &Snapshot) -> Forensics {
    let ds = &s.dataset;
    let key = key_column(s);
    let dirty = scope::dirty_files(ds, &s.assessment);
    let parquet = matches!(
        ds.meta.format,
        Format::Parquet | Format::Iceberg | Format::Delta
    );

    let mut by_writer: BTreeMap<String, Vec<&crate::model::FileRow>> = BTreeMap::new();
    // Writers are known where footers were read: files modelled from their
    // manifests are left out of the cohorts (a sample of a large table).
    let writers_sampled = active_data(ds).any(footer_unread);
    let mut cohort_total = 0u64;
    for f in active_data(ds).filter(|f| !footer_unread(f) && f.fragment_id.is_some()) {
        cohort_total += f.size_bytes;
        by_writer.entry(writer_name(f)).or_default().push(f);
    }
    let partition_of = crate::rules::file_partitions(ds);
    let partitioned = partition_of.values().collect::<BTreeSet<_>>().len() >= 2;
    let mut chunks_of: BTreeMap<u64, Vec<&ChunkRow>> = BTreeMap::new();
    for c in &ds.chunks {
        chunks_of.entry(c.file_id).or_default().push(c);
    }
    let mut cohorts: Vec<WriterCohort> = by_writer
        .into_iter()
        .map(|(writer, files)| {
            let chunks: Vec<&ChunkRow> = files
                .iter()
                .flat_map(|f| chunks_of.get(&f.file_id).into_iter().flatten().copied())
                .collect();
            let mut units: BTreeMap<(u64, u32), u64> = BTreeMap::new();
            for c in &chunks {
                *units.entry((c.file_id, c.unit_ordinal)).or_default() += c.compressed_bytes;
            }
            let chunk_bytes: u64 = chunks.iter().map(|c| c.compressed_bytes).sum();
            let with = |p: fn(&ChunkRow) -> bool| {
                chunks
                    .iter()
                    .filter(|c| p(c))
                    .map(|c| c.compressed_bytes)
                    .sum::<u64>()
            };
            let (mut pn, mut pd) = (0f64, 0f64);
            for c in &chunks {
                if let Some(r) = c.data_page_plain_ratio {
                    pn += r * c.compressed_bytes as f64;
                    pd += c.compressed_bytes as f64;
                }
            }
            let ebsf = key.as_ref().and_then(|(fid, _)| {
                let cs: Vec<&ChunkRow> = chunks
                    .iter()
                    .filter(|c| c.field_id == *fid)
                    .copied()
                    .collect();
                if partitioned {
                    let mut groups: BTreeMap<&str, Vec<&ChunkRow>> = BTreeMap::new();
                    for c in &cs {
                        let p = partition_of.get(&c.file_id).map_or("", String::as_str);
                        groups.entry(p).or_default().push(c);
                    }
                    metrics::partition_overlap(&groups.into_values().collect::<Vec<_>>())
                        .and_then(|p| p.ebsf)
                        .or_else(|| metrics::column_overlap(&cs).ebsf)
                } else {
                    metrics::column_overlap(&cs).ebsf
                }
            });
            let bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
            WriterCohort {
                writer,
                files: files.len() as u64,
                bytes,
                share: share(bytes, cohort_total).unwrap_or(0.0),
                rows: files.iter().map(|f| f.row_count.unwrap_or(0)).sum(),
                median_unit_bytes: median_u64(units.into_values().collect()),
                // Interned names: the sets are built without a string
                // per chunk (in name order, as the names' own sets were).
                codecs: chunks
                    .iter()
                    .filter_map(|c| c.codec)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(String::from)
                    .collect(),
                encodings: chunks
                    .iter()
                    .map(|c| c.encodings)
                    .collect::<std::collections::HashSet<_>>()
                    .into_iter()
                    .flat_map(|l| l.as_slice().iter().copied())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(String::from)
                    .collect(),
                plain_ratio: (pd > 0.0).then(|| pn / pd),
                page_index_ratio: parquet
                    .then(|| share(with(|c| c.has_page_index), chunk_bytes))
                    .flatten(),
                bloom_ratio: parquet
                    .then(|| share(with(|c| c.has_bloom), chunk_bytes))
                    .flatten(),
                ebsf,
                first_mtime_ms: files.iter().filter_map(|f| f.mtime_ms).min(),
                last_mtime_ms: files.iter().filter_map(|f| f.mtime_ms).max(),
                dirty_bytes: files
                    .iter()
                    .filter(|f| dirty.contains_key(&f.file_id))
                    .map(|f| f.size_bytes)
                    .sum(),
            }
        })
        .collect();
    cohorts.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.writer.cmp(&b.writer)));

    // Commits.
    let mut snaps: Vec<&crate::model::SnapshotRow> = ds.snapshots.iter().collect();
    snaps.sort_by_key(|s| (s.timestamp_ms, s.snapshot_id));
    let times: Vec<i64> = snaps.iter().filter_map(|s| s.timestamp_ms).collect();
    // Operations only when the format records some (Lance manifests do not).
    let ops_known = snaps
        .iter()
        .any(|s| s.operation.as_deref().is_some_and(|o| o != "unknown"));
    let commits = (!snaps.is_empty()).then(|| {
        let mut gaps: Vec<i64> = times.windows(2).map(|w| (w[1] - w[0]).max(0)).collect();
        gaps.sort_unstable();
        let pick = |q: f64| {
            (!gaps.is_empty()).then(|| gaps[((gaps.len() - 1) as f64 * q).round() as usize])
        };
        let mut peak = 0u64;
        let mut j = 0;
        for i in 0..times.len() {
            while times[i] - times[j] >= 3_600_000 {
                j += 1;
            }
            peak = peak.max((i - j + 1) as u64);
        }
        let median = pick(0.5);
        Commits {
            snapshots: snaps.len() as u64,
            first_ms: times.first().copied(),
            last_ms: times.last().copied(),
            operations: snaps
                .iter()
                .filter(|_| ops_known)
                .fold(BTreeMap::new(), |mut m, s| {
                    *m.entry(s.operation.clone().unwrap_or_else(|| "unknown".into()))
                        .or_insert(0) += 1;
                    m
                }),
            median_interval_ms: median,
            p10_interval_ms: pick(0.1),
            peak_commits_per_hour: peak,
            micro_commit_storm: snaps.len() >= 20 && median.is_some_and(|m| m < 60_000),
        }
    });

    // Timeline.
    let (timeline, basis) = if times.len() >= 2 {
        let b = buckets(times[0], *times.last().unwrap_or(&times[0]));
        let mut out = b;
        for s in &snaps {
            if let Some(t) = s.timestamp_ms {
                let k = slot(&out, t);
                out[k].commits += 1;
                if ops_known {
                    *out[k]
                        .operations
                        .entry(s.operation.clone().unwrap_or_else(|| "unknown".into()))
                        .or_insert(0) += 1;
                }
            }
        }
        (out, "snapshots")
    } else {
        let mt: Vec<(i64, u64)> = active_data(ds)
            .filter_map(|f| f.mtime_ms.map(|t| (t, f.size_bytes)))
            .collect();
        match (mt.iter().map(|x| x.0).min(), mt.iter().map(|x| x.0).max()) {
            (Some(lo), Some(hi)) => {
                let mut out = buckets(lo, hi);
                for (t, b) in mt {
                    let k = slot(&out, t);
                    out[k].files += 1;
                    out[k].bytes += b;
                }
                (out, "file_mtime")
            }
            _ => (Vec::new(), ""),
        }
    };

    // Refs on snapshots other than the current one.
    let current_ts = snaps
        .iter()
        .find(|s| s.is_current)
        .and_then(|s| s.timestamp_ms);
    let mut pinned: Vec<PinnedRef> = snaps
        .iter()
        .filter(|s| !s.is_current)
        .flat_map(|s| {
            s.refs.iter().map(move |r| PinnedRef {
                name: r.clone(),
                snapshot_id: s.snapshot_id,
                timestamp_ms: s.timestamp_ms,
                age_ms: match (current_ts, s.timestamp_ms) {
                    (Some(c), Some(t)) => Some((c - t).max(0)),
                    _ => None,
                },
            })
        })
        .collect();
    pinned.sort_by(|a, b| b.age_ms.cmp(&a.age_ms).then(a.name.cmp(&b.name)));
    // Data files only another branch or tag holds (not the current
    // snapshot's, and not deletes the current table applies).
    let ref_pinned_bytes: u64 = ds
        .files
        .iter()
        .filter(|f| f.is_ref_pinned())
        .map(|f| f.size_bytes)
        .sum();

    Forensics {
        key_column: key.map(|(_, p)| p),
        cohorts,
        commits,
        timeline,
        timeline_basis: basis.into(),
        historical_bytes: if pinned.is_empty() {
            0
        } else {
            s.assessment.totals.historical_bytes
        },
        ref_pinned_bytes,
        pinned,
        writers_sampled,
    }
}

fn buckets(lo: i64, hi: i64) -> Vec<TimeBucket> {
    let span = (hi - lo).max(1);
    let n = BUCKETS.min(span).max(1);
    let w = (span + n - 1) / n;
    (0..n)
        .map(|i| TimeBucket {
            start_ms: lo + i * w,
            end_ms: lo + (i + 1) * w,
            commits: 0,
            operations: BTreeMap::new(),
            files: 0,
            bytes: 0,
        })
        .collect()
}

fn slot(b: &[TimeBucket], t: i64) -> usize {
    let w = (b[0].end_ms - b[0].start_ms).max(1);
    (((t - b[0].start_ms) / w).max(0) as usize).min(b.len() - 1)
}

// ---------------------------------------------------------------------------
// Fragment × column × index matrix
// ---------------------------------------------------------------------------

/// One fragment (Lance fragment; a Parquet or Iceberg data file).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FragmentCell {
    pub fragment_id: u64,
    pub partition: Option<String>,
    pub rows: u64,
    pub deleted_rows: u64,
    #[serde(with = "fixed6")]
    pub delete_ratio: f64,
    pub data_files: u64,
    pub data_bytes: u64,
    pub tombstoned_bytes: u64,
    /// Columns with chunks in the fragment.
    pub columns: u64,
    /// `None` without indices.
    pub index_covered: Option<bool>,
    /// The file format versions of its data files (Lance: 2.0, 2.1, …).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_versions: Vec<String>,
    /// Lance 2.1+: columns per structural encoding (`mini-block`,
    /// `full-zip`, `constant`, `blob`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub structural_encodings: BTreeMap<String, u64>,
}

/// How much of the dataset an index covers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexCoverage {
    pub name: String,
    pub kind: String,
    pub columns: Vec<String>,
    pub covered_fragments: u64,
    pub uncovered_fragments: u64,
    /// Share covered: of the live rows, or of the fragments in archives
    /// that do not count rows.
    #[serde(with = "fixed6")]
    pub coverage: f64,
    pub size_bytes: Option<u64>,
    /// Live rows inside and outside the index.
    #[serde(default)]
    pub covered_rows: Option<u64>,
    #[serde(default)]
    pub uncovered_rows: Option<u64>,
    /// Bytes a query through the index scans beside it.
    #[serde(default)]
    pub uncovered_bytes: Option<u64>,
    /// A vector (or other non-scalar) index.
    #[serde(default)]
    pub vector: bool,
}

/// View 2's matrix mode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FragmentMatrix {
    pub fragments: Vec<FragmentCell>,
    /// All fragments; `fragments` holds at most [`MATRIX_LIMIT`].
    pub fragment_count: u64,
    pub indices: Vec<IndexCoverage>,
    pub deleted_rows: u64,
    pub rows: u64,
    pub tombstoned_bytes: u64,
}

pub const MATRIX_LIMIT: usize = 2000;

/// The fragment matrix of `s`.
pub fn fragment_matrix(s: &Snapshot) -> FragmentMatrix {
    let ds = &s.dataset;
    let mut files_of: BTreeMap<u64, Vec<&crate::model::FileRow>> = BTreeMap::new();
    for f in active_data(ds) {
        if let Some(id) = f.fragment_id {
            files_of.entry(id).or_default().push(f);
        }
    }
    let mut cols_of: BTreeMap<u64, BTreeSet<i32>> = BTreeMap::new();
    let frag_of_file: BTreeMap<u64, u64> = active_data(ds)
        .filter_map(|f| f.fragment_id.map(|g| (f.file_id, g)))
        .collect();
    let mut layouts_of: BTreeMap<u64, BTreeMap<String, u64>> = BTreeMap::new();
    for c in &ds.chunks {
        if let Some(g) = frag_of_file.get(&c.file_id) {
            cols_of.entry(*g).or_default().insert(c.field_id);
            if let Some(l) = crate::formats::lance::chunk_layout(c) {
                *layouts_of
                    .entry(*g)
                    .or_default()
                    .entry(l.to_string())
                    .or_default() += 1;
            }
        }
    }
    let mut frags: Vec<&crate::model::FragmentRow> = ds
        .fragments
        .iter()
        .filter(|f| files_of.contains_key(&f.fragment_id))
        .collect();
    frags.sort_by_key(|f| f.fragment_id);
    let cells: Vec<FragmentCell> = frags
        .iter()
        .map(|f| {
            let files = files_of
                .get(&f.fragment_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            FragmentCell {
                fragment_id: f.fragment_id,
                partition: f.partition.clone(),
                rows: f.row_count,
                deleted_rows: f.deleted_rows,
                delete_ratio: if f.row_count > 0 {
                    (f.deleted_rows as f64 / f.row_count as f64).min(1.0)
                } else {
                    0.0
                },
                data_files: files.len() as u64,
                data_bytes: files.iter().map(|x| x.size_bytes).sum(),
                tombstoned_bytes: files.iter().map(|x| x.tombstoned_bytes).sum(),
                columns: cols_of.get(&f.fragment_id).map_or(0, |c| c.len() as u64),
                index_covered: f.has_index_coverage,
                file_versions: files
                    .iter()
                    .filter_map(|x| x.format_version.clone())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
                structural_encodings: layouts_of.remove(&f.fragment_id).unwrap_or_default(),
            }
        })
        .collect();
    let name_of = |id: &i32| {
        ds.fields
            .iter()
            .find(|f| f.field_id == *id)
            .map_or_else(|| format!("<field {id}>"), |f| f.path.clone())
    };
    let indices = ds
        .indices
        .iter()
        .map(|i| {
            let (inside, n) = match (i.covered_rows, i.uncovered_rows) {
                (Some(c), Some(u)) if c + u > 0 => (c, c + u),
                _ => (
                    i.covered_fragments,
                    i.covered_fragments + i.uncovered_fragments,
                ),
            };
            IndexCoverage {
                name: i.name.clone(),
                kind: i.kind.clone(),
                columns: i.fields.iter().map(name_of).collect(),
                covered_fragments: i.covered_fragments,
                uncovered_fragments: i.uncovered_fragments,
                coverage: if n > 0 { inside as f64 / n as f64 } else { 0.0 },
                size_bytes: i.size_bytes,
                covered_rows: i.covered_rows,
                uncovered_rows: i.uncovered_rows,
                uncovered_bytes: i.uncovered_bytes,
                vector: crate::sim::funnel::is_vector_index(&i.kind),
            }
        })
        .collect();
    FragmentMatrix {
        fragment_count: cells.len() as u64,
        deleted_rows: cells.iter().map(|c| c.deleted_rows).sum(),
        rows: cells.iter().map(|c| c.rows).sum(),
        tombstoned_bytes: cells.iter().map(|c| c.tombstoned_bytes).sum(),
        fragments: cells.into_iter().take(MATRIX_LIMIT).collect(),
        indices,
    }
}

/// Small files written per partition per time bucket: the partition × time
/// heat map (the Writers & History page). Partitions are those with the most
/// small files, at most [`HEAT_PARTITIONS`]; the time buckets span the small
/// files' modification times.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionHeat {
    /// A file under this size counts as small (a quarter of the rules'
    /// target file size, as R4 counts them).
    pub small_bytes: u64,
    /// The start of each bucket (ms); every bucket is `bucket_ms` long.
    pub buckets: Vec<i64>,
    pub bucket_ms: i64,
    /// The partitions shown, most small files first: their JSON and label.
    pub partitions: Vec<HeatPartition>,
    /// Partitions holding a small file, shown or not.
    pub partition_count: usize,
    /// The non-empty cells.
    pub cells: Vec<HeatCell>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HeatPartition {
    pub partition: String,
    pub label: String,
    pub files: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HeatCell {
    /// Index in [`PartitionHeat::partitions`].
    pub p: usize,
    /// Index in [`PartitionHeat::buckets`].
    pub b: usize,
    pub files: u64,
    pub bytes: u64,
}

/// Most partitions the heat map shows (as the treemaps' tiles).
pub const HEAT_PARTITIONS: usize = 120;
/// Time buckets of the heat map.
pub const HEAT_BUCKETS: usize = 24;

/// The partition × time heat map of `snap`, `None` with fewer than two
/// partitions holding small files or without modification times.
pub fn partition_heat(snap: &Snapshot) -> Option<PartitionHeat> {
    let ds = &snap.dataset;
    let small_bytes = (snap.assessment.config.r4_target_file_bytes / 4).max(1);
    let part_of: BTreeMap<u64, &str> = ds
        .fragments
        .iter()
        .filter_map(|f| f.partition.as_deref().map(|p| (f.fragment_id, p)))
        .collect();
    let small: Vec<(&str, i64, u64)> = ds
        .files
        .iter()
        .filter(|f| f.is_live_data() && f.size_bytes < small_bytes)
        .filter_map(|f| {
            let p = f.fragment_id.and_then(|i| part_of.get(&i)).copied()?;
            Some((p, f.mtime_ms?, f.size_bytes))
        })
        .collect();
    let mut per_part: BTreeMap<&str, u64> = BTreeMap::new();
    for (p, _, _) in &small {
        *per_part.entry(p).or_insert(0) += 1;
    }
    if per_part.len() < 2 {
        return None;
    }
    let mut ranked: Vec<(&str, u64)> = per_part.iter().map(|(p, n)| (*p, *n)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    ranked.truncate(HEAT_PARTITIONS);
    let index: BTreeMap<&str, usize> = ranked
        .iter()
        .enumerate()
        .map(|(i, (p, _))| (*p, i))
        .collect();
    let lo = small.iter().map(|x| x.1).min()?;
    let hi = small.iter().map(|x| x.1).max()?;
    let bucket_ms = ((hi - lo) / HEAT_BUCKETS as i64 + 1).max(60_000);
    let n = (((hi - lo) / bucket_ms) as usize + 1).min(HEAT_BUCKETS);
    let mut grid: BTreeMap<(usize, usize), (u64, u64)> = BTreeMap::new();
    for (p, at, size) in &small {
        let Some(&pi) = index.get(p) else { continue };
        let b = (((at - lo) / bucket_ms) as usize).min(n - 1);
        let c = grid.entry((pi, b)).or_insert((0, 0));
        c.0 += 1;
        c.1 += size;
    }
    Some(PartitionHeat {
        small_bytes,
        buckets: (0..n).map(|i| lo + i as i64 * bucket_ms).collect(),
        bucket_ms,
        partitions: ranked
            .iter()
            .map(|(p, files)| HeatPartition {
                partition: (*p).to_string(),
                label: scope::partition_label(p),
                files: *files,
            })
            .collect(),
        partition_count: per_part.len(),
        cells: grid
            .into_iter()
            .map(|((p, b), (files, bytes))| HeatCell { p, b, files, bytes })
            .collect(),
    })
}
