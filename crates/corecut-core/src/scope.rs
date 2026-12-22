//! Scopes (spec §5.5): a slice of a loaded dataset — one partition, one
//! writer, the files written recently, or only the files a finding points
//! at — re-assessed in memory. Nothing is read again; the slice keeps the
//! active data files in scope, their fragments, their delete files and
//! their chunks, and drops everything else (historical files, orphans,
//! table metadata), so maintenance totals describe the slice alone.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::metrics::{self, fixed6};
use crate::model::{ChunkRow, Dataset, FileKind, Format, Reachability};
use crate::rules::{self, Assessment, RuleId};

/// Which part of a dataset to look at.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum Scope {
    #[default]
    All,
    /// One partition, by its JSON (`fragments.partition`).
    Partition(String),
    /// Files whose `writer` is this string (`<unknown>` for none).
    Writer(String),
    /// Files modified within this many hours of the newest data file.
    RecentHours(u64),
    /// Files a finding points at ([`dirty_files`]).
    Dirty,
}

/// Most partitions [`choices`] lists, dirtiest and largest first.
pub const MAX_PARTITION_CHOICES: usize = 1000;

/// The writer label of files without one.
pub const UNKNOWN_WRITER: &str = "<unknown>";

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All => f.write_str("all"),
            Self::Partition(p) => write!(f, "partition={p}"),
            Self::Writer(w) => write!(f, "writer={w}"),
            Self::RecentHours(h) => write!(f, "recent={h}h"),
            Self::Dirty => f.write_str("dirty"),
        }
    }
}

impl FromStr for Scope {
    type Err = CoreError;
    /// `all`, `dirty`, `writer=<s>`, `recent=<hours>[h|d]`, `partition=<json>`
    /// or `partition=k=v[/k=v…]` (Hive spelling, values as strings).
    fn from_str(s: &str) -> Result<Self> {
        let s = s.trim();
        let bad = || {
            CoreError::InvalidArgument(format!(
                "unknown scope `{s}` (all|dirty|partition=…|writer=…|recent=24h)"
            ))
        };
        match s {
            "" | "all" => return Ok(Self::All),
            "dirty" => return Ok(Self::Dirty),
            _ => {}
        }
        let (k, v) = s.split_once('=').ok_or_else(bad)?;
        match k.trim() {
            "writer" => Ok(Self::Writer(v.to_string())),
            "recent" => {
                let v = v.trim();
                let (n, mult) = match v.strip_suffix('d') {
                    Some(n) => (n, 24u64),
                    None => (v.strip_suffix('h').unwrap_or(v), 1u64),
                };
                let n: u64 = n.trim().parse().map_err(|_| bad())?;
                let hours = n.checked_mul(mult).ok_or_else(bad)?;
                Ok(Self::RecentHours(hours))
            }
            "partition" => {
                let v = v.trim();
                if v.starts_with('{') {
                    let j: serde_json::Value = serde_json::from_str(v).map_err(|_| bad())?;
                    Ok(Self::Partition(j.to_string()))
                } else {
                    let mut m = serde_json::Map::new();
                    for seg in v.split('/').filter(|x| !x.is_empty()) {
                        let (a, b) = seg.split_once('=').ok_or_else(bad)?;
                        m.insert(a.to_string(), serde_json::Value::String(b.to_string()));
                    }
                    if m.is_empty() {
                        return Err(bad());
                    }
                    Ok(Self::Partition(serde_json::Value::Object(m).to_string()))
                }
            }
            _ => Err(bad()),
        }
    }
}

/// Why a data file is dirty: the finding that points at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirtyReason {
    /// R1: a chunk's dictionary fell back to PLAIN.
    PlainFallback,
    /// R2: a chunk of an uncompressed column.
    Uncompressed,
    /// R3: a chunk of an out-of-order column overlaps another one in its
    /// partition.
    Overlap,
    /// R4: a small file.
    SmallFile,
    /// R5: a fragment no index covers.
    IndexGap,
    /// R6: a fragment with accumulated deletes.
    Deletes,
    /// R7: dead column bytes.
    DeadColumns,
}

impl DirtyReason {
    pub fn rule(self) -> RuleId {
        match self {
            Self::PlainFallback => RuleId::R1,
            Self::Uncompressed => RuleId::R2,
            Self::Overlap => RuleId::R3,
            Self::SmallFile => RuleId::R4,
            Self::IndexGap => RuleId::R5,
            Self::Deletes => RuleId::R6,
            Self::DeadColumns => RuleId::R7,
        }
    }
}

fn active_data(ds: &Dataset) -> impl Iterator<Item = &crate::model::FileRow> {
    ds.files.iter().filter(|f| f.is_live_data())
}

/// Active data files a finding of `a` points at, with the reasons. Each
/// reason counts only when its rule fired.
pub fn dirty_files(ds: &Dataset, a: &Assessment) -> BTreeMap<u64, BTreeSet<DirtyReason>> {
    let cfg = &a.config;
    let fired: BTreeMap<RuleId, &rules::Finding> = a.findings.iter().map(|f| (f.rule, f)).collect();
    let mut out: BTreeMap<u64, BTreeSet<DirtyReason>> = BTreeMap::new();
    let mut mark = |id: u64, r: DirtyReason| {
        out.entry(id).or_default().insert(r);
    };
    let active: BTreeMap<u64, &crate::model::FileRow> =
        active_data(ds).map(|f| (f.file_id, f)).collect();
    let frags: BTreeMap<u64, &crate::model::FragmentRow> =
        ds.fragments.iter().map(|f| (f.fragment_id, f)).collect();

    // Small files are worth rewriting where compaction merges them at least
    // 4:1 (inside their partition), not wherever a file is under target.
    if let Some(r4) = fired.get(&RuleId::R4) {
        let small = cfg.r4_target_file_bytes / 4;
        for g in rules::compactable_groups(ds, cfg.r4_target_file_bytes).values() {
            if g.worth_it(2) {
                for id in &g.files {
                    if active.get(id).is_some_and(|f| f.size_bytes < small) {
                        mark(*id, DirtyReason::SmallFile);
                    }
                }
            }
        }
        if r4
            .detail
            .get("row_groups_triggered")
            .and_then(|v| v.as_bool())
            == Some(true)
        {
            let mut per_file_rgs: BTreeMap<u64, BTreeMap<u32, u64>> = BTreeMap::new();
            for c in &ds.chunks {
                if active.contains_key(&c.file_id) {
                    *per_file_rgs
                        .entry(c.file_id)
                        .or_default()
                        .entry(c.unit_ordinal)
                        .or_default() += c.compressed_bytes;
                }
            }
            for (&id, rgs) in &per_file_rgs {
                let Some(f) = active.get(&id) else {
                    continue;
                };
                if f.size_bytes < cfg.r4_small_row_group_bytes {
                    continue;
                }
                let small_rgs = rgs
                    .values()
                    .filter(|&&b| b < cfg.r4_small_row_group_bytes)
                    .count();
                let bytes: u64 = rgs.values().sum();
                let ideal = bytes
                    .div_ceil((4 * cfg.r4_small_row_group_bytes).max(1))
                    .max(1);
                if small_rgs as u64 >= 4 * ideal {
                    mark(id, DirtyReason::SmallFile);
                }
            }
        }
    }
    for f in active.values() {
        let frag = f.fragment_id.and_then(|i| frags.get(&i));
        if fired.contains_key(&RuleId::R7) && f.tombstoned_bytes > 0 {
            mark(f.file_id, DirtyReason::DeadColumns);
        }
        if let Some(fr) = frag {
            if fired.contains_key(&RuleId::R6)
                && fr.row_count > 0
                && fr.deleted_rows as f64 / fr.row_count as f64 >= cfg.r6_delete_ratio
            {
                mark(f.file_id, DirtyReason::Deletes);
            }
            if fired.contains_key(&RuleId::R5) && fr.has_index_coverage == Some(false) {
                mark(f.file_id, DirtyReason::IndexGap);
            }
        }
    }

    let field_set = |r: RuleId| -> BTreeSet<i32> {
        fired
            .get(&r)
            .map(|f| f.field_ids.iter().copied().collect())
            .unwrap_or_default()
    };
    let r1 = field_set(RuleId::R1);
    let r2 = field_set(RuleId::R2);
    for c in ds.chunks.iter().filter(|c| active.contains_key(&c.file_id)) {
        if r1.contains(&c.field_id)
            && c.data_page_plain_ratio
                .is_some_and(|r| r >= cfg.r1_plain_ratio)
        {
            mark(c.file_id, DirtyReason::PlainFallback);
        }
        if r2.contains(&c.field_id) {
            let low_ratio = c.uncompressed_bytes.get().is_some_and(|u| {
                (u as f64) < c.compressed_bytes as f64 * cfg.r2_min_compression_ratio
            });
            if c.codec.as_deref() == Some("UNCOMPRESSED") || low_ratio {
                mark(c.file_id, DirtyReason::Uncompressed);
            }
        }
    }

    // Rules that fire inside one partition taken alone (what
    // `--scope partition=P` reports), even when the rest of the table
    // dilutes them: their files are dirty too.
    let computed;
    let local: &[(String, rules::Finding)] = match &a.partitions {
        Some(v) => v,
        None => {
            computed = partition_findings(ds, &a.config, &a.keys);
            &computed
        }
    };
    let mut local_r3: BTreeSet<(&str, i32)> = BTreeSet::new();
    for (p, f) in local {
        let reason = match f.rule {
            RuleId::R1 => DirtyReason::PlainFallback,
            RuleId::R2 => DirtyReason::Uncompressed,
            RuleId::R3 => {
                local_r3.extend(f.field_ids.iter().map(|id| (p.as_str(), *id)));
                continue;
            }
            RuleId::R4 => DirtyReason::SmallFile,
            RuleId::R6 => DirtyReason::Deletes,
            RuleId::R7 => DirtyReason::DeadColumns,
            _ => continue,
        };
        for id in &f.file_ids {
            if active.contains_key(id) {
                mark(*id, reason);
            }
        }
    }

    // R3: chunks (or whole-file envelopes) that overlap another in their
    // partition — in every partition when the rule fired on the table, and in
    // a partition whose own disorder fires it otherwise.
    let table_r3 = field_set(RuleId::R3);
    // Only the fields R3 marks are grouped (a wide table has thousands).
    let marked: BTreeSet<i32> = table_r3
        .iter()
        .copied()
        .chain(local_r3.iter().map(|(_, id)| *id))
        .collect();
    let groups = partition_groups_of(ds, a, Some(&marked));
    for (fid, by_part) in &groups {
        for (p, g) in by_part {
            if table_r3.contains(fid) || local_r3.contains(&(*p, *fid)) {
                for id in overlapping(g) {
                    mark(id, DirtyReason::Overlap);
                }
                for id in overlapping_files(g) {
                    mark(id, DirtyReason::Overlap);
                }
            }
        }
    }
    out
}

/// How many times partitions were assessed one by one (each snapshot does
/// it once; everything else reads [`Assessment::partitions`]).
pub static PARTITION_PASSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Fills `a.partitions` for `ds` when it is not computed.
pub fn ensure_partitions(ds: &Dataset, a: &mut Assessment) {
    if a.partitions.is_none() {
        a.partitions = Some(partition_findings(ds, &a.config, &a.keys));
    }
}

/// Rules R1–R4, R6 and R7 that fire inside each partition taken alone,
/// assessed exactly as [`slice`] assesses `Scope::Partition` (on a table
/// of two or more partitions). One pass groups the rows by partition.
pub fn partition_findings(
    ds: &Dataset,
    cfg: &rules::RuleConfig,
    keys: &crate::keys::QueryKeys,
) -> Vec<(String, rules::Finding)> {
    let cfg = cfg.for_partition();
    let Some(parts) = partition_rows(ds) else {
        return Vec::new();
    };
    PARTITION_PASSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Built and assessed one at a time: memory stays one partition's worth,
    // and the table-wide totals are summed once, not once per partition.
    let src_mod = modelled_bytes(&ds.files);
    let mut out = Vec::new();
    for (p, rows) in parts {
        let d = partition_dataset(ds, &rows, src_mod);
        for f in rules::assess_with(&d, &cfg, Some(keys)).findings {
            if matches!(
                f.rule,
                RuleId::R1 | RuleId::R2 | RuleId::R3 | RuleId::R4 | RuleId::R6 | RuleId::R7
            ) {
                out.push((p.clone(), f));
            }
        }
    }
    out
}

/// Row indices of one partition in the source dataset.
#[derive(Default)]
struct PartRows {
    fragments: Vec<usize>,
    files: Vec<usize>,
    chunks: Vec<usize>,
}

/// The rows of each partition, as [`subset`] would cut them (without
/// snapshots, which the partition rules do not read); `None` for fewer
/// than two partitions. One pass over each table.
fn partition_rows(src: &Dataset) -> Option<BTreeMap<String, PartRows>> {
    let frag_part: BTreeMap<u64, &str> = src
        .fragments
        .iter()
        .map(|f| (f.fragment_id, f.partition.as_deref().unwrap_or("")))
        .collect();
    let file_part: BTreeMap<u64, &str> = active_data(src)
        .map(|f| {
            let p = f.fragment_id.and_then(|i| frag_part.get(&i)).copied();
            (f.file_id, p.unwrap_or(""))
        })
        .collect();
    let parts: BTreeSet<&str> = file_part.values().copied().collect();
    if parts.len() < 2 {
        return None;
    }
    // Fragments holding an active data file, by partition.
    let mut frag_of: BTreeMap<u64, &str> = BTreeMap::new();
    for f in active_data(src) {
        if let Some(id) = f.fragment_id {
            frag_of.insert(id, file_part[&f.file_id]);
        }
    }
    let mut out: BTreeMap<String, PartRows> = parts
        .iter()
        .map(|p| ((*p).to_string(), PartRows::default()))
        .collect();
    for (i, f) in src.fragments.iter().enumerate() {
        if let Some(p) = frag_of.get(&f.fragment_id)
            && let Some(d) = out.get_mut(*p)
        {
            d.fragments.push(i);
        }
    }
    for (i, f) in src.files.iter().enumerate() {
        let p = match file_part.get(&f.file_id) {
            Some(p) => Some(*p),
            None if f.kind != FileKind::Data && f.reachability == Reachability::Active => {
                f.fragment_id.and_then(|i| frag_of.get(&i)).copied()
            }
            None => None,
        };
        if let Some(d) = p.and_then(|p| out.get_mut(p)) {
            d.files.push(i);
        }
    }
    for (i, c) in src.chunks.iter().enumerate() {
        if let Some(d) = file_part.get(&c.file_id).and_then(|p| out.get_mut(*p)) {
            d.chunks.push(i);
        }
    }
    Some(out)
}

/// The dataset of one partition's rows.
fn partition_dataset(src: &Dataset, rows: &PartRows, src_mod: u64) -> Dataset {
    let mut meta = src.meta.clone();
    meta.telemetry = Default::default();
    let mut d = Dataset {
        meta,
        snapshots: Vec::new(),
        fields: src.fields.clone(),
        fragments: rows
            .fragments
            .iter()
            .map(|&i| src.fragments[i].clone())
            .collect(),
        files: rows.files.iter().map(|&i| src.files[i].clone()).collect(),
        chunks: rows.chunks.iter().map(|&i| src.chunks[i].clone()).collect(),
        indices: src.indices.clone(),
        pages: Vec::new(),
    };
    if !src.pages.is_empty() {
        let ids: BTreeSet<u64> = d.files.iter().map(|f| f.file_id).collect();
        d.pages = src
            .pages
            .iter()
            .filter(|p| ids.contains(&p.file_id))
            .cloned()
            .collect();
    }
    scale_extra_bytes(&mut d.fields, src_mod, &d.files);
    d
}

/// A column out of order inside one partition by R3's thresholds.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalOverlap<'a> {
    pub partition: &'a str,
    pub field_id: i32,
    pub ebsf: f64,
    /// Compressed bytes of the column in the partition.
    pub bytes: u64,
}

/// The active chunks of each R3-eligible column, by partition.
fn partition_groups<'a>(ds: &'a Dataset, a: &Assessment) -> Groups<'a> {
    partition_groups_of(ds, a, None)
}

/// [`partition_groups`] of the fields in `only` (every eligible one for
/// `None`).
fn partition_groups_of<'a>(
    ds: &'a Dataset,
    a: &Assessment,
    only: Option<&BTreeSet<i32>>,
) -> Groups<'a> {
    let frag: BTreeMap<u64, &'a str> = ds
        .fragments
        .iter()
        .map(|f| (f.fragment_id, f.partition.as_deref().unwrap_or("")))
        .collect();
    let parts: BTreeMap<u64, &'a str> = active_data(ds)
        .map(|f| {
            let p = f.fragment_id.and_then(|i| frag.get(&i)).copied();
            (f.file_id, p.unwrap_or(""))
        })
        .collect();
    let eligible: BTreeSet<i32> = a
        .columns
        .iter()
        .filter(|c| rules::r3_eligible(c))
        .map(|c| c.field_id)
        .filter(|id| only.is_none_or(|o| o.contains(id)))
        .collect();
    if eligible.is_empty() {
        return BTreeMap::new();
    }
    let mut out: Groups<'a> = BTreeMap::new();
    for c in &ds.chunks {
        if let Some(p) = parts.get(&c.file_id)
            && eligible.contains(&c.field_id)
        {
            out.entry(c.field_id)
                .or_default()
                .entry(p)
                .or_default()
                .push(c);
        }
    }
    out
}

/// Columns out of order inside a partition, judged partition by partition
/// (only on a table of two or more partitions).
pub fn local_overlap<'a>(ds: &'a Dataset, a: &Assessment) -> Vec<LocalOverlap<'a>> {
    local_in(&partition_groups(ds, a), a)
}

type Groups<'a> = BTreeMap<i32, BTreeMap<&'a str, Vec<&'a ChunkRow>>>;

fn local_in<'a>(groups: &Groups<'a>, a: &Assessment) -> Vec<LocalOverlap<'a>> {
    let mut out = Vec::new();
    for (fid, by_part) in groups {
        if by_part.len() < 2 {
            continue;
        }
        if !a.keys.contains(*fid) {
            continue;
        }
        for (p, g) in by_part {
            if let Some(e) = rules::r3_local(&a.config, g) {
                out.push(LocalOverlap {
                    partition: p,
                    field_id: *fid,
                    ebsf: e,
                    bytes: g.iter().map(|c| c.compressed_bytes).sum(),
                });
            }
        }
    }
    out
}

/// Scale `fields[*].extra_bytes` to match the slice's share of
/// manifest-modelled active data bytes so partition/scope slices never
/// inherit whole-table `extra_bytes`.
/// Bytes of data files modelled from manifest statistics.
fn modelled_bytes(files: &[crate::model::FileRow]) -> u64 {
    files
        .iter()
        .filter(|f| {
            f.kind == FileKind::Data
                && f.reachability == Reachability::Active
                && matches!(
                    &f.probe,
                    crate::model::ProbeStatus::Skipped(r) if r == crate::formats::manifest_stats::MANIFEST
                )
        })
        .map(|f| f.size_bytes)
        .sum()
}

fn scale_extra_bytes(
    fields: &mut [crate::model::FieldRow],
    src_mod: u64,
    slice_files: &[crate::model::FileRow],
) {
    let slice_mod = modelled_bytes(slice_files);
    if src_mod == 0 || slice_mod == 0 {
        for f in fields {
            f.extra_bytes = 0;
        }
    } else if slice_mod < src_mod {
        let ratio = slice_mod as f64 / src_mod as f64;
        for f in fields {
            if f.extra_bytes > 0 {
                f.extra_bytes = (f.extra_bytes as f64 * ratio).round() as u64;
            }
        }
    }
}

/// Files holding a chunk whose interval overlaps another chunk's.
fn overlapping(chunks: &[&ChunkRow]) -> BTreeSet<u64> {
    let axis = metrics::Axis::of(chunks);
    let mut iv: Vec<(f64, f64, u64)> = chunks
        .iter()
        .filter_map(|c| {
            let (lo, hi) = (c.min_sort_key.as_ref()?, c.max_sort_key.as_ref()?);
            let (a, b) = (axis.pos(lo), axis.pos(hi));
            if !a.is_finite() || !b.is_finite() {
                return None;
            }
            Some((a.min(b), a.max(b), c.file_id))
        })
        .collect();
    overlap_sweep(&mut iv)
}

/// Files whose whole-file `[min, max]` envelope overlaps another file's
/// (catches interleaved files whose individual row groups are disjoint).
fn overlapping_files(chunks: &[&ChunkRow]) -> BTreeSet<u64> {
    let axis = metrics::Axis::of(chunks);
    let mut per_file: BTreeMap<u64, (f64, f64)> = BTreeMap::new();
    for c in chunks {
        let (Some(lo), Some(hi)) = (c.min_sort_key.as_ref(), c.max_sort_key.as_ref()) else {
            continue;
        };
        let (a, b) = (axis.pos(lo), axis.pos(hi));
        if !a.is_finite() || !b.is_finite() {
            continue;
        }
        let (lo, hi) = (a.min(b), a.max(b));
        per_file
            .entry(c.file_id)
            .and_modify(|(mlo, mhi)| {
                *mlo = mlo.min(lo);
                *mhi = mhi.max(hi);
            })
            .or_insert((lo, hi));
    }
    let mut iv: Vec<(f64, f64, u64)> = per_file
        .into_iter()
        .map(|(id, (lo, hi))| (lo, hi, id))
        .collect();
    overlap_sweep(&mut iv)
}

fn overlap_sweep(iv: &mut [(f64, f64, u64)]) -> BTreeSet<u64> {
    iv.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    let mut out = BTreeSet::new();
    let mut reach: Option<(f64, f64, u64)> = None;
    for &(lo, hi, id) in iv.iter() {
        if let Some((prev_lo, h, owner)) = reach {
            let touches_point = lo == h && (lo == hi || prev_lo == h);
            if lo < h || touches_point {
                out.insert(id);
                out.insert(owner);
            }
        }
        if reach.is_none_or(|(_, h, _)| hi > h) {
            reach = Some((lo, hi, id));
        }
    }
    out
}

/// The active data files in `scope`.
pub fn file_ids(s: &Snapshot, scope: &Scope) -> Result<BTreeSet<u64>> {
    let ds = &s.dataset;
    Ok(match scope {
        Scope::All => active_data(ds).map(|f| f.file_id).collect(),
        Scope::Partition(p) => {
            let parts = rules::file_partitions(ds);
            let pick = |label: &dyn Fn(&str) -> String| -> BTreeSet<u64> {
                let want = label(p);
                active_data(ds)
                    .filter(|f| {
                        parts
                            .get(&f.file_id)
                            .is_some_and(|x| x == p || (!x.is_empty() && label(x) == want))
                    })
                    .map(|f| f.file_id)
                    .collect()
            };
            let ids = pick(&partition_label);
            // Archives before 7.0 hold the ordinals of Iceberg time
            // transforms; either spelling selects the partition.
            if ids.is_empty() && ds.meta.format == Format::Iceberg {
                pick(&ordinal_label)
            } else {
                ids
            }
        }
        Scope::Writer(w) => active_data(ds)
            .filter(|f| f.writer.as_deref().unwrap_or(UNKNOWN_WRITER) == w)
            .map(|f| f.file_id)
            .collect(),
        Scope::RecentHours(h) => {
            let newest = active_data(ds)
                .filter_map(|f| f.mtime_ms)
                .max()
                .ok_or_else(|| {
                    CoreError::InvalidArgument(
                        "this dataset records no file modification times".into(),
                    )
                })?;
            let span = i64::try_from(*h)
                .unwrap_or(i64::MAX)
                .saturating_mul(3_600_000);
            let since = newest.saturating_sub(span);
            active_data(ds)
                .filter(|f| f.mtime_ms.is_some_and(|t| t >= since))
                .map(|f| f.file_id)
                .collect()
        }
        Scope::Dirty => dirty_files(ds, &s.assessment).into_keys().collect(),
    })
}

/// The snapshot of `scope`: the slice's dataset, assessed with the
/// archive's rule configuration. `Scope::All` is the snapshot itself.
pub fn slice(s: &Snapshot, scope: &Scope) -> Result<Snapshot> {
    if *scope == Scope::All {
        return Ok(s.clone());
    }
    let keep = file_ids(s, scope)?;
    if keep.is_empty() {
        return Err(CoreError::InvalidArgument(format!(
            "scope `{scope}` matches no active data file"
        )));
    }
    // One partition in view is judged as the dirty set judged it.
    let cfg = match scope {
        Scope::Partition(_) => s.assessment.config.for_partition(),
        _ => s.assessment.config.clone(),
    };
    Ok(subset_with(s, &keep, &cfg))
}

/// The snapshot of the given active data files.
pub fn subset(s: &Snapshot, keep: &BTreeSet<u64>) -> Snapshot {
    subset_with(s, keep, &s.assessment.config)
}

fn subset_with(s: &Snapshot, keep: &BTreeSet<u64>, cfg: &rules::RuleConfig) -> Snapshot {
    let src = &s.dataset;
    let frag_ids: BTreeSet<u64> = src
        .files
        .iter()
        .filter(|f| keep.contains(&f.file_id))
        .filter_map(|f| f.fragment_id)
        .collect();
    let files: Vec<crate::model::FileRow> = src
        .files
        .iter()
        .filter(|f| {
            keep.contains(&f.file_id)
                || (f.kind != FileKind::Data
                    && f.reachability == Reachability::Active
                    && f.fragment_id.is_some_and(|id| frag_ids.contains(&id)))
        })
        .cloned()
        .collect();
    let mut fields = src.fields.clone();
    scale_extra_bytes(&mut fields, modelled_bytes(&src.files), &files);
    let mut ds = Dataset {
        meta: src.meta.clone(),
        snapshots: src.snapshots.clone(),
        fields,
        fragments: src
            .fragments
            .iter()
            .filter(|f| frag_ids.contains(&f.fragment_id))
            .cloned()
            .collect(),
        files,
        chunks: src
            .chunks
            .iter()
            .filter(|c| keep.contains(&c.file_id))
            .cloned()
            .collect(),
        indices: src.indices.clone(),
        pages: src
            .pages
            .iter()
            .filter(|p| keep.contains(&p.file_id))
            .cloned()
            .collect(),
    };
    // Probe counters belong to the whole scan.
    ds.meta.telemetry = Default::default();
    let mut assessment = rules::assess_with(&ds, cfg, Some(&s.assessment.keys));
    assessment.partitions = Some(partition_findings(&ds, cfg, &s.assessment.keys));
    Snapshot {
        dataset: ds,
        assessment,
    }
}

/// How much of the dataset a scope holds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScopeSummary {
    pub scope: Scope,
    pub files: u64,
    pub bytes: u64,
    pub rows: u64,
    /// Share of the dataset's active data bytes.
    #[serde(with = "fixed6")]
    pub share: f64,
    /// Files and bytes a finding points at, within the scope.
    pub dirty_files: u64,
    pub dirty_bytes: u64,
}

/// One scope the dataset offers, with its size.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScopeChoice {
    pub scope: Scope,
    /// Display label: the partition's `k=v/…`, the writer, `24h`, `dirty`.
    pub label: String,
    pub files: u64,
    pub bytes: u64,
    pub dirty_bytes: u64,
    /// The rules that make its files dirty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<RuleId>,
}

/// The scopes worth offering: dirty files, the dirtiest partitions, the
/// writers, recent windows (when files have modification times).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ScopeChoices {
    pub dirty: Option<ScopeChoice>,
    pub partitions: Vec<ScopeChoice>,
    /// Number of partitions in the dataset (the list holds at most
    /// [`MAX_PARTITION_CHOICES`]).
    pub partition_count: usize,
    pub writers: Vec<ScopeChoice>,
    pub recent: Vec<ScopeChoice>,
}

/// `k=v/…` for a partition's JSON object; the JSON itself otherwise.
pub fn partition_label(json: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(json) {
        Ok(serde_json::Value::Object(m)) if !m.is_empty() => m
            .iter()
            .map(|(k, v)| match v {
                serde_json::Value::String(s) => format!("{k}={s}"),
                other => format!("{k}={other}"),
            })
            .collect::<Vec<_>>()
            .join("/"),
        _ if json.is_empty() => "<none>".into(),
        _ => json.to_string(),
    }
}

/// [`partition_label`] with dates, months and hours as the ordinals Iceberg
/// stores for them (`day=2026-01-02` → `day=20455`).
fn ordinal_label(json: &str) -> String {
    let ordinal = |v: &str| -> Option<i64> {
        let n: Vec<i64> = v
            .split('-')
            .map(|x| x.parse().ok())
            .collect::<Option<_>>()?;
        let days = |y: i64, m: i64, d: i64| {
            let d = chrono::NaiveDate::from_ymd_opt(
                y.try_into().ok()?,
                m.try_into().ok()?,
                d.try_into().ok()?,
            )?;
            Some((d - chrono::NaiveDate::default()).num_days())
        };
        match n[..] {
            [y, m] if (1..=12).contains(&m) => Some((y - 1970) * 12 + m - 1),
            [y, m, d] => days(y, m, d),
            [y, m, d, h] if (0..24).contains(&h) => Some(days(y, m, d)? * 24 + h),
            _ => None,
        }
    };
    let Ok(serde_json::Value::Object(mut m)) = serde_json::from_str(json) else {
        return partition_label(json);
    };
    for v in m.values_mut() {
        if let Some(n) = v.as_str().and_then(ordinal) {
            *v = n.into();
        }
    }
    partition_label(&serde_json::Value::Object(m).to_string())
}

/// Summary of a scope over the whole snapshot `s`.
pub fn summary(s: &Snapshot, scope: &Scope) -> Result<ScopeSummary> {
    summary_with(s, scope, &dirty_files(&s.dataset, &s.assessment))
}

/// [`summary`] with the snapshot's dirty files already known.
fn summary_with(
    s: &Snapshot,
    scope: &Scope,
    dirty: &BTreeMap<u64, BTreeSet<DirtyReason>>,
) -> Result<ScopeSummary> {
    let ids = match scope {
        Scope::Dirty => dirty.keys().copied().collect(),
        _ => file_ids(s, scope)?,
    };
    let deleted: BTreeMap<u64, u64> = s
        .dataset
        .fragments
        .iter()
        .filter(|f| f.deleted_rows > 0)
        .map(|f| (f.fragment_id, f.deleted_rows))
        .collect();
    let total: u64 = active_data(&s.dataset).map(|f| f.size_bytes).sum();
    let (mut bytes, mut rows, mut dirty_files, mut dirty_bytes) = (0, 0, 0, 0);
    for f in active_data(&s.dataset).filter(|f| ids.contains(&f.file_id)) {
        bytes += f.size_bytes;
        rows += f.row_count.unwrap_or(0).saturating_sub(
            f.fragment_id
                .and_then(|id| deleted.get(&id))
                .map_or(0, |d| *d),
        );
        if dirty.contains_key(&f.file_id) {
            dirty_files += 1;
            dirty_bytes += f.size_bytes;
        }
    }
    Ok(ScopeSummary {
        scope: scope.clone(),
        files: ids.len() as u64,
        bytes,
        rows,
        share: if total > 0 {
            bytes as f64 / total as f64
        } else {
            0.0
        },
        dirty_files,
        dirty_bytes,
    })
}

/// The scopes `s` offers.
pub fn choices(s: &Snapshot) -> ScopeChoices {
    let ds = &s.dataset;
    let dirty = dirty_files(ds, &s.assessment);
    let parts = rules::file_partitions(ds);
    #[derive(Default)]
    struct Acc {
        files: u64,
        bytes: u64,
        dirty: u64,
        rules: BTreeSet<RuleId>,
    }
    let mut by_part: BTreeMap<String, Acc> = BTreeMap::new();
    let mut by_writer: BTreeMap<String, Acc> = BTreeMap::new();
    let mut all_dirty = Acc::default();
    for f in active_data(ds) {
        let d = if dirty.contains_key(&f.file_id) {
            f.size_bytes
        } else {
            0
        };
        for acc in [
            by_part
                .entry(parts.get(&f.file_id).cloned().unwrap_or_default())
                .or_default(),
            by_writer
                .entry(f.writer.clone().unwrap_or_else(|| UNKNOWN_WRITER.into()))
                .or_default(),
        ] {
            acc.files += 1;
            acc.bytes += f.size_bytes;
            acc.dirty += d;
            if let Some(r) = dirty.get(&f.file_id) {
                acc.rules.extend(r.iter().map(|x| x.rule()));
            }
        }
        if let Some(r) = dirty.get(&f.file_id) {
            all_dirty.files += 1;
            all_dirty.bytes += d;
            all_dirty.rules.extend(r.iter().map(|x| x.rule()));
        }
    }
    let choice = |scope: Scope, label: String, a: &Acc| ScopeChoice {
        scope,
        label,
        files: a.files,
        bytes: a.bytes,
        dirty_bytes: a.dirty,
        rules: a.rules.iter().copied().collect(),
    };
    let partition_count = by_part.len();
    let mut partitions: Vec<ScopeChoice> = if partition_count >= 2 {
        by_part
            .iter()
            .map(|(p, a)| choice(Scope::Partition(p.clone()), partition_label(p), a))
            .collect()
    } else {
        Vec::new()
    };
    partitions.sort_by(|a, b| {
        b.dirty_bytes
            .cmp(&a.dirty_bytes)
            .then(b.bytes.cmp(&a.bytes))
            .then(a.label.cmp(&b.label))
    });
    partitions.truncate(MAX_PARTITION_CHOICES);
    let mut writers: Vec<ScopeChoice> = by_writer
        .iter()
        .map(|(w, a)| choice(Scope::Writer(w.clone()), w.clone(), a))
        .collect();
    writers.sort_by(|a, b| b.bytes.cmp(&a.bytes).then(a.label.cmp(&b.label)));
    let mut recent = Vec::new();
    if active_data(ds).any(|f| f.mtime_ms.is_some()) {
        for h in [24, 168] {
            if let Ok(sum) = summary_with(s, &Scope::RecentHours(h), &dirty)
                && sum.files > 0
            {
                recent.push(ScopeChoice {
                    scope: Scope::RecentHours(h),
                    label: format!("{h}h"),
                    files: sum.files,
                    bytes: sum.bytes,
                    dirty_bytes: sum.dirty_bytes,
                    rules: Vec::new(),
                });
            }
        }
    }
    ScopeChoices {
        dirty: (all_dirty.files > 0).then(|| choice(Scope::Dirty, "dirty".into(), &all_dirty)),
        partitions,
        partition_count,
        writers,
        recent,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_parse_and_print() {
        for (s, want) in [
            ("all", Scope::All),
            ("dirty", Scope::Dirty),
            (
                "writer=parquet-mr 1.13",
                Scope::Writer("parquet-mr 1.13".into()),
            ),
            ("recent=24h", Scope::RecentHours(24)),
            ("recent=2d", Scope::RecentHours(48)),
            ("recent=6", Scope::RecentHours(6)),
            (
                "partition=dt=2026-01-01/region=eu",
                Scope::Partition(r#"{"dt":"2026-01-01","region":"eu"}"#.into()),
            ),
            (
                r#"partition={"day": 19000}"#,
                Scope::Partition(r#"{"day":19000}"#.into()),
            ),
        ] {
            assert_eq!(s.parse::<Scope>().unwrap(), want, "{s}");
        }
        assert!("partition=".parse::<Scope>().is_err());
        assert!("bogus".parse::<Scope>().is_err());
        assert_eq!(Scope::RecentHours(24).to_string(), "recent=24h");
        assert_eq!(
            serde_json::to_string(&Scope::Writer("w".into())).unwrap(),
            r#"{"kind":"writer","value":"w"}"#
        );
        assert_eq!(
            serde_json::to_string(&Scope::All).unwrap(),
            r#"{"kind":"all"}"#
        );
        assert_eq!(
            partition_label(r#"{"dt":"2026-01-01","n":3}"#),
            "dt=2026-01-01/n=3"
        );
    }
}
