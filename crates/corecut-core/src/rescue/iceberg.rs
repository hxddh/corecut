//! Iceberg: snapshot metadata, manifest lists, manifests, data files.
//!
//! Each level leaves traces of the one above. A manifest list's header
//! names its snapshot, parent and sequence number; a manifest's name starts
//! with its commit's UUID, which its list's name ends with; a manifest list
//! counts the files and rows of every manifest, and a snapshot's summary
//! those of the whole table.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use apache_avro::types::Value as Avro;
use serde_json::{Value as Json, json};

use super::avro::{self, Header, text};
use super::{
    Found, Group, Report, RescueOptions, Size, Wanted, fit, hive_segments, is_gone, join_uri,
    new_uuid, parquet_facts, verify,
};
use crate::error::{CoreError, Result};
use crate::formats::iceberg::{
    as_i64, as_str, avro_records, is_metadata_json, load_json, metadata_file_number, read_whole,
    rec,
};
use crate::redact::scrub;
use crate::scan::ScanCtx;

/// Files (added, existing) and rows of one status in a manifest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Count {
    files: i64,
    rows: i64,
}

/// One row of a manifest list.
#[derive(Debug, Clone)]
struct Row {
    path: String,
    length: i64,
    spec: i32,
    /// 0 data, 1 deletes.
    content: i32,
    seq: i64,
    min_seq: i64,
    snapshot: i64,
    added: Count,
    existing: Count,
    deleted: Count,
    /// Whether the list recorded the counts (optional before v2).
    counted: bool,
    partitions: Avro,
    first_row_id: Option<i64>,
}

impl Row {
    fn live(&self) -> Count {
        Count {
            files: self.added.files + self.existing.files,
            rows: self.added.rows + self.existing.rows,
        }
    }
}

/// One entry of a manifest, with what it inherits filled in.
#[derive(Debug, Clone)]
struct Entry {
    status: i64,
    snapshot: i64,
    seq: i64,
    file_seq: i64,
    first_row_id: Option<i64>,
    /// 0 data, 1 position deletes, 2 equality deletes.
    content: i64,
    path: String,
    rows: u64,
    size: u64,
    /// A deletion vector's own bytes in its Puffin file, from its offset.
    blob: Option<(u64, u64)>,
    /// The data file a deletion vector covers.
    covers: Option<String>,
    encrypted: bool,
    parquet: bool,
    /// Of a file no manifest mentions: what its footer says of its columns.
    constant: HashMap<i32, Option<Vec<u8>>>,
}

/// A manifest read whole.
#[derive(Debug)]
struct Manifest {
    header: Header,
    entries: Vec<Entry>,
}

/// A manifest of the new table: a surviving one as it is, or entries to
/// write anew.
enum Part {
    Kept(Row),
    New {
        spec: i32,
        content: i32,
        header: Header,
        entries: Vec<(Entry, Avro)>,
    },
}

/// A manifest list known by its file name and header.
#[derive(Debug, Clone)]
struct ListFile {
    key: String,
    id: i64,
    parent: Option<i64>,
    seq: i64,
    first_row_id: Option<i64>,
    mtime_ms: i64,
}

fn json_i64(j: &Json, k: &str) -> Option<i64> {
    j.get(k).and_then(Json::as_i64)
}

fn list_rows(bytes: &[u8], key: &str) -> Result<Vec<Row>> {
    avro_records(bytes, key)?
        .map(|r| {
            let r = r?;
            let n = |a: &str, b: &str| as_i64(rec(&r, a).or_else(|| rec(&r, b)));
            let counts = [
                n("added_files_count", "added_data_files_count"),
                n("added_rows_count", ""),
                n("existing_files_count", "existing_data_files_count"),
                n("existing_rows_count", ""),
                n("deleted_files_count", "deleted_data_files_count"),
                n("deleted_rows_count", ""),
            ];
            let c = |i: usize| Count {
                files: counts[i].unwrap_or(0),
                rows: counts[i + 1].unwrap_or(0),
            };
            if matches!(rec(&r, "key_metadata"), Some(Avro::Bytes(b)) if !b.is_empty()) {
                return Err(encrypted());
            }
            let seq = n("sequence_number", "").unwrap_or(0);
            Ok(Row {
                path: as_str(rec(&r, "manifest_path"))
                    .ok_or_else(|| CoreError::corrupt("iceberg", key, "a row without a path"))?
                    .to_string(),
                length: n("manifest_length", "").unwrap_or(0),
                spec: n("partition_spec_id", "").unwrap_or(0) as i32,
                content: n("content", "").unwrap_or(0) as i32,
                seq,
                min_seq: n("min_sequence_number", "").unwrap_or(seq),
                snapshot: n("added_snapshot_id", "").unwrap_or(0),
                added: c(0),
                existing: c(2),
                deleted: c(4),
                // No manifest is written for no file at all.
                counted: counts[..4].iter().all(Option::is_some)
                    && counts.iter().flatten().any(|n| *n > 0),
                partitions: rec(&r, "partitions").cloned().unwrap_or(Avro::Null),
                first_row_id: n("first_row_id", ""),
            })
        })
        .collect()
}

/// The live data files, their rows, and the delete files a list counts;
/// `None` when it leaves some uncounted.
fn counted(rows: &[Row]) -> Option<[i128; 3]> {
    rows.iter().try_fold([0; 3], |[f, n, d], r| {
        let c = r.live();
        let (files, rows) = (i128::from(c.files), i128::from(c.rows));
        r.counted.then_some(if r.content == 0 {
            [f + files, n + rows, d]
        } else {
            [f, n, d + files]
        })
    })
}

/// How far what a list holds is from the totals its snapshot recorded.
fn off(s: &Json, held: [i128; 3]) -> [Option<i128>; 3] {
    let keys = ["total-data-files", "total-records", "total-delete-files"];
    std::array::from_fn(|i| summary_u64(s, keys[i]).map(|t| i128::from(t) - held[i]))
}

fn adds_up(s: &Json, held: [i128; 3]) -> bool {
    off(s, held).iter().all(|d| d.is_none_or(|d| d == 0))
}

fn encrypted() -> CoreError {
    CoreError::Unsupported("rescuing an encrypted Iceberg table".into())
}

/// Read a manifest. `row` is the list row that names it: entries inherit
/// their snapshot, sequence number and row ids from it.
fn manifest(bytes: &[u8], key: &str, row: &Row) -> Result<Manifest> {
    let header = avro::header(bytes)
        .ok_or_else(|| CoreError::corrupt("iceberg", key, "not an Avro file"))?;
    let mut next_row_id = row.first_row_id;
    let entries = avro_records(bytes, key)?
        .map(|r| entry(&r?, row, &mut next_row_id, key))
        .collect::<Result<_>>()?;
    Ok(Manifest { header, entries })
}

fn entry(r: &Avro, row: &Row, next_row_id: &mut Option<i64>, key: &str) -> Result<Entry> {
    let bad = |m: &str| CoreError::corrupt("iceberg", key, m);
    let df = rec(r, "data_file").ok_or_else(|| bad("an entry without a data file"))?;
    let n = |k: &str| as_i64(rec(df, k));
    let content = n("content").unwrap_or(0);
    let status = as_i64(rec(r, "status")).unwrap_or(1);
    let rows = n("record_count").unwrap_or(0).max(0) as u64;
    let mut first_row_id = n("first_row_id");
    if content == 0
        && status != 2
        && first_row_id.is_none()
        && let Some(next) = next_row_id
    {
        first_row_id = Some(*next);
        *next += rows as i64;
    }
    let seq = as_i64(rec(r, "sequence_number"));
    Ok(Entry {
        status,
        snapshot: as_i64(rec(r, "snapshot_id")).unwrap_or(row.snapshot),
        seq: seq.unwrap_or(row.seq),
        file_seq: as_i64(rec(r, "file_sequence_number"))
            .or(seq)
            .unwrap_or(row.seq),
        first_row_id,
        content,
        path: as_str(rec(df, "file_path"))
            .ok_or_else(|| bad("a file without a path"))?
            .to_string(),
        rows,
        size: n("file_size_in_bytes").unwrap_or(0).max(0) as u64,
        blob: n("content_offset")
            .zip(n("content_size_in_bytes"))
            .map(|(o, l)| (o.max(0) as u64, l.max(0) as u64)),
        covers: as_str(rec(df, "referenced_data_file")).map(str::to_string),
        encrypted: matches!(rec(df, "key_metadata"), Some(Avro::Bytes(b)) if !b.is_empty()),
        parquet: as_str(rec(df, "file_format")).is_none_or(|f| f.eq_ignore_ascii_case("parquet")),
        constant: HashMap::new(),
    })
}

/// The UUID in a file name: the write it belongs to.
fn write_uuid(name: &str) -> Option<&str> {
    static RE: OnceLock<regex::Regex> = OnceLock::new();
    RE.get_or_init(|| {
        regex::Regex::new("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
            .expect("a constant pattern")
    })
    .find(name)
    .map(|m| m.as_str())
}

struct Table<'a> {
    ctx: &'a ScanCtx<'a>,
    opts: &'a RescueOptions,
    md: Json,
    lists: Vec<ListFile>,
    /// Manifests by path, `None` when gone or unreadable.
    manifests: HashMap<String, Option<Arc<Manifest>>>,
    /// No metadata file is left: the table's name mapping is lost too.
    bare: bool,
}

/// How the table's metadata was arrived at.
struct Base {
    /// The metadata file `md` was read from, if any survives.
    key: Option<String>,
    /// Snapshots no surviving metadata file knows, oldest first.
    chain: Vec<ListFile>,
}

pub(super) async fn diagnose(
    ctx: &ScanCtx<'_>,
    opts: &RescueOptions,
    r: &mut Report,
) -> Result<()> {
    let mut t = Table {
        ctx,
        opts,
        md: Json::Null,
        lists: Vec::new(),
        manifests: HashMap::new(),
        bare: false,
    };
    let Some(base) = t.settle_metadata(r).await? else {
        return Ok(());
    };
    if t.md.get("encryption-keys").is_some() {
        return Err(encrypted());
    }
    let version = json_i64(&t.md, "format-version").unwrap_or(1);
    if version > 3 {
        return Err(CoreError::Unsupported(format!(
            "Iceberg format version {version}"
        )));
    }
    let Some(target) = r.version else {
        // A table without a snapshot holds no files.
        r.rows = Some(0);
        if !r.problems.is_empty() {
            t.emit(r, &base, None)?;
        }
        return Ok(());
    };
    let Some(rows) = t.rows_of(target, r).await? else {
        t.find_fallback(r, target).await?;
        return Ok(());
    };
    let parts = t.parts(target, rows, r).await?;
    if !r.blocked.is_empty() {
        t.find_fallback(r, target).await?;
        return Ok(());
    }
    if !r.problems.is_empty() {
        t.emit(r, &base, Some(parts))?;
    }
    Ok(())
}

/// The manifest lists in `metadata/` that still read, but for those of the
/// snapshots in `known`.
async fn read_lists(ctx: &ScanCtx<'_>, known: &HashSet<i64>) -> Result<Vec<ListFile>> {
    let named: Vec<(String, i64, i64)> = ctx
        .listing
        .iter()
        .filter_map(|e| {
            let id = ctx
                .rel(&e.key)?
                .strip_prefix("metadata/snap-")?
                .strip_suffix(".avro")?
                .split('-')
                .next()?
                .parse()
                .ok()
                .filter(|id| !known.contains(id))?;
            Some((e.key.clone(), id, e.mtime_ms.unwrap_or(0)))
        })
        .collect();
    let read = ctx
        .probe_all(named, |(k, _, _)| async move { read_whole(ctx, &k).await })
        .await?;
    let mut out = Vec::new();
    for ((key, id, mtime_ms), bytes) in read {
        let bytes = match bytes {
            Ok(b) => b,
            Err(e) if is_gone(&e) => continue,
            Err(e) => return Err(e),
        };
        let (Some(h), Ok(rows)) = (avro::header(&bytes), list_rows(&bytes, &key)) else {
            continue;
        };
        let n = |k: &str| text(&h, k).and_then(|v| v.parse().ok());
        out.push(ListFile {
            id: n("snapshot-id").unwrap_or(id),
            parent: n("parent-snapshot-id"),
            // Not every writer fills the header.
            seq: n("sequence-number")
                .or(rows.iter().map(|r| r.seq).max())
                .unwrap_or(0),
            first_row_id: n("first-row-id"),
            key,
            mtime_ms,
        });
    }
    // Attempts of one commit share its snapshot id: the last one counts.
    out.sort_by(|a, b| (a.seq, a.id, &a.key).cmp(&(b.seq, b.id, &b.key)));
    let mut seen = HashSet::new();
    out.reverse();
    out.retain(|l| seen.insert(l.id));
    out.reverse();
    Ok(out)
}

fn known(md: &Json) -> HashSet<i64> {
    snapshots(md)
        .filter_map(|s| json_i64(s, "snapshot-id"))
        .collect()
}

fn current(md: &Json) -> Option<i64> {
    json_i64(md, "current-snapshot-id").filter(|v| *v >= 0)
}

/// The lists of commits that metadata `md` does not know and that came
/// after it.
fn newer(lists: &[ListFile], md: &Json) -> Vec<ListFile> {
    let known = known(md);
    let last_seq = json_i64(md, "last-sequence-number").unwrap_or(0);
    let v1 = json_i64(md, "format-version") == Some(1);
    lists
        .iter()
        .filter(|l| !known.contains(&l.id) && (v1 || l.seq > last_seq))
        .cloned()
        .collect()
}

/// What says that the metadata file `key`, the newest one on storage, is not
/// the table's last: the version hint, or manifest lists of later commits.
pub(crate) async fn later_commit(
    ctx: &ScanCtx<'_>,
    key: &str,
    md: &Json,
    hinted: Option<u64>,
) -> Result<Option<String>> {
    let n = key.rsplit('/').next().and_then(metadata_file_number);
    if let (Some(h), Some(n)) = (hinted, n) {
        return Ok((h > n).then(|| format!("version-hint.text names v{h}, which is gone")));
    }
    let lists = newer(&read_lists(ctx, &known(md)).await?, md);
    // Version 1 has no sequence numbers: only what builds on this file counts.
    let v1 = json_i64(md, "format-version") == Some(1);
    let count = lists
        .iter()
        .filter(|l| !v1 || l.parent == current(md))
        .count();
    Ok((count > 0).then(|| {
        format!("{count} newer manifest list(s) are on storage that no metadata file knows")
    }))
}

fn snapshots(md: &Json) -> impl Iterator<Item = &Json> {
    md.get("snapshots")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
}

impl Table<'_> {
    fn number(&self, key: &str) -> Option<u64> {
        metadata_file_number(key.rsplit('/').next()?)
    }

    /// Find the newest metadata, or put it together, and the snapshot to
    /// judge ([`Report::version`]). `None`: blocked.
    async fn settle_metadata(&mut self, r: &mut Report) -> Result<Option<Base>> {
        let ctx = self.ctx;
        let mut files: Vec<(u64, String)> = ctx
            .listing
            .iter()
            .filter(|e| ctx.rel(&e.key).is_some_and(is_metadata_json))
            .map(|e| (self.number(&e.key).unwrap_or(0), e.key.clone()))
            .collect();
        files.sort();
        // What the table should be at, when something says so: the number of
        // the metadata file its catalog or its version hint names.
        let mut named: Option<u64> = None;
        let mut settled = false;
        let mut found: Option<(String, Json)> = None;
        if let Some(m) = &ctx.opts.metadata {
            let key = ctx.reach(m).ok_or_else(|| {
                CoreError::Unsupported(format!("metadata file {} is in another store", scrub(m)))
            })?;
            match load_json(ctx, &key).await {
                Ok(j) => {
                    found = Some((key, j));
                    settled = true;
                }
                Err(e) if is_gone(&e) => {
                    r.problem("metadata", m, "the table's current metadata file is gone");
                    named = self.number(&key);
                    files.retain(|(n, k)| *k != key && named.is_none_or(|m| *n < m));
                }
                Err(e) => return Err(e),
            }
        } else {
            let hint = ctx.key("metadata/version-hint.text");
            let hinted: Option<u64> = match ctx.listed(&hint) {
                Some(_) => String::from_utf8_lossy(&read_whole(ctx, &hint).await?)
                    .trim()
                    .parse()
                    .ok(),
                None => None,
            };
            let last = files.last().map(|f| f.0).unwrap_or(0);
            if let Some(h) = hinted {
                if h > last {
                    r.problem(
                        "metadata",
                        &format!("metadata/v{h}.metadata.json"),
                        "named by version-hint.text, and gone",
                    );
                    named = Some(h);
                } else {
                    // In a table without a catalog the metadata file is the
                    // commit: nothing newer than it was committed.
                    settled = true;
                }
            }
        }
        let mut twins = false;
        while found.is_none()
            && let Some((n, key)) = files.pop()
        {
            match load_json(ctx, &key).await {
                Ok(mut j) => {
                    let mut key = key;
                    let rank = |j: &Json| {
                        (
                            json_i64(j, "last-sequence-number").unwrap_or(0),
                            json_i64(j, "last-updated-ms").unwrap_or(0),
                        )
                    };
                    for (_, k) in files.iter().filter(|f| f.0 == n) {
                        if let Ok(other) = load_json(ctx, k).await {
                            twins |=
                                other.get("current-snapshot-id") != j.get("current-snapshot-id");
                            if rank(&other) > rank(&j) {
                                (key, j) = (k.clone(), other);
                            }
                        }
                    }
                    found = Some((key, j));
                }
                Err(e) if is_gone(&e) => {
                    r.problem("metadata", &key, "the metadata file is damaged");
                    if n > 0 {
                        named = named.max(Some(n));
                    }
                }
                Err(e) => return Err(e),
            }
        }
        let Some((key, md)) = found else {
            return self.without_metadata(r).await;
        };
        self.md = md;
        let known = known(&self.md);
        let current = current(&self.md);
        let v1 = json_i64(&self.md, "format-version") == Some(1);
        self.lists = read_lists(ctx, &known).await?;
        let newer = newer(&self.lists, &self.md);
        // The commits that build on the snapshot this metadata ends at.
        let mut chain: Vec<ListFile> = Vec::new();
        let mut forked = false;
        loop {
            let tip = chain.last().map(|l| l.id).or(current);
            let mut next = newer.iter().filter(|l| l.parent == tip);
            let Some(l) = next.next() else { break };
            if next.next().is_some() {
                forked = true;
                break;
            }
            if chain.iter().any(|c| c.id == l.id) {
                break;
            }
            chain.push(l.clone());
        }
        let base_n = self.number(&key);
        if let Some(id) = self.opts.version {
            if known.contains(&id) {
                chain.clear();
            } else if let Some(i) = chain.iter().position(|l| l.id == id) {
                chain.truncate(i + 1);
            } else {
                return Err(CoreError::InvalidArgument(format!(
                    "snapshot {id} is neither in {} nor built on it",
                    scrub(key.rsplit('/').next().unwrap_or(&key))
                )));
            }
            if Some(id) != current && r.problems.is_empty() {
                r.problem(
                    "metadata",
                    &key,
                    format!("snapshot {id} was asked for; this file's current one is {current:?}"),
                );
            }
            r.version = Some(id);
        } else if let Some(n) = named {
            let gap = base_n.map(|b| n.saturating_sub(b));
            let other_refs = self
                .md
                .get("refs")
                .and_then(Json::as_object)
                .is_some_and(|o| o.keys().any(|k| k != "main"));
            if forked || twins || other_refs || gap != Some(chain.len() as u64) {
                r.blocked.push(format!(
                    "{} metadata file(s) after {} are lost, and {} surviving manifest list(s) follow from it{}: which one the table ended at is not certain. Pass --snapshot with one of the choices",
                    gap.map_or("some".into(), |g| g.to_string()),
                    scrub(key.rsplit('/').next().unwrap_or(&key)),
                    chain.len(),
                    if other_refs { ", of which some may belong to a branch" } else { "" },
                ));
                self.choices(r, current, &newer);
                return Ok(None);
            }
            r.version = chain.last().map(|l| l.id).or(current);
        } else {
            let tip = if v1 { chain.clone() } else { newer.clone() };
            if !settled && !tip.is_empty() {
                r.problem(
                    "metadata",
                    &key,
                    format!(
                        "{} newer manifest list(s) are on storage that no metadata file knows",
                        tip.len()
                    ),
                );
                r.blocked.push(
                    "either the newest metadata file is lost, or a commit never finished: only the catalog knows. Pass --metadata with the path the catalog names (there or not), or --snapshot with one of the choices".into(),
                );
                self.choices(r, current, &newer);
                r.tip = current;
                return Ok(None);
            }
            chain.clear();
            r.version = current;
        }
        if !chain.is_empty() {
            if let Some(why) = self.adopt(&chain).await? {
                r.blocked.push(why);
                return Ok(None);
            }
            r.notes.push(format!(
                "{} snapshot(s) were put back from their manifest lists; a change of properties, sort order or branches made after {} is not recoverable",
                chain.len(),
                scrub(key.rsplit('/').next().unwrap_or(&key)),
            ));
        }
        Ok(Some(Base {
            key: Some(key),
            chain,
        }))
    }

    /// The snapshots a caller may choose from.
    fn choices(&self, r: &mut Report, current: Option<i64>, newer: &[ListFile]) {
        if let Some(c) = current {
            r.notes.push(format!(
                "--snapshot {c}: the newest snapshot a surviving metadata file records"
            ));
        }
        for l in newer {
            let at = chrono::DateTime::from_timestamp_millis(l.mtime_ms)
                .map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_default();
            r.notes.push(format!(
                "--snapshot {}: from its manifest list, sequence number {}, written {at}",
                l.id, l.seq
            ));
        }
    }

    /// No metadata file is left: manifests' headers hold the schema and the
    /// partition spec they were written with.
    async fn without_metadata(&mut self, r: &mut Report) -> Result<Option<Base>> {
        if r.problems.is_empty() {
            r.problem("metadata", "metadata/", "no metadata file is left");
        }
        self.lists = read_lists(self.ctx, &HashSet::new()).await?;
        if self.lists.is_empty() {
            r.blocked.push(
                "neither a metadata file nor a manifest list is left: nothing records which files the table held".into(),
            );
            return Ok(None);
        }
        let Some(id) = self.opts.version else {
            r.blocked.push(
                "no metadata file is left, so nothing says which snapshot was current. Pass --snapshot with one of the choices (the last commit has the highest sequence number, unless it never finished)".into(),
            );
            self.choices(r, None, &self.lists.clone());
            return Ok(None);
        };
        let Some(list) = self.lists.iter().find(|l| l.id == id).cloned() else {
            return Err(CoreError::InvalidArgument(format!(
                "no manifest list of snapshot {id} is left"
            )));
        };
        let bytes = read_whole(self.ctx, &list.key).await?;
        let header = avro::header(&bytes).unwrap_or_default();
        let version: i64 = text(&header, "format-version")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);
        self.md = json!({
            "format-version": version,
            "table-uuid": new_uuid()?,
            "location": "",
            "last-sequence-number": 0,
            "last-updated-ms": 0,
            "last-column-id": 0,
            "schemas": [],
            "current-schema-id": -1,
            "partition-specs": [],
            "default-spec-id": 0,
            "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
            "properties": {},
            "snapshots": [],
        });
        if version >= 3 {
            self.md["next-row-id"] = json!(0);
        }
        r.version = Some(id);
        let chain = vec![list];
        if let Some(why) = self.adopt(&chain).await? {
            r.blocked.push(why);
            return Ok(None);
        }
        if self.md["schemas"].as_array().is_none_or(Vec::is_empty) {
            r.blocked
                .push("no manifest is left to take the table's schema from".into());
            return Ok(None);
        }
        // Room for columns that came and went without leaving a manifest.
        self.md["last-column-id"] = json!(json_i64(&self.md, "last-column-id").unwrap_or(0) + 1000);
        self.bare = true;
        r.notes.push(
            "schema and partition spec come from the manifests; a schema change made after the last write, table properties, sort order, branches and tags are not recoverable".into(),
        );
        Ok(Some(Base { key: None, chain }))
    }

    /// Add snapshots that only their manifest lists record to the metadata,
    /// with the schemas and partition specs their manifests carry.
    /// Why it cannot be done, when it cannot.
    async fn adopt(&mut self, chain: &[ListFile]) -> Result<Option<String>> {
        // Column ids of every schema on record count, so that a new column
        // never takes the id of a dropped one.
        let all: Vec<String> = self.manifest_files();
        let ctx = self.ctx;
        let headers = ctx
            .probe_all(all, |k| async move {
                Ok(avro::header(&read_whole(ctx, &k).await?).unwrap_or_default())
            })
            .await?;
        let headers: HashMap<String, Header> = headers
            .into_iter()
            .filter_map(|(k, h)| Some((k, h.ok()?)))
            .collect();
        for h in headers.values() {
            self.learn(h);
        }
        for l in chain {
            let bytes = read_whole(ctx, &l.key).await?;
            let rows = list_rows(&bytes, &l.key)?;
            if self.torn(l, &rows).await? {
                return Ok(Some(format!(
                    "the manifest list of snapshot {} seems cut short, and the totals that would tell were in a metadata file that is lost. Pass --snapshot with an earlier one",
                    l.id
                )));
            }
            // The newest schema the snapshot wrote with.
            let schema = rows
                .iter()
                .filter(|m| m.snapshot == l.id)
                .filter_map(|m| headers.get(&ctx.reach(&m.path)?))
                .filter_map(schema_id)
                .chain(
                    (self.md["current-schema-id"] == json!(-1))
                        .then(|| {
                            rows.iter()
                                .filter_map(|m| headers.get(&ctx.reach(&m.path)?))
                                .filter_map(schema_id)
                                .max()
                        })
                        .flatten(),
                )
                .max();
            if let Some(s) = schema {
                self.md["current-schema-id"] = json!(s);
            }
            let spec = rows
                .iter()
                .filter(|m| m.snapshot == l.id && m.content == 0)
                .map(|m| m.spec)
                .max();
            if let Some(s) = spec {
                self.md["default-spec-id"] = json!(s);
            }
            let mut totals = [0u64; 7];
            let mut op = "append";
            // Of a manifest that is lost, only what the list counts is known.
            let mut known = true;
            for m in &rows {
                if m.deleted.files > 0 || (m.content == 1 && m.snapshot == l.id) {
                    op = "overwrite";
                }
                if let Some(man) = self.manifest_of(m).await? {
                    for e in man.entries.iter().filter(|e| e.status != 2) {
                        tally(&mut totals, e);
                    }
                } else {
                    known = false;
                }
            }
            let mut summary = summary(op, &totals);
            if !known && let Some(o) = summary.as_object_mut() {
                o.retain(|k, _| !k.starts_with("total-"));
                if let Some([files, n, deletes]) = counted(&rows) {
                    o.insert("total-data-files".into(), json!(files.to_string()));
                    o.insert("total-records".into(), json!(n.to_string()));
                    o.insert("total-delete-files".into(), json!(deletes.to_string()));
                }
            }
            let ts = l
                .mtime_ms
                .max(json_i64(&self.md, "last-updated-ms").unwrap_or(0) + 1);
            let mut s = json!({
                "snapshot-id": l.id,
                "sequence-number": l.seq,
                "timestamp-ms": ts,
                "summary": summary,
                "manifest-list": self.uri_of(&l.key),
                "schema-id": self.md["current-schema-id"],
            });
            if let Some(p) = l.parent {
                s["parent-snapshot-id"] = json!(p);
            }
            if json_i64(&self.md, "format-version") == Some(3) {
                let first = l
                    .first_row_id
                    .or_else(|| json_i64(&self.md, "next-row-id"))
                    .unwrap_or(0);
                let end = rows
                    .iter()
                    .filter_map(|m| Some(m.first_row_id? + m.live().rows))
                    .max()
                    .unwrap_or(first)
                    .max(first);
                s["first-row-id"] = json!(first);
                s["added-rows"] = json!(end - first);
                self.md["next-row-id"] = json!(end);
            }
            if self.md.get("snapshots").is_none() {
                self.md["snapshots"] = json!([]);
            }
            if let Some(a) = self.md["snapshots"].as_array_mut() {
                a.push(s);
            }
            self.md["last-sequence-number"] = json!(l.seq);
            self.md["last-updated-ms"] = json!(ts);
        }
        Ok(None)
    }

    /// Take in the schema and partition spec of a manifest's header.
    fn learn(&mut self, h: &Header) {
        if let Some(mut s) = text(h, "schema").and_then(|s| serde_json::from_str::<Json>(s).ok()) {
            let id = schema_id(h).unwrap_or(0);
            s["schema-id"] = json!(id);
            let last = json_i64(&self.md, "last-column-id")
                .unwrap_or(0)
                .max(max_column_id(&s));
            self.md["last-column-id"] = json!(last);
            if self.md.get("schemas").is_none() {
                self.md["schemas"] = json!([]);
            }
            if let Some(a) = self.md["schemas"].as_array_mut()
                && !a.iter().any(|x| json_i64(x, "schema-id") == Some(id))
            {
                a.push(s);
            }
        }
        if let Some(f) =
            text(h, "partition-spec").and_then(|s| serde_json::from_str::<Json>(s).ok())
        {
            let f = f.get("fields").cloned().unwrap_or(f);
            let id = text(h, "partition-spec-id")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0);
            let last = f
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|x| json_i64(x, "field-id"))
                .max()
                .max(json_i64(&self.md, "last-partition-id"));
            self.md["last-partition-id"] = json!(last.unwrap_or(999));
            if let Some(a) = self
                .md
                .get_mut("partition-specs")
                .and_then(Json::as_array_mut)
                && !a.iter().any(|x| json_i64(x, "spec-id") == Some(id))
            {
                a.push(json!({"spec-id": id, "fields": f}));
            }
        }
    }

    /// The manifests on storage, referenced or not.
    fn manifest_files(&self) -> Vec<String> {
        self.ctx
            .listing
            .iter()
            .filter(|e| {
                self.ctx.rel(&e.key).is_some_and(|r| {
                    r.starts_with("metadata/")
                        && r.ends_with(".avro")
                        && !r.starts_with("metadata/snap-")
                })
            })
            .map(|e| e.key.clone())
            .collect()
    }

    /// A key under the table as its own metadata writes paths.
    fn uri_of(&self, key: &str) -> String {
        let rel = self.ctx.rel(key).unwrap_or(key);
        let own = self.md.get("location").and_then(Json::as_str).filter(|l| {
            self.ctx.reach(l).is_some_and(|k| {
                k.trim_end_matches('/') == self.ctx.root_key && !self.ctx.root_key.is_empty()
            })
        });
        join_uri(own.unwrap_or(&self.opts.source), rel)
    }

    async fn manifest_of(&mut self, row: &Row) -> Result<Option<Arc<Manifest>>> {
        if let Some(m) = self.manifests.get(&row.path) {
            return Ok(m.clone());
        }
        self.load_manifests(std::slice::from_ref(row)).await?;
        Ok(self.manifests.get(&row.path).cloned().flatten())
    }

    async fn load_manifests(&mut self, rows: &[Row]) -> Result<()> {
        let ctx = self.ctx;
        let todo: Vec<Row> = rows
            .iter()
            .filter(|r| !self.manifests.contains_key(&r.path))
            .cloned()
            .collect();
        let read = ctx
            .probe_all(todo, |row| async move {
                let key = ctx.reach(&row.path).ok_or_else(|| {
                    CoreError::Unsupported(format!("{} is in another store", scrub(&row.path)))
                })?;
                let bytes = read_whole(ctx, &key).await?;
                let complete = bytes.len() as i64 == row.length;
                crate::scan::decode(move || Ok((manifest(&bytes, &key, &row)?, complete))).await
            })
            .await?;
        for (row, m) in read {
            let m = match m {
                Ok((m, complete)) => {
                    let live: Vec<&Entry> = m.entries.iter().filter(|e| e.status != 2).collect();
                    // A file cut at a block boundary still reads: its size or
                    // its counts must be the ones recorded.
                    let whole = complete
                        || (row.counted
                            && live.len() as i64 == row.live().files
                            && live.iter().map(|e| e.rows).sum::<u64>() as i64 == row.live().rows);
                    if m.entries.iter().any(|e| e.encrypted) {
                        return Err(encrypted());
                    }
                    whole.then(|| Arc::new(m))
                }
                Err(e) if is_gone(&e) => None,
                Err(e) => return Err(e),
            };
            self.manifests.insert(row.path, m);
        }
        Ok(())
    }

    fn snapshot(&self, id: i64) -> Option<&Json> {
        snapshots(&self.md).find(|s| json_i64(s, "snapshot-id") == Some(id))
    }

    /// The manifest list rows of a snapshot, rebuilt when the list is gone.
    /// Whether the file at `path` is not there but in this directory, where
    /// the metadata does not look for it.
    fn moved(&self, path: &str) -> bool {
        let key = self.ctx.reach(path);
        let name = path.rsplit('/').next().unwrap_or(path);
        key.is_none_or(|k| self.ctx.rel(&k).is_none())
            && self
                .ctx
                .listed(&self.ctx.key(&format!("metadata/{name}")))
                .is_some()
    }

    /// `None`: blocked.
    async fn rows_of(&mut self, id: i64, r: &mut Report) -> Result<Option<Vec<Row>>> {
        // From the snapshot up to the nearest ancestor whose list reads.
        let mut lost: Vec<Json> = Vec::new();
        // The snapshot's own list, where it reads but was cut short: used as
        // it is when no better one can be put together.
        let mut cut: Option<Vec<Row>> = None;
        let found = r.problems.len();
        let mut at = Some(id);
        let mut rows = loop {
            let Some(s) = at.and_then(|i| self.snapshot(i)).cloned() else {
                if at.is_some() {
                    if cut.is_some() {
                        r.problems.truncate(found);
                        return Ok(cut);
                    }
                    r.blocked.push(format!(
                        "the manifest list of snapshot {id} is lost, and so is every list it could be rebuilt from"
                    ));
                    return Ok(None);
                }
                break Vec::new();
            };
            let Some(path) = s.get("manifest-list").and_then(Json::as_str) else {
                return Err(CoreError::Unsupported(
                    "a snapshot that lists its manifests inline (Iceberg v1)".into(),
                ));
            };
            let read = match self.ctx.reach(path) {
                Some(k) => match read_whole(self.ctx, &k).await {
                    Ok(b) => list_rows(&b, &k),
                    Err(e) => Err(e),
                },
                None => Err(CoreError::Unsupported(format!(
                    "{} is in another store",
                    scrub(path)
                ))),
            };
            match read {
                Ok(rows) => {
                    let held = counted(&rows).filter(|c| !adds_up(&s, *c));
                    match held {
                        Some(c) if !self.miscounted(&s, c).await? => {
                            r.problem(
                                "manifest_list",
                                path,
                                "cut short: it lists less, or other, than the snapshot recorded",
                            );
                            if lost.is_empty() {
                                cut = Some(rows);
                            }
                            at = json_i64(&s, "parent-snapshot-id");
                            lost.push(s);
                        }
                        _ => break rows,
                    }
                }
                Err(e) if is_gone(&e) && self.moved(path) => {
                    let from = self.md["location"].as_str().unwrap_or(path);
                    let here = self.ctx.loc.display_safe();
                    r.problem(
                        "metadata",
                        path,
                        "the table was copied or moved here, and its metadata still names files where it was",
                    );
                    r.blocked.push(format!(
                        "Iceberg metadata holds full paths, so no engine opens the table here, and a rescue cannot change them all. Copy it back to {0}, or register a copy made with Spark's rewrite_table_path. `corecut check --rewrite-prefix {0}={here}` checks the files that are here",
                        scrub(from),
                    ));
                    return Ok(None);
                }
                Err(e) if is_gone(&e) => {
                    r.problem(
                        "manifest_list",
                        path,
                        format!(
                            "of snapshot {}",
                            json_i64(&s, "snapshot-id").unwrap_or_default()
                        ),
                    );
                    at = json_i64(&s, "parent-snapshot-id");
                    lost.push(s);
                }
                Err(e) => return Err(e),
            }
        };
        while let Some(s) = lost.pop() {
            match self.rebuild_list(&s, rows).await? {
                Ok(v) => rows = v,
                Err(_) if cut.is_some() => {
                    r.problems.truncate(found);
                    return Ok(cut);
                }
                Err(why) => {
                    r.blocked.push(why);
                    return Ok(None);
                }
            }
        }
        Ok(Some(rows))
    }

    /// A lost manifest list, from its parent's rows and the manifests its
    /// commit wrote.
    async fn rebuild_list(
        &mut self,
        s: &Json,
        parent: Vec<Row>,
    ) -> Result<std::result::Result<Vec<Row>, String>> {
        let id = json_i64(s, "snapshot-id").unwrap_or(0);
        let seq = json_i64(s, "sequence-number").unwrap_or(0);
        let path = s["manifest-list"].as_str().unwrap_or_default().to_string();
        let blocked = |why: &str| {
            Ok(Err(format!(
                "the manifest list of snapshot {id} cannot be rebuilt: {why}"
            )))
        };
        let (dir, name) = path.rsplit_once('/').unwrap_or(("", &path));
        let Some(uuid) = write_uuid(name) else {
            return blocked("its name does not carry its commit's id");
        };
        let mut own = Vec::new();
        for key in self.manifest_files() {
            let file = key.rsplit('/').next().unwrap_or(&key).to_string();
            if !file.starts_with(&format!("{uuid}-m")) {
                continue;
            }
            let mut row = Row {
                path: format!("{dir}/{file}"),
                length: self.ctx.listed(&key).map_or(0, |e| e.size as i64),
                spec: 0,
                content: 0,
                seq,
                min_seq: seq,
                snapshot: id,
                added: Count::default(),
                existing: Count::default(),
                deleted: Count::default(),
                counted: false,
                partitions: Avro::Null,
                first_row_id: None,
            };
            let Some(m) = self.manifest_of(&row).await? else {
                return blocked("one of the manifests its commit wrote is damaged");
            };
            row.content = i32::from(text(&m.header, "content") == Some("deletes"));
            row.spec = text(&m.header, "partition-spec-id")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            for e in &m.entries {
                let c = match e.status {
                    1 => &mut row.added,
                    2 => &mut row.deleted,
                    _ => &mut row.existing,
                };
                c.files += 1;
                c.rows += e.rows as i64;
                if e.status != 2 {
                    row.min_seq = row.min_seq.min(e.seq);
                }
            }
            row.counted = true;
            own.push(row);
        }
        // A snapshot's first row id is that of its first new manifest; the
        // order of several is not on record.
        let (data, fresh): (Vec<usize>, _) = (
            (0..own.len()).filter(|i| own[*i].content == 0).collect(),
            json_i64(s, "first-row-id"),
        );
        if let ([one], Some(first)) = (data.as_slice(), fresh) {
            own[*one].first_row_id = Some(first);
            // Its entries inherit row ids: read it again with them.
            self.manifests.remove(&own[*one].path);
        }
        // Parent manifests the commit wrote anew are superseded.
        let mut moved: HashSet<FileId> = HashSet::new();
        let (mut added, mut removed, mut added_deletes) = (0u64, 0u64, 0u64);
        for row in &own.clone() {
            if let Some(m) = self.manifest_of(row).await? {
                for e in &m.entries {
                    match (e.status, e.content) {
                        (1, 0) => added += 1,
                        (1, _) => added_deletes += 1,
                        (s, c) => {
                            removed += u64::from(s == 2 && c == 0);
                            moved.insert(file_id(e));
                        }
                    }
                }
            }
        }
        self.load_manifests(&parent).await?;
        let mut rows = Vec::new();
        for row in parent {
            if let Some(m) = self.manifests.get(&row.path).cloned().flatten() {
                let live: Vec<_> = m.entries.iter().filter(|e| e.status != 2).collect();
                let gone = live.iter().filter(|e| moved.contains(&file_id(e))).count();
                if gone > 0 && gone < live.len() {
                    return blocked("a manifest of its parent is only partly rewritten");
                }
                if gone > 0 {
                    continue;
                }
            }
            rows.push(row);
        }
        own.retain(|r| r.live().files > 0);
        own.extend(rows);
        // The summary must agree, in what the commit did and in the totals.
        let sum = |k: &str| summary_u64(s, k);
        if sum("total-data-files").is_none() || sum("total-records").is_none() {
            return blocked("its summary records no totals to check the result against");
        }
        let live = |c: i32| {
            own.iter()
                .filter(|r| r.content == c)
                .map(Row::live)
                .fold(Count::default(), |a, b| Count {
                    files: a.files + b.files,
                    rows: a.rows + b.rows,
                })
        };
        let agrees = added == sum("added-data-files").unwrap_or(0)
            && removed == sum("deleted-data-files").unwrap_or(0)
            && added_deletes == sum("added-delete-files").unwrap_or(0)
            && Some(live(0).files as u64) == sum("total-data-files")
            && Some(live(0).rows as u64) == sum("total-records")
            && sum("total-delete-files").is_none_or(|n| n == live(1).files as u64);
        if !agrees {
            return blocked(
                "the surviving manifests do not add up to the totals its summary records",
            );
        }
        Ok(Ok(own))
    }

    /// The new table's manifests: checks every file `rows` lead to.
    async fn parts(&mut self, target: i64, rows: Vec<Row>, r: &mut Report) -> Result<Vec<Part>> {
        self.load_manifests(&rows).await?;
        let mut whole: Vec<(Row, Arc<Manifest>)> = Vec::new();
        let mut lost: Vec<Row> = Vec::new();
        for row in rows {
            match self.manifests.get(&row.path).cloned().flatten() {
                Some(m) => whole.push((row, m)),
                None => {
                    let c = row.live();
                    r.problem(
                        "manifest",
                        &row.path,
                        if row.counted {
                            format!("listed {} file(s) with {} row(s)", c.files, c.rows)
                        } else {
                            "its files were not counted".into()
                        },
                    );
                    lost.push(row);
                }
            }
        }
        let snapshot = self.snapshot(target).cloned().unwrap_or(Json::Null);
        let mut totals = [0u64; 7];
        for (_, m) in &whole {
            for e in m.entries.iter().filter(|e| e.status != 2) {
                tally(&mut totals, e);
            }
        }
        let short = !lost.is_empty();
        // A manifest whose files are all gone from the table needs nothing.
        lost.retain(|l| !l.counted || l.live().files > 0);
        let mut parts: Vec<Part> = Vec::new();
        if !lost.is_empty() {
            parts = self.rebuild(&snapshot, &whole, &lost, &totals, r).await?;
            if !r.blocked.is_empty() {
                return Ok(parts);
            }
            for p in &parts {
                if let Part::New { entries, .. } = p {
                    for (e, _) in entries {
                        tally(&mut totals, e);
                    }
                }
            }
        }
        let sum = |k: &str| summary_u64(&snapshot, k);
        let agree = [
            r.check("data files", sum("total-data-files"), totals[0]),
            r.check("rows in data files", sum("total-records"), totals[1]),
            r.check("delete files", sum("total-delete-files"), totals[3]),
        ];
        let left_out = self.opts.accept_loss || self.opts.accept_undeleted || r.lost_files > 0;
        if !short
            && agree.contains(&false)
            && !self
                .miscounted(
                    &snapshot,
                    [totals[0].into(), totals[1].into(), totals[3].into()],
                )
                .await?
        {
            let list = snapshot.get("manifest-list").and_then(Json::as_str);
            let files = sum("total-data-files").and_then(|n| n.checked_sub(totals[0]));
            let rows = sum("total-records").and_then(|n| n.checked_sub(totals[1]));
            match (files, rows) {
                (Some(f), Some(n)) if self.opts.accept_loss && agree[2] => {
                    r.problem(
                        "manifest_list",
                        list.unwrap_or_default(),
                        "leads to less than the snapshot recorded",
                    );
                    r.lose(f, Some(n));
                }
                _ => {
                    r.blocked.push(format!(
                        "the snapshot's manifests do not add up to the totals it recorded: its manifest list {} was cut short, or its writer miscounted{}",
                        scrub(list.unwrap_or_default()),
                        if files.is_some() && rows.is_some() && agree[2] {
                            ". Pass --accept-loss to go on with the files they do list, or --snapshot with an earlier one"
                        } else {
                            ". Pass --snapshot with an earlier one"
                        }
                    ));
                    return Ok(parts);
                }
            }
        }
        if short && !left_out && agree.contains(&false) {
            r.blocked.push(
                "with a manifest lost, what was recovered does not add up to the totals the snapshot recorded. Pass --accept-loss to go on all the same".into(),
            );
            return Ok(parts);
        }

        // Every live file, in one go.
        let live: Vec<Entry> = whole
            .iter()
            .flat_map(|(_, m)| m.entries.iter().filter(|e| e.status != 2).cloned())
            .chain(parts.iter().flat_map(|p| match p {
                Part::New { entries, .. } => entries.iter().map(|(e, _)| e.clone()).collect(),
                Part::Kept(_) => Vec::new(),
            }))
            .collect();
        let found = verify(
            self.ctx,
            live.iter()
                .map(|e| Wanted {
                    key: self.ctx.reach(&e.path),
                    size: match e.blob {
                        Some((o, l)) => Size::AtLeast(o + l),
                        None => Size::Exact(e.size),
                    },
                    parquet_rows: (e.parquet && e.blob.is_none()).then_some(e.rows),
                })
                .collect(),
        )
        .await?;
        let mut gone: HashSet<FileId> = HashSet::new();
        let mut unchecked = 0u64;
        for (e, f) in live.iter().zip(&found) {
            let detail = match f {
                Found::Whole => continue,
                Found::Unchecked => {
                    unchecked += 1;
                    continue;
                }
                Found::Missing => "gone".to_string(),
                Found::Damaged(d) => format!("damaged: {d}"),
            };
            if e.content == 0 {
                r.problem("data_file", &e.path, format!("{detail}; {} row(s)", e.rows));
                r.lose(1, Some(e.rows));
            } else {
                r.problem(
                    "delete_file",
                    &e.path,
                    format!("{detail}; it marked {} row(s) as deleted", e.rows),
                );
            }
            gone.insert(file_id(e));
        }
        if self.bare && !self.columns_have_ids(&live, &found).await? {
            r.blocked.push(
                "data files without column ids: the table read them by a name mapping that was lost with its metadata files".into(),
            );
        }
        r.unchecked += unchecked;
        // A deletion vector goes with the data file it covers.
        let gone_paths: HashSet<&str> = live
            .iter()
            .filter(|e| e.content == 0 && gone.contains(&file_id(e)))
            .map(|e| e.path.as_str())
            .collect();
        let idle: Vec<&Entry> = live
            .iter()
            .filter(|e| e.blob.is_some())
            .filter(|e| e.covers.as_deref().is_some_and(|c| gone_paths.contains(c)))
            .collect();
        for e in idle {
            if gone.insert(file_id(e)) {
                r.lost_rows = r.lost_rows.map(|n| n.saturating_sub(e.rows));
            }
        }
        let undeleted: Vec<&Entry> = live
            .iter()
            .filter(|e| e.content != 0 && gone.contains(&file_id(e)))
            .filter(|e| !e.covers.as_deref().is_some_and(|c| gone_paths.contains(c)))
            .collect();
        if !undeleted.is_empty() {
            let rows: u64 = undeleted.iter().map(|e| e.rows).sum();
            if self.opts.accept_undeleted {
                r.notes.push(format!(
                    "{} lost delete file(s) are left out: up to {rows} deleted row(s) are back",
                    undeleted.len()
                ));
            } else {
                r.blocked.push(format!(
                    "{} delete file(s) are lost: without them up to {rows} deleted row(s) would come back. Pass --accept-undeleted to go on all the same",
                    undeleted.len()
                ));
            }
        }
        let kept = live.iter().filter(|e| !gone.contains(&file_id(e)));
        let mut left = [0u64; 7];
        for e in kept {
            tally(&mut left, e);
        }
        r.files = left[0];
        r.rows = Some(left[1]);
        r.deleted_rows = left[4];
        if left[5] > 0 {
            r.notes.push(format!(
                "{} equality delete row(s) apply when the table is read; how many rows they delete is not counted",
                left[5]
            ));
        }

        for (row, m) in whole {
            if m.entries
                .iter()
                .any(|e| e.status != 2 && gone.contains(&file_id(e)))
            {
                let entries = self
                    .records(&row, &m, |e| e.status != 2 && !gone.contains(&file_id(e)))
                    .await?;
                if !entries.is_empty() {
                    parts.push(Part::New {
                        spec: row.spec,
                        content: row.content,
                        header: m.header.clone(),
                        entries,
                    });
                }
            } else {
                parts.push(Part::Kept(row));
            }
        }
        for p in &mut parts {
            if let Part::New { entries, .. } = p {
                entries.retain(|(e, _)| !gone.contains(&file_id(e)));
            }
        }
        parts.retain(|p| !matches!(p, Part::New { entries, .. } if entries.is_empty()));
        Ok(parts)
    }

    /// Whether the totals of a snapshot were as far off in the one before it:
    /// writers add to the totals they find, so a miscount stays for good.
    async fn miscounted(&self, snapshot: &Json, now: [i128; 3]) -> Result<bool> {
        let Some(before) = json_i64(snapshot, "parent-snapshot-id").and_then(|p| self.snapshot(p))
        else {
            return Ok(false);
        };
        let then = self.listed_rows(before).await?;
        let Some(then) = then.as_deref().and_then(counted) else {
            return Ok(false);
        };
        Ok(off(snapshot, now)
            .into_iter()
            .zip(off(before, then))
            .all(|(a, b)| match (a, b) {
                (Some(a), Some(b)) => a == b,
                (a, _) => a.is_none_or(|a| a == 0),
            }))
    }

    /// The rows of a snapshot's list; `None` when it does not read.
    async fn listed_rows(&self, s: &Json) -> Result<Option<Vec<Row>>> {
        let path = s.get("manifest-list").and_then(Json::as_str);
        let Some(key) = path.and_then(|p| self.ctx.reach(p)) else {
            return Ok(None);
        };
        self.list_at(&key).await
    }

    async fn list_at(&self, key: &str) -> Result<Option<Vec<Row>>> {
        let rows = match read_whole(self.ctx, key).await {
            Ok(b) => list_rows(&b, key),
            Err(e) => Err(e),
        };
        match rows {
            Ok(r) => Ok(Some(r)),
            Err(e) if is_gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Whether a list that no snapshot's totals prove may be cut short: it
    /// misses a manifest its commit wrote, or one of its parent's whose
    /// files the commit did not account for.
    async fn torn(&mut self, l: &ListFile, rows: &[Row]) -> Result<bool> {
        let name = |k: &str| k.rsplit('/').next().unwrap_or(k).to_string();
        let has: HashSet<String> = rows.iter().map(|r| name(&r.path)).collect();
        let commit = name(&l.key);
        if let Some(uuid) = write_uuid(&commit)
            && self.manifest_files().iter().any(|k| {
                let n = name(k);
                n.starts_with(&format!("{uuid}-m")) && !has.contains(&n)
            })
        {
            return Ok(true);
        }
        let before = match l.parent {
            None => None,
            Some(p) => match self.snapshot(p) {
                Some(s) => self.listed_rows(s).await?,
                None => match self.lists.iter().find(|x| x.id == p) {
                    Some(x) => self.list_at(&x.key).await?,
                    None => None,
                },
            },
        };
        let Some(before) = before else {
            return Ok(rows.is_empty());
        };
        let left: Vec<Row> = before
            .into_iter()
            .filter(|r| !has.contains(&name(&r.path)) && (!r.counted || r.live().files > 0))
            .collect();
        if left.is_empty() {
            return Ok(false);
        }
        let own: Vec<Row> = rows
            .iter()
            .filter(|r| r.snapshot == l.id)
            .cloned()
            .collect();
        self.load_manifests(&left).await?;
        self.load_manifests(&own).await?;
        let mut named: HashSet<FileId> = HashSet::new();
        for r in &own {
            if let Some(m) = self.manifests.get(&r.path).cloned().flatten() {
                named.extend(m.entries.iter().map(file_id));
            }
        }
        Ok(left.iter().any(|r| {
            let m = self.manifests.get(&r.path).cloned().flatten();
            m.is_none_or(|m| {
                let mut live = m.entries.iter().filter(|e| e.status != 2);
                live.any(|e| !named.contains(&file_id(e)))
            })
        }))
    }

    /// Whether every Parquet data file names its columns' ids itself.
    async fn columns_have_ids(&self, live: &[Entry], found: &[Found]) -> Result<bool> {
        let files: Vec<(String, u64)> = live
            .iter()
            .zip(found)
            .filter(|(e, f)| e.content == 0 && e.parquet && **f == Found::Whole)
            .filter_map(|(e, _)| Some((self.ctx.reach(&e.path)?, e.size)))
            .collect();
        let ctx = self.ctx;
        let read = ctx
            .probe_all(
                files,
                |(k, n)| async move { parquet_facts(ctx, &k, n).await },
            )
            .await?;
        for (_, f) in read {
            if f?.is_some_and(|f| f.field_ids.iter().any(Option::is_none)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Entries of a surviving manifest with their Avro records.
    async fn records(
        &self,
        row: &Row,
        m: &Manifest,
        keep: impl Fn(&Entry) -> bool,
    ) -> Result<Vec<(Entry, Avro)>> {
        let key = self.ctx.reach(&row.path).unwrap_or_default();
        let bytes = read_whole(self.ctx, &key).await?;
        let mut out = Vec::new();
        for (rec, e) in avro_records(&bytes, &key)?.zip(&m.entries) {
            if keep(e) {
                out.push((e.clone(), rec?));
            }
        }
        Ok(out)
    }

    /// The files of lost manifests, recognised by the counts their list
    /// and the snapshot's summary recorded.
    async fn rebuild(
        &mut self,
        snapshot: &Json,
        whole: &[(Row, Arc<Manifest>)],
        lost: &[Row],
        totals: &[u64; 7],
        r: &mut Report,
    ) -> Result<Vec<Part>> {
        let ctx = self.ctx;
        for p in [
            "write.data.path",
            "write.object-storage.path",
            "write.folder-storage.path",
        ] {
            if let Some(v) = self
                .md
                .pointer(&format!("/properties/{p}"))
                .and_then(Json::as_str)
                && ctx.reach(v).is_none_or(|k| ctx.rel(&k).is_none())
            {
                r.blocked.push(format!(
                    "a manifest is lost, and {p} keeps data files outside the table's directory, where they cannot be looked for"
                ));
                return Ok(Vec::new());
            }
        }
        if lost.iter().any(|l| !l.counted) {
            r.blocked
                .push("a manifest is lost whose files the manifest list does not count".into());
            return Ok(Vec::new());
        }
        // What other manifests on storage tell of files: older versions of
        // the lost ones among them.
        let live: HashSet<FileId> = whole
            .iter()
            .flat_map(|(_, m)| m.entries.iter().filter(|e| e.status != 2).map(file_id))
            .collect();
        let sources = self.other_manifests(whole).await?;
        let dead = self.dead(snapshot, &sources).await?;
        struct Cand {
            entry: Entry,
            content: i32,
            spec: Option<i32>,
            /// Its manifest and the list row it was read with.
            from: Option<usize>,
            rel: String,
        }
        let mut cands: BTreeMap<FileId, Cand> = BTreeMap::new();
        let mut mentioned: HashSet<String> = HashSet::new();
        for (_, m) in whole {
            mentioned.extend(m.entries.iter().filter_map(|e| ctx.reach(&e.path)));
        }
        for (i, (row, m)) in sources.iter().enumerate() {
            for e in &m.entries {
                let id = file_id(e);
                mentioned.extend(ctx.reach(&e.path));
                if e.status == 2 || live.contains(&id) || dead.contains(&id) {
                    continue;
                }
                cands.entry(id).or_insert_with(|| Cand {
                    entry: e.clone(),
                    content: row.content,
                    spec: Some(row.spec),
                    from: Some(i),
                    rel: ctx
                        .reach(&e.path)
                        .and_then(|k| ctx.rel(&k).map(str::to_string))
                        .unwrap_or_default(),
                });
            }
        }
        // Files no manifest mentions.
        let strange: Vec<(String, u64)> = ctx
            .listing
            .iter()
            .filter(|e| !mentioned.contains(&e.key) && e.size > 0)
            .filter(|e| {
                ctx.rel(&e.key).is_some_and(|r| !r.starts_with("metadata/"))
                    && (e.key.ends_with(".parquet") || e.key.ends_with(".puffin"))
            })
            .map(|e| (e.key.clone(), e.size))
            .collect();
        let read = ctx
            .probe_all(strange, |(k, size)| async move {
                if k.ends_with(".puffin") {
                    puffin_vectors(ctx, &k, size).await
                } else {
                    Ok(parquet_facts(ctx, &k, size)
                        .await?
                        .map(|f| {
                            let deletes = f.field_ids.contains(&Some(2_147_483_546));
                            vec![FileFacts {
                                content: i64::from(deletes),
                                rows: f.rows,
                                blob: None,
                                covers: None,
                                constant: f.constant,
                            }]
                        })
                        .unwrap_or_default())
                }
            })
            .await?;
        for ((key, size), facts) in read {
            for f in facts? {
                let FileFacts {
                    content,
                    rows,
                    blob,
                    covers,
                    constant,
                } = f;
                let e = Entry {
                    status: 1,
                    snapshot: 0,
                    seq: 0,
                    file_seq: 0,
                    first_row_id: None,
                    content,
                    path: self.uri_of(&key),
                    rows,
                    size,
                    blob,
                    covers,
                    encrypted: false,
                    parquet: blob.is_none(),
                    constant,
                };
                cands.insert(
                    file_id(&e),
                    Cand {
                        content: i32::from(content != 0),
                        spec: None,
                        from: None,
                        // A deletion vector has the partition of its data file.
                        rel: e
                            .covers
                            .as_deref()
                            .and_then(|c| ctx.reach(c))
                            .as_deref()
                            .or(Some(&key))
                            .and_then(|k| ctx.rel(k))
                            .unwrap_or_default()
                            .to_string(),
                        entry: e,
                    },
                );
            }
        }
        let cands: Vec<Cand> = cands.into_values().collect();
        // Lost manifests of one commit share its files between them.
        let mut wants: BTreeMap<(i32, i64, i64, i32), Vec<&Row>> = BTreeMap::new();
        for l in lost {
            wants
                .entry((l.content, l.seq, l.snapshot, l.spec))
                .or_default()
                .push(l);
        }
        let sum = |k: &str| summary_u64(snapshot, k);
        let count = |rows: &[&Row]| {
            rows.iter().map(|r| r.live()).fold((0, 0), |a, b| {
                (a.0 + b.files.max(0) as u64, a.1 + b.rows.max(0) as u64)
            })
        };
        // Files are taken by the write they belong to, all or none; failing
        // that, those another manifest records may each have been removed.
        let groups = |alone: bool| -> Vec<Vec<usize>> {
            let mut groups: BTreeMap<(i32, String), Vec<usize>> = BTreeMap::new();
            for (i, c) in cands.iter().enumerate() {
                let name = c.entry.path.rsplit('/').next().unwrap_or_default();
                let mut of = write_uuid(name).unwrap_or(name).to_string();
                if alone && c.from.is_some() {
                    of = i.to_string();
                }
                groups.entry((c.content, of)).or_default().push(i);
            }
            groups.into_values().collect()
        };
        let mut wants: Vec<_> = wants.into_iter().collect();
        // Files that are not on storage at all.
        if !cands.iter().any(|c| c.content == 0) {
            let gone = wants
                .iter()
                .filter(|(k, _)| k.0 == 0)
                .map(|(_, v)| count(v))
                .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
            if gone.0 > 0 {
                r.lose(gone.0, Some(gone.1));
                r.notes.push(format!(
                    "{} data file(s) with {} row(s) of a lost manifest are not on storage either",
                    gone.0, gone.1
                ));
                wants.retain(|(k, _)| k.0 != 0);
            }
        }
        let bytes = sum("total-files-size")
            .and_then(|n| n.checked_sub(totals[2]))
            .filter(|_| r.lost_files == 0 || wants.is_empty());
        let mut grouped = groups(false);
        let answer = match bytes {
            None => Err("their size is not on record".to_string()),
            Some(bytes) => {
                let asked: Vec<(i32, u64, u64)> = wants
                    .iter()
                    .map(|(k, v)| {
                        let (files, rows) = count(v);
                        (k.0, files, rows)
                    })
                    .collect();
                let attempt = |g: &[Vec<usize>]| {
                    let sized: Vec<Group> = g
                        .iter()
                        .map(|g| Group {
                            kind: cands[g[0]].content,
                            files: g.len() as u64,
                            rows: g.iter().map(|i| cands[*i].entry.rows).sum(),
                            bytes: g.iter().map(|i| bytes_of(&cands[*i].entry)).sum(),
                        })
                        .collect();
                    fit(&sized, &asked, bytes)
                };
                let mut a = attempt(&grouped);
                if a == Err(false) {
                    grouped = groups(true);
                    a = attempt(&grouped);
                }
                a.map_err(|many| {
                    if many {
                        "more than one set of files on storage fits".into()
                    } else {
                        "no set of files on storage fits".into()
                    }
                })
            }
        };
        let answer = match answer {
            Ok(a) => a,
            Err(why) => {
                for content in [0, 1] {
                    let (files, rows) = wants
                        .iter()
                        .filter(|(k, _)| k.0 == content)
                        .map(|(_, v)| count(v))
                        .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
                    if files == 0 {
                        continue;
                    }
                    match (content, self.opts.accept_loss, self.opts.accept_undeleted) {
                        (0, true, _) => {
                            r.lose(files, Some(rows));
                            r.notes.push(format!(
                                "{files} data file(s) with {rows} row(s) of a lost manifest are left out: {why}. {} file(s) that may be theirs stay where they are",
                                cands.iter().filter(|c| c.content == 0).count()
                            ));
                        }
                        (1, _, true) => r.notes.push(format!(
                            "{files} delete file(s) are left out with their lost manifest: up to {rows} deleted row(s) are back"
                        )),
                        (0, ..) => r.blocked.push(format!(
                            "a lost manifest listed {files} data file(s) with {rows} row(s): {why}. Pass --accept-loss to go on without them"
                        )),
                        _ => r.blocked.push(format!(
                            "a lost manifest listed {files} delete file(s): {why}. Pass --accept-undeleted to go on without them: up to {rows} deleted row(s) would come back"
                        )),
                    }
                }
                return Ok(Vec::new());
            }
        };
        let mut parts = Vec::new();
        for ((key, listed), picked) in wants.into_iter().zip(answer) {
            let (content, seq, snap, spec) = key;
            let (files, rows) = count(&listed);
            let what = format!(
                "{files} {} file(s) with {rows} row(s)",
                if content == 0 { "data" } else { "delete" }
            );
            let has_existing = lost
                .iter()
                .any(|l| (l.seq, l.snapshot, l.spec) == (seq, snap, spec) && l.existing.files > 0);
            let mut by_source: BTreeMap<usize, HashSet<FileId>> = BTreeMap::new();
            let mut fresh = Vec::new();
            for i in picked.into_iter().flat_map(|g| &grouped[g]) {
                let c = &cands[*i];
                match c.from {
                    Some(s) if c.spec == Some(spec) => {
                        by_source.entry(s).or_default().insert(file_id(&c.entry));
                    }
                    Some(_) => {
                        r.blocked.push(format!(
                                "a lost manifest listed {what}, which other manifests record with another partition spec"
                            ));
                    }
                    None => {
                        let mut e = c.entry.clone();
                        (e.seq, e.file_seq, e.snapshot) = (seq, seq, snap);
                        fresh.push((e, c.rel.clone()));
                    }
                }
            }
            for (s, ids) in by_source {
                let (row, m) = &sources[s];
                let entries = self
                    .records(row, m, |e| e.status != 2 && ids.contains(&file_id(e)))
                    .await?;
                parts.push(Part::New {
                    spec,
                    content,
                    header: m.header.clone(),
                    entries,
                });
            }
            if fresh.is_empty() {
                continue;
            }
            // Which deletes apply to a file hangs on when it was added.
            let deletes =
                whole.iter().any(|(r, _)| r.content == 1) || lost.iter().any(|l| l.content == 1);
            if has_existing && (deletes || content == 1) {
                r.blocked.push(format!(
                        "a lost manifest listed {what}, some added by earlier commits: when is not on record, so which deletes apply to them is unknown"
                    ));
                continue;
            }
            // A rewrite may give its files the number of the commit it read,
            // so that the deletes made since still apply to them.
            let oldest = listed.iter().map(|l| l.min_seq).min().unwrap_or(seq);
            if oldest < seq && !has_existing {
                if let [(e, _)] = fresh.as_mut_slice() {
                    e.seq = oldest;
                } else if deletes || content == 1 {
                    r.blocked.push(format!(
                        "a lost manifest listed {what}, some of them as old as sequence number {oldest}: which is not on record, so which deletes apply to them is unknown"
                    ));
                    continue;
                }
            }
            match self.fresh_manifest(spec, content, fresh) {
                Ok(p) => {
                    if content == 0 && json_i64(&self.md, "format-version") == Some(3) {
                        r.notes
                            .push("files of a lost manifest get new row ids (`_row_id`)".into());
                    }
                    parts.push(p);
                }
                Err(why) => r.blocked.push(format!(
                    "a lost manifest's {what} were found, but not their partition: {why}"
                )),
            }
        }
        r.notes.dedup();
        Ok(parts)
    }

    /// Surviving manifests other than the live ones, with the rows other
    /// snapshots list them by (what their entries inherit).
    async fn other_manifests(
        &mut self,
        whole: &[(Row, Arc<Manifest>)],
    ) -> Result<Vec<(Row, Arc<Manifest>)>> {
        let used: HashSet<Option<String>> =
            whole.iter().map(|(r, _)| self.ctx.reach(&r.path)).collect();
        let mut rows: BTreeMap<String, Row> = BTreeMap::new();
        for l in read_lists(self.ctx, &HashSet::new()).await? {
            let bytes = read_whole(self.ctx, &l.key).await?;
            for row in list_rows(&bytes, &l.key)? {
                if let Some(k) = self.ctx.reach(&row.path)
                    && self.ctx.listed(&k).is_some()
                    && !used.contains(&Some(k.clone()))
                {
                    rows.entry(k).or_insert(row);
                }
            }
        }
        let rows: Vec<Row> = rows.into_values().collect();
        self.load_manifests(&rows).await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let m = self.manifests.get(&r.path).cloned().flatten()?;
                Some((r, m))
            })
            .collect())
    }

    /// Files known to have left the table: removed by a commit on record,
    /// or absent from a later ancestor that still reads whole.
    async fn dead(
        &mut self,
        snapshot: &Json,
        sources: &[(Row, Arc<Manifest>)],
    ) -> Result<HashSet<FileId>> {
        let mut ancestors = Vec::new();
        let mut at = json_i64(snapshot, "snapshot-id");
        while let Some(s) = at.and_then(|i| self.snapshot(i)) {
            ancestors.push(s.clone());
            at = json_i64(s, "parent-snapshot-id");
            if ancestors.len() > 10_000 {
                break;
            }
        }
        let line: HashSet<i64> = ancestors
            .iter()
            .filter_map(|s| json_i64(s, "snapshot-id"))
            .collect();
        let mut dead: HashSet<FileId> = sources
            .iter()
            .filter(|(r, _)| line.contains(&r.snapshot))
            .flat_map(|(_, m)| m.entries.iter().filter(|e| e.status == 2))
            .filter(|e| line.contains(&e.snapshot))
            .map(file_id)
            .collect();
        // Entries other branches or unfinished commits added.
        dead.extend(
            sources
                .iter()
                .flat_map(|(_, m)| &m.entries)
                .filter(|e| !line.is_empty() && !line.contains(&e.snapshot))
                .filter(|e| self.snapshot(e.snapshot).is_some())
                .map(file_id),
        );
        for (i, s) in ancestors.iter().enumerate().skip(1) {
            let Some(rows) = self.intact_rows(s).await? else {
                continue;
            };
            let mut live = HashSet::new();
            for row in &rows {
                if let Some(m) = self.manifests.get(&row.path).cloned().flatten() {
                    live.extend(m.entries.iter().filter(|e| e.status != 2).map(file_id));
                }
            }
            let by_then: HashSet<i64> = ancestors[i..]
                .iter()
                .filter_map(|s| json_i64(s, "snapshot-id"))
                .collect();
            dead.extend(
                sources
                    .iter()
                    .flat_map(|(_, m)| &m.entries)
                    .filter(|e| by_then.contains(&e.snapshot) && !live.contains(&file_id(e)))
                    .map(file_id),
            );
            break;
        }
        Ok(dead)
    }

    /// The rows of a snapshot whose list and manifests all read.
    async fn intact_rows(&mut self, s: &Json) -> Result<Option<Vec<Row>>> {
        let Some(key) = s
            .get("manifest-list")
            .and_then(Json::as_str)
            .and_then(|p| self.ctx.reach(p))
        else {
            return Ok(None);
        };
        let rows = match read_whole(self.ctx, &key).await {
            Ok(b) => match list_rows(&b, &key) {
                Ok(r) => r,
                Err(_) => return Ok(None),
            },
            Err(e) if is_gone(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        // One cut short still reads.
        if counted(&rows).is_some_and(|c| !adds_up(s, c)) {
            return Ok(None);
        }
        self.load_manifests(&rows).await?;
        let whole = rows
            .iter()
            .all(|r| self.manifests.get(&r.path).is_some_and(Option::is_some));
        Ok(whole.then_some(rows))
    }

    /// The newest ancestor that is whole down to its files.
    async fn find_fallback(&mut self, r: &mut Report, from: i64) -> Result<()> {
        let mut at = self
            .snapshot(from)
            .and_then(|s| json_i64(s, "parent-snapshot-id"));
        for _ in 0..50 {
            let Some(s) = at.and_then(|i| self.snapshot(i)).cloned() else {
                break;
            };
            if let Some(rows) = self.intact_rows(&s).await? {
                let mut wanted = Vec::new();
                for row in &rows {
                    let m = self.manifests.get(&row.path).cloned().flatten();
                    for e in m.iter().flat_map(|m| &m.entries).filter(|e| e.status != 2) {
                        wanted.push(Wanted {
                            key: self.ctx.reach(&e.path),
                            size: e
                                .blob
                                .map_or(Size::Exact(e.size), |(o, l)| Size::AtLeast(o + l)),
                            parquet_rows: e.blob.is_none().then_some(e.rows),
                        });
                    }
                }
                if verify(self.ctx, wanted)
                    .await?
                    .iter()
                    .all(|f| *f == Found::Whole)
                {
                    r.fallback_version = json_i64(&s, "snapshot-id");
                    return Ok(());
                }
            }
            at = json_i64(&s, "parent-snapshot-id");
        }
        Ok(())
    }

    /// A manifest for files only storage knows, their partition read from
    /// their directories.
    fn fresh_manifest(
        &self,
        spec: i32,
        content: i32,
        files: Vec<(Entry, String)>,
    ) -> std::result::Result<Part, String> {
        let fields = self
            .md
            .get("partition-specs")
            .and_then(Json::as_array)
            .and_then(|a| {
                a.iter()
                    .find(|s| json_i64(s, "spec-id") == Some(spec.into()))
            })
            .and_then(|s| s.get("fields"))
            .or_else(|| self.md.get("partition-spec"))
            .and_then(Json::as_array)
            .cloned()
            .ok_or("its partition spec is not on record")?;
        let mut typed = Vec::new();
        for f in &fields {
            let column = json_i64(f, "source-id").ok_or("a partition field of several columns")?;
            let source = self
                .md
                .get("schemas")
                .and_then(Json::as_array)
                .into_iter()
                .flatten()
                .chain(self.md.get("schema"))
                .find_map(|s| column_type(s, column))
                .ok_or("a partition column is not in the schema")?;
            let name = f["name"].as_str().unwrap_or_default().to_string();
            let transform = f["transform"].as_str().unwrap_or_default().to_string();
            typed.push((
                name,
                transform,
                source,
                json_i64(f, "field-id").unwrap_or(0),
                column as i32,
            ));
        }
        let mut avro_fields = Vec::new();
        for (name, transform, source, id, _) in &typed {
            avro_fields.push(json!({
                "name": avro_name(name),
                "type": ["null", partition_type(transform, source)?],
                "default": null,
                "field-id": id,
            }));
        }
        let opt = |name: &str, t: Json, id: i32| json!({"name": name, "type": ["null", t], "default": null, "field-id": id});
        let version = json_i64(&self.md, "format-version").unwrap_or(1);
        let mut df = vec![
            json!({"name": "content", "type": "int", "field-id": 134}),
            json!({"name": "file_path", "type": "string", "field-id": 100}),
            json!({"name": "file_format", "type": "string", "field-id": 101}),
            json!({"name": "partition", "type": {"type": "record", "name": "r102", "fields": avro_fields}, "field-id": 102}),
            json!({"name": "record_count", "type": "long", "field-id": 103}),
            json!({"name": "file_size_in_bytes", "type": "long", "field-id": 104}),
        ];
        if version == 1 {
            df[0] = json!({"name": "block_size_in_bytes", "type": "long", "field-id": 105});
        }
        if version >= 3 {
            df.push(opt("first_row_id", json!("long"), 142));
            df.push(opt("referenced_data_file", json!("string"), 143));
            df.push(opt("content_offset", json!("long"), 144));
            df.push(opt("content_size_in_bytes", json!("long"), 145));
        }
        let schema = json!({"type": "record", "name": "manifest_entry", "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            opt("snapshot_id", json!("long"), 1),
            opt("sequence_number", json!("long"), 3),
            opt("file_sequence_number", json!("long"), 4),
            {"name": "data_file", "type": {"type": "record", "name": "r2", "fields": df}, "field-id": 2},
        ]});
        let table_schema = self
            .md
            .get("schemas")
            .and_then(Json::as_array)
            .and_then(|a| {
                a.iter()
                    .find(|s| s.get("schema-id") == self.md.get("current-schema-id"))
            })
            .or_else(|| self.md.get("schema"))
            .cloned()
            .unwrap_or(Json::Null);
        let header: Header = vec![
            ("avro.schema".into(), schema.to_string().into()),
            ("schema".into(), table_schema.to_string().into()),
            (
                "schema-id".into(),
                json_i64(&table_schema, "schema-id")
                    .unwrap_or(0)
                    .to_string()
                    .into(),
            ),
            (
                "partition-spec".into(),
                Json::Array(fields.clone()).to_string().into(),
            ),
            ("partition-spec-id".into(), spec.to_string().into()),
            ("format-version".into(), version.to_string().into()),
            (
                "content".into(),
                if content == 1 { "deletes" } else { "data" }.into(),
            ),
        ];
        let some = |v: Option<Avro>| match v {
            Some(v) => Avro::Union(1, Box::new(v)),
            None => Avro::Union(0, Box::new(Avro::Null)),
        };
        let mut entries = Vec::new();
        for (e, rel) in files {
            let dirs = hive_segments(&rel, true);
            if dirs.len() != typed.len() || dirs.iter().zip(&typed).any(|((k, _), t)| *k != t.0) {
                return Err(format!("{} is not in a directory named by it", scrub(&rel)));
            }
            let mut partition = Vec::new();
            for ((_, v), (name, transform, source, _, column)) in dirs.iter().zip(&typed) {
                let value = partition_value(transform, source, v)?;
                // The file's own statistics must agree with its directory.
                if transform == "identity"
                    && let Some(held) = e.constant.get(column)
                    && !same_value(value.as_ref(), held.as_deref())
                {
                    return Err(format!(
                        "{} holds other values of {name} than its directory says",
                        scrub(&rel)
                    ));
                }
                partition.push((avro_name(name), some(value)));
            }
            let mut df = vec![
                ("content".to_string(), Avro::Int(e.content as i32)),
                ("file_path".into(), Avro::String(e.path.clone())),
                (
                    "file_format".into(),
                    Avro::String(if e.parquet { "PARQUET" } else { "PUFFIN" }.into()),
                ),
                ("partition".into(), Avro::Record(partition)),
                ("record_count".into(), Avro::Long(e.rows as i64)),
                ("file_size_in_bytes".into(), Avro::Long(e.size as i64)),
            ];
            if version == 1 {
                df[0] = ("block_size_in_bytes".into(), Avro::Long(64 << 20));
            }
            if version >= 3 {
                let blob = |i: usize| e.blob.map(|(o, l)| Avro::Long([o, l][i] as i64));
                df.push(("first_row_id".into(), some(None)));
                df.push((
                    "referenced_data_file".into(),
                    some(e.covers.clone().map(Avro::String)),
                ));
                df.push(("content_offset".into(), some(blob(0))));
                df.push(("content_size_in_bytes".into(), some(blob(1))));
            }
            let record = Avro::Record(vec![
                ("status".into(), Avro::Int(0)),
                ("snapshot_id".into(), some(None)),
                ("sequence_number".into(), some(None)),
                ("file_sequence_number".into(), some(None)),
                ("data_file".into(), Avro::Record(df)),
            ]);
            entries.push((e, record));
        }
        Ok(Part::New {
            spec,
            content,
            header,
            entries,
        })
    }

    /// Write the new table's metadata.
    fn emit(&mut self, r: &mut Report, base: &Base, parts: Option<Vec<Part>>) -> Result<()> {
        let dest = self.opts.destination.clone();
        let now = self
            .ctx
            .now_ms
            .max(json_i64(&self.md, "last-updated-ms").unwrap_or(0) + 1);
        let version = json_i64(&self.md, "format-version").unwrap_or(1);
        let target = r.version;
        let only_metadata = r.problems.iter().all(|p| p.kind == "metadata");
        let mut current = target;
        if let Some(parts) = parts.filter(|_| !only_metadata) {
            current = Some(self.new_snapshot(r, parts, now, version)?);
        }
        let md = &mut self.md;
        if let Some(c) = current {
            md["current-snapshot-id"] = json!(c);
            if version >= 2 || md.get("refs").is_some() {
                if md.get("refs").is_none() {
                    md["refs"] = json!({});
                }
                md["refs"]["main"] = json!({"snapshot-id": c, "type": "branch"});
            }
            if md.get("snapshot-log").is_none() {
                md["snapshot-log"] = json!([]);
            }
            if let Some(a) = md["snapshot-log"].as_array_mut() {
                a.push(json!({"snapshot-id": c, "timestamp-ms": now}));
            }
        }
        md["last-updated-ms"] = json!(now);
        md["location"] = json!(dest);
        md["table-uuid"] = json!(new_uuid()?);
        if let Some(k) = &base.key {
            r.notes.push(format!(
                "based on {}",
                scrub(self.ctx.rel(k).unwrap_or(super::shown(k)))
            ));
        }
        if md.get("properties").is_none() {
            md["properties"] = json!({});
        }
        if let Some(p) = md["properties"].as_object_mut() {
            for k in [
                "write.data.path",
                "write.metadata.path",
                "write.object-storage.path",
                "write.folder-storage.path",
            ] {
                p.remove(k);
            }
            // The new table refers to the old one's files: expiring
            // snapshots or purging it must not delete them.
            p.insert("gc.enabled".into(), json!("false"));
        }
        md["metadata-log"] = json!([]);
        let number = base
            .key
            .as_deref()
            .and_then(|k| self.number(k))
            .unwrap_or(0)
            + base.chain.len() as u64
            + 1;
        let name = format!("metadata/{number:05}-{}.metadata.json", new_uuid()?);
        r.output.push((
            name,
            serde_json::to_vec_pretty(&self.md)
                .map_err(|e| CoreError::corrupt("iceberg", "new metadata", e))?
                .into(),
        ));
        Ok(())
    }

    /// Write a snapshot of `parts` after the ones on record.
    fn new_snapshot(
        &mut self,
        r: &mut Report,
        parts: Vec<Part>,
        now: i64,
        version: i64,
    ) -> Result<i64> {
        let id = (fastrand::u64(1..) >> 1).max(1) as i64;
        let seq = if version >= 2 {
            json_i64(&self.md, "last-sequence-number").unwrap_or(0) + 1
        } else {
            0
        };
        let commit = new_uuid()?;
        let mut rows = Vec::new();
        let mut totals = [0u64; 7];
        for p in parts {
            let row = match p {
                Part::Kept(row) => {
                    if let Some(m) = self.manifests.get(&row.path).cloned().flatten() {
                        for e in m.entries.iter().filter(|e| e.status != 2) {
                            tally(&mut totals, e);
                        }
                    }
                    row
                }
                Part::New {
                    spec,
                    content,
                    header,
                    entries,
                } => {
                    let mut records = Vec::new();
                    let mut added = Count::default();
                    let mut existing = Count::default();
                    for (e, mut rec) in entries.iter().cloned() {
                        tally(&mut totals, &e);
                        // Iceberg v3 Row Lineage: only ADDED (1) data entries
                        // inherit first_row_id from the manifest list; EXISTING
                        // (0) entries must carry an explicit first_row_id.
                        if version >= 3 && content == 0 && e.first_row_id.is_none() {
                            added.files += 1;
                            added.rows += e.rows as i64;
                            set(&mut rec, "status", Avro::Int(1));
                        } else {
                            existing.files += 1;
                            existing.rows += e.rows as i64;
                            set(&mut rec, "status", Avro::Int(0));
                        }
                        set(&mut rec, "snapshot_id", Avro::Long(e.snapshot));
                        set(&mut rec, "sequence_number", Avro::Long(e.seq));
                        set(&mut rec, "file_sequence_number", Avro::Long(e.file_seq));
                        if let (Avro::Record(f), Some(first)) = (&mut rec, e.first_row_id)
                            && let Some((_, df)) = f.iter_mut().find(|(k, _)| k == "data_file")
                        {
                            set(df, "first_row_id", Avro::Long(first));
                        }
                        records.push(rec);
                    }
                    let bytes = avro::write(&header, &records)?;
                    let name = format!("metadata/{commit}-m{}.avro", r.output.len());
                    let row = Row {
                        path: join_uri(&self.opts.destination, &name),
                        length: bytes.len() as i64,
                        spec,
                        content,
                        seq,
                        min_seq: entries.iter().map(|(e, _)| e.seq).min().unwrap_or(seq),
                        snapshot: id,
                        added,
                        existing,
                        deleted: Count::default(),
                        counted: true,
                        partitions: Avro::Null,
                        first_row_id: None,
                    };
                    r.output.push((name, bytes.into()));
                    row
                }
            };
            rows.push(row);
        }
        let first = json_i64(&self.md, "next-row-id").unwrap_or(0);
        let mut next = first;
        if version >= 3 {
            for row in rows
                .iter_mut()
                .filter(|r| r.content == 0 && r.first_row_id.is_none())
            {
                row.first_row_id = Some(next);
                next += row.added.rows;
            }
        }
        let parent = r.version;
        let name = format!("metadata/snap-{id}-1-{commit}.avro");
        r.output.push((
            name.clone(),
            write_list(&rows, id, parent, seq, version, first)?.into(),
        ));
        let mut s = json!({
            "snapshot-id": id,
            "timestamp-ms": now,
            "summary": summary("overwrite", &totals),
            "manifest-list": join_uri(&self.opts.destination, &name),
        });
        if let Some(sid) = self.md.get("current-schema-id") {
            s["schema-id"] = sid.clone();
        }
        if let Some(p) = parent {
            s["parent-snapshot-id"] = json!(p);
        }
        if version >= 2 {
            s["sequence-number"] = json!(seq);
            self.md["last-sequence-number"] = json!(seq);
        }
        if version >= 3 {
            s["first-row-id"] = json!(first);
            s["added-rows"] = json!(next - first);
            self.md["next-row-id"] = json!(next);
        }
        if let Some(a) = self.md["snapshots"].as_array_mut() {
            a.push(s);
        }
        Ok(id)
    }
}

/// A file's identity in a table: its path, and for deletion vectors the
/// place in it.
type FileId = (String, u64);

fn file_id(e: &Entry) -> FileId {
    (e.path.clone(), e.blob.map_or(u64::MAX, |(o, _)| o))
}

/// The bytes a file adds to `total-files-size`: a deletion vector its own.
fn bytes_of(e: &Entry) -> u64 {
    e.blob.map_or(e.size, |(_, l)| l)
}

/// Add a file to the totals: data files, rows, bytes, delete files,
/// position deletes, equality deletes, deletion vectors.
fn tally(t: &mut [u64; 7], e: &Entry) {
    t[2] += bytes_of(e);
    match e.content {
        0 => {
            t[0] += 1;
            t[1] += e.rows;
        }
        c => {
            t[3] += 1;
            t[if c == 1 { 4 } else { 5 }] += e.rows;
            t[6] += u64::from(e.blob.is_some());
        }
    }
}

fn summary(op: &str, t: &[u64; 7]) -> Json {
    json!({
        "operation": op,
        "total-data-files": t[0].to_string(),
        "total-records": t[1].to_string(),
        "total-files-size": t[2].to_string(),
        "total-delete-files": t[3].to_string(),
        "total-position-deletes": t[4].to_string(),
        "total-equality-deletes": t[5].to_string(),
        "engine-name": "corecut",
        "engine-version": env!("CARGO_PKG_VERSION"),
    })
}

fn summary_u64(s: &Json, k: &str) -> Option<u64> {
    s.get("summary")?.get(k)?.as_str()?.parse().ok()
}

fn schema_id(h: &Header) -> Option<i64> {
    let s: Json = serde_json::from_str(text(h, "schema")?).ok()?;
    json_i64(&s, "schema-id").or_else(|| text(h, "schema-id")?.parse().ok())
}

/// The highest column id anywhere in a schema.
fn max_column_id(j: &Json) -> i64 {
    match j {
        Json::Object(o) => o
            .iter()
            .map(|(k, v)| match k.as_str() {
                "id" | "element-id" | "key-id" | "value-id" => v.as_i64().unwrap_or(0),
                _ => max_column_id(v),
            })
            .max()
            .unwrap_or(0),
        Json::Array(a) => a.iter().map(max_column_id).max().unwrap_or(0),
        _ => 0,
    }
}

/// The primitive type of the column with this id.
fn column_type(j: &Json, id: i64) -> Option<String> {
    match j {
        Json::Object(o) => {
            if json_i64(j, "id") == Some(id)
                && let Some(t) = o.get("type").and_then(Json::as_str)
            {
                return Some(t.to_string());
            }
            o.values().find_map(|v| column_type(v, id))
        }
        Json::Array(a) => a.iter().find_map(|v| column_type(v, id)),
        _ => None,
    }
}

/// A name as Avro allows it, the way Iceberg writes it.
fn avro_name(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit()) {
            out.push(c);
        } else if c.is_ascii_digit() {
            out.push('_');
            out.push(c);
        } else {
            out.push_str(&format!("_x{:X}", c as u32));
        }
    }
    out
}

/// The Avro type of a partition value.
fn partition_type(transform: &str, source: &str) -> std::result::Result<Json, String> {
    let date = json!({"type": "int", "logicalType": "date"});
    Ok(match transform {
        "year" | "month" | "hour" => json!("int"),
        "day" => date,
        t if t.starts_with("bucket[") => json!("int"),
        t if t == "identity" || t.starts_with("truncate[") => match source {
            "string" | "int" | "long" | "boolean" => json!(source),
            "date" => date,
            _ => return Err(format!("partition values of type {source}")),
        },
        t => return Err(format!("the partition transform {t}")),
    })
}

/// A partition value from the text its directory shows it as.
fn partition_value(
    transform: &str,
    source: &str,
    v: &str,
) -> std::result::Result<Option<Avro>, String> {
    use chrono::Datelike;
    // `null` is also how the string "null" looks.
    if v == "null" || v == "__HIVE_DEFAULT_PARTITION__" {
        return if source == "string"
            && (transform == "identity" || transform.starts_with("truncate["))
        {
            Err("a null looks like the text \"null\"".into())
        } else {
            Ok(None)
        };
    }
    let bad = || format!("`{v}` is no {transform} of a {source}");
    let days = |s: &str| {
        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .ok()
            .map(|d| d.num_days_from_ce() - 719_163)
    };
    let value = match transform {
        "year" => v.parse::<i32>().ok().map(|y| Avro::Int(y - 1970)),
        "month" => v.rsplit_once('-').and_then(|(y, m)| {
            let (y, m) = (y.parse::<i32>().ok()?, m.parse::<i32>().ok()?);
            (1..=12)
                .contains(&m)
                .then_some(Avro::Int((y - 1970) * 12 + m - 1))
        }),
        "day" => days(v).map(Avro::Date),
        "hour" => v.rsplit_once('-').and_then(|(d, h)| {
            let h = h.parse::<i32>().ok()?;
            Some(Avro::Int(days(d)? * 24 + h))
        }),
        t if t.starts_with("bucket[") => v.parse().ok().map(Avro::Int),
        _ => match source {
            "string" => Some(Avro::String(v.to_string())),
            "int" => v.parse().ok().map(Avro::Int),
            "long" => v.parse().ok().map(Avro::Long),
            "boolean" => v.parse().ok().map(Avro::Boolean),
            "date" => days(v).map(Avro::Date),
            _ => None,
        },
    };
    value.map(Some).ok_or_else(bad)
}

/// Whether a partition value is the one a column holds, as Parquet writes it.
fn same_value(v: Option<&Avro>, held: Option<&[u8]>) -> bool {
    let Some(held) = held else { return false };
    match v {
        Some(Avro::String(s)) => {
            // Writers may cut long bounds short.
            s.as_bytes() == held || (held.len() >= 16 && s.as_bytes().starts_with(held))
        }
        Some(Avro::Int(n) | Avro::Date(n)) => held == n.to_le_bytes(),
        Some(Avro::Long(n)) => held == n.to_le_bytes(),
        Some(Avro::Boolean(b)) => held == [u8::from(*b)],
        _ => false,
    }
}

/// Set a record's field, wrapped like the value it had. A field its schema
/// lacks (an older format version's) is left out.
fn set(rec: &mut Avro, name: &str, v: Avro) {
    if let Avro::Record(fields) = rec
        && let Some((_, old)) = fields.iter_mut().find(|(k, _)| k == name)
    {
        *old = match old {
            Avro::Union(..) => Avro::Union(1, Box::new(v)),
            _ => v,
        };
    }
}

/// What a file no manifest mentions says of itself; see [`Entry`].
struct FileFacts {
    content: i64,
    rows: u64,
    blob: Option<(u64, u64)>,
    covers: Option<String>,
    constant: HashMap<i32, Option<Vec<u8>>>,
}

/// The deletion vectors of a Puffin file.
async fn puffin_vectors(ctx: &ScanCtx<'_>, key: &str, size: u64) -> Result<Vec<FileFacts>> {
    const MAX_FOOTER: u64 = 64 << 20;
    if size < 16 {
        return Ok(Vec::new());
    }
    let tail = ctx
        .reader
        .get_range(key, size - 12..size, None, ctx.cx)
        .await?;
    let len = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
    // Flag bit 0: a compressed footer, which no writer of vectors uses.
    if &tail[8..12] != b"PFA1" || tail[4] & 1 != 0 || len + 16 > size || len > MAX_FOOTER {
        return Ok(Vec::new());
    }
    let footer = ctx
        .reader
        .get_range(key, size - 12 - len..size - 12, None, ctx.cx)
        .await?;
    let footer: Json = serde_json::from_slice(&footer).unwrap_or(Json::Null);
    Ok(footer
        .get("blobs")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter(|b| b["type"] == json!("deletion-vector-v1"))
        .filter_map(|b| {
            let p = b.get("properties")?;
            Some(FileFacts {
                content: 1,
                rows: p.get("cardinality")?.as_str()?.parse().ok()?,
                blob: Some((b.get("offset")?.as_u64()?, b.get("length")?.as_u64()?)),
                covers: Some(p.get("referenced-data-file")?.as_str()?.to_string()),
                constant: HashMap::new(),
            })
        })
        .collect())
}

/// Write a manifest list.
fn write_list(
    rows: &[Row],
    id: i64,
    parent: Option<i64>,
    seq: i64,
    version: i64,
    first_row_id: i64,
) -> Result<Vec<u8>> {
    let f = |name: &str, t: &str, id: i32| json!({"name": name, "type": t, "field-id": id});
    let opt = |name: &str, t: Json, id: i32| json!({"name": name, "type": ["null", t], "default": null, "field-id": id});
    let mut fields = vec![
        f("manifest_path", "string", 500),
        f("manifest_length", "long", 501),
        f("partition_spec_id", "int", 502),
    ];
    if version >= 2 {
        fields.push(f("content", "int", 517));
        fields.push(f("sequence_number", "long", 515));
        fields.push(f("min_sequence_number", "long", 516));
    }
    fields.extend([
        f("added_snapshot_id", "long", 503),
        f("added_files_count", "int", 504),
        f("existing_files_count", "int", 505),
        f("deleted_files_count", "int", 506),
        f("added_rows_count", "long", 512),
        f("existing_rows_count", "long", 513),
        f("deleted_rows_count", "long", 514),
        opt(
            "partitions",
            json!({"type": "array", "element-id": 508, "items": {"type": "record", "name": "r508", "fields": [
                f("contains_null", "boolean", 509),
                opt("contains_nan", json!("boolean"), 518),
                opt("lower_bound", json!("bytes"), 510),
                opt("upper_bound", json!("bytes"), 511),
            ]}}),
            507,
        ),
    ]);
    if version >= 3 {
        fields.push(opt("first_row_id", json!("long"), 520));
    }
    let schema = json!({"type": "record", "name": "manifest_file", "fields": fields});
    let mut header: Header = vec![
        ("avro.schema".into(), schema.to_string().into()),
        ("snapshot-id".into(), id.to_string().into()),
        (
            "parent-snapshot-id".into(),
            parent.map_or("null".into(), |p| p.to_string()).into(),
        ),
        ("format-version".into(), version.to_string().into()),
    ];
    if version >= 2 {
        header.push(("sequence-number".into(), seq.to_string().into()));
    }
    if version >= 3 {
        header.push(("first-row-id".into(), first_row_id.to_string().into()));
    }
    let some = |v: Option<Avro>| match v {
        Some(v) => Avro::Union(1, Box::new(v)),
        None => Avro::Union(0, Box::new(Avro::Null)),
    };
    let int = |v: i64| Avro::Int(i32::try_from(v).unwrap_or(i32::MAX));
    let records: Vec<Avro> = rows
        .iter()
        .map(|r| {
            let mut v = vec![
                ("manifest_path", Avro::String(r.path.clone())),
                ("manifest_length", Avro::Long(r.length)),
                ("partition_spec_id", Avro::Int(r.spec)),
            ];
            if version >= 2 {
                v.push(("content", Avro::Int(r.content)));
                v.push(("sequence_number", Avro::Long(r.seq)));
                v.push(("min_sequence_number", Avro::Long(r.min_seq)));
            }
            let partitions = match &r.partitions {
                Avro::Array(a) => Some(Avro::Array(
                    a.iter()
                        .map(|p| {
                            let get =
                                |k: &str| some(rec(p, k).filter(|v| **v != Avro::Null).cloned());
                            Avro::Record(vec![
                                (
                                    "contains_null".into(),
                                    rec(p, "contains_null")
                                        .cloned()
                                        .unwrap_or(Avro::Boolean(true)),
                                ),
                                ("contains_nan".into(), get("contains_nan")),
                                ("lower_bound".into(), get("lower_bound")),
                                ("upper_bound".into(), get("upper_bound")),
                            ])
                        })
                        .collect(),
                )),
                _ => None,
            };
            v.extend([
                ("added_snapshot_id", Avro::Long(r.snapshot)),
                ("added_files_count", int(r.added.files)),
                ("existing_files_count", int(r.existing.files)),
                ("deleted_files_count", int(r.deleted.files)),
                ("added_rows_count", Avro::Long(r.added.rows)),
                ("existing_rows_count", Avro::Long(r.existing.rows)),
                ("deleted_rows_count", Avro::Long(r.deleted.rows)),
                ("partitions", some(partitions)),
            ]);
            if version >= 3 {
                v.push(("first_row_id", some(r.first_row_id.map(Avro::Long))));
            }
            Avro::Record(v.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
        })
        .collect();
    avro::write(&header, &records)
}
