//! Finding a table's deleted files in the store, and the script that brings
//! them back.
//!
//! The diagnosis runs over the table as it was: what is there, and what the
//! store still keeps of what was deleted. What it reads or counts and is
//! not there now is what must come back, and nothing else. Corecut restores
//! nothing itself: it writes a script for the owner of the storage to run.
//!
//! Google and Azure do not let anyone read a deleted file. There the
//! metadata comes back first, and a second run names the data files.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;

use super::{Problem, Report, RescueOptions, State, diagnose_with};
use crate::error::{CoreError, Result};
use crate::formats::delta::{LogName, parse_log_name};
use crate::formats::iceberg::{is_metadata_json, metadata_file_number};
use crate::formats::lance::{ManifestName, parse_manifest_name};
use crate::location::Location;
use crate::model::Format;
use crate::probe::sigv4::{encode_path, encode_query};
use crate::probe::{Gone, ListEntry, ProbeCx, RangeReader, Restore, SuffixRead};
use crate::scan::ScanOptions;

/// Files deleted this long before the ones that are missed went for a
/// reason of their own.
const INCIDENT_MS: i64 = 60 * 60 * 1000;
/// A metadata file that lived shorter than this may be a commit that failed.
const SHORT_LIFE_MS: i64 = 10 * 60 * 1000;
/// Times told to the second differ by 1000 ms when a moment apart; from here
/// on, more than a second lies between them.
const APART_MS: i64 = 2000;
/// Requests in one batch of the script; the most S3 takes.
const BATCH: usize = 1000;

/// What can be brought back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Nothing the table needs is deleted.
    NothingMissing,
    /// Everything that is missing can come back.
    Restorable,
    /// These files come first; a second run then says what else is needed.
    MetadataFirst,
    /// Some of what is missing is gone for good.
    Partly,
    /// None of what is missing is kept by the store.
    Lost,
    /// What the table held is not settled: see `blocked`.
    Undecided,
}

/// A deleted file the table needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Item {
    pub path: String,
    pub size: u64,
    pub deleted_ms: Option<i64>,
    /// When the store lets go of it, where it says.
    pub expires_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Undelete {
    pub outcome: Outcome,
    /// Whether the store was seen to keep deleted files.
    pub store_keeps_deleted: bool,
    pub restore: Vec<Item>,
    pub restore_bytes: u64,
    /// The metadata file to pass on (Iceberg), when it was worked out here.
    pub metadata: Option<String>,
    /// The table as it will be with those files back.
    pub table: Report,
    /// What the script restores.
    #[serde(skip)]
    pub(super) files: Vec<Gone>,
    /// The script and its request files, by name.
    #[serde(skip)]
    pub script: Vec<(String, Bytes)>,
}

/// The table's storage as it was before the deletion.
#[derive(Debug)]
struct Overlay<'a> {
    inner: &'a dyn RangeReader,
    root: String,
    live: HashMap<String, ListEntry>,
    gone: HashMap<String, Gone>,
    /// Listed beside the live files.
    shown: BTreeSet<String>,
    needed: Mutex<BTreeSet<String>>,
    /// Deleted files that had to be read and cannot be yet.
    unread: Mutex<BTreeSet<String>>,
    missed: Mutex<BTreeSet<String>>,
}

fn locked<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether a file holds metadata, which is read, rather than data, which is
/// only looked for.
fn is_metadata(rel: &str) -> bool {
    let name = rel.rsplit('/').next().unwrap_or(rel);
    ["metadata/", "_delta_log/", "_versions/", "_transactions/"]
        .iter()
        .any(|d| rel.starts_with(d))
        || name.ends_with(".metadata.json")
        || name.ends_with(".avro") && (name.starts_with("snap-") || name.contains("-m"))
}

impl Overlay<'_> {
    fn rel<'k>(&self, key: &'k str) -> &'k str {
        key.strip_prefix(&self.root).unwrap_or(key)
    }

    /// The deleted file to read for `key`, noted as needed.
    fn deleted(&self, key: &str) -> Result<Option<&Gone>> {
        if self.live.contains_key(key) {
            return Ok(None);
        }
        let Some(g) = self.gone.get(key) else {
            return Ok(None);
        };
        if is_metadata(self.rel(key)) {
            if !g.readable() {
                locked(&self.unread).insert(key.into());
                return Err(CoreError::not_found(key));
            }
            self.needed(key);
        }
        Ok(Some(g))
    }

    fn miss<T>(&self, key: &str, r: Result<T>) -> Result<T> {
        if matches!(r, Err(CoreError::NotFound(_))) {
            locked(&self.missed).insert(key.into());
        }
        r
    }
}

#[async_trait]
impl RangeReader for Overlay<'_> {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        let Some(g) = self.deleted(key)? else {
            return self.miss(key, self.inner.get_suffix(key, n, cx).await);
        };
        let bytes = if g.readable() && g.size > 0 {
            let at = g.size.saturating_sub(n.max(1))..g.size;
            self.inner.get_gone(g, at, cx).await?
        } else {
            Bytes::new()
        };
        Ok(SuffixRead {
            bytes,
            total_size: g.size,
            etag: None,
        })
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        match self.deleted(key)? {
            None => self.miss(key, self.inner.get_range(key, range, if_match, cx).await),
            Some(g) if g.readable() => self.inner.get_gone(g, range, cx).await,
            Some(_) => Err(CoreError::not_found(key)),
        }
    }

    async fn list_prefix(&self, prefix: &str, _cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        let mut v: Vec<ListEntry> = self
            .live
            .values()
            .cloned()
            .chain(self.shown.iter().filter_map(|k| {
                let g = self.gone.get(k)?;
                Some(ListEntry {
                    key: k.clone(),
                    size: g.size,
                    mtime_ms: g.created_ms,
                    etag: None,
                })
            }))
            .filter(|e| e.key.starts_with(prefix))
            .collect();
        v.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(v)
    }

    fn needed(&self, key: &str) {
        if !self.live.contains_key(key) && self.gone.contains_key(key) {
            locked(&self.needed).insert(key.into());
        }
    }
}

/// A file whose name says which version of the table it belongs to.
struct Numbered {
    key: String,
    version: u64,
    /// It makes the version, rather than describing it.
    commit: bool,
    created: Option<i64>,
    /// `None`: it is there.
    deleted: Option<i64>,
    live: bool,
}

fn number(format: Format, rel: &str) -> Option<(u64, bool)> {
    match format {
        Format::Delta => {
            let name = rel.strip_prefix("_delta_log/")?;
            if let Some(v) = name.strip_suffix(".crc") {
                return v.parse().ok().map(|v| (v, false));
            }
            match parse_log_name(name)? {
                LogName::Commit(v) => Some((v, true)),
                LogName::Classic(v) | LogName::V2(v) | LogName::Multi(v, ..) => Some((v, false)),
            }
        }
        Format::Lance => {
            if let Some(n) = rel.strip_prefix("_versions/") {
                return match parse_manifest_name(n)? {
                    ManifestName::Attached(v) => Some((v, true)),
                    ManifestName::Detached(_) => None,
                };
            }
            let read = rel.strip_prefix("_transactions/")?.split('-').next()?;
            read.parse::<u64>().ok().map(|v| (v + 1, false))
        }
        Format::Iceberg if is_metadata_json(rel) => Some((
            metadata_file_number(rel.strip_prefix("metadata/")?).unwrap_or(0),
            true,
        )),
        _ => None,
    }
}

/// The deleted files of an earlier table at the same place, and whether
/// that is certain. Within one table no version is made after a later one
/// was deleted; a table made anew starts over at its first version.
fn earlier_table(all: &[Numbered], first: u64) -> (BTreeSet<String>, bool) {
    let mut out = BTreeSet::new();
    let mut certain = true;
    // The latest creation of a commit up to each version.
    let mut latest: BTreeMap<u64, i64> = BTreeMap::new();
    for f in all.iter().filter(|f| f.commit) {
        if let Some(c) = f.created {
            let at = latest.entry(f.version).or_insert(c);
            *at = c.max(*at);
        }
    }
    let mut top = i64::MIN;
    for v in latest.values_mut() {
        top = top.max(*v);
        *v = top;
    }
    let start = all
        .iter()
        .filter(|f| f.commit && f.version <= first)
        .filter_map(|f| f.created)
        .max();
    // Some stores tell the time to the second: within one, neither is later.
    let sec = |ms: i64| ms.div_euclid(1000);
    for f in all.iter().filter(|f| !f.live) {
        // Without a time of deletion, one version made after a later one is
        // odd enough to ask.
        let Some(deleted) = f.deleted.or(f.created) else {
            continue;
        };
        let upto = if f.commit {
            f.version.checked_sub(1)
        } else {
            Some(f.version)
        };
        let after = upto
            .and_then(|v| latest.range(..=v).next_back())
            .is_some_and(|(_, c)| {
                sec(*c) > sec(deleted) || f.deleted.is_some() && sec(*c) == sec(deleted)
            });
        if after {
            certain &= f.deleted.is_some() && start.is_some_and(|s| sec(s) > sec(deleted));
            out.insert(f.key.clone());
        }
    }
    (out, certain)
}

/// Look for what the table at `loc` misses among the files its store keeps
/// after deletion, and write the script that brings it back.
pub async fn undelete(
    loc: &Location,
    reader: &dyn RangeReader,
    opts: &RescueOptions,
    scan: &ScanOptions,
    cx: &ProbeCx,
) -> Result<Undelete> {
    if !matches!(
        loc,
        Location::S3 { .. } | Location::Gcs { .. } | Location::Azure { .. }
    ) {
        return Err(CoreError::Unsupported(
            "deleted files are kept by S3 (with versioning), Google Cloud Storage and Azure (with soft delete); this storage keeps none".into(),
        ));
    }
    let dir = loc.store_key().unwrap_or_default().trim_end_matches('/');
    if dir.is_empty() {
        return Err(CoreError::InvalidArgument(
            "give the table's own directory, not the whole bucket".into(),
        ));
    }
    let root = format!("{dir}/");
    let mut live: HashMap<String, ListEntry> = reader
        .list_prefix(&root, cx)
        .await?
        .into_iter()
        .map(|e| (e.key.clone(), e))
        .collect();
    let deleted = reader.list_deleted(dir, cx).await?;
    let mut kept = deleted.kept;
    let mut dirs: Vec<Gone> = Vec::new();
    let mut gone: HashMap<String, Gone> = HashMap::new();
    let mut take = |files: Vec<Gone>, live: &mut HashMap<String, ListEntry>| {
        for g in files {
            if g.how == Restore::Directory {
                dirs.push(g);
            } else if let Some(e) = live.get_mut(&g.key) {
                // Brought back before: it is as old as it was. The first
                // commit of a table made anew may well have the same size.
                if deleted.times_reset
                    && g.md5.is_some()
                    && e.etag.as_deref().map(|t| t.trim_matches('"')) == g.md5.as_deref()
                {
                    e.mtime_ms = e.mtime_ms.min(g.created_ms);
                }
            } else {
                gone.insert(g.key.clone(), g);
            }
        }
    };
    take(
        deleted
            .files
            .into_iter()
            .filter(|g| g.key == dir || g.key.starts_with(&root))
            .collect(),
        &mut live,
    );
    if live.is_empty()
        && gone.is_empty()
        && dirs.is_empty()
        && matches!(loc, Location::Azure { .. })
    {
        // The table may have gone with a directory above it.
        let mut at = dir;
        while let Some((up, _)) = at.rsplit_once('/') {
            at = up;
            let mut d = reader.list_deleted(at, cx).await?;
            kept |= d.kept;
            d.files
                .retain(|g| g.key == at && g.how == Restore::Directory);
            if !d.files.is_empty() {
                dirs = d.files;
                break;
            }
        }
    }
    let rel = |k: &str| k.strip_prefix(&root).unwrap_or(k).to_string();
    let covering = |key: &str| {
        dirs.iter()
            .filter(|d| key == d.key || key.starts_with(&format!("{}/", d.key)))
            .min_by_key(|d| d.key.len())
            .cloned()
    };
    let names = |p: &str| {
        live.keys()
            .chain(gone.keys())
            .any(|k| rel(k).starts_with(p))
            || covering(&format!("{root}{}", p.trim_end_matches('/'))).is_some()
    };
    let format = if scan.metadata.is_some() {
        Format::Iceberg
    } else if names("_versions/") {
        Format::Lance
    } else if names("_delta_log/") {
        Format::Delta
    } else if names("metadata/") {
        Format::Iceberg
    } else {
        return Err(CoreError::InvalidArgument(if kept {
            "no table here, and none among the deleted files the storage still keeps".into()
        } else {
            "no table here, and the storage keeps no deleted files (versioning or soft delete is off, or their time ran out)".into()
        }));
    };
    let mut out = Undelete {
        outcome: Outcome::Undecided,
        store_keeps_deleted: kept,
        restore: Vec::new(),
        restore_bytes: 0,
        metadata: None,
        table: Report {
            format: Some(format),
            location: loc.display_safe(),
            state: State::Undecided,
            lost_rows: Some(0),
            ..Report::default()
        },
        files: Vec::new(),
        script: Vec::new(),
    };

    // A deleted directory hides what was in it: it comes back whole.
    let home = match format {
        Format::Delta => "_delta_log",
        Format::Lance => "_versions",
        _ => "metadata",
    };
    if let Some(d) = covering(&format!("{root}{home}")) {
        out.table.notes.push(
            "a deleted directory comes back with all that was in it at the time; run undelete again after it".into(),
        );
        return finish(out, Outcome::MetadataFirst, loc, scan, vec![d]);
    }

    // Which version was the last one.
    let mut all: Vec<Numbered> = Vec::new();
    for (key, created, deleted, is_live) in live
        .values()
        .map(|e| (&e.key, e.mtime_ms, None, true))
        .chain(
            gone.values()
                .map(|g| (&g.key, g.created_ms, g.deleted_ms, false)),
        )
    {
        if let Some((version, commit)) = number(format, &rel(key)) {
            all.push(Numbered {
                key: key.clone(),
                version,
                commit,
                created,
                deleted,
                live: is_live,
            });
        }
    }
    let (earlier, certain) = earlier_table(&all, u64::from(format != Format::Delta));
    let mut scan = scan.clone();
    if !earlier.is_empty() && opts.version.is_none() && scan.metadata.is_none() {
        if !certain {
            out.table.blocked.push(format!(
                "{} deleted metadata file(s) have higher version numbers than files written after they were deleted: either the table was made anew here, or part of it was put back by hand. Pass {}",
                earlier.len(),
                if format == Format::Iceberg {
                    "--metadata with the metadata file the catalog names"
                } else {
                    "--snapshot with the version to bring back"
                }
            ));
            return Ok(out);
        }
        out.table.notes.push(format!(
            "{} deleted metadata file(s) belong to an earlier table at this place and are left alone",
            earlier.len()
        ));
    }
    all.retain(|f| !certain || !earlier.contains(&f.key));
    let last = |live: bool| {
        all.iter()
            .filter(|f| f.commit && f.live == live)
            .map(|f| f.version)
            .max()
    };
    let (last_live, last_gone) = (last(true), last(false));

    if format == Format::Iceberg && scan.metadata.is_none() {
        let newer: Vec<&Numbered> = all
            .iter()
            .filter(|f| !f.live && last_live.is_none_or(|l| f.version > l))
            .collect();
        if let Some(top) = newer.iter().map(|f| f.version).max() {
            let heads: Vec<_> = newer.iter().filter(|f| f.version == top).collect();
            let head = heads[0];
            let brief = head
                .deleted
                .zip(head.created)
                .is_none_or(|(d, c)| d - c < SHORT_LIFE_MS);
            // The last to go, had all gone together, would be this one.
            let outlived = all
                .iter()
                .filter_map(|f| Some(f.deleted? - head.deleted?))
                .max()
                .unwrap_or(0);
            let doubtful = last_live.is_some()
                || heads.len() > 1
                || outlived > INCIDENT_MS
                || brief && outlived >= APART_MS;
            if doubtful {
                out.table.blocked.push(
                    "the newest metadata file is a deleted one, and may be of a commit that failed rather than the table's last: only the catalog knows. Pass --metadata with the path the catalog names, or one of the choices".into(),
                );
                let mut newest: Vec<&Numbered> = all.iter().collect();
                newest.sort_by_key(|f| std::cmp::Reverse((f.version, f.created)));
                for f in newest.iter().take(5) {
                    let at = |t: Option<i64>| t.map_or("unknown".into(), day);
                    out.table.notes.push(format!(
                        "--metadata {}: written {}, {}",
                        crate::redact::scrub(&uri(loc, &f.key)),
                        at(f.created),
                        if f.live {
                            "there".to_string()
                        } else {
                            format!("deleted {}", at(f.deleted))
                        }
                    ));
                }
                return Ok(out);
            }
            scan.metadata = Some(uri(loc, &head.key));
        }
    }
    out.metadata.clone_from(&scan.metadata);

    let kept_key: BTreeSet<&str> = all.iter().map(|f| f.key.as_str()).collect();
    let shown: BTreeSet<String> = gone
        .keys()
        .filter(|k| {
            let r = rel(k);
            if !is_metadata(&r) {
                return true;
            }
            match format {
                // Old log files a checkpoint made needless are not read.
                // Its pointer to the last checkpoint is not needed beside a log
                // that is there.
                Format::Delta => {
                    kept_key.contains(k.as_str())
                        || number(format, &r).is_none() && last_live.is_none()
                }
                // The last manifest holds everything. Transactions only
                // matter where no manifest is left.
                Format::Lance => {
                    let wanted = opts.version.and_then(|v| u64::try_from(v).ok());
                    number(format, &r).is_some_and(|(v, commit)| {
                        kept_key.contains(k.as_str())
                            && if commit {
                                match wanted {
                                    Some(w) => v == w,
                                    None => last_live.is_none_or(|l| v > l) && last_gone == Some(v),
                                }
                            } else {
                                last_live.is_none() && last_gone.is_none()
                            }
                    })
                }
                // Iceberg metadata names what it needs.
                _ => false,
            }
        })
        .cloned()
        .collect();
    let mut view = Overlay {
        inner: reader,
        root: root.clone(),
        live,
        gone,
        shown,
        needed: Mutex::default(),
        unread: Mutex::default(),
        missed: Mutex::default(),
    };
    let mut r = diagnose_with(loc, &view, opts, &scan, cx).await?;
    // Data kept outside the table's directory.
    let far: Vec<String> = locked(&view.missed)
        .iter()
        .filter(|k| !k.starts_with(&root))
        .cloned()
        .collect();
    if locked(&view.unread).is_empty()
        && let Some(prefix) = common_dir(&far)
    {
        for g in reader.list_deleted(&prefix, cx).await?.files {
            if far.contains(&g.key) && g.how != Restore::Directory {
                view.shown.insert(g.key.clone());
                view.gone.insert(g.key.clone(), g);
            }
        }
        locked(&view.needed).clear();
        r = diagnose_with(loc, &view, opts, &scan, cx).await?;
    }
    let notes = std::mem::take(&mut out.table.notes);
    out.table = r;
    out.table.output.clear();
    out.table.notes.splice(0..0, notes);

    let unread = locked(&view.unread).clone();
    let missed = locked(&view.missed).clone();
    let hidden: BTreeMap<String, Gone> = missed
        .iter()
        .filter_map(|k| covering(k))
        .map(|d| (d.key.clone(), d))
        .collect();
    if !hidden.is_empty() {
        return finish(
            out,
            Outcome::MetadataFirst,
            loc,
            &scan,
            hidden.into_values().collect(),
        );
    }
    if !unread.is_empty() {
        let since = unread
            .iter()
            .filter_map(|k| view.gone.get(k)?.deleted_ms)
            .min();
        let files = view
            .gone
            .values()
            .filter(|g| {
                let r = rel(&g.key);
                unread.contains(&g.key)
                    || format != Format::Lance
                        && is_metadata(&r)
                        && !earlier.contains(&g.key)
                        && g.deleted_ms
                            .zip(since)
                            .is_some_and(|(d, s)| d >= s - INCIDENT_MS)
            })
            .cloned()
            .collect();
        return finish(out, Outcome::MetadataFirst, loc, &scan, files);
    }
    let mut needed = locked(&view.needed).clone();
    let hint = format!("{root}metadata/version-hint.text");
    if format == Format::Iceberg
        && view.gone.contains_key(&hint)
        && !view.live.contains_key(&hint)
        && last_live.is_none()
    {
        needed.insert(hint);
    }
    let files: Vec<Gone> = needed
        .iter()
        .filter_map(|k| view.gone.get(k).cloned())
        .collect();
    let outcome = match (out.table.state, files.is_empty()) {
        (State::Undecided, _) => return Ok(out),
        (State::Intact | State::Unchecked, true) => Outcome::NothingMissing,
        (State::Intact | State::Unchecked, false) => Outcome::Restorable,
        (_, false) => Outcome::Partly,
        (_, true) => Outcome::Lost,
    };
    finish(out, outcome, loc, &scan, files)
}

/// A time as people read it.
pub fn day(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_default()
}

/// The directory all `keys` are in; `None` without one.
fn common_dir(keys: &[String]) -> Option<String> {
    let first = keys.first()?;
    let n = keys.iter().fold(first.len(), |n, k| {
        first
            .bytes()
            .zip(k.bytes())
            .take(n)
            .take_while(|(a, b)| a == b)
            .count()
    });
    let end = first.as_bytes()[..n].iter().rposition(|b| *b == b'/')?;
    Some(first[..end].to_string())
}

/// The address of `key` in the store of `loc`, unscrubbed.
fn uri(loc: &Location, key: &str) -> String {
    match loc {
        Location::S3 { bucket, .. } => format!("s3://{bucket}/{key}"),
        Location::Gcs { bucket, .. } => format!("gs://{bucket}/{key}"),
        Location::Azure {
            account,
            suffix,
            container,
            ..
        } => format!("abfss://{container}@{account}.dfs.{suffix}/{key}"),
        _ => key.to_string(),
    }
}

fn finish(
    mut out: Undelete,
    outcome: Outcome,
    loc: &Location,
    scan: &ScanOptions,
    mut files: Vec<Gone>,
) -> Result<Undelete> {
    files.sort_by(|a, b| a.key.cmp(&b.key));
    if outcome == Outcome::MetadataFirst {
        // Read without its metadata, the table looks worse than it is.
        out.table = Report {
            format: out.table.format,
            location: out.table.location,
            state: State::Undecided,
            notes: out.table.notes,
            lost_rows: Some(0),
            telemetry: out.table.telemetry,
            ..Report::default()
        };
        out.table.problems.push(Problem {
            kind: "metadata",
            path: crate::redact::scrub(&files.first().map_or(String::new(), |g| g.key.clone())),
            detail: "deleted; this storage lets no one read it before it is restored".into(),
        });
    }
    out.outcome = outcome;
    out.restore_bytes = files.iter().map(|g| g.size).sum();
    out.restore = files
        .iter()
        .map(|g| Item {
            path: crate::redact::scrub(&g.key),
            size: g.size,
            deleted_ms: g.deleted_ms,
            expires_ms: g.expires_ms,
        })
        .collect();
    if !files.is_empty() {
        out.script = script(loc, scan, &files)?;
        out.files = files;
    }
    Ok(out)
}

/// A word of a shell command.
fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

const HEAD: &str = "#!/usr/bin/env bash
# Written by `corecut undelete`. It restores deleted files, and only the ones
# listed in files.tsv; it deletes and overwrites nothing. Running it twice is safe.
set -euo pipefail
cd \"$(dirname \"${BASH_SOURCE[0]}\")\"
";

/// Sends each batch, with a fresh token, and stops at the first that fails.
const SEND: &str = r#"shopt -u patsub_replacement 2>/dev/null || true
n=0
for batch in requests-*.cfg; do
  sign_in
  requests=$(<"$batch")
  requests=${requests//@TOKEN@/$TOKEN}
  requests=${requests//@SAS@/$SAS}
  answers=$(curl --silent --show-error --parallel --parallel-max 32 --retry 5 -K <(printf '%s\n' "$requests"))
  # 409/412: the file is there already.
  if refused=$(grep -Ev '^(2[0-9][0-9]|409|412) ' <<<"$answers"); then
    printf 'refused (HTTP status, file):\n%s\n' "${refused//$SAS/}" >&2
    exit 1
  fi
  n=$((n + $(wc -l <<<"$answers")))
done
echo "restored $n file(s)"
"#;

pub(super) fn script(
    loc: &Location,
    scan: &ScanOptions,
    files: &[Gone],
) -> Result<Vec<(String, Bytes)>> {
    let mut out: Vec<(String, Bytes)> = Vec::new();
    let mut sh = String::from(HEAD);
    let mut list = String::from("path\tbytes\tdeleted\tkept until\n");
    for g in files {
        if g.key.chars().any(char::is_control) {
            return Err(CoreError::Unsupported(format!(
                "a file name with control characters: {:?}",
                g.key
            )));
        }
        let at = |t: Option<i64>| t.map_or(String::new(), day);
        let _ = writeln!(
            list,
            "{}\t{}\t{}\t{}",
            g.key,
            g.size,
            at(g.deleted_ms),
            at(g.expires_ms)
        );
    }
    let segment = |url: &str, method: &str, headers: &[String]| {
        let mut s = format!("url = \"{url}\"\nrequest = \"{method}\"\ndata = \"\"\n");
        for h in headers {
            let _ = writeln!(s, "header = \"{h}\"");
        }
        s.push_str("output = \"/dev/null\"\nwrite-out = \"%{http_code} %{url_effective}\\n\"\n");
        s
    };
    let mut requests: Vec<String> = Vec::new();
    match loc {
        Location::S3 { bucket, .. } => {
            let marks: Vec<serde_json::Value> = files
                .iter()
                .flat_map(|g| match &g.how {
                    Restore::Unmark(m) => m
                        .iter()
                        .map(|v| serde_json::json!({"Key": g.key, "VersionId": v}))
                        .collect(),
                    _ => Vec::new(),
                })
                .collect();
            for (i, b) in marks.chunks(BATCH).enumerate() {
                let j = serde_json::json!({"Objects": b, "Quiet": true});
                out.push((
                    format!("delete-markers-{:05}.json", i + 1),
                    serde_json::to_vec_pretty(&j).unwrap_or_default().into(),
                ));
            }
            let mut aws = format!(
                "aws s3api delete-objects --bucket {} --output json",
                quoted(bucket)
            );
            for (flag, v) in [
                ("--endpoint-url", &scan.store.endpoint),
                ("--region", &scan.store.region),
                ("--profile", &scan.store.profile),
            ] {
                if let Some(v) = v {
                    let _ = write!(aws, " {flag} {}", quoted(v));
                }
            }
            let _ = write!(
                sh,
                r#"# A deleted file in a versioned bucket is hidden by a delete marker. These
# commands remove the markers named in delete-markers-*.json, which brings the
# files back. Needs s3:DeleteObjectVersion.
for batch in delete-markers-*.json; do
  answer=$({aws} --delete "file://$batch")
  if grep -q '"Errors"' <<<"$answer"; then
    printf 'refused:\n%s\n' "$answer" >&2
    exit 1
  fi
done
echo "restored {} file(s)"
"#,
                files.len()
            );
        }
        Location::Gcs { bucket, .. } => {
            let host = std::env::var("STORAGE_EMULATOR_HOST").map_or(
                "https://storage.googleapis.com".to_string(),
                |h| {
                    if h.contains("://") {
                        h.trim_end_matches('/').to_string()
                    } else {
                        format!("http://{h}")
                    }
                },
            );
            for g in files {
                let object = format!("b/{}/o/{}", encode_query(bucket), encode_query(&g.key));
                let id = encode_query(&g.id);
                let url = if g.how == Restore::Copy {
                    format!(
                        "{host}/storage/v1/{object}/copyTo/{object}?sourceGeneration={id}&ifGenerationMatch=0"
                    )
                } else {
                    format!(
                        "{host}/storage/v1/{object}/restore?generation={id}&ifGenerationMatch=0"
                    )
                };
                requests.push(segment(
                    &url,
                    "POST",
                    &["Authorization: Bearer @TOKEN@".into()],
                ));
            }
            sh.push_str(
                r#"# Each request of requests-*.cfg restores one soft-deleted object, unless one is
# there already. Needs storage.objects.restore and storage.objects.create.
SAS=
sign_in() { TOKEN=${GOOGLE_OAUTH_ACCESS_TOKEN:-$(gcloud auth print-access-token)}; }
"#,
            );
            sh.push_str(SEND);
        }
        Location::Azure {
            account,
            suffix,
            container,
            ..
        } => {
            let host = std::env::var("AZURE_STORAGE_BLOB_ENDPOINT").map_or_else(
                |_| format!("https://{account}.blob.{suffix}"),
                |h| h.trim_end_matches('/').to_string(),
            );
            for g in files {
                let blob = format!("{host}/{}/{}", encode_query(container), encode_path(&g.key));
                let mut headers =
                    vec!["x-ms-version: 2021-12-02".to_string(), "@AUTH@".to_string()];
                let url = if g.how == Restore::Copy {
                    headers.push(format!(
                        "x-ms-copy-source: {blob}?versionid={}@SAS@",
                        encode_query(&g.id)
                    ));
                    headers.push("If-None-Match: *".into());
                    // The signature needs a query to join.
                    format!("{blob}?timeout=60@SAS@")
                } else {
                    // Where the account has directories, a deleted path is
                    // told from its namesakes by a deletion id.
                    if !g.id.is_empty() && g.id.bytes().all(|b| b.is_ascii_digit()) {
                        headers.push(format!(
                            "x-ms-undelete-source: {}?deletionid={}",
                            encode_path(&g.key),
                            g.id
                        ));
                    }
                    format!("{blob}?comp=undelete@SAS@")
                };
                requests.push(segment(&url, "PUT", &headers));
            }
            sh.push_str(
                r#"# Each request of requests-*.cfg undeletes one blob. Needs the role Storage Blob
# Data Contributor, or a SAS with write permission in AZURE_STORAGE_SAS_TOKEN.
SAS=${AZURE_STORAGE_SAS_TOKEN:-}
SAS=${SAS#\?}
SAS=${SAS:+&$SAS}
sign_in() {
  if [ -n "$SAS" ]; then
    TOKEN="X-Signed-By: SAS"
  else
    TOKEN="Authorization: Bearer ${AZURE_ACCESS_TOKEN:-$(az account get-access-token --resource https://storage.azure.com/ --query accessToken --output tsv)}"
  fi
}
"#,
            );
            sh.push_str(SEND);
            for r in &mut requests {
                *r = r.replace("@AUTH@", "@TOKEN@");
            }
        }
        _ => {}
    }
    for (i, b) in requests.chunks(BATCH).enumerate() {
        out.push((
            format!("requests-{:05}.cfg", i + 1),
            b.join("next\n").into(),
        ));
    }
    out.push(("files.tsv".into(), list.into()));
    out.push(("restore.sh".into(), sh.into()));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(version: u64, created: i64, deleted: Option<i64>) -> Numbered {
        Numbered {
            key: format!("{version}@{created}"),
            version,
            commit: true,
            created: Some(created * 1000),
            deleted: deleted.map(|d| d * 1000),
            live: deleted.is_none(),
        }
    }

    #[test]
    fn a_table_made_anew_is_told_from_one_put_back_by_hand() {
        // One table, all of it deleted.
        let one = [f(0, 10, Some(90)), f(1, 20, Some(91)), f(2, 30, Some(89))];
        assert_eq!(earlier_table(&one, 0), (BTreeSet::new(), true));
        // Dropped, and made anew with fewer versions.
        let anew = [f(0, 100, None), f(1, 110, None), f(2, 30, Some(90))];
        let (out, certain) = earlier_table(&anew, 0);
        assert!(out.contains("2@30") && out.len() == 1 && certain);
        // Commit 1 was copied back after the deletion.
        let hand = [f(0, 10, Some(90)), f(1, 100, None), f(2, 30, Some(91))];
        let (out, certain) = earlier_table(&hand, 0);
        assert!(!out.is_empty() && !certain);
        // In the same second: not settled.
        let close = [f(0, 90, None), f(1, 30, Some(90))];
        assert!(!earlier_table(&close, 0).1);
        // Old versions cleaned up while the table goes on.
        let cleaned = [f(0, 10, Some(50)), f(1, 20, Some(50)), f(2, 60, None)];
        assert_eq!(earlier_table(&cleaned, 0), (BTreeSet::new(), true));
    }

    #[test]
    fn common_directories() {
        let v = |s: &[&str]| s.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        assert_eq!(
            common_dir(&v(&["a/b/c1", "a/b/c2"])).as_deref(),
            Some("a/b")
        );
        assert_eq!(common_dir(&v(&["a/b", "c/d"])), None);
        assert_eq!(common_dir(&[]), None);
    }

    #[test]
    fn a_script_only_ever_names_delete_markers() {
        let loc = Location::parse("s3://b/t").unwrap();
        let g = Gone {
            key: "t/it's \"x\"".into(),
            size: 5,
            created_ms: None,
            deleted_ms: Some(0),
            expires_ms: None,
            id: "DATA".into(),
            md5: None,
            how: Restore::Unmark(vec!["M1".into(), "M2".into()]),
        };
        let out = script(&loc, &ScanOptions::default(), std::slice::from_ref(&g)).unwrap();
        let all: String = out
            .iter()
            .map(|(_, b)| String::from_utf8_lossy(b).into_owned())
            .collect();
        assert!(all.contains("\"M1\"") && all.contains("\"M2\""));
        assert!(!all.contains("DATA"), "{all}");
        let bad = Gone {
            key: "t/a\nb".into(),
            ..g
        };
        assert!(script(&loc, &ScanOptions::default(), &[bad]).is_err());
    }

    #[test]
    fn azure_restore_script_treats_409_as_already_present() {
        let loc = Location::parse("abfss://c@acct.dfs.core.windows.net/t").unwrap();
        let g = Gone {
            key: "t/data/0.parquet".into(),
            size: 10,
            created_ms: None,
            deleted_ms: Some(0),
            expires_ms: None,
            id: "12345".into(),
            md5: None,
            how: Restore::Undelete,
        };
        let out = script(&loc, &ScanOptions::default(), &[g]).unwrap();
        let sh = out
            .iter()
            .find(|(n, _)| n == "restore.sh")
            .map(|(_, b)| String::from_utf8_lossy(b).into_owned())
            .unwrap();
        assert!(sh.contains("2[0-9][0-9]|409|412"), "{sh}");
        assert!(!sh.contains("--retry-all-errors"), "{sh}");
    }
}
