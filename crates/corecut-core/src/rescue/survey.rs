//! `corecut check` and `corecut undelete` on more than one table: every
//! Iceberg, Delta and Lance table below a directory, or, for `check`, in an
//! Iceberg REST catalog.
//!
//! A directory is listed once, and each table is judged from its part of the
//! listing. A table found broken is judged again from a listing of its own:
//! a commit or a cleanup may have run since the first.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use serde::Serialize;

use super::undelete::{self, Outcome, Undelete};
use super::{Report, RescueOptions, State, diagnose_with};
use crate::catalog;
use crate::error::{CoreError, ErrorInfo, Result};
use crate::location::Location;
use crate::model::Format;
use crate::probe::{
    Deleted, Gone, ListEntry, ProbeCx, RangeReader, Restore, SuffixRead, reader_for,
};
use crate::scan::ScanOptions;

/// Tables judged at a time.
const AT_ONCE: usize = 8;

/// One table of a [`Survey`].
#[derive(Debug, Serialize)]
pub struct Table {
    /// Its address, as `check` takes it.
    pub uri: String,
    pub format: Option<Format>,
    /// `None` when it could not be checked.
    pub state: Option<State>,
    /// What is wrong with it, unless it is intact.
    pub report: Option<Report>,
    /// Why it could not be checked.
    pub error: Option<ErrorInfo>,
}

/// What `check` found below a directory or in a catalog.
#[derive(Debug, Default, Serialize)]
pub struct Survey {
    pub tables: Vec<Table>,
    /// Files below the directory that are in no table found: a table whose
    /// whole log is gone leaves nothing else.
    pub other_files: u64,
}

/// One table, or many.
#[derive(Debug)]
pub enum Checked {
    One(Box<Report>),
    Many(Survey),
}

/// Whether a file directly in `metadata/` is Iceberg's.
fn is_iceberg_metadata(name: &str) -> bool {
    name.ends_with(".metadata.json")
        || name.ends_with(".metadata.json.gz")
        || name == "version-hint.text"
        || name.strip_suffix(".avro").is_some_and(|n| {
            n.starts_with("snap-")
                || n.rsplit_once("-m")
                    .is_some_and(|(_, d)| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
        })
}

/// The root of the table a file is the metadata of.
fn table_of(rel: &str) -> Option<&str> {
    let mut at = 0;
    while let Some(n) = rel[at..].find('/') {
        let dir = &rel[at..at + n];
        let rest = &rel[at + n + 1..];
        if matches!(dir, "_delta_log" | "_versions" | "_transactions")
            || dir == "metadata" && !rest.contains('/') && is_iceberg_metadata(rest)
        {
            return Some(rel[..at].trim_end_matches('/'));
        }
        at += n + 1;
    }
    None
}

/// The directories above `rel`, nearest first, and what is left below each.
fn above(rel: &str) -> impl Iterator<Item = (&str, &str)> {
    rel.rmatch_indices('/')
        .map(|(i, _)| (&rel[..i], &rel[i + 1..]))
        .chain((!rel.is_empty()).then_some(("", rel)))
}

/// The tables among files named relative to one directory (`""`: the
/// directory itself).
fn tables_among<'a>(files: impl Iterator<Item = &'a str>) -> BTreeSet<&'a str> {
    let all: BTreeSet<&str> = files.filter_map(table_of).collect();
    // A Lance table keeps its branches (`tree/`) and parts of itself (`_…`)
    // as datasets inside it.
    let part = |t: &str| {
        above(t).any(|(up, rest)| {
            all.contains(up) && (rest.starts_with('_') || rest.starts_with("tree/"))
        })
    };
    all.iter().copied().filter(|t| !part(t)).collect()
}

/// A store whose listing of one directory is known.
#[derive(Debug)]
struct Listed<'a> {
    inner: &'a dyn RangeReader,
    /// The directory, without a slash at its end.
    dir: &'a str,
    files: &'a [ListEntry],
    /// Its deleted files, where they were asked for.
    deleted: Option<Deleted>,
}

/// The part of `all`, sorted by key, whose keys start with `p`.
fn starting<'a, T>(all: &'a [T], key: impl Fn(&T) -> &str, p: &str) -> &'a [T] {
    let from = all.partition_point(|e| key(e) < p);
    let n = all[from..].partition_point(|e| key(e).starts_with(p));
    &all[from..from + n]
}

#[async_trait]
impl RangeReader for Listed<'_> {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        self.inner.get_suffix(key, n, cx).await
    }
    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        self.inner.get_range(key, range, if_match, cx).await
    }
    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        if prefix.trim_end_matches('/') == self.dir && !self.files.is_empty() {
            return Ok(self.files.to_vec());
        }
        self.inner.list_prefix(prefix, cx).await
    }
    async fn list_deleted(&self, prefix: &str, cx: &ProbeCx) -> Result<Deleted> {
        match &self.deleted {
            Some(d) if prefix == self.dir => Ok(d.clone()),
            _ => self.inner.list_deleted(prefix, cx).await,
        }
    }
    async fn get_gone(&self, gone: &Gone, range: Range<u64>, cx: &ProbeCx) -> Result<Bytes> {
        self.inner.get_gone(gone, range, cx).await
    }
}

/// Judge the table at `loc`, or every table below it.
pub async fn check(loc: &Location, scan: &ScanOptions, cx: &ProbeCx) -> Result<Checked> {
    let reader = reader_for(loc, &scan.store)?;
    let reader = reader.as_ref();
    let one = async |reader: &dyn RangeReader| {
        diagnose_with(loc, reader, &RescueOptions::default(), scan, cx)
            .await
            .map(|r| Checked::One(Box::new(r)))
    };
    if scan.metadata.is_some() || matches!(loc, Location::Https(_)) {
        return one(reader).await;
    }
    let root = loc.root_key();
    let dir = root.trim_end_matches('/');
    let base = if dir.is_empty() && loc.store_key().is_some() {
        String::new()
    } else {
        format!("{dir}/")
    };
    let prefix = if loc.store_key().is_some() {
        &base
    } else {
        &root
    };
    let files = reader.list_prefix(prefix, cx).await?;
    let rel = |e: &'_ ListEntry| e.key.strip_prefix(&base).map(str::len).unwrap_or_default();
    let names = files.iter().map(|e| &e.key[e.key.len() - rel(e)..]);
    let tables = tables_among(names.clone());
    if tables.iter().all(|t| t.is_empty()) {
        return one(&Listed {
            inner: reader,
            dir,
            files: &files,
            deleted: None,
        })
        .await;
    }
    let other_files = names
        .filter(|n| !n.is_empty() && !above(n).any(|(up, _)| tables.contains(up)))
        .count() as u64;
    let judge = |t: String| {
        let at = loc.below(&t);
        let key = format!("{base}{t}");
        let files = &files;
        async move {
            let dir = key.trim_end_matches('/');
            let below = if t.is_empty() {
                files.as_slice()
            } else {
                starting(files, |e| &e.key, &format!("{dir}/"))
            };
            let known = Listed {
                inner: reader,
                dir,
                files: below,
                deleted: None,
            };
            let opts = RescueOptions::default();
            let mut r = diagnose_with(&at, &known, &opts, scan, cx).await;
            if !matches!(&r, Ok(r) if r.state == State::Intact) {
                r = diagnose_with(&at, reader, &opts, scan, cx).await;
            }
            table(at.display_safe(), r)
        }
    };
    Ok(Checked::Many(Survey {
        tables: gather(tables.iter().map(|t| (*t).to_string()).map(judge)).await?,
        other_files,
    }))
}

/// A table that is there, and what `undelete` finds for it.
#[derive(Debug, Serialize)]
pub struct Recovered {
    pub uri: String,
    /// The table is whole as it is, and later versions of it were deleted.
    /// The script leaves it alone.
    pub set_back: bool,
    /// Files that could not be looked at, where nothing is known to be missing.
    pub unchecked: u64,
    /// What it needs; `None` when that is nothing, or could not be told.
    pub undelete: Option<Undelete>,
    pub error: Option<ErrorInfo>,
}

/// A table without any metadata left. It may have been dropped on purpose,
/// so the script leaves it alone.
#[derive(Debug, Serialize)]
pub struct Dropped {
    pub uri: String,
    /// Its deleted files the store still keeps.
    pub files: u64,
    /// Its deleted directories: the store does not tell what was in them.
    pub directories: u64,
    pub bytes: u64,
    /// Files of it that are still there.
    pub left: u64,
    /// When the last of them was deleted.
    pub deleted_ms: Option<i64>,
    /// When the store lets go of the first of them, where it says.
    pub expires_ms: Option<i64>,
}

/// What `undelete` found below a directory.
#[derive(Debug, Default, Serialize)]
pub struct Recovery {
    pub store_keeps_deleted: bool,
    pub tables: Vec<Recovered>,
    pub dropped: Vec<Dropped>,
    /// How many files the script restores, and their bytes.
    pub restore_count: u64,
    pub restore_bytes: u64,
    /// One script for every table it is not left out for.
    #[serde(skip)]
    pub script: Vec<(String, Bytes)>,
}

/// One table, or many.
#[derive(Debug)]
pub enum Found {
    One(Box<Undelete>),
    Many(Recovery),
}

/// Tables without metadata of their own, by the deleted files of each:
/// `gone` are names relative to one directory, with the deleted
/// directories apart, whose content is not known.
fn dropped_among<'a>(
    live: &BTreeSet<&str>,
    gone: impl Iterator<Item = &'a str>,
    dirs: impl Iterator<Item = &'a str>,
) -> BTreeSet<&'a str> {
    let mut out: BTreeSet<&str> = gone.filter_map(table_of).collect();
    let mut unknown = Vec::new();
    for d in dirs {
        let (up, name) = d.rsplit_once('/').unwrap_or(("", d));
        match name {
            "_delta_log" | "_versions" | "_transactions" | "metadata" => {
                out.insert(up);
            }
            _ if name.starts_with(['_', '.']) => {}
            _ => unknown.push(d),
        }
    }
    let known: BTreeSet<&str> = live.iter().copied().chain(out.iter().copied()).collect();
    out.extend(
        unknown
            .into_iter()
            .filter(|d| !d.is_empty() && !above(d).any(|(up, _)| known.contains(up))),
    );
    out.retain(|t| !live.contains(t));
    out
}

/// Look for what the table at `loc` misses among the deleted files its store
/// keeps, or for what every broken table below it does.
pub async fn undelete(
    loc: &Location,
    opts: &RescueOptions,
    scan: &ScanOptions,
    cx: &ProbeCx,
) -> Result<Found> {
    let reader = reader_for(loc, &scan.store)?;
    let reader = reader.as_ref();
    let one = async |reader: &dyn RangeReader| {
        undelete::undelete(loc, reader, opts, scan, cx)
            .await
            .map(|u| Found::One(Box::new(u)))
    };
    if scan.metadata.is_some()
        || opts.version.is_some()
        || !matches!(
            loc,
            Location::S3 { .. } | Location::Gcs { .. } | Location::Azure { .. }
        )
    {
        return one(reader).await;
    }
    let dir = loc.store_key().unwrap_or_default().trim_end_matches('/');
    let base = if dir.is_empty() {
        String::new()
    } else {
        format!("{dir}/")
    };
    let mut files = reader.list_prefix(&base, cx).await?;
    files.sort_by(|a, b| a.key.cmp(&b.key));
    let mut deleted = reader.list_deleted(dir, cx).await?;
    deleted.files.sort_by(|a, b| a.key.cmp(&b.key));
    let there = |k: &str| files.binary_search_by(|e| e.key.as_str().cmp(k)).is_ok();
    // The directory itself, when it was deleted, says nothing of its tables.
    let gone: Vec<(&str, &Gone)> = deleted
        .files
        .iter()
        .filter(|g| !there(&g.key))
        .filter_map(|g| Some((g.key.strip_prefix(&base)?, g)))
        .collect();
    let live: BTreeSet<&str> = files
        .iter()
        .filter_map(|e| table_of(e.key.strip_prefix(&base)?))
        .collect();
    let of = |dirs: bool| {
        gone.iter()
            .filter(move |(_, g)| (g.how == Restore::Directory) == dirs)
            .map(|(k, _)| *k)
    };
    let dropped = dropped_among(&live, of(false), of(true));
    let part = |t: &str| {
        above(t).any(|(up, rest)| {
            (live.contains(up) || dropped.contains(up))
                && (rest.starts_with('_') || rest.starts_with("tree/"))
        })
    };
    let tables: Vec<&str> = live.iter().copied().filter(|t| !part(t)).collect();
    let dropped: Vec<&str> = dropped.iter().copied().filter(|t| !part(t)).collect();
    let known = |t: &str| {
        let key = format!("{base}{t}");
        let key = key.trim_end_matches('/').to_string();
        let below = if key.is_empty() {
            String::new()
        } else {
            format!("{key}/")
        };
        let files = starting(&files, |e| &e.key, &below);
        let d = Deleted {
            files: starting(&deleted.files, |g| &g.key, &key)
                .iter()
                .filter(|g| g.key == key || g.key.starts_with(&below))
                .cloned()
                .collect(),
            ..Deleted {
                files: Vec::new(),
                ..deleted
            }
        };
        (key, files, d)
    };
    let only = tables.is_empty() && dropped.iter().all(|t| t.is_empty());
    if only || tables.first() == Some(&"") {
        let (key, files, deleted) = known("");
        return one(&Listed {
            inner: reader,
            dir: &key,
            files,
            deleted: Some(deleted),
        })
        .await;
    }

    let judge = |t: String| {
        let (key, files, deleted) = known(&t);
        let at = loc.below(&t);
        async move {
            let none = RescueOptions::default();
            let listed = Listed {
                inner: reader,
                dir: &key,
                files,
                deleted: Some(deleted),
            };
            let whole =
                |r: &Result<Undelete>| matches!(r, Ok(u) if u.outcome == Outcome::NothingMissing);
            let missing_none = |s| matches!(s, State::Intact | State::Unchecked);
            let mut set_back = false;
            let mut r = undelete::undelete(&at, &listed, &none, scan, cx).await;
            if !whole(&r) {
                r = undelete::undelete(&at, reader, &none, scan, cx).await;
            }
            if !whole(&r)
                && let Ok(u) = &r
                && let Ok(now) = diagnose_with(&at, reader, &none, scan, cx).await
                && missing_none(now.state)
            {
                // Whole as it is. A deleted version after its last one may be
                // of a commit that failed.
                set_back = !matches!(u.outcome, Outcome::Undecided | Outcome::Lost);
                if !set_back {
                    let mut t = recovered(&at, false, None, None);
                    t.unchecked = now.unchecked;
                    return Ok((t, Vec::new()));
                }
            }
            Ok(match r {
                Ok(mut u) => {
                    let files = std::mem::take(&mut u.files);
                    let whole = u.outcome == Outcome::NothingMissing;
                    let unchecked = if whole { u.table.unchecked } else { 0 };
                    let files = if set_back { Vec::new() } else { files };
                    let mut t = recovered(&at, set_back, (!whole).then_some(u), None);
                    t.unchecked = unchecked;
                    (t, files)
                }
                Err(e @ CoreError::Cancelled) => return Err(e),
                Err(e) => (recovered(&at, false, None, Some(e.to_info())), Vec::new()),
            })
        }
    };
    let mut out = Recovery {
        store_keeps_deleted: deleted.kept,
        ..Recovery::default()
    };
    // Two tables may need the same file.
    let mut restore: BTreeMap<String, Gone> = BTreeMap::new();
    for (t, files) in gather(tables.iter().map(|t| (*t).to_string()).map(judge)).await? {
        out.tables.push(t);
        restore.extend(files.into_iter().map(|g| (g.key.clone(), g)));
    }
    for t in &dropped {
        let (_, left, d) = known(t);
        let d: Vec<&Gone> = d.files.iter().filter(|g| !there(&g.key)).collect();
        out.dropped.push(Dropped {
            uri: loc.below(t).display_safe(),
            files: d.iter().filter(|g| g.how != Restore::Directory).count() as u64,
            directories: d.iter().filter(|g| g.how == Restore::Directory).count() as u64,
            bytes: d.iter().map(|g| g.size).sum(),
            left: left.len() as u64,
            deleted_ms: d.iter().filter_map(|g| g.deleted_ms).max(),
            expires_ms: d.iter().filter_map(|g| g.expires_ms).min(),
        });
    }
    out.dropped.sort_by_key(|d| std::cmp::Reverse(d.deleted_ms));
    let restore: Vec<Gone> = restore.into_values().collect();
    out.restore_count = restore.len() as u64;
    out.restore_bytes = restore.iter().map(|g| g.size).sum();
    if !restore.is_empty() {
        out.script = undelete::script(loc, scan, &restore)?;
    }
    Ok(Found::Many(out))
}

fn recovered(
    at: &Location,
    set_back: bool,
    undelete: Option<Undelete>,
    error: Option<ErrorInfo>,
) -> Recovered {
    Recovered {
        uri: at.display_safe(),
        set_back,
        unchecked: 0,
        undelete,
        error,
    }
}

/// Judge every table of a catalog, or of one of its namespaces
/// ([`catalog::is_list_url`]).
pub async fn check_catalog(
    url: &str,
    token: Option<&str>,
    scan: &ScanOptions,
    cx: &ProbeCx,
) -> Result<Survey> {
    if scan.metadata.is_some() {
        return Err(CoreError::InvalidArgument(
            "--metadata names one table's file: give that table's address".into(),
        ));
    }
    let (urls, unread) = catalog::tables(url, token, cx).await?;
    let judge = |url: String| async move {
        let once = async || {
            let mut opts = scan.clone();
            let loc = catalog::locate(&url, token, &mut opts).await?;
            let reader = reader_for(&loc, &opts.store)?;
            diagnose_with(&loc, reader.as_ref(), &RescueOptions::default(), &opts, cx).await
        };
        let mut r = once().await;
        if !matches!(&r, Ok(r) if r.state == State::Intact) {
            r = once().await;
        }
        table(crate::redact::scrub(&url), r)
    };
    let mut tables = gather(urls.into_iter().map(judge)).await?;
    for (url, e) in unread {
        tables.push(table(crate::redact::scrub(&url), Err(e))?);
    }
    Ok(Survey {
        tables,
        other_files: 0,
    })
}

fn table(uri: String, r: Result<Report>) -> Result<Table> {
    Ok(match r {
        Ok(mut r) => {
            // Not a rescue: the new table's metadata is not wanted.
            r.output = Vec::new();
            Table {
                uri,
                format: r.format,
                state: Some(r.state),
                report: (r.state != State::Intact).then_some(r),
                error: None,
            }
        }
        Err(e @ CoreError::Cancelled) => return Err(e),
        Err(e) => Table {
            uri,
            format: None,
            state: None,
            report: None,
            error: Some(e.to_info()),
        },
    })
}

async fn gather<T>(each: impl Iterator<Item = impl Future<Output = Result<T>>>) -> Result<Vec<T>> {
    let mut all = Vec::new();
    let mut s = std::pin::pin!(futures::stream::iter(each).buffered(AT_ONCE));
    while let Some(t) = s.next().await {
        all.push(t?);
    }
    Ok(all)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(files: &[&'static str]) -> Vec<&'static str> {
        tables_among(files.iter().copied()).into_iter().collect()
    }

    #[test]
    fn tables_are_found_by_their_metadata() {
        assert_eq!(
            found(&[
                "a/_delta_log/00000000000000000000.json",
                "a/k=1/part-0.parquet",
                "db/b/metadata/v3.metadata.json",
                "db/b/metadata/version-hint.text",
                "db/c/metadata/snap-1-1-x.avro",
                "db/d/metadata/0f-m0.avro",
                "e.lance/_versions/1.manifest",
                "f.lance/_transactions/0-x.txn",
                "plain/part-0.parquet",
                "plain/metadata/readme.txt",
                "plain/metadata/export.avro",
                "metadata.json",
            ]),
            ["a", "db/b", "db/c", "db/d", "e.lance", "f.lance"]
        );
        assert_eq!(found(&["_delta_log/0.json", "data/x.parquet"]), [""]);
        assert!(found(&["x.parquet", "_delta_log"]).is_empty());
    }

    #[test]
    fn dropped_tables_are_told_from_parts_of_others() {
        let live = BTreeSet::from(["a", "db/b"]);
        let found = |files: &[&'static str], dirs: &[&'static str]| -> Vec<&'static str> {
            dropped_among(&live, files.iter().copied(), dirs.iter().copied())
                .into_iter()
                .collect()
        };
        // A table that is there, whatever it lost, was not dropped.
        assert_eq!(
            found(
                &[
                    "a/_delta_log/3.json",
                    "c/_delta_log/0.json",
                    "c/x.parquet",
                    "y.parquet"
                ],
                &["db/b/data", "a/k=1"]
            ),
            ["c"]
        );
        // What a deleted directory held is not known: it may be a table.
        assert_eq!(
            found(
                &[],
                &["d/_delta_log", "d/k=1", "e", "db", "_temporary", "f/.tmp"]
            ),
            ["d", "db", "e"]
        );
    }

    #[test]
    fn parts_of_a_table_are_not_tables_of_their_own() {
        assert_eq!(
            found(&[
                "l/_versions/1.manifest",
                "l/tree/dev/_versions/2.manifest",
                "l/_mem_wal/s/g/_versions/1.manifest",
                "l/sub/_versions/1.manifest",
                "tree/x/_versions/1.manifest",
            ]),
            ["l", "l/sub", "tree/x"]
        );
        // The directory itself may be a table with others inside.
        assert_eq!(
            found(&[
                "_versions/1.manifest",
                "_x/_versions/1.manifest",
                "t/_delta_log/0.json"
            ]),
            ["", "t"]
        );
    }
}
