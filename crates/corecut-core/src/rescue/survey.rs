//! `corecut check` on more than one table: every Iceberg, Delta and Lance
//! table below a directory, or in an Iceberg REST catalog.
//!
//! A directory is listed once, and each table is judged from its part of the
//! listing. A table found broken is judged again from a listing of its own:
//! a commit or a cleanup may have run since the first.

use std::collections::BTreeSet;
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use serde::Serialize;

use super::{Report, RescueOptions, State, diagnose_with};
use crate::catalog;
use crate::error::{CoreError, ErrorInfo, Result};
use crate::location::Location;
use crate::model::Format;
use crate::probe::{ListEntry, ProbeCx, RangeReader, SuffixRead, reader_for};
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
                let inside = format!("{dir}/");
                let from = files.partition_point(|e| e.key < inside);
                let n = files[from..].partition_point(|e| e.key.starts_with(&inside));
                &files[from..from + n]
            };
            let known = Listed {
                inner: reader,
                dir,
                files: below,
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

async fn gather(
    each: impl Iterator<Item = impl Future<Output = Result<Table>>>,
) -> Result<Vec<Table>> {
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
