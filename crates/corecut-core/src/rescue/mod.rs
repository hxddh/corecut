//! Diagnosis and rescue of tables whose metadata or data files are gone.
//!
//! [`diagnose`] reads a table the way it is on storage, says what is
//! missing, and works out the metadata of a new table over the files that
//! survive. It never writes: the new metadata is returned in
//! [`Report::output`] for the caller to store somewhere else.
//!
//! One rule runs through every format: a row is either proven by what the
//! table itself recorded (counts, sizes, sequence numbers) or left out and
//! said to be. Where the evidence fits more than one answer the rescue is
//! blocked, with the choices listed.

mod abroad;
mod avro;
mod delta;
pub(crate) mod iceberg;
pub mod lance;
pub mod survey;
pub mod undelete;

use abroad::{is_far, shown};
use bytes::Bytes;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::error::{CoreError, Result};
use crate::formats::parquet::{PageKeys, read_footer};
use crate::location::Location;
use crate::model::Format;
use crate::probe::{Budget, ListEntry, ProbeCx, ProbeTelemetry, RangeReader, reader_for};
use crate::scan::{ScanCtx, ScanOptions};

/// What the caller decides.
#[derive(Debug, Clone, Default)]
pub struct RescueOptions {
    /// The table as the user wrote it: absolute paths in new metadata keep
    /// its scheme (`s3a://`).
    pub source: String,
    /// Where the new table will live.
    pub destination: String,
    /// The snapshot (Iceberg) or version (Delta, Lance) to rescue.
    pub version: Option<i64>,
    /// Go on without files whose contents cannot be proven.
    pub accept_loss: bool,
    /// Go on without lost delete files: the rows they deleted come back.
    pub accept_undeleted: bool,
    /// Only the verdict is wanted, not the metadata of a new table.
    pub verdict_only: bool,
}

/// The verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Every file the table references is there.
    #[default]
    Intact,
    /// Nothing is known to be missing, and some files could not be looked
    /// at: see `unchecked`.
    Unchecked,
    /// Something is missing and no row is lost.
    Recoverable,
    /// Rows are lost with their files; the rest is recoverable.
    RowsLost,
    /// What survives does not settle what the table held.
    Undecided,
}

/// One thing that is wrong.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Problem {
    /// `metadata`, `manifest_list`, `manifest`, `data_file`, `delete_file`,
    /// `log`, `index`.
    pub kind: &'static str,
    pub path: String,
    pub detail: String,
}

/// A total the table recorded, against what was recovered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Check {
    pub what: String,
    pub recorded: u64,
    pub recovered: u64,
}

/// What [`diagnose`] found.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Report {
    pub format: Option<Format>,
    pub location: String,
    pub state: State,
    /// The snapshot or version judged.
    pub version: Option<i64>,
    pub problems: Vec<Problem>,
    /// Live data files recovered, and the rows in them (`None`: not
    /// recorded for every file). Deleted rows are not subtracted from
    /// `rows`; `deleted_rows` counts them.
    pub files: u64,
    pub rows: Option<u64>,
    pub deleted_rows: u64,
    pub lost_files: u64,
    /// Rows lost (`None`: some, of unknown number).
    pub lost_rows: Option<u64>,
    /// Totals the table recorded, checked before lost files are left out.
    pub checks: Vec<Check>,
    /// Why no table can be written yet, and what would settle it.
    pub blocked: Vec<String>,
    /// The newest earlier version found whole, when `blocked`.
    pub fallback_version: Option<i64>,
    pub notes: Vec<String>,
    /// Files that could not be looked at.
    pub unchecked: u64,
    /// The other stores the table's files are missing from.
    pub elsewhere: Vec<String>,
    /// The last version with all of its metadata, when all that is in doubt is
    /// whether a commit after it was finished.
    #[serde(skip)]
    pub(crate) tip: Option<i64>,
    /// The new table's metadata, by path below its root.
    #[serde(skip)]
    pub output: Vec<(String, Bytes)>,
    /// What the diagnosis read.
    #[serde(skip)]
    pub telemetry: Option<ProbeTelemetry>,
}

impl Report {
    fn problem(&mut self, kind: &'static str, path: &str, detail: impl Into<String>) {
        self.problems.push(Problem {
            kind,
            path: crate::redact::scrub(path),
            detail: crate::redact::scrub(&detail.into()),
        });
    }

    fn lose(&mut self, files: u64, rows: Option<u64>) {
        self.lost_files += files;
        self.lost_rows = self.lost_rows.zip(rows).map(|(a, b)| a + b);
    }

    fn check(&mut self, what: &str, recorded: Option<u64>, recovered: u64) -> bool {
        if let Some(recorded) = recorded {
            self.checks.push(Check {
                what: what.into(),
                recorded,
                recovered,
            });
        }
        recorded.is_none_or(|r| r == recovered)
    }

    fn finish(mut self) -> Self {
        self.state = if !self.blocked.is_empty() {
            self.output.clear();
            State::Undecided
        } else if self.problems.is_empty() {
            self.output.clear();
            if self.unchecked > 0 {
                State::Unchecked
            } else {
                State::Intact
            }
        } else if self.lost_files > 0 || self.lost_rows != Some(0) {
            State::RowsLost
        } else {
            State::Recoverable
        };
        self
    }
}

/// Diagnose the table at `loc`. `scan.metadata` names the Iceberg metadata
/// file its catalog points at, there or not.
pub async fn diagnose(
    loc: &Location,
    opts: &RescueOptions,
    scan: &ScanOptions,
    cancel: CancellationToken,
) -> Result<Report> {
    let reader = reader_for(loc, &scan.store)?;
    let cx = ProbeCx::new(
        Budget::new(scan.max_requests, scan.max_transfer_bytes),
        cancel,
    );
    diagnose_with(loc, reader.as_ref(), opts, scan, &cx).await
}

/// The directories a table's metadata is in.
const METADATA: [&str; 4] = ["metadata/", "_delta_log/", "_versions/", "_transactions/"];

/// The most looks at a table that changes while it is judged.
const LOOKS: usize = 12;

/// The seconds a commit that seems under way is waited for, at each look.
/// Where nothing hints at one, a second is enough.
const PATIENCE: u32 = 3;

/// The listing with the metadata directories in it listed again.
async fn listed_again(
    loc: &Location,
    reader: &dyn RangeReader,
    listing: &[ListEntry],
    cx: &ProbeCx,
) -> Result<Vec<ListEntry>> {
    let root = loc.root_key();
    let root = root.trim_end_matches('/');
    let base = if root.is_empty() && loc.store_key().is_some() {
        String::new()
    } else {
        format!("{root}/")
    };
    let mut out = listing.to_vec();
    for dir in METADATA {
        let dir = format!("{base}{dir}");
        let known = out.len();
        out.retain(|e| !e.key.starts_with(&dir));
        if out.len() == known {
            continue;
        }
        match reader.list_prefix(&dir, cx).await {
            Ok(l) => out.extend(l.into_iter().filter(|e| e.key.starts_with(&dir))),
            Err(CoreError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(out)
}

/// Whether any of the table's metadata was written within the last minute:
/// a commit may be under way.
fn fresh(loc: &Location, listing: &[ListEntry]) -> bool {
    let now = chrono::Utc::now().timestamp_millis();
    let root = loc.root_key();
    listing.iter().any(|e| {
        e.mtime_ms.is_some_and(|t| (now - t).abs() < 60_000)
            && e.key
                .strip_prefix(root.trim_end_matches('/'))
                .map(|r| r.trim_start_matches('/'))
                .is_some_and(|r| METADATA.iter().any(|d| r.starts_with(d)))
    })
}

/// [`diagnose`] through a reader and a budget of the caller's.
///
/// A listing is not of one moment, and a commit is several files: a table
/// that is written to can look broken. None is called so before its
/// metadata was listed again and had not changed. When the commit that
/// seemed unfinished did finish and another one is under way, its writers are
/// alive, and the last whole version is judged.
pub async fn diagnose_with(
    loc: &Location,
    reader: &dyn RangeReader,
    opts: &RescueOptions,
    scan: &ScanOptions,
    cx: &ProbeCx,
) -> Result<Report> {
    let mut listing = crate::scan::list_all(loc, reader, cx).await?;
    let mut tip = None;
    let mut named = lance::Named::new();
    for _ in 1..LOOKS {
        let r = look(loc, reader, opts, scan, cx, &listing, &mut named).await;
        if let Ok(r) = &r
            && let Some(at) = r.tip
            && tip.replace(at).is_some_and(|before| before != at)
        {
            let opts = RescueOptions {
                version: Some(at),
                ..opts.clone()
            };
            // The hint Lance writes after a commit may be ahead of the listing.
            let mut listing = listing.clone();
            listing.retain(|e| !e.key.ends_with("/latest_version_hint.json"));
            let r = look(loc, reader, &opts, scan, cx, &listing, &mut named).await;
            if let Ok(r) = r
                && matches!(r.state, State::Intact | State::Unchecked)
            {
                return Ok(r);
            }
        }
        match &r {
            Ok(r) if matches!(r.state, State::Intact | State::Unchecked) => return Ok(r.clone()),
            Err(e) if !is_gone(e) => return r,
            _ => {}
        }
        // Each doubt gets its own wait: the one before was another commit's.
        let hint = r.as_ref().is_ok_and(|r| r.tip.is_some());
        let patience = if hint { PATIENCE } else { 1 };
        let mut waited = 0;
        loop {
            let now = listed_again(loc, reader, &listing, cx).await?;
            if now != listing {
                listing = now;
                break;
            }
            if waited == patience || !fresh(loc, &listing) {
                return r;
            }
            waited += 1;
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                () = cx.cancel.cancelled() => return Err(CoreError::Cancelled),
            }
        }
    }
    let mut r = look(loc, reader, opts, scan, cx, &listing, &mut named).await?;
    if !r.problems.is_empty() || !r.blocked.is_empty() {
        r.notes.push(
            "the table is being written to, and changed at every look: check it again once it is quiet".into(),
        );
    }
    Ok(r)
}

async fn look(
    loc: &Location,
    reader: &dyn RangeReader,
    opts: &RescueOptions,
    scan: &ScanOptions,
    cx: &ProbeCx,
    listing: &[ListEntry],
    named: &mut lance::Named,
) -> Result<Report> {
    let abroad = abroad::Abroad::new(loc, reader, &scan.store);
    let r = crate::scan::with_listing(loc, &abroad, scan, cx, listing, async |ctx| {
        let format = detect(&ctx)?;
        let mut r = Report {
            format: Some(format),
            location: loc.display_safe(),
            lost_rows: Some(0),
            ..Report::default()
        };
        match format {
            Format::Iceberg => iceberg::diagnose(&ctx, opts, &mut r).await?,
            Format::Delta => delta::diagnose(&ctx, opts, &mut r).await?,
            Format::Lance => lance::diagnose(&ctx, opts, &mut r, named).await?,
            Format::Parquet => unreachable!("not detected"),
        }
        r.telemetry = Some(cx.telemetry.snapshot());
        Ok(r.finish())
    })
    .await;
    let seen = abroad.seen();
    r.map(|mut r| {
        r.elsewhere = seen.missing.into_iter().collect();
        if r.unchecked > 0 {
            let mut note = format!("{} file(s) could not be looked at", r.unchecked);
            for (store, why) in &seen.shut {
                note.push_str(&format!("; {store}: {why}"));
            }
            if seen.shut.is_empty() {
                note.push_str(
                    ": they are not in the table's storage, nor in a cloud Corecut reads",
                );
            }
            r.notes.push(note);
        }
        if !r.elsewhere.is_empty() {
            r.notes.push(format!(
                "files are missing from {}: `undelete` looks for deleted files in the table's own storage only, so look there yourself for what it keeps",
                r.elsewhere.join(", ")
            ));
        }
        r
    })
}

/// The table's format from whatever part of its metadata survives.
fn detect(ctx: &ScanCtx<'_>) -> Result<Format> {
    if ctx.opts.metadata.is_some() {
        return Ok(Format::Iceberg);
    }
    let any = |p: &str| {
        ctx.listing
            .iter()
            .any(|e| ctx.rel(&e.key).is_some_and(|r| r.starts_with(p)))
    };
    if any("_versions/") || any("_transactions/") {
        Ok(Format::Lance)
    } else if any("_delta_log/") {
        Ok(Format::Delta)
    } else if any("metadata/") {
        Ok(Format::Iceberg)
    } else {
        // One level too deep: the address of a part of a table.
        let root = ctx.root_key.as_str();
        let up = METADATA.iter().find_map(|d| {
            let d = d.trim_end_matches('/');
            root.strip_suffix(d)
                .filter(|r| r.ends_with('/'))
                .or_else(|| root.rfind(&format!("/{d}/")).map(|i| &root[..=i]))
        });
        if let Some(up) = up {
            let shown = ctx.loc.display_safe();
            let shown = shown.trim_end_matches('/');
            let cut = root.len() - up.len() + 1;
            return Err(CoreError::InvalidArgument(format!(
                "this is part of a table, not the table itself. Give the directory above: {}",
                shown
                    .get(..shown.len().saturating_sub(cut))
                    .unwrap_or_default()
            )));
        }
        Err(CoreError::InvalidArgument(
            "no table here: none of metadata/, _delta_log/, _versions/ or _transactions/ holds a file. Give the table's own directory; a table with none of them left has no record of what it held".into(),
        ))
    }
}

/// The size a file must have.
#[derive(Debug, Clone, Copy)]
enum Size {
    Exact(u64),
    AtLeast(u64),
}

/// A file the table references.
#[derive(Debug, Clone)]
struct Wanted {
    /// Its key, or `None` in a store that is not read.
    key: Option<String>,
    size: Size,
    /// The rows a Parquet file must hold: some writers record a wrong size,
    /// so one that differs is judged by the footer.
    parquet_rows: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Found {
    Whole,
    Missing,
    Damaged(String),
    /// Out of reach: a store that is not read, or no permission.
    Unchecked,
}

/// Whether each file is there and whole.
async fn verify(ctx: &ScanCtx<'_>, wanted: Vec<Wanted>) -> Result<Vec<Found>> {
    let fits = |size: Size, n: u64| match size {
        Size::Exact(s) => s == n,
        Size::AtLeast(s) => n >= s,
    };
    let mut out = vec![Found::Whole; wanted.len()];
    let mut doubtful = Vec::new();
    for (i, w) in wanted.into_iter().enumerate() {
        match &w.key {
            None => out[i] = Found::Unchecked,
            Some(k) if ctx.listed(k).is_some_and(|e| fits(w.size, e.size)) => {
                ctx.reader.needed(k);
            }
            Some(_) => doubtful.push((i, w)),
        }
    }
    // Everything else is asked for by name before it is called missing.
    let asked = ctx
        .probe_all(doubtful, |(_, w)| async move {
            let key = w.key.clone().unwrap_or_default();
            let total = match ctx.reader.get_suffix(&key, 8, ctx.cx).await {
                Ok(s) => s.total_size,
                Err(CoreError::NotFound(_)) => return Ok(Found::Missing),
                Err(e @ (CoreError::Cancelled | CoreError::BudgetExceeded(_))) => return Err(e),
                Err(_) if is_far(&key) => return Ok(Found::Unchecked),
                Err(CoreError::AccessDenied(_)) => {
                    return Ok(if ctx.rel(&key).is_some() && ctx.listed(&key).is_none() {
                        Found::Missing
                    } else {
                        Found::Unchecked
                    });
                }
                Err(e) => return Err(e),
            };
            if fits(w.size, total) {
                return Ok(Found::Whole);
            }
            if let Some(rows) = w.parquet_rows
                && total > 0
                && parquet_facts(ctx, &key, total)
                    .await?
                    .is_some_and(|f| f.rows == rows)
            {
                return Ok(Found::Whole);
            }
            Ok(Found::Damaged(match w.size {
                Size::Exact(s) => format!("{total} bytes, {s} recorded"),
                Size::AtLeast(s) => format!("{total} bytes, at least {s} needed"),
            }))
        })
        .await?;
    for ((i, w), f) in asked {
        out[i] = f?;
        if let (Found::Whole, Some(k)) = (&out[i], &w.key) {
            ctx.reader.needed(k);
        }
    }
    Ok(out)
}

/// What a Parquet footer tells of a file.
#[derive(Debug, Clone)]
struct ParquetFacts {
    rows: u64,
    /// The field id of each leaf column, where it has one.
    field_ids: Vec<Option<i32>>,
    /// Columns by field id whose footer statistics are complete: the one
    /// value they hold, or `None` for several.
    constant: std::collections::HashMap<i32, Option<Vec<u8>>>,
}

/// A file's footer facts; `None` when it is not a readable Parquet file.
async fn parquet_facts(ctx: &ScanCtx<'_>, key: &str, size: u64) -> Result<Option<ParquetFacts>> {
    match read_footer(ctx, key, size, None, &PageKeys::default()).await {
        Ok(Some((_, f, _))) => Ok(f.metadata.as_ref().map(|md| ParquetFacts {
            rows: md.file_metadata().num_rows().max(0) as u64,
            field_ids: md
                .file_metadata()
                .schema_descr()
                .columns()
                .iter()
                .map(|c| {
                    let i = c.self_type().get_basic_info();
                    i.has_id().then(|| i.id())
                })
                .collect(),
            constant: md
                .file_metadata()
                .schema_descr()
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, c)| c.self_type().get_basic_info().has_id())
                .filter_map(|(i, c)| {
                    let mut one: Option<&[u8]> = None;
                    let mut several = false;
                    for g in md.row_groups() {
                        let s = g.column(i).statistics()?;
                        let (a, b) = (s.min_bytes_opt()?, s.max_bytes_opt()?);
                        several |= a != b || one.is_some_and(|o| o != a);
                        one = Some(a);
                    }
                    Some((
                        c.self_type().get_basic_info().id(),
                        one.filter(|_| !several).map(<[u8]>::to_vec),
                    ))
                })
                .collect(),
        })),
        Ok(None) | Err(CoreError::Corrupt { .. } | CoreError::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Whether an error means this one object is gone or unreadable, rather
/// than that storage cannot be read at all.
fn is_gone(e: &CoreError) -> bool {
    // 416: it got shorter since it was listed, being written again.
    matches!(
        e,
        CoreError::Corrupt { .. } | CoreError::NotFound(_) | CoreError::Http { status: 416, .. }
    )
}

/// The `k=v` directories of a path, percent-decoded. Iceberg writes them as
/// a web form does, with `+` for a space.
fn hive_segments(rel: &str, form: bool) -> Vec<(String, String)> {
    let decode = |s: &str| {
        let s = &if form { s.replace('+', " ") } else { s.into() };
        percent_encoding::percent_decode_str(s)
            .decode_utf8_lossy()
            .into_owned()
    };
    rel.rsplit_once('/')
        .map_or("", |(d, _)| d)
        .split('/')
        .filter_map(|seg| seg.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect()
}

/// Sixteen random bytes as a version 4 UUID.
fn new_uuid() -> Result<String> {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).map_err(|e| CoreError::io("random", e))?;
    b[6] = b[6] & 0x0f | 0x40;
    b[8] = b[8] & 0x3f | 0x80;
    let h = hex::encode(b);
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    ))
}

/// `base/rel`, with one slash between.
fn join_uri(base: &str, rel: &str) -> String {
    format!("{}/{rel}", base.trim_end_matches(['/', '\\']))
}

/// A group of files written together, as counted for [`fit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Group {
    /// 0 data, 1 deletes: a group answers a want of its own kind.
    kind: i32,
    files: u64,
    rows: u64,
    bytes: u64,
}

/// Which groups make up each of `wants` (kind, files, rows), all of them together
/// `bytes` large. `Err(true)`: more than one answer, or too many
/// possibilities for a match to prove anything; `Err(false)`: none.
fn fit(groups: &[Group], wants: &[(i32, u64, u64)], bytes: u64) -> Result<Vec<Vec<usize>>, bool> {
    /// Answers right in files and rows that bytes alone may then settle.
    const MAX_NEAR: usize = 8;
    const MAX_STEPS: usize = 2_000_000;
    struct Search<'a> {
        groups: &'a [Group],
        wants: &'a [(i32, u64, u64)],
        bytes: u64,
        owner: Vec<Option<usize>>,
        found: Vec<Vec<Option<usize>>>,
        near: usize,
        steps: usize,
    }
    impl Search<'_> {
        fn go(&mut self, want: usize, from: usize, left: (u64, u64), sum: u64) -> bool {
            self.steps += 1;
            if self.steps > MAX_STEPS || self.near > MAX_NEAR {
                return false;
            }
            if left == (0, 0) {
                if let Some(next) = self.wants.get(want + 1) {
                    return self.go(want + 1, 0, (next.1, next.2), sum);
                }
                self.near += 1;
                if sum == self.bytes {
                    self.found.push(self.owner.clone());
                }
                return true;
            }
            let kind = self.wants[want].0;
            let room = |s: &Self| {
                (from..s.groups.len())
                    .filter(|i| s.owner[*i].is_none() && s.groups[*i].kind == kind)
                    .map(|i| s.groups[i].files)
                    .sum::<u64>()
            };
            if room(self) < left.0 {
                return true;
            }
            for i in from..self.groups.len() {
                let g = self.groups[i];
                if g.kind != kind || self.owner[i].is_some() || g.files > left.0 || g.rows > left.1
                {
                    continue;
                }
                self.owner[i] = Some(want);
                let on = self.go(
                    want,
                    i + 1,
                    (left.0 - g.files, left.1 - g.rows),
                    sum + g.bytes,
                );
                self.owner[i] = None;
                if !on {
                    return false;
                }
            }
            true
        }
    }
    let Some(first) = wants.first() else {
        return Ok(Vec::new());
    };
    let mut s = Search {
        groups,
        wants,
        bytes,
        owner: vec![None; groups.len()],
        found: Vec::new(),
        near: 0,
        steps: 0,
    };
    let whole = s.go(0, 0, (first.1, first.2), 0);
    match (whole, s.found.as_slice()) {
        (true, [one]) => Ok((0..wants.len())
            .map(|w| (0..groups.len()).filter(|i| one[*i] == Some(w)).collect())
            .collect()),
        (true, []) => Err(false),
        _ => Err(true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(files: u64, rows: u64, bytes: u64) -> Group {
        Group {
            kind: 0,
            files,
            rows,
            bytes,
        }
    }

    #[test]
    fn a_fit_must_be_the_only_one() {
        let groups = [g(2, 100, 900), g(1, 100, 501), g(1, 100, 502)];
        // Bytes tell the two single files apart.
        assert_eq!(fit(&groups, &[(0, 1, 100)], 502), Ok(vec![vec![2]]));
        assert_eq!(fit(&groups, &[(0, 1, 100)], 503), Err(false));
        assert_eq!(fit(&groups, &[(0, 3, 200)], 1401), Ok(vec![vec![0, 1]]));
        // Both files, but which belongs to which commit is not settled.
        assert_eq!(
            fit(&groups[1..], &[(0, 1, 100), (0, 1, 100)], 1003),
            Err(true)
        );
        assert_eq!(
            fit(&[g(1, 5, 7), g(1, 5, 7)], &[(0, 1, 5)], 7),
            Err(true),
            "twins"
        );
        assert_eq!(fit(&groups, &[], 0), Ok(vec![]));
        let vector = Group {
            kind: 1,
            ..g(1, 100, 40)
        };
        assert_eq!(
            fit(&[g(1, 100, 501), vector], &[(0, 1, 100), (1, 1, 100)], 541),
            Ok(vec![vec![0], vec![1]])
        );
        assert_eq!(fit(&[], &[(0, 1, 1)], 1), Err(false));
    }

    #[test]
    fn partition_directories_are_decoded() {
        let one = |s: &str, form| hive_segments(s, form).remove(0);
        let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
        assert_eq!(one("data/c=a+b%2Bc/f", true), pair("c", "a b+c"));
        assert_eq!(one("c=a+b%2Bc/f", false), pair("c", "a+b+c"));
        assert!(hive_segments("data/f=1.parquet", true).is_empty());
    }

    #[test]
    fn a_match_among_many_near_ones_proves_nothing() {
        let many: Vec<Group> = (0..20).map(|i| g(1, 10, 100 + i)).collect();
        assert_eq!(fit(&many, &[(0, 1, 10)], 105), Err(true));
        // All of them is one answer, however many there are.
        let all = many.iter().map(|g| g.bytes).sum();
        assert_eq!(
            fit(&many, &[(0, 20, 200)], all),
            Ok(vec![(0..20).collect::<Vec<_>>()])
        );
    }
}
