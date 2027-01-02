//! Delta Lake: the log, data files, deletion vectors.
//!
//! The new table is a shallow clone: one commit that adds every live file
//! by its absolute path. A commit lost from the log is made up for by a
//! later checkpoint, by a version checksum that lists every file, or, when
//! the lost commits only added files, by the files no action mentions.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Map, Value as Json, json};

use super::{
    Found, Report, RescueOptions, Size, Wanted, hive_segments, is_gone, join_uri, new_uuid,
    parquet_facts, verify,
};
use crate::error::{CoreError, Result};
use crate::formats::delta::{
    Dv, LogListing, check_protocol, decode, each_json_action, each_parquet_action, json_actions,
    list_log, read_whole,
};
use crate::redact::scrub;
use crate::scan::ScanCtx;

/// A live file, as small as it can be: a table may have millions.
#[derive(Debug, Clone)]
struct Add {
    size: Option<u64>,
    rows: Option<u64>,
    vector: Option<Box<Dv>>,
    /// The action as the log has it, where a new table is to be written.
    text: Option<Box<str>>,
}

impl Add {
    fn new(body: &Json, keep: bool) -> Self {
        Self {
            size: size_of(body),
            rows: records(body),
            vector: dv(body).map(Box::new),
            text: keep.then(|| body.to_string().into()),
        }
    }
}

/// An action of the log.
#[derive(Debug, Clone)]
enum Act {
    Add(Box<str>, Add),
    /// With the vector its entry had, and its size where that is on record.
    Remove(Box<str>, Option<String>, Option<u64>),
    Change(Box<str>),
    Other(Json),
}

impl Act {
    fn new(action: Json, keep: bool) -> Vec<Self> {
        let Json::Object(o) = action else {
            return Vec::new();
        };
        o.into_iter()
            .filter(|(_, body)| !body.is_null())
            .map(|(kind, body)| {
                let path = body.get("path").and_then(Json::as_str).map(decode);
                match (kind.as_str(), path) {
                    ("add", Some(p)) => Self::Add(p.into(), Add::new(&body, keep)),
                    ("remove", Some(p)) => Self::Remove(p.into(), vector(&body), size_of(&body)),
                    ("cdc", Some(p)) => Self::Change(p.into()),
                    _ => Self::Other(json!({ kind: body })),
                }
            })
            .collect()
    }
}

/// How a commit holds fewer files than its `commitInfo` metrics claim.
#[derive(Debug, Clone, Copy, Default)]
struct CutShort {
    /// Any metric exceeds the actions present.
    any: bool,
    /// Metrics claim file/DV changes, yet the commit holds zero add/remove actions.
    empty: bool,
    /// Metrics claim more deletion vectors added than the commit holds.
    missing_dv: bool,
}

/// Whether a commit holds fewer files than it says it added or removed: a
/// log file cut between two lines still reads.
fn cut_short(commit: &[Act]) -> CutShort {
    let Some(metrics) = commit.iter().find_map(|a| match a {
        Act::Other(a) => a.pointer("/commitInfo/operationMetrics"),
        _ => None,
    }) else {
        return CutShort::default();
    };
    let said = |names: &[&str]| {
        names.iter().find_map(|k| match metrics.get(k)? {
            Json::String(s) => s.parse::<u64>().ok(),
            n => n.as_u64(),
        })
    };
    let (mut added, mut removed, mut marked, mut rows) = (0u64, 0u64, 0u64, Some(0u64));
    for a in commit {
        match a {
            Act::Add(_, a) => {
                added += 1;
                marked += u64::from(a.vector.is_some());
                rows = rows.zip(a.rows).map(|(x, y)| x + y);
            }
            Act::Remove(..) => removed += 1,
            // Counted with the others by some.
            Act::Change(_) => return CutShort::default(),
            Act::Other(_) => {}
        }
    }
    let less = |have: u64, names: &[&str]| said(names).is_some_and(|n| n > have);
    let missing_added = less(
        added,
        &[
            "numAddedFiles",
            "numTargetFilesAdded",
            "num_added_files",
            "num_target_files_added",
        ],
    );
    let missing_removed = less(
        removed,
        &[
            "numRemovedFiles",
            "numTargetFilesRemoved",
            "num_removed_files",
            "num_target_files_removed",
        ],
    );
    let missing_dv = less(
        marked,
        &["numDeletionVectorsAdded", "numTargetDeletionVectorsAdded"],
    );
    let missing_rows =
        less(added, &["numFiles"]) && rows.is_some_and(|n| less(n, &["numOutputRows"]));
    let any = missing_added || missing_removed || missing_dv || missing_rows;
    CutShort {
        any,
        empty: any && added == 0 && removed == 0,
        missing_dv,
    }
}

/// The table after some version.
#[derive(Debug, Clone, Default)]
struct Table {
    protocol: Option<Json>,
    metadata: Option<Json>,
    domains: BTreeMap<String, Json>,
    /// Live files by decoded path.
    adds: BTreeMap<Box<str>, Add>,
    /// Every other path an action named.
    past: HashSet<Box<str>>,
}

impl Table {
    /// Whether a commit gives a live file another deletion vector and does
    /// not remove it as it was: engines would then read it twice.
    fn twice(&self, commit: &[Act]) -> bool {
        let id = |a: &Add| a.vector.as_ref().map(|d| d.unique_id());
        let removed: HashSet<&str> = commit
            .iter()
            .filter_map(|a| match a {
                Act::Remove(p, ..) => Some(&**p),
                _ => None,
            })
            .collect();
        commit.iter().any(|a| match a {
            Act::Add(p, a) if a.vector.is_some() && !removed.contains(&**p) => {
                self.adds.get(p).is_some_and(|old| id(old) != id(a))
            }
            _ => false,
        })
    }

    fn apply(&mut self, action: Act) {
        let action = match action {
            Act::Add(p, a) => {
                self.adds.insert(p, a);
                return;
            }
            Act::Remove(p, vector, _) => {
                // The removal of an old vector's entry leaves the file
                // added again with a new one.
                let same = |a: &Add| a.vector.as_ref().map(|d| d.unique_id()) == vector;
                if self.adds.get(&p).is_none_or(same) {
                    self.adds.remove(&p);
                    self.past.insert(p);
                }
                return;
            }
            Act::Change(p) => {
                self.past.insert(p);
                return;
            }
            Act::Other(a) => a,
        };
        for (kind, body) in action.as_object().into_iter().flatten() {
            match kind.as_str() {
                "metaData" => self.metadata = Some(body.clone()),
                "protocol" => self.protocol = Some(body.clone()),
                "domainMetadata" => {
                    if let Some(d) = body.get("domain").and_then(Json::as_str) {
                        if body.get("removed").and_then(Json::as_bool) == Some(true) {
                            self.domains.remove(d);
                        } else {
                            self.domains.insert(d.into(), body.clone());
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn mentions(&self, path: &str) -> bool {
        self.adds.contains_key(path) || self.past.contains(path)
    }

    fn bytes(&self) -> u64 {
        self.adds.values().filter_map(|a| a.size).sum()
    }

    fn vectors(&self) -> (u64, u64) {
        self.adds
            .values()
            .filter_map(|a| a.vector.as_ref())
            .fold((0, 0), |a, d| (a.0 + 1, a.1 + d.cardinality))
    }

    /// The totals a checksum records, against this state.
    fn totals(&self, c: &Json) -> Vec<(&'static str, Option<u64>, u64)> {
        let n = |k: &str| c.get(k).and_then(Json::as_u64);
        let mut v = vec![
            ("data files", n("numFiles"), self.adds.len() as u64),
            ("bytes", n("tableSizeBytes"), self.bytes()),
        ];
        if let Some(d) = n("numDeletedRecordsOpt") {
            v.push(("deleted rows", Some(d), self.vectors().1));
        }
        v
    }

    fn agrees(&self, c: &Json) -> bool {
        self.totals(c)
            .iter()
            .all(|(_, recorded, found)| recorded.is_none_or(|r| r == *found))
    }
}

fn vector(a: &Json) -> Option<String> {
    dv(a).map(|d| d.unique_id())
}

fn dv(a: &Json) -> Option<Dv> {
    a.get("deletionVector").and_then(Dv::parse)
}

fn size_of(a: &Json) -> Option<u64> {
    a.get("size").and_then(Json::as_u64)
}

fn records(a: &Json) -> Option<u64> {
    #[derive(serde::Deserialize)]
    struct Stats {
        #[serde(rename = "numRecords")]
        rows: Option<u64>,
    }
    match a.get("stats") {
        Some(Json::String(s)) => serde_json::from_str::<Stats>(s).ok()?.rows,
        _ => a.pointer("/stats_parsed/numRecords")?.as_u64(),
    }
}

/// A log file; `None` when it is gone or empty.
async fn log_file(ctx: &ScanCtx<'_>, key: &str) -> Result<Option<bytes::Bytes>> {
    match read_whole(ctx, key).await {
        Ok(b) => Ok((!b.is_empty()).then_some(b)),
        Err(e) if is_gone(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Read the actions of a log file; `None` when it is gone or unreadable.
async fn actions(ctx: &ScanCtx<'_>, key: &str, keep: bool) -> Result<Option<Vec<Act>>> {
    let Some(bytes) = log_file(ctx, key).await? else {
        return Ok(None);
    };
    let mut out = Vec::new();
    let r = if key.ends_with(".parquet") {
        each_parquet_action(bytes, key, |a| out.extend(Act::new(a, keep)))
    } else {
        each_json_action(&bytes, key, |a| out.extend(Act::new(a, keep)))
    };
    match r {
        Ok(()) => Ok(Some(out)),
        Err(e) if is_gone(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The last JSON value in a small file of the log.
async fn json_file(ctx: &ScanCtx<'_>, key: &str) -> Result<Option<Json>> {
    let Some(bytes) = log_file(ctx, key).await? else {
        return Ok(None);
    };
    match json_actions(&bytes, key) {
        Ok(mut a) => Ok(a.pop()),
        Err(e) if is_gone(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The state a checkpoint holds, with the first file of it that is gone.
async fn checkpoint(
    ctx: &ScanCtx<'_>,
    keys: &[String],
    keep: bool,
) -> Result<std::result::Result<Table, String>> {
    let mut t = Table::default();
    let mut sidecars = Vec::new();
    for k in keys {
        let Some(a) = actions(ctx, k, keep).await? else {
            return Ok(Err(k.clone()));
        };
        for a in a {
            if let Act::Other(a) = &a
                && let Some(p) = a.pointer("/sidecar/path").and_then(Json::as_str)
            {
                sidecars.push(if p.contains('/') {
                    ctx.reach(p).map(|k| decode(&k)).unwrap_or_default()
                } else {
                    ctx.key(&format!("_delta_log/_sidecars/{}", decode(p)))
                });
            }
            t.apply(a);
        }
    }
    let read = ctx
        .probe_all(sidecars, |k| async move { actions(ctx, &k, keep).await })
        .await?;
    for (k, a) in read {
        let Some(a) = a? else { return Ok(Err(k)) };
        a.into_iter().for_each(|a| t.apply(a));
    }
    Ok(Ok(t))
}

/// A version checksum file.
async fn checksum(ctx: &ScanCtx<'_>, version: u64) -> Result<Option<Json>> {
    let key = ctx.key(&format!("_delta_log/{version:020}.crc"));
    if ctx.listed(&key).is_none() {
        return Ok(None);
    }
    json_file(ctx, &key).await
}

/// The state a checksum holds when it lists every file.
fn from_checksum(c: &Json, keep: bool) -> Option<Table> {
    let files = c.get("allFiles")?.as_array()?;
    if c.get("numFiles")?.as_u64()? != files.len() as u64 {
        return None;
    }
    let mut t = Table::default();
    head_from_checksum(&mut t, c)?;
    for f in files {
        let p = decode(f.get("path")?.as_str()?);
        t.apply(Act::Add(p.into(), Add::new(f, keep)));
    }
    Some(t)
}

/// Take protocol, metadata and domains from a checksum.
fn head_from_checksum(t: &mut Table, c: &Json) -> Option<()> {
    t.metadata = Some(c.get("metadata").filter(|m| m.is_object())?.clone());
    t.protocol = Some(c.get("protocol").filter(|m| m.is_object())?.clone());
    t.domains.clear();
    if let Some(domains) = c.get("domainMetadata").and_then(Json::as_array) {
        for d in domains {
            t.apply(Act::Other(json!({ "domainMetadata": d })));
        }
    }
    Some(())
}

/// The state at `version`, and the newest state proven before a gap in the
/// log, if there is one.
struct Replayed {
    table: Table,
    /// Commits that are gone, oldest first.
    gap: Vec<u64>,
    /// Commits that hold less than they say.
    cut: Vec<u64>,
    /// Commits claiming file/DV changes with zero add/remove actions present.
    cut_empty: Vec<u64>,
    /// Commits claiming more deletion vectors added than present.
    cut_dv: Vec<u64>,
    /// Commits after which a file is in the table twice.
    twice: Vec<u64>,
}

struct Log<'a> {
    ctx: &'a ScanCtx<'a>,
    files: LogListing,
    checksums: BTreeSet<u64>,
    opts: &'a RescueOptions,
}

/// A file a commit after a gap removed and none on record added.
struct Ghost {
    path: Box<str>,
    size: Option<u64>,
}

/// What the commits from a checksum's version on say about it.
#[derive(Default)]
struct Later {
    named: HashSet<Box<str>>,
    ghosts: Vec<Ghost>,
}

impl Later {
    fn new(commits: &BTreeMap<u64, Vec<Act>>, at: u64) -> Self {
        let mut l = Self::default();
        let mut added: HashSet<&str> = HashSet::new();
        for (v, a) in commits.range(at..) {
            for a in a {
                match a {
                    Act::Add(p, _) => {
                        added.insert(p);
                        l.named.insert(p.clone());
                    }
                    Act::Remove(p, _, size) => {
                        if *v > at && !added.contains(&**p) && !l.named.contains(p) {
                            l.ghosts.push(Ghost {
                                path: p.clone(),
                                size: *size,
                            });
                        }
                        l.named.insert(p.clone());
                    }
                    Act::Change(p) => {
                        l.named.insert(p.clone());
                    }
                    Act::Other(_) => {}
                }
            }
        }
        l
    }
}

impl Log<'_> {
    fn keep(&self) -> bool {
        !self.opts.verdict_only
    }

    async fn replay(&self, version: u64, r: &mut Report) -> Result<Option<Replayed>> {
        // The latest full state on record: a checkpoint or a checksum.
        let mut start: Option<(u64, Table)> = None;
        let mut tried = BTreeSet::new();
        for cp in self
            .files
            .checkpoints
            .iter()
            .filter(|c| c.version <= version)
        {
            if !tried.insert((cp.version, cp.keys.clone())) {
                continue;
            }
            match checkpoint(self.ctx, &cp.keys, self.keep()).await? {
                Ok(t) => {
                    start = Some((cp.version, t));
                    break;
                }
                Err(k) => r.problem("log", &k, "part of a checkpoint is gone or damaged"),
            }
        }
        let missing = |from: Option<u64>| -> Vec<u64> {
            (from.map_or(0, |v| v + 1)..=version)
                .filter(|v| !self.files.commits.contains_key(v))
                .collect()
        };
        let from = start.as_ref().map(|s| s.0);
        let mut commits: BTreeMap<u64, Vec<Act>> = BTreeMap::new();
        let wanted: Vec<(u64, String)> = self
            .files
            .commits
            .range(from.map_or(0, |v| v + 1)..)
            .take_while(|(v, _)| **v <= version)
            .map(|(v, k)| (*v, k.clone()))
            .collect();
        let mut gap = missing(from);
        let ctx = self.ctx;
        let keep = self.keep();
        let read = ctx
            .probe_all(wanted, |(_, k)| async move { actions(ctx, &k, keep).await })
            .await?;
        for ((v, k), a) in read {
            match a? {
                Some(a) => {
                    commits.insert(v, a);
                }
                None => {
                    r.problem("log", &k, format!("commit {v} is damaged"));
                    gap.push(v);
                }
            }
        }
        gap.sort_unstable();
        let listed = |v: &u64| self.files.commits.contains_key(v);
        if from.is_none() && !commits.contains_key(&0) {
            r.problem(
                "log",
                "_delta_log/",
                "no checkpoint reads and the first commit is gone",
            );
        }
        for v in gap.iter().filter(|v| !listed(v)) {
            // Cleaned-up commits before a checkpoint are no loss; here none
            // covers for them.
            if commits.keys().next().is_some_and(|first| v > first) || from.is_some() {
                r.problem(
                    "log",
                    &format!("_delta_log/{v:020}.json"),
                    format!("commit {v} is gone"),
                );
            }
        }
        // A checksum after the last gap that lists every file closes it.
        let mut state = start.map_or_else(Table::default, |s| s.1);
        let mut after = from.map_or(0, |v| v + 1);
        if let Some(last) = gap.last().copied() {
            for v in self.checksums.range(last..=version).rev() {
                if let Some(t) = checksum(ctx, *v)
                    .await?
                    .and_then(|c| from_checksum(&c, keep))
                {
                    r.notes.push(format!(
                        "the state of version {v} comes from its checksum file, which lists every file"
                    ));
                    let before = std::mem::replace(&mut state, t);
                    state.past = before.past;
                    state.past.extend(before.adds.into_keys());
                    after = v + 1;
                    gap.clear();
                    break;
                }
            }
        }
        // Verified where a checksum allows it, right after the gap.
        let mut proof = None;
        if let Some(last) = gap.last().copied() {
            for v in self.checksums.range(last..=version) {
                if let Some(c) = checksum(ctx, *v).await? {
                    proof = Some((*v, c));
                    break;
                }
            }
        }
        let later = proof
            .as_ref()
            .map_or_else(Later::default, |(at, _)| Later::new(&commits, *at));
        let (mut cut, mut cut_empty, mut cut_dv) = (Vec::new(), Vec::new(), Vec::new());
        for (v, a) in commits.range(after..) {
            let cs = cut_short(a);
            if cs.any {
                cut.push(*v);
            }
            if cs.empty {
                cut_empty.push(*v);
            }
            if cs.missing_dv {
                cut_dv.push(*v);
            }
        }
        let mut twice = Vec::new();
        let mut closed = false;
        for (v, a) in commits.split_off(&after) {
            // The checksum belongs to a lost commit before `v`: close the gap
            // at `at` before applying commits after it so later metadata,
            // protocol, and files are preserved.
            if !closed
                && let Some((at, c)) = &proof
                && *at < v
            {
                closed = true;
                if let Err(why) = self.close_gap(&mut state, c, &later, *at).await? {
                    r.blocked.push(blocked_gap(&gap, &why));
                    return Ok(None);
                }
            }
            if state.twice(&a) {
                twice.push(v);
            }
            a.into_iter().for_each(|a| state.apply(a));
            if !closed
                && let Some((at, c)) = &proof
                && *at == v
            {
                closed = true;
                if let Err(why) = self.close_gap(&mut state, c, &later, *at).await? {
                    r.blocked.push(blocked_gap(&gap, &why));
                    return Ok(None);
                }
            }
        }
        if !closed
            && let Some((at, c)) = &proof
            && let Err(why) = {
                // The checksum of the lost commit itself, the last one.
                self.close_gap(&mut state, c, &later, *at).await?
            }
        {
            r.blocked.push(blocked_gap(&gap, &why));
            return Ok(None);
        }
        if !gap.is_empty() && proof.is_none() {
            self.clues(r, &state, &gap).await?;
            r.blocked.push(blocked_gap(
                &gap,
                "no checksum file after it says what the table then held",
            ));
            return Ok(None);
        }
        if self.opts.accept_loss && proof.is_some() {
            r.notes.push(format!(
                "taken on trust: where nothing on storage shows what commit(s) {} did, they changed no file",
                numbers(&gap)
            ));
        }
        if let Some((at, _)) = proof {
            r.notes.push(format!(
                "what commit(s) {} did was worked out from the checksum of version {at} and the files on storage",
                numbers(&gap)
            ));
        }
        Ok(Some(Replayed {
            table: state,
            gap,
            cut,
            cut_empty,
            cut_dv,
            twice,
        }))
    }

    /// What storage shows of the lost commits: files no commit left names,
    /// with their rows, and whether they were written when a lost one was.
    /// It proves nothing, and is for a person to judge.
    async fn clues(&self, r: &mut Report, state: &Table, gap: &[u64]) -> Result<()> {
        const SHOWN: usize = 5;
        let ctx = self.ctx;
        let mut strange: Vec<(String, &crate::probe::ListEntry)> = ctx
            .listing
            .iter()
            .filter_map(|e| Some((ctx.rel(&e.key)?.to_string(), e)))
            .filter(|(rel, _)| {
                rel.ends_with(".parquet")
                    && !state.mentions(rel)
                    && !rel
                        .split('/')
                        .any(|s| s.starts_with(['_', '.']) && !s.contains('='))
            })
            .collect();
        strange.sort_by_key(|(_, e)| e.mtime_ms);
        let written = |v: u64| {
            let k = self.files.commits.get(&v)?;
            ctx.listed(k)?.mtime_ms
        };
        let at = |v: &u64| {
            let before = v.checked_sub(1).and_then(written)?;
            Some((before, written(v + 1)?, *v))
        };
        let windows: Vec<(i64, i64, u64)> = gap.iter().filter_map(at).collect();
        for (rel, e) in strange.iter().take(SHOWN) {
            let rows = match parquet_facts(ctx, &e.key, e.size).await? {
                Some(f) => format!("{} row(s)", f.rows),
                None => "damaged".into(),
            };
            let then = e.mtime_ms.and_then(|t| {
                let w = windows.iter().find(|(a, b, _)| a < b && *a <= t && t <= *b)?;
                Some(format!(
                    ", and was written between commits {} and {}: commit {} may have added it, in place of rows of a file it rewrote or as new ones",
                    w.2 - 1,
                    w.2 + 1,
                    w.2
                ))
            });
            r.notes.push(format!(
                "a clue, no proof: no commit left names {} ({rows}){}",
                scrub(rel),
                then.unwrap_or_default()
            ));
        }
        if strange.len() > SHOWN {
            r.notes.push(format!(
                "{} more files that no commit left names",
                strange.len() - SHOWN
            ));
        }
        if strange.is_empty() {
            r.notes.push(
                "every data file on storage is named by a commit that is left: what the lost one(s) added is gone too, or they added none".into(),
            );
        }
        Ok(())
    }

    /// Bring `state`, replayed without the lost commits, to what the
    /// checksum of version `at` says. Only commits that added files leave
    /// enough behind: every file no action mentions must then belong to
    /// the table, and their number and bytes be exactly what is missing.
    async fn close_gap(
        &self,
        state: &mut Table,
        c: &Json,
        later: &Later,
        at: u64,
    ) -> Result<std::result::Result<(), String>> {
        let ctx = self.ctx;
        let n = |k: &str| c.get(k).and_then(Json::as_u64);
        let (Some(files), Some(bytes)) = (n("numFiles"), n("tableSizeBytes")) else {
            return Ok(Err("the checksum after it counts no files".into()));
        };
        if head_from_checksum(state, c).is_none() {
            return Ok(Err("the checksum after it holds no table metadata".into()));
        }
        let (vectors, deleted) = state.vectors();
        let uses_vectors = state
            .protocol
            .as_ref()
            .and_then(|p| p.get("readerFeatures"))
            .and_then(Json::as_array)
            .is_some_and(|f| f.contains(&json!("deletionVectors")));
        if uses_vectors
            && (n("numDeletionVectorsOpt") != Some(vectors)
                || n("numDeletedRecordsOpt") != Some(deleted))
        {
            return Ok(Err(
                "it deleted rows, which files".to_string() + " do not show"
            ));
        }
        let strange: Vec<_> = ctx
            .listing
            .iter()
            .filter_map(|e| Some((ctx.rel(&e.key)?.to_string(), e)))
            .filter(|(rel, _)| {
                rel.ends_with(".parquet")
                    && !state.mentions(rel)
                    && !later.named.contains(rel.as_str())
                    && !rel
                        .split('/')
                        .any(|s| s.starts_with(['_', '.']) && !s.contains('='))
            })
            .collect();
        let have = (state.adds.len() as u64, state.bytes());
        // A file a later commit removed, and none on record added, is one
        // the lost commits did.
        let ghosts = || {
            let live = |g: &&Ghost| !state.adds.contains_key(&g.path);
            later.ghosts.iter().filter(live)
        };
        let Some(past) = ghosts().map(|g| g.size).sum::<Option<u64>>() else {
            return Ok(Err(
                "it added files that were removed since, of a size that is not on record".into(),
            ));
        };
        let found = (
            (strange.len() + ghosts().count()) as u64,
            strange.iter().map(|(_, e)| e.size).sum::<u64>() + past,
        );
        if (have.0 + found.0, have.1 + found.1) != (files, bytes) {
            return Ok(Err(format!(
                "version {at} held {files} file(s) of {bytes} bytes; the log leads to {} of {} bytes, and storage has {} of {} bytes that no commit mentions",
                have.0, have.1, found.0, found.1
            )));
        }
        if found.0 == 0 && !self.opts.accept_loss {
            return Ok(Err(
                "it changed no file, or it replaced files by as many of the same size that are gone too: nothing left tells which. Pass --accept-loss to take it that no file changed".into(),
            ));
        }
        let md = state.metadata.clone().unwrap_or(Json::Null);
        let conf = |k: &str| {
            md.pointer(&format!("/configuration/{k}"))
                .and_then(Json::as_str)
        };
        if !strange.is_empty() {
            if conf("delta.columnMapping.mode").is_some_and(|m| m != "none") {
                return Ok(Err(
                    "it added files to a table with column mapping, whose directories do not name their partition".into(),
                ));
            }
            if conf("delta.enableRowTracking") == Some("true") {
                return Ok(Err("it added files whose row ids are lost with it".into()));
            }
        }
        let columns: Vec<String> = md
            .get("partitionColumns")
            .and_then(Json::as_array)
            .into_iter()
            .flatten()
            .filter_map(|c| c.as_str().map(str::to_string))
            .collect();
        for (rel, e) in strange {
            let dirs = hive_segments(&rel, false);
            if dirs.len() != columns.len()
                || dirs.iter().any(|(k, _)| !columns.contains(k))
                || dirs.iter().map(|d| &d.0).collect::<BTreeSet<_>>().len() != dirs.len()
            {
                return Ok(Err(format!(
                    "{} is not in a directory named by its partition",
                    scrub(&rel)
                )));
            }
            let Some(facts) = parquet_facts(ctx, &e.key, e.size).await? else {
                return Ok(Err(format!("{} is damaged", scrub(&rel))));
            };
            let values: Map<String, Json> = dirs
                .into_iter()
                .map(|(k, v)| {
                    let v = if v == "__HIVE_DEFAULT_PARTITION__" {
                        Json::Null
                    } else {
                        Json::String(v)
                    };
                    (k, v)
                })
                .collect();
            let add = json!({
                "path": encode(&rel),
                "partitionValues": values,
                "size": e.size,
                "modificationTime": e.mtime_ms.unwrap_or(ctx.now_ms),
                "dataChange": true,
                "stats": json!({"numRecords": facts.rows}).to_string(),
            });
            state.adds.insert(rel.into(), Add::new(&add, self.keep()));
        }
        Ok(Ok(()))
    }
}

fn numbers(v: &[u64]) -> String {
    match v {
        [] => String::new(),
        [one] => one.to_string(),
        _ if v
            .last()
            .zip(v.first())
            .is_some_and(|(b, a)| b - a + 1 == v.len() as u64) =>
        {
            format!("{} to {}", v[0], v[v.len() - 1])
        }
        _ => v.iter().map(u64::to_string).collect::<Vec<_>>().join(", "),
    }
}

fn blocked_gap(gap: &[u64], why: &str) -> String {
    format!(
        "what commit(s) {} did cannot be proven: {why}",
        numbers(gap)
    )
}

/// A path as a Delta log writes it: a URI's path.
fn encode(p: &str) -> String {
    const KEEP: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'/')
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~')
        .remove(b'=')
        .remove(b':')
        .remove(b'@')
        .remove(b'+')
        .remove(b',')
        .remove(b'!')
        .remove(b'$')
        .remove(b'&')
        .remove(b'\'')
        .remove(b'(')
        .remove(b')')
        .remove(b'*')
        .remove(b';');
    percent_encoding::utf8_percent_encode(p, KEEP).to_string()
}

/// The table's root as an encoded URI.
fn root_uri(source: &str) -> String {
    let s = source.trim_end_matches('/');
    if s.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("file:")) {
        return s.to_string();
    }
    match s.split_once("://") {
        Some((scheme, rest)) => format!("{scheme}://{}", encode(rest)),
        None => {
            let p = s.replace('\\', "/");
            // One slash, as Spark names files: it compares these as text.
            format!(
                "file:{}{}",
                if p.starts_with('/') { "" } else { "/" },
                encode(&p)
            )
        }
    }
}

pub(super) async fn diagnose(
    ctx: &ScanCtx<'_>,
    opts: &RescueOptions,
    r: &mut Report,
) -> Result<()> {
    let checksums: BTreeSet<u64> = ctx
        .listing
        .iter()
        .filter_map(|e| {
            let n = ctx
                .rel(&e.key)?
                .strip_prefix("_delta_log/")?
                .strip_suffix(".crc")?;
            (n.len() == 20).then(|| n.parse().ok())?
        })
        .collect();
    let log = Log {
        ctx,
        files: list_log(ctx),
        checksums,
        opts,
    };
    let newest = [
        log.files.commits.keys().next_back().copied(),
        log.files.checkpoints.first().map(|c| c.version),
        log.checksums.last().copied(),
    ]
    .into_iter()
    .flatten()
    .max();
    let Some(newest) = newest else {
        r.problem(
            "log",
            "_delta_log/",
            "no commit, checkpoint or checksum is left",
        );
        r.blocked
            .push("nothing records which files the table held".into());
        return Ok(());
    };
    let hint = ctx.key("_delta_log/_last_checkpoint");
    if ctx.listed(&hint).is_some()
        && let Some(v) = json_file(ctx, &hint)
            .await?
            .and_then(|a| a.get("version")?.as_u64())
        && !log.files.checkpoints.iter().any(|c| c.version >= v)
    {
        r.problem(
            "log",
            &format!("_delta_log/{v:020}.checkpoint.parquet"),
            "the checkpoint _last_checkpoint names is gone or incomplete",
        );
    }
    let version = match opts.version {
        None => newest,
        Some(v) => u64::try_from(v)
            .ok()
            .filter(|v| *v <= newest)
            .ok_or_else(|| {
                CoreError::InvalidArgument(format!("the log ends at version {newest}, not {v}"))
            })?,
    };
    r.version = Some(version as i64);
    if version < newest {
        r.problem(
            "log",
            "_delta_log/",
            format!("version {version} was asked for; the log goes on to {newest}"),
        );
    }
    const MANAGED: &str =
        "a Delta table whose commits a catalog manages: its newest commits are not in the log";
    let Some(Replayed {
        mut table,
        gap,
        mut cut,
        cut_empty,
        cut_dv,
        twice,
    }) = log.replay(version, r).await?
    else {
        if ctx.listing.iter().any(|e| {
            ctx.rel(&e.key)
                .is_some_and(|k| k.starts_with("_delta_log/_staged_commits/"))
        }) {
            return Err(CoreError::Unsupported(MANAGED.into()));
        }
        // The last version before the first lost commit.
        let mut probe = Report::default();
        let first_lost = r
            .problems
            .iter()
            .filter(|p| p.kind == "log")
            .filter_map(|p| {
                p.path
                    .rsplit('/')
                    .next()?
                    .strip_suffix(".json")?
                    .parse::<u64>()
                    .ok()
            })
            .min();
        if let Some(v) = first_lost.and_then(|v| v.checked_sub(1))
            && log.replay(v, &mut probe).await?.is_some()
        {
            r.fallback_version = Some(v as i64);
        }
        return Ok(());
    };
    let (Some(protocol), Some(metadata)) = (table.protocol.clone(), table.metadata.clone()) else {
        r.problem("log", "_delta_log/", "no table metadata is left in the log");
        r.blocked
            .push("neither the log nor a checksum holds the table's schema".into());
        return Ok(());
    };
    check_protocol(&protocol)?;
    let managed = metadata
        .get("configuration")
        .and_then(Json::as_object)
        .is_some_and(|c| c.keys().any(|k| k.starts_with("delta.coordinatedCommits.")))
        || protocol
            .get("readerFeatures")
            .and_then(Json::as_array)
            .is_some_and(|f| {
                f.iter()
                    .filter_map(Json::as_str)
                    .any(|f| f.starts_with("catalogManaged") || f.starts_with("catalogOwned"))
            });
    if managed {
        return Err(CoreError::Unsupported(MANAGED.into()));
    }
    if !gap.is_empty() || !r.problems.is_empty() {
        r.notes
            .push("transaction ids of streaming writers (`txn`) are not carried over".into());
    }
    let sum = checksum(ctx, version).await?;
    // Totals tell that the files are the right ones; engines read one of
    // them twice all the same.
    for v in &twice {
        r.problem(
            "log",
            &format!("_delta_log/{v:020}.json"),
            format!("commit {v} is cut short: it adds a file again, and its old entry stays"),
        );
    }
    // Where no totals tell, what the commits say of themselves does.
    cut.retain(|v| !twice.contains(v));
    if sum.is_none() && !(cut.is_empty() && twice.is_empty()) {
        for v in &cut {
            r.problem(
                "log",
                &format!("_delta_log/{v:020}.json"),
                format!(
                    "commit {v} is cut short: it holds fewer files than it says it added or removed"
                ),
            );
        }
        cut.extend(&twice);
        cut.sort_unstable();
        if opts.accept_loss {
            r.lose(0, None);
        } else {
            r.blocked.push(format!(
                "what commit(s) {} did is not all there. Pass --accept-loss to go on with what is",
                numbers(&cut)
            ));
            r.fallback_version = cut[0].checked_sub(1).map(|v| v as i64);
            return Ok(());
        }
    }
    if let Some(c) = sum {
        for (what, recorded, found) in table.totals(&c) {
            r.check(what, recorded, found);
        }
        if !table.agrees(&c) {
            let files = c.get("numFiles").and_then(Json::as_u64);
            let short = files.and_then(|n| n.checked_sub(table.adds.len() as u64));
            let short = short.filter(|n| *n > 0);
            r.problem(
                "log",
                &format!("_delta_log/{version:020}.crc"),
                "the totals this checksum records are not those the log leads to: a commit was cut short or changed",
            );
            match short {
                Some(n) if opts.accept_loss => r.lose(n, None),
                _ => {
                    r.blocked.push(format!(
                        "the log does not add up to the totals recorded for version {version}{}",
                        if short.is_some() {
                            ". Pass --accept-loss to go on with the files it does lead to"
                        } else {
                            ""
                        }
                    ));
                    if let Some(v) = version.checked_sub(1)
                        && let Some(t) = log.replay(v, &mut Report::default()).await?
                        && checksum(ctx, v).await?.is_none_or(|c| t.table.agrees(&c))
                    {
                        r.fallback_version = Some(v as i64);
                    }
                    return Ok(());
                }
            }
        } else {
            // Even when file/byte totals happen to match (e.g. equal-size CoW
            // rewrite truncated right after commitInfo, or DV delete when the
            // checksum lacks numDeletedRecordsOpt), structural truncation must
            // not be called intact.
            let mut sure_cut = cut_empty;
            if c.get("numDeletedRecordsOpt").is_none() {
                sure_cut.extend(cut_dv);
            }
            sure_cut.retain(|v| !twice.contains(v));
            sure_cut.sort_unstable();
            sure_cut.dedup();
            if !sure_cut.is_empty() {
                for v in &sure_cut {
                    r.problem(
                        "log",
                        &format!("_delta_log/{v:020}.json"),
                        format!(
                            "commit {v} is cut short: it holds fewer files than it says it added or removed"
                        ),
                    );
                }
                if opts.accept_loss {
                    r.lose(0, None);
                } else {
                    r.blocked.push(format!(
                        "what commit(s) {} did is not all there. Pass --accept-loss to go on with what is",
                        numbers(&sure_cut)
                    ));
                    r.fallback_version = sure_cut[0].checked_sub(1).map(|v| v as i64);
                    return Ok(());
                }
            }
        }
    }

    // A commit whose file and checksum are both gone leaves only its data.
    let last = log
        .files
        .commits
        .get(&newest)
        .and_then(|k| ctx.listed(k))
        .and_then(|e| e.mtime_ms);
    if version == newest
        && let Some(last) = last
    {
        let vectors: HashSet<String> = table
            .adds
            .values()
            .filter_map(|a| a.vector.as_ref()?.file())
            .map(|f| decode(&f))
            .collect();
        let newer = ctx
            .listing
            .iter()
            .filter(|e| e.mtime_ms.is_some_and(|t| t > last))
            .filter_map(|e| ctx.rel(&e.key))
            .filter(|rel| !rel.starts_with("_delta_log/") && !rel.starts_with("_change_data/"))
            .filter(|rel| rel.ends_with(".parquet") || rel.ends_with(".bin"))
            .filter(|rel| !table.mentions(rel) && !vectors.contains(*rel))
            .count();
        if newer > 0 {
            r.notes.push(format!(
                "{newer} data file(s) are newer than the last commit in the log ({newest}) and not in the table: a write under way or abandoned, or a commit whose log file is lost"
            ));
        }
    }

    // Every file, and every vector's file.
    let key = |p: &str| {
        if p.contains("://") || p.starts_with('/') || p.starts_with("file:") {
            ctx.reach(p)
        } else {
            Some(ctx.key(p))
        }
    };
    table.past = HashSet::new();
    let adds: Vec<(&str, &Add)> = table.adds.iter().map(|(p, a)| (&**p, a)).collect();
    let files = verify(
        ctx,
        adds.iter()
            .map(|(p, a)| Wanted {
                key: key(p),
                size: a.size.map_or(Size::AtLeast(1), Size::Exact),
                parquet_rows: a.rows,
            })
            .collect(),
    )
    .await?;
    let vectors: Vec<(usize, &Dv, String)> = adds
        .iter()
        .enumerate()
        .filter_map(|(i, (_, a))| {
            let d = a.vector.as_deref()?;
            Some((i, d, d.file()?))
        })
        .collect();
    let vector_files = verify(
        ctx,
        vectors
            .iter()
            .map(|(_, d, f)| Wanted {
                key: key(&decode(f)),
                // Its length goes before it, and a checksum after.
                size: Size::AtLeast(d.offset.unwrap_or(0) + 4 + d.size_in_bytes + 4),
                parquet_rows: None,
            })
            .collect(),
    )
    .await?;
    let mut lost: HashSet<usize> = HashSet::new();
    let mut unchecked = 0u64;
    for (i, ((p, a), f)) in adds.iter().zip(&files).enumerate() {
        let detail = match f {
            Found::Whole => continue,
            Found::Unchecked => {
                unchecked += 1;
                continue;
            }
            Found::Missing => "gone".to_string(),
            Found::Damaged(d) => format!("damaged: {d}"),
        };
        let deleted = a.vector.as_ref().map_or(0, |d| d.cardinality);
        let rows = a.rows.map(|n| n.saturating_sub(deleted));
        let shown = rows.map_or("an unrecorded number of rows".into(), |n| {
            format!("{n} row(s)")
        });
        r.problem("data_file", p, format!("{detail}; {shown}"));
        r.lose(1, rows);
        lost.insert(i);
    }
    let mut undeleted: BTreeMap<usize, u64> = BTreeMap::new();
    for ((i, d, f), found) in vectors.iter().zip(&vector_files) {
        let detail = match found {
            Found::Missing => "gone".to_string(),
            Found::Damaged(d) => format!("damaged: {d}"),
            Found::Unchecked => {
                unchecked += 1;
                continue;
            }
            Found::Whole => continue,
        };
        if lost.contains(i) {
            continue;
        }
        r.problem(
            "delete_file",
            f,
            format!("{detail}; it marked {} row(s) as deleted", d.cardinality),
        );
        undeleted.insert(*i, d.cardinality);
    }
    if !undeleted.is_empty() {
        let rows: u64 = undeleted.values().sum();
        if opts.accept_undeleted {
            r.notes.push(format!(
                "{} lost deletion vector(s) are left out: {rows} deleted row(s) are back",
                undeleted.len()
            ));
        } else {
            r.blocked.push(format!(
                "{} deletion vector(s) are lost: without them {rows} deleted row(s) would come back. Pass --accept-undeleted to go on all the same",
                undeleted.len()
            ));
        }
    }
    r.unchecked += unchecked;

    r.files = 0;
    r.rows = Some(0);
    for (i, (_, a)) in adds.iter().enumerate() {
        if lost.contains(&i) {
            continue;
        }
        r.files += 1;
        r.rows = r.rows.zip(a.rows).map(|(x, y)| x + y);
        if let Some(d) = a.vector.as_ref().filter(|_| !undeleted.contains_key(&i)) {
            r.deleted_rows += d.cardinality;
        }
    }
    if opts.verdict_only {
        return Ok(());
    }

    let root = root_uri(&opts.source);
    let absolute = |p: &str| {
        if p.contains("://") || p.starts_with('/') || p.starts_with("file:") {
            p.to_string()
        } else {
            join_uri(&root, p)
        }
    };
    let mut md = metadata.clone();
    md["id"] = json!(new_uuid()?);
    if let Some(c) = md.get_mut("configuration").and_then(Json::as_object_mut) {
        // These name versions and copies of the old table.
        c.retain(|k, _| {
            !k.starts_with("delta.inCommitTimestampEnablement")
                && !k.starts_with("delta.universalFormat")
        });
    }
    let mut out = String::new();
    let mut line = |l: Json| {
        out.push_str(&l.to_string());
        out.push('\n');
    };
    line(commit_info(ctx, &metadata));
    line(json!({ "protocol": protocol }));
    line(json!({ "metaData": md }));
    for d in table.domains.values() {
        line(json!({ "domainMetadata": d }));
    }
    for (i, (p, a)) in adds.iter().enumerate() {
        if lost.contains(&i) {
            continue;
        }
        let mut a: Json = serde_json::from_str(a.text.as_deref().unwrap_or_default())
            .map_err(|e| CoreError::corrupt("delta", p, e))?;
        if let Some(o) = a.as_object_mut() {
            o.retain(|_, v| !v.is_null());
            // A checkpoint may keep the statistics as columns only.
            if let Some(s) = o.remove("stats_parsed")
                && !o.contains_key("stats")
            {
                o.insert("stats".into(), json!(s.to_string()));
            }
            o.remove("partitionValues_parsed");
            o.insert("dataChange".into(), json!(true));
        }
        a["path"] = json!(absolute(a["path"].as_str().unwrap_or_default()));
        if undeleted.contains_key(&i) {
            if let Some(o) = a.as_object_mut() {
                o.remove("deletionVector");
            }
        } else if let Some(d) = dv(&a)
            && let Some(f) = d.file().filter(|_| d.storage_type == "u")
        {
            a["deletionVector"]["storageType"] = json!("p");
            a["deletionVector"]["pathOrInlineDv"] = json!(join_uri(&root, &encode(&f)));
        }
        line(json!({ "add": a }));
    }
    r.output
        .push((format!("_delta_log/{:020}.json", 0), out.into()));
    Ok(())
}

fn commit_info(ctx: &ScanCtx<'_>, metadata: &Json) -> Json {
    let mut c = json!({
        "timestamp": ctx.now_ms,
        "operation": "CLONE",
        "operationParameters": {},
        "isBlindAppend": false,
        "engineInfo": concat!("Corecut/", env!("CARGO_PKG_VERSION")),
    });
    if metadata
        .pointer("/configuration/delta.enableInCommitTimestamps")
        .and_then(Json::as_str)
        == Some("true")
    {
        c["inCommitTimestamp"] = json!(ctx.now_ms);
    }
    json!({ "commitInfo": c })
}
