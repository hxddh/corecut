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
    Dv, LogListing, check_protocol, decode, json_actions, list_log, parquet_actions, read_whole,
};
use crate::redact::scrub;
use crate::scan::ScanCtx;

/// The table after some version.
#[derive(Debug, Clone, Default)]
struct Table {
    protocol: Option<Json>,
    metadata: Option<Json>,
    domains: BTreeMap<String, Json>,
    /// Live `add`s by decoded path.
    adds: BTreeMap<String, Json>,
    /// Every path an action named.
    mentioned: HashSet<String>,
}

impl Table {
    fn apply(&mut self, action: &Json) {
        for (kind, body) in action.as_object().into_iter().flatten() {
            let path = body.get("path").and_then(Json::as_str).map(decode);
            match (kind.as_str(), path) {
                ("add", Some(p)) => {
                    self.mentioned.insert(p.clone());
                    self.adds.insert(p, body.clone());
                }
                ("remove", Some(p)) => {
                    // The removal of an old vector's entry leaves the file
                    // added again with a new one.
                    if self.adds.get(&p).is_some_and(|a| vector(a) == vector(body)) {
                        self.adds.remove(&p);
                    }
                    self.mentioned.insert(p);
                }
                ("metaData", _) => self.metadata = Some(body.clone()),
                ("protocol", _) => self.protocol = Some(body.clone()),
                ("domainMetadata", _) => {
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

    fn bytes(&self) -> u64 {
        self.adds.values().filter_map(size_of).sum()
    }

    fn vectors(&self) -> (u64, u64) {
        self.adds
            .values()
            .filter_map(dv)
            .fold((0, 0), |a, d| (a.0 + 1, a.1 + d.cardinality))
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
    let stats = match a.get("stats") {
        Some(Json::String(s)) => serde_json::from_str::<Json>(s).ok()?,
        _ => a.get("stats_parsed")?.clone(),
    };
    stats.get("numRecords")?.as_u64()
}

/// Read the actions of a log file; `None` when it is gone or unreadable.
async fn actions(ctx: &ScanCtx<'_>, key: &str) -> Result<Option<Vec<Json>>> {
    let bytes = match read_whole(ctx, key).await {
        Ok(b) => b,
        Err(e) if is_gone(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    if bytes.is_empty() {
        return Ok(None);
    }
    let r = if key.ends_with(".parquet") {
        parquet_actions(bytes, key)
    } else {
        json_actions(&bytes, key)
    };
    match r {
        Ok(a) => Ok(Some(a)),
        Err(e) if is_gone(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The state a checkpoint holds, with the first file of it that is gone.
async fn checkpoint(
    ctx: &ScanCtx<'_>,
    keys: &[String],
) -> Result<std::result::Result<Table, String>> {
    let mut t = Table::default();
    let mut sidecars = Vec::new();
    for k in keys {
        let Some(a) = actions(ctx, k).await? else {
            return Ok(Err(k.clone()));
        };
        for a in &a {
            t.apply(a);
            if let Some(p) = a.pointer("/sidecar/path").and_then(Json::as_str) {
                sidecars.push(if p.contains('/') {
                    ctx.resolve(p).map(|k| decode(&k)).unwrap_or_default()
                } else {
                    ctx.key(&format!("_delta_log/_sidecars/{}", decode(p)))
                });
            }
        }
    }
    let read = ctx
        .probe_all(sidecars, |k| async move { actions(ctx, &k).await })
        .await?;
    for (k, a) in read {
        let Some(a) = a? else { return Ok(Err(k)) };
        a.iter().for_each(|a| t.apply(a));
    }
    Ok(Ok(t))
}

/// A version checksum file.
async fn checksum(ctx: &ScanCtx<'_>, version: u64) -> Result<Option<Json>> {
    let key = ctx.key(&format!("_delta_log/{version:020}.crc"));
    if ctx.listed(&key).is_none() {
        return Ok(None);
    }
    Ok(actions(ctx, &key).await?.and_then(|mut a| a.pop()))
}

/// The state a checksum holds when it lists every file.
fn from_checksum(c: &Json) -> Option<Table> {
    let files = c.get("allFiles")?.as_array()?;
    if c.get("numFiles")?.as_u64()? != files.len() as u64 {
        return None;
    }
    let mut t = Table::default();
    head_from_checksum(&mut t, c)?;
    for f in files {
        t.apply(&json!({ "add": f }));
    }
    Some(t)
}

/// Take protocol, metadata and domains from a checksum.
fn head_from_checksum(t: &mut Table, c: &Json) -> Option<()> {
    t.metadata = Some(c.get("metadata").filter(|m| m.is_object())?.clone());
    t.protocol = Some(c.get("protocol").filter(|m| m.is_object())?.clone());
    t.domains.clear();
    for d in c.get("domainMetadata").and_then(Json::as_array)? {
        t.apply(&json!({ "domainMetadata": d }));
    }
    Some(())
}

/// The state at `version`, and the newest state proven before a gap in the
/// log, if there is one.
struct Replayed {
    table: Table,
    /// Commits that are gone, oldest first.
    gap: Vec<u64>,
}

struct Log<'a> {
    ctx: &'a ScanCtx<'a>,
    files: LogListing,
    checksums: BTreeSet<u64>,
}

impl Log<'_> {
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
            match checkpoint(self.ctx, &cp.keys).await? {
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
        let mut commits: BTreeMap<u64, Vec<Json>> = BTreeMap::new();
        let wanted: Vec<(u64, String)> = self
            .files
            .commits
            .range(from.map_or(0, |v| v + 1)..)
            .take_while(|(v, _)| **v <= version)
            .map(|(v, k)| (*v, k.clone()))
            .collect();
        let mut gap = missing(from);
        let ctx = self.ctx;
        let read = ctx
            .probe_all(wanted, |(_, k)| async move { actions(ctx, &k).await })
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
                if let Some(t) = checksum(ctx, *v).await?.as_ref().and_then(from_checksum) {
                    r.notes.push(format!(
                        "the state of version {v} comes from its checksum file, which lists every file"
                    ));
                    let mentioned = std::mem::take(&mut state.mentioned);
                    state = t;
                    state.mentioned.extend(mentioned);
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
        for (v, a) in commits.range(after..) {
            a.iter().for_each(|a| state.apply(a));
            if let Some((at, c)) = &proof
                && at == v
                && let Err(why) = self.close_gap(&mut state, c, &commits, *at).await?
            {
                r.blocked.push(blocked_gap(&gap, &why));
                return Ok(None);
            }
        }
        if let Some((at, c)) = &proof
            && !commits.contains_key(at)
            && let Err(why) = {
                // The checksum of the lost commit itself, the last one.
                self.close_gap(&mut state, c, &commits, *at).await?
            }
        {
            r.blocked.push(blocked_gap(&gap, &why));
            return Ok(None);
        }
        if !gap.is_empty() && proof.is_none() {
            r.blocked.push(blocked_gap(
                &gap,
                "no checksum file after it says what the table then held",
            ));
            return Ok(None);
        }
        if let Some((at, _)) = proof {
            r.notes.push(format!(
                "what commit(s) {} did was worked out from the checksum of version {at} and the files on storage",
                numbers(&gap)
            ));
        }
        Ok(Some(Replayed { table: state, gap }))
    }

    /// Bring `state`, replayed without the lost commits, to what the
    /// checksum of version `at` says. Only commits that added files leave
    /// enough behind: every file no action mentions must then belong to
    /// the table, and their number and bytes be exactly what is missing.
    async fn close_gap(
        &self,
        state: &mut Table,
        c: &Json,
        commits: &BTreeMap<u64, Vec<Json>>,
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
        let mut mentioned = state.mentioned.clone();
        for a in commits.range(at..).flat_map(|(_, a)| a) {
            for k in ["add", "remove", "cdc"] {
                if let Some(p) = a.get(k).and_then(|b| b.get("path")).and_then(Json::as_str) {
                    mentioned.insert(decode(p));
                }
            }
        }
        let strange: Vec<_> = ctx
            .listing
            .iter()
            .filter_map(|e| Some((ctx.rel(&e.key)?.to_string(), e)))
            .filter(|(rel, _)| {
                rel.ends_with(".parquet")
                    && !mentioned.contains(rel)
                    && !rel
                        .split('/')
                        .any(|s| s.starts_with(['_', '.']) && !s.contains('='))
            })
            .collect();
        let have = (state.adds.len() as u64, state.bytes());
        let found = (
            strange.len() as u64,
            strange.iter().map(|(_, e)| e.size).sum::<u64>(),
        );
        if (have.0 + found.0, have.1 + found.1) != (files, bytes) {
            return Ok(Err(format!(
                "version {at} held {files} file(s) of {bytes} bytes; the log leads to {} of {} bytes, and storage has {} of {} bytes that no commit mentions",
                have.0, have.1, found.0, found.1
            )));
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
            state.adds.insert(
                rel.clone(),
                json!({
                    "path": encode(&rel),
                    "partitionValues": values,
                    "size": e.size,
                    "modificationTime": e.mtime_ms.unwrap_or(ctx.now_ms),
                    "dataChange": true,
                    "stats": json!({"numRecords": facts.rows}).to_string(),
                }),
            );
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
        && let Some(v) = actions(ctx, &hint)
            .await?
            .and_then(|a| a.first()?.get("version")?.as_u64())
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
    let Some(Replayed { table, gap }) = log.replay(version, r).await? else {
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
        return Err(CoreError::Unsupported(
            "a Delta table whose commits a catalog manages: its newest commits are not in the log"
                .into(),
        ));
    }
    if !gap.is_empty() || !r.problems.is_empty() {
        r.notes
            .push("transaction ids of streaming writers (`txn`) are not carried over".into());
    }
    if version == newest
        && let Some(c) = checksum(ctx, version).await?
    {
        let n = |k: &str| c.get(k).and_then(Json::as_u64);
        r.check("data files", n("numFiles"), table.adds.len() as u64);
        r.check("bytes", n("tableSizeBytes"), table.bytes());
        if n("numDeletedRecordsOpt").is_some() {
            r.check("deleted rows", n("numDeletedRecordsOpt"), table.vectors().1);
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
            .filter_map(|a| dv(a)?.file())
            .map(|f| decode(&f))
            .collect();
        let newer = ctx
            .listing
            .iter()
            .filter(|e| e.mtime_ms.is_some_and(|t| t > last))
            .filter_map(|e| ctx.rel(&e.key))
            .filter(|rel| !rel.starts_with("_delta_log/") && !rel.starts_with("_change_data/"))
            .filter(|rel| rel.ends_with(".parquet") || rel.ends_with(".bin"))
            .filter(|rel| !table.mentioned.contains(*rel) && !vectors.contains(*rel))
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
            ctx.resolve(p)
        } else {
            Some(ctx.key(p))
        }
    };
    let adds: Vec<(&String, &Json)> = table.adds.iter().collect();
    let files = verify(
        ctx,
        adds.iter()
            .map(|(p, a)| Wanted {
                key: key(p),
                size: size_of(a).map_or(Size::AtLeast(1), Size::Exact),
                parquet_rows: records(a),
            })
            .collect(),
    )
    .await?;
    let vectors: Vec<(usize, Dv, String)> = adds
        .iter()
        .enumerate()
        .filter_map(|(i, (_, a))| {
            let d = dv(a)?;
            let f = d.file()?;
            Some((i, d, f))
        })
        .collect();
    let vector_files = verify(
        ctx,
        vectors
            .iter()
            .map(|(_, d, f)| Wanted {
                key: key(&decode(f)),
                size: Size::AtLeast(d.offset.unwrap_or(0) + d.size_in_bytes),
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
        let rows = records(a).map(|n| n.saturating_sub(dv(a).map_or(0, |d| d.cardinality)));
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
    if unchecked > 0 {
        r.notes.push(format!(
            "{unchecked} file(s) are in another store and were not checked"
        ));
    }

    let root = root_uri(&opts.source);
    let absolute = |p: &str| {
        if p.contains("://") || p.starts_with('/') || p.starts_with("file:") {
            p.to_string()
        } else {
            join_uri(&root, p)
        }
    };
    let mut lines = vec![commit_info(ctx, &metadata), json!({ "protocol": protocol })];
    let mut md = metadata.clone();
    md["id"] = json!(new_uuid()?);
    if let Some(c) = md.get_mut("configuration").and_then(Json::as_object_mut) {
        // These name versions and copies of the old table.
        c.retain(|k, _| {
            !k.starts_with("delta.inCommitTimestampEnablement")
                && !k.starts_with("delta.universalFormat")
        });
    }
    lines.push(json!({ "metaData": md }));
    lines.extend(
        table
            .domains
            .values()
            .map(|d| json!({ "domainMetadata": d })),
    );
    r.files = 0;
    r.rows = Some(0);
    for (i, (_, a)) in adds.iter().enumerate() {
        if lost.contains(&i) {
            continue;
        }
        let mut a = Json::clone(a);
        if let Some(o) = a.as_object_mut() {
            o.retain(|_, v| !v.is_null());
            o.remove("stats_parsed");
            o.remove("partitionValues_parsed");
            o.insert("dataChange".into(), json!(true));
        }
        a["path"] = json!(absolute(a["path"].as_str().unwrap_or_default()));
        if undeleted.contains_key(&i) {
            if let Some(o) = a.as_object_mut() {
                o.remove("deletionVector");
            }
        } else if let Some(d) = dv(&a) {
            r.deleted_rows += d.cardinality;
            if let Some(f) = d.file().filter(|_| d.storage_type == "u") {
                a["deletionVector"]["storageType"] = json!("p");
                a["deletionVector"]["pathOrInlineDv"] = json!(join_uri(&root, &encode(&f)));
            }
        }
        r.files += 1;
        r.rows = r.rows.zip(records(&a)).map(|(x, y)| x + y);
        lines.push(json!({ "add": a }));
    }
    let mut out = String::new();
    for l in lines {
        out.push_str(&l.to_string());
        out.push('\n');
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
