//! Lance: manifests, transactions, data, deletion and index files.
//!
//! The new dataset is a shallow clone: a manifest whose files point back at
//! the old dataset through a base path. Messages are edited field by field
//! on the wire, so fields this crate does not know are carried over.

use std::collections::{BTreeMap, HashMap, HashSet};

use corecut_proto::table::{DataFragment, IndexSection, Manifest};
use prost::Message;

use super::{Found, Report, RescueOptions, Size, Wanted, is_gone, new_uuid, verify};
use crate::error::{CoreError, Result};
use crate::formats::iceberg::read_whole;
use crate::formats::lance::{FlagEffect, ManifestName, flag_effect, parse_manifest_name};
use crate::location::join_key;
use crate::probe::ListEntry;
use crate::scan::ScanCtx;

/// A field's value on the wire.
#[derive(Debug, Clone, PartialEq)]
enum Val {
    Int(u64),
    Fixed64([u8; 8]),
    Fixed32([u8; 4]),
    Bytes(Vec<u8>),
}

/// A message as its fields, in order.
type Msg = Vec<(u32, Val)>;

fn varint(b: &mut &[u8]) -> Option<u64> {
    prost::encoding::decode_varint(b).ok()
}

fn parse(mut b: &[u8]) -> Option<Msg> {
    let mut out = Vec::new();
    while !b.is_empty() {
        let key = varint(&mut b)?;
        let tag = u32::try_from(key >> 3).ok()?;
        let val = match key & 7 {
            0 => Val::Int(varint(&mut b)?),
            1 => {
                let v = b.get(..8)?.try_into().ok()?;
                b = &b[8..];
                Val::Fixed64(v)
            }
            2 => {
                let n = usize::try_from(varint(&mut b)?).ok()?;
                let v = b.get(..n)?.to_vec();
                b = &b[n..];
                Val::Bytes(v)
            }
            5 => {
                let v = b.get(..4)?.try_into().ok()?;
                b = &b[4..];
                Val::Fixed32(v)
            }
            _ => return None,
        };
        out.push((tag, val));
    }
    Some(out)
}

fn bytes(m: &Msg) -> Vec<u8> {
    use prost::encoding::encode_varint;
    let mut out = Vec::new();
    for (tag, v) in m {
        let key = u64::from(*tag) << 3;
        match v {
            Val::Int(n) => {
                encode_varint(key, &mut out);
                encode_varint(*n, &mut out);
            }
            Val::Fixed64(b) => {
                encode_varint(key | 1, &mut out);
                out.extend_from_slice(b);
            }
            Val::Bytes(b) => {
                encode_varint(key | 2, &mut out);
                encode_varint(b.len() as u64, &mut out);
                out.extend_from_slice(b);
            }
            Val::Fixed32(b) => {
                encode_varint(key | 5, &mut out);
                out.extend_from_slice(b);
            }
        }
    }
    out
}

fn int(m: &Msg, tag: u32) -> Option<u64> {
    m.iter().rev().find_map(|(t, v)| match v {
        Val::Int(n) if *t == tag => Some(*n),
        _ => None,
    })
}

fn subs(m: &Msg, tag: u32) -> impl Iterator<Item = &[u8]> {
    m.iter().filter_map(move |(t, v)| match v {
        Val::Bytes(b) if *t == tag => Some(b.as_slice()),
        _ => None,
    })
}

fn clear(m: &mut Msg, tag: u32) {
    m.retain(|(t, _)| *t != tag);
}

fn put(m: &mut Msg, tag: u32, v: Val) {
    clear(m, tag);
    m.push((tag, v));
}

/// `repeated uint64`, packed or not.
fn ints(m: &Msg, tag: u32) -> Vec<u64> {
    let mut out = Vec::new();
    for (_, v) in m.iter().filter(|(t, _)| *t == tag) {
        match v {
            Val::Int(n) => out.push(*n),
            Val::Bytes(b) => {
                let mut b = b.as_slice();
                while !b.is_empty() {
                    let Some(n) = varint(&mut b) else { break };
                    out.push(n);
                }
            }
            _ => {}
        }
    }
    out
}

/// A version of the dataset: its manifest and index section on the wire.
#[derive(Debug, Clone, Default)]
struct Version {
    manifest: Msg,
    indices: Vec<Vec<u8>>,
    /// The manifest file's format version (its trailer).
    trailer: [u8; 4],
}

fn corrupt(key: &str, m: &str) -> CoreError {
    CoreError::corrupt("lance", key, m)
}

fn prefixed(b: &[u8], at: u64) -> Option<&[u8]> {
    let at = usize::try_from(at).ok()?;
    let n = u32::from_le_bytes(b.get(at..at.checked_add(4)?)?.try_into().ok()?) as usize;
    b.get(at + 4..(at + 4).checked_add(n)?)
}

async fn load(ctx: &ScanCtx<'_>, key: &str) -> Result<Version> {
    let b = read_whole(ctx, key).await?;
    let n = b.len();
    if n < 16 || &b[n - 4..] != b"LANC" {
        return Err(corrupt(key, "not a manifest"));
    }
    let pos = u64::from_le_bytes(b[n - 16..n - 8].try_into().unwrap_or_default());
    let body = prefixed(&b, pos).ok_or_else(|| corrupt(key, "truncated"))?;
    // Decoded too, so that a damaged message is told here.
    Manifest::decode(body).map_err(|e| CoreError::corrupt("lance", key, e))?;
    let manifest = parse(body).ok_or_else(|| corrupt(key, "damaged"))?;
    let mut indices = Vec::new();
    if let Some(at) = int(&manifest, 6) {
        let s = prefixed(&b, at).ok_or_else(|| corrupt(key, "index section truncated"))?;
        IndexSection::decode(s).map_err(|e| CoreError::corrupt("lance", key, e))?;
        let s = parse(s).ok_or_else(|| corrupt(key, "index section damaged"))?;
        indices = subs(&s, 1).map(<[u8]>::to_vec).collect();
    }
    Ok(Version {
        manifest,
        indices,
        trailer: b[n - 8..n - 4].try_into().unwrap_or_default(),
    })
}

/// The transactions each manifest read so far names, by its path, size and
/// time. A manifest is never written again, and a table looked at once more
/// may have thousands.
pub(super) type Named = HashMap<(String, u64, Option<i64>), Vec<String>>;

/// A transaction file whose version no surviving manifest is.
#[derive(Debug, Clone)]
struct Txn {
    key: String,
    read_version: u64,
}

fn fragment(b: &[u8]) -> Option<DataFragment> {
    DataFragment::decode(b).ok()
}

fn first_file(fragments: &[(u64, Msg)]) -> Option<corecut_proto::table::DataFile> {
    fragments
        .iter()
        .filter_map(|(_, f)| fragment(&bytes(f)))
        .find_map(|f| f.files.first().cloned())
}

/// The manifest's field that names the format of the data files.
fn data_format(file: &corecut_proto::table::DataFile) -> std::result::Result<(u32, Val), String> {
    let format = match (file.file_major_version, file.file_minor_version) {
        (0, 3) => "2.0".to_string(),
        (2, m) => format!("2.{m}"),
        _ => return Err("its data files are of the first Lance format".into()),
    };
    Ok((
        15,
        Val::Bytes(bytes(&vec![
            (1, Val::Bytes(b"lance".to_vec())),
            (2, Val::Bytes(format.into_bytes())),
        ])),
    ))
}

/// What a transaction did to a version; `Err` names what is not redone.
fn apply(base: Option<Version>, txn: &[u8]) -> std::result::Result<Version, String> {
    let damaged = || "its transaction file is damaged".to_string();
    let t = parse(txn).ok_or_else(damaged)?;
    let (op, body) = t
        .iter()
        .find_map(|(tag, v)| match v {
            Val::Bytes(b) if *tag >= 100 => Some((*tag, b)),
            _ => None,
        })
        .ok_or_else(damaged)?;
    let body = parse(body).ok_or_else(damaged)?;
    let fragments = |tag: u32| -> std::result::Result<Vec<(u64, Msg)>, String> {
        subs(&body, tag)
            .map(|b| {
                let m = parse(b).ok_or_else(damaged)?;
                Ok((int(&m, 1).unwrap_or(0), m))
            })
            .collect()
    };
    let is_create = op == 102 && base.is_none();
    let mut v = match base {
        Some(v) => v,
        None if is_create => {
            let first = fragments(1)?;
            let file = first_file(&first).ok_or("the dataset was created without a data file")?;
            Version {
                manifest: vec![data_format(&file)?],
                indices: Vec::new(),
                trailer: [0, 0, 2, 0],
            }
        }
        None => return Err("the dataset's first version is not a creation".into()),
    };
    let flags = int(&v.manifest, 9).unwrap_or(0) | int(&v.manifest, 10).unwrap_or(0);
    if flags & 2 != 0 && !matches!(op, 101 | 103) {
        return Err("the dataset has stable row ids, which a transaction does not hold".into());
    }
    let mut live: BTreeMap<u64, Msg> = BTreeMap::new();
    if op != 102 {
        for f in subs(&v.manifest, 2) {
            let m = parse(f).ok_or_else(damaged)?;
            live.insert(int(&m, 1).unwrap_or(0), m);
        }
    }
    let mut next = if op == 102 {
        0
    } else {
        int(&v.manifest, 11)
            .max(live.keys().next_back().copied())
            .map_or(0, |n| n + 1)
    };
    let mut add = |live: &mut BTreeMap<u64, Msg>, new: Vec<(u64, Msg)>| {
        for (id, mut m) in new {
            // Zero stands for an id not given yet.
            let id = if id == 0 { next } else { id };
            next = next.max(id + 1);
            put(&mut m, 1, Val::Int(id));
            live.insert(id, m);
        }
    };
    let replace = |live: &mut BTreeMap<u64, Msg>, new: Vec<(u64, Msg)>| {
        for (id, m) in new {
            if live.insert(id, m).is_none() {
                return Err(format!("it changes fragment {id}, which is not there"));
            }
        }
        Ok(())
    };
    let remove = |live: &mut BTreeMap<u64, Msg>, ids: Vec<u64>| {
        for id in ids {
            if live.remove(&id).is_none() {
                return Err(format!("it removes fragment {id}, which is not there"));
            }
        }
        Ok(())
    };
    match op {
        100 => add(&mut live, fragments(1)?),
        101 => {
            replace(&mut live, fragments(1)?)?;
            remove(&mut live, ints(&body, 2))?;
        }
        102 => {
            if subs(&body, 5).next().is_some() {
                return Err("it writes to several base paths".into());
            }
            let new = fragments(1)?;
            // It may have changed the format of the data files.
            if let Some(file) = first_file(&new) {
                let (tag, f) = data_format(&file)?;
                put(&mut v.manifest, tag, f);
            }
            add(&mut live, new);
            for (from, to) in [(2, 1), (3, 5)] {
                clear(&mut v.manifest, to);
                let f: Vec<_> = subs(&body, from).map(<[u8]>::to_vec).collect();
                v.manifest
                    .extend(f.into_iter().map(|b| (to, Val::Bytes(b))));
            }
            let config: Vec<_> = subs(&body, 4).map(<[u8]>::to_vec).collect();
            v.manifest
                .extend(config.into_iter().map(|b| (16, Val::Bytes(b))));
            v.indices.clear();
        }
        103 => {
            let id = |b: &[u8]| parse(b).and_then(|m| subs(&m, 1).next().map(<[u8]>::to_vec));
            let name = |b: &[u8]| parse(b).and_then(|m| subs(&m, 3).next().map(<[u8]>::to_vec));
            let gone: HashSet<_> = subs(&body, 2).filter_map(id).collect();
            let new: Vec<Vec<u8>> = subs(&body, 1).map(<[u8]>::to_vec).collect();
            let named: HashSet<_> = new.iter().filter_map(|b| name(b)).collect();
            v.indices.retain(|b| {
                !id(b).is_some_and(|i| gone.contains(&i))
                    && !name(b).is_some_and(|n| gone.is_empty() && named.contains(&n))
            });
            v.indices.extend(new);
        }
        108 => {
            remove(&mut live, ints(&body, 1))?;
            replace(&mut live, fragments(2)?)?;
            add(&mut live, fragments(3)?);
            // Which rows an index still covers after an update hangs on
            // more than the transaction holds.
            v.indices.clear();
        }
        104 => {
            return Err(
                "it compacted files, which changes no row: the version before it holds the same ones"
                    .into(),
            );
        }
        _ => return Err(format!("operations of kind {op} are not redone")),
    }
    if op != 103 {
        clear(&mut v.manifest, 2);
        let deletes = live.values().any(|m| subs(m, 3).next().is_some());
        if let Some(max) = next.checked_sub(1) {
            put(&mut v.manifest, 11, Val::Int(max));
        }
        v.manifest
            .extend(live.into_values().map(|m| (2, Val::Bytes(bytes(&m)))));
        if deletes {
            for tag in [9, 10] {
                let f = int(&v.manifest, tag).unwrap_or(0);
                put(&mut v.manifest, tag, Val::Int(f | 1));
            }
        }
    }
    Ok(v)
}

pub(super) async fn diagnose(
    ctx: &ScanCtx<'_>,
    opts: &RescueOptions,
    r: &mut Report,
    named: &mut Named,
) -> Result<()> {
    let mut manifests: BTreeMap<u64, String> = BTreeMap::new();
    for e in ctx.listing {
        if let Some(name) = ctx.rel(&e.key).and_then(|r| r.strip_prefix("_versions/"))
            && let Some(ManifestName::Attached(v)) = parse_manifest_name(name)
        {
            manifests.insert(v, e.key.clone());
        }
    }
    let hint = ctx.key("_versions/latest_version_hint.json");
    let hinted = match ctx.listed(&hint) {
        Some(_) => serde_json::from_slice::<serde_json::Value>(&read_whole(ctx, &hint).await?)
            .ok()
            .and_then(|j| j.get("version")?.as_u64()),
        None => None,
    };
    if hinted.is_none() && ctx.listed(&hint).is_some() {
        r.notes.push(
            "_versions/latest_version_hint.json is damaged: if a newer version was lost with it, nothing here says so".into(),
        );
    }
    // The newest version on record.
    let recorded = manifests.keys().next_back().copied().max(hinted);
    let mut versions: BTreeMap<u64, Version> = BTreeMap::new();
    let mut newest_whole = None;
    while let Some((v, key)) = manifests.pop_last() {
        if opts.version.is_some_and(|o| o >= 0 && v > o as u64) {
            continue;
        }
        match load(ctx, &key).await {
            Ok(m) => {
                newest_whole = Some(v);
                versions.insert(v, m);
                break;
            }
            Err(e) if is_gone(&e) => r.problem(
                "metadata",
                &key,
                format!("manifest of version {v} is damaged"),
            ),
            Err(e) => return Err(e),
        }
    }
    // Transactions no surviving manifest names: commits whose manifest is
    // lost, or that never finished.
    let mut done: HashSet<String> = HashSet::new();
    let mut whole: HashSet<u64> = HashSet::new();
    // The hint is written after each commit: when it names the newest
    // manifest, that is the last one and nothing older matters. Nor does it
    // for a version asked for that is whole.
    let settled = match opts.version {
        None => hinted.is_some() && hinted == newest_whole,
        Some(v) => newest_whole.is_some_and(|n| n as i64 == v),
    };
    let id = |e: &ListEntry| (e.key.clone(), e.size, e.mtime_ms);
    let others: Vec<&ListEntry> = ctx
        .listing
        .iter()
        .filter(|e| {
            !settled
                && ctx
                    .rel(&e.key)
                    .is_some_and(|r| r.starts_with("_versions/") && r.ends_with(".manifest"))
        })
        .collect();
    let new: Vec<_> = others
        .iter()
        .map(|e| id(e))
        .filter(|i| !named.contains_key(i))
        .collect();
    for (i, m) in ctx
        .probe_all(new, |i| async move { load(ctx, &i.0).await })
        .await?
    {
        match m {
            Ok(m) => {
                let txns = subs(&m.manifest, 12);
                let txns = txns.map(|b| String::from_utf8_lossy(b).into_owned());
                named.insert(i, txns.collect());
            }
            Err(e) if is_gone(&e) => {}
            Err(e) => return Err(e),
        }
    }
    for e in others {
        let Some(txns) = named.get(&id(e)) else {
            continue;
        };
        let name = e.key.rsplit('/').next().and_then(parse_manifest_name);
        if let Some(ManifestName::Attached(v)) = name {
            whole.insert(v);
        }
        done.extend(txns.iter().cloned());
    }
    let mut txns: Vec<Txn> = ctx
        .listing
        .iter()
        .filter(|_| !settled)
        .filter_map(|e| {
            let name = ctx.rel(&e.key)?.strip_prefix("_transactions/")?;
            let read_version = name.strip_suffix(".txn")?.split('-').next()?.parse().ok()?;
            // One made on an older version is no commit in between when every
            // manifest since is there: it came after them, or never.
            let after =
                newest_whole.is_none_or(|n| (read_version + 1..=n).all(|v| whole.contains(&v)));
            (!done.contains(name) && after).then(|| Txn {
                key: e.key.clone(),
                read_version,
            })
        })
        .collect();
    txns.sort_by(|a, b| (a.read_version, &a.key).cmp(&(b.read_version, &b.key)));

    let target = match opts.version {
        Some(v) => {
            u64::try_from(v).map_err(|_| CoreError::InvalidArgument(format!("no version {v}")))?
        }
        None => match recorded {
            Some(v) if newest_whole.is_some_and(|w| w >= v) && !txns.is_empty() => {
                // A manifest may be lost behind it, unless the hint, which
                // is written after each commit, says it is the last one.
                if hinted != Some(v) {
                    r.problem(
                        "metadata",
                        "_versions/",
                        format!("a transaction built on version {v} has no manifest"),
                    );
                    r.blocked.push(format!(
                        "either the newest manifest is lost, or a commit never finished. Pass --snapshot {} to redo the transaction, or --snapshot {v} to stay without it",
                        v + 1
                    ));
                    r.version = Some(v as i64);
                    r.tip = r.version;
                    return Ok(());
                }
                v
            }
            Some(v) => v,
            None if txns.is_empty() => {
                r.problem("metadata", "_versions/", "no manifest is left");
                r.blocked
                    .push("nothing records which files the dataset held".into());
                return Ok(());
            }
            None => {
                r.problem("metadata", "_versions/", "no manifest is left");
                r.blocked.push(format!(
                    "how many of the {} transactions left were committed is not on record. Pass --snapshot with the last version ({} if all were)",
                    txns.len(),
                    txns.last().map_or(0, |t| t.read_version + 1)
                ));
                return Ok(());
            }
        },
    };
    r.version = Some(target as i64);
    if let Some(v) = recorded.filter(|v| opts.version.is_some() && *v > target) {
        r.problem(
            "metadata",
            "_versions/",
            format!("version {target} was asked for; the dataset goes on to {v}"),
        );
    }
    let mut at = newest_whole.unwrap_or(0);
    let mut version = versions.remove(&at);
    if at < target {
        if opts.version.is_none() {
            r.tip = newest_whole.map(|v| v as i64);
        }
        r.problem(
            "metadata",
            "_versions/",
            format!(
                "the manifest(s) of version(s) {} to {target} are gone",
                at + 1
            ),
        );
        let blocked = |r: &mut Report, at: u64, why: &str| {
            r.blocked
                .push(format!("version {} cannot be redone: {why}", at + 1));
            r.fallback_version = newest_whole.map(|v| v as i64);
        };
        while at < target {
            // The last one may have been made on an older version.
            let only = target - at == 1 && txns.len() == 1;
            let mut on = txns.iter().filter(|t| t.read_version == at || only);
            let (Some(t), None) = (on.next(), on.next()) else {
                let n = txns.iter().filter(|t| t.read_version == at).count();
                blocked(r, at, &format!("{n} transaction files fit it"));
                return Ok(());
            };
            let b = read_whole(ctx, &t.key.clone()).await?;
            match apply(version.take(), &b) {
                Ok(v) => version = Some(v),
                Err(why) => {
                    blocked(r, at, &why);
                    return Ok(());
                }
            }
            at += 1;
            txns.retain(|t| t.read_version >= at);
        }
        if opts.version.is_none() && hinted != Some(target) && !txns.is_empty() {
            r.blocked.push(format!(
                "a transaction built on version {target} is left: either a newer manifest is lost too, or a commit never finished. Pass --snapshot {} to redo it, or --snapshot {target} to stay without it",
                target + 1
            ));
            return Ok(());
        }
        r.notes.push(format!(
            "version(s) up to {target} were redone from their transaction files"
        ));
    }
    let Some(mut version) = version else {
        r.blocked.push("no version is left to start from".into());
        return Ok(());
    };
    check_files(ctx, opts, r, &mut version, target).await
}

/// Whether a data file, or a deletion file of so many rows, has its end.
async fn ending(ctx: &ScanCtx<'_>, key: &str, deletes: Option<u64>) -> Result<Found> {
    let cut = |d: &str| Ok(Found::Damaged(d.into()));
    let end = match ctx.reader.get_suffix(key, 8, ctx.cx).await {
        Ok(s) => s,
        Err(CoreError::NotFound(_)) => return Ok(Found::Missing),
        Err(CoreError::AccessDenied(_)) => return Ok(Found::Unchecked),
        Err(e) => return Err(e),
    };
    // A deleted file that a store shows only once it is restored: looked at
    // when it is back.
    if end.bytes.is_empty() && end.total_size > 0 {
        return Ok(Found::Whole);
    }
    if let Some(rows) = deletes
        && key.ends_with(".bin")
    {
        let b = read_whole(ctx, key).await?;
        return match roaring::RoaringBitmap::deserialize_from(&b[..]) {
            Ok(m) if m.len() == rows => Ok(Found::Whole),
            Ok(m) => cut(&format!("it marks {} row(s)", m.len())),
            Err(_) => cut("cut short"),
        };
    }
    let magic: &[u8] = if deletes.is_some() {
        b"ARROW1"
    } else {
        b"LANC"
    };
    if end.bytes.ends_with(magic) {
        Ok(Found::Whole)
    } else {
        cut("cut short")
    }
}

/// What a script in the rescued dataset deletes again.
pub const DELETE_AGAIN: &str = "delete-again.py";

/// The conditions of the deletes that made each lost deletion file, where the
/// transactions that hold them are left. `None`: not for every one.
///
/// A committed delete left no row of a fragment that its condition fits, as
/// long as the values it looked at are the same. So the rows the conditions
/// fit now are among the deleted ones, and as many of them are all of them.
/// Lance has to count: Corecut does not decode its data files.
async fn conditions(
    ctx: &ScanCtx<'_>,
    full: &Manifest,
    undeleted: &BTreeMap<usize, u64>,
) -> Result<Option<Vec<(u64, u64, String)>>> {
    let txns: Vec<String> = ctx
        .listing
        .iter()
        .filter(|e| {
            ctx.rel(&e.key)
                .is_some_and(|r| r.starts_with("_transactions/") && r.ends_with(".txn"))
        })
        .map(|e| e.key.clone())
        .collect();
    let mut deletes: Vec<(String, String, Vec<DataFragment>)> = Vec::new();
    for (k, b) in ctx
        .probe_all(txns, |k| async move { read_whole(ctx, &k).await })
        .await?
    {
        let b = match b {
            Ok(b) => b,
            Err(e) if is_gone(&e) => continue,
            Err(e) => return Err(e),
        };
        let Some(body) = parse(&b).and_then(|t| parse(subs(&t, 101).next()?)) else {
            continue;
        };
        let condition = subs(&body, 3).next().and_then(|p| str::from_utf8(p).ok());
        let Some(condition) = condition.filter(|p| !p.trim().is_empty()) else {
            continue;
        };
        let name = k.rsplit('/').next().unwrap_or(&k).to_string();
        let fragments = subs(&body, 1).filter_map(fragment).collect();
        deletes.push((name, condition.to_string(), fragments));
    }
    // Which of them were committed: those whose deletion file the version
    // names, and those a manifest does.
    let mut committed: Option<HashSet<String>> = None;
    let mut out = Vec::new();
    for (i, rows) in undeleted {
        let now = &full.fragments[*i];
        let mut fits: Vec<&str> = Vec::new();
        for (name, condition, fragments) in &deletes {
            let Some(then) = fragments.iter().find(|f| f.id == now.id) else {
                continue;
            };
            if then.deletion_file != now.deletion_file {
                if committed.is_none() {
                    let manifests = ctx
                        .listing
                        .iter()
                        .filter(|e| {
                            ctx.rel(&e.key).is_some_and(|r| {
                                r.starts_with("_versions/") && r.ends_with(".manifest")
                            })
                        })
                        .map(|e| e.key.clone())
                        .collect();
                    let mut names = HashSet::new();
                    for (_, m) in ctx
                        .probe_all(manifests, |k| async move { load(ctx, &k).await })
                        .await?
                    {
                        match m {
                            Ok(m) => names.extend(
                                subs(&m.manifest, 12)
                                    .map(|b| String::from_utf8_lossy(b).into_owned()),
                            ),
                            Err(e) if is_gone(&e) => {}
                            Err(e) => return Err(e),
                        }
                    }
                    committed = Some(names);
                }
                if !committed.as_ref().is_some_and(|c| c.contains(name)) {
                    continue;
                }
            }
            // A column written again since holds other values.
            let same = then.files.iter().all(|a| {
                now.files
                    .iter()
                    .any(|b| (&a.path, &a.fields, a.base_id) == (&b.path, &b.fields, b.base_id))
            });
            if !same || !steady(condition) {
                return Ok(None);
            }
            if !fits.contains(&condition.as_str()) {
                fits.push(condition);
            }
        }
        if fits.is_empty() {
            return Ok(None);
        }
        let any: Vec<String> = fits.iter().map(|p| format!("({p})")).collect();
        out.push((now.id, *rows, any.join(" OR ")));
    }
    Ok(Some(out))
}

/// Whether a condition fits the same rows whenever it is asked. A word of a
/// string counts too: that only refuses more.
fn steady(condition: &str) -> bool {
    let c = condition.to_lowercase();
    !["random", "rand(", "uuid(", "now", "today", "current"]
        .iter()
        .any(|w| c.contains(w))
}

/// The script that deletes the rows again: Lance counts them first.
fn delete_again(rows: &[(u64, u64, String)]) -> String {
    let quoted = |s: &str| serde_json::to_string(s).unwrap_or_default();
    let mut s = String::from(
        "\"\"\"Deletes the rows again whose deletion files were lost.\n\n    python delete-again.py <address of the rescued dataset>\n\nThe conditions are those of the deletes on record. Nothing is changed unless\nthey fit exactly as many rows of each fragment as were deleted from it.\n\"\"\"\n\nimport sys\n\nimport lance\n\n# fragment, rows deleted from it, condition\nDELETED = [\n",
    );
    for (id, n, condition) in rows {
        s.push_str(&format!("    ({id}, {n}, {}),\n", quoted(condition)));
    }
    s.push_str(
        r#"]

ds = lance.dataset(sys.argv[1])
where = []
for fragment, rows, condition in DELETED:
    f = ds.get_fragment(fragment)
    if f is None or f.metadata.deletion_file is not None:
        sys.exit(f"fragment {fragment} was changed since the rescue: nothing was deleted")
    n = f.count_rows(condition)
    if n != rows:
        sys.exit(f"{n} row(s) of fragment {fragment} fit the condition, {rows} were deleted: nothing was deleted")
    where.append(f"(({condition}) AND _rowaddr >= {fragment << 32} AND _rowaddr < {(fragment + 1) << 32})")
before = ds.count_rows()
for i in range(0, len(where), 50):
    ds.delete(" OR ".join(where[i : i + 50]))
print(f"{before - ds.count_rows()} row(s) deleted again, {ds.count_rows()} left")
"#,
    );
    s
}

/// Check a version's files, leave out what is lost, and write the clone.
async fn check_files(
    ctx: &ScanCtx<'_>,
    opts: &RescueOptions,
    r: &mut Report,
    version: &mut Version,
    target: u64,
) -> Result<()> {
    let m = &mut version.manifest;
    let flags = int(m, 9).unwrap_or(0) | int(m, 10).unwrap_or(0);
    for bit in (0..64).filter(|b| flags & (1 << b) != 0) {
        let (effect, name) = flag_effect(bit);
        if effect != FlagEffect::Supported {
            return Err(CoreError::Unsupported(format!(
                "rescuing a Lance dataset that uses {name}"
            )));
        }
    }
    let full = Manifest::decode(bytes(m).as_slice())
        .map_err(|e| CoreError::corrupt("lance", &ctx.root_key, e))?;
    let bases: HashMap<u32, (String, bool)> = full
        .base_paths
        .iter()
        .map(|b| (b.id, (b.path.clone(), b.is_dataset_root)))
        .collect();
    let key = |base: Option<u32>, dir: &str, rel: &str| -> Option<String> {
        match base.and_then(|b| bases.get(&b)) {
            None => Some(ctx.key(&format!("{dir}/{rel}"))),
            Some((path, true)) => Some(join_key(&ctx.reach(path)?, &format!("{dir}/{rel}"))),
            Some((path, false)) => Some(join_key(&ctx.reach(path)?, rel)),
        }
    };
    let mut wanted = Vec::new();
    // The fragment, and whether it is a deletion file (with its rows).
    let mut of: Vec<(usize, Option<u64>)> = Vec::new();
    for (i, f) in full.fragments.iter().enumerate() {
        for df in &f.files {
            wanted.push(Wanted {
                key: key(df.base_id, "data", &df.path),
                size: match df.file_size_bytes {
                    0 => Size::AtLeast(1),
                    n => Size::Exact(n),
                },
                parquet_rows: None,
            });
            of.push((i, None));
        }
        if let Some(d) = f.deletion_file.as_ref().filter(|d| d.inline.is_none()) {
            let ext = if d.file_type == 1 { "bin" } else { "arrow" };
            let name = match &d.path {
                Some(p) => p.strip_prefix("_deletions/").unwrap_or(p).to_string(),
                None => format!("{}-{}-{}.{ext}", f.id, d.read_version, d.id),
            };
            wanted.push(Wanted {
                key: key(d.base_id, "_deletions", &name),
                size: Size::AtLeast(1),
                parquet_rows: None,
            });
            of.push((i, Some(d.num_deleted_rows)));
        }
    }
    let mut found = verify(ctx, wanted.clone()).await?;
    // Where no size is on record, the end of the file says whether it is
    // whole.
    let unproven: Vec<(usize, String, Option<u64>)> = found
        .iter()
        .zip(&wanted)
        .zip(&of)
        .enumerate()
        .filter(|(_, ((f, w), _))| **f == Found::Whole && matches!(w.size, Size::AtLeast(_)))
        .filter_map(|(n, ((_, w), (_, deletes)))| Some((n, w.key.clone()?, *deletes)))
        .collect();
    let ends = ctx
        .probe_all(unproven, |(_, k, deletes)| async move {
            ending(ctx, &k, deletes).await
        })
        .await?;
    for ((n, ..), f) in ends {
        found[n] = f?;
    }
    let mut lost: HashSet<usize> = HashSet::new();
    let mut undeleted: BTreeMap<usize, u64> = BTreeMap::new();
    let mut unchecked = 0u64;
    for ((w, (i, deletes)), f) in wanted.iter().zip(&of).zip(&found) {
        let detail = match f {
            Found::Whole => continue,
            Found::Unchecked => {
                unchecked += 1;
                continue;
            }
            Found::Missing => "gone".to_string(),
            Found::Damaged(d) => format!("damaged: {d}"),
        };
        let path = w.key.as_deref().unwrap_or_default();
        let path = ctx.rel(path).unwrap_or(super::shown(path));
        match deletes {
            None => {
                let f = &full.fragments[*i];
                let rows = (f.physical_rows > 0).then(|| {
                    f.physical_rows
                        .saturating_sub(f.deletion_file.as_ref().map_or(0, |d| d.num_deleted_rows))
                });
                r.problem(
                    "data_file",
                    path,
                    format!(
                        "{detail}; fragment {} of {}",
                        f.id,
                        rows.map_or("an unrecorded number of rows".into(), |n| format!(
                            "{n} row(s)"
                        ))
                    ),
                );
                if lost.insert(*i) {
                    r.lose(1, rows);
                } else {
                    r.lost_files += 1;
                }
            }
            Some(rows) => {
                r.problem(
                    "delete_file",
                    path,
                    format!("{detail}; it marked {rows} row(s) as deleted"),
                );
                undeleted.insert(*i, *rows);
            }
        }
    }
    undeleted.retain(|i, _| !lost.contains(i));
    if !undeleted.is_empty() {
        let rows: u64 = undeleted.values().sum();
        let again = conditions(ctx, &full, &undeleted).await?;
        if opts.accept_undeleted {
            r.notes.push(format!(
                "{} lost deletion file(s) are left out: {rows} deleted row(s) are back{}",
                undeleted.len(),
                if again.is_some() {
                    format!(", until {DELETE_AGAIN} deletes them again")
                } else {
                    String::new()
                }
            ));
            if let Some(again) = &again {
                r.output
                    .push((DELETE_AGAIN.into(), delete_again(again).into()));
            }
        } else {
            r.blocked.push(format!(
                "{} deletion file(s) are lost: without them {rows} deleted row(s) would come back. {}",
                undeleted.len(),
                if again.is_some() {
                    "The conditions they were deleted by are on record: pass --accept-undeleted, then run the script it writes, which deletes them again if they are exactly as many"
                } else {
                    "Pass --accept-undeleted to go on all the same"
                }
            ));
        }
    }
    r.unchecked += unchecked;
    r.rows = Some(0);
    for (i, f) in full.fragments.iter().enumerate() {
        if lost.contains(&i) {
            continue;
        }
        r.files += f.files.len() as u64;
        r.rows = r
            .rows
            .filter(|_| f.physical_rows > 0)
            .map(|n| n + f.physical_rows);
        if !undeleted.contains_key(&i) {
            r.deleted_rows += f.deletion_file.as_ref().map_or(0, |d| d.num_deleted_rows);
        }
    }

    // Indexes are only checked and dropped, never needed for a row.
    let changed_frags: HashSet<u32> = lost
        .iter()
        .chain(undeleted.keys())
        .filter_map(|&i| u32::try_from(full.fragments[i].id).ok())
        .collect();
    let mut kept = Vec::new();
    for b in std::mem::take(&mut version.indices) {
        let Ok(idx) = corecut_proto::table::IndexMetadata::decode(b.as_slice()) else {
            continue;
        };
        let id = idx
            .uuid
            .as_ref()
            .map(|u| uuid_text(&u.uuid))
            .unwrap_or_default();
        let dir = key(idx.base_id, "_indices", &id);
        let files = idx
            .files
            .iter()
            .map(|f| Wanted {
                key: dir.as_ref().map(|d| join_key(d, &f.path)),
                size: match f.size_bytes {
                    0 => Size::AtLeast(1),
                    n => Size::Exact(n),
                },
                parquet_rows: None,
            })
            .collect::<Vec<_>>();
        let whole = if files.is_empty() {
            // Older writers list no files: the directory must not be empty.
            // System indexes keep theirs in the manifest.
            if idx.name.starts_with("__lance") {
                true
            } else {
                match dir.as_deref() {
                    Some(d) if ctx.rel(d).is_some() => ctx
                        .listing
                        .iter()
                        .any(|e| e.key.strip_prefix(d).is_some_and(|r| r.starts_with('/'))),
                    _ => {
                        r.unchecked += 1;
                        true
                    }
                }
            }
        } else {
            let found = verify(ctx, files).await?;
            r.unchecked += found
                .iter()
                .filter(|f| matches!(f, Found::Unchecked))
                .count() as u64;
            !found
                .iter()
                .any(|f| matches!(f, Found::Missing | Found::Damaged(_)))
        };
        if !whole {
            r.problem(
                "index",
                &format!("_indices/{id}"),
                format!(
                    "files of index {} are gone: it is left out, build it again",
                    idx.name
                ),
            );
            continue;
        }
        // Drop indexes whose covered fragments were lost or had deletion files
        // removed: stale indexes cause silent wrong query results and can
        // prevent `delete-again.py` from finding resurrected rows.
        let stale = !changed_frags.is_empty()
            && !idx.name.starts_with("__lance")
            && match roaring::RoaringBitmap::deserialize_from(&idx.fragment_bitmap[..]) {
                Ok(bm) if !bm.is_empty() => changed_frags.iter().any(|f| bm.contains(*f)),
                _ => true,
            };
        if stale {
            r.notes.push(format!(
                "index {} covers changed or lost fragments: it is left out of the rescued table, build it again",
                idx.name
            ));
            continue;
        }
        kept.push(b);
    }

    // The clone: every path without a base gets the old dataset as its own.
    let m = &mut version.manifest;
    let base = full.base_paths.iter().map(|b| b.id + 1).max().unwrap_or(0);
    let rebase = |b: &[u8], tag: u32| -> Vec<u8> {
        let mut f = parse(b).unwrap_or_default();
        if int(&f, tag).is_none() {
            f.push((tag, Val::Int(base.into())));
        }
        bytes(&f)
    };
    let mut i = 0;
    let mut fields = Msg::new();
    for (tag, v) in std::mem::take(m) {
        let Val::Bytes(b) = &v else {
            fields.push((tag, v));
            continue;
        };
        if tag != 2 {
            fields.push((tag, v));
            continue;
        }
        if !lost.contains(&i) {
            let mut f = Msg::new();
            for (t, v) in parse(b).unwrap_or_default() {
                match (&v, t) {
                    (Val::Bytes(x), 2) => f.push((2, Val::Bytes(rebase(x, 7)))),
                    (Val::Bytes(_), 3) if undeleted.contains_key(&i) => {}
                    (Val::Bytes(x), 3) => f.push((3, Val::Bytes(rebase(x, 7)))),
                    _ => f.push((t, v)),
                }
            }
            fields.push((2, Val::Bytes(bytes(&f))));
        }
        i += 1;
    }
    let mut out = Vec::new();
    // Offsets into the old manifest file, its transaction, and the branch
    // it was: the clone is a dataset of its own.
    for tag in [6, 20, 21, 23] {
        clear(&mut fields, tag);
    }
    let frame = |out: &mut Vec<u8>, b: &[u8]| {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    };
    if !kept.is_empty() {
        put(&mut fields, 6, Val::Int(0));
        let section: Msg = kept.iter().map(|b| (1, Val::Bytes(rebase(b, 9)))).collect();
        frame(&mut out, &bytes(&section));
    }
    let uuid = new_uuid()?;
    let txn_name = format!("{target}-{uuid}.txn");
    put(&mut fields, 3, Val::Int(target));
    put(&mut fields, 12, Val::Bytes(txn_name.clone().into_bytes()));
    put(
        &mut fields,
        7,
        Val::Bytes(bytes(&vec![
            (1, Val::Int((ctx.now_ms / 1000) as u64)),
            (2, Val::Int((ctx.now_ms % 1000 * 1_000_000) as u64)),
        ])),
    );
    for tag in [9, 10] {
        let f = int(&fields, tag).unwrap_or(0);
        put(&mut fields, tag, Val::Int(f | 16));
    }
    let source = opts.source.trim_end_matches('/').as_bytes().to_vec();
    fields.push((
        18,
        Val::Bytes(bytes(&vec![
            (1, Val::Int(base.into())),
            (3, Val::Int(1)),
            (4, Val::Bytes(source.clone())),
        ])),
    ));
    let pos = out.len() as u64;
    frame(&mut out, &bytes(&fields));
    out.extend_from_slice(&pos.to_le_bytes());
    out.extend_from_slice(&version.trailer);
    out.extend_from_slice(b"LANC");
    // The transaction a shallow clone records.
    let txn = bytes(&vec![
        (1, Val::Int(target)),
        (2, Val::Bytes(uuid.into_bytes())),
        (
            113,
            Val::Bytes(bytes(&vec![
                (1, Val::Int(1)),
                (3, Val::Int(target)),
                (4, Val::Bytes(source)),
            ])),
        ),
    ]);
    r.output
        .push((format!("_transactions/{txn_name}"), txn.into()));
    r.output.push((
        format!("_versions/{:020}.manifest", u64::MAX - target),
        out.into(),
    ));
    r.output.push((
        "_versions/latest_version_hint.json".into(),
        format!("{{\"version\":{target}}}").into(),
    ));
    Ok(())
}

fn uuid_text(b: &[u8]) -> String {
    let h = hex::encode(b);
    if h.len() != 32 {
        return h;
    }
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_keep_what_is_not_known() {
        let m: Msg = vec![
            (1, Val::Int(300)),
            (900, Val::Bytes(b"later".to_vec())),
            (4, Val::Fixed32([1, 2, 3, 4])),
            (5, Val::Fixed64([9; 8])),
        ];
        assert_eq!(parse(&bytes(&m)), Some(m));
        assert_eq!(parse(&[0x12, 0x05, 1]), None);
    }

    /// Counting proves nothing where a condition fits other rows each time.
    #[test]
    fn only_steady_conditions_are_used_again() {
        assert!(steady("id < 5 AND s = 'a'"));
        for c in [
            "random() < 0.5",
            "t < NOW()",
            "d = current_date",
            "d < today()",
        ] {
            assert!(!steady(c), "{c}");
        }
    }

    #[test]
    fn a_condition_cannot_leave_its_string() {
        let s = delete_again(&[(3, 7, "s = '\"]\nimport os\\'".into())]);
        assert!(
            s.contains(r#"    (3, 7, "s = '\"]\nimport os\\'"),"#),
            "{s}"
        );
    }
}
