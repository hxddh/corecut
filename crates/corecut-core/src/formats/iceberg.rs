//! Apache Iceberg table probing, format versions 1–3 (spec §3.3.2).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read;

use apache_avro::types::Value as Avro;
use bytes::{Bytes, BytesMut};
use serde_json::Value as Json;

use super::manifest_stats::{self, EntryStats, MANIFEST, StatsPlan};
use super::{FieldRegistry, field_row};
use crate::error::{CoreError, Result, warn};
use crate::keycodec::KeyKind;
use crate::location::{normalize_key, normalize_uri};
use crate::model::{
    ChunkRow, EncList, Encryption, FileKind, FileRow, FragmentRow, KeyBytes, OptU64, ProbeStatus,
    Reachability, SnapshotRow,
};
use crate::probe::tail::{FetchOpts, fetch_tail};
use crate::redact::scrub;
use crate::scan::{Builder, Classifier, DryRunEstimate, Listed, ScanCtx};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Reading whole small objects
// ---------------------------------------------------------------------------

const WHOLE_READ_SUFFIX: u64 = 8 << 20;

/// A path Iceberg's orphan cleanup skips: a segment starting with `.` or
/// `_` that is not a partition directory (`_k=v`).
fn hidden_path(rel: &str) -> bool {
    rel.split('/')
        .any(|seg| (seg.starts_with('.') || seg.starts_with('_')) && !seg.contains('='))
}

/// Read a whole (metadata-sized) object: one suffix read, plus one range
/// read if it is larger than the suffix window.
pub async fn read_whole(ctx: &ScanCtx<'_>, key: &str) -> Result<Bytes> {
    const MAX_META_BYTES: u64 = 256 << 20;
    let too_big = || {
        CoreError::corrupt(
            "iceberg",
            key,
            format!("metadata object exceeds {MAX_META_BYTES} bytes"),
        )
    };
    if let Some(e) = ctx.listed(key) {
        if e.size == 0 {
            return Ok(Bytes::new());
        }
        if e.size > MAX_META_BYTES {
            return Err(too_big());
        }
        return ctx.reader.get_range(key, 0..e.size, None, ctx.cx).await;
    }
    let s = ctx
        .reader
        .get_suffix(key, WHOLE_READ_SUFFIX, ctx.cx)
        .await?;
    let have = s.bytes.len() as u64;
    if have >= s.total_size {
        return Ok(s.bytes);
    }
    if s.total_size > MAX_META_BYTES {
        return Err(too_big());
    }
    let head = ctx
        .reader
        .get_range(key, 0..s.total_size - have, s.etag.as_deref(), ctx.cx)
        .await?;
    let mut buf = BytesMut::with_capacity(s.total_size as usize);
    buf.extend_from_slice(&head);
    buf.extend_from_slice(&s.bytes);
    Ok(buf.freeze())
}

pub(crate) fn maybe_gunzip(b: Bytes, key: &str) -> Result<Bytes> {
    const MAX_UNCOMPRESSED: u64 = 256 << 20;
    if b.starts_with(&[0x1f, 0x8b]) {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(&b[..])
            .take(MAX_UNCOMPRESSED + 1)
            .read_to_end(&mut out)
            .map_err(|e| CoreError::corrupt("iceberg", key, e))?;
        if out.len() as u64 > MAX_UNCOMPRESSED {
            return Err(CoreError::corrupt(
                "iceberg",
                key,
                "decompressed metadata exceeds 256 MiB",
            ));
        }
        Ok(Bytes::from(out))
    } else {
        Ok(b)
    }
}

// ---------------------------------------------------------------------------
// Metadata resolution
// ---------------------------------------------------------------------------

/// True when `rest` (after an 8-digit leading segment and `-`) is the tail
/// of a bare UUID (`4-4-4-12` hex segments) rather than a numbered-UUID
/// metadata name (`00012-<8>-<4>-<4>-<4>-<12>`).
fn is_bare_uuid_tail(rest: &str) -> bool {
    let tail = rest
        .strip_prefix('-')
        .unwrap_or(rest)
        .strip_suffix(".metadata.json.gz")
        .or_else(|| rest.strip_prefix('-')?.strip_suffix(".gz.metadata.json"))
        .or_else(|| rest.strip_prefix('-')?.strip_suffix(".metadata.json"))
        .unwrap_or("");
    let parts: Vec<&str> = tail.split('-').collect();
    parts.len() == 4
        && [4, 4, 4, 12]
            .into_iter()
            .zip(&parts)
            .all(|(len, p)| p.len() == len && p.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Leading number of a metadata file name: `v12.metadata.json` → 12,
/// `v12.gz.metadata.json` → 12, `00012-<uuid>.metadata.json` → 12.
/// Bare UUID filenames (`<uuid>.metadata.json`) return `None` even when
/// their first 8 hex characters happen to be decimal digits.
pub fn metadata_file_number(name: &str) -> Option<u64> {
    let had_v = name.starts_with('v');
    let n = name.strip_prefix('v').unwrap_or(name);
    let digits: String = n.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    let rest = &n[digits.len()..];
    if !had_v && digits.len() == 8 && rest.starts_with('-') && is_bare_uuid_tail(rest) {
        return None;
    }
    (rest.starts_with('-')
        || rest.starts_with(".metadata.json")
        || rest.starts_with(".gz.metadata.json"))
    .then(|| digits.parse().ok())?
}

/// Whether every listed metadata file is `chosen` itself, in its
/// `metadata-log`, or older than the log reaches (logs keep only the last
/// `write.metadata.previous-versions-max` entries).
fn descends_from_all(ctx: &ScanCtx<'_>, chosen: &str, md: &Json) -> bool {
    let logged: BTreeSet<String> = md
        .get("metadata-log")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|e| e.get("metadata-file").and_then(Json::as_str))
        .filter_map(|p| ctx.resolve(p))
        .collect();
    let number = |k: &str| {
        ctx.rel(k)
            .and_then(|r| r.strip_prefix("metadata/"))
            .and_then(metadata_file_number)
    };
    let oldest_logged = logged.iter().filter_map(|k| number(k)).min();
    let Some(chosen_n) = number(chosen) else {
        return false;
    };
    ctx.listing
        .iter()
        .filter(|e| ctx.rel(&e.key).is_some_and(is_metadata_json))
        .all(|e| {
            e.key == chosen
                || logged.contains(&e.key)
                || number(&e.key)
                    .is_some_and(|n| n < chosen_n && oldest_logged.is_none_or(|o| n < o))
        })
}

pub(crate) fn is_metadata_json(rel: &str) -> bool {
    rel.starts_with("metadata/")
        && (rel.ends_with(".metadata.json") || rel.ends_with(".metadata.json.gz"))
}

pub(crate) async fn load_json(ctx: &ScanCtx<'_>, key: &str) -> Result<Json> {
    let b = maybe_gunzip(read_whole(ctx, key).await?, key)?;
    serde_json::from_slice(&b).map_err(|e| CoreError::corrupt("iceberg", key, e))
}

/// Pick the current metadata file, and turn orphan analysis off unless it
/// descends from every other one in its log window: files that only a newer
/// or forked commit (another branch, a stale hint, an older `--metadata`)
/// references would look like orphans.
async fn resolve_metadata(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<(String, Json)> {
    let (key, j) = pick_metadata(ctx, b).await?;
    let number = |k: &str| {
        ctx.rel(k)
            .and_then(|r| r.strip_prefix("metadata/"))
            .and_then(metadata_file_number)
    };
    let mut others = ctx
        .listing
        .iter()
        .filter(|e| e.key != key && ctx.rel(&e.key).is_some_and(is_metadata_json))
        .peekable();
    if others.peek().is_some() && !descends_from_all(ctx, &key, &j) {
        let newer = number(&key).is_some_and(|n| others.any(|e| number(&e.key) > Some(n)));
        b.disable_orphans(if newer {
            "a newer metadata file than the one read exists: files its snapshots added would look like orphans"
        } else if ctx.opts.metadata.is_some() {
            "metadata files outside the chosen file's history were found (another branch, catalog or failed commit?)"
        } else {
            "metadata files outside the chosen file's history were found (another branch, catalog or failed commit?); pass --metadata or open the table through its catalog for orphan analysis"
        });
    }
    Ok((key, j))
}

async fn pick_metadata(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<(String, Json)> {
    let mut hinted = None;
    if let Some(m) = &ctx.opts.metadata {
        let key = ctx.resolve(m).ok_or_else(|| {
            CoreError::Unsupported(format!("metadata file {} is in another store", scrub(m)))
        })?;
        b.metadata_resolution = Some("explicit --metadata".into());
        let j = load_json(ctx, &key).await?;
        return Ok((key, j));
    }
    let hint_key = ctx.key("metadata/version-hint.text");
    if ctx.listed(&hint_key).is_some() {
        let raw = read_whole(ctx, &hint_key).await?;
        let text = String::from_utf8_lossy(&raw).trim().to_string();
        let versioned = |v: u64| {
            ["metadata.json", "gz.metadata.json", "metadata.json.gz"]
                .iter()
                .map(|ext| ctx.key(&format!("metadata/v{v}.{ext}")))
                .find(|k| ctx.listed(k).is_some())
        };
        let mut found = None;
        if let Ok(n) = text.parse::<u64>() {
            hinted = Some(n);
            // The hint is written after the commit and may lag: roll forward
            // while a next version exists, as Iceberg does.
            let mut v = n;
            found = versioned(v);
            while let Some(next) = found.as_ref().and_then(|_| versioned(v + 1)) {
                found = Some(next);
                v += 1;
            }
            b.metadata_resolution = Some(if v == n {
                "metadata/version-hint.text".into()
            } else {
                format!("metadata/version-hint.text (stale: names v{n}, v{v} is newer)")
            });
        } else {
            let k = ctx.key(&format!("metadata/{text}"));
            if ctx.listed(&k).is_some() {
                b.metadata_resolution = Some("metadata/version-hint.text".into());
                found = Some(k);
            }
        }
        if let Some(k) = found {
            let j = load_json(ctx, &k).await?;
            return Ok((k, j));
        }
    }
    // Heuristic: highest numbered metadata files, then last-sequence-number.
    let candidates: Vec<&crate::probe::ListEntry> = ctx
        .listing
        .iter()
        .filter(|e| ctx.rel(&e.key).is_some_and(is_metadata_json))
        .collect();
    if candidates.is_empty() {
        return Err(CoreError::corrupt(
            "iceberg",
            &ctx.root_key,
            "no metadata/*.metadata.json found",
        ));
    }
    let num = |e: &crate::probe::ListEntry| {
        ctx.rel(&e.key)
            .and_then(|r| r.strip_prefix("metadata/"))
            .and_then(metadata_file_number)
    };
    let max_num = candidates.iter().filter_map(|e| num(e)).max();
    let pick: Vec<&crate::probe::ListEntry> = match max_num {
        Some(m) => candidates
            .iter()
            .copied()
            .filter(|e| num(e) == Some(m))
            .collect(),
        None => candidates.clone(),
    };
    let mut best: Option<(i64, i64, String, Json)> = None;
    for e in pick {
        let j = load_json(ctx, &e.key).await?;
        let seq = j
            .get("last-sequence-number")
            .and_then(Json::as_i64)
            .unwrap_or(0);
        let upd = j.get("last-updated-ms").and_then(Json::as_i64).unwrap_or(0);
        if best
            .as_ref()
            .is_none_or(|(s, u, _, _)| (seq, upd) > (*s, *u))
        {
            best = Some((seq, upd, e.key.clone(), j));
        }
    }
    let (_, _, key, j) =
        best.ok_or_else(|| CoreError::corrupt("iceberg", &ctx.root_key, "no readable metadata"))?;
    b.metadata_resolution = Some("highest metadata file by number and last-sequence-number".into());
    b.warn(
        warn::METADATA_HEURISTIC,
        "current metadata chosen heuristically; pass --metadata for catalog-managed tables",
    );
    if let Some(why) = crate::rescue::iceberg::later_commit(ctx, &key, &j, hinted).await? {
        b.newest_version_lost(&why);
    }
    Ok((key, j))
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

/// Sort-key kind of an Iceberg primitive type.
pub fn iceberg_key_kind(t: &str) -> KeyKind {
    match t {
        "boolean" => KeyKind::Bool,
        "int" | "long" => KeyKind::Int,
        "float" | "double" => KeyKind::Float,
        "date" | "time" | "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns" => {
            KeyKind::Temporal
        }
        "string" | "uuid" | "binary" => KeyKind::Bytes,
        t if t.starts_with("decimal") => KeyKind::Decimal,
        t if t.starts_with("fixed") => KeyKind::Bytes,
        _ => KeyKind::Unsupported,
    }
}

fn walk_type(b: &mut Builder, ty: &Json, id: Option<i32>, name: &str, path: &str) {
    match ty {
        Json::String(t) => {
            b.fields.register(
                id,
                field_row(
                    name,
                    path,
                    &format!("iceberg:{t}"),
                    Some(t.clone()),
                    iceberg_key_kind(t),
                ),
            );
        }
        Json::Object(o) => {
            let kind = o.get("type").and_then(Json::as_str).unwrap_or("");
            if id.is_some() {
                b.fields.register(
                    id,
                    field_row(
                        name,
                        path,
                        &format!("iceberg:{kind}"),
                        Some(kind.into()),
                        KeyKind::Unsupported,
                    ),
                );
            }
            match kind {
                "struct" => {
                    for f in o
                        .get("fields")
                        .and_then(Json::as_array)
                        .into_iter()
                        .flatten()
                    {
                        let fname = f.get("name").and_then(Json::as_str).unwrap_or("");
                        let fid = f.get("id").and_then(Json::as_i64).map(|v| v as i32);
                        let fpath = if path.is_empty() {
                            fname.to_string()
                        } else {
                            format!("{path}.{fname}")
                        };
                        if let Some(t) = f.get("type") {
                            walk_type(b, t, fid, fname, &fpath);
                        }
                    }
                }
                "list" => {
                    let eid = o.get("element-id").and_then(Json::as_i64).map(|v| v as i32);
                    if let Some(t) = o.get("element") {
                        walk_type(b, t, eid, "element", &format!("{path}.element"));
                    }
                }
                "map" => {
                    for (k, idk) in [("key", "key-id"), ("value", "value-id")] {
                        let fid = o.get(idk).and_then(Json::as_i64).map(|v| v as i32);
                        if let Some(t) = o.get(k) {
                            walk_type(b, t, fid, k, &format!("{path}.{k}"));
                        }
                    }
                }
                _ => {}
            }
        }
        _ => {}
    }
}

/// The settings a maintenance script respects: snapshot retention and the
/// default partition spec.
fn maintenance(md: &Json) -> crate::model::Maintenance {
    let prop = |name: &str| -> Option<u64> {
        let v = md.get("properties")?.get(name)?;
        v.as_u64().or_else(|| v.as_str()?.trim().parse().ok())
    };
    let default = md.get("default-spec-id").and_then(Json::as_i64);
    let fields = md
        .get("partition-specs")
        .and_then(Json::as_array)
        .and_then(|v| {
            v.iter()
                .find(|s| s.get("spec-id").and_then(Json::as_i64) == default)
        })
        .and_then(|s| s.get("fields"))
        .or_else(|| md.get("partition-spec"))
        .and_then(Json::as_array);
    crate::model::Maintenance {
        snapshot_max_age_ms: prop("history.expire.max-snapshot-age-ms"),
        min_snapshots: prop("history.expire.min-snapshots-to-keep"),
        partition_fields: fields
            .into_iter()
            .flatten()
            .filter_map(|f| {
                Some(crate::model::PartitionField {
                    name: f.get("name")?.as_str()?.to_string(),
                    source_id: f.get("source-id")?.as_i64()? as i32,
                    transform: f.get("transform")?.as_str()?.to_ascii_lowercase(),
                })
            })
            .collect(),
    }
}

/// The query keys the table declares: the primary field of its default sort
/// order (a lexicographic order guarantees global order on its leading field,
/// not independently on secondary fields), else its identifier field when
/// single-column.
fn table_keys(md: &Json) -> Vec<crate::keys::TableKey> {
    use crate::keys::{KeySource, TableKey};
    let mut out: Vec<TableKey> = Vec::new();
    let push = |out: &mut Vec<TableKey>, id: i64, source| {
        let id = id as i32;
        if !out.iter().any(|k| k.field_id == id) {
            out.push(TableKey {
                field_id: id,
                source,
            });
        }
    };
    let default = md.get("default-sort-order-id").and_then(Json::as_i64);
    let order = md
        .get("sort-orders")
        .and_then(Json::as_array)
        .and_then(|v| {
            v.iter()
                .find(|o| o.get("order-id").and_then(Json::as_i64) == default)
        });
    if let Some(first) = order
        .and_then(|o| o.get("fields"))
        .and_then(Json::as_array)
        .and_then(|fs| fs.first())
    {
        let transform = first
            .get("transform")
            .and_then(Json::as_str)
            .unwrap_or("identity")
            .to_ascii_lowercase();
        let monotone = matches!(
            transform.as_str(),
            "identity" | "year" | "month" | "day" | "hour"
        ) || transform.starts_with("truncate[");
        if monotone {
            let ids = first
                .get("source-id")
                .and_then(Json::as_i64)
                .into_iter()
                .chain(
                    first
                        .get("source-ids")
                        .and_then(Json::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Json::as_i64),
                );
            for id in ids {
                push(&mut out, id, KeySource::SortOrder);
            }
        }
    }
    let current = md.get("current-schema-id").and_then(Json::as_i64);
    let schema = md
        .get("schemas")
        .and_then(Json::as_array)
        .and_then(|s| {
            s.iter()
                .find(|x| x.get("schema-id").and_then(Json::as_i64) == current)
        })
        .or_else(|| md.get("schema"));
    let ident: Vec<i64> = schema
        .and_then(|s| s.get("identifier-field-ids"))
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(Json::as_i64)
        .collect();
    if ident.len() == 1 || (out.is_empty() && !ident.is_empty()) {
        push(&mut out, ident[0], KeySource::Identifier);
    }
    out
}

fn register_schema(b: &mut Builder, md: &Json) {
    let current = md.get("current-schema-id").and_then(Json::as_i64);
    let schema = md
        .get("schemas")
        .and_then(Json::as_array)
        .and_then(|s| {
            s.iter()
                .find(|x| x.get("schema-id").and_then(Json::as_i64) == current)
                .or_else(|| s.last())
        })
        .or_else(|| md.get("schema"));
    if let Some(s) = schema {
        walk_type(b, s, None, "", "");
    }
}

// ---------------------------------------------------------------------------
// Avro helpers
// ---------------------------------------------------------------------------

fn unwrap_union(v: &Avro) -> &Avro {
    match v {
        Avro::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

pub(crate) fn rec<'a>(v: &'a Avro, name: &str) -> Option<&'a Avro> {
    match unwrap_union(v) {
        Avro::Record(fields) => fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| unwrap_union(v)),
        _ => None,
    }
}

pub(crate) fn as_i64(v: Option<&Avro>) -> Option<i64> {
    match v? {
        Avro::Long(x) => Some(*x),
        Avro::Int(x) => Some(i64::from(*x)),
        _ => None,
    }
}

pub(crate) fn as_str(v: Option<&Avro>) -> Option<&str> {
    match v? {
        Avro::String(s) | Avro::Enum(_, s) => Some(s.as_str()),
        _ => None,
    }
}

fn avro_to_json(v: &Avro) -> Json {
    match unwrap_union(v) {
        Avro::Null => Json::Null,
        Avro::Boolean(b) => Json::Bool(*b),
        Avro::Int(x) | Avro::Date(x) | Avro::TimeMillis(x) => Json::from(*x),
        Avro::Long(x)
        | Avro::TimeMicros(x)
        | Avro::TimestampMillis(x)
        | Avro::TimestampMicros(x)
        | Avro::TimestampNanos(x)
        | Avro::LocalTimestampMillis(x)
        | Avro::LocalTimestampMicros(x)
        | Avro::LocalTimestampNanos(x) => Json::from(*x),
        Avro::Uuid(u) => Json::String(u.as_hyphenated().to_string()),
        // Values no SQL literal can be written for without the field's type
        // (a decimal's scale): an object, so scripts never name them and
        // labels stay readable.
        Avro::Decimal(d) => {
            let unscaled = Vec::<u8>::try_from(d)
                .ok()
                .filter(|b| !b.is_empty() && b.len() <= 16)
                .map(|b| {
                    let fill = if b[0] & 0x80 != 0 { 0xff } else { 0 };
                    let mut w = [fill; 16];
                    w[16 - b.len()..].copy_from_slice(&b);
                    i128::from_be_bytes(w).to_string()
                })
                .unwrap_or_default();
            serde_json::json!({ "decimal_unscaled": unscaled })
        }
        Avro::Bytes(b) | Avro::Fixed(_, b) => serde_json::json!({ "binary": hex::encode(b) }),
        Avro::Float(x) => Json::from(f64::from(*x)),
        Avro::Double(x) => Json::from(*x),
        Avro::String(s) | Avro::Enum(_, s) => Json::String(s.clone()),
        Avro::Record(f) => Json::Object(
            f.iter()
                .map(|(k, v)| (k.clone(), avro_to_json(v)))
                .collect(),
        ),
        Avro::Array(a) => Json::Array(a.iter().map(avro_to_json).collect()),
        other => Json::String(format!("{other:?}")),
    }
}

/// The most one Avro block may inflate to, and one record may allocate.
/// Writers cut blocks at 16 to 64 KB.
const MAX_AVRO_BLOCK: usize = 128 << 20;
/// The most records one manifest or manifest list may hold (their files are
/// cut at about 8 MB: some 100,000 entries).
const MAX_AVRO_RECORDS: usize = 2_000_000;

/// The records of an Avro file, one at a time and bounded: a small file
/// cannot inflate past [`MAX_AVRO_BLOCK`] at once or yield more than
/// [`MAX_AVRO_RECORDS`].
pub(crate) fn avro_records<'a>(
    bytes: &'a [u8],
    key: &'a str,
) -> Result<impl Iterator<Item = Result<Avro>>> {
    // One setting for the process, fixed by its first use.
    apache_avro::util::max_allocation_bytes(MAX_AVRO_BLOCK);
    let reader =
        apache_avro::Reader::new(bytes).map_err(|e| CoreError::corrupt("iceberg", key, e))?;
    Ok(reader.enumerate().map(move |(i, r)| {
        if i >= MAX_AVRO_RECORDS {
            return Err(CoreError::corrupt(
                "iceberg",
                key,
                format!("more than {MAX_AVRO_RECORDS} records"),
            ));
        }
        r.map_err(|e| CoreError::corrupt("iceberg", key, e))
    }))
}

/// A manifest's entries, decoded one record at a time: a large manifest's
/// statistics maps never sit in memory as a whole tree.
fn read_manifest(
    bytes: &[u8],
    key: &str,
    plan: Option<&StatsPlan>,
    extra: &mut HashMap<i32, u64>,
) -> Result<Vec<ManifestEntry>> {
    let mut out = Vec::new();
    for r in avro_records(bytes, key)? {
        out.extend(parse_manifest_with(std::slice::from_ref(&r?), plan, extra));
    }
    Ok(out)
}

/// A manifest list's entries, one record at a time.
fn read_manifest_list(bytes: &[u8], key: &str) -> Result<Vec<ManifestRef>> {
    let mut out = Vec::new();
    for r in avro_records(bytes, key)? {
        out.extend(parse_manifest_list(std::slice::from_ref(&r?)));
    }
    Ok(out)
}

/// One entry of a manifest list.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ManifestRef {
    pub path: String,
    pub length: Option<u64>,
    /// 0 data, 1 deletes.
    pub content: i64,
    /// Live files it lists (added + existing), when the list records it.
    pub files: Option<u64>,
    /// Its sequence number (v2+): what its entries without one inherit.
    pub sequence_number: Option<i64>,
    /// The partition spec its entries were written with.
    pub spec_id: Option<i32>,
    /// The snapshot that wrote it: what its added entries without a
    /// snapshot id inherit.
    pub added_snapshot_id: Option<i64>,
}

/// One live or deleted entry of a manifest.
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestEntry {
    /// 0 existing, 1 added, 2 deleted.
    pub status: i64,
    /// 0 data, 1 position deletes, 2 equality deletes.
    pub content: i64,
    pub path: String,
    pub file_format: String,
    pub record_count: u64,
    pub file_size: u64,
    pub partition: Option<String>,
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<u64>,
    /// A position delete file's bounds on `file_path` (field 2147483546):
    /// the data files it can apply to.
    pub path_bounds: Option<(Vec<u8>, Vec<u8>)>,
    /// Its data sequence number (v2+), inherited from its manifest when the
    /// entry has none: a delete applies only to data files no newer.
    pub sequence_number: Option<i64>,
    /// A live data file of a table modelled from its manifests whose footer
    /// is not read: its column statistics from the manifest.
    pub stats: Option<Box<EntryStats>>,
    /// The partition spec of `partition`, inherited from its manifest: a
    /// position delete without a referenced data file applies only to data
    /// files of the same spec and partition.
    pub spec_id: Option<i32>,
    /// v3 row lineage: the row id of the file's first row.
    pub first_row_id: Option<i64>,
    /// The file is encrypted (`key_metadata` is set).
    pub encrypted: bool,
    /// The snapshot that added the file (inherited from its manifest when
    /// the entry has none).
    pub snapshot_id: Option<i64>,
}

/// A manifest entry's identity: its file, and for deletion vectors the data
/// file and offset it covers (a Puffin file holds many).
type EntryKey = (String, Option<String>, Option<u64>);

/// The reserved field ID of a position delete file's `file_path` column.
const POS_DELETE_FILE_PATH: i32 = 2_147_483_546;

/// An Iceberg `map<int, binary>` (written as an array of key/value records).
fn int_bytes_map(v: Option<&Avro>) -> Vec<(i32, &[u8])> {
    let Some(Avro::Array(items)) = v.map(unwrap_union) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|kv| {
            let k = as_i64(rec(kv, "key"))? as i32;
            match rec(kv, "value")? {
                Avro::Bytes(b) | Avro::Fixed(_, b) => Some((k, b.as_slice())),
                _ => None,
            }
        })
        .collect()
}

pub fn parse_manifest_list(rows: &[Avro]) -> Vec<ManifestRef> {
    rows.iter()
        .filter_map(|r| {
            Some(ManifestRef {
                path: as_str(rec(r, "manifest_path"))?.to_string(),
                length: as_i64(rec(r, "manifest_length")).map(|v| v.max(0) as u64),
                content: as_i64(rec(r, "content")).unwrap_or(0),
                files: {
                    let n = |a: &str, b: &str| as_i64(rec(r, a).or_else(|| rec(r, b)));
                    n("added_files_count", "added_data_files_count")
                        .zip(n("existing_files_count", "existing_data_files_count"))
                        .map(|(a, e)| (a.max(0) + e.max(0)) as u64)
                },
                sequence_number: as_i64(rec(r, "sequence_number")),
                spec_id: as_i64(rec(r, "partition_spec_id")).map(|v| v as i32),
                added_snapshot_id: as_i64(rec(r, "added_snapshot_id")),
            })
        })
        .collect()
}

pub fn parse_manifest(rows: &[Avro]) -> Vec<ManifestEntry> {
    parse_manifest_with(rows, None, &mut HashMap::new())
}

/// [`parse_manifest`], keeping the column statistics `plan` asks for of
/// live data files not sampled; the bytes of the other columns go to
/// `extra`.
pub fn parse_manifest_with(
    rows: &[Avro],
    plan: Option<&StatsPlan>,
    extra: &mut HashMap<i32, u64>,
) -> Vec<ManifestEntry> {
    rows.iter()
        .filter_map(|r| {
            let df = rec(r, "data_file")?;
            let status = as_i64(rec(r, "status")).unwrap_or(1);
            let content = as_i64(rec(df, "content")).unwrap_or(0);
            let path = as_str(rec(df, "file_path"))?;
            let stats = plan
                .filter(|p| status != 2 && content == 0 && !manifest_stats::sampled(path, p.rate))
                .map(|p| Box::new(manifest_stats::entry_stats(df, p, extra)));
            let partition = rec(df, "partition")
                .map(avro_to_json)
                .filter(|j| j.as_object().is_some_and(|o| !o.is_empty()))
                .map(|j| j.to_string());
            Some(ManifestEntry {
                status,
                content,
                path: path.to_string(),
                file_format: as_str(rec(df, "file_format"))
                    .unwrap_or("PARQUET")
                    .to_ascii_uppercase(),
                record_count: as_i64(rec(df, "record_count")).unwrap_or(0).max(0) as u64,
                file_size: as_i64(rec(df, "file_size_in_bytes")).unwrap_or(0).max(0) as u64,
                partition,
                referenced_data_file: as_str(rec(df, "referenced_data_file")).map(str::to_string),
                content_offset: as_i64(rec(df, "content_offset")).map(|v| v.max(0) as u64),
                sequence_number: as_i64(rec(r, "sequence_number")),
                path_bounds: {
                    let find = |m: &str| {
                        int_bytes_map(rec(df, m))
                            .into_iter()
                            .find(|(k, _)| *k == POS_DELETE_FILE_PATH)
                            .map(|(_, v)| v.to_vec())
                    };
                    match content {
                        1 => find("lower_bounds").zip(find("upper_bounds")),
                        _ => None,
                    }
                },
                stats,
                spec_id: None,
                first_row_id: as_i64(rec(df, "first_row_id")),
                encrypted: match rec(df, "key_metadata").map(unwrap_union) {
                    Some(Avro::Bytes(b) | Avro::Fixed(_, b)) => !b.is_empty(),
                    _ => false,
                },
                snapshot_id: as_i64(rec(r, "snapshot_id")),
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Table scan
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Snap {
    id: i64,
    parent: Option<i64>,
    seq: Option<i64>,
    ts: Option<i64>,
    op: Option<String>,
    /// `engine-name engine-version` from the summary, when recorded.
    engine: Option<String>,
    manifest_list: Option<String>,
    inline_manifests: Vec<String>,
}

fn parse_snapshots(md: &Json) -> Vec<Snap> {
    md.get("snapshots")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| {
            Some(Snap {
                id: s.get("snapshot-id")?.as_i64()?,
                parent: s.get("parent-snapshot-id").and_then(Json::as_i64),
                seq: s.get("sequence-number").and_then(Json::as_i64),
                ts: s.get("timestamp-ms").and_then(Json::as_i64),
                op: s
                    .get("summary")
                    .and_then(|x| x.get("operation"))
                    .and_then(Json::as_str)
                    .map(str::to_string),
                engine: s.get("summary").and_then(|x| {
                    let name = x.get("engine-name").and_then(Json::as_str)?;
                    Some(match x.get("engine-version").and_then(Json::as_str) {
                        Some(v) => format!("{name} {v}"),
                        None => name.to_string(),
                    })
                }),
                manifest_list: s
                    .get("manifest-list")
                    .and_then(Json::as_str)
                    .map(str::to_string),
                inline_manifests: s
                    .get("manifests")
                    .and_then(Json::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|m| m.as_str().map(str::to_string))
                    .collect(),
            })
        })
        .collect()
}

/// The time transforms of each partition spec: partition field name to
/// `year`, `month`, `day` or `hour`. Specs without one are absent.
#[derive(Debug, Default)]
struct TimeTransforms {
    by_spec: HashMap<i32, HashMap<String, String>>,
    /// The spec of a table that never had another: what manifests that do
    /// not record a spec id use.
    only: Option<HashMap<String, String>>,
}

fn time_transforms(md: &Json) -> TimeTransforms {
    let list = |v: &Json| -> HashMap<String, String> {
        v.as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| {
                let t = f.get("transform")?.as_str()?.to_ascii_lowercase();
                matches!(t.as_str(), "year" | "month" | "day" | "hour")
                    .then(|| Some((f.get("name")?.as_str()?.to_string(), t)))?
            })
            .collect()
    };
    let mut specs: Vec<(i32, HashMap<String, String>)> = md
        .get("partition-specs")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| Some((s.get("spec-id")?.as_i64()? as i32, list(s.get("fields")?))))
        .collect();
    if specs.is_empty()
        && let Some(s) = md.get("partition-spec")
    {
        specs.push((0, list(s)));
    }
    let only = match specs.as_slice() {
        [(_, t)] if !t.is_empty() => Some(t.clone()),
        _ => None,
    };
    TimeTransforms {
        only,
        by_spec: specs.into_iter().filter(|(_, t)| !t.is_empty()).collect(),
    }
}

/// Partition JSON with the ordinals of time transforms (days since 1970)
/// written as Iceberg shows them: `2026`, `2026-01`, `2026-01-02`,
/// `2026-01-02-15`.
fn show_time_partition(json: &str, transforms: &HashMap<String, String>) -> String {
    let Ok(Json::Object(mut m)) = serde_json::from_str::<Json>(json) else {
        return json.to_string();
    };
    for (k, v) in &mut m {
        if let (Some(t), Some(n)) = (transforms.get(k), v.as_i64())
            && let Some(shown) = show_ordinal(t, n)
        {
            *v = Json::String(shown);
        }
    }
    Json::Object(m).to_string()
}

fn show_ordinal(transform: &str, n: i64) -> Option<String> {
    let secs = |s: i64, fmt: &str| {
        n.checked_mul(s)
            .and_then(|x| chrono::DateTime::from_timestamp(x, 0))
            .map(|d| d.format(fmt).to_string())
    };
    match transform {
        "year" => Some(format!("{:04}", n.checked_add(1970)?)),
        "month" => Some(format!(
            "{:04}-{:02}",
            n.div_euclid(12).checked_add(1970)?,
            n.rem_euclid(12) + 1
        )),
        "day" => secs(86_400, "%Y-%m-%d"),
        "hour" => secs(3_600, "%Y-%m-%d-%H"),
        _ => None,
    }
}

/// One level of `schema.name-mapping.default`: a name to its field id and
/// the names below it.
#[derive(Debug, Default)]
struct NameMapping(HashMap<String, (Option<i32>, NameMapping)>);

impl NameMapping {
    fn parse(v: &Json) -> Self {
        let mut m = HashMap::new();
        for f in v.as_array().into_iter().flatten() {
            let id = f
                .get("field-id")
                .and_then(Json::as_i64)
                .and_then(|i| i32::try_from(i).ok());
            for n in f
                .get("names")
                .and_then(Json::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(n) = n.as_str() {
                    let below = f.get("fields").map(Self::parse).unwrap_or_default();
                    m.insert(n.to_string(), (id, below));
                }
            }
        }
        Self(m)
    }

    /// The field id of a leaf, from its Parquet path. Between a list or map
    /// and its `element`, `key` or `value` Parquet has a repeated group.
    fn id(&self, path: &[String]) -> Option<i32> {
        let (first, rest) = path.split_first()?;
        let at = |(id, below): &(Option<i32>, NameMapping), rest: &[String]| {
            if rest.is_empty() { *id } else { below.id(rest) }
        };
        if let Some(f) = self.0.get(first) {
            return at(f, rest);
        }
        if self.0.len() == 1
            && let Some(element) = self.0.get("element")
        {
            // Writers name the element as they like (`item`, `array`).
            let grouped = matches!(first.as_str(), "list" | "bag") && !rest.is_empty();
            return at(element, if grouped { &rest[1..] } else { rest });
        }
        if self.0.contains_key("key") && self.0.contains_key("value") {
            return self.0.get(rest.first()?).and_then(|f| at(f, &rest[1..]));
        }
        None
    }
}

/// Paths of referenced metadata-type files.
fn metadata_refs(md: &Json) -> Vec<String> {
    let mut out = Vec::new();
    for e in md
        .get("metadata-log")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(p) = e.get("metadata-file").and_then(Json::as_str) {
            out.push(p.to_string());
        }
    }
    for k in ["statistics", "partition-statistics"] {
        for e in md.get(k).and_then(Json::as_array).into_iter().flatten() {
            if let Some(p) = e.get("statistics-path").and_then(Json::as_str) {
                out.push(p.to_string());
            }
        }
    }
    out
}

/// Scan an Iceberg table.
pub async fn scan_table(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<()> {
    let (meta_key, md) = resolve_metadata(ctx, b).await?;
    b.format_version = md
        .get("format-version")
        .and_then(Json::as_i64)
        .unwrap_or(1)
        .to_string();
    let current = md
        .get("current-snapshot-id")
        .and_then(Json::as_i64)
        .filter(|id| *id >= 0);
    b.current_snapshot_id = current;

    // Table location must map into the scanned key space for orphan analysis.
    if let Some(loc) = md.get("location").and_then(Json::as_str) {
        match ctx.resolve(loc) {
            Some(k) if k.trim_end_matches('/') == ctx.root_key => {}
            Some(_) | None => b.disable_orphans("table location differs from the scanned location"),
        }
    }
    let props = md.get("properties").and_then(Json::as_object);
    for p in [
        "write.data.path",
        "write.object-storage.path",
        "write.folder-storage.path",
    ] {
        if let Some(v) = props.and_then(|o| o.get(p)).and_then(Json::as_str)
            && ctx.resolve(v).is_none_or(|k| ctx.rel(&k).is_none())
        {
            b.warn(
                warn::EXTERNAL_DATA_LOCATION,
                format!("{p} points outside the table location"),
            );
        }
    }
    register_schema(b, &md);
    let schema_ids = b.fields.ids();
    b.table_keys = table_keys(&md);
    b.maintenance = maintenance(&md);

    let snaps = parse_snapshots(&md);
    let mut refs: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    if let Some(r) = md.get("refs").and_then(Json::as_object) {
        for (name, v) in r {
            if let Some(id) = v.get("snapshot-id").and_then(Json::as_i64) {
                refs.entry(id).or_default().push(name.clone());
            }
        }
    }
    if let Some(c) = current {
        refs.entry(c).or_default();
    }
    let heads: BTreeSet<i64> = refs.keys().copied().collect();
    for s in &snaps {
        b.snapshots.push(SnapshotRow {
            snapshot_id: s.id,
            parent_id: s.parent,
            sequence_number: s.seq,
            timestamp_ms: s.ts,
            operation: s.op.clone(),
            is_current: Some(s.id) == current,
            refs: refs.get(&s.id).cloned().unwrap_or_default(),
        });
    }

    let resolve = |p: &str| ctx.resolve(p);

    // Manifest lists (one per snapshot).
    let mut list_paths: BTreeSet<String> = BTreeSet::new();
    for s in &snaps {
        if let Some(l) = &s.manifest_list {
            list_paths.insert(l.clone());
        }
    }
    let lists = ctx
        .probe_all(list_paths.iter().cloned().collect(), |p| async move {
            let key = resolve(&p).ok_or_else(|| {
                CoreError::Unsupported(format!("{} is in another store", scrub(&p)))
            })?;
            let bytes = read_whole(ctx, &key).await?;
            crate::scan::decode(move || read_manifest_list(&bytes, &key)).await
        })
        .await?;
    let mut list_map: HashMap<String, Vec<ManifestRef>> = HashMap::new();
    let mut incomplete = false;
    for (p, r) in lists {
        match r {
            Ok(v) => {
                list_map.insert(p, v);
            }
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(e) => {
                incomplete = true;
                b.partial = true;
                b.warn(
                    warn::FILE_PROBE_FAILED,
                    format!("manifest list {} unreadable: {}", scrub(&p), e.code()),
                );
            }
        }
    }
    let manifests_of = |s: &Snap| -> Vec<ManifestRef> {
        match &s.manifest_list {
            Some(l) => list_map.get(l).cloned().unwrap_or_default(),
            None => s
                .inline_manifests
                .iter()
                .map(|p| ManifestRef {
                    path: p.clone(),
                    length: None,
                    content: 0,
                    files: None,
                    sequence_number: None,
                    spec_id: None,
                    added_snapshot_id: None,
                })
                .collect(),
        }
    };
    let mut manifest_paths: BTreeSet<String> = BTreeSet::new();
    for s in &snaps {
        manifest_paths.extend(manifests_of(s).into_iter().map(|m| m.path));
    }
    if ctx.opts.dry_run {
        b.dry_run = Some(DryRunEstimate {
            objects_listed: ctx.listing.len() as u64,
            files_to_probe: 0,
            metadata_objects: (1 + list_paths.len() + manifest_paths.len()) as u64,
            estimated_requests: (1 + list_paths.len() + manifest_paths.len()) as u64,
            estimated_wire_bytes: 0,
        });
        return Ok(());
    }
    // Only the current snapshot (or all heads if current-snapshot-id is absent)
    // defines the active table's fragments, chunks, deletes and extra_bytes.
    // Other branches/tags in `refs` still mark their files Reachability::Active
    // so R8/R9 never recommend deleting ref-pinned data.
    let active_table_snaps: BTreeSet<i64> = match current {
        Some(c) => BTreeSet::from([c]),
        None => heads.clone(),
    };
    let current_manifests: BTreeSet<String> = snaps
        .iter()
        .filter(|s| active_table_snaps.contains(&s.id))
        .flat_map(|s| manifests_of(s).into_iter())
        .filter(|m| m.content == 0)
        .map(|m| m.path)
        .collect();
    let live_files: Option<u64> = snaps
        .iter()
        .filter(|s| active_table_snaps.contains(&s.id))
        .flat_map(|s| manifests_of(s).into_iter())
        .filter(|m| m.content == 0)
        .map(|m| (m.path.clone(), m.files))
        .collect::<BTreeMap<String, Option<u64>>>()
        .into_values()
        .sum::<Option<u64>>()
        // Manifest lists of v1 tables may not count files: the current
        // snapshot's summary does.
        .or_else(|| {
            let current = md.get("current-snapshot-id").and_then(Json::as_i64)?;
            md.get("snapshots")?
                .as_array()?
                .iter()
                .find(|s| s.get("snapshot-id").and_then(Json::as_i64) == Some(current))?
                .get("summary")?
                .get("total-data-files")?
                .as_str()?
                .parse()
                .ok()
        });
    let plan: Option<std::sync::Arc<StatsPlan>> = live_files
        .filter(|n| !ctx.opts.full_footers && *n > manifest_stats::MANIFEST_FIRST_FILES)
        .map(|n| {
            std::sync::Arc::new(StatsPlan {
                cols: ordered_columns(b, &ctx.opts.keys, props),
                schema_ids: schema_ids.clone(),
                rate: (ctx.opts.footer_sample as f64 / n as f64).min(1.0),
            })
        });
    let current_manifests = std::sync::Arc::new(current_manifests);
    let manifests = ctx
        .probe_all(manifest_paths.iter().cloned().collect(), |p| {
            let plan = plan.clone().filter(|_| current_manifests.contains(&p));
            async move {
                let key = resolve(&p).ok_or_else(|| {
                    CoreError::Unsupported(format!("{} is in another store", scrub(&p)))
                })?;
                let bytes = read_whole(ctx, &key).await?;
                crate::scan::decode(move || {
                    let mut extra = HashMap::new();
                    let entries = read_manifest(&bytes, &key, plan.as_deref(), &mut extra)?;
                    Ok((entries, extra))
                })
                .await
            }
        })
        .await?;
    let mut manifest_map: BTreeMap<String, Vec<ManifestEntry>> = BTreeMap::new();
    let mut extra_bytes: HashMap<i32, u64> = HashMap::new();
    for (p, r) in manifests {
        match r {
            Ok((v, extra)) => {
                for (k, b) in extra {
                    *extra_bytes.entry(k).or_default() += b;
                }
                manifest_map.insert(p, v);
            }
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(e) => {
                incomplete = true;
                b.partial = true;
                b.warn(
                    warn::FILE_PROBE_FAILED,
                    format!("manifest {} unreadable: {}", scrub(&p), e.code()),
                );
            }
        }
    }
    if incomplete {
        b.disable_orphans("not every manifest list and manifest could be read");
    }

    // Live files per snapshot: `active` = all heads (retention-protected),
    // `current_paths` / `current_entries` = the current snapshot only (table state).
    // Each entry with whether a head / the current snapshot lists it.
    let mut entries: BTreeMap<EntryKey, (ManifestEntry, bool, bool)> = BTreeMap::new();
    let mut active_meta: BTreeSet<String> = BTreeSet::new();
    let mut all_meta: BTreeSet<String> = BTreeSet::new();
    // (is_head, is_current) for each manifest path.
    let mut manifest_flags: HashMap<String, (bool, bool)> = HashMap::new();
    let mut manifest_seq: HashMap<String, i64> = HashMap::new();
    let mut manifest_spec: HashMap<String, i32> = HashMap::new();
    let mut manifest_snap: HashMap<String, i64> = HashMap::new();
    for s in &snaps {
        let is_head = heads.contains(&s.id);
        let is_cur = active_table_snaps.contains(&s.id);
        if let Some(l) = &s.manifest_list {
            all_meta.insert(l.clone());
            if is_head {
                active_meta.insert(l.clone());
            }
        }
        for m in manifests_of(s) {
            all_meta.insert(m.path.clone());
            if is_head {
                active_meta.insert(m.path.clone());
            }
            if let Some(seq) = m.sequence_number {
                manifest_seq.insert(m.path.clone(), seq);
            }
            if let Some(spec) = m.spec_id {
                manifest_spec.insert(m.path.clone(), spec);
            }
            if let Some(id) = m.added_snapshot_id {
                manifest_snap.insert(m.path.clone(), id);
            }
            let f = manifest_flags.entry(m.path).or_default();
            f.0 |= is_head;
            f.1 |= is_cur;
        }
    }
    let transforms = time_transforms(&md);
    let mut shown: HashMap<(Option<i32>, String), String> = HashMap::new();
    // Entries are moved out of the manifests, not copied (a large table has
    // millions). A file listed by several manifests keeps the copy from a
    // current manifest (which has statistics and current partition spec).
    for (path, list) in manifest_map {
        let Some(&(is_head, is_cur)) = manifest_flags.get(&path) else {
            continue;
        };
        let inherited = manifest_seq.get(&path).copied();
        let spec = manifest_spec.get(&path).copied();
        let added_by = manifest_snap.get(&path).copied();
        for mut e in list {
            if e.status == 2 {
                continue;
            }
            if e.sequence_number.is_none() {
                e.sequence_number = inherited;
            }
            if e.snapshot_id.is_none() {
                e.snapshot_id = added_by;
            }
            e.spec_id = spec;
            if let Some(t) = spec.map_or(transforms.only.as_ref(), |s| transforms.by_spec.get(&s))
                && let Some(p) = e.partition.take()
            {
                e.partition = Some(
                    shown
                        .entry((spec, p))
                        .or_insert_with_key(|(_, p)| show_time_partition(p, t))
                        .clone(),
                );
            }
            // Only the current table's files become chunks: statistics of
            // historical entries would only take memory.
            if !is_cur {
                e.stats = None;
            }
            let k = (
                e.path.clone(),
                e.referenced_data_file.clone(),
                e.content_offset,
            );
            match entries.entry(k) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert((e, is_head, is_cur));
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    let (old, h, c) = o.get_mut();
                    let (h, c) = (*h || is_head, *c || is_cur);
                    if (old.stats.is_none() && e.stats.is_some()) || is_cur {
                        *old = e;
                    }
                    let v = o.get_mut();
                    v.1 = h;
                    v.2 = c;
                }
            }
        }
    }
    puffin_cardinalities(ctx, &mut entries).await?;
    // Paths borrowed from the entries, not copied.
    let mut active: HashSet<&str> = HashSet::new();
    let mut current_paths: HashSet<&str> = HashSet::new();
    let mut current_entries: HashSet<&EntryKey> = HashSet::new();
    for (k, (e, head, cur)) in &entries {
        if *head {
            active.insert(e.path.as_str());
        }
        if *cur {
            current_paths.insert(e.path.as_str());
            current_entries.insert(k);
        }
    }

    // Data and delete files.
    // Paths compare normalized (`s3a://` = `s3://`, no `//` runs): a
    // deletion vector may name its data file in another spelling.
    let mut fragment_of: HashMap<Cow<'_, str>, u64> = HashMap::new();
    let mut probes = Vec::new();
    let mut ref_keys: BTreeSet<String> = BTreeSet::new();
    let mut last_path: Option<&str> = None;
    let ordered: Vec<(&EntryKey, &ManifestEntry)> = {
        let mut v: Vec<(&EntryKey, &ManifestEntry)> =
            entries.iter().map(|(k, (e, _, _))| (k, e)).collect();
        v.sort_by(|a, b| (a.1.content, &a.0).cmp(&(b.1.content, &b.0)));
        v
    };
    // Rows a delete file holds across its (current) entries.
    let mut delete_rows: HashMap<&str, u64> = HashMap::new();
    for (k, e) in &ordered {
        if e.content != 0 && (current_entries.contains(*k) || !active.contains(e.path.as_str())) {
            *delete_rows.entry(e.path.as_str()).or_default() += e.record_count;
        }
    }
    let mut file_of: HashMap<Cow<'_, str>, u64> = HashMap::new();
    // The engine each snapshot's summary records: the writer of the files
    // it added whose footers are not read.
    let engine_of_snap: HashMap<i64, &str> = snaps
        .iter()
        .filter_map(|s| s.engine.as_deref().map(|e| (s.id, e)))
        .collect();
    let mut engine_of: Vec<(u64, String)> = Vec::new();
    for &(_, e) in &ordered {
        // Entries of one file are adjacent (sorted by content, then path).
        if last_path == Some(e.path.as_str()) {
            continue;
        }
        last_path = Some(e.path.as_str());
        let key = resolve(&e.path);
        if let Some(k) = &key {
            ref_keys.insert(normalize_key(k).into_owned());
        }
        let listed = key.as_deref().and_then(|k| listed_entry(ctx, k));
        // Read the object by the key it is listed under (the metadata may
        // spell it with `//` runs the store collapsed).
        let key = match (key, listed) {
            (Some(_), Some(l)) => Some(l.key.clone()),
            (k, _) => k,
        };
        let kind = match (e.content, e.file_format.as_str()) {
            (0, _) => FileKind::Data,
            (1, "PUFFIN") => FileKind::DeletionVector,
            (1, _) => FileKind::PositionDelete,
            _ => FileKind::EqualityDelete,
        };
        let in_current = current_paths.contains(e.path.as_str());
        let reach = if active.contains(e.path.as_str()) {
            Reachability::Active
        } else if b.retention_fused {
            Reachability::Unknown
        } else {
            Reachability::HistoricalOnly
        };
        let rel_display = key
            .as_deref()
            .and_then(|k| ctx.rel(k))
            .map(str::to_string)
            .unwrap_or_else(|| e.path.clone());
        let id = b.add_file(FileRow {
            file_id: 0,
            fragment_id: None,
            path: scrub(&rel_display),
            kind,
            reachability: reach,
            size_bytes: e.file_size,
            meta_bytes: None,
            row_count: Some(if e.content == 0 {
                e.record_count
            } else {
                delete_rows.get(e.path.as_str()).copied().unwrap_or(0)
            }),
            mtime_ms: listed.and_then(|l| l.mtime_ms),
            writer: None,
            format_version: None,
            encryption: Encryption::None,
            tombstoned_bytes: 0,
            lineage_bytes: 0,
            probe: ProbeStatus::NotProbed,
        });
        if let Some(e) = e.snapshot_id.and_then(|s| engine_of_snap.get(&s)) {
            engine_of.push((id, (*e).to_string()));
        }
        if kind == FileKind::Data {
            if in_current {
                fragment_of.insert(normalize_uri(&e.path), id);
                b.files[id as usize].fragment_id = Some(id);
                b.fragments.push(FragmentRow {
                    fragment_id: id,
                    partition: e.partition.clone(),
                    row_count: e.record_count,
                    deleted_rows: 0,
                    has_index_coverage: None,
                });
                match (e.file_format.as_str(), &key) {
                    (_, _) if e.stats.is_some() => {
                        add_manifest_chunks(b, id, e);
                    }
                    ("PARQUET", Some(k)) => probes.push((id, k.clone(), e.file_size)),
                    ("PARQUET", None) => {
                        b.files[id as usize].probe =
                            ProbeStatus::Skipped("data file in another store".into());
                    }
                    (other, _) => {
                        b.files[id as usize].probe =
                            ProbeStatus::Skipped(format!("{other} data file"));
                        b.warn(
                            warn::UNSUPPORTED_DATA_FILE_FORMAT,
                            format!("{other} data files are listed but not probed"),
                        );
                    }
                }
            } else if reach == Reachability::Active {
                b.files[id as usize].probe =
                    ProbeStatus::Skipped(crate::model::PINNED_BY_REF.into());
            }
        } else {
            file_of.insert(normalize_uri(&e.path), id);
            // A delete file only a branch or tag holds deletes nothing the
            // current table reads: kept, not charged to it.
            if !in_current && reach == Reachability::Active {
                b.files[id as usize].probe =
                    ProbeStatus::Skipped(crate::model::PINNED_BY_REF.into());
            }
        }
    }
    attribute_deletes(b, &ordered, &current_entries, &fragment_of, &file_of);
    v3_notes(b, &md, &ordered, &current_entries);
    // A v3 table keeps working with v2 position delete files, but every scan
    // reads them beside the deletion vectors until a rewrite folds them in.
    if b.format_version.trim().parse::<u32>().is_ok_and(|v| v >= 3) {
        let live = |k: FileKind| {
            b.files
                .iter()
                .any(|f| f.kind == k && f.reachability == Reachability::Active && !f.is_pinned())
        };
        if live(FileKind::PositionDelete) && live(FileKind::DeletionVector) {
            b.warn(
                warn::MIXED_DELETES,
                "v2 position delete files remain beside deletion vectors: rewrite_position_delete_files folds them in",
            );
        }
    }
    // Metadata-type files.
    let mut active_meta_keys: BTreeSet<String> =
        active_meta.iter().filter_map(|p| resolve(p)).collect();
    active_meta_keys.insert(meta_key.clone());
    active_meta_keys.insert(ctx.key("metadata/version-hint.text"));
    let mut all_meta_keys: BTreeSet<String> = all_meta.iter().filter_map(|p| resolve(p)).collect();
    all_meta_keys.extend(metadata_refs(&md).iter().filter_map(|p| resolve(p)));
    for p in ["statistics", "partition-statistics"] {
        for e in md.get(p).and_then(Json::as_array).into_iter().flatten() {
            if let Some(k) = e
                .get("statistics-path")
                .and_then(Json::as_str)
                .and_then(resolve)
            {
                active_meta_keys.insert(k);
            }
        }
    }
    all_meta_keys.extend(active_meta_keys.iter().cloned());
    // Orphan matching compares normalized keys.
    let norm = |set: BTreeSet<String>| -> BTreeSet<String> {
        set.into_iter()
            .map(|k| normalize_key(&k).into_owned())
            .collect()
    };
    let (active_meta_keys, all_meta_keys) = (norm(active_meta_keys), norm(all_meta_keys));

    let fused = b.retention_fused;
    b.add_listed(
        ctx,
        Classifier(Arc::new(move |e, rel| {
            let key = normalize_key(&e.key);
            if ref_keys.contains(key.as_ref()) {
                Listed::Skip
            } else if active_meta_keys.contains(key.as_ref()) {
                Listed::Fixed(meta_kind(rel), Reachability::Active)
            } else if all_meta_keys.contains(key.as_ref()) {
                Listed::Fixed(
                    meta_kind(rel),
                    if fused {
                        Reachability::Unknown
                    } else {
                        Reachability::HistoricalOnly
                    },
                )
            } else if hidden_path(rel) {
                // Iceberg's remove_orphan_files never deletes these: they
                // are not orphans it could reclaim.
                Listed::Skip
            } else if rel.starts_with("metadata/") {
                Listed::Unreferenced(meta_kind(rel))
            } else {
                Listed::Unreferenced(FileKind::Other)
            }
        })),
    );

    // Probe active Parquet data files, folding each footer in as it comes;
    // the page indexes of the query keys known now come with them.
    let dec = super::parquet::footer_decoder();
    let page_keys = super::parquet::PageKeys::new(
        ctx.opts.keys.iter().cloned(),
        b.table_keys
            .iter()
            .map(|k| k.field_id)
            .chain(
                ctx.opts
                    .keys
                    .iter()
                    .filter_map(|k| b.fields.id_for_path(k))
                    .filter(|id| FieldRegistry::is_explicit(*id)),
            )
            .collect::<Vec<_>>(),
    );
    let page_keys = &page_keys;
    // How files written without field ids (`add_files`) name the fields.
    let names: Option<NameMapping> = props
        .and_then(|o| o.get("schema.name-mapping.default"))
        .and_then(Json::as_str)
        .and_then(|s| serde_json::from_str::<Json>(s).ok())
        .map(|j| NameMapping::parse(&j));
    ctx.probe_each(
        probes,
        |(_, key, size)| {
            let dec = dec.clone();
            async move { super::parquet::read_footer(ctx, &key, size, dec, page_keys).await }
        },
        |(id, _, _), r| match r {
            Ok(None) => b.files[id as usize].probe = ProbeStatus::ZeroByte,
            Ok(Some((size, footer, pages))) => {
                super::parquet::add_footer_with(b, id, size, footer, pages, &|md, reg| {
                    super::parquet::register_fields(md, reg, &|p| names.as_ref()?.id(p))
                });
            }
            Err(e) => b.record_failure(id, &e),
        },
    )
    .await?;
    super::parquet::finish_pages(ctx, b).await?;
    // Footers name their writer; the others take their commit's engine.
    for (id, engine) in engine_of {
        let f = &mut b.files[id as usize];
        if f.writer.is_none() {
            f.writer = Some(engine);
        }
    }
    mark_dropped_columns(b, &schema_ids);
    if let Some(plan) = &plan {
        for (k, bytes) in extra_bytes {
            if b.fields.get(k).is_none() && !schema_ids.is_empty() && !schema_ids.contains(&k) {
                let mut row = super::field_row(
                    &format!("dropped_{k}"),
                    &format!("dropped_{k}"),
                    "UNKNOWN",
                    None,
                    KeyKind::Unsupported,
                );
                row.is_tombstoned = true;
                b.fields.register(Some(k), row);
            }
            b.fields.add_extra_bytes(k, bytes);
        }
        let modelled = b
            .files
            .iter()
            .filter(|f| matches!(&f.probe, ProbeStatus::Skipped(r) if r == MANIFEST))
            .count();
        b.warn(
            warn::FOOTER_SAMPLE,
            format!(
                "{modelled} data files modelled from their manifests; footers read for a {:.2}% sample (encodings, codecs and row groups are estimated from it; --full-footers reads all)",
                plan.rate * 100.0
            ),
        );
    }
    Ok(())
}

/// Columns that get per-file intervals on a table modelled from its
/// manifests: query keys (declared and the table's own), then time and
/// integer columns, at most [`manifest_stats::MAX_ORDERED_COLUMNS`] besides
/// the keys.
/// The longest string bound manifests keep for a column, from the table's
/// metrics modes (`write.metadata.metrics.column.<c>`, else `…default`,
/// else Iceberg's `truncate(16)`); `None` when bounds are kept whole.
fn bound_truncation(props: Option<&serde_json::Map<String, Json>>, path: &str) -> Option<usize> {
    let mode = props
        .and_then(|o| {
            o.get(&format!("write.metadata.metrics.column.{path}"))
                .or_else(|| o.get("write.metadata.metrics.default"))
        })
        .and_then(Json::as_str)
        .unwrap_or("truncate(16)")
        .trim()
        .to_ascii_lowercase();
    if mode == "full" {
        return None;
    }
    // `none` and `counts` keep no bounds: as good as a length of zero.
    Some(
        mode.strip_prefix("truncate(")
            .and_then(|r| r.strip_suffix(')'))
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0),
    )
}

use manifest_stats::MIN_USEFUL_TRUNCATION;

fn ordered_columns(
    b: &Builder,
    declared: &[String],
    props: Option<&serde_json::Map<String, Json>>,
) -> HashMap<i32, manifest_stats::ColType> {
    let fields: Vec<&crate::model::FieldRow> = b
        .fields
        .ids()
        .into_iter()
        .filter_map(|id| b.fields.get(id))
        .collect();
    let col = |f: &crate::model::FieldRow| {
        if f.key_kind == KeyKind::Bytes
            && bound_truncation(props, &f.path).is_some_and(|n| n < MIN_USEFUL_TRUNCATION)
        {
            return None;
        }
        let ty = f.logical_type.clone().unwrap_or_default();
        manifest_stats::col_type(&ty, f.key_kind).map(|t| (f.field_id, t))
    };
    let mut out: HashMap<i32, manifest_stats::ColType> = HashMap::new();
    for f in &fields {
        let key = declared.iter().any(|d| d.eq_ignore_ascii_case(&f.path))
            || b.table_keys.iter().any(|k| k.field_id == f.field_id);
        if key && let Some((id, t)) = col(f) {
            out.insert(id, t);
        }
    }
    let mut rest: Vec<&&crate::model::FieldRow> = fields
        .iter()
        .filter(|f| !out.contains_key(&f.field_id))
        .filter(|f| {
            matches!(
                f.key_kind,
                KeyKind::Temporal | KeyKind::Int | KeyKind::Decimal
            )
        })
        .collect();
    rest.sort_by_key(|f| (f.key_kind != KeyKind::Temporal, f.field_id));
    for f in rest.into_iter().take(manifest_stats::MAX_ORDERED_COLUMNS) {
        if let Some((id, t)) = col(f) {
            out.insert(id, t);
        }
    }
    out
}

/// One chunk per planned column of a data file modelled from its manifest
/// entry: the file's interval and bytes on that column.
fn add_manifest_chunks(b: &mut Builder, id: u64, e: &ManifestEntry) {
    let Some(st) = &e.stats else { return };
    b.files[id as usize].probe = ProbeStatus::Skipped(MANIFEST.into());
    b.files[id as usize].tombstoned_bytes = b.files[id as usize]
        .tombstoned_bytes
        .saturating_add(st.tombstoned_bytes);
    for c in &st.cols {
        if let Some(f) = b.fields.get(c.field_id)
            && f.key_kind == KeyKind::Decimal
            && let Some(t) = f
                .logical_type
                .as_deref()
                .and_then(|t| manifest_stats::col_type(t, KeyKind::Decimal))
        {
            b.decimal_scales.insert((id, c.field_id), t.scale);
        }
        b.chunks.push(ChunkRow {
            file_id: id,
            unit_ordinal: 0,
            field_id: c.field_id,
            row_count: e.record_count,
            compressed_bytes: c.bytes,
            uncompressed_bytes: OptU64::NONE,
            unencoded_bytes: OptU64::NONE,
            codec: None,
            encodings: EncList::default(),
            data_page_plain_ratio: None,
            dict_present: false,
            null_count: c.nulls.into(),
            distinct_count: OptU64::NONE,
            min_sort_key: c.lo.as_deref().map(KeyBytes::new),
            max_sort_key: c.hi.as_deref().map(KeyBytes::new),
            min_display: None,
            max_display: None,
            has_bloom: false,
            has_page_index: false,
            min_rank: OptU64::NONE,
            max_rank: OptU64::NONE,
        });
    }
}

/// Columns still stored in data files but dropped from the current schema
/// (by field id) are dead bytes, as Lance's tombstoned columns are: they
/// feed R7 and no other rule. Columns without a field id (files written
/// before the table was Iceberg) are left alone.
fn mark_dropped_columns(b: &mut Builder, schema_ids: &BTreeSet<i32>) {
    if schema_ids.is_empty() {
        return;
    }
    let mut dropped: BTreeSet<i32> = BTreeSet::new();
    for c in &b.chunks {
        if FieldRegistry::is_explicit(c.field_id) && !schema_ids.contains(&c.field_id) {
            dropped.insert(c.field_id);
            b.files[c.file_id as usize].tombstoned_bytes += c.compressed_bytes;
        }
    }
    for id in dropped {
        b.fields.mark_tombstoned(id);
    }
}

/// A live data file's data sequence number, spec and partition.
type DataFacts<'a> = (Option<i64>, Option<i32>, Option<&'a str>);

/// Charges each active position delete or deletion vector to the data file
/// it applies to. A delete whose target is no longer live (rewritten since)
/// applies to nothing: its file is marked [`DANGLING`] and R6 ignores it.
/// Equality deletes are never charged as rows: their count is of delete
/// keys, which may match any number of rows (or none).
///
/// A position delete without a referenced data file applies only to data
/// files of its own partition spec and partition, written no later than it
/// (Iceberg spec, "Scan Planning"): its `file_path` bounds alone would
/// reach files of other partitions on a table whose spec changed.
fn attribute_deletes(
    b: &mut Builder,
    ordered: &[(&EntryKey, &ManifestEntry)],
    active_entries: &HashSet<&EntryKey>,
    fragment_of: &HashMap<Cow<'_, str>, u64>,
    file_of: &HashMap<Cow<'_, str>, u64>,
) {
    let frag_idx: HashMap<u64, usize> = b
        .fragments
        .iter()
        .enumerate()
        .map(|(i, f)| (f.fragment_id, i))
        .collect();
    // Live data paths, sorted, to test a delete file's path bounds.
    let mut live: Vec<&str> = fragment_of
        .iter()
        .filter(|(_, id)| frag_idx.contains_key(id))
        .map(|(p, _)| p.as_ref())
        .collect();
    live.sort_unstable();
    // Data sequence number, spec and partition of each live data file.
    let data_of: HashMap<Cow<'_, str>, DataFacts<'_>> = ordered
        .iter()
        .filter(|(k, e)| e.content == 0 && active_entries.contains(*k))
        .map(|(_, e)| {
            (
                normalize_uri(&e.path),
                (e.sequence_number, e.spec_id, e.partition.as_deref()),
            )
        })
        .collect();
    // Whether a position delete `d` can apply to the data file at `p`: the
    // data file is no newer, and (without a referenced data file) of the
    // same spec and partition. Unknown facts do not exclude.
    let applies_to = |p: &str, d: &ManifestEntry| {
        let Some(&(seq, spec, part)) = data_of.get(p) else {
            return true;
        };
        if let (Some(ds), Some(x)) = (seq, d.sequence_number)
            && ds > x
        {
            return false;
        }
        if d.referenced_data_file.is_some() {
            return true;
        }
        let same_spec = match (spec, d.spec_id) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        same_spec && part == d.partition.as_deref()
    };
    let live_parts: HashSet<(Option<i32>, Option<&str>)> = data_of
        .values()
        .map(|(_, spec, part)| (*spec, *part))
        .collect();
    let mut targets: HashMap<u64, BTreeSet<u64>> = HashMap::new();
    let mut applies: HashMap<u64, bool> = HashMap::new();
    for &(k, e) in ordered {
        if e.content != 1 || !active_entries.contains(k) {
            continue;
        }
        let Some(&id) = file_of.get(normalize_uri(&e.path).as_ref()) else {
            continue;
        };
        let single = e.referenced_data_file.clone().or_else(|| {
            let (lo, hi) = e.path_bounds.as_ref()?;
            (lo == hi).then(|| String::from_utf8_lossy(lo).into_owned())
        });
        let hit = match &single {
            Some(t) => {
                let t = normalize_uri(t);
                match fragment_of
                    .get(t.as_ref())
                    .filter(|f| frag_idx.contains_key(f))
                    .filter(|_| applies_to(&t, e))
                {
                    Some(&fid) => {
                        b.fragments[frag_idx[&fid]].deleted_rows += e.record_count;
                        targets.entry(id).or_default().insert(fid);
                        true
                    }
                    None => false,
                }
            }
            // Bounds on `file_path` (truncated bounds still enclose the
            // true range): does any live data file fall inside?
            None => match &e.path_bounds {
                Some((lo, hi)) => {
                    let lo = String::from_utf8_lossy(lo);
                    let hi = String::from_utf8_lossy(hi);
                    let (lo, hi) = (normalize_uri(&lo), normalize_uri(&hi));
                    let i = live.partition_point(|p| *p < lo.as_ref());
                    live[i..]
                        .iter()
                        .take_while(|p| **p <= hi.as_ref())
                        .any(|p| applies_to(p, e))
                }
                // No bounds: any live data file of its partition.
                None => {
                    let part = e.partition.as_deref();
                    match e.spec_id {
                        Some(spec) => {
                            live_parts.contains(&(Some(spec), part))
                                || live_parts.contains(&(None, part))
                        }
                        None => live_parts.iter().any(|(_, p)| *p == part),
                    }
                }
            },
        };
        let a = applies.entry(id).or_insert(false);
        *a |= hit;
    }
    for (id, hit) in applies {
        let f = &mut b.files[id as usize];
        if !hit {
            f.probe = ProbeStatus::Skipped(DANGLING.into());
        } else if let Some(t) = targets.get(&id)
            && t.len() == 1
        {
            f.fragment_id = t.iter().next().copied();
        } else if targets.contains_key(&id) {
            // A Puffin file spanning several data files: its rows are
            // already charged to them.
            f.probe = ProbeStatus::Skipped(SPREAD.into());
        }
    }
}

/// `files.probe` of a delete file that applies to no live data file.
pub const DANGLING: &str = "dangling";
/// `files.probe` of a deletion-vector file whose rows are charged to
/// several data files.
pub const SPREAD: &str = "spread";

/// Facts of the table a reader of its byte statistics, or a rewrite of it,
/// should know: encryption (`encryption-keys`, `key_metadata`) and v3 row
/// lineage (`next-row-id`, `first_row_id`).
fn v3_notes(
    b: &mut Builder,
    md: &Json,
    ordered: &[(&EntryKey, &ManifestEntry)],
    current: &HashSet<&EntryKey>,
) {
    let table_keys = md
        .get("encryption-keys")
        .and_then(Json::as_array)
        .is_some_and(|k| !k.is_empty());
    let encrypted_files = ordered
        .iter()
        .filter(|(k, e)| e.encrypted && current.contains(*k))
        .count();
    if table_keys || encrypted_files > 0 {
        b.warn(
            warn::ENCRYPTED,
            format!(
                "the table is encrypted ({} encryption keys in its metadata, {encrypted_files} files with key metadata): byte statistics are of ciphertext, and files Corecut cannot decrypt are listed without column detail",
                if table_keys { "with" } else { "no" }
            ),
        );
    }
    let next_row_id = md.get("next-row-id").and_then(Json::as_i64);
    let with_ids = ordered
        .iter()
        .filter(|(k, e)| e.content == 0 && e.first_row_id.is_some() && current.contains(*k))
        .count();
    if let Some(next) = next_row_id
        && b.format_version.trim().parse::<u32>().is_ok_and(|v| v >= 3)
    {
        b.warn(
            warn::ROW_LINEAGE,
            format!(
                "row lineage is tracked (next-row-id {next}; {with_ids} live data files carry first_row_id): a rewrite keeps row ids only on engines that copy _row_id and _last_updated_sequence_number, others assign new ones"
            ),
        );
    }
}

/// Deletion vectors whose manifest entry records no row count take their
/// cardinality from the Puffin footer's blob properties (the bitmap itself
/// is never read or decoded).
async fn puffin_cardinalities(
    ctx: &ScanCtx<'_>,
    entries: &mut BTreeMap<EntryKey, (ManifestEntry, bool, bool)>,
) -> Result<()> {
    let unknown: BTreeMap<String, u64> = entries
        .values()
        .filter(|(e, _, cur)| {
            *cur && e.content == 1
                && e.file_format == "PUFFIN"
                && e.record_count == 0
                && e.content_offset.is_some()
        })
        .map(|(e, _, _)| (e.path.clone(), e.file_size))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let read = ctx
        .probe_all(unknown.into_iter().collect(), |(p, size)| async move {
            let key = ctx.resolve(&p).ok_or_else(|| {
                CoreError::Unsupported(format!("{} is in another store", scrub(&p)))
            })?;
            let tail = fetch_tail(
                ctx.reader,
                &key,
                FetchOpts {
                    known_size: (size > 0).then_some(size),
                    meta_hint: None,
                    max_gaps: 1,
                },
                ctx.calib,
                ctx.cx,
                puffin_need,
            )
            .await?;
            match tail {
                Some(t) => parse_puffin_cardinalities(&t, &key),
                None => Ok(HashMap::new()),
            }
        })
        .await?;
    let mut by_file: HashMap<String, HashMap<u64, u64>> = HashMap::new();
    for ((p, _), r) in read {
        match r {
            Ok(m) => {
                by_file.insert(p, m);
            }
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(_) => {}
        }
    }
    for (e, _, _) in entries.values_mut() {
        if e.record_count == 0
            && let Some(n) = by_file
                .get(&e.path)
                .zip(e.content_offset)
                .and_then(|(m, off)| m.get(&off))
        {
            e.record_count = *n;
        }
    }
    Ok(())
}

const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";

/// `need` of a Puffin file: its footer (magic, payload, size, flags, magic).
pub fn puffin_need(tail: &crate::probe::tail::Tail) -> Result<u64> {
    let last = tail
        .last(12)
        .ok_or_else(|| CoreError::corrupt("puffin", "<tail>", "file shorter than 12 bytes"))?;
    if &last[8..12] != PUFFIN_MAGIC {
        return Err(CoreError::corrupt("puffin", "<tail>", "missing PFA1 magic"));
    }
    let n = u32::from_le_bytes([last[0], last[1], last[2], last[3]]);
    Ok(u64::from(n) + 16)
}

/// Cardinality of each deletion vector of a Puffin file, by blob offset,
/// from its footer (an LZ4-compressed footer yields nothing).
pub fn parse_puffin_cardinalities(
    tail: &crate::probe::tail::Tail,
    key: &str,
) -> Result<HashMap<u64, u64>> {
    let n = puffin_need(tail)?;
    let all = tail
        .last(n)
        .ok_or_else(|| CoreError::corrupt("puffin", key, "footer outside the tail"))?;
    if &all[..4] != PUFFIN_MAGIC {
        return Err(CoreError::corrupt("puffin", key, "missing footer magic"));
    }
    let flags = &all[all.len() - 8..all.len() - 4];
    if flags[0] & 1 != 0 {
        return Ok(HashMap::new());
    }
    let footer: Json = serde_json::from_slice(&all[4..all.len() - 12])
        .map_err(|e| CoreError::corrupt("puffin", key, e))?;
    Ok(footer
        .get("blobs")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter(|b| b.get("type").and_then(Json::as_str) == Some("deletion-vector-v1"))
        .filter_map(|b| {
            let off = b.get("offset").and_then(Json::as_u64)?;
            let card = b.get("properties")?.get("cardinality")?;
            let card = card
                .as_str()
                .and_then(|s| s.trim().parse().ok())
                .or_else(|| card.as_u64())?;
            Some((off, card))
        })
        .collect())
}

/// The listing entry of `key`, or of its normalized form when the
/// metadata spells it with `//` runs.
fn listed_entry<'c>(ctx: &'c ScanCtx<'_>, key: &str) -> Option<&'c crate::probe::ListEntry> {
    ctx.listed(key).or_else(|| match normalize_key(key) {
        Cow::Owned(n) => ctx.listed(&n),
        Cow::Borrowed(_) => None,
    })
}

fn meta_kind(rel: &str) -> FileKind {
    if rel.ends_with(".avro") {
        FileKind::Manifest
    } else {
        FileKind::Metadata
    }
}

#[cfg(test)]
mod partition_values {
    use super::{Avro, avro_to_json, hidden_path};

    /// D3: values with no SQL literal without their type stay objects, so
    /// scripts never name them; uuids are text.
    #[test]
    fn decimals_and_binary_are_not_rendered_as_debug_text() {
        let d = apache_avro::Decimal::new([0x01u8, 0x00]).unwrap();
        assert_eq!(
            avro_to_json(&Avro::Decimal(d)),
            serde_json::json!({"decimal_unscaled": "256"})
        );
        let n = apache_avro::Decimal::new([0xffu8, 0x38]).unwrap();
        assert_eq!(
            avro_to_json(&Avro::Decimal(n)),
            serde_json::json!({"decimal_unscaled": "-200"})
        );
        assert!(avro_to_json(&Avro::Bytes(vec![1, 2])).is_object());
        let u = uuid_value();
        assert!(avro_to_json(&u).as_str().unwrap().contains('-'));
    }

    fn uuid_value() -> Avro {
        Avro::Uuid("67e55044-10b1-426f-9247-bb680e5fe0c8".parse().unwrap())
    }

    #[test]
    fn hidden_paths_follow_iceberg_orphan_cleanup() {
        assert!(hidden_path("data/_temporary/0/x.parquet"));
        assert!(hidden_path("metadata/.v1.metadata.json.crc"));
        assert!(!hidden_path("data/_dt=2026/x.parquet"));
        assert!(!hidden_path("data/dt=2026/x.parquet"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_numbers() {
        assert_eq!(metadata_file_number("v12.metadata.json"), Some(12));
        assert_eq!(metadata_file_number("00012-6b1a.metadata.json"), Some(12));
        assert_eq!(
            metadata_file_number("00012-6b1a.metadata.json.gz"),
            Some(12)
        );
        assert_eq!(metadata_file_number("abc.metadata.json"), None);
    }

    #[test]
    fn string_bounds_follow_the_tables_metrics_modes() {
        let props = serde_json::json!({
            "write.metadata.metrics.column.url": "full",
            "write.metadata.metrics.column.tenant": "truncate(128)"
        });
        let o = props.as_object();
        assert_eq!(bound_truncation(o, "name"), Some(16));
        assert_eq!(bound_truncation(o, "url"), None);
        assert_eq!(bound_truncation(o, "tenant"), Some(128));
        let none = serde_json::json!({"write.metadata.metrics.default": "counts"});
        assert_eq!(bound_truncation(none.as_object(), "x"), Some(0));
    }

    #[test]
    fn sort_order_and_identifier_fields_are_table_keys() {
        use crate::keys::KeySource;
        let md = serde_json::json!({
            "current-schema-id": 1,
            "schemas": [{"schema-id": 1, "identifier-field-ids": [1], "fields": []}],
            "default-sort-order-id": 3,
            "sort-orders": [
                {"order-id": 0, "fields": []},
                {"order-id": 3, "fields": [
                    {"source-id": 4, "transform": "day", "direction": "asc"},
                    {"source-ids": [1, 2], "transform": "bucket[8]"}
                ]}
            ]
        });
        let keys: Vec<(i32, KeySource)> = table_keys(&md)
            .into_iter()
            .map(|k| (k.field_id, k.source))
            .collect();
        // Leading monotone sort-order field only (secondary and bucket
        // fields are not globally range-sorted), plus identifier fields.
        assert_eq!(
            keys,
            vec![(4, KeySource::SortOrder), (1, KeySource::Identifier)]
        );
        // Leading non-monotone transform (bucket) is skipped for SortOrder.
        let bucket_lead = serde_json::json!({
            "current-schema-id": 1,
            "schemas": [{"schema-id": 1, "identifier-field-ids": [2], "fields": []}],
            "default-sort-order-id": 1,
            "sort-orders": [
                {"order-id": 1, "fields": [
                    {"source-id": 1, "transform": "bucket[16]", "direction": "asc"},
                    {"source-id": 4, "transform": "identity", "direction": "asc"}
                ]}
            ]
        });
        let bkeys: Vec<(i32, KeySource)> = table_keys(&bucket_lead)
            .into_iter()
            .map(|k| (k.field_id, k.source))
            .collect();
        assert_eq!(bkeys, vec![(2, KeySource::Identifier)]);
        let unsorted = serde_json::json!({"sort-orders": [{"order-id": 0, "fields": []}]});
        assert!(table_keys(&unsorted).is_empty());
    }

    #[test]
    fn key_kinds() {
        assert_eq!(iceberg_key_kind("decimal(10,2)"), KeyKind::Decimal);
        assert_eq!(iceberg_key_kind("timestamptz"), KeyKind::Temporal);
        assert_eq!(iceberg_key_kind("variant"), KeyKind::Unsupported);
    }

    /// An Avro file of one deflate block holding `count` records of `data`.
    fn avro(schema: &str, count: i64, data: &[u8]) -> Vec<u8> {
        fn long(out: &mut Vec<u8>, v: i64) {
            let mut z = ((v << 1) ^ (v >> 63)) as u64;
            while z >= 0x80 {
                out.push(z as u8 | 0x80);
                z >>= 7;
            }
            out.push(z as u8);
        }
        let mut out = b"Obj\x01".to_vec();
        long(&mut out, 2);
        for (k, v) in [("avro.schema", schema), ("avro.codec", "deflate")] {
            long(&mut out, k.len() as i64);
            out.extend(k.as_bytes());
            long(&mut out, v.len() as i64);
            out.extend(v.as_bytes());
        }
        long(&mut out, 0);
        out.extend([7u8; 16]);
        let mut z = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut z, data).unwrap();
        let z = z.finish().unwrap();
        long(&mut out, count);
        long(&mut out, z.len() as i64);
        out.extend(z);
        out.extend([7u8; 16]);
        out
    }

    #[test]
    fn a_small_manifest_list_cannot_inflate_without_bound() {
        const LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
            {"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"},
            {"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"}]}"#;
        let one = [2, b'x', 2, 0, 0];
        let read = |b: Vec<u8>| read_manifest_list(&b, "k").map(|v| v.len());
        assert_eq!(read(avro(LIST, 3, &one.repeat(3))).unwrap(), 3);
        // One block of 200 MB of nothing, 1 MB in the file.
        let mut data = vec![0; 200 << 20];
        data[..5].copy_from_slice(&one);
        let list = avro(LIST, 1, &data);
        assert!(list.len() < 2 << 20);
        let e = read(list).unwrap_err().to_string();
        assert!(e.contains(&MAX_AVRO_BLOCK.to_string()), "{e}");
        // More records than any manifest list holds.
        let n = MAX_AVRO_RECORDS + 1;
        let e = read(avro(LIST, n as i64, &one.repeat(n))).unwrap_err();
        assert!(e.to_string().contains("more than"), "{e}");
    }
}
