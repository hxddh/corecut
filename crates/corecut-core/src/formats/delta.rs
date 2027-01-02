//! Delta Lake table probing: the `_delta_log` replayed over its last
//! checkpoint (classic, multi-part, or v2 with sidecars), read with the
//! JSON and Parquet readers Corecut already has.
//!
//! A table whose protocol asks for a reader feature outside
//! [`READER_FEATURES`] is refused (`E_UNSUPPORTED`): a half-understood
//! table gives a wrong diagnosis.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::ParquetMetaData;
use serde_json::Value as Json;

use super::{FieldRegistry, field_row};
use crate::error::{CoreError, Result, warn};
use crate::keycodec::KeyKind;
use crate::model::{
    Encryption, FileKind, FileRow, FragmentRow, ProbeStatus, Reachability, SnapshotRow,
};
use crate::redact::scrub;
use crate::scan::{Builder, Classifier, DryRunEstimate, Listed, ScanCtx};

/// Largest log object (commit, checkpoint part, sidecar) read whole.
const MAX_META_BYTES: u64 = 256 << 20;
const WHOLE_READ_SUFFIX: u64 = 8 << 20;
/// Highest reader protocol version understood.
const MAX_READER_VERSION: i64 = 3;
/// `delta.deletedFileRetentionDuration` when the table sets none.
const DEFAULT_RETENTION_MS: i64 = 7 * 24 * 3_600_000;

/// Reader features a table may require. Everything else is refused.
pub const READER_FEATURES: &[&str] = &[
    "deletionVectors",
    "columnMapping",
    "timestampNtz",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "typeWidening",
    // Recognised only: variant columns are listed, not analysed.
    "variantType",
    // Writer-side features: nothing changes for a reader.
    "domainMetadata",
    "clustering",
    "rowTracking",
    "appendOnly",
    "invariants",
    "checkConstraints",
    "changeDataFeed",
    "generatedColumns",
    "identityColumns",
    "inCommitTimestamp",
    "icebergCompatV1",
    "icebergCompatV2",
];

/// Whether a listing holds a Delta log: a commit or checkpoint named as
/// the protocol names them, or `_last_checkpoint`.
pub fn is_delta_log(rel: &str) -> bool {
    rel.strip_prefix("_delta_log/")
        .is_some_and(|n| n == "_last_checkpoint" || parse_log_name(n).is_some())
}

// ---------------------------------------------------------------------------
// Reading whole objects
// ---------------------------------------------------------------------------

pub(crate) async fn read_whole(ctx: &ScanCtx<'_>, key: &str) -> Result<Bytes> {
    let too_big = || {
        CoreError::corrupt(
            "delta",
            key,
            format!("log object exceeds {MAX_META_BYTES} bytes"),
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

/// The actions of a newline-delimited JSON log file.
pub(crate) fn json_actions(bytes: &[u8], key: &str) -> Result<Vec<Json>> {
    let mut out = Vec::new();
    each_json_action(bytes, key, |a| out.push(a))?;
    Ok(out)
}

/// The same, one at a time.
pub(crate) fn each_json_action(bytes: &[u8], key: &str, mut each: impl FnMut(Json)) -> Result<()> {
    let text = std::str::from_utf8(bytes).map_err(|e| CoreError::corrupt("delta", key, e))?;
    for l in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        each(serde_json::from_str(l).map_err(|e| CoreError::corrupt("delta", key, e))?);
    }
    Ok(())
}

/// Top-level action columns read from a Parquet checkpoint or sidecar.
const CHECKPOINT_COLUMNS: &[&str] = &[
    "add",
    "remove",
    "metaData",
    "protocol",
    "domainMetadata",
    "sidecar",
];

/// The actions of a Parquet checkpoint part or sidecar, one JSON object
/// (`{"add": {…}}`) per non-null action cell.
pub(crate) fn parquet_actions(bytes: Bytes, key: &str) -> Result<Vec<Json>> {
    let mut out = Vec::new();
    each_parquet_action(bytes, key, |a| out.push(a))?;
    Ok(out)
}

/// The same, one at a time: a checkpoint may hold millions.
pub(crate) fn each_parquet_action(
    bytes: Bytes,
    key: &str,
    mut each: impl FnMut(Json),
) -> Result<()> {
    let err = |e: parquet::errors::ParquetError| CoreError::corrupt("delta", key, e);
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(err)?;
    let roots: Vec<usize> = builder
        .parquet_schema()
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| CHECKPOINT_COLUMNS.contains(&f.name()))
        .map(|(i, _)| i)
        .collect();
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(4096)
        .build()
        .map_err(err)?;
    for batch in reader {
        let batch = batch.map_err(|e| CoreError::corrupt("delta", key, e))?;
        let schema = batch.schema();
        for (c, col) in batch.columns().iter().enumerate() {
            let name = schema.field(c).name();
            for row in 0..batch.num_rows() {
                if !col.is_null(row) {
                    let mut o = serde_json::Map::new();
                    o.insert(name.clone(), arrow_json(col.as_ref(), row));
                    each(Json::Object(o));
                }
            }
        }
    }
    Ok(())
}

/// One cell of an Arrow array as JSON (the types a checkpoint uses).
fn arrow_json(a: &dyn arrow_array::Array, i: usize) -> Json {
    use arrow_array::cast::AsArray;
    use arrow_array::types::*;
    use arrow_schema::{DataType as D, TimeUnit};
    if a.is_null(i) {
        return Json::Null;
    }
    let float = |f: f64| {
        serde_json::Number::from_f64(f)
            .map(Json::Number)
            .unwrap_or(Json::Null)
    };
    let range_i32 = |off: &[i32], i: usize| off[i].max(0) as usize..off[i + 1].max(0) as usize;
    let range_i64 = |off: &[i64], i: usize| off[i].max(0) as usize..off[i + 1].max(0) as usize;
    match a.data_type() {
        D::Boolean => Json::Bool(a.as_boolean().value(i)),
        D::Int8 => a.as_primitive::<Int8Type>().value(i).into(),
        D::Int16 => a.as_primitive::<Int16Type>().value(i).into(),
        D::Int32 => a.as_primitive::<Int32Type>().value(i).into(),
        D::Int64 => a.as_primitive::<Int64Type>().value(i).into(),
        D::UInt8 => a.as_primitive::<UInt8Type>().value(i).into(),
        D::UInt16 => a.as_primitive::<UInt16Type>().value(i).into(),
        D::UInt32 => a.as_primitive::<UInt32Type>().value(i).into(),
        D::UInt64 => a.as_primitive::<UInt64Type>().value(i).into(),
        D::Float32 => float(f64::from(a.as_primitive::<Float32Type>().value(i))),
        D::Float64 => float(a.as_primitive::<Float64Type>().value(i)),
        // Dates, timestamps and decimals (only `stats_parsed` has them)
        // in the text the JSON `stats` write them as.
        D::Date32 => chrono::DateTime::from_timestamp(
            i64::from(a.as_primitive::<Date32Type>().value(i)) * 86_400,
            0,
        )
        .map_or(Json::Null, |d| d.format("%Y-%m-%d").to_string().into()),
        D::Timestamp(unit, tz) => {
            let (v, per_s, fmt) = match unit {
                TimeUnit::Second => (
                    a.as_primitive::<TimestampSecondType>().value(i),
                    1,
                    "%Y-%m-%dT%H:%M:%S",
                ),
                TimeUnit::Millisecond => (
                    a.as_primitive::<TimestampMillisecondType>().value(i),
                    1_000,
                    "%Y-%m-%dT%H:%M:%S%.3f",
                ),
                TimeUnit::Microsecond => (
                    a.as_primitive::<TimestampMicrosecondType>().value(i),
                    1_000_000,
                    "%Y-%m-%dT%H:%M:%S%.6f",
                ),
                TimeUnit::Nanosecond => (
                    a.as_primitive::<TimestampNanosecondType>().value(i),
                    1_000_000_000,
                    "%Y-%m-%dT%H:%M:%S%.9f",
                ),
            };
            let nanos = (v.rem_euclid(per_s) * (1_000_000_000 / per_s)) as u32;
            chrono::DateTime::from_timestamp(v.div_euclid(per_s), nanos).map_or(Json::Null, |d| {
                let t = d.naive_utc().format(fmt).to_string();
                Json::String(if tz.is_some() { t + "Z" } else { t })
            })
        }
        D::Decimal128(_, scale) => {
            let v = a.as_primitive::<Decimal128Type>().value(i);
            Json::String(decimal_text(v, i32::from(*scale)))
        }
        D::Utf8 => a.as_string::<i32>().value(i).into(),
        D::LargeUtf8 => a.as_string::<i64>().value(i).into(),
        D::Utf8View => a.as_string_view().value(i).into(),
        D::Struct(_) => {
            let s = a.as_struct();
            Json::Object(
                s.fields()
                    .iter()
                    .zip(s.columns())
                    .map(|(f, c)| (f.name().clone(), arrow_json(c.as_ref(), i)))
                    .collect(),
            )
        }
        D::Map(..) => {
            let m = a.as_map();
            Json::Object(
                range_i32(m.value_offsets(), i)
                    .map(|j| {
                        let k = match arrow_json(m.keys().as_ref(), j) {
                            Json::String(s) => s,
                            other => other.to_string(),
                        };
                        (k, arrow_json(m.values().as_ref(), j))
                    })
                    .collect(),
            )
        }
        D::List(_) => {
            let l = a.as_list::<i32>();
            Json::Array(
                range_i32(l.value_offsets(), i)
                    .map(|j| arrow_json(l.values().as_ref(), j))
                    .collect(),
            )
        }
        D::LargeList(_) => {
            let l = a.as_list::<i64>();
            Json::Array(
                range_i64(l.value_offsets(), i)
                    .map(|j| arrow_json(l.values().as_ref(), j))
                    .collect(),
            )
        }
        _ => Json::Null,
    }
}

/// `unscaled × 10^-scale` as decimal text.
fn decimal_text(v: i128, scale: i32) -> String {
    if scale <= 0 {
        return v.to_string();
    }
    let digits = v.unsigned_abs().to_string();
    let s = scale as usize;
    let padded = format!("{digits:0>width$}", width = s + 1);
    let (int, frac) = padded.split_at(padded.len() - s);
    format!("{}{int}.{frac}", if v < 0 { "-" } else { "" })
}

// ---------------------------------------------------------------------------
// Log file names
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogName {
    Commit(u64),
    Classic(u64),
    /// Part `k` of `n`.
    Multi(u64, u32, u32),
    /// A v2 checkpoint (`N.checkpoint.<uuid>.json|parquet`).
    V2(u64),
}

/// A file directly in `_delta_log/`, as the protocol names it. Log
/// compaction files, `.crc` files and anything else are `None`.
pub(crate) fn parse_log_name(name: &str) -> Option<LogName> {
    if name.contains('/') || name.len() < 21 {
        return None;
    }
    let (digits, rest) = name.split_at(20);
    if !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let v: u64 = digits.parse().ok()?;
    if rest == ".json" {
        return Some(LogName::Commit(v));
    }
    let cp = rest.strip_prefix(".checkpoint.")?;
    if cp == "parquet" {
        return Some(LogName::Classic(v));
    }
    let parts: Vec<&str> = cp.split('.').collect();
    match parts.as_slice() {
        [k, n, "parquet"]
            if k.len() == 10
                && n.len() == 10
                && k.bytes().all(|c| c.is_ascii_digit())
                && n.bytes().all(|c| c.is_ascii_digit()) =>
        {
            Some(LogName::Multi(v, k.parse().ok()?, n.parse().ok()?))
        }
        [uuid, "json" | "parquet"]
            if uuid.len() == 36 && uuid.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') =>
        {
            Some(LogName::V2(v))
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CpKind {
    Multi,
    Classic,
    V2,
}

/// A complete checkpoint found in the listing.
#[derive(Debug, Clone)]
pub(crate) struct Checkpoint {
    pub(crate) version: u64,
    kind: CpKind,
    /// Its part keys, in part order.
    pub(crate) keys: Vec<String>,
}

/// The log as listed: commits by version and complete checkpoints, newest first.
#[derive(Debug, Default)]
pub(crate) struct LogListing {
    pub(crate) commits: BTreeMap<u64, String>,
    pub(crate) checkpoints: Vec<Checkpoint>,
}

pub(crate) fn list_log(ctx: &ScanCtx<'_>) -> LogListing {
    let mut out = LogListing::default();
    let mut multi: BTreeMap<(u64, u32), BTreeMap<u32, String>> = BTreeMap::new();
    for e in ctx.listing {
        let Some(name) = ctx.rel(&e.key).and_then(|r| r.strip_prefix("_delta_log/")) else {
            continue;
        };
        match parse_log_name(name) {
            Some(LogName::Commit(v)) => {
                out.commits.insert(v, e.key.clone());
            }
            Some(LogName::Classic(v)) => out.checkpoints.push(Checkpoint {
                version: v,
                kind: CpKind::Classic,
                keys: vec![e.key.clone()],
            }),
            Some(LogName::V2(v)) => out.checkpoints.push(Checkpoint {
                version: v,
                kind: CpKind::V2,
                keys: vec![e.key.clone()],
            }),
            Some(LogName::Multi(v, k, n)) => {
                multi.entry((v, n)).or_default().insert(k, e.key.clone());
            }
            None => {}
        }
    }
    for ((v, n), parts) in multi {
        // Complete only with every part 1..=n (a writer may be mid-way).
        if n > 0 && (1..=n).all(|k| parts.contains_key(&k)) {
            out.checkpoints.push(Checkpoint {
                version: v,
                kind: CpKind::Multi,
                keys: parts.into_values().collect(),
            });
        }
    }
    out.checkpoints
        .sort_by_key(|c| std::cmp::Reverse((c.version, c.kind)));
    out
}

/// The commits after `from` (all from 0 when `None`), which must follow
/// one another without a gap.
fn commits_after(log: &LogListing, from: Option<u64>) -> Result<Vec<(u64, String)>> {
    let start = from.map_or(0, |v| v + 1);
    let v: Vec<(u64, String)> = log
        .commits
        .range(start..)
        .map(|(v, k)| (*v, k.clone()))
        .collect();
    if from.is_none() && v.first().is_none_or(|(first, _)| *first != 0) {
        return Err(CoreError::corrupt(
            "delta",
            "_delta_log",
            "no checkpoint and no commit 0: the log cannot be replayed",
        ));
    }
    for (expect, (n, _)) in (start..).zip(&v) {
        if *n != expect {
            return Err(CoreError::corrupt(
                "delta",
                "_delta_log",
                format!("commit {expect} is missing (the log jumps to {n})"),
            ));
        }
    }
    Ok(v)
}

// ---------------------------------------------------------------------------
// Actions and replay
// ---------------------------------------------------------------------------

/// A deletion vector descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dv {
    pub storage_type: String,
    pub path_or_inline: String,
    pub offset: Option<u64>,
    pub size_in_bytes: u64,
    pub cardinality: u64,
}

impl Dv {
    pub(crate) fn parse(j: &Json) -> Option<Self> {
        Some(Self {
            storage_type: j.get("storageType")?.as_str()?.to_string(),
            path_or_inline: j.get("pathOrInlineDv")?.as_str()?.to_string(),
            offset: j.get("offset").and_then(Json::as_u64),
            size_in_bytes: j.get("sizeInBytes").and_then(Json::as_u64).unwrap_or(0),
            cardinality: j.get("cardinality").and_then(Json::as_u64).unwrap_or(0),
        })
    }

    /// The protocol's unique id of the vector.
    pub fn unique_id(&self) -> String {
        match self.offset {
            Some(o) => format!("{}{}@{o}", self.storage_type, self.path_or_inline),
            None => format!("{}{}", self.storage_type, self.path_or_inline),
        }
    }

    /// The file holding the vector, relative to the table root or an
    /// absolute URI; `None` when inline.
    pub fn file(&self) -> Option<String> {
        match self.storage_type.as_str() {
            "u" => {
                let p = &self.path_or_inline;
                let cut = p.len().checked_sub(20)?;
                let (prefix, enc) = (p.get(..cut)?, p.get(cut..)?);
                let uuid = z85_uuid(enc)?;
                Some(if prefix.is_empty() {
                    format!("deletion_vector_{uuid}.bin")
                } else {
                    format!("{prefix}/deletion_vector_{uuid}.bin")
                })
            }
            "p" => Some(self.path_or_inline.clone()),
            _ => None,
        }
    }
}

const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Decode Z85 (ZeroMQ base-85) text.
pub fn z85_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(5) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 5 * 4);
    for chunk in s.as_bytes().chunks(5) {
        let mut v: u64 = 0;
        for c in chunk {
            let d = Z85.iter().position(|z| z == c)? as u64;
            v = v * 85 + d;
        }
        out.extend_from_slice(&u32::try_from(v).ok()?.to_be_bytes());
    }
    Some(out)
}

/// A UUID written as 20 Z85 characters, hyphenated.
fn z85_uuid(s: &str) -> Option<String> {
    let b = z85_decode(s).filter(|b| b.len() == 16)?;
    let h = hex::encode(b);
    Some(format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    ))
}

/// An `add` (or a `remove`, with its deletion time) of one file.
#[derive(Debug, Clone)]
struct FileAction {
    /// The path as the log writes it (URL-encoded).
    path: String,
    partition: BTreeMap<String, Option<String>>,
    size: Option<u64>,
    mtime: Option<i64>,
    num_records: Option<u64>,
    dv: Option<Dv>,
    deletion_ts: Option<i64>,
    /// The commit that wrote it (`None` from a checkpoint).
    version: Option<u64>,
    /// The column statistics an `add` carries (`stats`, else
    /// `stats_parsed`, as JSON text), for a table modelled from its log.
    col_stats: Option<Box<str>>,
}

impl FileAction {
    fn parse(j: &Json, version: Option<u64>) -> Option<Self> {
        let stats = match j.get("stats") {
            Some(Json::String(s)) => serde_json::from_str::<Json>(s).ok(),
            _ => j.get("stats_parsed").filter(|v| v.is_object()).cloned(),
        };
        let col_stats = stats
            .as_ref()
            .filter(|s| s.get("minValues").is_some() || s.get("nullCount").is_some())
            .map(|s| match j.get("stats") {
                Some(Json::String(t)) => t.as_str().into(),
                _ => s.to_string().into_boxed_str(),
            });
        Some(Self {
            path: j.get("path")?.as_str()?.to_string(),
            partition: j
                .get("partitionValues")
                .and_then(Json::as_object)
                .map(|o| {
                    o.iter()
                        .map(|(k, v)| (k.clone(), v.as_str().map(str::to_string)))
                        .collect()
                })
                .unwrap_or_default(),
            size: j.get("size").and_then(Json::as_u64),
            mtime: j.get("modificationTime").and_then(Json::as_i64),
            num_records: stats
                .as_ref()
                .and_then(|s| s.get("numRecords"))
                .and_then(Json::as_u64),
            dv: j.get("deletionVector").and_then(Dv::parse),
            deletion_ts: j.get("deletionTimestamp").and_then(Json::as_i64),
            version,
            col_stats,
        })
    }

    /// Reconciliation key: the decoded path and the vector's unique id.
    fn key(&self) -> (String, Option<String>) {
        (decode(&self.path), self.dv.as_ref().map(Dv::unique_id))
    }
}

pub(crate) fn decode(p: &str) -> String {
    percent_encoding::percent_decode_str(p)
        .decode_utf8_lossy()
        .into_owned()
}

/// One commit's `commitInfo`.
#[derive(Debug, Clone, Default)]
struct CommitInfo {
    timestamp: Option<i64>,
    operation: Option<String>,
    engine: Option<String>,
}

/// Table state after replaying a log segment.
#[derive(Debug, Default)]
struct Replay {
    protocol: Option<Json>,
    metadata: Option<Json>,
    live: BTreeMap<(String, Option<String>), FileAction>,
    tombstones: BTreeMap<(String, Option<String>), FileAction>,
    domains: BTreeMap<String, String>,
    commits: BTreeMap<u64, CommitInfo>,
    sidecars: Vec<String>,
}

impl Replay {
    fn apply(&mut self, a: &Json, version: Option<u64>) {
        let Some(o) = a.as_object() else { return };
        for (kind, body) in o {
            match kind.as_str() {
                "add" => {
                    if let Some(f) = FileAction::parse(body, version) {
                        let k = f.key();
                        // A file is live once: a writer that skipped the
                        // `remove` of its previous vector loses that one.
                        let stale: Vec<_> = self
                            .live
                            .range((k.0.clone(), None)..)
                            .take_while(|((p, _), _)| *p == k.0)
                            .map(|(key, _)| key.clone())
                            .collect();
                        for s in stale {
                            self.live.remove(&s);
                        }
                        self.tombstones.remove(&k);
                        self.live.insert(k, f);
                    }
                }
                "remove" => {
                    if let Some(mut f) = FileAction::parse(body, version) {
                        f.col_stats = None;
                        let k = f.key();
                        self.live.remove(&k);
                        self.tombstones.insert(k, f);
                    }
                }
                "metaData" => self.metadata = Some(body.clone()),
                "protocol" => self.protocol = Some(body.clone()),
                "domainMetadata" => {
                    let Some(d) = body.get("domain").and_then(Json::as_str) else {
                        continue;
                    };
                    if body.get("removed").and_then(Json::as_bool) == Some(true) {
                        self.domains.remove(d);
                    } else {
                        let c = body
                            .get("configuration")
                            .and_then(Json::as_str)
                            .unwrap_or_default();
                        self.domains.insert(d.to_string(), c.to_string());
                    }
                }
                "commitInfo" => {
                    if let Some(v) = version {
                        let s = |k: &str| body.get(k).and_then(Json::as_str).map(str::to_string);
                        self.commits.insert(
                            v,
                            CommitInfo {
                                timestamp: body
                                    .get("inCommitTimestamp")
                                    .and_then(Json::as_i64)
                                    .or_else(|| body.get("timestamp").and_then(Json::as_i64)),
                                operation: s("operation"),
                                engine: s("engineInfo").or_else(|| s("clientVersion")),
                            },
                        );
                    }
                }
                "sidecar" => {
                    if let Some(p) = body.get("path").and_then(Json::as_str) {
                        self.sidecars.push(p.to_string());
                    }
                }
                _ => {}
            }
        }
    }
}

/// Refuse a protocol this reader does not fully understand. Returns the
/// reader features the table declares.
pub fn check_protocol(p: &Json) -> Result<Vec<String>> {
    let reader = p
        .get("minReaderVersion")
        .and_then(Json::as_i64)
        .unwrap_or(1);
    if reader > MAX_READER_VERSION {
        return Err(CoreError::Unsupported(format!(
            "Delta reader protocol version {reader} (Corecut reads up to {MAX_READER_VERSION})"
        )));
    }
    let features: Vec<String> = p
        .get("readerFeatures")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|f| f.as_str().map(str::to_string))
        .collect();
    if let Some(f) = features
        .iter()
        .find(|f| !READER_FEATURES.contains(&f.as_str()))
    {
        return Err(CoreError::Unsupported(format!(
            "Delta reader feature `{f}` is not supported; Corecut refuses to analyse the table rather than misread it"
        )));
    }
    Ok(features)
}

/// A Spark calendar interval (`interval 1 week`, `interval 36 hours`,
/// `7 days`) in milliseconds.
pub fn parse_interval_ms(s: &str) -> Option<i64> {
    let lower = s.trim().to_ascii_lowercase();
    let mut words = lower
        .strip_prefix("interval")
        .unwrap_or(&lower)
        .split_whitespace();
    let mut total: i64 = 0;
    let mut any = false;
    while let Some(n) = words.next() {
        let n: i64 = n.parse().ok()?;
        let unit = words.next()?;
        let ms: i64 = match unit.trim_end_matches('s') {
            "week" => 7 * 86_400_000,
            "day" => 86_400_000,
            "hour" => 3_600_000,
            "minute" => 60_000,
            "second" => 1_000,
            "millisecond" => 1,
            "microsecond" => 0,
            _ => return None,
        };
        total = total.checked_add(n.checked_mul(ms)?)?;
        any = true;
    }
    any.then_some(total)
}

// ---------------------------------------------------------------------------
// Schema and column mapping
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(super) enum SType {
    Prim(String),
    Struct(Vec<SNode>),
    Array(Box<SType>),
    Map(Box<SType>, Box<SType>),
}

/// A struct field of the table schema.
#[derive(Debug, Clone)]
pub(super) struct SNode {
    pub(super) logical: String,
    pub(super) physical: String,
    pub(super) id: Option<i32>,
    pub(super) ty: SType,
}

fn parse_type(t: &Json, mapped: bool) -> SType {
    match t {
        Json::String(s) => SType::Prim(s.clone()),
        Json::Object(o) => match o.get("type").and_then(Json::as_str).unwrap_or("") {
            "struct" => SType::Struct(parse_fields(o.get("fields"), mapped)),
            "array" => SType::Array(Box::new(
                o.get("elementType")
                    .map_or(SType::Prim(String::new()), |e| parse_type(e, mapped)),
            )),
            "map" => SType::Map(
                Box::new(
                    o.get("keyType")
                        .map_or(SType::Prim(String::new()), |e| parse_type(e, mapped)),
                ),
                Box::new(
                    o.get("valueType")
                        .map_or(SType::Prim(String::new()), |e| parse_type(e, mapped)),
                ),
            ),
            other => SType::Prim(other.to_string()),
        },
        _ => SType::Prim(String::new()),
    }
}

fn parse_fields(fields: Option<&Json>, mapped: bool) -> Vec<SNode> {
    fields
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let logical = f.get("name")?.as_str()?.to_string();
            let meta = f.get("metadata");
            let physical = meta
                .and_then(|m| m.get("delta.columnMapping.physicalName"))
                .and_then(Json::as_str)
                .filter(|_| mapped)
                .map_or_else(|| logical.clone(), str::to_string);
            let id = meta
                .and_then(|m| m.get("delta.columnMapping.id"))
                .and_then(Json::as_i64)
                .filter(|_| mapped)
                .and_then(|v| i32::try_from(v).ok());
            Some(SNode {
                logical,
                physical,
                id,
                ty: parse_type(f.get("type").unwrap_or(&Json::Null), mapped),
            })
        })
        .collect()
}

/// Sort-key kind of a Delta primitive type.
pub fn delta_key_kind(t: &str) -> KeyKind {
    match t {
        "boolean" => KeyKind::Bool,
        "byte" | "short" | "integer" | "long" => KeyKind::Int,
        "float" | "double" => KeyKind::Float,
        "date" | "timestamp" | "timestamp_ntz" => KeyKind::Temporal,
        "string" | "binary" => KeyKind::Bytes,
        t if t.starts_with("decimal") => KeyKind::Decimal,
        _ => KeyKind::Unsupported,
    }
}

fn register_type(b: &mut Builder, ty: &SType, name: &str, path: &str, id: Option<i32>) {
    match ty {
        SType::Prim(t) => {
            b.fields.register(
                id,
                field_row(
                    name,
                    path,
                    &format!("delta:{t}"),
                    Some(t.clone()),
                    delta_key_kind(t),
                ),
            );
        }
        SType::Struct(fs) => {
            for f in fs {
                register_type(b, &f.ty, &f.logical, &join(path, &f.logical), f.id);
            }
        }
        SType::Array(e) => register_type(b, e, "element", &join(path, "element"), None),
        SType::Map(k, v) => {
            register_type(b, k, "key", &join(path, "key"), None);
            register_type(b, v, "value", &join(path, "value"), None);
        }
    }
}

fn join(path: &str, seg: &str) -> String {
    if path.is_empty() {
        seg.to_string()
    } else {
        format!("{path}.{seg}")
    }
}

/// A Parquet leaf column mapped onto the table schema.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Leaf {
    name: String,
    path: String,
    id: Option<i32>,
    prim: String,
}

/// Map a Parquet column path (physical names, `list.element`,
/// `key_value.key` wrappers) to its logical path in the schema.
fn translate(fields: &[SNode], physical: &[&str]) -> Option<Leaf> {
    let mut out = Vec::new();
    tr_fields(fields, physical, &mut out)
}

fn tr_fields(fields: &[SNode], segs: &[&str], out: &mut Vec<String>) -> Option<Leaf> {
    let (first, rest) = segs.split_first()?;
    let f = fields.iter().find(|f| f.physical == *first)?;
    out.push(f.logical.clone());
    tr_type(&f.ty, rest, out, f.id)
}

fn tr_type(ty: &SType, segs: &[&str], out: &mut Vec<String>, id: Option<i32>) -> Option<Leaf> {
    match ty {
        SType::Prim(t) => segs.is_empty().then(|| Leaf {
            name: out.last().cloned().unwrap_or_default(),
            path: out.join("."),
            id,
            prim: t.clone(),
        }),
        SType::Struct(fs) => tr_fields(fs, segs, out),
        SType::Array(e) => {
            // `list.element` (standard), `array`, or `bag.array_element`.
            let mut s = segs;
            while let Some((h, r)) = s.split_first() {
                if !matches!(*h, "list" | "bag" | "element" | "array" | "array_element") {
                    break;
                }
                s = r;
                if *h != "list" && *h != "bag" {
                    break;
                }
            }
            out.push("element".into());
            tr_type(e, s, out, None)
        }
        SType::Map(k, v) => {
            let mut s = segs;
            if let Some((h, r)) = s.split_first()
                && matches!(*h, "key_value" | "map")
            {
                s = r;
            }
            let (h, r) = s.split_first()?;
            match *h {
                "key" => {
                    out.push("key".into());
                    tr_type(k, r, out, None)
                }
                "value" => {
                    out.push("value".into());
                    tr_type(v, r, out, None)
                }
                _ => None,
            }
        }
    }
}

/// A partition value from the log, typed by its column's Delta type.
/// Per the Delta protocol, `null` and `""` both encode a null partition value.
fn typed_partition_value(v: Option<&str>, ty: Option<&str>) -> Json {
    let Some(v) = v.filter(|s| !s.is_empty()) else {
        return Json::Null;
    };
    match ty.unwrap_or("string") {
        "byte" | "short" | "integer" | "long" => v
            .parse::<i64>()
            .map_or_else(|_| Json::String(v.into()), Json::from),
        "float" | "double" => v
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(|| Json::String(v.into()), Json::Number),
        "boolean" => match v {
            "true" => Json::Bool(true),
            "false" => Json::Bool(false),
            _ => Json::String(v.into()),
        },
        _ => Json::String(v.into()),
    }
}

/// The logical columns `delta.clustering` names (each a list of physical
/// name parts).
fn clustering_columns(fields: &[SNode], config: &str) -> Vec<String> {
    let Ok(j) = serde_json::from_str::<Json>(config) else {
        return Vec::new();
    };
    j.get("clusteringColumns")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let parts: Vec<&str> = match c {
                Json::Array(a) => a.iter().filter_map(Json::as_str).collect(),
                Json::String(s) => s.split('.').collect(),
                _ => return None,
            };
            translate(fields, &parts).map(|l| l.path)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Table scan
// ---------------------------------------------------------------------------

/// The log segment that was read.
struct Segment {
    checkpoint: Option<Checkpoint>,
    commits: Vec<(u64, String)>,
}

/// Read a checkpoint's parts and sidecars into `r`. Returns the keys read.
async fn read_checkpoint(
    ctx: &ScanCtx<'_>,
    cp: &Checkpoint,
    r: &mut Replay,
) -> Result<Vec<String>> {
    let parts = ctx
        .probe_all(cp.keys.clone(), |k| async move {
            let b = read_whole(ctx, &k).await?;
            if k.ends_with(".json") {
                json_actions(&b, &k)
            } else {
                parquet_actions(b, &k)
            }
        })
        .await?;
    let mut read = cp.keys.clone();
    for (_, actions) in parts {
        for a in actions? {
            r.apply(&a, None);
        }
    }
    let sidecars: Vec<String> = std::mem::take(&mut r.sidecars)
        .into_iter()
        .map(|p| {
            if p.contains("://") || p.starts_with('/') {
                ctx.resolve(&p).map(|k| decode(&k)).ok_or_else(|| {
                    CoreError::Unsupported(format!("sidecar {} is in another store", scrub(&p)))
                })
            } else {
                Ok(ctx.key(&format!("_delta_log/_sidecars/{}", decode(&p))))
            }
        })
        .collect::<Result<_>>()?;
    let sides = ctx
        .probe_all(sidecars.clone(), |k| async move {
            let b = read_whole(ctx, &k).await?;
            if k.ends_with(".json") {
                json_actions(&b, &k)
            } else {
                parquet_actions(b, &k)
            }
        })
        .await?;
    for (_, actions) in sides {
        for a in actions? {
            // Sidecars hold file actions only.
            if a.get("add").is_some() || a.get("remove").is_some() {
                r.apply(&a, None);
            }
        }
    }
    read.extend(sidecars);
    Ok(read)
}

/// Pick the newest complete checkpoint that reads, with the commits after
/// it; fall back to older checkpoints, then to a replay from commit 0.
async fn replay_log(
    ctx: &ScanCtx<'_>,
    b: &mut Builder,
    log: &LogListing,
    hint: Option<&Json>,
) -> Result<(Segment, Replay, Vec<String>)> {
    let hinted = hint.and_then(|h| h.get("version")).and_then(Json::as_u64);
    if let Some(v) = hinted
        && !log.checkpoints.iter().any(|c| c.version == v)
    {
        b.warn(
            warn::DELTA_CHECKPOINT_FALLBACK,
            format!("_last_checkpoint names version {v}, which has no complete checkpoint; the newest complete one was used"),
        );
    }
    let mut last_err: Option<CoreError> = None;
    let mut tried: BTreeSet<u64> = BTreeSet::new();
    for cp in &log.checkpoints {
        // One attempt per version (the best kind sorts first).
        if !tried.insert(cp.version) {
            continue;
        }
        let commits = match commits_after(log, Some(cp.version)) {
            Ok(c) => c,
            Err(e) => {
                last_err = Some(e);
                continue;
            }
        };
        let mut r = Replay::default();
        match read_checkpoint(ctx, cp, &mut r).await {
            Ok(read) => {
                return Ok((
                    Segment {
                        checkpoint: Some(cp.clone()),
                        commits,
                    },
                    r,
                    read,
                ));
            }
            Err(e @ (CoreError::Cancelled | CoreError::BudgetExceeded(_))) => return Err(e),
            Err(e) => {
                b.warn(
                    warn::DELTA_CHECKPOINT_FALLBACK,
                    format!(
                        "checkpoint {} unreadable ({}); an older state was replayed",
                        cp.version,
                        e.code()
                    ),
                );
                last_err = Some(e);
            }
        }
    }
    match commits_after(log, None) {
        Ok(commits) => Ok((
            Segment {
                checkpoint: None,
                commits,
            },
            Replay::default(),
            Vec::new(),
        )),
        Err(e) => Err(last_err.unwrap_or(e)),
    }
}

/// Scan a Delta table.
pub async fn scan_table(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<()> {
    let log = list_log(ctx);
    if log.commits.is_empty() && log.checkpoints.is_empty() {
        return Err(CoreError::corrupt(
            "delta",
            &ctx.root_key,
            "_delta_log holds no commit or checkpoint",
        ));
    }
    let last_key = ctx.key("_delta_log/_last_checkpoint");
    let hint: Option<Json> = if ctx.listed(&last_key).is_some() {
        match read_whole(ctx, &last_key).await {
            Ok(bytes) => serde_json::from_slice(&bytes).ok(),
            Err(e @ (CoreError::Cancelled | CoreError::BudgetExceeded(_))) => return Err(e),
            Err(_) => None,
        }
    } else {
        None
    };
    if ctx.opts.dry_run {
        let cp = log.checkpoints.first();
        let commits = commits_after(&log, cp.map(|c| c.version)).unwrap_or_default();
        let n = (1 + cp.map_or(0, |c| c.keys.len()) + commits.len()) as u64;
        b.dry_run = Some(DryRunEstimate {
            objects_listed: ctx.listing.len() as u64,
            files_to_probe: 0,
            metadata_objects: n,
            estimated_requests: n,
            estimated_wire_bytes: 0,
        });
        return Ok(());
    }
    let (segment, mut replay, mut log_read) = replay_log(ctx, b, &log, hint.as_ref()).await?;
    let commit_bytes = ctx
        .probe_all(segment.commits.clone(), |(_, k)| async move {
            let bytes = read_whole(ctx, &k).await?;
            json_actions(&bytes, &k)
        })
        .await?;
    for ((v, k), actions) in commit_bytes {
        for a in actions? {
            replay.apply(&a, Some(v));
        }
        log_read.push(k);
    }
    if hint.is_some() {
        log_read.push(last_key);
    }
    let latest = segment
        .commits
        .last()
        .map(|(v, _)| *v)
        .or(segment.checkpoint.as_ref().map(|c| c.version))
        .unwrap_or(0);
    let checksum = ctx
        .listing
        .iter()
        .filter_map(|e| {
            ctx.rel(&e.key)?
                .strip_prefix("_delta_log/")?
                .strip_suffix(".crc")
        })
        .filter_map(|n| n.parse::<u64>().ok())
        .max();
    if let Some(v) = checksum.filter(|v| *v > latest) {
        b.newest_version_lost(&format!(
            "version {v} has a checksum file, and its commit is gone"
        ));
    }

    // Protocol first: nothing is reported of a table this reader cannot read.
    let protocol = replay
        .protocol
        .clone()
        .ok_or_else(|| CoreError::corrupt("delta", &ctx.root_key, "no protocol action"))?;
    let features = check_protocol(&protocol)?;
    let md = replay
        .metadata
        .clone()
        .ok_or_else(|| CoreError::corrupt("delta", &ctx.root_key, "no metaData action"))?;
    let reader = protocol
        .get("minReaderVersion")
        .and_then(Json::as_i64)
        .unwrap_or(1);
    let writer = protocol
        .get("minWriterVersion")
        .and_then(Json::as_i64)
        .unwrap_or(2);
    b.format_version = format!("{reader}/{writer}");
    b.current_snapshot_id = Some(latest as i64);
    b.metadata_resolution = Some(match &segment.checkpoint {
        Some(cp) => format!(
            "checkpoint {} ({}) + {} commit(s)",
            cp.version,
            match cp.kind {
                CpKind::Classic => "classic",
                CpKind::Multi => "multi-part",
                CpKind::V2 => "v2",
            },
            segment.commits.len()
        ),
        None => format!("log replay of {} commit(s)", segment.commits.len()),
    });

    let config = md.get("configuration").and_then(Json::as_object);
    let conf = |k: &str| config.and_then(|c| c.get(k)).and_then(Json::as_str);
    let mapped = matches!(conf("delta.columnMapping.mode"), Some("name" | "id"));
    let schema: Json = md
        .get("schemaString")
        .and_then(Json::as_str)
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| CoreError::corrupt("delta", &ctx.root_key, format!("schemaString: {e}")))?
        .unwrap_or(Json::Null);
    let fields = parse_fields(schema.get("fields"), mapped);
    for f in &fields {
        register_type(b, &f.ty, &f.logical, &f.logical, f.id);
    }
    let schema_ids = b.fields.ids();
    let variant =
        features.iter().any(|f| f == "variantType") || schema.to_string().contains("\"variant\"");
    if variant {
        b.warn(
            warn::DELTA_RECOGNIZED_ONLY,
            "variant columns are recognised but not analysed",
        );
    }
    // Liquid clustering columns are the table's query keys.
    if let Some(c) = replay.domains.get("delta.clustering") {
        for path in clustering_columns(&fields, c) {
            if let Some(id) = b.fields.id_for_path(&path)
                && !b.table_keys.iter().any(|k| k.field_id == id)
            {
                b.table_keys.push(crate::keys::TableKey {
                    field_id: id,
                    source: crate::keys::KeySource::Clustering,
                });
            }
        }
    }
    let retention_ms = conf("delta.deletedFileRetentionDuration")
        .and_then(parse_interval_ms)
        .unwrap_or(DEFAULT_RETENTION_MS)
        .max(0);
    // VACUUM leaves alone what is younger than the retention: so does R9.
    b.orphan_grace_hours = Some(
        ctx.opts
            .orphan_grace_hours
            .max(retention_ms as u64 / 3_600_000),
    );
    let uniform = conf("delta.universalFormat.enabledFormats")
        .is_some_and(|f| f.to_ascii_lowercase().contains("iceberg"));

    // History: the commits read, and the older commits still listed.
    for (v, k) in &log.commits {
        let info = replay.commits.get(v).cloned().unwrap_or_default();
        b.snapshots.push(SnapshotRow {
            snapshot_id: *v as i64,
            parent_id: v
                .checked_sub(1)
                .filter(|p| log.commits.contains_key(p))
                .map(|p| p as i64),
            sequence_number: Some(*v as i64),
            timestamp_ms: info
                .timestamp
                .or_else(|| ctx.listed(k).and_then(|e| e.mtime_ms)),
            operation: info.operation,
            is_current: *v == latest,
            refs: Vec::new(),
        });
    }

    // Partition columns by physical name -> (logical name, type).
    let part_cols: HashMap<String, (String, Option<String>)> = fields
        .iter()
        .map(|f| {
            let ty = match &f.ty {
                SType::Prim(t) => Some(t.clone()),
                _ => None,
            };
            (f.physical.clone(), (f.logical.clone(), ty))
        })
        .collect();
    let partition_json = |p: &BTreeMap<String, Option<String>>| -> Option<String> {
        if p.is_empty() {
            return None;
        }
        let m: serde_json::Map<String, Json> = p
            .iter()
            .map(|(k, v)| {
                let (name, ty) = part_cols
                    .get(k)
                    .map_or((k.clone(), None), |(n, t)| (n.clone(), t.as_deref()));
                (name, typed_partition_value(v.as_deref(), ty))
            })
            .collect();
        Some(Json::Object(m).to_string())
    };
    let resolve = |p: &str| -> Option<String> {
        if p.contains("://") || p.to_ascii_lowercase().starts_with("file:") {
            ctx.resolve(p).map(|k| decode(&k))
        } else {
            Some(ctx.key(&decode(p)))
        }
    };
    let display = |key: &Option<String>, raw: &str| {
        key.as_deref()
            .and_then(|k| ctx.rel(k))
            .map(str::to_string)
            .unwrap_or_else(|| decode(raw))
    };

    // A large table is modelled from its log's file statistics, with the
    // footers of a sample (as a large Iceberg table from its manifests).
    let live_files = replay.live.len() as u64;
    let stats_plan = (!ctx.opts.full_footers
        && live_files > super::manifest_stats::MANIFEST_FIRST_FILES)
        .then(|| {
            let partition_cols: BTreeSet<String> = md
                .get("partitionColumns")
                .and_then(Json::as_array)
                .into_iter()
                .flatten()
                .filter_map(Json::as_str)
                .map(|p| {
                    part_cols
                        .get(p)
                        .map_or_else(|| p.to_string(), |(n, _)| n.clone())
                })
                .collect();
            super::delta_stats::plan(
                b,
                &fields,
                &partition_cols,
                &ctx.opts.keys,
                &|k| conf(k).map(str::to_string),
                (ctx.opts.footer_sample as f64 / live_files as f64).min(1.0),
            )
        });
    let mut modelled: Vec<super::delta_stats::FileBounds> = Vec::new();
    let mut ref_keys: BTreeSet<String> = BTreeSet::new();
    let mut probes: Vec<(u64, String, u64)> = Vec::new();
    let mut engine_of: HashMap<u64, String> = HashMap::new();
    let mut external = false;
    // DV file key -> (display path, size, live cardinality, targets, live?).
    struct DvFile {
        rel: String,
        size: u64,
        rows: u64,
        targets: BTreeSet<u64>,
        live: bool,
    }
    let mut dv_files: BTreeMap<String, DvFile> = BTreeMap::new();
    let mut add_dv = |dv: &Dv, frag: Option<u64>, live: bool, external: &mut bool| {
        let Some(f) = dv.file() else { return };
        let Some(key) = resolve(&f) else {
            *external = true;
            return;
        };
        let rel = display(&Some(key.clone()), &f);
        let e = dv_files.entry(key.clone()).or_insert_with(|| DvFile {
            rel,
            size: ctx.listed(&key).map_or(0, |l| l.size),
            rows: 0,
            targets: BTreeSet::new(),
            live: false,
        });
        if ctx.listed(&key).is_none() {
            e.size = e
                .size
                .max(dv.offset.unwrap_or(1).saturating_add(dv.size_in_bytes));
        }
        if live {
            e.live = true;
            e.rows += dv.cardinality;
            e.targets.extend(frag);
        }
    };

    for a in replay.live.values() {
        let key = resolve(&a.path);
        if key.as_deref().is_none_or(|k| ctx.rel(k).is_none()) {
            external = true;
        }
        let listed = key.as_deref().and_then(|k| ctx.listed(k));
        if let Some(k) = &key {
            ref_keys.insert(k.clone());
        }
        let rows = a.num_records;
        let size = listed.map(|l| l.size).or(a.size).unwrap_or(0);
        let id = b.add_file(FileRow {
            file_id: 0,
            fragment_id: None,
            path: scrub(&display(&key, &a.path)),
            kind: FileKind::Data,
            reachability: Reachability::Active,
            size_bytes: size,
            meta_bytes: None,
            row_count: rows,
            mtime_ms: listed.and_then(|l| l.mtime_ms).or(a.mtime),
            writer: None,
            format_version: None,
            encryption: Encryption::None,
            tombstoned_bytes: 0,
            lineage_bytes: 0,
            probe: ProbeStatus::NotProbed,
        });
        b.files[id as usize].fragment_id = Some(id);
        b.fragments.push(FragmentRow {
            fragment_id: id,
            partition: partition_json(&a.partition),
            row_count: rows.unwrap_or(0),
            deleted_rows: a.dv.as_ref().map_or(0, |d| d.cardinality),
            has_index_coverage: None,
        });
        if let Some(dv) = &a.dv {
            add_dv(dv, Some(id), true, &mut external);
        }
        if let Some(e) = a
            .version
            .and_then(|v| replay.commits.get(&v))
            .and_then(|c| c.engine.clone())
        {
            engine_of.insert(id, e);
        }
        match &key {
            Some(k) => match (&stats_plan, &a.col_stats, rows) {
                (Some(p), Some(st), Some(n)) if !super::manifest_stats::sampled(k, p.rate) => {
                    modelled.push(p.file(id, n, st));
                }
                _ => probes.push((id, k.clone(), size)),
            },
            None => {
                b.files[id as usize].probe =
                    ProbeStatus::Skipped("data file in another store".into());
            }
        }
    }
    for a in replay.live.values_mut() {
        a.col_stats = None;
    }
    // Removed files the retention still protects: time travel reads them.
    let live_paths: BTreeSet<&str> = replay.live.keys().map(|(p, _)| p.as_str()).collect();
    let now = ctx.now_ms;
    let protected = |t: &FileAction| t.deletion_ts.is_none_or(|ts| now - ts < retention_ms);
    let mut historical_seen: BTreeSet<String> = BTreeSet::new();
    for ((path, _), t) in &replay.tombstones {
        if !protected(t) {
            continue;
        }
        if let Some(dv) = &t.dv {
            add_dv(dv, None, false, &mut external);
        }
        if live_paths.contains(path.as_str()) {
            continue;
        }
        let key = resolve(&t.path);
        let listed = key.as_deref().and_then(|k| ctx.listed(k));
        // Without a full listing, its existence is taken on trust.
        if listed.is_none() && !ctx.opts.skip_orphans {
            continue;
        }
        let Some(k) = key.clone() else { continue };
        if !historical_seen.insert(k.clone()) {
            continue;
        }
        ref_keys.insert(k);
        b.add_file(FileRow {
            file_id: 0,
            fragment_id: None,
            path: scrub(&display(&key, &t.path)),
            kind: FileKind::Data,
            reachability: Reachability::HistoricalOnly,
            size_bytes: listed.map(|l| l.size).or(t.size).unwrap_or(0),
            meta_bytes: None,
            row_count: t.num_records,
            mtime_ms: listed.and_then(|l| l.mtime_ms).or(t.mtime),
            writer: None,
            format_version: None,
            encryption: Encryption::None,
            tombstoned_bytes: 0,
            lineage_bytes: 0,
            probe: ProbeStatus::NotProbed,
        });
    }
    for (key, d) in dv_files {
        if !d.live && ctx.listed(&key).is_none() && !ctx.opts.skip_orphans {
            continue;
        }
        ref_keys.insert(key.clone());
        let id = b.add_file(FileRow {
            file_id: 0,
            fragment_id: None,
            path: scrub(&d.rel),
            kind: FileKind::DeletionVector,
            reachability: if d.live {
                Reachability::Active
            } else {
                Reachability::HistoricalOnly
            },
            size_bytes: d.size,
            meta_bytes: None,
            row_count: Some(d.rows),
            mtime_ms: ctx.listed(&key).and_then(|l| l.mtime_ms),
            writer: None,
            format_version: None,
            encryption: Encryption::None,
            tombstoned_bytes: 0,
            lineage_bytes: 0,
            probe: ProbeStatus::NotProbed,
        });
        match d.targets.len() {
            0 => {}
            1 => b.files[id as usize].fragment_id = d.targets.first().copied(),
            // Its rows are already charged to each data file.
            _ => b.files[id as usize].probe = ProbeStatus::Skipped(super::iceberg::SPREAD.into()),
        }
    }
    if external {
        b.warn(
            warn::EXTERNAL_DATA_LOCATION,
            "the Delta log references files outside the table location (a shallow clone?)",
        );
    }

    // Everything else that was listed.
    let log_active: BTreeSet<String> = log_read.into_iter().collect();
    b.add_listed(
        ctx,
        Classifier(Arc::new(move |e, rel| {
            if ref_keys.contains(&e.key) {
                Listed::Skip
            } else if rel.starts_with("_delta_log/") {
                // Older commits and checkpoints serve time travel until
                // log cleanup removes them.
                Listed::Fixed(
                    FileKind::Metadata,
                    if log_active.contains(&e.key) {
                        Reachability::Active
                    } else {
                        Reachability::HistoricalOnly
                    },
                )
            } else if uniform && rel.starts_with("metadata/") {
                // UniForm's Iceberg metadata, which the Delta log does not name.
                Listed::Fixed(FileKind::Metadata, Reachability::Active)
            } else if hidden_path(rel) {
                // VACUUM never deletes these (`_change_data`, temporaries).
                Listed::Skip
            } else if rel
                .rsplit('/')
                .next()
                .is_some_and(|n| n.starts_with("deletion_vector_"))
            {
                Listed::Unreferenced(FileKind::DeletionVector)
            } else {
                Listed::Unreferenced(FileKind::Other)
            }
        })),
    );

    // Footers of the live data files, column names mapped back to logical
    // ones; the page indexes of the query keys known now come with them.
    let page_keys = super::parquet::PageKeys::new(
        super::delta_stats::physical_paths(b, &fields, &ctx.opts.keys),
        b.table_keys
            .iter()
            .map(|k| k.field_id)
            .filter(|id| mapped && FieldRegistry::is_explicit(*id))
            .collect::<Vec<_>>(),
    );
    let page_keys = &page_keys;
    let fields = Arc::new(fields);
    let mut mismatched: Vec<(u64, i32)> = Vec::new();
    ctx.probe_each(
        probes,
        |(_, key, size)| async move {
            super::parquet::read_footer(ctx, &key, size, None, page_keys).await
        },
        |(id, _, _), r| match r {
            Ok(None) => b.files[id as usize].probe = ProbeStatus::ZeroByte,
            Ok(Some((size, footer, pages))) => {
                let f = fields.clone();
                let widened = footer
                    .metadata
                    .as_ref()
                    .map(|md| widened_columns(md, &f))
                    .unwrap_or_default();
                super::parquet::add_footer_with(b, id, size, footer, pages, &move |md, reg| {
                    register_mapped(md, reg, &f, mapped)
                });
                for path in widened {
                    if let Some(fid) = b.fields.id_for_path(&path) {
                        mismatched.push((id, fid));
                    }
                }
            }
            Err(e) => b.record_failure(id, &e),
        },
    )
    .await?;
    super::parquet::finish_pages(ctx, b).await?;
    if let Some(p) = &stats_plan {
        super::delta_stats::finish(b, p, modelled);
    }
    // A column whose files were written before its type was widened keeps
    // the old encoding of its bounds: no interval rather than a wrong one.
    if !mismatched.is_empty() {
        let set: BTreeSet<(u64, i32)> = mismatched.into_iter().collect();
        for c in &mut b.chunks {
            if set.contains(&(c.file_id, c.field_id)) {
                c.min_sort_key = None;
                c.max_sort_key = None;
            }
        }
    }
    if mapped {
        mark_dropped_columns(b, &schema_ids);
    }
    for (id, engine) in engine_of {
        let f = &mut b.files[id as usize];
        if f.writer.is_none() {
            f.writer = Some(engine);
        }
    }
    Ok(())
}

/// Register a footer's leaf columns under their logical names.
fn register_mapped(
    md: &ParquetMetaData,
    reg: &mut FieldRegistry,
    fields: &[SNode],
    mapped: bool,
) -> Vec<i32> {
    md.file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|d| {
            let parts = d.path().parts();
            let segs: Vec<&str> = parts.iter().map(String::as_str).collect();
            let logical = d.logical_type_ref().map(|l| format!("{l:?}")).or_else(|| {
                (d.converted_type() != parquet::basic::ConvertedType::NONE)
                    .then(|| d.converted_type().to_string())
            });
            let physical = d.physical_type().to_string();
            match translate(fields, &segs) {
                Some(leaf) => reg.register(
                    leaf.id,
                    field_row(
                        &leaf.name,
                        &leaf.path,
                        &physical,
                        logical,
                        super::parquet::key_kind(d),
                    ),
                ),
                None => {
                    let info = d.self_type().get_basic_info();
                    // A column dropped under column mapping keeps its id.
                    let id = (mapped && info.has_id()).then(|| info.id());
                    reg.register(
                        id,
                        field_row(
                            d.name(),
                            &parts.join("."),
                            &physical,
                            logical,
                            super::parquet::key_kind(d),
                        ),
                    )
                }
            }
        })
        .collect()
}

/// Logical paths of a footer's columns whose stored type sorts unlike the
/// table's type (a column widened since the file was written).
fn widened_columns(md: &ParquetMetaData, fields: &[SNode]) -> Vec<String> {
    md.file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .filter_map(|d| {
            let parts = d.path().parts();
            let segs: Vec<&str> = parts.iter().map(String::as_str).collect();
            let leaf = translate(fields, &segs)?;
            let want = delta_key_kind(&leaf.prim);
            let have = super::parquet::key_kind(d);
            (want != have && have != KeyKind::Unsupported).then_some(leaf.path)
        })
        .collect()
}

/// Columns still stored in data files but dropped from the schema (column
/// mapping keeps their field ids): dead bytes for R7.
fn mark_dropped_columns(b: &mut Builder, schema_ids: &BTreeSet<i32>) {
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

/// A path VACUUM skips: a segment starting with `.` or `_` that is not a
/// partition directory (`_k=v`).
fn hidden_path(rel: &str) -> bool {
    rel.split('/')
        .any(|seg| (seg.starts_with('.') || seg.starts_with('_')) && !seg.contains('='))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stats_parsed_cells_read_as_the_stats_text() {
        use arrow_array::{Date32Array, Decimal128Array, TimestampMillisecondArray};
        let d = Date32Array::from(vec![19_723]);
        assert_eq!(arrow_json(&d, 0), json!("2024-01-01"));
        let t = TimestampMillisecondArray::from(vec![1_704_067_200_123]).with_timezone("UTC");
        assert_eq!(arrow_json(&t, 0), json!("2024-01-01T00:00:00.123Z"));
        let ntz = arrow_array::TimestampMicrosecondArray::from(vec![-1]);
        assert_eq!(arrow_json(&ntz, 0), json!("1969-12-31T23:59:59.999999"));
        let dec = Decimal128Array::from(vec![-1250])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(arrow_json(&dec, 0), json!("-12.50"));
        assert_eq!(decimal_text(5, 3), "0.005");
    }

    #[test]
    fn log_names() {
        assert_eq!(
            parse_log_name("00000000000000000007.json"),
            Some(LogName::Commit(7))
        );
        assert_eq!(
            parse_log_name("00000000000000000010.checkpoint.parquet"),
            Some(LogName::Classic(10))
        );
        assert_eq!(
            parse_log_name("00000000000000000010.checkpoint.0000000002.0000000003.parquet"),
            Some(LogName::Multi(10, 2, 3))
        );
        assert_eq!(
            parse_log_name(
                "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"
            ),
            Some(LogName::V2(10))
        );
        assert_eq!(
            parse_log_name("00000000000000000001.00000000000000000009.compacted.json"),
            None
        );
        assert_eq!(parse_log_name("00000000000000000001.crc"), None);
        assert_eq!(parse_log_name("00000.json"), None);
    }

    #[test]
    fn z85_round_trip_of_the_protocol_example() {
        // The protocol's example: `ab^-aqEH.-t@S}K{vb[*k^` is a prefix `ab`
        // and the UUID d2c639aa-8816-431a-aaf6-d3fe2512ff61.
        let dv = Dv {
            storage_type: "u".into(),
            path_or_inline: "ab^-aqEH.-t@S}K{vb[*k^".into(),
            offset: Some(4),
            size_in_bytes: 40,
            cardinality: 6,
        };
        assert_eq!(
            dv.file().as_deref(),
            Some("ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin")
        );
        assert_eq!(dv.unique_id(), "uab^-aqEH.-t@S}K{vb[*k^@4");
        assert_eq!(
            z85_decode("HelloWorld"),
            Some(vec![0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B])
        );
    }

    #[test]
    fn later_actions_win_and_a_file_is_live_once() {
        let mut r = Replay::default();
        let dv = |c: u64| json!({"storageType": "i", "pathOrInlineDv": format!("v{c}"), "sizeInBytes": 1, "cardinality": c});
        r.apply(
            &json!({"add": {"path": "a%20b.parquet", "size": 1}}),
            Some(0),
        );
        r.apply(
            &json!({"add": {"path": "a%20b.parquet", "size": 1, "deletionVector": dv(3)}}),
            Some(1),
        );
        assert_eq!(r.live.len(), 1);
        let (k, f) = r.live.iter().next().unwrap();
        assert_eq!(k.0, "a b.parquet");
        assert_eq!(f.dv.as_ref().map(|d| d.cardinality), Some(3));
        r.apply(&json!({"remove": {"path": "a%20b.parquet", "deletionVector": dv(3), "deletionTimestamp": 5}}), Some(2));
        assert!(r.live.is_empty());
        assert_eq!(r.tombstones.len(), 1);
        r.apply(
            &json!({"add": {"path": "a%20b.parquet", "deletionVector": dv(3)}}),
            Some(3),
        );
        assert!(r.tombstones.is_empty(), "re-added: no longer a tombstone");
    }

    #[test]
    fn intervals() {
        assert_eq!(
            parse_interval_ms("interval 1 week"),
            Some(DEFAULT_RETENTION_MS)
        );
        assert_eq!(parse_interval_ms("interval 36 hours"), Some(36 * 3_600_000));
        assert_eq!(
            parse_interval_ms("interval 1 day 12 hours"),
            Some(36 * 3_600_000)
        );
        assert_eq!(parse_interval_ms("7 days"), Some(DEFAULT_RETENTION_MS));
        assert_eq!(parse_interval_ms("soon"), None);
    }

    #[test]
    fn protocol_allowlist() {
        let ok = serde_json::json!({"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors", "columnMapping", "v2Checkpoint"]});
        assert!(check_protocol(&ok).is_ok());
        let bad = serde_json::json!({"minReaderVersion": 3, "readerFeatures": ["catalogManaged"]});
        let e = check_protocol(&bad).unwrap_err();
        assert_eq!(e.code(), "E_UNSUPPORTED");
        assert!(e.to_string().contains("catalogManaged"));
        let v4 = serde_json::json!({"minReaderVersion": 4});
        assert_eq!(check_protocol(&v4).unwrap_err().code(), "E_UNSUPPORTED");
    }

    #[test]
    fn parquet_paths_map_to_logical_names() {
        let schema = serde_json::json!({"type": "struct", "fields": [
            {"name": "id", "type": "long", "metadata": {
                "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-a"}},
            {"name": "s", "type": {"type": "struct", "fields": [
                {"name": "x", "type": "string", "metadata": {
                    "delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "col-x"}}
            ]}, "metadata": {"delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "col-s"}},
            {"name": "tags", "type": {"type": "array", "elementType": "string"}, "metadata": {
                "delta.columnMapping.id": 4, "delta.columnMapping.physicalName": "col-t"}},
            {"name": "m", "type": {"type": "map", "keyType": "string", "valueType": "long"}, "metadata": {
                "delta.columnMapping.id": 5, "delta.columnMapping.physicalName": "col-m"}}
        ]});
        let f = parse_fields(schema.get("fields"), true);
        let t = |p: &[&str]| translate(&f, p).map(|l| (l.path, l.id));
        assert_eq!(t(&["col-a"]), Some(("id".into(), Some(1))));
        assert_eq!(t(&["col-s", "col-x"]), Some(("s.x".into(), Some(3))));
        assert_eq!(
            t(&["col-t", "list", "element"]),
            Some(("tags.element".into(), None))
        );
        assert_eq!(
            t(&["col-m", "key_value", "value"]),
            Some(("m.value".into(), None))
        );
        assert_eq!(t(&["col-gone"]), None);
        // Unmapped tables use their logical names physically.
        let plain = parse_fields(schema.get("fields"), false);
        assert_eq!(
            translate(&plain, &["id"]).map(|l| l.path),
            Some("id".into())
        );
    }
}
