//! Parquet footer probing (spec §3.3.1).

use std::ops::Range;

use bytes::Bytes;
use parquet::DecodeResult;
use parquet::basic::{
    Compression, ConvertedType, Encoding, LogicalType, PageType, TimeUnit, Type as PhysicalType,
};
use parquet::file::metadata::ParquetStatisticsPolicy;
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions,
    ParquetMetaDataPushDecoder, ParquetMetaDataReader,
};
use parquet::file::statistics::Statistics;
use parquet::schema::types::{ColumnDescriptor, SchemaDescPtr, SchemaDescriptor, Type};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use super::{FieldRegistry, field_row};
use crate::error::warn;
use crate::error::{CoreError, Result};
use crate::keycodec::{self, KeyKind};
use crate::model::{ChunkRow, EncList, Encryption, KeyBytes, OptU64, SmallStr, Sym};
use crate::model::{FileKind, FileRow, FragmentRow, ProbeStatus, Reachability};
use crate::probe::ListEntry;
use crate::probe::tail::Tail;
use crate::probe::tail::{FetchOpts, fetch_tail};
use crate::probe::{ProbeCx, RangeReader};
use crate::redact::scrub;
use crate::scan::{Builder, DryRunEstimate, ScanCtx};
use crate::thrift_lite;
use std::collections::{BTreeMap, BTreeSet};

pub const MAGIC: &[u8; 4] = b"PAR1";
pub const MAGIC_ENCRYPTED: &[u8; 4] = b"PARE";

/// `need` callback for [`crate::probe::tail::fetch_tail`]: footer length + 8.
pub fn need(tail: &Tail) -> Result<u64> {
    let last = tail
        .last(8)
        .ok_or_else(|| CoreError::corrupt("parquet", "<tail>", "file shorter than 8 bytes"))?;
    let magic = &last[4..8];
    if magic != MAGIC && magic != MAGIC_ENCRYPTED {
        return Err(CoreError::corrupt(
            "parquet",
            "<tail>",
            "missing PAR1/PARE magic",
        ));
    }
    let len = u32::from_le_bytes([last[0], last[1], last[2], last[3]]);
    Ok(u64::from(len) + 8)
}

/// A decoded footer.
#[derive(Debug, Clone)]
pub struct ParquetFooter {
    /// Footer length + 8.
    pub meta_bytes: u64,
    pub encryption: Encryption,
    /// `None` for encrypted footers (and plaintext-footer files parquet-rs cannot decode).
    pub metadata: Option<ParquetMetaData>,
}

/// Decode the footer from a tail that satisfies [`need`].
pub fn parse_footer(tail: &Tail, key: &str) -> Result<ParquetFooter> {
    parse_footer_with(tail, key, None)
}

/// What a footer of a known schema is decoded with.
#[derive(Debug)]
struct SchemaPlan {
    /// The `schema` field's bytes (compared, not only hashed).
    bytes: Vec<u8>,
    schema: SchemaDescPtr,
    stats: ParquetStatisticsPolicy,
}

/// The hash and bytes of a schema field not seen yet.
type NewSchema = ([u8; 32], Vec<u8>);

/// Distinct schemas remembered per table (a table rarely has more).
const MAX_SCHEMAS: usize = 64;

/// The footer decoder of one table's scan (`None` when decoding as before
/// 5.0, see [`crate::scan::set_inline_decode`]).
pub fn footer_decoder() -> Option<Arc<FooterDecoder>> {
    (!crate::scan::inline_decode()).then(|| Arc::new(FooterDecoder::default()))
}

/// Decodes the footers of one table. The schema decoded from the first
/// footer of each distinct schema is reused for the others (their
/// `schema` bytes are compared, byte for byte), and the statistics of
/// columns no rule or report reads are not decoded (see
/// [`stats_policy`]). Shared by the decode tasks of a scan.
#[derive(Debug, Default)]
pub struct FooterDecoder {
    schemas: std::sync::Mutex<HashMap<[u8; 32], Arc<SchemaPlan>>>,
}

impl FooterDecoder {
    /// The plan of a footer whose schema was seen, and the hash and bytes
    /// of its schema field otherwise (to learn it).
    fn plan(&self, footer: &[u8]) -> (Option<Arc<SchemaPlan>>, Option<NewSchema>) {
        let Ok(Some(span)) = thrift_lite::field_span(footer, 2) else {
            return (None, None);
        };
        let bytes = &footer[span];
        let h = *blake3::hash(bytes).as_bytes();
        let known = self
            .schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&h)
            .cloned();
        match known {
            Some(p) if p.bytes == bytes => (Some(p), None),
            Some(_) => (None, None),
            None => (None, Some((h, bytes.to_vec()))),
        }
    }

    fn learn(&self, h: [u8; 32], bytes: Vec<u8>, md: &ParquetMetaData) {
        let mut m = self.schemas.lock().unwrap_or_else(|e| e.into_inner());
        if m.len() < MAX_SCHEMAS {
            let schema = md.file_metadata().schema_descr_ptr();
            let stats = stats_policy(&schema);
            m.entry(h).or_insert_with(|| {
                Arc::new(SchemaPlan {
                    bytes,
                    schema,
                    stats,
                })
            });
        }
    }
}

/// Leaves whose `Statistics` no rule, report or plan reads: columns of a
/// type without a sort key (INT96, intervals, geometry and geography, whose
/// bounding boxes are separate statistics), outside a variant group (R10
/// reads its sub-columns' null counts). Every other column keeps them:
/// any orderable column can become a query key after the scan.
pub fn stats_policy(schema: &SchemaDescriptor) -> ParquetStatisticsPolicy {
    let keep: Vec<usize> = stats_kept(schema)
        .iter()
        .enumerate()
        .filter(|(_, k)| **k)
        .map(|(i, _)| i)
        .collect();
    if keep.len() == schema.num_columns() {
        ParquetStatisticsPolicy::KeepAll
    } else {
        ParquetStatisticsPolicy::skip_except(&keep)
    }
}

/// Whether each leaf's `Statistics` are kept (see [`stats_policy`]). The
/// rows of a chunk use only these, however its footer was decoded, so a
/// scan's output does not depend on which footer of a schema came first.
pub fn stats_kept(schema: &SchemaDescriptor) -> Vec<bool> {
    let variants = variant_groups(schema);
    schema
        .columns()
        .iter()
        .map(|d| {
            key_kind(d) != KeyKind::Unsupported || {
                let path = dotted(d);
                variants
                    .iter()
                    .any(|(g, _)| path.starts_with(g.as_str()) && path[g.len()..].starts_with('.'))
            }
        })
        .collect()
}

/// Dotted paths (and field ids) of the groups annotated as variants.
pub fn variant_groups(schema: &SchemaDescriptor) -> Vec<(String, Option<i32>)> {
    fn walk(t: &Type, prefix: &str, out: &mut Vec<(String, Option<i32>)>) {
        for f in t.get_fields() {
            if !f.is_group() {
                continue;
            }
            let info = f.get_basic_info();
            let path = if prefix.is_empty() {
                info.name().to_string()
            } else {
                format!("{prefix}.{}", info.name())
            };
            if matches!(info.logical_type_ref(), Some(LogicalType::Variant(_))) {
                out.push((path.clone(), info.has_id().then(|| info.id())));
            }
            walk(f, &path, out);
        }
    }
    let mut out = Vec::new();
    walk(schema.root_schema(), "", &mut out);
    out
}

/// [`parse_footer`], with the schema reuse and statistics policy of `dec`.
pub fn parse_footer_with(
    tail: &Tail,
    key: &str,
    dec: Option<&FooterDecoder>,
) -> Result<ParquetFooter> {
    let meta_bytes = need(tail)?;
    let last = tail
        .last(meta_bytes)
        .ok_or_else(|| CoreError::corrupt("parquet", key, "tail too short"))?;
    let magic = &last[last.len() - 4..];
    if magic == MAGIC_ENCRYPTED {
        return Ok(ParquetFooter {
            meta_bytes,
            encryption: Encryption::EncryptedFooter,
            metadata: None,
        });
    }
    let footer = &last[..last.len() - 8];
    // FileMetaData field 8 = encryption_algorithm (plaintext-footer mode).
    let plaintext_encrypted = thrift_lite::has_field(footer, 8).unwrap_or(false);
    let mut opts = ParquetMetaDataOptions::new().with_encoding_stats_as_mask(false);
    let (known, learn) = dec.map(|d| d.plan(footer)).unwrap_or((None, None));
    if let Some(p) = &known {
        opts = opts
            .with_schema(p.schema.clone())
            .with_column_stats_policy(p.stats.clone());
    }
    match ParquetMetaDataReader::decode_metadata_with_options(footer, Some(&opts)) {
        Ok(md) => {
            if let (Some(d), Some((h, bytes))) = (dec, learn) {
                d.learn(h, bytes, &md);
            }
            Ok(ParquetFooter {
                meta_bytes,
                encryption: if plaintext_encrypted {
                    Encryption::PlaintextFooter
                } else {
                    Encryption::None
                },
                metadata: Some(md),
            })
        }
        Err(_) if plaintext_encrypted => Ok(ParquetFooter {
            meta_bytes,
            encryption: Encryption::PlaintextFooter,
            metadata: None,
        }),
        Err(e) => Err(CoreError::corrupt("parquet", key, e)),
    }
}

/// File-level facts extracted from a footer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileFacts {
    pub row_count: u64,
    pub writer: Option<String>,
    pub format_version: String,
}

pub fn file_facts(md: &ParquetMetaData) -> FileFacts {
    let fm = md.file_metadata();
    // The footer `version` is unreliable; data page v2 use is what matters.
    let v2 = md.row_groups().iter().flat_map(|rg| rg.columns()).any(|c| {
        c.page_encoding_stats()
            .is_some_and(|s| s.iter().any(|p| p.page_type == PageType::DATA_PAGE_V2))
    });
    FileFacts {
        row_count: fm.num_rows().max(0) as u64,
        writer: fm.created_by().map(str::to_string),
        format_version: if v2 {
            "2".into()
        } else {
            fm.version().to_string()
        },
    }
}

/// Map a column to its sort-key kind.
pub fn key_kind(d: &ColumnDescriptor) -> KeyKind {
    let lt = d.logical_type_ref();
    let ct = d.converted_type();
    match d.physical_type() {
        PhysicalType::BOOLEAN => KeyKind::Bool,
        PhysicalType::INT32 | PhysicalType::INT64 => match (lt, ct) {
            (Some(LogicalType::Decimal(_)), _) | (_, ConvertedType::DECIMAL) => KeyKind::Decimal,
            (Some(LogicalType::Integer(i)), _) if !i.is_signed => KeyKind::UInt,
            (
                _,
                ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64,
            ) => KeyKind::UInt,
            (Some(LogicalType::Date | LogicalType::Timestamp(_) | LogicalType::Time(_)), _)
            | (
                _,
                ConvertedType::DATE
                | ConvertedType::TIME_MILLIS
                | ConvertedType::TIME_MICROS
                | ConvertedType::TIMESTAMP_MILLIS
                | ConvertedType::TIMESTAMP_MICROS,
            ) => KeyKind::Temporal,
            _ => KeyKind::Int,
        },
        PhysicalType::INT96 => KeyKind::Unsupported,
        PhysicalType::FLOAT | PhysicalType::DOUBLE => KeyKind::Float,
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => match (lt, ct) {
            (Some(LogicalType::Decimal(_)), _) | (_, ConvertedType::DECIMAL) => KeyKind::Decimal,
            (Some(LogicalType::Float16), _) => KeyKind::Float,
            (
                Some(
                    LogicalType::Variant(_) | LogicalType::Geometry(_) | LogicalType::Geography(_),
                ),
                _,
            )
            | (_, ConvertedType::INTERVAL) => KeyKind::Unsupported,
            _ => KeyKind::Bytes,
        },
    }
}

fn is_textual(d: &ColumnDescriptor) -> bool {
    matches!(
        d.logical_type_ref(),
        Some(LogicalType::String | LogicalType::Enum | LogicalType::Json)
    ) || matches!(
        d.converted_type(),
        ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON
    )
}

fn timestamp_to_micros(v: i64, d: &ColumnDescriptor) -> i64 {
    match d.logical_type_ref() {
        Some(LogicalType::Timestamp(t)) => match t.unit {
            TimeUnit::MILLIS => v.saturating_mul(1000),
            TimeUnit::MICROS => v,
            TimeUnit::NANOS => v.div_euclid(1000),
        },
        Some(LogicalType::Time(t)) => match t.unit {
            TimeUnit::MILLIS => v.saturating_mul(1000),
            TimeUnit::MICROS => v,
            TimeUnit::NANOS => v.div_euclid(1000),
        },
        Some(LogicalType::Date) => v.saturating_mul(86_400_000_000),
        _ => match d.converted_type() {
            ConvertedType::TIMESTAMP_MILLIS | ConvertedType::TIME_MILLIS => v.saturating_mul(1000),
            ConvertedType::DATE => v.saturating_mul(86_400_000_000),
            _ => v,
        },
    }
}

fn f16_to_f64(b: &[u8]) -> Option<f64> {
    let bits = u16::from_le_bytes([*b.first()?, *b.get(1)?]);
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exp = i32::from((bits >> 10) & 0x1f);
    let frac = f64::from(bits & 0x3ff);
    Some(match exp {
        0 => sign * frac * 2f64.powi(-24),
        31 if frac == 0.0 => sign * f64::INFINITY,
        31 => f64::NAN,
        e => sign * (1.0 + frac / 1024.0) * 2f64.powi(e - 15),
    })
}

/// Sort keys and display strings for one bound.
fn bound_key(
    stats: &Statistics,
    d: &ColumnDescriptor,
    kind: KeyKind,
    is_max: bool,
) -> Option<(Vec<u8>, String)> {
    let scale = d.type_scale();
    match stats {
        Statistics::Boolean(s) => {
            let v = *(if is_max { s.max_opt() } else { s.min_opt() })?;
            Some((keycodec::bool_key(v), v.to_string()))
        }
        Statistics::Int32(s) => {
            let v = i64::from(*(if is_max { s.max_opt() } else { s.min_opt() })?);
            int_like_key(v, d, kind, scale, |x| x as u32 as u64)
        }
        Statistics::Int64(s) => {
            let v = *(if is_max { s.max_opt() } else { s.min_opt() })?;
            int_like_key(v, d, kind, scale, |x| x as u64)
        }
        Statistics::Int96(_) => None,
        Statistics::Float(s) => {
            let v = f64::from(*(if is_max { s.max_opt() } else { s.min_opt() })?);
            Some((keycodec::float_key(v)?, v.to_string()))
        }
        Statistics::Double(s) => {
            let v = *(if is_max { s.max_opt() } else { s.min_opt() })?;
            Some((keycodec::float_key(v)?, v.to_string()))
        }
        Statistics::ByteArray(_) | Statistics::FixedLenByteArray(_) => {
            let b = if is_max {
                stats.max_bytes_opt()
            } else {
                stats.min_bytes_opt()
            }?;
            match kind {
                KeyKind::Decimal => {
                    let u = keycodec::be_twos_complement_to_i128(b)?;
                    Some((
                        keycodec::decimal_key(u, scale, scale)?,
                        format_decimal(u, scale),
                    ))
                }
                KeyKind::Float => {
                    let f = f16_to_f64(b)?;
                    Some((keycodec::float_key(f)?, f.to_string()))
                }
                KeyKind::Bytes => {
                    let shown = if is_textual(d) {
                        keycodec::safe_display(&String::from_utf8_lossy(b))
                    } else {
                        format!("<{} bytes>", b.len())
                    };
                    // A writer that truncated its max statistic marks it
                    // inexact: it is not an upper bound until extended.
                    let key = if is_max && !stats.max_is_exact() {
                        keycodec::bytes_key_open_max(b)
                    } else {
                        keycodec::bytes_key(b, is_max)
                    };
                    Some((key, shown))
                }
                _ => None,
            }
        }
    }
}

fn int_like_key(
    v: i64,
    d: &ColumnDescriptor,
    kind: KeyKind,
    scale: i32,
    as_unsigned: impl Fn(i64) -> u64,
) -> Option<(Vec<u8>, String)> {
    match kind {
        KeyKind::UInt => {
            let u = as_unsigned(v);
            Some((keycodec::uint_key(u), u.to_string()))
        }
        KeyKind::Decimal => Some((
            keycodec::decimal_key(i128::from(v), scale, scale)?,
            format_decimal(i128::from(v), scale),
        )),
        KeyKind::Temporal => {
            let us = timestamp_to_micros(v, d);
            Some((keycodec::int_key(KeyKind::Temporal, us), format_micros(us)))
        }
        _ => Some((keycodec::int_key(KeyKind::Int, v), v.to_string())),
    }
}

fn format_decimal(u: i128, scale: i32) -> String {
    if scale <= 0 {
        return u.to_string();
    }
    let s = u.unsigned_abs().to_string();
    let scale = scale as usize;
    let padded = format!("{s:0>width$}", width = scale + 1);
    let (i, f) = padded.split_at(padded.len() - scale);
    format!("{}{i}.{f}", if u < 0 { "-" } else { "" })
}

fn format_micros(us: i64) -> String {
    chrono::DateTime::from_timestamp_micros(us)
        .map(|d| d.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
        .unwrap_or_else(|| us.to_string())
}

pub fn codec_name(c: Compression) -> String {
    match c {
        Compression::UNCOMPRESSED => "UNCOMPRESSED",
        Compression::SNAPPY => "SNAPPY",
        Compression::GZIP(_) => "GZIP",
        Compression::LZO => "LZO",
        Compression::BROTLI(_) => "BROTLI",
        Compression::LZ4 => "LZ4",
        Compression::ZSTD(_) => "ZSTD",
        Compression::LZ4_RAW => "LZ4_RAW",
    }
    .to_string()
}

fn is_dict_encoding(e: Encoding) -> bool {
    matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY)
}

/// Share of data pages not dictionary-encoded (PLAIN, or the DELTA_*
/// encodings v2 writers fall back to), from `encoding_stats` only.
pub fn data_page_plain_ratio(c: &ColumnChunkMetaData) -> Option<f64> {
    let stats = c.page_encoding_stats()?;
    let (mut plain, mut total) = (0u64, 0u64);
    for s in stats {
        if matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2) {
            let n = s.count.max(0) as u64;
            total += n;
            if !is_dict_encoding(s.encoding) {
                plain += n;
            }
        }
    }
    (total > 0).then_some(plain as f64 / total as f64)
}

fn dotted(d: &ColumnDescriptor) -> String {
    d.path().parts().join(".")
}

/// Whether any field of the file's schema carries a field id.
fn has_field_ids(schema: &SchemaDescriptor) -> bool {
    fn walk(t: &Type) -> bool {
        t.get_basic_info().has_id() || (t.is_group() && t.get_fields().iter().any(|f| walk(f)))
    }
    schema.root_schema().get_fields().iter().any(|f| walk(f))
}

/// Register a file's leaf columns by their Parquet `field_id`s. In a file
/// without any, `mapped` names a column's id from its path (Iceberg name
/// mapping), else the path decides.
pub fn register_fields(
    md: &ParquetMetaData,
    reg: &mut FieldRegistry,
    mapped: &dyn Fn(&[String]) -> Option<i32>,
) -> Vec<i32> {
    let by_name = !has_field_ids(md.file_metadata().schema_descr());
    register_with(md, reg, &|path, own| {
        if by_name { mapped(path) } else { own }
    })
}

/// [`register_fields`] for plain Parquet files, which share no schema: ids
/// numbered by different writers collide, so a column is its path. The ids
/// the files declare are taken at the end where every file agrees on them
/// ([`FieldRegistry::renumber_synthetic`]).
fn register_by_path(md: &ParquetMetaData, reg: &mut FieldRegistry) -> Vec<i32> {
    let claims = std::cell::RefCell::new(Vec::new());
    let ids = register_with(md, reg, &|path, own| {
        claims
            .borrow_mut()
            .extend(own.map(|id| (path.join("."), id)));
        None
    });
    for (path, id) in claims.into_inner() {
        reg.claim(path, id);
    }
    ids
}

/// A field's id, from its path and the id its file declares.
type IdOf<'a> = &'a dyn Fn(&[String], Option<i32>) -> Option<i32>;

/// Registers the leaves and variant groups under the ids `id_of` gives.
fn register_with(md: &ParquetMetaData, reg: &mut FieldRegistry, id_of: IdOf<'_>) -> Vec<i32> {
    let ids = md
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|d| {
            let path = dotted(d);
            let info = d.self_type().get_basic_info();
            let explicit = id_of(d.path().parts(), info.has_id().then(|| info.id()));
            let logical = d.logical_type_ref().map(|l| format!("{l:?}")).or_else(|| {
                (d.converted_type() != ConvertedType::NONE).then(|| d.converted_type().to_string())
            });
            reg.register(
                explicit,
                field_row(
                    d.name(),
                    &path,
                    &d.physical_type().to_string(),
                    logical,
                    key_kind(d),
                ),
            )
        })
        .collect();
    // Variant groups are fields too (after the leaves, so leaf ids do not
    // move): R10 finds their `value` and `typed_value` sub-columns by path.
    for (path, id) in variant_groups(md.file_metadata().schema_descr()) {
        let name = path.rsplit('.').next().unwrap_or(&path).to_string();
        let parts: Vec<String> = path.split('.').map(str::to_string).collect();
        reg.register(
            id_of(&parts, id),
            field_row(
                &name,
                &path,
                "GROUP",
                Some(VARIANT_LOGICAL.into()),
                KeyKind::Unsupported,
            ),
        );
    }
    ids
}

/// `fields.logical_type` of a Parquet variant group.
pub const VARIANT_LOGICAL: &str = "Variant";

/// The bytes of a `BYTE_ARRAY` column's values before any encoding or
/// compression (`SizeStatistics.unencoded_byte_array_data_bytes`: the
/// values themselves, no lengths or levels). `None` without size
/// statistics.
pub fn unencoded_bytes(c: &ColumnChunkMetaData) -> Option<u64> {
    if c.column_descr().physical_type() != PhysicalType::BYTE_ARRAY {
        return None;
    }
    u64::try_from(c.unencoded_byte_array_data_bytes()?).ok()
}

/// Nulls of a non-repeated column from its definition level histogram
/// (`SizeStatistics`): every value below the maximum level is a null, at
/// some depth. For chunks whose writer kept size statistics but no
/// `Statistics` (or whose `Statistics` are not read).
pub fn histogram_nulls(c: &ColumnChunkMetaData) -> Option<u64> {
    let d = c.column_descr();
    if d.max_rep_level() > 0 {
        return None;
    }
    if d.max_def_level() == 0 {
        return c.definition_level_histogram().map(|_| 0);
    }
    let h = c.definition_level_histogram()?.values();
    let max = d.max_def_level() as usize;
    (h.len() == max + 1).then(|| h[..max].iter().map(|v| (*v).max(0) as u64).sum())
}

/// A sort key and its display text.
type Bound = (Vec<u8>, String);

/// The zone of a geometry or geography column chunk: its bounding box's
/// x range as sort keys, the box as display text (`None` without one, or
/// for a box that wraps the antimeridian).
fn geo_zone(c: &ColumnChunkMetaData) -> Option<(Bound, Bound)> {
    let b = c.geo_statistics()?.bounding_box()?;
    let (x0, x1, y0, y1) = (b.get_xmin(), b.get_xmax(), b.get_ymin(), b.get_ymax());
    if x0 > x1 || !x0.is_finite() || !x1.is_finite() {
        return None;
    }
    Some((
        (keycodec::float_key(x0)?, format!("POINT({x0} {y0})")),
        (keycodec::float_key(x1)?, format!("POINT({x1} {y1})")),
    ))
}

/// One chunk row per (row group, leaf column).
pub fn chunk_rows(md: &ParquetMetaData, file_id: u64, field_ids: &[i32]) -> Vec<ChunkRow> {
    let mut out = Vec::new();
    // A file's chunks share a handful of encoding lists: interned once.
    let mut lists: Vec<(Vec<Encoding>, EncList)> = Vec::new();
    let mut enc_list = |e: &[Encoding]| {
        if let Some((_, l)) = lists.iter().find(|(k, _)| k.as_slice() == e) {
            return *l;
        }
        let l = EncList::new(e.iter().map(|x| format!("{x:?}")));
        lists.push((e.to_vec(), l));
        l
    };
    let kept = stats_kept(md.file_metadata().schema_descr());
    for (rg_i, rg) in md.row_groups().iter().enumerate() {
        for (ci, c) in rg.columns().iter().enumerate() {
            let d = c.column_descr();
            let kind = key_kind(d);
            let encodings: Vec<Encoding> = c.encodings().collect();
            let stats = c
                .statistics()
                .filter(|_| kept.get(ci).copied().unwrap_or(true));
            // Deprecated `min`/`max` were compared as signed values by old
            // writers: only trustworthy for signed physical integers (not
            // strings, binary decimals, Float16, or unsigned integers).
            let usable = stats.filter(|s| {
                !s.is_min_max_deprecated()
                    || (d.sort_order() == parquet::basic::SortOrder::SIGNED
                        && matches!(d.physical_type(), PhysicalType::INT32 | PhysicalType::INT64))
            });
            let (min, max) = match (usable, kind) {
                (Some(s), k) if k != KeyKind::Unsupported => {
                    (bound_key(s, d, k, false), bound_key(s, d, k, true))
                }
                _ => (None, None),
            };
            // A NaN bound (IEEE 754 total order, Parquet 2.13) orders
            // nothing a lookup compares with: no interval for this chunk.
            let nan = |b: &Option<(Vec<u8>, String)>| {
                kind == KeyKind::Float && b.as_ref().is_some_and(|(_, shown)| shown.contains("NaN"))
            };
            let (min, max) = if nan(&min) || nan(&max) {
                (None, None)
            } else {
                (min, max)
            };
            // Geometry and geography have no sort order; their bounding
            // box is the zone a spatial filter prunes by.
            let (min, max) = match (min, max) {
                (None, None) => geo_zone(c).map_or((None, None), |(a, b)| (Some(a), Some(b))),
                other => other,
            };
            out.push(ChunkRow {
                file_id,
                unit_ordinal: rg_i as u32,
                field_id: field_ids.get(ci).copied().unwrap_or(-1),
                row_count: rg.num_rows().max(0) as u64,
                compressed_bytes: c.compressed_size().max(0) as u64,
                uncompressed_bytes: OptU64::some(c.uncompressed_size().max(0) as u64),
                unencoded_bytes: unencoded_bytes(c).into(),
                codec: Some(Sym::new(&codec_name(c.compression()))),
                encodings: enc_list(&encodings),
                data_page_plain_ratio: data_page_plain_ratio(c),
                dict_present: c.dictionary_page_offset().is_some()
                    || encodings.iter().any(|e| is_dict_encoding(*e)),
                null_count: stats
                    .and_then(|s| s.null_count_opt())
                    .or_else(|| histogram_nulls(c))
                    .into(),
                distinct_count: stats.and_then(|s| s.distinct_count_opt()).into(),
                min_sort_key: min.as_ref().map(|(k, _)| KeyBytes::new(k)),
                max_sort_key: max.as_ref().map(|(k, _)| KeyBytes::new(k)),
                min_display: min.map(|(_, s)| SmallStr::from(s)),
                max_display: max.map(|(_, s)| SmallStr::from(s)),
                has_bloom: c.bloom_filter_offset().is_some(),
                has_page_index: c.column_index_offset().is_some()
                    && c.offset_index_offset().is_some(),
                min_rank: OptU64::NONE,
                max_rank: OptU64::NONE,
            });
        }
    }
    out
}

/// Page-level detail for one column chunk (`inspect --file-id`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageDetail {
    pub row_group: usize,
    pub column: usize,
    pub path: String,
    pub pages: usize,
    pub page_bytes: Vec<u64>,
    pub first_rows: Vec<i64>,
    pub has_column_index: bool,
}

/// The single merged byte range covering every ColumnIndex and OffsetIndex.
pub fn page_index_range(md: &ParquetMetaData) -> Option<Range<u64>> {
    md.row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .flat_map(|c| [c.column_index_range(), c.offset_index_range()])
        .flatten()
        .reduce(|a, b| a.start.min(b.start)..a.end.max(b.end))
}

/// Read and decode all page indexes of one file with exactly one range request.
pub async fn read_page_index(
    reader: &dyn RangeReader,
    key: &str,
    file_len: u64,
    md: ParquetMetaData,
    cx: &ProbeCx,
) -> Result<Vec<PageDetail>> {
    const MAX_PAGE_INDEX_BYTES: u64 = 256 << 20;
    let Some(range) = page_index_range(&md) else {
        return Ok(Vec::new());
    };
    if range.end.saturating_sub(range.start) > MAX_PAGE_INDEX_BYTES {
        return Err(CoreError::corrupt(
            "parquet",
            key,
            "page index span exceeds 256 MiB",
        ));
    }
    let paths: Vec<String> = md
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|d| dotted(d))
        .collect();
    let bytes: Bytes = reader.get_range(key, range.clone(), None, cx).await?;
    let mut dec = ParquetMetaDataPushDecoder::try_new_with_metadata(file_len, md)
        .map_err(|e| CoreError::corrupt("parquet", key, e))?
        .with_page_index_policy(PageIndexPolicy::Optional);
    dec.push_range(range, bytes)
        .map_err(|e| CoreError::corrupt("parquet", key, e))?;
    let (_, pi) = match dec
        .try_decode_page_index()
        .map_err(|e| CoreError::corrupt("parquet", key, e))?
    {
        DecodeResult::Data(d) => d,
        DecodeResult::NeedsData(_) => {
            return Err(CoreError::corrupt(
                "parquet",
                key,
                "page index outside merged range",
            ));
        }
        DecodeResult::Finished => return Ok(Vec::new()),
    };
    let Some(pi) = pi else { return Ok(Vec::new()) };
    let (cols, offs) = pi.into_index_entries();
    let with_ci: std::collections::HashSet<(usize, usize)> = cols.map(|(k, _)| k).collect();
    let mut out: Vec<PageDetail> = offs
        .map(|((rg, col), oi)| PageDetail {
            row_group: rg,
            column: col,
            path: paths.get(col).cloned().unwrap_or_default(),
            pages: oi.page_locations().len(),
            page_bytes: oi
                .page_locations()
                .iter()
                .map(|p| p.compressed_page_size.max(0) as u64)
                .collect(),
            first_rows: oi
                .page_locations()
                .iter()
                .map(|p| p.first_row_index)
                .collect(),
            has_column_index: with_ci.contains(&(rg, col)),
        })
        .collect();
    out.sort_by_key(|p| (p.row_group, p.column));
    Ok(out)
}

// ---------------------------------------------------------------------------
// Page statistics of query-key columns (6.0)
// ---------------------------------------------------------------------------

/// The columns whose page indexes a scan reads: the query keys known
/// before the footers are (declared ones, the table's own), and each
/// file's own first sorting column. Every other column's page index is
/// left unread.
#[derive(Debug, Clone, Default)]
pub struct PageKeys {
    /// Column paths as the files spell them (dotted; compared ignoring
    /// ASCII case).
    pub paths: Vec<String>,
    /// Parquet field ids (Iceberg; Delta with column mapping).
    pub ids: Vec<i32>,
}

impl PageKeys {
    pub fn new(
        paths: impl IntoIterator<Item = String>,
        ids: impl IntoIterator<Item = i32>,
    ) -> Self {
        let mut paths: Vec<String> = paths.into_iter().collect();
        paths.sort();
        paths.dedup();
        let mut ids: Vec<i32> = ids.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        Self { paths, ids }
    }

    /// Leaf columns of `md` that are query keys with an order. Cheap on a
    /// wide file: only the declared paths are compared, without building
    /// any column's path.
    pub fn columns(&self, md: &ParquetMetaData) -> Vec<usize> {
        let sorting = md
            .row_groups()
            .first()
            .and_then(|rg| rg.sorting_columns())
            .and_then(|s| s.first())
            .map(|s| s.column_idx as usize);
        let schema = md.file_metadata().schema_descr();
        let ordered = |i: usize| {
            schema
                .columns()
                .get(i)
                .is_some_and(|d| !matches!(key_kind(d), KeyKind::Unsupported | KeyKind::Bool))
        };
        let mut out: Vec<usize> = sorting.into_iter().collect();
        if !self.paths.is_empty() || !self.ids.is_empty() {
            for (i, d) in schema.columns().iter().enumerate() {
                let info = d.self_type().get_basic_info();
                let hit = (info.has_id() && self.ids.binary_search(&info.id()).is_ok())
                    || self.paths.iter().any(|p| {
                        let parts = d.path().parts();
                        p.split('.').count() == parts.len()
                            && p.split('.')
                                .zip(parts)
                                .all(|(a, b)| a.eq_ignore_ascii_case(b))
                    });
                if hit {
                    out.push(i);
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        out.retain(|i| ordered(*i));
        out
    }
}

/// The page statistics of one key column chunk of a file.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KeyPages {
    pub row_group: usize,
    pub column: usize,
    pub pages: u32,
    pub point_share: f64,
}

/// Page index bytes read beyond the footer, at most, per file.
const MAX_PAGE_INDEX_READ: u64 = 16 << 20;
/// Page index ranges closer than this are read as one.
const PAGE_INDEX_GAP: u64 = 64 << 10;

/// What one key column chunk's page statistics are computed from.
#[derive(Debug, Clone)]
pub struct PageJob {
    row_group: usize,
    column: usize,
    /// Set once the footer's columns have field ids.
    field_id: i32,
    rows: u64,
    ci: Range<u64>,
    oi: Range<u64>,
    descr: parquet::schema::types::ColumnDescPtr,
}

/// The key column page indexes of a file that lie outside the tail read
/// with its footer: read once every footer is in ([`finish_pages`]), so
/// no decoded footer waits on another read.
#[derive(Debug, Clone)]
pub struct PendingPages {
    key: String,
    etag: Option<String>,
    size: u64,
    jobs: Vec<PageJob>,
}

/// What a footer read brings of its key columns' pages: the statistics of
/// those whose indexes were in the tail, and the reads the others need.
#[derive(Debug, Default)]
pub struct FooterPages {
    pub done: Vec<KeyPages>,
    pub pending: Option<PendingPages>,
}

/// The chunks of `cols` that have both a ColumnIndex and an OffsetIndex.
fn page_jobs(md: &ParquetMetaData, cols: &[usize]) -> Vec<PageJob> {
    let mut jobs = Vec::new();
    for (rg_i, rg) in md.row_groups().iter().enumerate() {
        for &ci in cols {
            let Some(c) = rg.columns().get(ci) else {
                continue;
            };
            if let (Some(cir), Some(oir)) = (c.column_index_range(), c.offset_index_range()) {
                jobs.push(PageJob {
                    row_group: rg_i,
                    column: ci,
                    field_id: -1,
                    rows: rg.num_rows().max(0) as u64,
                    ci: cir,
                    oi: oir,
                    descr: c.column_descr_ptr(),
                });
            }
        }
    }
    jobs
}

fn summarize<'a>(
    jobs: &[PageJob],
    bytes_of: impl Fn(&Range<u64>) -> Option<&'a [u8]>,
) -> Vec<KeyPages> {
    jobs.iter()
        .filter_map(|j| {
            let (pages, point_share) =
                page_summary(bytes_of(&j.ci)?, bytes_of(&j.oi)?, &j.descr, j.rows)?;
            Some(KeyPages {
                row_group: j.row_group,
                column: j.column,
                pages,
                point_share,
            })
        })
        .collect()
}

/// The page statistics of key columns whose indexes lie in `tail`, and
/// what remains to read for the others.
fn pages_in_tail(tail: &Tail, key: &str, md: &ParquetMetaData, keys: &PageKeys) -> FooterPages {
    let cols = keys.columns(md);
    if cols.is_empty() {
        return FooterPages::default();
    }
    let inside = |r: &Range<u64>| tail.at(r.start, r.end - r.start).is_some();
    let (here, rest): (Vec<PageJob>, Vec<PageJob>) = page_jobs(md, &cols)
        .into_iter()
        .partition(|j| inside(&j.ci) && inside(&j.oi));
    FooterPages {
        done: summarize(&here, |r| tail.at(r.start, r.end - r.start)),
        pending: (!rest.is_empty()).then(|| PendingPages {
            key: key.to_string(),
            etag: tail.etag.clone(),
            size: tail.total_size,
            jobs: rest,
        }),
    }
}

/// Read the page indexes a file still needs, in as few range reads as
/// cover them (ranges closer than 64 KiB merged, at most 16 MiB a file):
/// `(field id, row group, pages, point share)` of each chunk.
async fn read_pending(
    reader: &dyn RangeReader,
    p: PendingPages,
    cx: &ProbeCx,
) -> Result<Vec<(i32, u32, u32, f64)>> {
    let mut want: Vec<Range<u64>> = p
        .jobs
        .iter()
        .flat_map(|j| [j.ci.clone(), j.oi.clone()])
        .collect();
    want.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::new();
    for r in want {
        match merged.last_mut() {
            Some(m) if r.start <= m.end.saturating_add(PAGE_INDEX_GAP) => m.end = m.end.max(r.end),
            _ => merged.push(r),
        }
    }
    let total: u64 = merged.iter().map(|r| r.end - r.start).sum();
    if total > MAX_PAGE_INDEX_READ || merged.iter().any(|r| r.end > p.size) {
        return Ok(Vec::new());
    }
    let mut got: Vec<(u64, Bytes)> = Vec::with_capacity(merged.len());
    for r in merged {
        let b = reader
            .get_range(&p.key, r.clone(), p.etag.as_deref(), cx)
            .await?;
        got.push((r.start, b));
    }
    crate::scan::decode(move || {
        let bytes_of = |r: &Range<u64>| -> Option<&[u8]> {
            let len = usize::try_from(r.end - r.start).ok()?;
            got.iter().find_map(|(start, b)| {
                let rel = usize::try_from(r.start.checked_sub(*start)?).ok()?;
                b.get(rel..rel.checked_add(len)?)
            })
        };
        let field_of: HashMap<(usize, usize), i32> = p
            .jobs
            .iter()
            .map(|j| ((j.row_group, j.column), j.field_id))
            .collect();
        Ok(summarize(&p.jobs, bytes_of)
            .into_iter()
            .filter_map(|k| {
                let f = *field_of.get(&(k.row_group, k.column))?;
                Some((f, k.row_group as u32, k.pages, k.point_share))
            })
            .collect())
    })
    .await
}

/// Read the page indexes the footers left for later ([`PendingPages`]),
/// as many files at a time as footers were read. A file whose page index
/// cannot be read keeps its footer's detail without page statistics.
pub async fn finish_pages(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<()> {
    let pending = std::mem::take(&mut b.pending_pages);
    if pending.is_empty() {
        return Ok(());
    }
    ctx.probe_each(
        pending,
        |(_, p)| read_pending(ctx.reader, p, ctx.cx),
        |(file_id, _), r| {
            if let Ok(v) = r {
                for (field_id, unit_ordinal, pages, point_share) in v {
                    b.pages.push(crate::model::ChunkPages {
                        file_id,
                        unit_ordinal,
                        field_id,
                        pages,
                        point_share,
                    });
                }
            }
        },
    )
    .await
}

/// One page's bounds as the chunk's would be encoded.
fn page_bounds(
    ci: &parquet::file::page_index::column_index::ColumnIndexMetaData,
    i: usize,
    d: &ColumnDescriptor,
    kind: KeyKind,
) -> Option<(Vec<u8>, Vec<u8>)> {
    use parquet::data_type::{ByteArray, FixedLenByteArray};
    use parquet::file::page_index::column_index::ColumnIndexMetaData as C;
    let st = match ci {
        C::INT32(x) => Statistics::int32(
            Some(*x.min_value(i)?),
            Some(*x.max_value(i)?),
            None,
            None,
            false,
        ),
        C::INT64(x) => Statistics::int64(
            Some(*x.min_value(i)?),
            Some(*x.max_value(i)?),
            None,
            None,
            false,
        ),
        C::FLOAT(x) => Statistics::float(
            Some(*x.min_value(i)?),
            Some(*x.max_value(i)?),
            None,
            None,
            false,
        ),
        C::DOUBLE(x) => Statistics::double(
            Some(*x.min_value(i)?),
            Some(*x.max_value(i)?),
            None,
            None,
            false,
        ),
        C::BYTE_ARRAY(x) => Statistics::byte_array(
            Some(ByteArray::from(x.min_value(i)?.to_vec())),
            Some(ByteArray::from(x.max_value(i)?.to_vec())),
            None,
            None,
            false,
        ),
        C::FIXED_LEN_BYTE_ARRAY(x) => Statistics::fixed_len_byte_array(
            Some(FixedLenByteArray::from(x.min_value(i)?.to_vec())),
            Some(FixedLenByteArray::from(x.max_value(i)?.to_vec())),
            None,
            None,
            false,
        ),
        C::BOOLEAN(_) | C::INT96(_) => return None,
    };
    let (lo, shown_lo) = bound_key(&st, d, kind, false)?;
    let (hi, shown_hi) = bound_key(&st, d, kind, true)?;
    // A NaN bound orders nothing (as for chunks).
    if kind == KeyKind::Float && (shown_lo.contains("NaN") || shown_hi.contains("NaN")) {
        return None;
    }
    Some((lo, hi))
}

/// `(pages, point share)` of one column chunk from its ColumnIndex and
/// OffsetIndex bytes (see [`crate::model::ChunkPages`]): a lookup value
/// is drawn from the chunk's rows (uniform within each page's bounds) and
/// reads every page whose bounds hold it; a page with rows but no usable
/// bounds is always read, a null-only page never.
fn page_summary(ci: &[u8], oi: &[u8], d: &ColumnDescriptor, rows: u64) -> Option<(u32, f64)> {
    use parquet::file::page_index::index_reader::{decode_column_index, decode_offset_index};
    let kind = key_kind(d);
    if matches!(kind, KeyKind::Unsupported | KeyKind::Bool) {
        return None;
    }
    let oi = decode_offset_index(oi).ok()?;
    let locs = oi.page_locations();
    let n = locs.len();
    if n == 0 {
        return None;
    }
    if n == 1 {
        return Some((1, 1.0));
    }
    let ci = decode_column_index(ci, d.physical_type()).ok()?;
    if ci.num_pages() as usize != n {
        return None;
    }
    let mut keyed: Vec<ChunkRow> = Vec::with_capacity(n);
    let (mut total, mut unknown) = (0u64, 0u64);
    for (i, loc) in locs.iter().enumerate() {
        let bytes = loc.compressed_page_size.max(0) as u64;
        let first = loc.first_row_index.max(0) as u64;
        let next = locs
            .get(i + 1)
            .map_or(rows, |l| l.first_row_index.max(0) as u64);
        total += bytes;
        if ci.is_null_page(i) {
            continue;
        }
        match page_bounds(&ci, i, d, kind) {
            Some((lo, hi)) => keyed.push(page_row(lo, hi, bytes, next.saturating_sub(first))),
            None => unknown += bytes,
        }
    }
    if total == 0 {
        return None;
    }
    let refs: Vec<&ChunkRow> = keyed.iter().collect();
    let keyed_bytes: u64 = keyed.iter().map(|c| c.compressed_bytes).sum();
    let hit = crate::metrics::range_fraction(&refs, 0.0).unwrap_or(1.0);
    let share = ((hit * keyed_bytes as f64 + unknown as f64) / total as f64).clamp(0.0, 1.0);
    Some((n as u32, (share * 1e6).round() / 1e6))
}

/// A page as a chunk row, for the interval metrics.
fn page_row(lo: Vec<u8>, hi: Vec<u8>, bytes: u64, rows: u64) -> ChunkRow {
    ChunkRow {
        file_id: 0,
        unit_ordinal: 0,
        field_id: 0,
        row_count: rows,
        compressed_bytes: bytes,
        uncompressed_bytes: OptU64::NONE,
        unencoded_bytes: OptU64::NONE,
        codec: None,
        encodings: EncList::default(),
        data_page_plain_ratio: None,
        dict_present: false,
        null_count: OptU64::NONE,
        distinct_count: OptU64::NONE,
        min_sort_key: Some(KeyBytes::new(&lo)),
        max_sort_key: Some(KeyBytes::new(&hi)),
        min_display: None,
        max_display: None,
        has_bloom: false,
        has_page_index: false,
        min_rank: OptU64::NONE,
        max_rank: OptU64::NONE,
    }
}

/// A footer and its key columns' page statistics, read from the end of a
/// data file: `None` for a zero-byte object. Page indexes outside the tail
/// are left for [`finish_pages`].
pub async fn read_footer(
    ctx: &ScanCtx<'_>,
    key: &str,
    size: u64,
    dec: Option<Arc<FooterDecoder>>,
    keys: &PageKeys,
) -> Result<Option<(u64, ParquetFooter, FooterPages)>> {
    let tail = fetch_tail(
        ctx.reader,
        key,
        FetchOpts {
            known_size: (size > 0).then_some(size),
            meta_hint: None,
            max_gaps: 1,
        },
        ctx.calib,
        ctx.cx,
        need,
    )
    .await?;
    let Some(t) = tail else { return Ok(None) };
    let size = t.total_size;
    let k = key.to_string();
    let keys = keys.clone();
    let (footer, pages) = crate::scan::decode(move || {
        let footer = parse_footer_with(&t, &k, dec.as_deref())?;
        let pages = footer
            .metadata
            .as_ref()
            .map(|md| pages_in_tail(&t, &k, md, &keys))
            .unwrap_or_default();
        Ok((footer, pages))
    })
    .await?;
    Ok(Some((size, footer, pages)))
}

// ---------------------------------------------------------------------------
// Dataset-level scanning (plain Parquet files and directories)
// ---------------------------------------------------------------------------

/// Hive-style `k=v` directory segments as a JSON object.
pub fn hive_partition(rel: &str) -> Option<String> {
    let mut m = serde_json::Map::new();
    let dir = rel.rsplit_once('/').map(|(d, _)| d).unwrap_or("");
    for seg in dir.split('/') {
        if let Some((k, v)) = seg.split_once('=')
            && !k.is_empty()
        {
            let v = percent_encoding::percent_decode_str(v)
                .decode_utf8_lossy()
                .into_owned();
            m.insert(k.to_string(), serde_json::Value::String(v));
        }
    }
    (!m.is_empty()).then(|| serde_json::Value::Object(m).to_string())
}

/// Whether engines skip this path: a segment starting with `.` or `_`,
/// except partition directories (`_date=2026-01-02/`).
fn hidden(rel: &str) -> bool {
    let (dirs, name) = rel.rsplit_once('/').unwrap_or(("", rel));
    name.starts_with(['_', '.'])
        || dirs
            .split('/')
            .any(|d| d.starts_with('.') || (d.starts_with('_') && !d.contains('=')))
}

/// Pick the data files of a plain Parquet directory and flag foreign table formats.
pub fn select_data_files(ctx: &ScanCtx<'_>, b: &mut Builder) -> Vec<ListEntry> {
    let mut foreign = BTreeSet::new();
    let mut out = Vec::new();
    for e in ctx.listing {
        let Some(rel) = ctx.rel(&e.key) else { continue };
        if rel.starts_with("_delta_log/") || rel.contains("/_delta_log/") {
            foreign.insert("Delta Lake (_delta_log/)");
        }
        if rel.starts_with(".hoodie/") || rel.contains("/.hoodie/") {
            foreign.insert("Apache Hudi (.hoodie/)");
        }
        if !hidden(rel) && rel.to_ascii_lowercase().ends_with(".parquet") {
            out.push(e.clone());
        }
    }
    if foreign.is_empty() {
        b.disable_orphans_silently("plain Parquet directory has no table metadata");
    } else {
        let names: Vec<&str> = foreign.into_iter().collect();
        b.warn(
            warn::FOREIGN_TABLE_FORMAT,
            format!(
                "{} detected; files are analysed as plain Parquet and orphan analysis is disabled",
                names.join(", ")
            ),
        );
        b.disable_orphans_silently("foreign table format log not parsed");
    }
    out
}

/// Probe Parquet files and append file, fragment and chunk rows.
pub async fn scan_files(ctx: &ScanCtx<'_>, b: &mut Builder, files: &[ListEntry]) -> Result<()> {
    b.format_version = "1".into();
    let mut ids = Vec::with_capacity(files.len());
    for e in files {
        let rel = match ctx.rel(&e.key) {
            Some(r) if !r.is_empty() => r.to_string(),
            _ => e.key.rsplit('/').next().unwrap_or(&e.key).to_string(),
        };
        let id = b.add_file(FileRow {
            file_id: 0,
            fragment_id: None,
            path: scrub(&rel),
            kind: FileKind::Data,
            reachability: Reachability::Active,
            size_bytes: e.size,
            meta_bytes: None,
            row_count: None,
            mtime_ms: e.mtime_ms,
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
            partition: hive_partition(&rel),
            row_count: 0,
            deleted_rows: 0,
            has_index_coverage: None,
        });
        ids.push((id, e.clone()));
    }
    if ctx.opts.dry_run {
        b.dry_run = Some(DryRunEstimate {
            objects_listed: ctx.listing.len() as u64,
            files_to_probe: ids.len() as u64,
            metadata_objects: 0,
            estimated_requests: ids.len() as u64,
            estimated_wire_bytes: ids
                .iter()
                .map(|(_, e)| {
                    if e.size > 0 {
                        ctx.calib.window().min(e.size)
                    } else {
                        ctx.calib.window()
                    }
                })
                .sum(),
        });
        return Ok(());
    }
    let mut versions = BTreeMap::<String, u64>::new();
    let dec = footer_decoder();
    let keys = PageKeys::new(ctx.opts.keys.iter().cloned(), []);
    let keys = &keys;
    ctx.probe_each(
        ids,
        |(_, e)| {
            let dec = dec.clone();
            async move { read_footer(ctx, &e.key, e.size, dec, keys).await }
        },
        |(id, _), r| match r {
            Ok(None) => b.files[id as usize].probe = ProbeStatus::ZeroByte,
            Ok(Some((size, footer, pages))) => {
                let added = add_footer(b, id, size, footer, pages);
                *versions.entry(added).or_default() += 1;
            }
            Err(e) => b.record_failure(id, &e),
        },
    )
    .await?;
    finish_pages(ctx, b).await?;
    if let Some((v, _)) = versions.into_iter().max_by_key(|(_, n)| *n) {
        b.format_version = v;
    }
    Ok(())
}

/// Fill the rows of one probed file, with its key columns' page
/// statistics. Returns its format version.
pub fn add_footer(
    b: &mut Builder,
    file_id: u64,
    size: u64,
    footer: ParquetFooter,
    pages: FooterPages,
) -> String {
    add_footer_with(b, file_id, size, footer, pages, &|md, reg| {
        register_by_path(md, reg)
    })
}

/// [`add_footer`], with `register` assigning the field id of each leaf
/// column (Delta maps physical column names back to logical ones).
pub fn add_footer_with(
    b: &mut Builder,
    file_id: u64,
    size: u64,
    footer: ParquetFooter,
    pages: FooterPages,
    register: &dyn Fn(&ParquetMetaData, &mut FieldRegistry) -> Vec<i32>,
) -> String {
    let f = &mut b.files[file_id as usize];
    f.size_bytes = size;
    f.meta_bytes = Some(footer.meta_bytes);
    f.encryption = footer.encryption;
    f.probe = ProbeStatus::Ok;
    let Some(md) = footer.metadata else {
        b.warn(
            warn::ENCRYPTED_FILE,
            "encrypted Parquet footers were recorded without column detail",
        );
        return "1".into();
    };
    if footer.encryption == Encryption::PlaintextFooter {
        b.warn(
            warn::ENCRYPTED_FILE,
            "plaintext-footer encrypted Parquet files found",
        );
    }
    let facts = file_facts(&md);
    let f = &mut b.files[file_id as usize];
    f.row_count = Some(facts.row_count);
    f.writer = facts.writer.clone();
    f.format_version = Some(facts.format_version.clone());
    if let Some(frag) = f.fragment_id.and_then(|fid| b.fragment_mut(fid)) {
        frag.row_count = facts.row_count;
    }
    let ids = register(&md, &mut b.fields);
    for (d, id) in md.file_metadata().schema_descr().columns().iter().zip(&ids) {
        if key_kind(d) == KeyKind::Decimal {
            b.decimal_scales.insert((file_id, *id), d.type_scale());
        }
    }
    // The writer's declared sort order (`sorting_columns` of the first row
    // group): a vote for the table's query key.
    if let Some(first) = md
        .row_groups()
        .first()
        .and_then(|rg| rg.sorting_columns())
        .and_then(|s| s.first())
        && let Some(id) = ids.get(first.column_idx as usize)
    {
        *b.sort_votes.entry(*id).or_default() += 1;
    }
    // ALP (Parquet 2.14, a preview) is not decodable by readers that
    // predate it: worth knowing before an engine is asked to read the table.
    if md
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .any(|c| c.encodings().any(|e| e == Encoding::ALP))
    {
        b.warn(
            warn::NEWER_ENCODING,
            "columns use the ALP encoding (Parquet 2.14, preview): readers older than it cannot decode them",
        );
    }
    b.chunks.extend(chunk_rows(&md, file_id, &ids));
    if let Some(mut p) = pages.pending {
        for j in &mut p.jobs {
            j.field_id = ids.get(j.column).copied().unwrap_or(-1);
        }
        p.jobs.retain(|j| j.field_id != -1);
        if !p.jobs.is_empty() {
            b.pending_pages.push((file_id, p));
        }
    }
    for p in pages.done {
        if let Some(&field_id) = ids.get(p.column) {
            b.pages.push(crate::model::ChunkPages {
                file_id,
                unit_ordinal: p.row_group as u32,
                field_id,
                pages: p.pages,
                point_share: p.point_share,
            });
        }
    }
    facts.format_version
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_formatting() {
        assert_eq!(format_decimal(12345, 2), "123.45");
        assert_eq!(format_decimal(-5, 3), "-0.005");
        assert_eq!(format_decimal(7, 0), "7");
    }

    #[test]
    fn half_floats() {
        assert_eq!(f16_to_f64(&[0x00, 0x3c]), Some(1.0));
        assert_eq!(f16_to_f64(&[0x00, 0xc0]), Some(-2.0));
        assert_eq!(f16_to_f64(&[0x00, 0x7c]), Some(f64::INFINITY));
    }

    fn geometry_metadata(bbox: Option<(f64, f64, f64, f64)>) -> ParquetMetaData {
        use parquet::basic::Repetition;
        use parquet::file::metadata::{FileMetaData, RowGroupMetaData};
        use parquet::geospatial::bounding_box::BoundingBox;
        use parquet::geospatial::statistics::GeospatialStatistics;
        let leaf = Type::primitive_type_builder("g", PhysicalType::BYTE_ARRAY)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(Some(LogicalType::geometry(None)))
            .build()
            .unwrap();
        let schema = Type::group_type_builder("s")
            .with_fields(vec![Arc::new(leaf)])
            .build()
            .unwrap();
        let descr = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let mut col = ColumnChunkMetaData::builder(descr.column(0)).set_num_values(10);
        if let Some((x0, x1, y0, y1)) = bbox {
            col = col.set_geo_statistics(Box::new(GeospatialStatistics::new(
                Some(BoundingBox::new(x0, x1, y0, y1)),
                None,
            )));
        }
        let rg = RowGroupMetaData::builder(descr.clone())
            .set_num_rows(10)
            .set_column_metadata(vec![col.build().unwrap()])
            .build()
            .unwrap();
        ParquetMetaData::new(FileMetaData::new(1, 10, None, None, descr, None), vec![rg])
    }

    #[test]
    fn a_geometry_bounding_box_is_the_chunks_zone() {
        let rows = chunk_rows(&geometry_metadata(Some((1.0, 5.0, -2.0, 3.0))), 0, &[7]);
        assert_eq!(
            rows[0].min_sort_key.as_deref(),
            keycodec::float_key(1.0).as_deref()
        );
        assert_eq!(
            rows[0].max_sort_key.as_deref(),
            keycodec::float_key(5.0).as_deref()
        );
        assert_eq!(rows[0].min_display.as_deref(), Some("POINT(1 -2)"));
        assert_eq!(rows[0].max_display.as_deref(), Some("POINT(5 3)"));
        // A box across the antimeridian is no interval on x.
        let wrap = chunk_rows(&geometry_metadata(Some((170.0, -170.0, 0.0, 1.0))), 0, &[7]);
        assert_eq!(wrap[0].min_sort_key, None);
        let none = chunk_rows(&geometry_metadata(None), 0, &[7]);
        assert_eq!(none[0].max_sort_key, None);
        // Its column statistics are never needed.
        let md = geometry_metadata(None);
        assert!(!stats_kept(md.file_metadata().schema_descr())[0]);
    }

    fn footer_tail(file: &[u8]) -> Tail {
        Tail {
            bytes: Bytes::copy_from_slice(file),
            total_size: file.len() as u64,
            etag: None,
            gap_reads: 0,
        }
    }

    #[test]
    fn footers_of_one_schema_share_its_decoding() {
        let a = corecut_testkit::parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 4, 50);
        let b = corecut_testkit::parquet_gen::int_file(&(5..90).collect::<Vec<_>>(), 2, 20);
        let other = corecut_testkit::parquet_gen::wide_file(3, 10);
        let dec = FooterDecoder::default();
        let md = |f: &[u8]| {
            parse_footer_with(&footer_tail(f), "k", Some(&dec))
                .unwrap()
                .metadata
                .unwrap()
        };
        let (ma, mb, mo) = (md(&a), md(&b), md(&other));
        assert!(Arc::ptr_eq(
            &ma.file_metadata().schema_descr_ptr(),
            &mb.file_metadata().schema_descr_ptr()
        ));
        assert!(!Arc::ptr_eq(
            &ma.file_metadata().schema_descr_ptr(),
            &mo.file_metadata().schema_descr_ptr()
        ));
        // Decoded with a reused schema, a footer reads as it did alone.
        let alone = parse_footer(&footer_tail(&b), "k")
            .unwrap()
            .metadata
            .unwrap();
        assert_eq!(chunk_rows(&mb, 1, &[1, 2]), chunk_rows(&alone, 1, &[1, 2]));
        assert_eq!(file_facts(&mb), file_facts(&alone));
    }

    #[test]
    fn the_schema_field_is_found_without_decoding() {
        let f = corecut_testkit::parquet_gen::int_file(&[1, 2, 3], 1, 10);
        let len = u32::from_le_bytes(f[f.len() - 8..f.len() - 4].try_into().unwrap()) as usize;
        let footer = &f[f.len() - 8 - len..f.len() - 8];
        let span = thrift_lite::field_span(footer, 2).unwrap().unwrap();
        let (fields, _) = thrift_lite::decode_struct(footer).unwrap();
        let schema = thrift_lite::field(&fields, 2).unwrap();
        let mut re = Vec::new();
        thrift_lite::put_struct(&mut re, &[(2, schema.clone())]);
        // The span holds exactly the list's bytes.
        assert!(re.windows(span.len()).any(|w| w == &footer[span.clone()]));
        assert_eq!(thrift_lite::field_span(footer, 99).unwrap(), None);
    }

    #[test]
    fn need_checks_magic() {
        let t = Tail {
            bytes: Bytes::from_static(b"xxxx\x04\x00\x00\x00PAR1"),
            total_size: 100,
            etag: None,
            gap_reads: 0,
        };
        assert_eq!(need(&t).unwrap(), 12);
        let bad = Tail {
            bytes: Bytes::from_static(b"\x04\x00\x00\x00NOPE"),
            ..t
        };
        assert!(need(&bad).is_err());
    }
}
