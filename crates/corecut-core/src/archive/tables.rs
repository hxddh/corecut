//! The seven model tables as Arrow record batches.
//!
//! Rows go through their serde form, so the archive columns always match
//! what the JSON reports show. Every column is nullable.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, ListBuilder,
    StringBuilder, UInt32Builder, UInt64Builder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::{CoreError, Result};
use crate::model::Dataset;

/// Column types used by the archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Col {
    Str,
    I32,
    U32,
    I64,
    U64,
    F64,
    Bool,
    /// Hex string in serde, binary in Arrow.
    Blob,
    StrList,
    I32List,
    /// Any serde value, stored as JSON text.
    Json,
}

/// Name and columns of one table.
#[derive(Debug, Clone, Copy)]
pub struct TableSpec {
    pub name: &'static str,
    pub cols: &'static [(&'static str, Col)],
}

use Col::*;

pub const DATASET_META: TableSpec = TableSpec {
    name: "dataset_meta",
    cols: &[
        ("dataset_id", Str),
        ("format", Str),
        ("format_version", Str),
        ("location", Str),
        ("metadata_resolution", Str),
        ("scanned_at_ms", I64),
        ("current_snapshot_id", I64),
        ("reader_feature_flags", U64),
        ("writer_feature_flags", U64),
        ("orphan_analysis", Json),
        ("orphan_grace_hours", U64),
        ("warnings", Json),
        ("telemetry", Json),
        ("partial", Bool),
        ("redaction", Str),
        ("table_keys", Json),
    ],
};

pub const SNAPSHOTS: TableSpec = TableSpec {
    name: "snapshots",
    cols: &[
        ("snapshot_id", I64),
        ("parent_id", I64),
        ("sequence_number", I64),
        ("timestamp_ms", I64),
        ("operation", Str),
        ("is_current", Bool),
        ("refs", StrList),
    ],
};

pub const FIELDS: TableSpec = TableSpec {
    name: "fields",
    cols: &[
        ("field_id", I32),
        ("name", Str),
        ("path", Str),
        ("physical_type", Str),
        ("logical_type", Str),
        ("is_system_lineage", Bool),
        ("is_tombstoned", Bool),
        ("key_kind", Str),
        ("extra_bytes", U64),
    ],
};

pub const FRAGMENTS: TableSpec = TableSpec {
    name: "fragments",
    cols: &[
        ("fragment_id", U64),
        ("partition", Str),
        ("row_count", U64),
        ("deleted_rows", U64),
        ("has_index_coverage", Bool),
    ],
};

pub const FILES: TableSpec = TableSpec {
    name: "files",
    cols: &[
        ("file_id", U64),
        ("fragment_id", U64),
        ("path", Str),
        ("kind", Str),
        ("reachability", Str),
        ("size_bytes", U64),
        ("meta_bytes", U64),
        ("row_count", U64),
        ("mtime_ms", I64),
        ("writer", Str),
        ("format_version", Str),
        ("encryption", Str),
        ("tombstoned_bytes", U64),
        ("lineage_bytes", U64),
        ("probe", Str),
    ],
};

pub const CHUNKS: TableSpec = TableSpec {
    name: "chunks",
    cols: &[
        ("file_id", U64),
        ("unit_ordinal", U32),
        ("field_id", I32),
        ("row_count", U64),
        ("compressed_bytes", U64),
        ("uncompressed_bytes", U64),
        ("codec", Str),
        ("encodings", StrList),
        ("data_page_plain_ratio", F64),
        ("dict_present", Bool),
        ("null_count", U64),
        ("distinct_count", U64),
        ("min_sort_key", Blob),
        ("max_sort_key", Blob),
        ("min_display", Str),
        ("max_display", Str),
        ("has_bloom", Bool),
        ("has_page_index", Bool),
        ("min_rank", U64),
        ("max_rank", U64),
        ("unencoded_bytes", U64),
    ],
};

pub const TABLE_INDICES: TableSpec = TableSpec {
    name: "table_indices",
    cols: &[
        ("index_id", Str),
        ("name", Str),
        ("kind", Str),
        ("fields", I32List),
        ("covered_fragments", U64),
        ("uncovered_fragments", U64),
        ("size_bytes", U64),
    ],
};

/// All tables in archive order.
pub const ALL: [TableSpec; 7] = [
    DATASET_META,
    SNAPSHOTS,
    FIELDS,
    FRAGMENTS,
    FILES,
    CHUNKS,
    TABLE_INDICES,
];

/// Columns that carry raw statistic values (never exposed over MCP).
pub const RAW_VALUE_COLUMNS: [&str; 4] =
    ["min_sort_key", "max_sort_key", "min_display", "max_display"];

fn arrow_type(c: Col) -> DataType {
    match c {
        Str | Json => DataType::Utf8,
        I32 => DataType::Int32,
        U32 => DataType::UInt32,
        I64 => DataType::Int64,
        U64 => DataType::UInt64,
        F64 => DataType::Float64,
        Bool => DataType::Boolean,
        Blob => DataType::Binary,
        StrList => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        I32List => DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
    }
}

pub fn schema(spec: &TableSpec) -> Arc<Schema> {
    Arc::new(Schema::new(
        spec.cols
            .iter()
            .map(|(n, c)| Field::new(*n, arrow_type(*c), true))
            .collect::<Vec<_>>(),
    ))
}

fn bad(table: &str, col: &str, msg: impl std::fmt::Display) -> CoreError {
    CoreError::ArchiveCorrupt(format!("{table}.{col}: {msg}"))
}

fn build_column(
    spec: &TableSpec,
    name: &str,
    col: Col,
    rows: &[Map<String, Value>],
) -> Result<ArrayRef> {
    let get = |r: &Map<String, Value>| r.get(name).filter(|v| !v.is_null()).cloned();
    let err = |m: &str| bad(spec.name, name, m);
    Ok(match col {
        Str => {
            let mut b = StringBuilder::new();
            for r in rows {
                match get(r) {
                    Some(Value::String(s)) => b.append_value(s),
                    Some(other) => b.append_value(other.to_string()),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Json => {
            let mut b = StringBuilder::new();
            for r in rows {
                match get(r) {
                    Some(v) => {
                        b.append_value(serde_json::to_string(&v).map_err(|e| err(&e.to_string()))?)
                    }
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        I32 => {
            let mut b = Int32Builder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_i64()).map(|v| v as i32));
            }
            Arc::new(b.finish())
        }
        U32 => {
            let mut b = UInt32Builder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_u64()).map(|v| v as u32));
            }
            Arc::new(b.finish())
        }
        I64 => {
            let mut b = Int64Builder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_i64()));
            }
            Arc::new(b.finish())
        }
        U64 => {
            let mut b = UInt64Builder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_u64()));
            }
            Arc::new(b.finish())
        }
        F64 => {
            let mut b = Float64Builder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_f64()));
            }
            Arc::new(b.finish())
        }
        Bool => {
            let mut b = BooleanBuilder::new();
            for r in rows {
                b.append_option(get(r).and_then(|v| v.as_bool()));
            }
            Arc::new(b.finish())
        }
        Blob => {
            let mut b = BinaryBuilder::new();
            for r in rows {
                match get(r) {
                    Some(Value::String(h)) => {
                        b.append_value(hex::decode(h).map_err(|e| err(&e.to_string()))?)
                    }
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        StrList => {
            let mut b = ListBuilder::new(StringBuilder::new());
            for r in rows {
                match get(r) {
                    Some(Value::Array(a)) => {
                        for v in a {
                            b.values().append_option(v.as_str());
                        }
                        b.append(true);
                    }
                    _ => b.append(false),
                }
            }
            Arc::new(b.finish())
        }
        I32List => {
            let mut b = ListBuilder::new(Int32Builder::new());
            for r in rows {
                match get(r) {
                    Some(Value::Array(a)) => {
                        for v in a {
                            b.values().append_option(v.as_i64().map(|x| x as i32));
                        }
                        b.append(true);
                    }
                    _ => b.append(false),
                }
            }
            Arc::new(b.finish())
        }
    })
}

/// Rows → record batch.
/// Rows converted at a time: their JSON form is far larger than the rows.
const TO_BATCH_CHUNK: usize = 16_384;

pub fn to_batch<T: Serialize>(spec: &TableSpec, rows: &[T]) -> Result<RecordBatch> {
    let mut parts = Vec::new();
    for chunk in rows.chunks(TO_BATCH_CHUNK) {
        let maps: Vec<Map<String, Value>> = chunk
            .iter()
            .map(|r| match serde_json::to_value(r) {
                Ok(Value::Object(m)) => Ok(m),
                Ok(_) => Err(bad(spec.name, "*", "row is not an object")),
                Err(e) => Err(bad(spec.name, "*", e)),
            })
            .collect::<Result<_>>()?;
        let cols = spec
            .cols
            .iter()
            .map(|(n, c)| build_column(spec, n, *c, &maps))
            .collect::<Result<Vec<_>>>()?;
        parts.push(RecordBatch::try_new(schema(spec), cols).map_err(|e| bad(spec.name, "*", e))?);
    }
    match parts.len() {
        0 => {
            let empty: Vec<Map<String, Value>> = Vec::new();
            let cols = spec
                .cols
                .iter()
                .map(|(n, c)| build_column(spec, n, *c, &empty))
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema(spec), cols).map_err(|e| bad(spec.name, "*", e))
        }
        1 => Ok(parts.remove(0)),
        _ => arrow_select::concat::concat_batches(&schema(spec), &parts)
            .map_err(|e| bad(spec.name, "*", e)),
    }
}

fn cell(spec: &TableSpec, name: &str, col: Col, a: &dyn Array, i: usize) -> Result<Value> {
    if a.is_null(i) {
        return Ok(Value::Null);
    }
    let down = |m: &str| bad(spec.name, name, m);
    macro_rules! get {
        ($t:ty) => {
            a.as_any()
                .downcast_ref::<$t>()
                .ok_or_else(|| down("unexpected column type"))?
        };
    }
    Ok(match col {
        Str => Value::String(get!(StringArray).value(i).to_string()),
        Json => {
            serde_json::from_str(get!(StringArray).value(i)).map_err(|e| down(&e.to_string()))?
        }
        I32 => Value::from(get!(Int32Array).value(i)),
        U32 => Value::from(get!(UInt32Array).value(i)),
        I64 => Value::from(get!(Int64Array).value(i)),
        U64 => Value::from(get!(UInt64Array).value(i)),
        F64 => Value::from(get!(Float64Array).value(i)),
        Bool => Value::from(get!(BooleanArray).value(i)),
        Blob => Value::String(hex::encode(get!(BinaryArray).value(i))),
        StrList | I32List => {
            let l = get!(ListArray).value(i);
            let mut out = Vec::with_capacity(l.len());
            for j in 0..l.len() {
                out.push(cell(
                    spec,
                    name,
                    if col == StrList { Str } else { I32 },
                    l.as_ref(),
                    j,
                )?);
            }
            Value::Array(out)
        }
    })
}

/// Columns added after `corecut.archive/v1` was first written, which older
/// archives lack.
const ADDED_COLUMNS: &[(&str, &str)] = &[
    ("dataset_meta", "table_keys"),
    ("fields", "extra_bytes"),
    ("chunks", "unencoded_bytes"),
];

/// Record batch → rows.
pub fn from_batch<T: DeserializeOwned>(spec: &TableSpec, batch: &RecordBatch) -> Result<Vec<T>> {
    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let mut m = Map::new();
        for (name, col) in spec.cols {
            // Columns added since the archive was written are absent:
            // their fields take their serde defaults.
            let Some(a) = batch.column_by_name(name) else {
                if ADDED_COLUMNS.contains(&(spec.name, *name)) {
                    continue;
                }
                return Err(bad(spec.name, name, "missing column"));
            };
            m.insert((*name).to_string(), cell(spec, name, *col, a.as_ref(), i)?);
        }
        out.push(serde_json::from_value(Value::Object(m)).map_err(|e| bad(spec.name, "*", e))?);
    }
    Ok(out)
}

/// All seven tables of a dataset, in [`ALL`] order.
pub fn dataset_batches(ds: &Dataset) -> Result<Vec<(TableSpec, RecordBatch)>> {
    Ok(vec![
        (
            DATASET_META,
            to_batch(&DATASET_META, std::slice::from_ref(&ds.meta))?,
        ),
        (SNAPSHOTS, to_batch(&SNAPSHOTS, &ds.snapshots)?),
        (FIELDS, to_batch(&FIELDS, &ds.fields)?),
        (FRAGMENTS, to_batch(&FRAGMENTS, &ds.fragments)?),
        (FILES, to_batch(&FILES, &ds.files)?),
        (CHUNKS, to_batch(&CHUNKS, &ds.chunks)?),
        (TABLE_INDICES, to_batch(&TABLE_INDICES, &ds.indices)?),
    ])
}

/// Rebuild a dataset from its tables.
pub fn dataset_from_batches(get: impl Fn(&str) -> Option<RecordBatch>) -> Result<Dataset> {
    let need = |s: &TableSpec| {
        get(s.name).ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing table {}", s.name)))
    };
    let mut meta: Vec<crate::model::DatasetMeta> =
        from_batch(&DATASET_META, &need(&DATASET_META)?)?;
    if meta.len() != 1 {
        return Err(CoreError::ArchiveCorrupt(
            "dataset_meta must have one row".into(),
        ));
    }
    Ok(Dataset {
        meta: meta.remove(0),
        snapshots: from_batch(&SNAPSHOTS, &need(&SNAPSHOTS)?)?,
        fields: from_batch(&FIELDS, &need(&FIELDS)?)?,
        fragments: from_batch(&FRAGMENTS, &need(&FRAGMENTS)?)?,
        files: from_batch(&FILES, &need(&FILES)?)?,
        chunks: from_batch(&CHUNKS, &need(&CHUNKS)?)?,
        indices: from_batch(&TABLE_INDICES, &need(&TABLE_INDICES)?)?,
    })
}
