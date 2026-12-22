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
        ("maintenance", Json),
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
        ("covered_rows", U64),
        ("uncovered_rows", U64),
        ("uncovered_bytes", U64),
    ],
};

/// Page statistics of query-key column chunks (6.0+). Optional: written
/// only when the dataset has any, and an archive without it reads as a
/// dataset without page statistics. Readers before 6.0 verify its
/// checksum and ignore it.
pub const CHUNK_PAGES: TableSpec = TableSpec {
    name: "chunk_pages",
    cols: &[
        ("file_id", U64),
        ("unit_ordinal", U32),
        ("field_id", I32),
        ("pages", U32),
        ("point_share", F64),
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
    ("dataset_meta", "maintenance"),
    ("table_indices", "covered_rows"),
    ("table_indices", "uncovered_rows"),
    ("table_indices", "uncovered_bytes"),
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
            let v = cell(spec, name, *col, a.as_ref(), i)?;
            // The same for one written as null: nothing to say then.
            if v.is_null() && ADDED_COLUMNS.contains(&(spec.name, *name)) {
                continue;
            }
            m.insert((*name).to_string(), v);
        }
        out.push(serde_json::from_value(Value::Object(m)).map_err(|e| bad(spec.name, "*", e))?);
    }
    Ok(out)
}

/// Dense ranks of every chunk's sort keys (`chunks.min_rank` /
/// `max_rank`), as archiving fills them.
pub type Ranks = Vec<(Option<u64>, Option<u64>)>;

/// One table of a dataset. `ranks`, when given, replace the chunks' own
/// ranks.
pub fn table_batch(ds: &Dataset, spec: &TableSpec, ranks: Option<&Ranks>) -> Result<RecordBatch> {
    match spec.name {
        "dataset_meta" => to_batch(spec, std::slice::from_ref(&ds.meta)),
        "snapshots" => to_batch(spec, &ds.snapshots),
        "fields" => to_batch(spec, &ds.fields),
        "fragments" => to_batch(spec, &ds.fragments),
        "files" => to_batch(spec, &ds.files),
        "chunks" => super::chunk_table::to_batch(&ds.chunks, ranks.map(Vec::as_slice)),
        "table_indices" => to_batch(spec, &ds.indices),
        "chunk_pages" => to_batch(spec, &ds.pages),
        other => Err(CoreError::ArchiveCorrupt(format!("unknown table {other}"))),
    }
}

/// Rows `range` of the `chunks` table, with `ranks` (one pair per chunk of
/// the dataset).
pub fn chunk_slice(
    ds: &Dataset,
    range: std::ops::Range<usize>,
    ranks: &Ranks,
) -> Result<RecordBatch> {
    super::chunk_table::to_batch(&ds.chunks[range.clone()], Some(&ranks[range]))
}

/// All seven tables of a dataset, in [`ALL`] order, with the chunks' ranks
/// as they are.
pub fn dataset_batches(ds: &Dataset) -> Result<Vec<(TableSpec, RecordBatch)>> {
    ALL.iter()
        .map(|spec| Ok((*spec, table_batch(ds, spec, None)?)))
        .collect()
}

/// All seven tables of a dataset as an archive holds them: the chunks'
/// ranks filled ([`crate::archive::fill_ranks`]) without copying the
/// dataset.
pub fn archive_batches(ds: &Dataset) -> Result<Vec<(TableSpec, RecordBatch)>> {
    let ranks = crate::rules::chunk_ranks(ds);
    ALL.iter()
        .map(|spec| Ok((*spec, table_batch(ds, spec, Some(&ranks))?)))
        .collect()
}

/// Rebuild a dataset from its tables.
pub fn dataset_from_batches(get: impl Fn(&str) -> Option<RecordBatch>) -> Result<Dataset> {
    let mut b = DatasetBuilder::default();
    for spec in ALL {
        let batch = get(spec.name)
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing table {}", spec.name)))?;
        b.push(&spec, &batch)?;
    }
    b.finish()
}

/// Memory one row of `spec`'s table takes, without its strings.
pub fn row_bytes(spec: &TableSpec) -> u64 {
    use crate::model::*;
    use std::mem::size_of;
    (match spec.name {
        "dataset_meta" => size_of::<DatasetMeta>(),
        "snapshots" => size_of::<SnapshotRow>(),
        "fields" => size_of::<FieldRow>(),
        "fragments" => size_of::<FragmentRow>(),
        "files" => size_of::<FileRow>(),
        "chunks" => size_of::<ChunkRow>(),
        "table_indices" => size_of::<TableIndexRow>(),
        _ => size_of::<ChunkPages>(),
    }) as u64
}

/// A dataset rebuilt from its tables, batch by batch (a table may come in
/// several batches; none is kept once its rows are read).
#[derive(Debug, Default)]
pub struct DatasetBuilder {
    meta: Vec<crate::model::DatasetMeta>,
    snapshots: Vec<crate::model::SnapshotRow>,
    fields: Vec<crate::model::FieldRow>,
    fragments: Vec<crate::model::FragmentRow>,
    files: Vec<crate::model::FileRow>,
    chunks: Vec<crate::model::ChunkRow>,
    indices: Vec<crate::model::TableIndexRow>,
    pages: Vec<crate::model::ChunkPages>,
    seen: std::collections::BTreeSet<&'static str>,
}

impl DatasetBuilder {
    /// The rows of one batch of `spec`'s table.
    pub fn push(&mut self, spec: &TableSpec, batch: &RecordBatch) -> Result<()> {
        self.seen.insert(spec.name);
        match spec.name {
            "dataset_meta" => self.meta.extend(from_batch(spec, batch)?),
            "snapshots" => self.snapshots.extend(from_batch(spec, batch)?),
            "fields" => self.fields.extend(from_batch(spec, batch)?),
            "fragments" => self.fragments.extend(from_batch(spec, batch)?),
            "files" => self.files.extend(from_batch(spec, batch)?),
            "chunks" => super::chunk_table::from_batch(batch, &mut self.chunks)?,
            "table_indices" => self.indices.extend(from_batch(spec, batch)?),
            "chunk_pages" => self.pages.extend(from_batch(spec, batch)?),
            other => return Err(CoreError::ArchiveCorrupt(format!("unknown table {other}"))),
        }
        Ok(())
    }

    /// Room for `n` more rows of `spec`'s table.
    pub fn reserve(&mut self, spec: &TableSpec, n: usize) {
        if spec.name == "chunks" {
            self.chunks.reserve_exact(n);
        }
    }

    /// The dataset, once every table has been pushed.
    pub fn finish(mut self) -> Result<Dataset> {
        for spec in ALL {
            if !self.seen.contains(spec.name) {
                return Err(CoreError::ArchiveCorrupt(format!(
                    "missing table {}",
                    spec.name
                )));
            }
        }
        if self.meta.len() != 1 {
            return Err(CoreError::ArchiveCorrupt(
                "dataset_meta must have one row".into(),
            ));
        }
        Ok(Dataset {
            meta: self.meta.remove(0),
            snapshots: self.snapshots,
            fields: self.fields,
            fragments: self.fragments,
            files: self.files,
            chunks: self.chunks,
            indices: self.indices,
            pages: self.pages,
        })
    }
}
