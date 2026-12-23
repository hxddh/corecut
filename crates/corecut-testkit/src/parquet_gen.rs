//! Real Parquet files written with parquet-rs.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{
    ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter, RowGroupMetaData,
};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder};

fn write(batch: &RecordBatch, props: WriterProperties) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).expect("writer");
    w.write(batch).expect("write");
    w.close().expect("close");
    buf
}

fn base_props() -> WriterPropertiesBuilder {
    WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).expect("level")))
}

/// [`int_file`] written by `created_by` (the footer's writer string).
pub fn int_file_by(
    values: &[i64],
    tags: usize,
    rows_per_group: usize,
    created_by: &str,
) -> Vec<u8> {
    int_file_props(
        values,
        tags,
        base_props()
            .set_max_row_group_row_count(Some(rows_per_group))
            .set_created_by(created_by.to_string())
            .build(),
    )
}

/// Two columns: `id: int64` with the given values and `tag: utf8` drawn from
/// `tags` distinct strings. Row groups of `rows_per_group` rows.
pub fn int_file(values: &[i64], tags: usize, rows_per_group: usize) -> Vec<u8> {
    int_file_props(
        values,
        tags,
        base_props()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build(),
    )
}

/// Two int64 columns, `id` and `uid` (say, a time key and a random
/// identifier). Row groups of `rows_per_group` rows.
pub fn two_int_file(id: &[i64], uid: &[i64], rows_per_group: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(id.to_vec())),
            Arc::new(Int64Array::from(uid.to_vec())),
        ],
    )
    .expect("batch");
    write(
        &batch,
        base_props()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build(),
    )
}

/// [`two_int_file`] beside 24 random bytes a row: a key that
/// is a small part of its table, as most are.
pub fn keyed_file(id: &[i64], uid: &[i64], rows_per_group: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let mix = |v: i64, salt: u64| {
        let x = (v as u64 ^ salt).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (x ^ (x >> 29))
            .wrapping_mul(0xbf58_476d_1ce4_e5b9)
            .to_le_bytes()
    };
    let payload = id
        .iter()
        .map(|v| [mix(*v, 1), mix(*v, 2 << 32), mix(*v, 3 << 48)].concat());
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(id.to_vec())),
            Arc::new(Int64Array::from(uid.to_vec())),
            Arc::new(BinaryArray::from_iter_values(payload)),
        ],
    )
    .expect("batch");
    write(
        &batch,
        base_props()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build(),
    )
}

/// [`two_int_file`] with data pages of `rows_per_page` rows (and their
/// page index).
pub fn paged_file(id: &[i64], uid: &[i64], rows_per_group: usize, rows_per_page: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(id.to_vec())),
            Arc::new(Int64Array::from(uid.to_vec())),
        ],
    )
    .expect("batch");
    write(
        &batch,
        base_props()
            .set_max_row_group_row_count(Some(rows_per_group))
            .set_data_page_row_count_limit(rows_per_page)
            .set_write_batch_size(rows_per_page)
            .build(),
    )
}

/// Iceberg-style columns with field ids: `id` (1), `tag` (2) and `old` (3),
/// a column the table's current schema no longer has.
pub fn int_file_with_dropped(values: &[i64]) -> Vec<u8> {
    let with_id = |f: Field, id: i32| {
        f.with_metadata(std::collections::HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]))
    };
    let schema = Arc::new(Schema::new(vec![
        with_id(Field::new("id", DataType::Int64, false), 1),
        with_id(Field::new("tag", DataType::Utf8, false), 2),
        with_id(Field::new("old", DataType::Utf8, false), 3),
    ]));
    let text: Vec<String> = values
        .iter()
        .map(|v| format!("payload-{v:08}-xxxxxxxxxxxxxxxx"))
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(values.to_vec())),
            Arc::new(StringArray::from(
                values
                    .iter()
                    .map(|v| format!("tag-{}", v % 4))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(text)),
        ],
    )
    .expect("batch");
    let mut out = Vec::new();
    let mut w = ArrowWriter::try_new(&mut out, schema, Some(base_props().build())).expect("writer");
    w.write(&batch).expect("write");
    w.close().expect("close");
    out
}

fn int_file_props(values: &[i64], tags: usize, props: WriterProperties) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let tag: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(i, _)| format!("tag-{:04}", i % tags.max(1)))
        .collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(tag)) as ArrayRef,
        ],
    )
    .expect("batch");
    write(&batch, props)
}

/// Low-cardinality strings: every data page stays dictionary encoded.
pub fn dictionary_file(rows: usize) -> Vec<u8> {
    let values: Vec<i64> = (0..rows as i64).collect();
    int_file(&values, 8, rows)
}

/// High-cardinality strings with a tiny dictionary page limit: the writer
/// falls back to PLAIN for most data pages (genuine dictionary degradation).
pub fn degraded_dictionary_file(rows: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    // A column a dictionary serves well (8 values) in the first row
    // groups whose values turn unique later: those chunks fall back.
    let payload: Vec<String> = (0..rows)
        .map(|i| {
            if i < rows / 2 {
                format!("category-{}", i % 8)
            } else {
                format!("unique-value-{i:08}-{}", i * 7919)
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(payload)) as ArrayRef],
    )
    .expect("batch");
    write(
        &batch,
        base_props()
            .set_max_row_group_row_count(Some((rows / 4).max(1)))
            .set_dictionary_page_size_limit(1024)
            .set_data_page_size_limit(1024)
            .set_data_page_row_count_limit(64)
            .set_write_batch_size(64)
            .build(),
    )
}

/// `cols` int64 columns with long names, producing a footer well above 32 KiB.
pub fn wide_file(cols: usize, rows: usize) -> Vec<u8> {
    let fields: Vec<Field> = (0..cols)
        .map(|i| {
            Field::new(
                format!("a_rather_long_column_name_number_{i:05}"),
                DataType::Int64,
                false,
            )
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays: Vec<ArrayRef> = (0..cols)
        .map(|c| {
            Arc::new(Int64Array::from(
                (0..rows as i64).map(|r| r * c as i64).collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect();
    let batch = RecordBatch::try_new(schema, arrays).expect("batch");
    write(&batch, base_props().build())
}

/// Footer length + 8 of a Parquet file.
pub fn footer_total(file: &[u8]) -> u64 {
    let n = file.len();
    u64::from(u32::from_le_bytes(
        file[n - 8..n - 4].try_into().expect("len"),
    )) + 8
}

/// Decode a file's footer metadata.
pub fn metadata(file: &[u8]) -> ParquetMetaData {
    let total = footer_total(file) as usize;
    let n = file.len();
    ParquetMetaDataReader::decode_metadata(&file[n - total..n - 8]).expect("metadata")
}

/// Rewrite the footer without `encoding_stats` (as Parquet 1.0 writers did),
/// leaving the data region byte-identical.
pub fn strip_encoding_stats(file: &[u8]) -> Vec<u8> {
    let md = metadata(file);
    let row_groups: Vec<RowGroupMetaData> = md
        .row_groups()
        .iter()
        .map(|rg| {
            let mut b = rg.clone().into_builder();
            let cols = b
                .take_columns()
                .into_iter()
                .map(|c| {
                    c.into_builder()
                        .clear_page_encoding_stats()
                        .build()
                        .expect("column")
                })
                .collect();
            b.set_column_metadata(cols).build().expect("row group")
        })
        .collect();
    let rebuilt = md.into_builder().set_row_groups(row_groups).build();
    let total = footer_total(file) as usize;
    let mut out = file[..file.len() - total].to_vec();
    let mut footer = Vec::new();
    ParquetMetaDataWriter::new(&mut footer, &rebuilt)
        .finish()
        .expect("footer");
    out.extend_from_slice(&footer);
    out
}

/// A file whose last 8 bytes declare an encrypted footer (`PARE`).
pub fn encrypted_footer_file(payload: usize) -> Vec<u8> {
    let mut out = b"PARE".to_vec();
    out.extend(std::iter::repeat_n(0xAB, payload));
    let footer_len = 64u32;
    out.extend(std::iter::repeat_n(0xCD, footer_len as usize));
    out.extend_from_slice(&footer_len.to_le_bytes());
    out.extend_from_slice(b"PARE");
    out
}

/// One `utf8` column named `column` holding `values`, written with `compression`.
pub fn strings_file(column: &str, values: &[String], compression: Compression) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(column, DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(values.to_vec())) as ArrayRef],
    )
    .expect("batch");
    write(
        &batch,
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_compression(compression)
            .set_dictionary_enabled(false)
            .build(),
    )
}

/// [`strings_file`] whose writer truncates statistics to `len` bytes (as
/// parquet-rs and parquet-mr do, marking a truncated max inexact).
pub fn strings_file_truncated(column: &str, values: &[String], len: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(column, DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(values.to_vec())) as ArrayRef],
    )
    .expect("batch");
    write(
        &batch,
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_statistics_truncate_length(Some(len))
            .set_dictionary_enabled(false)
            .build(),
    )
}

/// One column `name` holding `array`, row groups of `rows_per_group` rows,
/// chunk statistics and no dictionary (so string bounds are exact prefixes).
pub fn column_file(name: &str, array: ArrayRef, rows_per_group: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        name,
        array.data_type().clone(),
        false,
    )]));
    let batch = RecordBatch::try_new(schema, vec![array]).expect("batch");
    write(
        &batch,
        base_props()
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(Some(rows_per_group))
            .build(),
    )
}

/// `DECIMAL(precision, scale)` values (unscaled), see [`column_file`].
pub fn decimal_file(
    name: &str,
    unscaled: &[i128],
    precision: u8,
    scale: i8,
    rows_per_group: usize,
) -> Vec<u8> {
    let a = arrow_array::Decimal128Array::from(unscaled.to_vec())
        .with_precision_and_scale(precision, scale)
        .expect("decimal type");
    column_file(name, Arc::new(a), rows_per_group)
}

/// Bytes that do not compress: a xorshift stream.
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

/// [`column_file`] with one binary column `blob`: `rows` distinct
/// incompressible values of `len` bytes.
pub fn blobs_file(rows: usize, len: usize, rows_per_group: usize) -> Vec<u8> {
    let values = (0..rows).map(|i| noise(i as u64 + 1, len));
    let a = arrow_array::BinaryArray::from_iter_values(values);
    column_file("blob", Arc::new(a), rows_per_group)
}

/// One binary column `blob` of `rows` distinct incompressible values of
/// `len` bytes, dictionary-encoded throughout (one row group, ZSTD). With
/// `size_stats` the writer records statistics, `SizeStatistics` among them;
/// without, none.
pub fn unique_binary_file(rows: usize, len: usize, size_stats: bool) -> Vec<u8> {
    let values: Vec<Vec<u8>> = (0..rows).map(|i| noise(i as u64 + 1, len)).collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "blob",
        DataType::Binary,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(arrow_array::BinaryArray::from_iter_values(values.iter())) as ArrayRef],
    )
    .expect("batch");
    write(
        &batch,
        WriterProperties::builder()
            .set_statistics_enabled(if size_stats {
                EnabledStatistics::Chunk
            } else {
                EnabledStatistics::None
            })
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).expect("level")))
            .set_dictionary_enabled(true)
            .set_dictionary_page_size_limit(64 << 20)
            .set_max_row_group_row_count(Some(rows.max(1)))
            .build(),
    )
}

/// A Parquet file with `id: int64` and a shredded variant column `v`
/// (group annotated `VARIANT(1)`: `metadata`, `value`, `typed_value:
/// int64`), written uncompressed in one row group. Rows below `typed_rows`
/// are shredded into `typed_value`; the others keep `residual_len` bytes
/// in the residual `value`.
pub fn variant_file(rows: usize, typed_rows: usize, residual_len: usize) -> Vec<u8> {
    use parquet::basic::{LogicalType, Repetition, Type as Physical};
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;

    let leaf = |name: &str, ty: Physical, rep: Repetition| {
        Arc::new(
            Type::primitive_type_builder(name, ty)
                .with_repetition(rep)
                .build()
                .expect("leaf"),
        )
    };
    let v = Type::group_type_builder("v")
        .with_repetition(Repetition::OPTIONAL)
        .with_logical_type(Some(LogicalType::variant(Some(1))))
        .with_fields(vec![
            leaf("metadata", Physical::BYTE_ARRAY, Repetition::REQUIRED),
            leaf("value", Physical::BYTE_ARRAY, Repetition::OPTIONAL),
            leaf("typed_value", Physical::INT64, Repetition::OPTIONAL),
        ])
        .build()
        .expect("variant group");
    let schema = Type::group_type_builder("schema")
        .with_fields(vec![
            leaf("id", Physical::INT64, Repetition::REQUIRED),
            Arc::new(v),
        ])
        .build()
        .expect("schema");
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut buf = Vec::new();
    let mut w =
        SerializedFileWriter::new(&mut buf, Arc::new(schema), Arc::new(props)).expect("writer");
    let mut rg = w.next_row_group().expect("row group");
    let typed = |i: usize| i < typed_rows;
    let mut col_i = 0;
    while let Some(mut col) = rg.next_column().expect("column") {
        match col_i {
            0 => {
                let ids: Vec<i64> = (0..rows as i64).collect();
                col.typed::<Int64Type>()
                    .write_batch(&ids, None, None)
                    .expect("id");
            }
            1 => {
                let meta: Vec<ByteArray> = (0..rows)
                    .map(|_| ByteArray::from(vec![1u8, 0, 0]))
                    .collect();
                let defs = vec![1i16; rows];
                col.typed::<ByteArrayType>()
                    .write_batch(&meta, Some(&defs), None)
                    .expect("metadata");
            }
            2 => {
                let vals: Vec<ByteArray> = (0..rows)
                    .filter(|i| !typed(*i))
                    .map(|i| ByteArray::from(noise(i as u64 + 7, residual_len)))
                    .collect();
                let defs: Vec<i16> = (0..rows).map(|i| if typed(i) { 1 } else { 2 }).collect();
                col.typed::<ByteArrayType>()
                    .write_batch(&vals, Some(&defs), None)
                    .expect("value");
            }
            _ => {
                let vals: Vec<i64> = (0..rows).filter(|i| typed(*i)).map(|i| i as i64).collect();
                let defs: Vec<i16> = (0..rows).map(|i| if typed(i) { 2 } else { 1 }).collect();
                col.typed::<Int64Type>()
                    .write_batch(&vals, Some(&defs), None)
                    .expect("typed_value");
            }
        }
        col.close().expect("close column");
        col_i += 1;
    }
    rg.close().expect("close row group");
    w.close().expect("close");
    buf
}
