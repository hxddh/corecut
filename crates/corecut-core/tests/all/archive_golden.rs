//! The compact in-memory rows (6.0) change nothing on disk or on the wire.
//!
//! `fixtures/archive_v1/mixed.corecut` was written by 5.0.1, before the
//! rows were made compact: parquet files of every kind of column (ints,
//! long unicode strings, dictionaries, decimals, binary with size
//! statistics, a wide file) and two hand-made chunk rows at the edges
//! (65-bit-ish counts, empty and repeated encodings, an 81-byte key, an
//! empty key, a long unicode display). Reading it and writing it again
//! gives the same tables, byte for byte; its rows serialize to the same
//! `corecut.report/v1` JSON 5.0.1 produced.
//!
//! One thing depends on the build, not on Corecut: whether `serde_json`
//! keeps object keys in insertion order (a feature another crate of the
//! workspace may turn on) or sorts them. It decides the key order of JSON
//! objects held as values: the report envelope's `data`, and the JSON
//! columns of `dataset_meta` (warnings, telemetry, table keys). The
//! fixture was written with insertion order; those are compared as JSON
//! values, everything else byte for byte.

use std::io::Read;
use std::path::PathBuf;

use bytes::Bytes;
use corecut_core::archive::{self, tables};
use corecut_core::model::{ChunkRow, DatasetMeta};
use corecut_core::report;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/archive_v1")
        .join(name)
}

/// Every entry of a `.corecut` (a STORED zip), by path.
fn entries(bytes: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut z = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
    (0..z.len())
        .map(|i| {
            let mut f = z.by_index(i).unwrap();
            let mut b = Vec::new();
            f.read_to_end(&mut b).unwrap();
            (f.name().unwrap().to_string(), b)
        })
        .collect()
}

/// The rows of a `dataset_meta` table file.
fn meta_rows(parquet: &[u8]) -> Vec<DatasetMeta> {
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        Bytes::from(parquet.to_vec()),
    )
    .unwrap()
    .build()
    .unwrap();
    reader
        .flat_map(|b| {
            tables::from_batch::<DatasetMeta>(&tables::DATASET_META, &b.unwrap()).unwrap()
        })
        .collect()
}

/// The rows of a `table_indices` table file.
fn index_rows(parquet: &[u8]) -> Vec<corecut_core::model::TableIndexRow> {
    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(
        parquet.to_vec(),
    ))
    .unwrap()
    .build()
    .unwrap()
    .flat_map(|b| tables::from_batch(&tables::TABLE_INDICES, &b.unwrap()).unwrap())
    .collect()
}

/// The keys of the first JSON object in `text` that starts at `file_id`,
/// through `max_rank`, in order.
fn row_keys(text: &str) -> Vec<String> {
    let start = text.find("\"file_id\"").unwrap();
    let re = regex::Regex::new(r#""([a-z_]+)":"#).unwrap();
    let mut keys = Vec::new();
    for c in re.captures_iter(&text[start..]) {
        keys.push(c[1].to_string());
        if &c[1] == "max_rank" {
            break;
        }
    }
    keys
}

fn golden() -> (Vec<u8>, archive::Archive) {
    let bytes = std::fs::read(fixture("mixed.corecut")).unwrap();
    let a = archive::read(Bytes::from(bytes.clone())).unwrap();
    (bytes, a)
}

#[test]
fn a_5_0_archive_is_written_again_byte_for_byte() {
    let (bytes, a) = golden();
    let again = archive::write(&a.snapshot, a.manifest.salt_fingerprint.clone()).unwrap();
    let (old, new) = (entries(&bytes), entries(&again));
    let names = |v: &[(String, Vec<u8>)]| v.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
    assert_eq!(names(&old), names(&new));
    for ((name, o), (_, n)) in old.iter().zip(&new) {
        // The tables are the rows; the manifest names the version that
        // wrote it, the findings the rules of this version.
        if name == "tables/dataset_meta.parquet" {
            assert_eq!(meta_rows(o), meta_rows(n));
        } else if name == "tables/table_indices.parquet" {
            // 7.0 adds columns (rows in and out of each index).
            assert_eq!(index_rows(o), index_rows(n));
        } else if name.starts_with("tables/") {
            assert!(o == n, "{name} differs");
        }
    }
    assert!(a.snapshot.dataset.chunks.len() > 40);
}

#[test]
fn rows_serialize_as_5_0_did() {
    let (_, a) = golden();
    let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    let want = std::fs::read_to_string(fixture("mixed.dataset.json")).unwrap();
    let got = serde_json::to_string_pretty(&report::Envelope::ok("dataset", &a.snapshot.dataset))
        .unwrap();
    assert!(
        json(&got) == json(&want),
        "dataset JSON differs from 5.0.1's"
    );
    // A row serialized on its own has 5.0.1's fields in 5.0.1's order.
    let row = serde_json::to_string(&a.snapshot.dataset.chunks[0]).unwrap();
    let chunks = want.find("\"chunks\"").unwrap();
    assert_eq!(row_keys(&row), row_keys(&want[chunks..]));
    assert_eq!(row_keys(&row).len(), 21);
    let want = std::fs::read_to_string(fixture("mixed.inspect.json")).unwrap();
    let got = serde_json::to_string_pretty(&report::Envelope::ok(
        "inspect",
        report::file_detail(&a.snapshot, 0, true).unwrap(),
    ))
    .unwrap();
    assert!(
        json(&got) == json(&want),
        "inspect JSON differs from 5.0.1's"
    );
    // And read back from that JSON, the same rows.
    let v: serde_json::Value = serde_json::from_str(&want).unwrap();
    let back: Vec<ChunkRow> = serde_json::from_value(v["data"]["chunks"].clone()).unwrap();
    let mine: Vec<&ChunkRow> = a
        .snapshot
        .dataset
        .chunks
        .iter()
        .filter(|c| c.file_id == 0)
        .collect();
    assert_eq!(back.iter().collect::<Vec<_>>(), mine);
}

#[test]
fn the_chunk_table_matches_its_serde_form_cell_for_cell() {
    let (_, a) = golden();
    let ds = &a.snapshot.dataset;
    let mut chunks = ds.chunks.clone();
    // NaN and infinities: JSON has no such numbers, both paths store null.
    chunks[0].data_page_plain_ratio = Some(f64::NAN);
    chunks[1].data_page_plain_ratio = Some(f64::INFINITY);
    let generic = tables::to_batch(&tables::CHUNKS, &chunks).unwrap();
    let mut ds2 = ds.clone();
    ds2.chunks = chunks;
    let typed = tables::table_batch(&ds2, &tables::CHUNKS, None).unwrap();
    assert_eq!(generic, typed);
    // Read back: the serde path and the typed one give the same rows.
    let via_serde: Vec<ChunkRow> = tables::from_batch(&tables::CHUNKS, &typed).unwrap();
    let mut b = tables::DatasetBuilder::default();
    for spec in tables::ALL {
        b.push(&spec, &tables::table_batch(&ds2, &spec, None).unwrap())
            .unwrap();
    }
    let typed_rows = b.finish().unwrap().chunks;
    assert_eq!(via_serde, typed_rows);
    assert_eq!(typed_rows[0].data_page_plain_ratio, None);
    assert_eq!(&typed_rows[2..], &ds.chunks[2..]);
}

#[test]
fn the_sql_tables_are_the_archive_tables() {
    // The sandbox builds its tables from the snapshot: the same cells as
    // the archive's own (which the first test holds equal to 5.0.1's).
    let (bytes, a) = golden();
    let stored: Vec<(String, Vec<u8>)> = entries(&bytes);
    for (spec, batch) in tables::archive_batches(&a.snapshot.dataset).unwrap() {
        let path = format!("tables/{}.parquet", spec.name);
        let (_, b) = stored.iter().find(|(n, _)| *n == path).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            Bytes::from(b.clone()),
        )
        .unwrap()
        .build()
        .unwrap();
        let parts: Vec<_> = reader.map(Result::unwrap).collect();
        if spec.name == tables::DATASET_META.name {
            assert_eq!(
                meta_rows(b),
                meta_rows(&archive::parquet_bytes(&batch).unwrap())
            );
        } else if spec.name == tables::TABLE_INDICES.name {
            assert_eq!(
                index_rows(b),
                index_rows(&archive::parquet_bytes(&batch).unwrap())
            );
        } else {
            let on_disk = arrow_select::concat::concat_batches(&batch.schema(), &parts).unwrap();
            assert_eq!(on_disk, batch, "{path}");
        }
    }
}
