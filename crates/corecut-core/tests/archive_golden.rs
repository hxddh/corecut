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

use std::io::Read;
use std::path::PathBuf;

use bytes::Bytes;
use corecut_core::archive::{self, tables};
use corecut_core::model::ChunkRow;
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
        if name.starts_with("tables/") {
            assert!(o == n, "{name} differs");
        }
    }
    assert!(a.snapshot.dataset.chunks.len() > 40);
}

#[test]
fn rows_serialize_as_5_0_did() {
    let (_, a) = golden();
    let want = std::fs::read_to_string(fixture("mixed.dataset.json")).unwrap();
    let got = serde_json::to_string_pretty(&report::Envelope::ok("dataset", &a.snapshot.dataset))
        .unwrap();
    assert!(got == want, "dataset JSON differs from 5.0.1's");
    let want = std::fs::read_to_string(fixture("mixed.inspect.json")).unwrap();
    let got = serde_json::to_string_pretty(&report::Envelope::ok(
        "inspect",
        &report::file_detail(&a.snapshot, 0, true).unwrap(),
    ))
    .unwrap();
    assert!(got == want, "inspect JSON differs from 5.0.1's");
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
        let on_disk = arrow_select::concat::concat_batches(&batch.schema(), &parts).unwrap();
        assert_eq!(on_disk, batch, "{path}");
    }
}
