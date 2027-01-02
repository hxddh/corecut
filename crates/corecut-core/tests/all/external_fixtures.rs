//! Datasets written by pylance and pyiceberg (tests/fixtures/generate.py),
//! checked against facts exported through those libraries' own APIs.

use crate::common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use common::{file, has_warning, scan_local};
use corecut_core::model::{FileKind, OrphanAnalysis, ProbeStatus, Reachability};
use corecut_core::scan::ScanOptions;
use serde_json::Value;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &dst);
        } else {
            std::fs::copy(e.path(), &dst).unwrap();
        }
    }
}

fn add_old_orphan(root: &Path, rel: &str) {
    let p = root.join(rel);
    std::fs::write(&p, vec![0u8; 99]).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&p)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(100 * 3600))
        .unwrap();
}

fn truth(name: &str) -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(fixtures().join(format!("{name}.truth.json"))).unwrap(),
    )
    .unwrap()
}

async fn check_lance(name: &str) {
    let t = truth(name);
    let d = tempfile::tempdir().unwrap();
    copy_dir(&fixtures().join(name), d.path());
    add_old_orphan(d.path(), "data/zz-orphan.lance");
    let (out, cx) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;

    assert_eq!(ds.meta.current_snapshot_id, t["version"].as_i64());
    assert_eq!(
        ds.meta.format_version,
        t["data_storage_version"].as_str().unwrap()
    );
    assert_eq!(
        ds.meta.orphan_analysis,
        OrphanAnalysis::Enabled,
        "{:?}",
        ds.meta.warnings
    );
    assert_eq!(ds.snapshots.len() as u64, t["manifests"].as_u64().unwrap());
    let schema: BTreeSet<i64> = t["schema_field_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();

    let frags = t["fragments"].as_array().unwrap();
    assert_eq!(ds.fragments.len(), frags.len());
    let mut data_files = 0u64;
    let mut live_rows = 0u64;
    for tf in frags {
        let id = tf["id"].as_u64().unwrap();
        let fr = ds
            .fragments
            .iter()
            .find(|f| f.fragment_id == id)
            .expect("fragment");
        assert_eq!(fr.row_count, tf["physical_rows"].as_u64().unwrap());
        assert_eq!(fr.deleted_rows, tf["num_deletions"].as_u64().unwrap());
        live_rows += fr.row_count - fr.deleted_rows;
        for tfile in tf["files"].as_array().unwrap() {
            data_files += 1;
            let rel = tfile["path"].as_str().unwrap();
            let f = file(ds, rel);
            assert_eq!(
                (f.kind, f.reachability),
                (FileKind::Data, Reachability::Active),
                "{rel}"
            );
            assert_eq!(f.probe, ProbeStatus::Ok, "{rel}");
            assert_eq!(
                f.size_bytes,
                tfile["file_size_bytes"].as_u64().unwrap(),
                "{rel}"
            );
            let label = format!("{}.{}", tfile["major"], tfile["minor"]);
            assert_eq!(f.format_version.as_deref(), Some(label.as_str()), "{rel}");
            let fields: Vec<i64> = tfile["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_i64().unwrap())
                .collect();
            let cols: Vec<i64> = tfile["column_indices"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_i64().unwrap())
                .collect();
            let mut want: Vec<(u32, i32)> = fields
                .iter()
                .zip(&cols)
                .filter(|(_, c)| **c >= 0)
                .map(|(fid, c)| (*c as u32, *fid as i32))
                .collect();
            want.sort();
            let mut got: Vec<(u32, i32)> = ds
                .chunks
                .iter()
                .filter(|c| c.file_id == f.file_id)
                .map(|c| (c.unit_ordinal, c.field_id))
                .collect();
            got.sort();
            assert_eq!(got, want, "{rel}");
            let bytes: u64 = ds
                .chunks
                .iter()
                .filter(|c| c.file_id == f.file_id)
                .map(|c| c.compressed_bytes)
                .sum();
            assert!(
                bytes > 0 && bytes < f.size_bytes,
                "{rel}: {bytes} of {}",
                f.size_bytes
            );
            let meta = f.meta_bytes.unwrap();
            assert!(
                meta > 40 && bytes + meta <= f.size_bytes,
                "{rel}: meta {meta}"
            );
            let has_dropped = fields.iter().any(|x| *x >= 0 && !schema.contains(x));
            assert_eq!(
                f.tombstoned_bytes > 0,
                has_dropped,
                "{rel}: dropped-column bytes"
            );
        }
    }
    assert_eq!(live_rows, t["count_rows"].as_u64().unwrap());
    let id = ds.fields.iter().find(|f| f.name == "id").unwrap();
    assert_eq!(
        id.key_kind,
        corecut_core::keycodec::KeyKind::Int,
        "leaf detection"
    );
    assert!(
        ds.fields
            .iter()
            .any(|f| f.is_tombstoned && f.name.starts_with("<dropped:"))
    );

    for ti in t["indices"].as_array().unwrap() {
        let idx = ds
            .indices
            .iter()
            .find(|i| i.index_id == ti["uuid"].as_str().unwrap())
            .expect("index");
        let covered = ti["fragment_ids"].as_array().unwrap().len() as u64;
        assert_eq!(idx.name, ti["name"].as_str().unwrap());
        assert_eq!(idx.covered_fragments, covered);
        assert_eq!(idx.uncovered_fragments, frags.len() as u64 - covered);
        assert!(idx.size_bytes.unwrap() > 0);
    }
    assert_eq!(
        file(ds, "data/zz-orphan.lance").reachability,
        Reachability::UnreferencedOrphan
    );
    let dels: Vec<_> = ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::LanceDeletion)
        .collect();
    assert!(
        !dels.is_empty()
            && dels
                .iter()
                .all(|f| f.reachability == Reachability::Active && f.size_bytes > 0)
    );
    let txns = ds
        .files
        .iter()
        .filter(|f| f.path.starts_with("_transactions/"));
    assert!(
        txns.clone()
            .filter(|f| f.reachability == Reachability::Active)
            .count()
            == 1
    );
    assert!(
        txns.clone()
            .all(|f| f.reachability != Reachability::UnreferencedOrphan)
    );

    let tel = cx.telemetry.snapshot();
    assert_eq!(tel.head, 0);
    assert_eq!(
        tel.get,
        // The version hint, each manifest, each data file.
        1 + t["manifests"].as_u64().unwrap() + data_files,
        "{tel:?}"
    );
}

#[tokio::test]
async fn pylance_v2_0_dataset() {
    check_lance("lance_v2_0").await;
}

#[tokio::test]
async fn pylance_v2_1_dataset() {
    check_lance("lance_v2_1").await;
}

#[tokio::test]
async fn pyiceberg_v2_table() {
    let t = truth("iceberg_v2");
    let d = tempfile::tempdir().unwrap();
    copy_dir(&fixtures().join("iceberg_v2"), d.path());
    add_old_orphan(d.path(), "data/zz-orphan.parquet");
    let opts = ScanOptions {
        rewrite_prefixes: vec![(
            t["original_location"].as_str().unwrap().to_string(),
            common::file_uri(d.path()),
        )],
        ..ScanOptions::default()
    };
    let (out, cx) = scan_local(d.path(), &opts).await;
    let ds = &out.dataset;
    assert_eq!(ds.meta.format_version, t["format_version"].to_string());
    assert_eq!(
        ds.meta.current_snapshot_id,
        t["current_snapshot_id"].as_i64()
    );
    assert_eq!(
        ds.snapshots.len(),
        t["snapshot_ids"].as_array().unwrap().len()
    );
    assert!(
        has_warning(ds, "W_METADATA_HEURISTIC"),
        "catalog-style names, no version hint"
    );
    assert_eq!(
        ds.meta.orphan_analysis,
        OrphanAnalysis::Enabled,
        "{:?}",
        ds.meta.warnings
    );
    assert_eq!(
        file(ds, t["metadata_file"].as_str().unwrap()).reachability,
        Reachability::Active
    );

    let live: Vec<&Value> = t["live_data_files"].as_array().unwrap().iter().collect();
    let live_rel: BTreeSet<&str> = live.iter().map(|f| f["rel"].as_str().unwrap()).collect();
    for lf in &live {
        let f = file(ds, lf["rel"].as_str().unwrap());
        assert_eq!(
            (f.kind, f.reachability, &f.probe),
            (FileKind::Data, Reachability::Active, &ProbeStatus::Ok)
        );
        assert_eq!(f.size_bytes, lf["file_size_in_bytes"].as_u64().unwrap());
        assert_eq!(f.row_count, lf["record_count"].as_u64());
        assert!(
            f.writer.as_deref().unwrap_or_default().contains("arrow"),
            "{:?}",
            f.writer
        );
    }
    for rel in t["all_data_files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
    {
        if !live_rel.contains(rel) {
            assert_eq!(
                file(ds, rel).reachability,
                Reachability::HistoricalOnly,
                "{rel}"
            );
        }
    }
    for (name, id) in t["field_ids"].as_object().unwrap() {
        let f = ds.field_by_name(name).expect("field");
        assert_eq!(i64::from(f.field_id), id.as_i64().unwrap(), "{name}");
    }
    let schema_ids: BTreeSet<i32> = ds.fields.iter().map(|f| f.field_id).collect();
    assert!(ds.chunks.iter().all(|c| schema_ids.contains(&c.field_id)));
    assert_eq!(
        file(ds, "data/zz-orphan.parquet").reachability,
        Reachability::UnreferencedOrphan
    );
    assert!(
        ds.files
            .iter()
            .all(|f| f.reachability != Reachability::UnreferencedOrphan
                || f.path.ends_with("zz-orphan.parquet")),
        "nothing written by pyiceberg may be reported as an orphan: {:#?}",
        ds.files
            .iter()
            .filter(|f| f.reachability == Reachability::UnreferencedOrphan)
            .map(|f| &f.path)
            .collect::<Vec<_>>()
    );
    assert_eq!(cx.telemetry.snapshot().head, 0);
}
