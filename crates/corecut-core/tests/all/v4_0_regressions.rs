//! Regression tests for Corecut 4.0 (M0: what the 3.2 review found).

use crate::common;

use std::sync::Arc;

use corecut_core::Location;
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_testkit::{iceberg_gen, write_dir};

/// S4: a listed metadata object is size-capped like an unlisted one.
#[tokio::test]
async fn an_oversized_listed_metadata_file_is_refused_not_read() {
    let d = tempfile::tempdir().unwrap();
    let base = common::file_uri(d.path());
    let (files, _) = iceberg_gen::reference_table_v2(&base);
    write_dir(d.path(), &files);
    // Grow the current metadata file past the cap (sparse: no disk used).
    let md = d.path().join("metadata/v2.metadata.json");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&md)
        .unwrap()
        .set_len(300 << 20)
        .unwrap();
    let cx = ProbeCx::unlimited();
    let r = scan_with(
        &Location::Local(d.path().to_path_buf()),
        Arc::new(LocalReader),
        &ScanOptions::default(),
        &cx,
    )
    .await;
    let Err(e) = r else {
        panic!("an oversized metadata file was read");
    };
    assert!(e.to_string().contains("exceeds"), "{e}");
    assert!(cx.telemetry.snapshot().wire_bytes < 64 << 20);
}

/// D7: files Iceberg's orphan cleanup skips are not promised as reclaimable.
#[tokio::test]
async fn hidden_files_are_not_orphans_iceberg_would_remove() {
    let d = tempfile::tempdir().unwrap();
    let base = common::file_uri(d.path());
    let (mut files, _) = iceberg_gen::reference_table_v2(&base);
    files.push(corecut_testkit::GenFile::new(
        "data/_temporary/0/part-0.parquet",
        vec![0u8; 4096],
    ));
    files.push(corecut_testkit::GenFile::new(
        "metadata/.v2.metadata.json.crc",
        vec![0u8; 16],
    ));
    files.push(corecut_testkit::GenFile::new(
        "data/orphan.parquet",
        vec![0u8; 512],
    ));
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        orphan_grace_hours: 0,
        ..ScanOptions::default()
    };
    let (out, _) = common::scan_local(d.path(), &opts).await;
    let paths: Vec<&str> = out.dataset.files.iter().map(|f| f.path.as_str()).collect();
    assert!(
        !paths
            .iter()
            .any(|p| p.contains("_temporary") || p.contains(".crc")),
        "{paths:?}"
    );
    assert!(
        paths.iter().any(|p| p.ends_with("data/orphan.parquet")),
        "{paths:?}"
    );
}
