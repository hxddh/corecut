//! A scan that skipped orphan analysis, completed by `reconcile`, matches a
//! single full scan — without reading any object again.

use crate::common;

use std::path::Path;
use std::sync::Arc;

use corecut_core::Location;
use corecut_core::model::{Dataset, OrphanAnalysis, Reachability};
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::scan::{ScanOptions, reconcile, scan_with};
use corecut_testkit::{iceberg_gen, lance_gen, write_dir};

/// Files as `(path, kind, reachability, size, mtime)`.
fn rows(d: &Dataset) -> Vec<String> {
    d.files
        .iter()
        .map(|f| {
            format!(
                "{} {} {:?} {:?} {} {:?}",
                f.file_id, f.path, f.kind, f.reachability, f.size_bytes, f.mtime_ms
            )
        })
        .collect()
}

async fn check(dir: &Path) -> Dataset {
    let loc = Location::Local(dir.to_path_buf());
    let full_cx = ProbeCx::unlimited();
    let full = scan_with(
        &loc,
        Arc::new(LocalReader),
        &ScanOptions::default(),
        &full_cx,
    )
    .await
    .unwrap();
    assert!(full.resume.is_none());

    let cx = ProbeCx::unlimited();
    let fast = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let first = scan_with(&loc, Arc::new(LocalReader), &fast, &cx)
        .await
        .unwrap();
    assert!(first.resume.is_some());
    let gets = cx.telemetry.snapshot().get;
    let done = reconcile(&loc, Arc::new(LocalReader), &first, &cx)
        .await
        .unwrap();
    let t = cx.telemetry.snapshot();
    // Listing only: no object read twice.
    assert_eq!(t.get, gets);
    assert!(t.get <= full_cx.telemetry.snapshot().get);
    assert!(t.list > 0);

    let (a, b) = (&full.dataset, &done.dataset);
    assert_eq!(rows(a), rows(b));
    assert_eq!(a.chunks, b.chunks);
    assert_eq!(a.fragments, b.fragments);
    assert_eq!(a.meta.orphan_analysis, b.meta.orphan_analysis);
    assert_eq!(a.meta.warnings, b.meta.warnings);
    assert!(done.resume.is_none());
    done.dataset
}

#[tokio::test]
async fn iceberg_reconciles_like_a_full_scan() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&common::file_uri(d.path()));
    write_dir(d.path(), &files);
    let ds = check(d.path()).await;
    assert_eq!(ds.meta.orphan_analysis, OrphanAnalysis::Enabled);
    for p in &truth.orphans {
        let f = common::file(&ds, p);
        assert!(matches!(
            f.reachability,
            Reachability::UnreferencedOrphan | Reachability::UnreferencedRecent
        ));
    }
}

#[tokio::test]
async fn lance_reconciles_like_a_full_scan() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(d.path(), &files);
    let ds = check(d.path()).await;
    for p in &truth.orphans {
        assert!(matches!(
            common::file(&ds, p).reachability,
            Reachability::UnreferencedOrphan | Reachability::UnreferencedRecent
        ));
    }
}

#[tokio::test]
async fn plain_parquet_has_nothing_to_reconcile() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[corecut_testkit::GenFile::new(
            "a.parquet",
            corecut_testkit::parquet_gen::int_file(&[1, 2, 3], 1, 3),
        )],
    );
    let loc = Location::Local(d.path().to_path_buf());
    let cx = ProbeCx::unlimited();
    let fast = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let first = scan_with(&loc, Arc::new(LocalReader), &fast, &cx)
        .await
        .unwrap();
    assert!(first.resume.is_none());
    let lists = cx.telemetry.snapshot().list;
    let same = reconcile(&loc, Arc::new(LocalReader), &first, &cx)
        .await
        .unwrap();
    assert_eq!(same.dataset, first.dataset);
    assert_eq!(cx.telemetry.snapshot().list, lists);
}
