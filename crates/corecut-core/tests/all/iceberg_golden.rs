//! Iceberg golden corpus: reachability classes, grace period, deletes, v3
//! deletion vectors, metadata resolution strategies.

use crate::common;

use common::{file, has_warning, scan_local};
use corecut_core::model::{FileKind, OrphanAnalysis, ProbeStatus, Reachability};
use corecut_core::scan::ScanOptions;
use corecut_testkit::{iceberg_gen, write_dir};

fn base_uri(p: &std::path::Path) -> String {
    common::file_uri(p)
}

#[tokio::test]
async fn v2_reachability_matches_truth() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let (out, cx) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    assert_eq!(ds.meta.format_version, "2");
    assert_eq!(ds.meta.current_snapshot_id, Some(truth.current_snapshot));
    assert_eq!(
        ds.meta.metadata_resolution.as_deref(),
        Some("metadata/version-hint.text")
    );
    assert_eq!(ds.meta.orphan_analysis, OrphanAnalysis::Enabled);
    assert_eq!(ds.snapshots.len(), truth.snapshots);
    assert!(
        ds.snapshots
            .iter()
            .any(|s| s.is_current && s.refs == vec!["main".to_string()])
    );

    for p in &truth.active_data {
        let f = file(ds, p);
        assert_eq!(
            (f.kind, f.reachability),
            (FileKind::Data, Reachability::Active),
            "{p}"
        );
        assert_eq!(f.probe, ProbeStatus::Ok, "{p}");
        assert_eq!(f.row_count, Some(100));
    }
    for p in &truth.historical_data {
        let f = file(ds, p);
        assert_eq!(
            (f.kind, f.reachability),
            (FileKind::Data, Reachability::HistoricalOnly),
            "{p}"
        );
        assert_eq!(
            f.probe,
            ProbeStatus::NotProbed,
            "historical files are not probed"
        );
    }
    for p in &truth.position_deletes {
        let f = file(ds, p);
        assert_eq!(
            (f.kind, f.reachability),
            (FileKind::PositionDelete, Reachability::Active),
            "{p}"
        );
    }
    for p in &truth.orphans {
        assert_eq!(
            file(ds, p).reachability,
            Reachability::UnreferencedOrphan,
            "{p}"
        );
    }
    for p in &truth.recent {
        assert_eq!(
            file(ds, p).reachability,
            Reachability::UnreferencedRecent,
            "{p} is inside the 72h grace"
        );
    }
    for p in &truth.active_meta {
        assert_eq!(file(ds, p).reachability, Reachability::Active, "{p}");
    }
    for p in &truth.historical_meta {
        assert_eq!(
            file(ds, p).reachability,
            Reachability::HistoricalOnly,
            "{p}"
        );
    }
    for (p, n) in &truth.deleted_rows {
        let f = file(ds, p);
        let frag = ds
            .fragments
            .iter()
            .find(|x| Some(x.fragment_id) == f.fragment_id)
            .unwrap();
        assert_eq!(frag.deleted_rows, *n, "{p}");
    }
    // Iceberg schema ids win over synthetic ids.
    let mut ids: Vec<i32> = ds.fields.iter().map(|f| f.field_id).collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2]);
    assert!(ds.chunks.iter().all(|c| c.field_id == 1 || c.field_id == 2));
    let t = cx.telemetry.snapshot();
    assert_eq!(t.head, 0);
    // hint + metadata + 2 lists + 3 manifests + 2 data footers
    assert_eq!(t.get, 9, "{t:?}");
}

#[tokio::test]
async fn grace_period_is_configurable() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        orphan_grace_hours: 0,
        ..ScanOptions::default()
    };
    let (out, _) = scan_local(d.path(), &opts).await;
    assert_eq!(
        file(&out.dataset, &truth.recent[0]).reachability,
        Reachability::UnreferencedOrphan
    );
}

#[tokio::test]
async fn unreadable_manifest_disables_orphan_analysis() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    std::fs::write(d.path().join("metadata/m1.avro"), b"not avro").unwrap();
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert!(matches!(
        out.dataset.meta.orphan_analysis,
        OrphanAnalysis::Disabled(_)
    ));
    assert!(has_warning(&out.dataset, "W_ORPHAN_ANALYSIS_DISABLED"));
    assert_eq!(
        file(&out.dataset, &truth.orphans[0]).reachability,
        Reachability::Unknown
    );
    // Current-snapshot facts are unaffected.
    assert_eq!(
        file(&out.dataset, "data/c.parquet").reachability,
        Reachability::Active
    );
}

#[tokio::test]
async fn v3_deletion_vectors_and_catalog_style_names() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::dv_table_v3(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    assert_eq!(ds.meta.format_version, "3");
    assert_eq!(ds.meta.current_snapshot_id, Some(7));
    assert!(
        has_warning(ds, "W_METADATA_HEURISTIC"),
        "no version hint → heuristic"
    );
    for p in &truth.deletion_vectors {
        let f = file(ds, p);
        assert_eq!(
            (f.kind, f.reachability),
            (FileKind::DeletionVector, Reachability::Active)
        );
    }
    let d_file = file(ds, "data/d.parquet");
    let frag = ds
        .fragments
        .iter()
        .find(|x| Some(x.fragment_id) == d_file.fragment_id)
        .unwrap();
    assert_eq!(frag.deleted_rows, 7);
    assert_eq!(
        file(ds, "metadata/00000-1b2c.metadata.json").reachability,
        Reachability::UnreferencedOrphan
    );
}

#[tokio::test]
async fn explicit_metadata_file_wins() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        metadata: Some(format!("{}/metadata/v1.metadata.json", base_uri(d.path()))),
        ..ScanOptions::default()
    };
    let (out, _) = scan_local(d.path(), &opts).await;
    assert_eq!(
        out.dataset.meta.metadata_resolution.as_deref(),
        Some("explicit --metadata")
    );
    assert_eq!(out.dataset.meta.current_snapshot_id, Some(1));
    // At snapshot 1, b.parquet is live.
    assert_eq!(
        file(&out.dataset, "data/b.parquet").reachability,
        Reachability::Active
    );
}

#[tokio::test]
async fn dry_run_lists_without_reading_data() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        dry_run: true,
        ..ScanOptions::default()
    };
    let (out, _) = scan_local(d.path(), &opts).await;
    let est = out.dry_run.expect("estimate");
    assert_eq!(est.objects_listed, files.len() as u64);
    assert!(out.dataset.files.iter().all(|f| f.probe != ProbeStatus::Ok));
}

#[tokio::test]
async fn no_orphans_reads_the_same_table_from_its_metadata_directory() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let (out, _) = scan_local(d.path(), &opts).await;
    let ds = &out.dataset;
    assert_eq!(ds.meta.current_snapshot_id, Some(truth.current_snapshot));
    for p in &truth.active_data {
        assert_eq!(file(ds, p).reachability, Reachability::Active, "{p}");
    }
    // Orphans were never listed.
    for p in &truth.orphans {
        assert!(ds.files.iter().all(|f| &f.path != p), "{p}");
    }
    assert!(matches!(
        ds.meta.orphan_analysis,
        OrphanAnalysis::Disabled(_)
    ));
}

/// Deletes and dropped columns as a v3 merge-on-read table really has
/// them: every deletion vector in a shared Puffin file counts, deletes of
/// rewritten files and equality-delete keys do not count as deleted rows,
/// and dropped columns are dead bytes rather than live columns.
#[tokio::test]
async fn v3_merge_on_read_deletes_and_dropped_columns() {
    use corecut_core::rules::{RuleConfig, RuleId, assess};
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::mor_table_v3(&base_uri(d.path()));
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    for (p, rows) in &truth.deleted_rows {
        let f = file(ds, p);
        let frag = ds
            .fragments
            .iter()
            .find(|x| Some(x.fragment_id) == f.fragment_id)
            .unwrap();
        assert_eq!(frag.deleted_rows, *rows, "{p}");
    }
    let puffin = file(ds, "data/dvs.puffin");
    assert_eq!(puffin.row_count, Some(5 + 6 + 9));
    assert_eq!(puffin.probe, ProbeStatus::Skipped("spread".into()));
    assert_eq!(
        file(ds, "data/pd.parquet").probe,
        ProbeStatus::Skipped("dangling".into())
    );
    assert_eq!(file(ds, "data/eq.parquet").kind, FileKind::EqualityDelete);

    let dropped = ds.fields.iter().find(|f| f.field_id == 3).expect("field 3");
    assert!(dropped.is_tombstoned);
    assert!(file(ds, "data/d1.parquet").tombstoned_bytes > 0);

    let a = assess(ds, &RuleConfig::default());
    let fired: Vec<RuleId> = a.findings.iter().map(|f| f.rule).collect();
    // 11 deleted rows of 200: below R6's 10%, whatever the 1000 equality
    // keys and the dangling deletes say.
    assert!(!fired.contains(&RuleId::R6), "{fired:?}");
    assert!(fired.contains(&RuleId::R7), "{fired:?}");
    assert!(
        a.findings
            .iter()
            .all(|f| f.rule == RuleId::R7 || !f.field_ids.contains(&3)),
        "a dropped column only feeds R7"
    );
}

/// A metadata file newer than the one chosen by number (another branch's
/// commit, a failed commit) turns orphan analysis off: files only it
/// references must never be called orphans on a guess.
#[tokio::test]
async fn forked_metadata_disables_orphans() {
    let d = tempfile::tempdir().unwrap();
    let (mut files, _) = iceberg_gen::dv_table_v3(&base_uri(d.path()));
    let fork = files
        .iter()
        .find(|f| f.rel == "metadata/00001-9f8e.metadata.json")
        .unwrap()
        .clone();
    files.push(corecut_testkit::GenFile {
        rel: "metadata/00001-aaaa.metadata.json".into(),
        ..fork
    });
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert!(matches!(
        out.dataset.meta.orphan_analysis,
        OrphanAnalysis::Disabled(_)
    ));
}
