//! Lance golden corpus: 40-byte footers, manifest trailers, exact metadata
//! hints, side files, tombstones, lineage columns, index coverage, feature
//! gate, legacy files.

use crate::common;

use common::{file, has_warning, scan_local};
use corecut_core::formats::lance;
use corecut_core::model::{FileKind, OrphanAnalysis, ProbeStatus, Reachability};
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::probe::tail::{FetchOpts, WindowCalibrator, fetch_tail};
use corecut_core::scan::ScanOptions;
use corecut_testkit::lance_gen::{self, DatasetOpts};
use corecut_testkit::{GenFile, write_dir};

#[tokio::test]
async fn reference_dataset_matches_truth() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts::default());
    write_dir(d.path(), &files);
    let (out, cx) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    assert_eq!(
        ds.meta.current_snapshot_id,
        Some(truth.latest_version as i64)
    );
    assert_eq!(ds.meta.format_version, "2.1");
    assert_eq!(ds.meta.orphan_analysis, OrphanAnalysis::Enabled);
    assert!(
        ds.meta
            .metadata_resolution
            .as_deref()
            .unwrap()
            .contains("V2 naming")
    );
    assert_eq!(ds.snapshots.len(), truth.manifests);
    assert_eq!(ds.fragments.len(), truth.fragments);

    let data: Vec<_> = ds
        .files
        .iter()
        .filter(|f| f.kind == FileKind::Data && f.reachability == Reachability::Active)
        .collect();
    assert_eq!(data.len(), truth.data_files);
    assert!(data.iter().all(|f| f.probe == ProbeStatus::Ok));

    // Tombstone and lineage bytes are attributed to the right files.
    assert_eq!(
        file(ds, "data/f0-base.lance").tombstoned_bytes,
        truth.tombstoned_bytes
    );
    assert_eq!(
        file(ds, "data/f0-side-b.lance").lineage_bytes,
        truth.lineage_bytes
    );
    assert_eq!(
        ds.files.iter().map(|f| f.tombstoned_bytes).sum::<u64>(),
        truth.tombstoned_bytes
    );
    let tomb_field = ds.fields.iter().find(|f| f.field_id == -2).unwrap();
    assert!(tomb_field.is_tombstoned);
    assert!(
        ds.fields
            .iter()
            .find(|f| f.field_id == -3)
            .unwrap()
            .is_system_lineage
    );

    // Column bytes per chunk equal the page buffer sizes written.
    for (rel, cols) in &truth.column_bytes {
        let f = file(ds, rel);
        let mut got: Vec<(u32, u64)> = ds
            .chunks
            .iter()
            .filter(|c| c.file_id == f.file_id)
            .map(|c| (c.unit_ordinal, c.compressed_bytes))
            .collect();
        got.sort();
        let want: Vec<(u32, u64)> = cols
            .iter()
            .enumerate()
            .map(|(i, b)| (i as u32, *b))
            .collect();
        assert_eq!(got, want, "{rel}");
    }

    // Deletions, index coverage, reachability.
    let del = file(ds, &truth.deletion_file);
    assert_eq!(
        (del.kind, del.reachability, del.row_count),
        (FileKind::LanceDeletion, Reachability::Active, Some(5))
    );
    assert_eq!(
        ds.fragments
            .iter()
            .find(|f| f.fragment_id == 0)
            .unwrap()
            .deleted_rows,
        5
    );
    assert_eq!(
        ds.fragments
            .iter()
            .find(|f| f.fragment_id == 0)
            .unwrap()
            .has_index_coverage,
        Some(true)
    );
    assert_eq!(
        ds.fragments
            .iter()
            .find(|f| f.fragment_id == 1)
            .unwrap()
            .has_index_coverage,
        Some(false)
    );
    let idx = &ds.indices[0];
    assert_eq!(idx.index_id, truth.index_uuid);
    assert_eq!((idx.covered_fragments, idx.uncovered_fragments), (1, 1));
    assert_eq!(idx.kind, "BTreeIndexDetails");
    assert_eq!(idx.size_bytes, Some(truth.index_dir_bytes));
    for p in &truth.historical_data {
        assert_eq!(
            file(ds, p).reachability,
            Reachability::HistoricalOnly,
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
            "{p}"
        );
    }
    assert_eq!(
        file(ds, "_transactions/3-abc.txn").reachability,
        Reachability::Active
    );
    assert_eq!(
        file(ds, "_versions/latest_version_hint.json").reachability,
        Reachability::Active
    );

    // Request accounting: the version hint (is the newest manifest the last
    // one?), 3 manifests × 1 GET, 3 exact hints × 1 GET, 1 wrong
    // hint × 3 GETs (tail, column metadata, then global buffer 0).
    let t = cx.telemetry.snapshot();
    assert_eq!(t.head, 0);
    assert_eq!(t.lance_meta_hint_hits, truth.hint_exact_files);
    assert_eq!(t.lance_meta_hint_misses, truth.hint_wrong_files);
    assert_eq!(t.gap_reads, 2);
    assert_eq!(
        t.get,
        1 + 3 + truth.hint_exact_files + 3 * truth.hint_wrong_files
    );
    // Every v2 data file reports its own row count from the file descriptor.
    assert!(data.iter().all(|f| f.row_count.is_some()));
}

#[tokio::test]
async fn v1_manifest_naming_is_understood() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts {
        v1_naming: true,
        ..DatasetOpts::default()
    });
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert_eq!(
        out.dataset.meta.current_snapshot_id,
        Some(truth.latest_version as i64)
    );
    assert!(
        out.dataset
            .meta
            .metadata_resolution
            .as_deref()
            .unwrap()
            .contains("V1 naming")
    );
}

#[tokio::test]
async fn fragment_tree_flag_fuses_retention_and_orphans() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts {
        reader_flags: 1 | (1 << 12),
        writer_flags: 1 | (1 << 12),
        ..DatasetOpts::default()
    });
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    assert!(matches!(
        ds.meta.orphan_analysis,
        OrphanAnalysis::Disabled(_)
    ));
    assert!(has_warning(ds, "W_LANCE_FEATURE_FUSE"));
    assert!(!has_warning(ds, "W_LANCE_UNKNOWN_FEATURE"));
    assert_eq!(
        file(ds, &truth.orphans[0]).reachability,
        Reachability::Unknown
    );
    assert_eq!(
        file(ds, &truth.historical_data[0]).reachability,
        Reachability::Unknown
    );
    // Physical facts are still reported.
    assert_eq!(
        file(ds, "data/f0-base.lance").tombstoned_bytes,
        truth.tombstoned_bytes
    );
}

#[tokio::test]
async fn unknown_flag_is_reported_and_fuses() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts {
        reader_flags: 1 << 23,
        writer_flags: 0,
        ..DatasetOpts::default()
    });
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert!(has_warning(&out.dataset, "W_LANCE_UNKNOWN_FEATURE"));
    assert_eq!(
        file(&out.dataset, &truth.orphans[0]).reachability,
        Reachability::Unknown
    );
}

#[tokio::test]
async fn managed_blobs_fuse_orphans_only() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts {
        reader_flags: 1 | (1 << 14),
        writer_flags: 1 | (1 << 14),
        ..DatasetOpts::default()
    });
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert_eq!(
        file(&out.dataset, &truth.orphans[0]).reachability,
        Reachability::Unknown
    );
    assert_eq!(
        file(&out.dataset, &truth.historical_data[0]).reachability,
        Reachability::HistoricalOnly
    );
}

#[tokio::test]
async fn single_v2_file_reads_schema_from_global_buffer() {
    let d = tempfile::tempdir().unwrap();
    let f = lance_gen::v2_file(
        &[vec![100, 200], vec![50]],
        42,
        &[(0, "a"), (1, "b")],
        (0, 3),
    );
    write_dir(d.path(), &[GenFile::new("x.lance", f.bytes.clone())]);
    let (out, cx) = scan_local(&d.path().join("x.lance"), &ScanOptions::default()).await;
    let ds = &out.dataset;
    assert_eq!(ds.meta.format_version, "2.0");
    assert_eq!(ds.files[0].row_count, Some(42));
    assert_eq!(ds.files[0].meta_bytes, Some(f.meta_size));
    let names: Vec<&str> = ds.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"]);
    let mut bytes: Vec<u64> = ds.chunks.iter().map(|c| c.compressed_bytes).collect();
    bytes.sort();
    assert_eq!(bytes, vec![50, 300]);
    assert_eq!(cx.telemetry.snapshot().get, 1);
}

#[tokio::test]
async fn legacy_v1_file_page_table() {
    let d = tempfile::tempdir().unwrap();
    let (bytes, totals) =
        lance_gen::v1_file(4, &[vec![10, 20], vec![30, 40], vec![5, 5]], &[100, 50]);
    let p = d.path().join("old.lance");
    std::fs::write(&p, &bytes).unwrap();
    let key = corecut_core::location::path_to_key(&p);
    let cx = ProbeCx::unlimited();
    let tail = fetch_tail(
        &LocalReader,
        &key,
        FetchOpts {
            max_gaps: 2,
            ..FetchOpts::default()
        },
        &WindowCalibrator::default(),
        &cx,
        |t| lance::data_file_need(t, &key),
    )
    .await
    .unwrap()
    .unwrap();
    let stats = lance::parse_data_file(&tail, &key, &[4, 5, 6]).unwrap();
    assert_eq!(stats.version, "0.2");
    assert_eq!(stats.rows, Some(150));
    assert_eq!(stats.field_bytes, totals);
}

#[tokio::test]
async fn dry_run_estimates_from_hints() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(DatasetOpts::default());
    write_dir(d.path(), &files);
    let opts = ScanOptions {
        dry_run: true,
        ..ScanOptions::default()
    };
    let (out, cx) = scan_local(d.path(), &opts).await;
    let est = out.dry_run.unwrap();
    assert_eq!(est.files_to_probe, truth.data_files as u64);
    assert_eq!(est.metadata_objects, truth.manifests as u64);
    assert_eq!(
        cx.telemetry.snapshot().get,
        1,
        "only the latest manifest is read"
    );
}

/// A tag pins its version: cleanup keeps its files, so they are reachable
/// from a ref and not reclaimable history.
#[tokio::test]
async fn tagged_versions_are_not_history() {
    let d = tempfile::tempdir().unwrap();
    let (mut files, truth) = lance_gen::reference_dataset(DatasetOpts::default());
    files.push(corecut_testkit::GenFile::new(
        "_refs/tags/release.json",
        br#"{"version": 1, "manifest_size": 100}"#.to_vec(),
    ));
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    for p in &truth.historical_data {
        assert_eq!(file(ds, p).reachability, Reachability::Active, "{p}");
    }
    assert!(
        ds.snapshots
            .iter()
            .any(|s| s.snapshot_id == 1 && s.refs == vec!["release".to_string()])
    );
}

/// `optimize_indices` adds a segment that covers only the new fragments: the
/// index covers what its segments do together.
#[tokio::test]
async fn an_index_covers_what_its_segments_cover() {
    for (delta_segment, covered) in [(false, 1), (true, 2)] {
        let d = tempfile::tempdir().unwrap();
        let (files, _) = lance_gen::reference_dataset(DatasetOpts {
            delta_segment,
            ..DatasetOpts::default()
        });
        write_dir(d.path(), &files);
        let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
        let ds = &out.dataset;
        assert_eq!(ds.indices.len(), 1);
        assert_eq!(ds.indices[0].covered_fragments, covered);
        let marked = ds
            .fragments
            .iter()
            .filter(|f| f.has_index_coverage == Some(true))
            .count();
        assert_eq!(marked as u64, covered);
    }
}
