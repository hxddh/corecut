//! Corecut 6.0 degradation attribution: who made a table worse between two
//! snapshots, and who keeps making it worse across a history.

use crate::common;

use std::io::{Cursor, Read, Write};
use std::path::Path;

use bytes::Bytes;
use common::scan_local;
use corecut_core::archive::{self, Archive, Snapshot};
use corecut_core::attribution::{self, Metric};
use corecut_core::model::{FileKind, FileRow, ProbeStatus, Reachability};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

const BATCH: &str = "spark-batch 3.5";
const STREAM: &str = "flink-streamer 1.18";

/// Sorted, large files by the batch writer: two in `dt=1`, two in `dt=2`,
/// ids `[i·10000, (i+1)·10000)`.
fn base() -> Vec<GenFile> {
    (0..4i64)
        .map(|i| {
            GenFile::new(
                &format!("dt={}/batch-{i}.parquet", i / 2 + 1),
                parquet_gen::int_file_by(
                    &(i * 10_000..(i + 1) * 10_000).collect::<Vec<_>>(),
                    4,
                    10_000,
                    BATCH,
                ),
            )
        })
        .collect()
}

/// Small files the streaming writer drops into `dt=2`, each spanning the
/// whole id range of that partition (so they overlap everything there).
fn trickle(n: usize) -> Vec<GenFile> {
    (0..n)
        .map(|j| {
            let vals: Vec<i64> = (0..1000).map(|r| 20_000 + r * 20 + j as i64).collect();
            GenFile::new(
                &format!("dt=2/stream-{j}.parquet"),
                parquet_gen::int_file_by(&vals, 2, 1000, STREAM),
            )
        })
        .collect()
}

/// A config whose small-file limit falls between the two kinds of files.
fn cfg(files: &[GenFile]) -> RuleConfig {
    let big = files
        .iter()
        .filter(|f| f.rel.contains("batch"))
        .map(|f| f.bytes.len() as u64)
        .min()
        .unwrap();
    let small = files
        .iter()
        .filter(|f| f.rel.contains("stream"))
        .map(|f| f.bytes.len() as u64)
        .max()
        .unwrap_or(0);
    assert!(small < big, "{small} < {big}");
    RuleConfig {
        r4_target_file_bytes: (small + big) / 2 * 4,
        keys: vec!["id".into()],
        ..RuleConfig::default()
    }
}

async fn snapshot_of(dir: &Path, cfg: &RuleConfig) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, cfg, None)
}

fn roundtrip(s: &Snapshot) -> Archive {
    archive::read(Bytes::from(archive::write(s, None).unwrap())).unwrap()
}

/// Before: the batch files; after: the same plus `n` streamed small files.
async fn grown(n: usize) -> (Archive, Archive, RuleConfig) {
    let (b, a) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut all = base();
    all.extend(trickle(n));
    let cfg = cfg(&all);
    write_dir(b.path(), &base());
    write_dir(a.path(), &all);
    (
        roundtrip(&snapshot_of(b.path(), &cfg).await),
        roundtrip(&snapshot_of(a.path(), &cfg).await),
        cfg,
    )
}

#[tokio::test]
async fn a_writer_adding_small_files_is_blamed() {
    let (b, a, _) = grown(6).await;
    let d = report::diff(&b, &a);
    let at = d.attribution.as_ref().expect("attribution");
    assert_eq!(at.added_files, 6);
    assert_eq!(at.removed_files, 0);
    assert!(!at.sampled);
    let small = at
        .causes
        .iter()
        .find(|c| c.metric == Metric::SmallFiles)
        .expect("small files cause");
    assert_eq!((small.before, small.after), (0.0, 6.0));
    assert_eq!(small.files, 6);
    assert_eq!(small.writers.len(), 1);
    assert_eq!(small.writers[0].name, STREAM);
    assert_eq!(small.writers[0].files, 6);
    assert!((small.writers[0].share - 1.0).abs() < 1e-9);
    assert_eq!(small.partitions[0].name, "dt=2");
    // The streamed files overlap the batch file of their partition.
    let overlap = at
        .causes
        .iter()
        .find(|c| c.metric == Metric::KeyOverlap)
        .expect("key overlap cause");
    assert_eq!(overlap.column.as_deref(), Some("id"));
    assert!(overlap.after > overlap.before);
    assert_eq!(overlap.writers[0].name, STREAM);
    assert_eq!(overlap.partitions[0].name, "dt=2");
    // Causes come in metric order, and the sentence names the culprit.
    let order: Vec<Metric> = at.causes.iter().map(|c| c.metric).collect();
    let mut sorted = order.clone();
    sorted.sort();
    assert_eq!(order, sorted);
    assert!(small.sentence().contains(STREAM), "{}", small.sentence());
    assert!(small.sentence().contains("dt=2"), "{}", small.sentence());
    // Serialized additively, and deterministic.
    let j = serde_json::to_value(&d).unwrap();
    assert_eq!(j["attribution"]["causes"][0]["metric"], "small_files");
    assert_eq!(
        serde_json::to_string(&d).unwrap(),
        serde_json::to_string(&report::diff(&b, &a)).unwrap()
    );
}

#[tokio::test]
async fn no_worsening_no_attribution() {
    let (b, a, _) = grown(4).await;
    // The same snapshot twice.
    let same = report::diff(&b, &b);
    assert!(same.attribution.is_none());
    assert!(
        serde_json::to_value(&same)
            .unwrap()
            .get("attribution")
            .is_none(),
        "skipped when none"
    );
    // Removing the small files makes things better, not worse.
    let better = report::diff(&a, &b);
    assert!(better.attribution.is_none(), "{:?}", better.attribution);
}

fn delete_file(id: u64, fragment: Option<u64>, path: &str, writer: &str, size: u64) -> FileRow {
    FileRow {
        file_id: id,
        fragment_id: fragment,
        path: path.into(),
        kind: FileKind::PositionDelete,
        reachability: Reachability::Active,
        size_bytes: size,
        meta_bytes: None,
        row_count: Some(100),
        mtime_ms: None,
        writer: Some(writer.into()),
        format_version: None,
        encryption: Default::default(),
        tombstoned_bytes: 0,
        lineage_bytes: 0,
        probe: ProbeStatus::Ok,
    }
}

#[tokio::test]
async fn a_partition_that_gets_deletes_is_blamed_and_sampling_is_marked() {
    let dir = tempfile::tempdir().unwrap();
    let files = base();
    write_dir(dir.path(), &files);
    let mut all = files.clone();
    all.extend(trickle(1));
    let cfg = cfg(&all);
    let before = snapshot_of(dir.path(), &cfg).await;
    let mut ds = before.dataset.clone();
    let frag_of = |ds: &corecut_core::model::Dataset, needle: &str| {
        ds.files
            .iter()
            .find(|f| f.path.contains(needle))
            .and_then(|f| f.fragment_id)
    };
    let (p1, p2) = (frag_of(&ds, "batch-0"), frag_of(&ds, "batch-2"));
    let next = ds.files.len() as u64;
    // Two delete files land on dt=2 from the merge job, one on dt=1.
    ds.files.push(delete_file(
        next,
        p2,
        "dt=2/del-a.parquet",
        "trino-merge",
        4000,
    ));
    ds.files.push(delete_file(
        next + 1,
        p2,
        "dt=2/del-b.parquet",
        "trino-merge",
        3000,
    ));
    ds.files.push(delete_file(
        next + 2,
        p1,
        "dt=1/del-c.parquet",
        "spark-gdpr",
        500,
    ));
    // The merge job's files were modelled from manifests (a sample).
    ds.files[next as usize].probe = ProbeStatus::Skipped("manifest".into());
    let after = report::snapshot(ds, &cfg, None);
    let (b, a) = (roundtrip(&before), roundtrip(&after));
    let d = report::diff(&b, &a);
    let at = d.attribution.expect("attribution");
    assert_eq!(at.added_files, 0);
    assert_eq!(at.added_delete_files, 3);
    assert_eq!(at.added_delete_bytes, 7500);
    let del = at
        .causes
        .iter()
        .find(|c| c.metric == Metric::DeleteRatio)
        .expect("delete ratio cause");
    assert_eq!(del.before, 0.0);
    assert!(del.after > 0.0);
    assert_eq!(del.writers[0].name, "trino-merge");
    assert_eq!(del.writers[0].files, 2);
    assert_eq!(del.writers[0].bytes, 7000);
    assert_eq!(del.partitions[0].name, "dt=2");
    assert_eq!(del.partitions[1].name, "dt=1");
    assert!(at.sampled);
    assert!(
        at.note.as_deref().unwrap().starts_with("1 of 3"),
        "{:?}",
        at.note
    );
}

#[tokio::test]
async fn files_turned_historical_are_wasted_bytes_of_their_writer() {
    let dir = tempfile::tempdir().unwrap();
    let mut files = base();
    files.extend(trickle(2));
    write_dir(dir.path(), &files);
    let cfg = cfg(&files);
    let before = snapshot_of(dir.path(), &cfg).await;
    let mut ds = before.dataset.clone();
    for f in ds.files.iter_mut().filter(|f| f.path.contains("stream")) {
        f.reachability = Reachability::HistoricalOnly;
    }
    let after = report::snapshot(ds, &cfg, None);
    assert!(after.assessment.totals.historical_bytes > 0);
    let d = report::diff(&roundtrip(&before), &roundtrip(&after));
    let at = d.attribution.expect("attribution");
    assert_eq!(at.removed_files, 2);
    let w = at
        .causes
        .iter()
        .find(|c| c.metric == Metric::WastedBytes)
        .expect("wasted bytes cause");
    assert_eq!(w.files, 2);
    assert_eq!(w.writers[0].name, STREAM);
    assert_eq!(w.partitions[0].name, "dt=2");
}

#[tokio::test]
async fn history_summary_and_trend() {
    let root = tempfile::tempdir().unwrap();
    let hist = root.path().join("hist");
    std::fs::create_dir_all(&hist).unwrap();
    let mut all = base();
    all.extend(trickle(6));
    let cfg = cfg(&all);
    let mut peeks = Vec::new();
    for (i, n) in [0usize, 2, 4, 6].into_iter().enumerate() {
        let d = root.path().join(format!("v{i}"));
        let mut files = base();
        files.extend(trickle(n));
        write_dir(&d, &files);
        let s = snapshot_of(&d, &cfg).await;
        let path = hist.join(format!("t-{i}.corecut"));
        std::fs::write(&path, archive::write(&s, None).unwrap()).unwrap();
        peeks.push(archive::peek(&path).unwrap());
    }
    let s = peeks[3].summary.as_ref().expect("summary");
    assert_eq!(s.writers[0].name, STREAM);
    assert_eq!(s.writers[0].small_files, 6);
    assert_eq!(s.partitions[0].name, "dt=2");
    assert_eq!(s.partitions[0].files, 8);
    let t = attribution::history_trend(&peeks);
    assert_eq!((t.snapshots, t.summarized), (4, 4));
    assert_eq!(t.growing_writers, vec![STREAM.to_string()]);
    assert_eq!(t.writers[0].name, STREAM);
    assert_eq!(
        t.writers[0].small_files,
        vec![None, Some(2), Some(4), Some(6)]
    );
    let batch = t.writers.iter().find(|w| w.name == BATCH).unwrap();
    assert!(!batch.growing);
    assert!(t.partitions.iter().any(|p| p.name == "dt=2" && p.growing));
}

/// Rewrites an archive's manifest without the 6.0 summary, as a 5.x
/// writer would have left it.
fn strip_summary(bytes: &[u8]) -> Vec<u8> {
    let mut zin = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut zw = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Stored)
        .with_alignment(64);
    for i in 0..zin.len() {
        let mut f = zin.by_index(i).unwrap();
        let name = f.name().unwrap().to_string();
        let mut buf = Vec::new();
        f.read_to_end(&mut buf).unwrap();
        if name == "manifest.json" {
            let mut m: serde_json::Value = serde_json::from_slice(&buf).unwrap();
            assert!(m.as_object_mut().unwrap().remove("summary").is_some());
            buf = serde_json::to_vec_pretty(&m).unwrap();
        }
        zw.start_file(name, opts).unwrap();
        zw.write_all(&buf).unwrap();
    }
    zw.finish().unwrap().into_inner()
}

#[tokio::test]
async fn archives_without_a_summary_still_peek_and_open() {
    let root = tempfile::tempdir().unwrap();
    let d = root.path().join("v");
    let mut files = base();
    files.extend(trickle(2));
    write_dir(&d, &files);
    let s = snapshot_of(&d, &cfg(&files)).await;
    let new = archive::write(&s, None).unwrap();
    let old = strip_summary(&new);
    let (po, pn) = (
        root.path().join("old.corecut"),
        root.path().join("new.corecut"),
    );
    std::fs::write(&po, &old).unwrap();
    std::fs::write(&pn, &new).unwrap();
    let p = archive::peek(&po).unwrap();
    assert!(p.summary.is_none());
    assert!(
        archive::read(Bytes::from(old))
            .unwrap()
            .manifest
            .summary
            .is_none()
    );
    // An old reader's manifest (no `summary` field) parses a new archive.
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct OldManifest {
        schema: String,
        entries: Vec<serde_json::Value>,
    }
    let mut z = zip::ZipArchive::new(Cursor::new(new)).unwrap();
    let mut m = String::new();
    z.by_name("manifest.json")
        .unwrap()
        .read_to_string(&mut m)
        .unwrap();
    assert!(m.contains("\"summary\""));
    let _: OldManifest = serde_json::from_str(&m).unwrap();
    // A history mixing old and new snapshots trends over the new ones.
    let peeks = vec![p, archive::peek(&pn).unwrap()];
    let t = attribution::history_trend(&peeks);
    assert_eq!((t.snapshots, t.summarized), (2, 1));
    assert!(t.growing_writers.is_empty());
    assert_eq!(t.writers[0].small_files[0], None);
}

/// Files of a large Iceberg table modelled from their manifests (footers
/// not read) take their writer from the engine the snapshot summary names.
#[tokio::test]
async fn iceberg_files_without_footers_take_the_commit_engine() {
    let d = tempfile::tempdir().unwrap();
    corecut_testkit::iceberg_gen::write_metadata_only_table(
        d.path(),
        &common::file_uri(d.path()),
        1_200,
        3,
        4,
    );
    let md_path = d.path().join("metadata/v1.metadata.json");
    let mut md: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&md_path).unwrap()).unwrap();
    let summary = &mut md["snapshots"][0]["summary"];
    summary["engine-name"] = "spark".into();
    summary["engine-version"] = "3.5.1".into();
    std::fs::write(&md_path, serde_json::to_vec(&md).unwrap()).unwrap();
    let (out, _) = scan_local(
        d.path(),
        &ScanOptions {
            footer_sample: 0,
            ..ScanOptions::default()
        },
    )
    .await;
    let live: Vec<&FileRow> = out
        .dataset
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .collect();
    assert_eq!(live.len(), 1_200);
    assert!(
        live.iter()
            .all(|f| f.writer.as_deref() == Some("spark 3.5.1")),
        "{:?}",
        live.iter().map(|f| &f.writer).take(3).collect::<Vec<_>>()
    );
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let sum = attribution::layout_summary(&s);
    assert!(sum.sampled);
    assert_eq!(sum.writers[0].name, "spark 3.5.1");
    assert_eq!(sum.writers[0].files, 1_200);
}
