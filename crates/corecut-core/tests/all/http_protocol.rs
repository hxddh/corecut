//! HTTP Range protocol accounting and fault injection against a mock S3.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::{file, has_warning, s3_opts};
use corecut_core::CoreError;
use corecut_core::Location;
use corecut_core::model::{FileKind, ProbeStatus, Reachability};
use corecut_core::probe::http::HttpReader;
use corecut_core::probe::{Budget, ProbeCx, RangeReader};
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_testkit::mock_s3::MockS3;
use corecut_testkit::{GenFile, iceberg_gen, lance_gen, parquet_gen, upload};
use tokio_util::sync::CancellationToken;

async fn run(
    s3: &MockS3,
    uri: &str,
    opts: &ScanOptions,
    cx: &ProbeCx,
) -> corecut_core::Result<corecut_core::scan::ScanOutput> {
    let loc = Location::parse(uri).unwrap();
    let Location::S3 { bucket, .. } = &loc else {
        unreachable!()
    };
    let reader = Arc::new(HttpReader::s3(bucket, &opts.store).unwrap());
    let _ = s3;
    scan_with(&loc, reader, opts, cx).await
}

#[tokio::test]
async fn normal_files_cost_zero_head_and_one_get_each() {
    let s3 = MockS3::start().await;
    let files: Vec<GenFile> = (0..5)
        .map(|i| GenFile::new(&format!("p{i}.parquet"), parquet_gen::dictionary_file(200)))
        .collect();
    upload(&s3, "bkt", "t", &files);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/t", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert!(out.dataset.files.iter().all(|f| f.probe == ProbeStatus::Ok));
    let c = s3.counters();
    assert_eq!(c.head.load(Ordering::SeqCst), 0);
    assert_eq!(c.get_object.load(Ordering::SeqCst), 5);
    assert_eq!(c.list.load(Ordering::SeqCst), 1);
    let t = out.telemetry;
    assert_eq!((t.head, t.get, t.list), (0, 5, 1));
    assert_eq!(cx.telemetry.inflight(), 0);
}

#[tokio::test]
async fn wide_footer_costs_exactly_two_gets() {
    let s3 = MockS3::start().await;
    let wide = parquet_gen::wide_file(1500, 4);
    upload(&s3, "bkt", "w", &[GenFile::new("w.parquet", wide)]);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/w", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(out.dataset.files[0].probe, ProbeStatus::Ok);
    assert_eq!(s3.counters().get_object.load(Ordering::SeqCst), 2);
    assert_eq!(out.telemetry.gap_reads, 1);
}

#[tokio::test]
async fn zero_byte_object_416_is_skipped() {
    let s3 = MockS3::start().await;
    upload(
        &s3,
        "bkt",
        "z",
        &[
            GenFile::new("empty.parquet", vec![]),
            GenFile::new("ok.parquet", parquet_gen::dictionary_file(10)),
        ],
    );
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/z", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(
        file(&out.dataset, "empty.parquet").probe,
        ProbeStatus::ZeroByte
    );
    assert_eq!(file(&out.dataset, "ok.parquet").probe, ProbeStatus::Ok);
    assert_eq!(out.telemetry.zero_byte_skipped, 1);
}

#[tokio::test]
async fn suffix_longer_than_object_falls_back_to_closed_range() {
    let s3 = MockS3::start().await;
    s3.modes()
        .suffix_416_when_longer
        .store(true, Ordering::SeqCst);
    upload(
        &s3,
        "bkt",
        "s",
        &[GenFile::new(
            "small.parquet",
            parquet_gen::dictionary_file(10),
        )],
    );
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/s", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(out.dataset.files[0].probe, ProbeStatus::Ok);
    assert_eq!(
        s3.counters().get_object.load(Ordering::SeqCst),
        2,
        "416 then closed range"
    );
}

#[tokio::test]
async fn ignored_range_aborts_without_downloading_the_object() {
    let s3 = MockS3::start().await;
    s3.modes().ignore_range.store(true, Ordering::SeqCst);
    let mut big = vec![0u8; 64 << 20];
    let tail = parquet_gen::dictionary_file(10);
    let n = big.len();
    big[n - tail.len()..].copy_from_slice(&tail);
    upload(&s3, "bkt", "big", &[GenFile::new("huge.parquet", big)]);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/big", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    let f = &out.dataset.files[0];
    assert_eq!(f.probe, ProbeStatus::Failed("E_RANGE_IGNORED".into()));
    assert!(out.telemetry.range_ignored);
    assert!(has_warning(&out.dataset, "W_RANGE_IGNORED"));
    // Content-Length (64 MiB) exceeds the window, so the body is never read.
    assert!(
        out.telemetry.wire_bytes < 64 * 1024,
        "read {} bytes",
        out.telemetry.wire_bytes
    );
    assert_eq!(cx.telemetry.inflight(), 0);
}

#[tokio::test]
async fn throttling_backs_off_and_halves_concurrency() {
    let s3 = MockS3::start().await;
    s3.modes().throttle_next.store(3, Ordering::SeqCst);
    upload(
        &s3,
        "bkt",
        "t",
        &[GenFile::new("a.parquet", parquet_gen::dictionary_file(10))],
    );
    let cx = ProbeCx::unlimited();
    let before = cx.limiter.limit();
    let out = run(&s3, "s3://bkt/t", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(out.dataset.files[0].probe, ProbeStatus::Ok);
    assert_eq!(out.telemetry.throttled, 3);
    assert_eq!(out.telemetry.retries, 3);
    assert_eq!(cx.limiter.limit(), (before / 8).max(1));

    s3.modes().throttle_with_429.store(true, Ordering::SeqCst);
    s3.modes().throttle_next.store(100, Ordering::SeqCst);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/t", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(
        out.dataset.files[0].probe,
        ProbeStatus::Failed("E_HTTP".into())
    );
    assert_eq!(out.telemetry.retries, 5, "gives up after max_retries");
}

#[tokio::test]
async fn budget_exhaustion_yields_partial_result_without_leaks() {
    let s3 = MockS3::start().await;
    let files: Vec<GenFile> = (0..6)
        .map(|i| GenFile::new(&format!("p{i}.parquet"), parquet_gen::dictionary_file(10)))
        .collect();
    upload(&s3, "bkt", "b", &files);
    // 1 LIST + 3 GETs allowed.
    let cx = ProbeCx::new(Budget::new(Some(4), None), CancellationToken::new());
    let out = run(&s3, "s3://bkt/b", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert!(out.partial);
    assert!(has_warning(&out.dataset, "W_PARTIAL_RESULT"));
    let ok = out
        .dataset
        .files
        .iter()
        .filter(|f| f.probe == ProbeStatus::Ok)
        .count();
    let failed = out
        .dataset
        .files
        .iter()
        .filter(|f| f.probe == ProbeStatus::Failed("E_BUDGET_EXCEEDED".into()))
        .count();
    assert_eq!((ok, failed), (3, 3));
    assert_eq!(
        s3.counters().get_object.load(Ordering::SeqCst),
        3,
        "no request beyond the budget is sent"
    );
    assert_eq!(cx.budget.requests_used(), 4);
    assert_eq!(cx.telemetry.inflight(), 0);

    // Transfer budget: the listing page is charged after the fact, after
    // which no object request fits and none is sent.
    s3.reset_counters();
    let cx = ProbeCx::new(Budget::new(None, Some(10)), CancellationToken::new());
    let out = run(&s3, "s3://bkt/b", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert!(out.partial);
    assert_eq!(s3.counters().get_object.load(Ordering::SeqCst), 0);
    assert!(
        out.dataset
            .files
            .iter()
            .all(|f| f.probe == ProbeStatus::Failed("E_BUDGET_EXCEEDED".into()))
    );
}

#[tokio::test]
async fn cancellation_stops_promptly_and_releases_everything() {
    let s3 = MockS3::start().await;
    s3.modes().delay_ms.store(2000, Ordering::SeqCst);
    let files: Vec<GenFile> = (0..40)
        .map(|i| {
            GenFile::new(
                &format!("p{i:02}.parquet"),
                parquet_gen::dictionary_file(10),
            )
        })
        .collect();
    upload(&s3, "bkt", "c", &files);
    let cancel = CancellationToken::new();
    let cx = ProbeCx::new(Budget::unlimited(), cancel.clone());
    let opts = s3_opts(&s3.endpoint());
    let c2 = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        c2.cancel();
    });
    let started = Instant::now();
    let r = run(&s3, "s3://bkt/c", &opts, &cx).await;
    assert!(matches!(r, Err(CoreError::Cancelled)), "{r:?}");
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "took {:?}",
        started.elapsed()
    );
    assert_eq!(cx.telemetry.inflight(), 0);
    assert_eq!(cx.limiter.limit(), 16);
}

#[tokio::test]
async fn listing_pagination() {
    let s3 = MockS3::start().await;
    s3.set_page_size(2);
    let files: Vec<GenFile> = (0..5)
        .map(|i| GenFile::new(&format!("p{i}.parquet"), parquet_gen::dictionary_file(10)))
        .collect();
    upload(&s3, "bkt", "pg", &files);
    upload(&s3, "bkt", "pg2", &files[..1]);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/pg", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(out.dataset.files.len(), 5, "pg2/ must not leak into pg/");
    // One plain page, truncated, then the delimited stream of three pages.
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn if_match_detects_changed_objects() {
    let s3 = MockS3::start().await;
    s3.put("bkt", "k", vec![1u8; 100]);
    let opts = s3_opts(&s3.endpoint());
    let r = HttpReader::s3("bkt", &opts.store).unwrap();
    let cx = ProbeCx::unlimited();
    let s = r.get_suffix("k", 10, &cx).await.unwrap();
    assert_eq!(s.total_size, 100);
    s3.put("bkt", "k", vec![2u8; 100]);
    let e = r
        .get_range("k", 0..10, s.etag.as_deref(), &cx)
        .await
        .unwrap_err();
    assert!(matches!(e, CoreError::ObjectChanged(_)), "{e:?}");
    let e = r.get_suffix("missing", 10, &cx).await.unwrap_err();
    assert!(matches!(e, CoreError::NotFound(_)));
}

#[tokio::test]
async fn single_object_uri() {
    let s3 = MockS3::start().await;
    upload(
        &s3,
        "bkt",
        "d",
        &[GenFile::new(
            "one.parquet",
            parquet_gen::dictionary_file(10),
        )],
    );
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/d/one.parquet", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(out.dataset.files.len(), 1);
    assert_eq!(out.dataset.files[0].probe, ProbeStatus::Ok);
}

#[tokio::test]
async fn lance_over_s3_hits_metadata_with_one_get_per_file() {
    let s3 = MockS3::start().await;
    let (files, truth) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    upload(&s3, "bkt", "lance/ds", &files);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/lance/ds", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    assert_eq!(
        file(&out.dataset, "data/f0-base.lance").tombstoned_bytes,
        truth.tombstoned_bytes
    );
    assert_eq!(
        file(&out.dataset, &truth.orphans[0]).reachability,
        Reachability::UnreferencedOrphan
    );
    assert_eq!(
        file(&out.dataset, &truth.recent[0]).reachability,
        Reachability::UnreferencedRecent
    );
    let gets = s3.counters().get_object.load(Ordering::SeqCst);
    // A wrong hint costs two gap reads: column metadata, then global buffer 0.
    assert_eq!(
        gets,
        // The version hint and 3 manifests.
        1 + 3 + truth.hint_exact_files + 3 * truth.hint_wrong_files
    );
    assert_eq!(s3.counters().head.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn iceberg_over_s3_resolves_s3_paths() {
    let s3 = MockS3::start().await;
    let (files, truth) = iceberg_gen::reference_table_v2("s3://bkt/wh/tbl");
    upload(&s3, "bkt", "wh/tbl", &files);
    let cx = ProbeCx::unlimited();
    let out = run(&s3, "s3://bkt/wh/tbl", &s3_opts(&s3.endpoint()), &cx)
        .await
        .unwrap();
    for p in &truth.active_data {
        let f = file(&out.dataset, p);
        assert_eq!(
            (f.kind, f.reachability, &f.probe),
            (FileKind::Data, Reachability::Active, &ProbeStatus::Ok)
        );
    }
    assert_eq!(
        file(&out.dataset, &truth.orphans[0]).reachability,
        Reachability::UnreferencedOrphan
    );
    assert_eq!(
        file(&out.dataset, &truth.historical_data[0]).reachability,
        Reachability::HistoricalOnly
    );
}

#[tokio::test]
async fn no_orphans_lists_only_the_metadata_directories() {
    use corecut_core::model::{Dataset, OrphanAnalysis};
    use std::collections::BTreeSet;
    let active = |d: &Dataset| {
        d.files
            .iter()
            .filter(|f| f.kind == FileKind::Data && f.reachability == Reachability::Active)
            .map(|f| f.path.clone())
            .collect::<BTreeSet<_>>()
    };
    let s3 = MockS3::start().await;
    let quick = ScanOptions {
        skip_orphans: true,
        ..s3_opts(&s3.endpoint())
    };

    // Iceberg: one LIST of metadata/, the same active files and chunks.
    let (files, truth) = iceberg_gen::reference_table_v2("s3://bkt/wh/tbl");
    upload(&s3, "bkt", "wh/tbl", &files);
    let full = run(
        &s3,
        "s3://bkt/wh/tbl",
        &s3_opts(&s3.endpoint()),
        &ProbeCx::unlimited(),
    )
    .await
    .unwrap();
    s3.reset_counters();
    let out = run(&s3, "s3://bkt/wh/tbl", &quick, &ProbeCx::unlimited())
        .await
        .unwrap();
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 1);
    assert_eq!(active(&out.dataset), active(&full.dataset));
    assert_eq!(active(&out.dataset).len(), truth.active_data.len());
    assert_eq!(out.dataset.chunks.len(), full.dataset.chunks.len());
    assert!(matches!(
        &out.dataset.meta.orphan_analysis,
        OrphanAnalysis::Disabled(r) if r.contains("skipped")
    ));
    assert!(
        out.dataset
            .files
            .iter()
            .all(|f| f.reachability != Reachability::UnreferencedOrphan)
    );
    assert!(has_warning(&out.dataset, "W_ORPHAN_ANALYSIS_DISABLED"));

    // Lance: _versions/, _indices/, _deletions/ and _refs/; never data/.
    let (files, truth) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    upload(&s3, "bkt", "lance/ds", &files);
    s3.reset_counters();
    let out = run(&s3, "s3://bkt/lance/ds", &quick, &ProbeCx::unlimited())
        .await
        .unwrap();
    // metadata/ probe + 4 Lance dirs, each small enough for one page.
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 5);
    assert_eq!(active(&out.dataset).len(), truth.data_files);
    assert!(
        out.dataset
            .files
            .iter()
            .filter(|f| f.kind == FileKind::Data)
            .all(|f| f.probe == ProbeStatus::Ok),
        "{:?}",
        out.dataset.files
    );

    // A Parquet directory has no metadata tree: it is listed whole.
    let pq: Vec<GenFile> = (0..3)
        .map(|i| GenFile::new(&format!("p{i}.parquet"), parquet_gen::dictionary_file(50)))
        .collect();
    upload(&s3, "bkt", "pq", &pq);
    s3.reset_counters();
    let out = run(&s3, "s3://bkt/pq", &quick, &ProbeCx::unlimited())
        .await
        .unwrap();
    assert_eq!(out.dataset.files.len(), 3);
    // metadata/, _versions/ and _delta_log/ probes, then the whole listing.
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn rest_catalog_names_the_metadata_file() {
    use corecut_core::catalog;
    let s3 = MockS3::start().await;
    let (files, truth) = iceberg_gen::reference_table_v2("s3://bkt/wh/tbl");
    upload(&s3, "bkt", "wh/tbl", &files);
    // The catalog's current version is v1, although version-hint.text says 2:
    // the catalog wins.
    let path = "api/catalog/v1/wh/namespaces/sales/tables/orders";
    s3.put_json(
        path,
        Some("tok"),
        r#"{"metadata-location":"s3://bkt/wh/tbl/metadata/v1.metadata.json","metadata":{"location":"s3://bkt/wh/tbl"}}"#,
    );
    let url = format!("{}/{path}", s3.endpoint());
    assert!(catalog::is_table_url(&url));

    let err = catalog::resolve(&url, None).await.unwrap_err();
    assert!(err.to_string().contains("CORECUT_CATALOG_TOKEN"), "{err}");
    let err = catalog::resolve(&url, Some("wrong")).await.unwrap_err();
    assert!(matches!(err, CoreError::AccessDenied(_)), "{err}");
    let missing = format!(
        "{}/api/catalog/v1/wh/namespaces/sales/tables/nope",
        s3.endpoint()
    );
    assert!(matches!(
        catalog::resolve(&missing, Some("tok")).await.unwrap_err(),
        CoreError::NotFound(_)
    ));

    let mut opts = s3_opts(&s3.endpoint());
    let loc = catalog::locate(&url, Some("tok"), &mut opts).await.unwrap();
    assert_eq!(loc.display_safe(), "s3://bkt/wh/tbl");
    assert_eq!(
        opts.metadata.as_deref(),
        Some("s3://bkt/wh/tbl/metadata/v1.metadata.json")
    );
    let cx = ProbeCx::unlimited();
    let out = run(&s3, &loc.display_safe(), &opts, &cx).await.unwrap();
    // Snapshot 1 is current: b.parquet is live again.
    assert_eq!(
        file(&out.dataset, &truth.historical_data[0]).reachability,
        Reachability::Active
    );
}
