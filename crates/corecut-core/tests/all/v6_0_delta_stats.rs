//! 6.0: a large Delta table is modelled from its log's file statistics,
//! with the footers of a sample, as a large Iceberg table is from its
//! manifests; and it agrees with reading every footer.

use crate::common;

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use common::{has_warning, scan_local};
use corecut_core::Location;
use corecut_core::model::ProbeStatus;
use corecut_core::probe::local::LocalReader;
use corecut_core::probe::{ListEntry, ProbeCx, RangeReader, SuffixRead};
use corecut_core::report;
use corecut_core::rules::{Assessment, RuleConfig, RuleId};
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use serde_json::{Value as Json, json};

const FILES: usize = 1_200;
const ROWS: i64 = 50;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn header(config: Json) -> Vec<Json> {
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "uid", "type": "long", "nullable": true, "metadata": {}},
    ]})
    .to_string();
    vec![
        json!({"commitInfo": {"timestamp": now_ms(), "operation": "WRITE",
            "engineInfo": "Apache-Spark/3.5.1 Delta-Lake/3.2.0"}}),
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {
            "id": "a0b1c2d3-0000-0000-0000-000000000002",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema,
            "partitionColumns": [],
            "configuration": config,
            "createdTime": 0
        }}),
    ]
}

fn add(path: &str, size: usize, stats: Json) -> Json {
    json!({"add": {
        "path": path, "partitionValues": {}, "size": size,
        "modificationTime": now_ms(), "dataChange": true,
        "stats": stats.to_string()
    }})
}

/// `FILES` files of `ROWS` rows: `id` sorted across files, `uid`
/// scattered. With `uid_stats` false the log records statistics of `id`
/// only (as a table keeping statistics of its first column does).
fn table(dir: &Path, uid_stats: bool) {
    let mut rng = fastrand::Rng::with_seed(11);
    let mut actions = header(if uid_stats {
        json!({})
    } else {
        json!({"delta.dataSkippingNumIndexedCols": "1"})
    });
    let mut files = Vec::new();
    for i in 0..FILES as i64 {
        let ids: Vec<i64> = (i * ROWS..(i + 1) * ROWS).collect();
        let uids: Vec<i64> = (0..ROWS).map(|_| rng.i64(0..1_000_000)).collect();
        let bytes = parquet_gen::two_int_file(&ids, &uids, ROWS as usize);
        let (lo, hi) = (*uids.iter().min().unwrap(), *uids.iter().max().unwrap());
        let stats = if uid_stats {
            json!({"numRecords": ROWS,
                "minValues": {"id": ids[0], "uid": lo},
                "maxValues": {"id": ids[ids.len() - 1], "uid": hi},
                "nullCount": {"id": 0, "uid": 0}})
        } else {
            json!({"numRecords": ROWS,
                "minValues": {"id": ids[0]},
                "maxValues": {"id": ids[ids.len() - 1]},
                "nullCount": {"id": 0}})
        };
        let name = format!("part-{i:05}.parquet");
        actions.push(add(&name, bytes.len(), stats));
        files.push(GenFile::new(&name, bytes));
    }
    let log = actions
        .iter()
        .map(Json::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    files.push(GenFile::new(
        "_delta_log/00000000000000000000.json",
        log.into_bytes(),
    ));
    write_dir(dir, &files);
}

fn keyed(keys: &[&str]) -> RuleConfig {
    RuleConfig {
        keys: keys.iter().map(|k| k.to_string()).collect(),
        ..RuleConfig::default()
    }
}

fn size(a: &Assessment, p: &str) -> u64 {
    a.columns
        .iter()
        .find(|c| c.path == p)
        .unwrap()
        .compressed_bytes
}

fn file_ebsf(a: &Assessment, p: &str) -> f64 {
    a.columns
        .iter()
        .find(|c| c.path == p)
        .unwrap()
        .files
        .clone()
        .unwrap()
        .ebsf
        .unwrap()
}

#[tokio::test]
async fn a_large_delta_table_is_modelled_from_its_log_statistics() {
    let d = tempfile::tempdir().unwrap();
    table(d.path(), true);
    let opts = ScanOptions {
        keys: vec!["id".into()],
        ..ScanOptions::default()
    };
    let (fast, _) = scan_local(d.path(), &opts).await;
    let (full, _) = scan_local(
        d.path(),
        &ScanOptions {
            full_footers: true,
            ..opts.clone()
        },
    )
    .await;
    assert!(has_warning(&fast.dataset, "W_FOOTER_SAMPLE"));
    assert!(!has_warning(&full.dataset, "W_FOOTER_SAMPLE"));
    assert!(!has_warning(&fast.dataset, "W_DELTA_STATS_LIMITED"));
    let modelled = fast
        .dataset
        .files
        .iter()
        .filter(|f| matches!(&f.probe, ProbeStatus::Skipped(r) if r == "manifest"))
        .count();
    let probed = fast
        .dataset
        .files
        .iter()
        .filter(|f| f.probe == ProbeStatus::Ok)
        .count();
    assert_eq!(modelled + probed, FILES);
    assert!((100..400).contains(&probed), "{probed} footers read");
    assert!(fast.telemetry.get < full.telemetry.get / 2);
    // Modelled files keep their writer from the commit.
    assert!(
        fast.dataset
            .files
            .iter()
            .filter(|f| f.probe != ProbeStatus::Ok && f.kind == corecut_core::model::FileKind::Data)
            .all(|f| f.writer.as_deref() == Some("Apache-Spark/3.5.1 Delta-Lake/3.2.0"))
    );

    // The declared key's page indexes come with the sampled footers.
    let id = fast
        .dataset
        .fields
        .iter()
        .find(|f| f.path == "id")
        .unwrap()
        .field_id;
    assert!(!fast.dataset.pages.is_empty());
    assert!(fast.dataset.pages.iter().all(
        |p| p.field_id == id && fast.dataset.files[p.file_id as usize].probe == ProbeStatus::Ok
    ));
    assert_eq!(full.dataset.pages.len(), FILES);

    let cfg = keyed(&["id"]);
    let a = report::snapshot(fast.dataset, &cfg, None).assessment;
    let b = report::snapshot(full.dataset, &cfg, None).assessment;
    // The log has no column sizes: they are estimated from the sample,
    // close to what every footer says on a table of like files.
    for p in ["id", "uid"] {
        let (x, y) = (size(&a, p) as f64, size(&b, p) as f64);
        assert!((x - y).abs() / y < 0.05, "{p}: {x} vs {y}");
    }
    assert_eq!(
        a.totals.active_data_bytes, b.totals.active_data_bytes,
        "file sizes come from the log"
    );
    assert_eq!(a.totals.rows, b.totals.rows);
    // Whole-file intervals from the log are the footers' own.
    for p in ["id", "uid"] {
        let (x, y) = (file_ebsf(&a, p), file_ebsf(&b, p));
        assert!((x - y).abs() < 1e-3, "{p}: {x} vs {y}");
    }
    let rules = |a: &Assessment| -> Vec<RuleId> { a.findings.iter().map(|f| f.rule).collect() };
    assert_eq!(rules(&a), rules(&b));
    assert!(rules(&a).contains(&RuleId::R4), "1200 tiny files");
}

#[tokio::test]
async fn a_key_without_log_statistics_is_judged_from_the_sample_and_said_so() {
    let d = tempfile::tempdir().unwrap();
    table(d.path(), false);
    let opts = ScanOptions {
        keys: vec!["uid".into()],
        ..ScanOptions::default()
    };
    let (fast, _) = scan_local(d.path(), &opts).await;
    let w = fast
        .dataset
        .meta
        .warnings
        .iter()
        .find(|w| w.code == "W_DELTA_STATS_LIMITED")
        .expect("warned");
    assert!(w.message.contains("`uid`"), "{}", w.message);
    assert!(w.message.contains("first 1 columns"), "{}", w.message);
    // `uid` has no interval on any modelled file; the sampled footers
    // still give it row-group intervals.
    let uid = fast
        .dataset
        .fields
        .iter()
        .find(|f| f.path == "uid")
        .unwrap()
        .field_id;
    let modelled: std::collections::BTreeSet<u64> = fast
        .dataset
        .files
        .iter()
        .filter(|f| matches!(&f.probe, ProbeStatus::Skipped(r) if r == "manifest"))
        .map(|f| f.file_id)
        .collect();
    assert!(!modelled.is_empty());
    let (mut on_modelled, mut on_sampled) = (0, 0);
    for c in fast.dataset.chunks.iter().filter(|c| c.field_id == uid) {
        if modelled.contains(&c.file_id) {
            assert!(c.min_sort_key.is_none());
            on_modelled += 1;
        } else if c.min_sort_key.is_some() {
            on_sampled += 1;
        }
    }
    assert!(on_modelled > 0 && on_sampled > 0);
    let a = report::snapshot(fast.dataset, &keyed(&["uid"]), None).assessment;
    assert!(
        a.columns
            .iter()
            .any(|c| c.path == "uid" && c.overlap.ebsf.is_some())
    );
}

/// Counts the reads of data files (not of the log).
#[derive(Debug)]
struct Counting {
    inner: LocalReader,
    data_reads: AtomicU64,
}

impl Counting {
    fn count(&self, key: &str) {
        if !key.contains("_delta_log") {
            self.data_reads.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl RangeReader for Counting {
    async fn get_suffix(
        &self,
        key: &str,
        n: u64,
        cx: &ProbeCx,
    ) -> corecut_core::Result<SuffixRead> {
        self.count(key);
        self.inner.get_suffix(key, n, cx).await
    }
    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> corecut_core::Result<Bytes> {
        self.count(key);
        self.inner.get_range(key, range, if_match, cx).await
    }
    async fn list_prefix(
        &self,
        prefix: &str,
        cx: &ProbeCx,
    ) -> corecut_core::Result<Vec<ListEntry>> {
        self.inner.list_prefix(prefix, cx).await
    }
}

/// Twenty thousand data files: the scan reads the footers of a sample of
/// about `footer_sample`, never one per file.
#[tokio::test(flavor = "multi_thread")]
async fn twenty_thousand_files_read_a_sample_of_footers() {
    const N: i64 = 20_000;
    let d = tempfile::tempdir().unwrap();
    let mut actions = header(json!({}));
    let mut files = Vec::new();
    // One file's bytes for all (the log's statistics are what is modelled).
    let ids: Vec<i64> = (0..ROWS).collect();
    let bytes = parquet_gen::two_int_file(&ids, &ids, ROWS as usize);
    for i in 0..N {
        let name = format!("p/part-{i:06}.parquet");
        actions.push(add(
            &name,
            bytes.len(),
            json!({"numRecords": ROWS,
                "minValues": {"id": i * ROWS, "uid": 0},
                "maxValues": {"id": (i + 1) * ROWS - 1, "uid": ROWS - 1},
                "nullCount": {"id": 0, "uid": 0}}),
        ));
        files.push(GenFile::new(&name, bytes.clone()));
    }
    let log = actions
        .iter()
        .map(Json::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    files.push(GenFile::new(
        "_delta_log/00000000000000000000.json",
        log.into_bytes(),
    ));
    write_dir(d.path(), &files);

    let reader = Arc::new(Counting {
        inner: LocalReader,
        data_reads: AtomicU64::new(0),
    });
    let opts = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let t = std::time::Instant::now();
    let out = scan_with(
        &Location::Local(d.path().to_path_buf()),
        reader.clone(),
        &opts,
        &ProbeCx::unlimited(),
    )
    .await
    .unwrap();
    let took = t.elapsed();
    let reads = reader.data_reads.load(Ordering::SeqCst);
    let probed = out
        .dataset
        .files
        .iter()
        .filter(|f| f.probe == ProbeStatus::Ok)
        .count() as u64;
    println!("{N} files: {reads} data file reads, {probed} footers, {took:?}");
    assert_eq!(out.dataset.meta.format, corecut_core::model::Format::Delta);
    assert_eq!(
        out.dataset
            .files
            .iter()
            .filter(|f| f.is_live_data())
            .count() as u64,
        N as u64
    );
    // About `footer_sample` (200) footers, by a hash of the paths.
    assert!((100..=300).contains(&probed), "{probed}");
    // A footer read is one suffix read (a gap read at most besides).
    assert!(reads <= 2 * probed, "{reads} reads for {probed} footers");
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    assert_eq!(s.assessment.totals.rows, (N * ROWS) as u64);
}

fn peak_rss_mib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|st| {
            st.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        })
        .unwrap_or(0)
        / 1024
}

/// Reading every footer against the log's statistics, on
/// `CORECUT_DELTA_BENCH_FILES` (20,000) files of 50 columns: requests, time
/// and peak memory of each (Linux). A benchmark:
/// `cargo test --release -p corecut-core --test v6_0_delta_stats -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark"]
async fn delta_stats_first_bench() {
    let n: i64 = std::env::var("CORECUT_DELTA_BENCH_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    let d = tempfile::tempdir().unwrap();
    let cols = 50;
    let schema = json!({"type": "struct", "fields": (0..cols).map(|c| json!(
        {"name": format!("c{c:02}"), "type": "long", "nullable": true, "metadata": {}}))
        .collect::<Vec<_>>()})
    .to_string();
    let mut log = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}).to_string(),
        json!({"metaData": {"id": "bench", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema, "partitionColumns": [], "configuration": {},
            "createdTime": 0}})
        .to_string(),
    ];
    let names: Vec<String> = (0..cols).map(|c| format!("c{c:02}")).collect();
    let arrays: Vec<arrow_array::ArrayRef> = (0..cols)
        .map(|c| {
            Arc::new(arrow_array::Int64Array::from(
                (0..1000i64).map(|r| r * (c + 1)).collect::<Vec<_>>(),
            )) as arrow_array::ArrayRef
        })
        .collect();
    let batch = arrow_array::RecordBatch::try_from_iter(names.iter().cloned().zip(arrays)).unwrap();
    let mut bytes = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    std::fs::create_dir_all(d.path().join("_delta_log")).unwrap();
    for i in 0..n {
        let name = format!("part-{i:06}.parquet");
        std::fs::write(d.path().join(&name), &bytes).unwrap();
        let min: serde_json::Map<String, Json> =
            names.iter().map(|c| (c.clone(), json!(i * 1000))).collect();
        let max: serde_json::Map<String, Json> = names
            .iter()
            .map(|c| (c.clone(), json!(i * 1000 + 999)))
            .collect();
        let nulls: serde_json::Map<String, Json> =
            names.iter().map(|c| (c.clone(), json!(0))).collect();
        log.push(
            add(
                &name,
                bytes.len(),
                json!({"numRecords": 1000, "minValues": min, "maxValues": max, "nullCount": nulls}),
            )
            .to_string(),
        );
    }
    std::fs::write(
        d.path().join("_delta_log/00000000000000000000.json"),
        log.join("\n"),
    )
    .unwrap();
    // `CORECUT_DELTA_BENCH_MODE` = `full` or `stats` runs one (a clean peak).
    let mode = std::env::var("CORECUT_DELTA_BENCH_MODE").unwrap_or_default();
    for (name, full) in [("every footer", true), ("log statistics", false)] {
        if (mode == "full" && !full) || (mode == "stats" && full) {
            continue;
        }
        let _ = std::fs::write("/proc/self/clear_refs", "5");
        let reader = Arc::new(Counting {
            inner: LocalReader,
            data_reads: AtomicU64::new(0),
        });
        let t = std::time::Instant::now();
        let out = scan_with(
            &Location::Local(d.path().to_path_buf()),
            reader.clone(),
            &ScanOptions {
                full_footers: full,
                ..ScanOptions::default()
            },
            &ProbeCx::unlimited(),
        )
        .await
        .unwrap();
        let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
        println!(
            "{n} files × {cols} columns, {name}: {} data file reads, {:?}, peak {} MiB, {} chunks",
            reader.data_reads.load(Ordering::SeqCst),
            t.elapsed(),
            peak_rss_mib(),
            s.dataset.chunks.len()
        );
    }
}
