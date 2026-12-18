//! Regression tests for Corecut 3.1.0 (M0 hardening + M1 features).

mod common;

use bytes::Bytes;
use common::scan_local;
use corecut_core::archive::{self, RankSort};
use corecut_core::forensics;
use corecut_core::keycodec::KeyKind;
use corecut_core::location::Location;
use corecut_core::metrics;
use corecut_core::model::*;
use corecut_core::probe::ProbeTelemetry;
use corecut_core::redact;
use corecut_core::report;
use corecut_core::rules::{self, RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_core::sim::scripts::{self, Dialect, ScriptOptions};
use corecut_core::sim::{self, Rewrite, SimPlan};
use corecut_core::sql::{SandboxOptions, SandboxSession};
use corecut_testkit::{GenFile, iceberg_gen, parquet_gen, write_dir};

#[tokio::test]
async fn iceberg_non_main_refs_report_ref_pinned_bytes_and_stay_out_of_active_data() {
    let d = tempfile::tempdir().unwrap();
    let base = common::file_uri(d.path());
    let (mut files, _truth) = iceberg_gen::reference_table_v2(&base);
    // Pin the historical snapshot (snapshot 1) with a non-main branch ref.
    let md_file = files
        .iter_mut()
        .find(|f| f.rel == "metadata/v2.metadata.json")
        .unwrap();
    let mut md: serde_json::Value = serde_json::from_slice(&md_file.bytes).unwrap();
    md["refs"]["audit-branch"] = serde_json::json!({
        "snapshot-id": 1,
        "type": "branch",
        "max-ref-age-ms": 86_400_000i64
    });
    md_file.bytes = serde_json::to_vec_pretty(&md).unwrap();
    write_dir(d.path(), &files);

    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let ds = &out.dataset;
    // Current-snapshot active data stays strictly the main snapshot's 2 files
    // (each has a fragment); the ref-only file has no fragment and is marked
    // Skipped("pinned by ref") so R8 does not misreport it as expirable.
    let current_data: Vec<&FileRow> = ds
        .files
        .iter()
        .filter(|f| {
            f.kind == FileKind::Data
                && f.reachability == Reachability::Active
                && f.fragment_id.is_some()
        })
        .collect();
    assert_eq!(current_data.len(), 2, "{current_data:?}");
    let pinned: Vec<&FileRow> = ds
        .files
        .iter()
        .filter(|f| {
            f.kind == FileKind::Data
                && f.reachability == Reachability::Active
                && f.fragment_id.is_none()
                && matches!(&f.probe, ProbeStatus::Skipped(r) if r == "pinned by ref")
        })
        .collect();
    assert_eq!(pinned.len(), 1, "expected 1 ref-pinned file: {pinned:?}");

    let snap = report::snapshot(ds.clone(), &RuleConfig::default(), None);
    let fx = forensics::forensics(&snap);
    assert_eq!(
        fx.ref_pinned_bytes, pinned[0].size_bytes,
        "ref_pinned_bytes should match ref-pinned file size: {fx:?}"
    );
    assert!(
        fx.pinned.iter().any(|p| p.name == "audit-branch"),
        "{:?}",
        fx.pinned
    );
    // The current table's totals hold the current snapshot's files only.
    assert_eq!(snap.assessment.totals.active_data_files, 2);
    let current_bytes: u64 = current_data.iter().map(|f| f.size_bytes).sum();
    assert_eq!(snap.assessment.totals.active_data_bytes, current_bytes);

    // Cleanup script emits a SAFETY warning about non-main refs.
    let plan = SimPlan::default();
    let proj = sim::project(&snap, &plan, None).unwrap();
    let script = scripts::emit(
        Dialect::Iceberg,
        &snap,
        &plan,
        &proj,
        &ScriptOptions {
            table: Some("prod.db.events".into()),
            ..ScriptOptions::default()
        },
    )
    .unwrap();
    assert!(
        script.contains("SAFETY:") && script.contains("branches/tags pin"),
        "{script}"
    );
}

#[tokio::test]
async fn iceberg_resolves_gz_and_bare_uuid_metadata_filenames() {
    // 1. vN.gz.metadata.json (Hive/Iceberg gzip variant)
    let d = tempfile::tempdir().unwrap();
    let base = common::file_uri(d.path());
    let (mut files, _) = iceberg_gen::reference_table_v2(&base);
    files.retain(|f| f.rel != "metadata/version-hint.text");
    let md_bytes = files
        .iter()
        .find(|f| f.rel == "metadata/v2.metadata.json")
        .unwrap()
        .bytes
        .clone();
    files.retain(|f| f.rel != "metadata/v2.metadata.json");
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, &md_bytes).unwrap();
    let gz_bytes = gz.finish().unwrap();
    files.push(GenFile::new("metadata/v2.gz.metadata.json", gz_bytes));
    write_dir(d.path(), &files);

    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert_eq!(out.dataset.meta.format, Format::Iceberg);
    assert!(
        out.dataset
            .meta
            .metadata_resolution
            .as_deref()
            .is_some_and(|r| r.contains("highest metadata file")),
        "{:?}",
        out.dataset.meta.metadata_resolution
    );

    // 2. Bare UUID metadata file (<uuid>.metadata.json, no version-hint, no number prefix)
    let d2 = tempfile::tempdir().unwrap();
    let base2 = common::file_uri(d2.path());
    let (mut files2, _) = iceberg_gen::reference_table_v2(&base2);
    files2.retain(|f| f.rel != "metadata/version-hint.text");
    let md_bytes2 = files2
        .iter()
        .find(|f| f.rel == "metadata/v2.metadata.json")
        .unwrap()
        .bytes
        .clone();
    files2.retain(|f| !f.rel.ends_with(".metadata.json"));
    files2.push(GenFile::new(
        "metadata/01945a2b-7c3d-4e1f-9a0b-123456789abc.metadata.json",
        md_bytes2,
    ));
    write_dir(d2.path(), &files2);

    let (out2, _) = scan_local(d2.path(), &ScanOptions::default()).await;
    assert_eq!(out2.dataset.meta.format, Format::Iceberg);
    assert_eq!(out2.dataset.meta.current_snapshot_id, Some(2));
}

#[test]
fn byte_gap_handles_long_shared_prefix_without_underflow() {
    // 135-byte common prefix exceeds 2^(-1022) (~127.75 bytes) if unclamped.
    let mut a = vec![b'a'; 140];
    let mut b = vec![b'a'; 140];
    a[139] = b'0';
    b[139] = b'9';
    let chunks: Vec<ChunkRow> = [(&a, &a), (&b, &b)]
        .into_iter()
        .enumerate()
        .map(|(i, (lo, hi))| ChunkRow {
            file_id: i as u64,
            unit_ordinal: 0,
            field_id: 1,
            row_count: 100,
            compressed_bytes: 1000,
            uncompressed_bytes: Some(1000).into(),
            unencoded_bytes: OptU64::NONE,
            codec: Some("ZSTD".into()),
            encodings: EncList::from(["PLAIN"]),
            dict_present: false,
            data_page_plain_ratio: Some(0.0),
            null_count: Some(0).into(),
            distinct_count: OptU64::NONE,
            has_bloom: false,
            has_page_index: false,
            min_sort_key: Some(lo.clone().into()),
            max_sort_key: Some(hi.clone().into()),
            min_display: None,
            max_display: None,
            min_rank: OptU64::NONE,
            max_rank: OptU64::NONE,
        })
        .collect();
    let refs: Vec<&ChunkRow> = chunks.iter().collect();
    let o = metrics::column_overlap(&refs);
    assert!(o.ebsf.unwrap().is_finite(), "{o:?}");
    assert!(o.ebsf.unwrap() <= 0.51, "disjoint intervals: {o:?}");
}

#[test]
fn r3_does_not_false_positive_on_skewed_disjoint_files() {
    // 4 disjoint files where one file is 100x larger than the others:
    // file-level EBSF is high (> 0.9) because of size skew, NOT overlap
    // (mean_overlap_depth == 1.0). R3 must not fire.
    let sizes = [100_000_000u64, 1_000_000, 1_000_000, 1_000_000];
    let files: Vec<FileRow> = sizes
        .iter()
        .enumerate()
        .map(|(i, &sz)| FileRow {
            file_id: i as u64,
            path: format!("p{i}.parquet"),
            kind: FileKind::Data,
            reachability: Reachability::Active,
            size_bytes: sz,
            meta_bytes: Some(1024),
            mtime_ms: None,
            row_count: Some(1000),
            fragment_id: None,
            writer: None,
            format_version: Some("2".into()),
            encryption: Encryption::None,
            probe: ProbeStatus::Ok,
            tombstoned_bytes: 0,
            lineage_bytes: 0,
        })
        .collect();
    let chunks: Vec<ChunkRow> = sizes
        .iter()
        .enumerate()
        .map(|(i, &sz)| {
            let lo = ((i as i64) * 1000).to_be_bytes().to_vec();
            let hi = ((i as i64) * 1000 + 999).to_be_bytes().to_vec();
            ChunkRow {
                file_id: i as u64,
                unit_ordinal: 0,
                field_id: 1,
                row_count: 1000,
                compressed_bytes: sz,
                uncompressed_bytes: Some(sz * 2).into(),
                unencoded_bytes: OptU64::NONE,
                codec: Some("ZSTD".into()),
                encodings: EncList::from(["PLAIN"]),
                dict_present: false,
                data_page_plain_ratio: Some(0.0),
                null_count: Some(0).into(),
                distinct_count: OptU64::NONE,
                has_bloom: false,
                has_page_index: false,
                min_sort_key: Some(lo.into()),
                max_sort_key: Some(hi.into()),
                min_display: None,
                max_display: None,
                min_rank: OptU64::NONE,
                max_rank: OptU64::NONE,
            }
        })
        .collect();
    let ds = Dataset {
        meta: DatasetMeta {
            dataset_id: "skewed".into(),
            location: "/tmp/skewed".into(),
            format: Format::Parquet,
            format_version: "2".into(),
            scanned_at_ms: 1_700_000_000_000,
            current_snapshot_id: None,
            reader_feature_flags: None,
            writer_feature_flags: None,
            orphan_analysis: OrphanAnalysis::Disabled("not applicable".into()),
            orphan_grace_hours: 72,
            metadata_resolution: None,
            table_keys: Vec::new(),
            warnings: Vec::new(),
            telemetry: ProbeTelemetry::default(),
            partial: false,
            redaction: "safe".into(),
        },
        snapshots: Vec::new(),
        fields: vec![FieldRow {
            field_id: 1,
            name: "id".into(),
            path: "id".into(),
            physical_type: "INT64".into(),
            logical_type: Some("int64".into()),
            key_kind: KeyKind::Int,
            is_tombstoned: false,
            is_system_lineage: false,
            extra_bytes: 0,
        }],
        fragments: Vec::new(),
        files,
        chunks,
        indices: Vec::new(),
        pages: Vec::new(),
    };
    let a = rules::assess(
        &ds,
        &RuleConfig {
            keys: vec!["id".into()],
            ..RuleConfig::default()
        },
    );
    assert!(
        !a.findings.iter().any(|f| f.rule == RuleId::R3),
        "disjoint skewed files must not fire R3: {:?}",
        a.findings
    );
}

#[tokio::test]
async fn sql_sandbox_handles_nested_comments_dollar_quotes_and_blocks_explain_analyze() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "p0.parquet",
            parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 2, 50),
        )],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let bytes = archive::write(&snap, None).unwrap();
    let arc = archive::read(Bytes::from(bytes)).unwrap();
    let sess = SandboxSession::open(&arc, SandboxOptions::default()).unwrap();

    // Nested block comments are valid in DuckDB and must not bypass statement checks.
    assert!(
        sess.query("/* outer /* inner */ still comment */ SELECT 1")
            .is_ok()
    );
    assert!(
        sess.query("/* outer /* inner */ still comment */ DROP TABLE files")
            .is_err()
    );
    // Dollar-quoted strings containing `;` are valid single-statement literals.
    let r = sess.query("SELECT $$a; b$$ AS s").unwrap();
    assert_eq!(r.rows[0][0], serde_json::json!("a; b"));
    // EXPLAIN ANALYZE executes its body, so DML/DDL inside it must be blocked.
    assert!(
        sess.query("EXPLAIN ANALYZE COPY files TO '/tmp/x'")
            .is_err()
    );
    assert!(
        sess.query("EXPLAIN ANALYZE SELECT count(*) FROM files")
            .is_ok()
    );
}

#[test]
fn redact_scrubs_sigv4_signature_multi_cookies_and_s3_display_safe() {
    let auth = "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abcdef0123456789abcdef";
    let clean_auth = redact::scrub(auth);
    assert!(!clean_auth.contains("abcdef0123456789"), "{clean_auth}");
    assert!(!clean_auth.contains("AKIAIOSFODNN7EXAMPLE"), "{clean_auth}");

    let cookie = "Cookie: session=secret123; csrf=tok456; pref=dark";
    let clean_cookie = redact::scrub(cookie);
    assert!(!clean_cookie.contains("secret123"), "{clean_cookie}");
    assert!(!clean_cookie.contains("tok456"), "{clean_cookie}");
    assert!(!clean_cookie.contains("dark"), "{clean_cookie}");

    let loc = Location::parse("s3://bucket/path?X-Amz-Signature=deadbeef&token=secret").unwrap();
    let safe = loc.display_safe();
    assert!(!safe.contains("deadbeef"), "{safe}");
    assert!(!safe.contains("secret"), "{safe}");
}

#[tokio::test]
async fn scripts_guard_orphans_sanitize_comments_and_emit_valid_dialects() {
    let d = tempfile::tempdir().unwrap();
    let base = common::file_uri(d.path());
    let (files, _) = iceberg_gen::reference_table_v2(&base);
    write_dir(d.path(), &files);

    // 1. Scan with skip_orphans -> orphan_analysis is Disabled -> scripts MUST omit
    // remove_orphan_files and emit a SAFETY warning instead.
    let (out, _) = scan_local(
        d.path(),
        &ScanOptions {
            skip_orphans: true,
            ..ScanOptions::default()
        },
    )
    .await;
    let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let plan = SimPlan {
        order_by: vec!["id".into()],
        codec: Some("lz4".parse().unwrap()),
        ..SimPlan::default()
    };
    let proj = sim::project(&snap, &plan, None).unwrap();
    let opts = ScriptOptions {
        table: Some("prod.db.events".into()),
        repro: Some("corecut sim a.corecut\nDROP TABLE prod.db.events;".into()),
        ..ScriptOptions::default()
    };
    let ice = scripts::emit(Dialect::Iceberg, &snap, &plan, &proj, &opts).unwrap();
    assert!(
        !ice.contains("system.remove_orphan_files"),
        "must omit remove_orphan_files statement when orphan analysis is disabled:\n{ice}"
    );
    assert!(ice.contains("SAFETY:"), "{ice}");
    assert!(
        !ice.lines().any(|l| l.starts_with("DROP TABLE")),
        "newline in repro must not break out of SQL comment:\n{ice}"
    );
    assert!(
        ice.contains("'write.parquet.compression-codec' = 'lz4'"),
        "Iceberg codec must be lowercase 'lz4':\n{ice}"
    );

    let trino = scripts::emit(Dialect::Trino, &snap, &plan, &proj, &opts).unwrap();
    assert!(
        !trino.contains("EXECUTE remove_orphan_files"),
        "Trino must omit EXECUTE remove_orphan_files when disabled:\n{trino}"
    );
    assert!(
        trino.contains("compression_codec = 'LZ4'"),
        "Trino codec must be 'LZ4':\n{trino}"
    );

    // 2. Partitioned Parquet full rewrite preserves PARTITION_BY in DuckDB.
    let dp = tempfile::tempdir().unwrap();
    write_dir(
        dp.path(),
        &[
            GenFile::new(
                "dt=2026-01-01/part-0.parquet",
                parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
            ),
            GenFile::new(
                "dt=2026-01-02/part-0.parquet",
                parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
            ),
        ],
    );
    let (pout, _) = scan_local(dp.path(), &ScanOptions::default()).await;
    let psnap = report::snapshot(pout.dataset, &RuleConfig::default(), None);
    let fplan = SimPlan {
        order_by: vec!["id".into()],
        rewrite: Rewrite::Full,
        ..SimPlan::default()
    };
    let fproj = sim::project(&psnap, &fplan, None).unwrap();
    let duck = scripts::emit(
        Dialect::Duckdb,
        &psnap,
        &fplan,
        &fproj,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert!(
        duck.contains("PARTITION_BY (\"dt\")"),
        "Full rewrite of partitioned Parquet must preserve PARTITION_BY:\n{duck}"
    );
}

#[tokio::test]
async fn archive_peek_and_rank_dir_deduplicate_and_sort() {
    let root = tempfile::tempdir().unwrap();
    let hist = root.path().join("history");
    std::fs::create_dir_all(&hist).unwrap();

    // Dataset A: healthy sorted table (2 snapshots, newer one has higher timestamp).
    let da = root.path().join("clean_table");
    write_dir(
        &da,
        &[GenFile::new(
            "p0.parquet",
            parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
        )],
    );
    let (out_a, _) = scan_local(&da, &ScanOptions::default()).await;
    let mut ds_a1 = out_a.dataset.clone();
    ds_a1.meta.scanned_at_ms = 1_700_000_000_000;
    let mut ds_a2 = out_a.dataset;
    ds_a2.meta.scanned_at_ms = 1_700_000_060_000;
    let cfg = RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    };
    archive::write_file(
        &hist.join("clean-1.corecut"),
        &archive::write(&report::snapshot(ds_a1, &cfg, None), None).unwrap(),
    )
    .unwrap();
    archive::write_file(
        &hist.join("clean-2.corecut"),
        &archive::write(&report::snapshot(ds_a2, &cfg, None), None).unwrap(),
    )
    .unwrap();

    // Dataset B: shuffled table with R3 finding (8 fully overlapping files).
    let db = root.path().join("dirty_table");
    let shuffled: Vec<GenFile> = (0..8i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(0..1000).map(|r| r * 8 + i).collect::<Vec<_>>(), 4, 1000),
            )
        })
        .collect();
    write_dir(&db, &shuffled);
    let (out_b, _) = scan_local(&db, &ScanOptions::default()).await;
    let snap_b = report::snapshot(out_b.dataset, &cfg, None);
    archive::write_file(
        &hist.join("dirty-1.corecut"),
        &archive::write(&snap_b, None).unwrap(),
    )
    .unwrap();

    // Ignore non-archive files.
    std::fs::write(hist.join("README.txt"), b"ignore").unwrap();

    let ranked = archive::rank_dir(&hist, RankSort::Waste).unwrap();
    assert_eq!(ranked.len(), 2, "two distinct datasets");
    assert!(ranked[0].label.contains("dirty_table"), "{ranked:?}");
    assert_eq!(ranked[0].snapshots, 1);
    assert!(ranked[1].label.contains("clean_table"), "{ranked:?}");
    assert_eq!(ranked[1].snapshots, 2);
    assert!(ranked[1].path.ends_with("clean-2.corecut"));
    assert_eq!(ranked[1].peek.created_at_ms, 1_700_000_060_000);

    // Health sort also puts the lower-score dataset first.
    let by_health = archive::rank_dir(&hist, RankSort::Health).unwrap();
    assert!(by_health[0].peek.health_score <= by_health[1].peek.health_score);
}

/// A merge-on-read table without branches or tags pins nothing: its own
/// delete files are not "ref-pinned".
#[tokio::test]
async fn deletes_of_the_current_table_are_not_ref_pinned() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = corecut_testkit::iceberg_gen::mor_table_v3(&common::file_uri(d.path()));
    corecut_testkit::write_dir(d.path(), &files);
    let (out, _) = common::scan_local(d.path(), &corecut_core::scan::ScanOptions::default()).await;
    let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
    assert_eq!(forensics::forensics(&snap).ref_pinned_bytes, 0);
}
