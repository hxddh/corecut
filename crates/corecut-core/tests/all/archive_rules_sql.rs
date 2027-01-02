//! Rules against the golden corpus, evidence SQL cross-checks, archive
//! determinism and round trips, SQL sandbox containment, redaction.

use crate::common;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use common::{file_uri, scan_local};
use corecut_core::CoreError;
use corecut_core::archive::{self, Archive, Snapshot};
use corecut_core::redact::Redactor;
use corecut_core::report;
use corecut_core::rules::{Finding, RuleConfig, RuleId, Severity};
use corecut_core::scan::ScanOptions;
use corecut_core::sql::{Exposure, SandboxOptions, SandboxSession};
use corecut_testkit::{GenFile, iceberg_gen, lance_gen, parquet_gen, write_dir};
use parquet::basic::Compression;
use serde_json::Value;

async fn snapshot_of(dir: &Path, cfg: &RuleConfig) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, cfg, None)
}

fn roundtrip(s: &Snapshot) -> Archive {
    archive::read(Bytes::from(archive::write(s, None).unwrap())).unwrap()
}

fn rule(s: &Snapshot, r: RuleId) -> Option<&Finding> {
    s.assessment.findings.iter().find(|f| f.rule == r)
}

fn session(a: &Archive, exposure: Exposure) -> SandboxSession {
    SandboxSession::open(
        a,
        SandboxOptions {
            exposure,
            ..SandboxOptions::default()
        },
    )
    .unwrap()
}

fn evidence_sum(a: &Archive, f: &Finding, col: &str) -> u64 {
    let ev = a
        .snapshot
        .assessment
        .evidence
        .iter()
        .find(|e| e.id == f.evidence_sql_id)
        .unwrap();
    let r = session(a, Exposure::Full).query(&ev.sql).unwrap();
    let i = r
        .columns
        .iter()
        .position(|c| c == col)
        .unwrap_or_else(|| panic!("{col} not in {:?}", r.columns));
    r.rows.iter().map(|row| row[i].as_u64().unwrap_or(0)).sum()
}

fn small_targets() -> RuleConfig {
    RuleConfig {
        r2_min_column_bytes: 0,
        r4_target_file_bytes: 16 << 20,
        r6_delete_ratio: 0.01,
        keys: vec!["id".into()],
        ..RuleConfig::default()
    }
}

/// Default thresholds, with `id` as the query key.
fn keyed() -> RuleConfig {
    RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    }
}

/// A mixed Parquet directory: degraded, dictionary-without-stats, shuffled ids,
/// an uncompressed column and many small files.
async fn parquet_corpus(dir: &Path) -> Snapshot {
    let mut files = vec![
        GenFile::new("deg.parquet", parquet_gen::degraded_dictionary_file(20_000)),
        GenFile::new(
            "stripped.parquet",
            parquet_gen::strip_encoding_stats(&parquet_gen::dictionary_file(3000)),
        ),
        GenFile::new(
            "raw.parquet",
            parquet_gen::strings_file(
                "blob",
                &(0..3000).map(|i| format!("{i:016x}")).collect::<Vec<_>>(),
                Compression::UNCOMPRESSED,
            ),
        ),
    ];
    for i in 0..8i64 {
        let vals: Vec<i64> = (0..1000).map(|r| r * 8 + i).collect();
        files.push(GenFile::new(
            &format!("shuffled-{i}.parquet"),
            parquet_gen::int_file(&vals, 4, 250),
        ));
    }
    write_dir(dir, &files);
    snapshot_of(dir, &small_targets()).await
}

#[tokio::test]
async fn parquet_rules_and_evidence_agree() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let a = roundtrip(&s);
    let ds = &s.dataset;
    let field = |n: &str| ds.field_by_name(n).unwrap().field_id;

    let r1 = rule(&s, RuleId::R1).expect("R1 on the degraded file");
    assert_eq!(
        r1.field_ids,
        vec![field("payload")],
        "stripped dictionary file is not flagged"
    );
    assert_eq!(evidence_sum(&a, r1, "compressed_bytes"), r1.affected_bytes);

    let r2 = rule(&s, RuleId::R2).expect("R2 on the uncompressed column");
    assert!(r2.field_ids.contains(&field("blob")));
    assert_eq!(evidence_sum(&a, r2, "compressed_bytes"), r2.affected_bytes);

    let r3 = rule(&s, RuleId::R3).expect("R3 on shuffled ids");
    assert_eq!(r3.field_ids, vec![field("id")]);
    // R3 is the share of the data a query on the key reads in excess.
    assert_eq!(r3.base_bytes, s.assessment.totals.active_data_bytes);
    assert_eq!(r3.affected_bytes, (r3.ratio * r3.base_bytes as f64) as u64);
    assert!(evidence_sum(&a, r3, "compressed_bytes") > 0);

    let r4 = rule(&s, RuleId::R4).expect("R4: eleven files that fit in one");
    let ev = a
        .snapshot
        .assessment
        .evidence
        .iter()
        .find(|e| e.id == "ev.r4")
        .unwrap();
    let q = session(&a, Exposure::Full).query(&ev.sql).unwrap();
    let small: Vec<u64> = q.rows.iter().map(|r| r[4].as_u64().unwrap()).collect();
    assert!(
        small.contains(&r4.affected_bytes),
        "{small:?} vs {}",
        r4.affected_bytes
    );

    // Health score is the product formula, each finding counting no more
    // than its severity's band.
    let expect = s.assessment.findings.iter().fold(1.0, |acc, f| {
        acc * (1.0 - (f.rule.weight() * f.ratio).min(f.severity.max_penalty()))
    });
    assert_eq!(s.assessment.health_score, (100.0 * expect).round() as u32);
    assert!(s.assessment.health_score < 100);
}

#[tokio::test]
async fn sorted_data_is_not_flagged_out_of_order() {
    let d = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(i * 1000..(i + 1) * 1000).collect::<Vec<_>>(), 4, 250),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let s = snapshot_of(d.path(), &keyed()).await;
    assert!(rule(&s, RuleId::R3).is_none());
    let id = s
        .assessment
        .columns
        .iter()
        .find(|c| c.path == "id")
        .unwrap();
    assert!(
        (id.overlap.ebsf.unwrap() - 1.0 / 32.0).abs() < 0.01,
        "{:?}",
        id.overlap
    );
    // Eight tiny files could be one: R4 says so, but a table this small
    // is never more than Low.
    assert!(rule(&s, RuleId::R4).is_none_or(|f| f.severity == Severity::Low));
}

#[tokio::test]
async fn iceberg_retention_orphans_deletes() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&file_uri(d.path()));
    write_dir(d.path(), &files);
    let s = snapshot_of(d.path(), &small_targets()).await;
    let a = roundtrip(&s);
    let r8 = rule(&s, RuleId::R8).expect("R8");
    assert_eq!(evidence_sum(&a, r8, "bytes"), r8.affected_bytes);
    let r9 = rule(&s, RuleId::R9).expect("R9");
    assert_eq!(
        r9.affected_bytes, 1234,
        "only the >72h orphan; the recent file is protected"
    );
    assert_eq!(r9.reclaimable_bytes, Some(1234));
    let r6 = rule(&s, RuleId::R6).expect("R6 at a 1% threshold");
    assert_eq!(r6.detail["deleted_rows"], 3);
}

#[tokio::test]
async fn lance_dead_bytes_and_index_gap() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(d.path(), &files);
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let a = roundtrip(&s);
    let r7 = rule(&s, RuleId::R7).expect("R7");
    assert_eq!(r7.affected_bytes, truth.tombstoned_bytes);
    assert_eq!(evidence_sum(&a, r7, "tombstoned_bytes"), r7.affected_bytes);
    let r5 = rule(&s, RuleId::R5).expect("R5: fragment 1 is not indexed");
    assert_eq!(evidence_sum(&a, r5, "data_bytes"), r5.affected_bytes);
    assert!(rule(&s, RuleId::R9).is_some());
}

#[tokio::test]
async fn fused_lance_dataset_reports_no_retention_or_orphans() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts {
        reader_flags: 1 << 12,
        writer_flags: 1 << 12,
        ..lance_gen::DatasetOpts::default()
    });
    write_dir(d.path(), &files);
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    assert!(rule(&s, RuleId::R8).is_none() && rule(&s, RuleId::R9).is_none());
}

#[tokio::test]
async fn archive_is_deterministic_aligned_and_round_trips() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let b1 = archive::write(&s, None).unwrap();
    let b2 = archive::write(&s, None).unwrap();
    assert_eq!(b1, b2, "same snapshot, same bytes");
    let mut z = zip::ZipArchive::new(std::io::Cursor::new(b1.clone())).unwrap();
    for i in 0..z.len() {
        let f = z.by_index(i).unwrap();
        assert_eq!(f.compression(), zip::CompressionMethod::Stored);
        assert_eq!(
            f.data_start().unwrap() % 64,
            0,
            "{:?} not 64-byte aligned",
            f.name()
        );
    }
    let a = archive::read(Bytes::from(b1.clone())).unwrap();
    assert_eq!(
        serde_json::to_value(&a.snapshot.assessment).unwrap(),
        serde_json::to_value(&s.assessment).unwrap(),
        "ratios are stored as 6-digit fixed point"
    );
    let mut ds = s.dataset.clone();
    archive::fill_ranks(&mut ds);
    assert_eq!(a.snapshot.dataset, ds);
    assert_eq!(a.manifest.entries.len(), 9);
    let names: Vec<&str> = a.manifest.entries.iter().map(|e| e.path.as_str()).collect();
    assert!(names.contains(&"sql/evidence.sql") && names.contains(&"findings.json"));

    // A flipped byte is detected.
    let mut bad = b1.clone();
    let mid = bad.len() / 2;
    bad[mid] ^= 0xff;
    assert!(archive::read(Bytes::from(bad)).is_err());
}

#[tokio::test]
async fn every_evidence_query_runs_in_both_exposures() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let a = roundtrip(&s);
    for exposure in [Exposure::Full, Exposure::Agent] {
        let sess = session(&a, exposure);
        for ev in &a.snapshot.assessment.evidence {
            sess.query(&ev.sql)
                .unwrap_or_else(|e| panic!("{} ({exposure:?}): {e}", ev.id));
        }
    }
    let n = session(&a, Exposure::Full)
        .query("SELECT count(*) AS n FROM chunks")
        .unwrap();
    assert_eq!(
        n.rows[0][0],
        Value::from(a.snapshot.dataset.chunks.len() as u64)
    );
}

#[tokio::test]
async fn sandbox_blocks_host_access_and_reconfiguration() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let a = roundtrip(&s);
    let secret = d.path().join("secret.csv");
    std::fs::write(&secret, "token\nhunter2\n").unwrap();
    let p = secret.display().to_string();
    let sess = session(&a, Exposure::Full);
    let attacks = [
        format!("SELECT * FROM read_text('{p}')"),
        format!("SELECT * FROM read_csv('{p}')"),
        format!("SELECT * FROM read_csv_auto('{p}')"),
        format!("SELECT * FROM '{p}'"),
        format!(
            "SELECT * FROM read_parquet('{}')",
            d.path().join("deg.parquet").display()
        ),
        format!("SELECT * FROM glob('{}/*')", d.path().display()),
        "SELECT * FROM read_text('https://example.com/x')".to_string(),
        format!("COPY chunks TO '{}/out.csv'", d.path().display()),
        format!("ATTACH '{}/x.db'", d.path().display()),
        "INSTALL httpfs".into(),
        "LOAD httpfs".into(),
        "SET enable_external_access = true".into(),
        "SET memory_limit = '64GB'".into(),
        "SET lock_configuration = false".into(),
        "SELECT 1; SELECT 2".into(),
        "PRAGMA enable_profiling".into(),
        "CALL pragma_version()".into(),
    ];
    for q in &attacks {
        match sess.query(q) {
            Err(CoreError::SqlForbidden(_)) => {}
            other => panic!("not blocked: {q} → {other:?}"),
        }
    }
    assert!(!d.path().join("out.csv").exists());
    // The session still works afterwards.
    assert!(sess.query("SELECT count(*) FROM files").is_ok());
}

#[tokio::test]
async fn queries_time_out() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let a = roundtrip(&s);
    let sess = SandboxSession::open(
        &a,
        SandboxOptions {
            timeout: Duration::from_millis(300),
            ..SandboxOptions::default()
        },
    )
    .unwrap();
    let t = std::time::Instant::now();
    let r = sess.query(
        "SELECT count(*) FROM range(1000000) a, range(1000000) b WHERE a.range + b.range = 7",
    );
    assert!(matches!(r, Err(CoreError::SqlTimeout(300))), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(5));
    assert!(
        sess.query("SELECT 42").is_ok(),
        "the session survives an interrupt"
    );
}

#[tokio::test]
async fn agent_exposure_hides_values() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "region=emea/p.parquet",
            parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 4, 100),
        )],
    );
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let a = roundtrip(&s);
    let sess = session(&a, Exposure::Agent);
    for col in ["min_display", "max_display", "min_sort_key", "max_sort_key"] {
        assert!(
            sess.query(&format!("SELECT {col} FROM chunks")).is_err(),
            "{col}"
        );
    }
    let all = sess.query("SELECT * FROM chunks").unwrap();
    assert!(all.columns.iter().any(|c| c == "min_rank"));
    let text = serde_json::to_string(&all).unwrap();
    assert!(!text.contains("tag-0"), "string statistics leaked");
    let part = sess.query("SELECT partition FROM fragments").unwrap();
    assert!(part.rows.iter().all(|r| r[0].is_null()));
    let full = session(&a, Exposure::Full)
        .query("SELECT partition FROM fragments")
        .unwrap();
    assert_eq!(full.rows[0][0], Value::from(r#"{"region":"emea"}"#));
}

#[tokio::test]
async fn redacted_archive_has_no_residue() {
    let d = tempfile::tempdir().unwrap();
    let emails: Vec<String> = (0..200)
        .map(|i| format!("alice{i:03}@example-corp.test"))
        .collect();
    write_dir(
        d.path(),
        &[
            GenFile::new(
                "tenant=acme_secret/customer_emails.parquet",
                parquet_gen::strings_file(
                    "secret_customer_email",
                    &emails,
                    Compression::ZSTD(Default::default()),
                ),
            ),
            GenFile::new(
                "tenant=acme_secret/more.parquet",
                parquet_gen::int_file(&(0..50).collect::<Vec<_>>(), 2, 50),
            ),
        ],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let r = Redactor::new(b"test-salt");
    let s = report::snapshot(out.dataset, &RuleConfig::default(), Some(&r));
    let bytes = archive::write(&s, Some(r.fingerprint())).unwrap();
    let hay = String::from_utf8_lossy(&bytes);
    let tmp = d.path().display().to_string();
    for needle in [
        "secret_customer_email",
        "acme_secret",
        "example-corp",
        "alice0",
        "customer_emails",
        "tag-0",
        &tmp,
    ] {
        assert!(!hay.contains(needle), "`{needle}` survived redaction");
    }
    // Also scan the decompressed tables.
    let a = archive::read(Bytes::from(bytes)).unwrap();
    let all = serde_json::to_string(&(&a.snapshot.dataset, &a.snapshot.assessment)).unwrap();
    for needle in [
        "secret_customer_email",
        "acme_secret",
        "example-corp",
        "alice0",
        "customer_emails",
        &tmp,
    ] {
        assert!(
            !all.contains(needle),
            "`{needle}` survived redaction (decoded)"
        );
    }
    assert_eq!(a.manifest.redaction, "redacted");
    assert_eq!(a.manifest.salt_fingerprint, Some(r.fingerprint()));
    // Ranks keep the ordering, so overlap analysis survives.
    assert!(
        a.snapshot
            .dataset
            .chunks
            .iter()
            .all(|c| c.min_display.is_none())
    );
    assert!(
        a.snapshot
            .dataset
            .chunks
            .iter()
            .filter(|c| c.min_sort_key.is_some())
            .count()
            > 0
    );
}

#[tokio::test]
async fn diff_respects_order_and_salts() {
    let before_dir = tempfile::tempdir().unwrap();
    let after_dir = tempfile::tempdir().unwrap();
    let shuffled: Vec<GenFile> = (0..8i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(0..1000).map(|r| r * 8 + i).collect::<Vec<_>>(), 4, 1000),
            )
        })
        .collect();
    let sorted: Vec<GenFile> = (0..2i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(i * 4000..(i + 1) * 4000).collect::<Vec<_>>(), 4, 4000),
            )
        })
        .collect();
    write_dir(before_dir.path(), &shuffled);
    write_dir(after_dir.path(), &sorted);
    let b = roundtrip(&snapshot_of(before_dir.path(), &keyed()).await);
    let a = roundtrip(&snapshot_of(after_dir.path(), &keyed()).await);
    let d = report::diff(&b, &a);
    assert_eq!(d.delta.active_data_files, -6);
    assert!(d.delta.health_score > 0, "{:?}", d.delta);
    assert!(d.resolved.contains(&RuleId::R3), "{:?}", d.resolved);
    assert!(d.introduced.is_empty(), "{:?}", d.introduced);
    let id = d.columns.iter().find(|c| c.path == "id").unwrap();
    assert!(
        id.ebsf_delta.unwrap() < 0.0,
        "after is better: negative delta"
    );
    // Reversed arguments flip every sign.
    let r = report::diff(&a, &b);
    assert_eq!(r.delta.active_data_files, 6);
    assert_eq!(r.delta.health_score, -d.delta.health_score);
    assert!(r.introduced.contains(&RuleId::R3));

    // Redacted with different salts: totals only.
    let red = |dir: &Path, salt: &[u8]| {
        let dir = dir.to_path_buf();
        let salt = salt.to_vec();
        async move {
            let (out, _) = scan_local(&dir, &ScanOptions::default()).await;
            let r = Redactor::new(&salt);
            let s = report::snapshot(out.dataset, &RuleConfig::default(), Some(&r));
            archive::read(Bytes::from(
                archive::write(&s, Some(r.fingerprint())).unwrap(),
            ))
            .unwrap()
        }
    };
    let x = red(before_dir.path(), b"one").await;
    let y = red(after_dir.path(), b"two").await;
    let dd = report::diff(&x, &y);
    assert!(dd.columns.is_empty());
    assert!(
        dd.warnings
            .iter()
            .any(|w| w.code == "W_DIFF_UNMATCHED_IDENTIFIERS")
    );
    let y2 = red(after_dir.path(), b"one").await;
    let same = report::diff(&x, &y2);
    assert!(
        !same.columns.is_empty(),
        "shared salt keeps columns comparable"
    );
    let ids: BTreeSet<&str> = same.columns.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(ids.len(), 2);
}

#[tokio::test]
async fn skyline_and_physics_views() {
    let d = tempfile::tempdir().unwrap();
    let s = parquet_corpus(d.path()).await;
    let p = report::column_physics(&s, "id", 256, false).unwrap();
    assert_eq!(p.skyline.buckets.len(), 256);
    assert!(p.skyline.buckets.iter().all(|v| v.is_finite()));
    assert!(p.chunks.iter().all(|c| c.min_display.is_none()));
    assert!(p.chunks.iter().all(|c| c.x0.unwrap() <= c.x1.unwrap()));
    assert!(report::column_physics(&s, "nope", 256, false).is_err());
    let blob = report::column_physics(&s, "blob", 64, true).unwrap();
    assert!(blob.chunks.iter().all(|c| c.min_display.is_some()));
}
