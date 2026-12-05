//! Large Iceberg tables are modelled from their manifests (3.0): footers
//! are read for a sample, per-file intervals come from manifest bounds, and
//! the findings that matter agree with reading every footer.

mod common;

use common::{has_warning, scan_local};
use corecut_core::model::ProbeStatus;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_testkit::{iceberg_gen, write_dir};

const FILES: usize = 1_200;

#[tokio::test]
async fn a_large_table_is_modelled_from_its_manifests() {
    let d = tempfile::tempdir().unwrap();
    let files = iceberg_gen::many_files_table(&common::file_uri(d.path()), FILES);
    write_dir(d.path(), &files);

    let (fast, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let (full, _) = scan_local(
        d.path(),
        &ScanOptions {
            full_footers: true,
            ..ScanOptions::default()
        },
    )
    .await;
    assert!(has_warning(&fast.dataset, "W_FOOTER_SAMPLE"));
    assert!(!has_warning(&full.dataset, "W_FOOTER_SAMPLE"));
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
    // Far fewer requests than one per file.
    assert!(fast.telemetry.get < full.telemetry.get / 2);

    let cfg = RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    };
    let a = report::snapshot(fast.dataset, &cfg, None).assessment;
    let b = report::snapshot(full.dataset, &cfg, None).assessment;
    // Every column's size is accounted for (sampled files in chunks, the
    // rest from manifest column sizes).
    let size = |a: &corecut_core::rules::Assessment, p: &str| {
        a.columns
            .iter()
            .find(|c| c.path == p)
            .unwrap()
            .compressed_bytes
    };
    for p in ["id", "tag"] {
        assert_eq!(size(&a, p), size(&b, p), "{p}");
    }
    // The key is sorted across files either way.
    let fo = |a: &corecut_core::rules::Assessment| {
        a.columns
            .iter()
            .find(|c| c.path == "id")
            .unwrap()
            .files
            .clone()
            .unwrap()
    };
    assert_eq!(fo(&a).files, FILES);
    assert!((fo(&a).ebsf.unwrap() - fo(&b).ebsf.unwrap()).abs() < 1e-3);
    let rules = |a: &corecut_core::rules::Assessment| -> Vec<RuleId> {
        a.findings.iter().map(|f| f.rule).collect()
    };
    assert_eq!(rules(&a), rules(&b));
    assert!(rules(&a).contains(&RuleId::R4), "1200 tiny files");
    assert!(!rules(&a).contains(&RuleId::R3));
}

/// A million data files of fifty columns, from their metadata alone: within
/// five minutes and 4 GB. A gate in CI's scale job (run with --ignored).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "scale gate: cargo test --release -p corecut-core --test manifest_first -- --ignored"]
async fn a_million_files_scan_from_their_manifests() {
    let files: usize = std::env::var("CORECUT_SCALE_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let d = tempfile::tempdir().unwrap();
    let t = std::time::Instant::now();
    iceberg_gen::write_metadata_only_table(d.path(), &common::file_uri(d.path()), files, 50, 200);
    println!("generated {files} entries in {:?}", t.elapsed());
    // Peak memory from here on (Linux: reset the high-water mark).
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    let t = std::time::Instant::now();
    let (out, _) = scan_local(
        d.path(),
        &ScanOptions {
            footer_sample: 0,
            ..ScanOptions::default()
        },
    )
    .await;
    let rss = || -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|st| {
                st.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
            / 1024
    };
    println!("after scan: peak {} MiB, {:?}", rss(), t.elapsed());
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    println!("after assess: peak {} MiB, {:?}", rss(), t.elapsed());
    let bytes = corecut_core::archive::write(&s, None).unwrap();
    println!("after archive: peak {} MiB, {:?}", rss(), t.elapsed());
    let took = t.elapsed();
    let peak_kb: u64 = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|st| {
            st.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0);
    println!(
        "### Manifest-first scale gate\n\n{files} files × 50 columns: scan, assess and archive in {took:?}; peak RSS {} MiB; archive {} MiB\n",
        peak_kb / 1024,
        bytes.len() >> 20
    );
    assert_eq!(s.assessment.totals.active_data_files, files as u64);
    let keys = &s.assessment.keys.keys;
    assert_eq!(
        keys.first().map(|k| k.path.as_str()),
        Some("ts"),
        "{keys:?}"
    );
    assert!(took < std::time::Duration::from_secs(300), "{took:?}");
    if peak_kb > 0 {
        assert!(peak_kb < 4 * 1024 * 1024, "peak RSS {} MiB", peak_kb / 1024);
    }
}
