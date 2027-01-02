//! Order is judged on query keys only (3.0): a table sorted by its key is
//! healthy however random its other columns are; with no key known, R3
//! names candidates instead of firing; whole files that overlap are caught
//! even when their row groups do not; severity is capped by size.

use crate::common;

use std::path::Path;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::keys::KeySource;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId, Severity};
use corecut_core::scan::ScanOptions;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

/// A pseudo-random identifier (a hash), the same on every run.
fn uid(i: i64) -> i64 {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64)).rotate_left(17)
}

async fn snap(dir: &Path, keys: &[&str]) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    let cfg = RuleConfig {
        keys: keys.iter().map(|k| k.to_string()).collect(),
        ..RuleConfig::default()
    };
    report::snapshot(out.dataset, &cfg, None)
}

fn r3(s: &Snapshot) -> Option<&corecut_core::rules::Finding> {
    s.assessment.findings.iter().find(|f| f.rule == RuleId::R3)
}

/// Four files, sorted by `id`, with a random `uid`.
fn sorted_table(dir: &Path) {
    let files: Vec<GenFile> = (0..4i64)
        .map(|f| {
            let ids: Vec<i64> = (f * 4000..(f + 1) * 4000).collect();
            let uids: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
            GenFile::new(
                &format!("part-{f}.parquet"),
                parquet_gen::two_int_file(&ids, &uids, 500),
            )
        })
        .collect();
    write_dir(dir, &files);
}

/// The same rows, every file spanning the whole range.
fn shuffled_table(dir: &Path) {
    let files: Vec<GenFile> = (0..4i64)
        .map(|f| {
            let ids: Vec<i64> = (0..4000).map(|r| r * 4 + f).collect();
            // Rows in an order unrelated to either column.
            let mut rows: Vec<(i64, i64)> = ids.iter().map(|i| (uid(i * 31 + 7), *i)).collect();
            rows.sort();
            let ids: Vec<i64> = rows.iter().map(|r| r.1).collect();
            let uids: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
            GenFile::new(
                &format!("part-{f}.parquet"),
                parquet_gen::two_int_file(&ids, &uids, 500),
            )
        })
        .collect();
    write_dir(dir, &files);
}

#[tokio::test]
async fn a_table_sorted_by_its_key_is_not_out_of_order() {
    let d = tempfile::tempdir().unwrap();
    sorted_table(d.path());
    let s = snap(d.path(), &[]).await;
    assert!(r3(&s).is_none(), "{:?}", s.assessment.findings);
    let keys = &s.assessment.keys;
    // Written by `id`: the first candidate, not a key (7.0) — nobody said
    // queries filter on it.
    assert!(keys.is_empty());
    let layout = keys.layout.as_ref().unwrap();
    assert_eq!(
        (layout.path.as_str(), layout.source),
        ("id", KeySource::Inferred)
    );
    assert_eq!(keys.candidates[0], "id");
    assert!(r3(&snap(d.path(), &["id"]).await).is_none());
    // `uid` is as random as can be, and does not matter.
    let uid_col = s
        .assessment
        .columns
        .iter()
        .find(|c| c.path == "uid")
        .unwrap();
    assert!(uid_col.overlap.ebsf.unwrap() > 0.9);
    assert!(
        corecut_core::scope::dirty_files(&s.dataset, &s.assessment)
            .values()
            .all(|r| !r.contains(&corecut_core::scope::DirtyReason::Overlap))
    );
}

#[tokio::test]
async fn without_a_known_key_r3_names_candidates() {
    let d = tempfile::tempdir().unwrap();
    shuffled_table(d.path());
    let s = snap(d.path(), &[]).await;
    assert!(r3(&s).is_none());
    assert!(s.assessment.keys.is_empty());
    assert!(!s.assessment.keys.candidates.is_empty());

    // Declared: out of order, and small enough to stay Low.
    let s = snap(d.path(), &["id"]).await;
    let f = r3(&s).expect("R3 on the declared key");
    assert_eq!(f.severity, Severity::Low);
    assert!(f.ratio > 0.5, "{}", f.ratio);
    assert_eq!(s.assessment.keys.keys[0].source, KeySource::Declared);

    // A name that matches nothing is reported, not guessed.
    let s = snap(d.path(), &["nope"]).await;
    assert_eq!(s.assessment.keys.unknown, vec!["nope".to_string()]);
}

/// Each file sorted inside (its row groups apart) but spanning the whole
/// range: zone maps prune row groups, yet every query opens every file.
#[tokio::test]
async fn files_that_overlap_are_out_of_order_even_when_row_groups_are_not() {
    let d = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..8i64)
        .map(|f| {
            let ids: Vec<i64> = (0..2000).map(|r| r * 8 + f).collect();
            let uids: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
            GenFile::new(
                &format!("part-{f}.parquet"),
                parquet_gen::two_int_file(&ids, &uids, 100),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["id"]).await;
    let col = s
        .assessment
        .columns
        .iter()
        .find(|c| c.path == "id")
        .unwrap();
    let files = col.files.as_ref().unwrap();
    assert!(files.ebsf.unwrap() > 0.9, "{files:?}");
    let f = r3(&s).expect("R3 from file overlap");
    assert!(f.detail[0]["file_ebsf"].is_string());
    // Every file is opened, but a lookup reads one row group of each: the
    // finding is what is read in excess (row groups) plus what opening the
    // files costs (their footers), not every byte of every file.
    let rg = col.overlap.ebsf.unwrap();
    assert!(rg < 0.2, "{rg}");
    assert!(f.ratio < 0.5, "ratio {} for row-group EBSF {rg}", f.ratio);
}

#[tokio::test]
async fn severity_is_capped_by_size() {
    assert_eq!(Severity::cap_for_bytes(891), Severity::Low);
    assert_eq!(Severity::cap_for_bytes(5 << 30), Severity::Medium);
    assert_eq!(Severity::cap_for_bytes(50 << 30), Severity::High);
    assert_eq!(Severity::cap_for_bytes(500 << 30), Severity::Critical);
    assert_eq!(Severity::cap_for_files(239), Severity::Low);
    assert_eq!(Severity::cap_for_files(20_000), Severity::High);
}

/// Archives made with 2.x rules are judged again when opened.
#[tokio::test]
async fn old_assessments_are_made_again() {
    let d = tempfile::tempdir().unwrap();
    sorted_table(d.path());
    let mut s = snap(d.path(), &[]).await;
    s.assessment.rules_version = 0;
    s.assessment.keys = Default::default();
    let out = tempfile::tempdir().unwrap();
    let path = out.path().join("old.corecut");
    let bytes = corecut_core::archive::write(&s, None).unwrap();
    std::fs::write(&path, bytes).unwrap();
    let a = corecut_core::archive::open(&path, corecut_core::archive::DEFAULT_MEM_BUDGET).unwrap();
    assert_eq!(
        a.snapshot.assessment.rules_version,
        corecut_core::rules::RULES_VERSION
    );
    assert_eq!(
        a.snapshot.assessment.keys.layout.as_ref().unwrap().path,
        "id"
    );
    let p = corecut_core::archive::peek(&path).unwrap();
    assert_eq!(p.health_score, a.snapshot.assessment.health_score);
}

/// A compaction that packs by another column (Spark's bin packing, say)
/// makes the layout follow that column. `diff` judges the after snapshot
/// on the before snapshot's keys, so the lost time order shows.
#[tokio::test]
async fn diff_judges_both_sides_on_the_same_keys() {
    let (bd, ad) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    sorted_table(bd.path());
    // After: the same rows, sorted by `uid` instead.
    let mut rows: Vec<(i64, i64)> = (0..16_000).map(|i| (uid(i), i)).collect();
    rows.sort();
    let files: Vec<GenFile> = rows
        .chunks(4000)
        .enumerate()
        .map(|(f, ch)| {
            let ids: Vec<i64> = ch.iter().map(|r| r.1).collect();
            let uids: Vec<i64> = ch.iter().map(|r| r.0).collect();
            GenFile::new(
                &format!("part-{f}.parquet"),
                parquet_gen::two_int_file(&ids, &uids, 500),
            )
        })
        .collect();
    write_dir(ad.path(), &files);
    let b = snap(bd.path(), &["id"]).await;
    let a = snap(ad.path(), &[]).await;
    let arc = |s: &Snapshot| {
        corecut_core::archive::read(bytes::Bytes::from(
            corecut_core::archive::write(s, None).unwrap(),
        ))
        .unwrap()
    };
    let d = report::diff(&arc(&b), &arc(&a));
    assert!(d.introduced.contains(&RuleId::R3), "{d:?}");
    assert!(d.delta.health_score < 0, "{:?}", d.delta);
    assert!(d.warnings.iter().any(|w| w.code == "W_DIFF_KEYS_ALIGNED"));
    // With no key declared the score stays, and the lost order is a warning.
    let b = snap(bd.path(), &[]).await;
    assert_eq!(b.assessment.keys.layout.as_ref().unwrap().path, "id");
    let d = report::diff(&arc(&b), &arc(&a));
    assert!(!d.introduced.contains(&RuleId::R3), "{d:?}");
    assert!(
        d.warnings
            .iter()
            .any(|w| w.code == "W_DIFF_ORDER_CHANGED" && w.message.contains("`id`")),
        "{:?}",
        d.warnings
    );
}

/// A declared key of a handful of values cannot be judged for order: the
/// assessment names it instead of staying silent.
#[tokio::test]
async fn a_key_of_a_handful_of_values_is_named_as_unjudged() {
    let d = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..6i64)
        .map(|f| {
            let v: Vec<i64> = (0..2000).map(|r| r * 6 + f).collect();
            GenFile::new(&format!("p{f}.parquet"), parquet_gen::int_file(&v, 4, 250))
        })
        .collect();
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["tag"]).await;
    assert_eq!(s.assessment.keys.unjudged, vec!["tag".to_string()]);
    assert!(r3(&s).is_none());
}

/// Small files count where compaction can merge them: partitions of one
/// file each have nothing to merge and stay out of R4's bytes.
#[tokio::test]
async fn small_files_count_only_where_they_can_merge() {
    let d = tempfile::tempdir().unwrap();
    let mut files: Vec<GenFile> = (0..20i64)
        .map(|p| {
            let v: Vec<i64> = (p * 2000..(p + 1) * 2000).collect();
            GenFile::new(
                &format!("dt={p:02}/part-0.parquet"),
                parquet_gen::int_file(&v, 4, 2000),
            )
        })
        .collect();
    for k in 0..200i64 {
        let v: Vec<i64> = (k * 10..k * 10 + 10).collect();
        files.push(GenFile::new(
            &format!("dt=hot/part-{k:03}.parquet"),
            parquet_gen::int_file(&v, 4, 10),
        ));
    }
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["id"]).await;
    let r4 = s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == RuleId::R4)
        .expect("R4 on the hot partition");
    let hot: u64 = s
        .dataset
        .files
        .iter()
        .filter(|f| f.path.starts_with("dt=hot/"))
        .map(|f| f.size_bytes)
        .sum();
    assert_eq!(r4.affected_bytes, hot);
    assert_eq!(r4.file_count, 200);
}
