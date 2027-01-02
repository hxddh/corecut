//! Overlap metrics on columns whose sort keys share long byte prefixes:
//! decimals (16 value bytes), timestamp-like strings and decimal scales
//! that differ between files; decimals on both sides of zero and strings
//! with an outlier bound.

use crate::common;

use std::path::Path;
use std::sync::Arc;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::metrics;
use corecut_core::model::ChunkRow;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

const GROUPS: i128 = 16;
const ROWS: i128 = 100;

async fn snapshot_of(dir: &Path) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    // Every column is a query key: these tests are about the axis.
    let cfg = RuleConfig {
        keys: out.dataset.fields.iter().map(|f| f.path.clone()).collect(),
        ..RuleConfig::default()
    };
    report::snapshot(out.dataset, &cfg, None)
}

fn column<'a>(s: &'a Snapshot, name: &str) -> (Option<f64>, usize, Vec<&'a ChunkRow>) {
    let ds = &s.dataset;
    let id = ds.field_by_name(name).expect("field").field_id;
    let c = s
        .assessment
        .columns
        .iter()
        .find(|c| c.field_id == id)
        .expect("column stats");
    let chunks = ds.chunks.iter().filter(|c| c.field_id == id).collect();
    (c.overlap.ebsf, c.overlap.distinct_endpoints, chunks)
}

fn r3_fires(s: &Snapshot) -> bool {
    s.assessment.findings.iter().any(|f| f.rule == RuleId::R3)
}

/// Value of row `j` in row group `g`: sorted (each group its own range) or
/// interleaved (every group spans the whole range).
fn value(g: i128, j: i128, sorted: bool) -> i128 {
    if sorted { g * ROWS + j } else { j * GROUPS + g }
}

fn values(sorted: bool) -> Vec<i128> {
    (0..GROUPS)
        .flat_map(|g| (0..ROWS).map(move |j| value(g, j, sorted)))
        .collect()
}

async fn decimal_case(sorted: bool) -> Snapshot {
    let d = tempfile::tempdir().unwrap();
    // Unscaled 1_000_000.00 + i: every key shares its leading value bytes.
    let v: Vec<i128> = values(sorted).iter().map(|x| 100_000_000 + x).collect();
    write_dir(
        d.path(),
        &[GenFile::new(
            "d.parquet",
            parquet_gen::decimal_file("amount", &v, 18, 2, ROWS as usize),
        )],
    );
    snapshot_of(d.path()).await
}

async fn string_case(sorted: bool) -> Snapshot {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<String> = values(sorted)
        .iter()
        .map(|x| {
            format!(
                "2026-12-01T{:02}:{:02}:{:02}Z",
                x / 3600,
                x / 60 % 60,
                x % 60
            )
        })
        .collect();
    let a = Arc::new(arrow_array::StringArray::from(v));
    write_dir(
        d.path(),
        &[GenFile::new(
            "s.parquet",
            parquet_gen::column_file("ts", a, ROWS as usize),
        )],
    );
    snapshot_of(d.path()).await
}

fn assert_sorted(s: &Snapshot, name: &str) {
    let (ebsf, ends, chunks) = column(s, name);
    let ebsf = ebsf.unwrap();
    assert!((ebsf - 1.0 / GROUPS as f64).abs() < 0.01, "{name}: {ebsf}");
    assert_eq!(ends, 2 * GROUPS as usize, "{name}");
    let sky = metrics::skyline(&chunks, 64);
    assert!(!sky.degenerate, "{name}");
    assert!(sky.buckets.iter().all(|b| *b <= 1.0 + 1e-6), "{name}");
    assert!(!r3_fires(s), "{name}: R3 on sorted data");
}

fn assert_shuffled(s: &Snapshot, name: &str) {
    let (ebsf, ends, chunks) = column(s, name);
    let ebsf = ebsf.unwrap();
    assert!(ebsf > 0.9, "{name}: {ebsf}");
    assert!(ends > 1, "{name}");
    assert!(!metrics::skyline(&chunks, 64).degenerate, "{name}");
    let r3 = s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == RuleId::R3)
        .unwrap_or_else(|| panic!("{name}: R3 missed"));
    assert_eq!(
        r3.field_ids,
        vec![s.dataset.field_by_name(name).unwrap().field_id]
    );
}

#[tokio::test]
async fn sorted_and_shuffled_decimals() {
    assert_sorted(&decimal_case(true).await, "amount");
    assert_shuffled(&decimal_case(false).await, "amount");
}

#[tokio::test]
async fn sorted_and_shuffled_prefixed_strings() {
    assert_sorted(&string_case(true).await, "ts");
    assert_shuffled(&string_case(false).await, "ts");
}

#[tokio::test]
async fn decimal_scales_align_across_files() {
    // a: 0.000‥0.799 at scale 3; b: 1.00‥8.99 at scale 2. Compared as raw
    // unscaled values the files would overlap; by value they are disjoint.
    let d = tempfile::tempdir().unwrap();
    let a: Vec<i128> = (0..800).collect();
    let b: Vec<i128> = (100..900).collect();
    write_dir(
        d.path(),
        &[
            GenFile::new("a.parquet", parquet_gen::decimal_file("x", &a, 18, 3, 100)),
            GenFile::new("b.parquet", parquet_gen::decimal_file("x", &b, 18, 2, 100)),
        ],
    );
    let s = snapshot_of(d.path()).await;
    let (ebsf, _, chunks) = column(&s, "x");
    let ebsf = ebsf.unwrap();
    assert!((ebsf - 1.0 / 16.0).abs() < 0.01, "{ebsf}");
    let mut keys: Vec<_> = chunks
        .iter()
        .map(|c| c.min_sort_key.clone().unwrap())
        .collect();
    let n = keys.len();
    keys.dedup();
    assert_eq!(keys.len(), n);
    assert!(!r3_fires(&s));
}

async fn signed_decimal_case(sorted: bool) -> Snapshot {
    let d = tempfile::tempdir().unwrap();
    // -8.00 ‥ 7.99: negative and positive keys differ in their first byte.
    let v: Vec<i128> = values(sorted).iter().map(|x| x - 800).collect();
    write_dir(
        d.path(),
        &[GenFile::new(
            "d.parquet",
            parquet_gen::decimal_file("amount", &v, 18, 2, ROWS as usize),
        )],
    );
    snapshot_of(d.path()).await
}

#[tokio::test]
async fn decimals_across_zero() {
    assert_sorted(&signed_decimal_case(true).await, "amount");
    assert_shuffled(&signed_decimal_case(false).await, "amount");
}

/// Row group 0 holds empty strings; groups 1‥15 hold long URLs.
async fn outlier_string_case(sorted: bool) -> Snapshot {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<String> = (0..GROUPS)
        .flat_map(|g| {
            (0..ROWS).map(move |j| {
                if g == 0 {
                    String::new()
                } else {
                    let x = if sorted { g * ROWS + j } else { j * GROUPS + g };
                    format!("https://cdn.example.com/i/{x:06}")
                }
            })
        })
        .collect();
    let a = Arc::new(arrow_array::StringArray::from(v));
    write_dir(
        d.path(),
        &[GenFile::new(
            "u.parquet",
            parquet_gen::column_file("url", a, ROWS as usize),
        )],
    );
    snapshot_of(d.path()).await
}

#[tokio::test]
async fn an_empty_string_does_not_collapse_long_urls() {
    // Sorted: 16 disjoint row groups, one of them a point at "".
    let s = outlier_string_case(true).await;
    let (ebsf, ends, _) = column(&s, "url");
    let ebsf = ebsf.unwrap();
    assert!((ebsf - 1.0 / GROUPS as f64).abs() < 0.01, "{ebsf}");
    assert_eq!(ends, 1 + 2 * (GROUPS as usize - 1));
    assert!(!r3_fires(&s), "R3 on sorted URLs");

    // Shuffled: the 15 URL groups span the same range.
    let s = outlier_string_case(false).await;
    let (ebsf, ends, _) = column(&s, "url");
    let ebsf = ebsf.unwrap();
    assert!(ebsf > 0.8, "{ebsf}");
    assert!(ends > 2, "{ends}");
    assert!(r3_fires(&s), "R3 missed on shuffled URLs");
}

#[test]
fn byte_gaps_are_measured_after_the_shared_prefix() {
    use corecut_core::keycodec::bytes_key;
    let k = |s: &str| bytes_key(s.as_bytes(), false);
    let near = metrics::byte_gap(&k("https://a/0001"), &k("https://a/0002"));
    let far = metrics::byte_gap(&k(""), &k("https://a/0001"));
    assert!(near > 0.0 && far > near * 1e20, "{near} {far}");
    // A trailing zero byte still separates two keys.
    assert!(metrics::byte_gap(&k("a"), &k("a\0")) > 0.0);
}
