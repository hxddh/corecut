//! 7.0 proof: a rewrite held against its prediction, and the table against
//! itself.

use crate::common;

use std::collections::BTreeMap;
use std::path::Path;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::document::{DocFormat, render_proof_at};
use corecut_core::prove::{LanceMeasured, Proof, Verdict, prove};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::SimPlan;
use corecut_core::workload::Query;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

const ROWS: i64 = 400_000;

async fn snap(dir: &Path) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, &RuleConfig::default(), None)
}

/// `ids` in 8 files of one row group each.
fn files_of(dir: &Path, ids: &[i64], file: impl Fn(&[i64]) -> Vec<u8>) {
    let files: Vec<GenFile> = ids
        .chunks(ids.len().div_ceil(8))
        .enumerate()
        .map(|(i, c)| GenFile::new(&format!("{i}.parquet"), file(c)))
        .collect();
    write_dir(dir, &files);
}

/// Nothing but keys: half the table is `id`.
fn table(dir: &Path, ids: &[i64]) {
    files_of(dir, ids, |c| parquet_gen::two_int_file(c, c, c.len()));
}

/// The key beside a payload.
fn keyed(dir: &Path, ids: &[i64]) {
    files_of(dir, ids, |c| parquet_gen::keyed_file(c, c, c.len()));
}

fn shuffled() -> Vec<i64> {
    (0..ROWS).map(|r| (r * 7919) % ROWS).collect()
}

fn plan(s: &Snapshot) -> SimPlan {
    SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: (s.assessment.totals.active_data_bytes >> 20)
            .div_ceil(4)
            .max(1),
        ..SimPlan::default()
    }
}

fn q(s: &str) -> Query {
    Query::parse(s).unwrap()
}

fn verdicts(p: &Proof) -> Vec<Verdict> {
    p.queries.iter().map(|q| q.verdict).collect()
}

#[tokio::test]
async fn a_sorted_rewrite_delivers_and_a_no_op_does_not() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    keyed(&b, &shuffled());
    keyed(&a, &(0..ROWS).collect::<Vec<_>>());
    let (sb, sa) = (snap(&b).await, snap(&a).await);
    let queries = [q("id = 123456"), q("id >= 0")];
    let pl = plan(&sb);

    let p = prove(&sb, &sa, &queries, Some(&pl), None, false).unwrap();
    assert_eq!(verdicts(&p), [Verdict::Delivered, Verdict::Unchanged]);
    assert_eq!((p.passed, p.prediction_ok), (true, Some(true)));
    assert_eq!(p.integrity.rows_match, Some(true));
    assert!(p.queries[0].times_less.unwrap() > 6.0, "{p:?}");
    assert!(p.basis_notes.iter().any(|n| n.code == "location"));
    // Values stay out of everything that leaves.
    assert!(!serde_json::to_string(&p).unwrap().contains("123456"));

    // Whoever "ran" it did nothing.
    let p = prove(&sb, &sb, &queries, Some(&pl), None, false).unwrap();
    assert_eq!(verdicts(&p), [Verdict::NotDelivered, Verdict::Unchanged]);
    assert_eq!((p.passed, p.prediction_ok), (false, Some(false)));

    // Backwards, without a plan: more, and that is no pass.
    let p = prove(&sa, &sb, &queries, None, None, true).unwrap();
    assert_eq!(verdicts(&p), [Verdict::More, Verdict::Unchanged]);
    assert!(!p.passed && p.prediction_ok.is_none());
    assert_eq!(p.queries[0].text, "id = 123456");
    let p = prove(&sb, &sa, &queries, None, None, false).unwrap();
    assert_eq!(verdicts(&p), [Verdict::Less, Verdict::Unchanged]);
}

/// Sorted ids compress better: on a table of ids even a full scan reads
/// less, and how much a lookup would was not predicted.
#[tokio::test]
async fn a_table_of_keys_reads_less_without_a_prediction() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    table(&b, &shuffled());
    table(&a, &(0..ROWS).collect::<Vec<_>>());
    let (sb, sa) = (snap(&b).await, snap(&a).await);
    let queries = [q("id = 123456"), q("id >= 0")];
    let p = prove(&sb, &sa, &queries, Some(&plan(&sb)), None, false).unwrap();
    assert_eq!(verdicts(&p), [Verdict::Less, Verdict::Less]);
    assert_eq!((p.passed, p.queries[0].predicted_bytes), (true, None));
    let back = prove(&sa, &sb, &queries, None, None, false).unwrap();
    assert_eq!(verdicts(&back), [Verdict::More, Verdict::More]);
}

#[tokio::test]
async fn lost_rows_and_columns_are_findings() {
    let t = tempfile::tempdir().unwrap();
    let (b, a, c) = (t.path().join("b"), t.path().join("a"), t.path().join("c"));
    table(&b, &shuffled());
    table(&a, &(1..ROWS).collect::<Vec<_>>());
    let (sb, sa) = (snap(&b).await, snap(&a).await);
    let p = prove(&sb, &sa, &[q("id = 5")], None, None, false).unwrap();
    assert_eq!(p.integrity.rows_match, Some(false));
    assert!(
        p.integrity
            .note
            .as_ref()
            .unwrap()
            .contains("another writer")
    );
    assert!(!p.passed);

    write_dir(
        &c,
        &[GenFile::new(
            "0.parquet",
            parquet_gen::int_file(&(0..ROWS).collect::<Vec<_>>(), 4, 50_000),
        )],
    );
    let sc = snap(&c).await;
    let p = prove(&sb, &sc, &[q("uid = 5")], None, None, false).unwrap();
    assert_eq!(p.integrity.columns_missing, ["uid"]);
    // The query's own column is gone: no number after, and a reason.
    assert_eq!(verdicts(&p), [Verdict::Unknown]);
    assert!(p.queries[0].reason.is_some());
    assert!(!p.passed);
    assert!(prove(&sb, &sc, &[], None, None, false).is_err());
    assert!(prove(&sb, &sc, &[q("nope = 1")], None, None, false).is_err());
}

#[tokio::test]
async fn measured_numbers_win_over_replayed_ones() {
    let t = tempfile::tempdir().unwrap();
    table(t.path(), &shuffled());
    let s = snap(t.path()).await;
    let id = &s.dataset.meta.dataset_id;
    let file = |id: &str| {
        serde_json::json!({
            "schema": "corecut.lance-measured/v1",
            "dataset_id": id,
            "queries": [{"text": "`id` = 42", "before": {"bytes_read": 9_000_000, "iops": 9},
                         "after": {"bytes_read": 9000, "iops": 3}}],
            "rows_before": 10, "rows_after": 10
        })
        .to_string()
    };
    let m = LanceMeasured::parse(&file(id)).unwrap();
    let p = prove(&s, &s, &[q("id = 42"), q("id = 43")], None, Some(&m), false).unwrap();
    assert_eq!(p.queries[0].after_bytes, Some(9000));
    assert_eq!(p.queries[0].after_requests, Some(3));
    assert!(p.queries[0].measured && !p.queries[1].measured);
    assert_eq!(p.queries[0].verdict, Verdict::Less);
    assert_eq!(p.integrity.rows_after, Some(10));
    let other = LanceMeasured::parse(&file("another")).unwrap();
    assert!(prove(&s, &s, &[q("id = 42")], None, Some(&other), false).is_err());
    let e = LanceMeasured::parse("{\"schema\": \"x\", \"queries\": [\"secret\"]}").unwrap_err();
    assert!(!e.to_string().contains("secret"), "{e}");
}

#[tokio::test]
async fn the_proof_is_one_page_without_scripts() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    keyed(&b, &shuffled());
    keyed(&a, &(0..ROWS).collect::<Vec<_>>());
    let (sb, sa) = (snap(&b).await, snap(&a).await);
    let p = prove(&sb, &sa, &[q("id = 123456")], Some(&plan(&sb)), None, false).unwrap();
    let none = BTreeMap::new();
    let html = render_proof_at(&p, &none, DocFormat::Html, 0);
    assert!(html.starts_with("<!doctype html>"));
    for bad in ["<script", "http://", "https://", "123456"] {
        assert!(!html.contains(bad), "{bad}");
    }
    for want in [
        "class=\"hollow\"",
        "× less",
        "Delivered",
        "not time",
        "id = ?",
    ] {
        assert!(html.contains(want), "{want}");
    }
    let md = render_proof_at(&p, &none, DocFormat::Markdown, 0);
    assert!(md.contains("| id = ? |"), "{md}");
    // Labels translate it, basis notes included.
    let zh = BTreeMap::from([
        ("proof.title".to_string(), "改写证明".to_string()),
        ("proof.note.bytes".to_string(), "这里衡量字节数".to_string()),
    ]);
    let md = render_proof_at(&p, &zh, DocFormat::Markdown, 0);
    assert!(md.contains("改写证明") && md.contains("这里衡量字节数"));
}

#[tokio::test]
async fn narrow_select_scales_verdict_by_selected_columns() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    keyed(&b, &shuffled());
    keyed(&a, &(0..ROWS).collect::<Vec<_>>());
    let (mut sb, mut sa) = (snap(&b).await, snap(&a).await);
    // Inflate the table's total active_data_bytes 2000x (e.g. a huge unselected
    // payload column) so `id` is < 0.05% of the full table.
    let huge = sb.assessment.totals.active_data_bytes * 2000;
    sb.assessment.totals.active_data_bytes = huge;
    sa.assessment.totals.active_data_bytes = huge;
    let queries = [q("SELECT id WHERE id = 123456")];
    let p = prove(&sb, &sa, &queries, None, None, false).unwrap();
    assert_eq!(
        verdicts(&p),
        [Verdict::Less],
        "8x speedup on narrow SELECT must not be hidden by unselected table bytes: {p:?}"
    );
    let back = prove(&sa, &sb, &queries, None, None, false).unwrap();
    assert_eq!(
        verdicts(&back),
        [Verdict::More],
        "8x regression on narrow SELECT must not be hidden by unselected table bytes: {back:?}"
    );
    assert!(!back.passed);
}
