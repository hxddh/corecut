//! The table's queries through the bridge: what each reads now, what a plan
//! would make of it, the proof after a rewrite, and what never leaves the
//! machine.

use crate::support;

use std::collections::BTreeMap;

use corecut_core::document::DocFormat;
use corecut_core::sim::SimPlan;
use corecut_gui::bridge::{AppBridge, Outcome, ScanRequest};
use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};
use support::{shuffled, sorted, wait};

fn scanned(dir: &std::path::Path) -> AppBridge {
    let b = AppBridge::new();
    assert_eq!(
        wait(b.scan(dir.display().to_string(), ScanRequest::default())),
        Outcome::Applied
    );
    b
}

#[test]
fn queries_plan_and_proof() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 1000, 1000);
    let b = scanned(&data);
    // A guess from the layout is a candidate, not a column to open on.
    assert_eq!(b.state().column, None);

    let text = "id = 7777\n\nnope = 1\nid >";
    assert_eq!(wait(b.set_queries(text.into(), vec![])), Outcome::Applied);
    let lines = b.query_lines();
    assert_eq!(
        lines.iter().map(|l| l.line).collect::<Vec<_>>(),
        [1, 3, 4],
        "blank lines are not queries"
    );
    let reads = lines[0].view.as_ref().unwrap().reads.as_ref().unwrap();
    assert_eq!(reads.bytes, reads.total_bytes, "every file covers the id");
    assert_eq!(reads.unpruned, ["id"]);
    assert!(lines[1].error.as_ref().unwrap().contains("nope"));
    assert!(lines[2].error.is_some());
    // The column the queries filter on is a key, and the one to look at.
    assert_eq!(b.state().column.as_deref(), Some("id"));
    let keys = b.current().unwrap().snapshot.assessment.config.keys.clone();
    assert_eq!(keys, ["id"]);

    // Scanned again without naming keys: judged the same at once, and the
    // query's column is still the query's, not a declared key.
    assert_eq!(
        wait(b.rescan(ScanRequest::default()).unwrap()),
        Outcome::Applied
    );
    let keys = b.current().unwrap().snapshot.assessment.config.keys.clone();
    assert_eq!(keys, ["id"]);
    assert_eq!(b.state().queries, text);
    assert!(b.state().scan_options.keys.is_empty());

    // One payback: what is rewritten over what one round saves.
    let plan = SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let e = b.plan_effect(Some(plan.clone())).unwrap();
    assert_eq!(e.queries.len(), 1, "only the query that can be judged");
    match e.payback_queries {
        Some(n) => assert_eq!(n, e.rewrite_bytes.div_ceil(e.saved_bytes)),
        None => assert_eq!(e.saved_bytes, 0),
    }

    // Rewritten sorted, scanned again: the proof.
    b.set_plan(plan).unwrap();
    std::fs::remove_dir_all(&data).unwrap();
    sorted(&data);
    assert_eq!(
        wait(b.rescan_and_diff(b.state().scan_options.clone()).unwrap()),
        Outcome::Applied
    );
    let p = b.proof(true).unwrap().expect("a proof");
    assert_eq!(p.queries.len(), 1);
    let q = &p.queries[0];
    assert_eq!(q.text, "id = 7777", "the screen shows the query as typed");
    assert!(q.after_bytes.unwrap() < q.before_bytes.unwrap());

    // The document leaves the machine: no value, and the words asked for.
    let labels = BTreeMap::from([
        ("proof.title".to_string(), "改写证明".to_string()),
        (
            "integrity.rows_differ".to_string(),
            "行数不一致".to_string(),
        ),
    ]);
    for f in [DocFormat::Html, DocFormat::Markdown] {
        let doc = b.proof_doc(f, &labels).unwrap();
        assert!(!doc.contains("7777"), "{doc}");
        assert!(doc.contains("id = ?"), "{doc}");
        assert!(doc.contains("改写证明"), "{doc}");
    }

    // Another table: the queries do not follow it there.
    let other = t.path().join("other");
    shuffled(&other, 100, 100);
    assert_eq!(
        wait(b.scan(other.display().to_string(), ScanRequest::default())),
        Outcome::Applied
    );
    assert_eq!(b.state().queries, "");
}

/// A key that is half the table: what sorting makes of it is not guessed,
/// and a sample gives the number.
#[test]
fn a_wide_key_gets_its_number_from_a_sample() {
    let t = tempfile::tempdir().unwrap();
    let ids: Vec<i64> = (0..80_000).map(|r| (r * 7919) % 80_000).collect();
    let file = parquet_gen::two_int_file(&ids, &ids, 10_000);
    write_dir(t.path(), &[GenFile::new("a.parquet", file)]);
    let b = scanned(t.path());
    assert_eq!(
        wait(b.set_queries("id = 7".into(), vec![])),
        Outcome::Applied
    );
    b.set_plan(SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    })
    .unwrap();
    let e = b.plan_effect(None).unwrap();
    assert_eq!((e.known, e.payback_queries), (0, None));
    assert_eq!(e.queries[0].reason_code.as_deref(), Some("wide_key"));
    assert_eq!(wait(b.sample(64).unwrap()), Outcome::Applied);
    assert_eq!(b.plan_effect(None).unwrap().known, 1);
}

/// A row check that fails says so in the words the caller sent.
#[test]
fn a_proof_document_translates_its_row_check() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    let file = |n: i64| {
        [GenFile::new(
            "a.parquet",
            parquet_gen::int_file(&(0..n).collect::<Vec<_>>(), 4, 100),
        )]
    };
    write_dir(&data, &file(1000));
    let b = scanned(&data);
    write_dir(&data, &file(900));
    assert_eq!(
        wait(b.rescan_and_diff(b.state().scan_options.clone()).unwrap()),
        Outcome::Applied
    );
    assert_eq!(
        b.proof(false).unwrap().unwrap().integrity.rows_match,
        Some(false)
    );
    let labels = BTreeMap::from([(
        "integrity.rows_differ".to_string(),
        "行数不一致".to_string(),
    )]);
    let doc = b.proof_doc(DocFormat::Markdown, &labels).unwrap();
    assert!(doc.contains("行数不一致"), "{doc}");
}

/// An index's coverage is of rows: one fragment of many can hold most.
#[test]
fn index_coverage_counts_rows() {
    let t = tempfile::tempdir().unwrap();
    let dir = t.path().join("lance");
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(&dir, &files);
    let b = scanned(&dir);
    let snap = &b.current().unwrap().snapshot;
    let live: u64 = snap
        .dataset
        .fragments
        .iter()
        .map(|f| f.row_count - f.deleted_rows)
        .sum();
    let v = serde_json::to_value(b.matrix()).unwrap();
    let rows = v["indices"].as_array().unwrap();
    assert!(!rows.is_empty());
    for i in rows {
        let (c, u) = (&i["covered_rows"], &i["uncovered_rows"]);
        assert_eq!(c.as_u64().unwrap() + u.as_u64().unwrap(), live, "{i}");
        assert!(i["vector"].is_boolean(), "{i}");
    }
}

/// Reads the Lance script measured replace the model's, once they belong to
/// a comparison; a file of something else is refused.
#[test]
fn measured_reads_are_used_or_refused() {
    let t = tempfile::tempdir().unwrap();
    let dir = t.path().join("lance");
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(&dir, &files);
    let b = scanned(&dir);
    assert_eq!(
        wait(b.rescan_and_diff(b.state().scan_options.clone()).unwrap()),
        Outcome::Applied
    );
    let bad = t.path().join("bad.json");
    std::fs::write(&bad, "{}").unwrap();
    assert!(b.set_measured(Some(bad)).is_err());
    assert_eq!(b.state().measured, None);

    let good = t.path().join("m.json");
    std::fs::write(
        &good,
        r#"{"schema": "corecut.lance-measured/v1", "queries": [{"text": "id = 7",
            "before": {"bytes_read": 40000, "iops": 9}, "after": {"bytes_read": 100, "iops": 3}}]}"#,
    )
    .unwrap();
    b.set_measured(Some(good)).unwrap();
    let q = b.proof(true).unwrap().unwrap().queries.remove(0);
    assert!(q.measured);
    assert_eq!((q.before_bytes, q.after_bytes), (Some(40000), Some(100)));
    b.set_measured(None).unwrap();
    assert_eq!(b.state().measured, None);
}
