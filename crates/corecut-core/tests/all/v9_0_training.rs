//! 9.0: what a training batch reads, on Lance and on Parquet; whether that is
//! what its rows hold; and what would change it.

use crate::common;

use std::io::{Read, Write};

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::probe::{ProbeCx, RangeReader};
use corecut_core::prove::prove;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{SimPlan, project, shuffle};
use corecut_core::workload::{
    BatchChange, BatchVerdict, Query, QueryView, ReadsBasis, reads, view,
};
use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};

async fn scanned(files: &[GenFile]) -> Snapshot {
    let t = tempfile::tempdir().unwrap();
    write_dir(t.path(), files);
    let out = scan_local(t.path(), &ScanOptions::default()).await.0;
    report::snapshot(out.dataset, &RuleConfig::default(), None)
}

/// 20,000 values of 4 KiB that do not compress, `group` to a row group.
async fn images(group: usize) -> Snapshot {
    let f = |n: usize| {
        let rows = parquet_gen::blobs_file(10_000, 4096, group);
        GenFile::new(&format!("{n}.parquet"), rows)
    };
    scanned(&[f(0), f(1)]).await
}

fn q(text: &str) -> Query {
    Query::parse(text).unwrap()
}

fn seen(s: &Snapshot, text: &str) -> QueryView {
    view(s, &[q(text)], None, true).unwrap().remove(0)
}

fn copy() -> SimPlan {
    SimPlan {
        shuffle: true,
        ..SimPlan::default()
    }
}

#[test]
fn a_batch_says_how_many_rows_lie_side_by_side() {
    for (from, to) in [
        ("take(256, 1)", "take(256)"),
        ("TAKE( 256 ,16 )", "take(256, 16)"),
        ("SELECT a WHERE take(8, 8)", "SELECT a WHERE take(8, 8)"),
    ] {
        assert_eq!(q(from).text(true), to);
        assert_eq!(q(to), q(from));
    }
    for bad in [
        "take(8, 0)",
        "take(8, 9)",
        "take(8, x)",
        "take(8, 2, 2)",
        "take(8,)",
    ] {
        assert!(Query::parse(bad).is_err(), "{bad}");
    }
}

/// A Parquet reader decodes whole row groups: a batch of scattered rows
/// reads far more than it holds, and the ways out say how much each saves.
#[tokio::test]
async fn a_parquet_batch_reads_whole_row_groups() {
    let s = images(1_000).await;
    let v = seen(&s, "take(256)");
    let r = v.reads.unwrap();
    assert_eq!(r.basis, ReadsBasis::Batches);
    assert!(r.bytes > r.total_bytes / 10 * 9, "{r:?}");
    let needed = r.needed_bytes.unwrap();
    assert!((1 << 20..3 << 19).contains(&needed), "{needed}");
    let b = v.batch.unwrap();
    assert_eq!(b.verdict, BatchVerdict::Bytes);
    let of = |c| b.options.iter().find(|o| o.change == c);
    let (blocks, copied) = (
        of(BatchChange::Blocks).unwrap(),
        of(BatchChange::Copy).unwrap(),
    );
    // Longer runs need no rewrite, so they come first; the copy reads least.
    assert_eq!(b.options[0].change, BatchChange::Blocks);
    assert!(copied.bytes < blocks.bytes && blocks.bytes < r.bytes);
    assert!(copied.bytes < needed * 2, "{copied:?}");
    // The numbers an option gives are the ones its own query has.
    assert_eq!(seen(&s, &blocks.text).reads.unwrap().bytes, blocks.bytes);
    // One column: nothing to leave out.
    assert!(of(BatchChange::Columns).is_none());
}

/// The copy, planned, scripted and proved.
#[tokio::test]
async fn a_shuffled_copy_is_planned_written_and_proved() {
    let s = images(1_000).await;
    let plan = copy();
    let p = project(&s, &plan, None).unwrap();
    assert_eq!(p.freed, Default::default(), "the table stays");
    let o = |queries: &[&str]| ScriptOptions {
        queries: queries.iter().map(|q| q.to_string()).collect(),
        ..ScriptOptions::default()
    };
    let py = emit(Dialect::Training, &s, &plan, &p, &o(&["take(256)"])).unwrap();
    let order = [
        "before = measure(SRC, False)",
        "ORDER BY random()",
        "if copied != held:",
        "after = measure(DST, True)",
        "corecut.lance-measured/v1",
    ];
    let at: Vec<_> = order.iter().map(|n| py.find(n).unwrap()).collect();
    assert!(at.is_sorted(), "{at:?}");
    assert!(py.contains("takes as much space again"), "{py}");
    for (bad, why) in [
        (o(&["blob = 'x'"]), "training batches"),
        (o(&["SELECT nope WHERE take(8)"]), "no column"),
    ] {
        let e = emit(Dialect::Training, &s, &plan, &p, &bad).unwrap_err();
        assert!(e.to_string().contains(why), "{e}");
    }
    // The dialect and the plan go together.
    let other = SimPlan::default();
    let op = project(&s, &other, None).unwrap();
    assert!(emit(Dialect::Training, &s, &other, &op, &o(&[])).is_err());
    assert!(emit(Dialect::Duckdb, &s, &plan, &p, &o(&[])).is_err());

    // A sort has no place in it, and other queries have no number.
    let sorted = SimPlan {
        order_by: vec!["blob".into()],
        ..copy()
    };
    assert!(project(&s, &sorted, None).is_err());
    let v = view(&s, &[q("blob = 'x'")], Some((&plan, None)), true).unwrap();
    assert!(v[0].predicted.is_none());
    assert_eq!(v[0].reason_code.as_deref(), Some("shuffled_copy"));

    // Row groups of a batch each, read in order: what was predicted.
    let after = images(256).await;
    let d = prove(&s, &after, &[q("take(256)")], Some(&plan), None, true).unwrap();
    let r = &d.queries[0];
    assert_eq!(r.text, "take(256)");
    assert!(
        r.after_bytes.unwrap() < r.before_bytes.unwrap() / 20,
        "{r:?}"
    );
    assert!(
        r.predicted_bytes.unwrap() < r.after_bytes.unwrap() * 5 / 4,
        "{r:?}"
    );
    assert!(
        d.basis_notes
            .iter()
            .any(|n| n.code == "batches" && !n.text.is_empty())
    );
}

/// 2.3 pages are read for what they are; a page kind nobody has seen gets
/// no number instead of a wrong one.
#[tokio::test]
async fn lance_files_are_judged_by_the_layout_they_have() {
    use corecut_core::formats::lance::page_layout;
    let layout = |arm| page_layout(&lance_gen::planar_encoding(arm));
    assert_eq!(
        [layout(1), layout(2), layout(3)],
        [Some("mini-block"), Some("full-zip"), Some("constant")]
    );
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    let mut s = scanned(&files).await;
    assert!(reads(&s, &q("take(8)")).is_ok());
    assert!(shuffle::refusal(&s).is_none());
    for c in &mut s.dataset.chunks {
        c.encodings = Default::default();
    }
    let v = seen(&s, "take(8)");
    assert!(v.reads.is_none() && v.batch.is_none());
    assert_eq!(v.reason_code.as_deref(), Some("new_encoding"));

    // Blob v2 sidecar files and blob logical types are refused at plan stage.
    let mut with_sidecar = scanned(&files).await;
    let mut sidecar = with_sidecar.dataset.files[0].clone();
    sidecar.file_id = 9999;
    sidecar.path = "data/0/0.blob".into();
    sidecar.kind = corecut_core::model::FileKind::Other;
    sidecar.reachability = corecut_core::model::Reachability::Active;
    sidecar.fragment_id = Some(0);
    with_sidecar.dataset.files.push(sidecar);
    assert!(
        shuffle::refusal(&with_sidecar).is_some(),
        "blob v2 sidecar must be refused at plan stage"
    );

    let mut with_blob_type = scanned(&files).await;
    with_blob_type.dataset.fields[0].logical_type = Some("lance.blob.v2".into());
    assert!(
        shuffle::refusal(&with_blob_type).is_some(),
        "blob v2 logical type must be refused at plan stage"
    );
}

/// A server that asks for a pause is told of with how long it asks for.
#[tokio::test]
async fn a_throttled_scan_says_how_long_to_wait() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}/t.parquet", l.local_addr().unwrap());
    std::thread::spawn(move || {
        for c in l.incoming() {
            let mut c = c.unwrap();
            let _ = c.read(&mut [0u8; 4096]);
            let _ = c.write_all(b"HTTP/1.1 429 X\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    let r = corecut_core::probe::http::HttpReader::https(&at.parse().unwrap()).unwrap();
    let e = r
        .get_suffix("t.parquet", 8, &ProbeCx::unlimited())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("too many requests: it asks to wait 0 s"), "{e}");
}
