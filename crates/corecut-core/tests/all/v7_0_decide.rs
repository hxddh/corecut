//! 7.0 decisions: what a sort can really save (partitions, values many rows
//! share), one payback, no plan without a known query, true reasons, and
//! Lance maintained rather than sorted.

use crate::common;

use std::path::Path;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::keys::KeySource;
use corecut_core::model::Format;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId, Severity};
use corecut_core::scan::ScanOptions;
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{Rewrite, SKEW_NOTE, SimPlan, auto_plan, lance, project};
use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};

async fn snap(dir: &Path, keys: &[&str]) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(
        out.dataset,
        &RuleConfig {
            keys: keys.iter().map(|k| k.to_string()).collect(),
            ..RuleConfig::default()
        },
        None,
    )
}

fn uid(i: i64) -> i64 {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64)).rotate_left(17)
}

/// `parts` partitions of 4 files with a random `id` over the whole range.
fn partitioned(dir: &Path, parts: i64, rows: i64) {
    let files: Vec<GenFile> = (0..parts)
        .flat_map(|p| (0..4).map(move |f| (p, f)))
        .map(|(p, f)| {
            let ids: Vec<i64> = (0..rows).map(|r| uid(r + rows * (f + 4 * p))).collect();
            let amount: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
            GenFile::new(
                &format!("dt=2026-01-{:02}/{f}.parquet", p + 1),
                parquet_gen::two_int_file(&ids, &amount, 5_000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

fn plan(order: &str, target_file_mb: u64) -> SimPlan {
    SimPlan {
        order_by: vec![order.into()],
        target_file_mb,
        ..SimPlan::default()
    }
}

fn reads(s: &Snapshot, p: &SimPlan) -> (u64, u64) {
    let p = project(s, p, None).unwrap();
    (p.scan_bytes_before.unwrap(), p.scan_bytes_after.unwrap())
}

/// A lookup without a partition filter opens a row group in every
/// partition: sorting 5 partitions of 5 row groups leaves 1/5, not 1/25.
#[tokio::test]
async fn sorting_a_partitioned_table_leaves_a_row_group_per_partition() {
    let d = tempfile::tempdir().unwrap();
    partitioned(d.path(), 5, 60_000);
    let s = snap(d.path(), &["id"]).await;
    let p = project(&s, &plan("id", 1), None).unwrap();
    let per_part = p.after.units / 5;
    assert!(per_part >= 3, "{:?}", p.after);
    let id = p.columns.iter().find(|c| c.path == "id").unwrap();
    let after = id.ebsf_after.unwrap();
    assert!((after - 1.0 / per_part as f64).abs() < 0.02, "{after}");
    assert!((id.intra_ebsf_after.unwrap() - after).abs() < 0.02);
    // The funnel, the scan bytes and the payback follow.
    let f = p.funnel.as_ref().unwrap();
    let ideal = p.after.data_bytes as f64 / per_part as f64;
    assert!(f.read_after() as f64 > 0.9 * ideal, "{f:?}");
    assert_eq!(p.scan_bytes_after, Some(f.read_after()));
    assert_eq!(
        p.payback_queries,
        Some(p.rewrite_bytes.div_ceil(f.read_before() - f.read_after()))
    );
    // With the partition named, only its own share is read.
    let mut one = plan("id", 1);
    one.query = "point:id+partition".parse().unwrap();
    assert!(reads(&s, &one).1 < f.read_after() / 3);
}

/// Partitions that end up as one row group each gain nothing from a sort,
/// and the automatic plan says why instead of praising the layout.
#[tokio::test]
async fn small_partitions_are_not_worth_sorting_and_the_reason_is_true() {
    let d = tempfile::tempdir().unwrap();
    partitioned(d.path(), 5, 5_000);
    let s = snap(d.path(), &["id"]).await;
    let p = project(&s, &plan("id", 512), None).unwrap();
    assert!(p.payback_queries.is_none(), "{p:?}");
    let a = auto_plan(&s, &SimPlan::default(), None, &ScriptOptions::default()).unwrap();
    assert!(a.plan.is_none());
    let why = a.reason.unwrap();
    assert!(
        why.contains("too small") && why.contains("5 partitions"),
        "{why}"
    );
    assert!(!why.contains("already serves"), "{why}");

    // One row group in all.
    let d = tempfile::tempdir().unwrap();
    let v: Vec<i64> = (0..1000).map(uid).collect();
    write_dir(
        d.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::int_file(&v, 4, 10_000),
        )],
    );
    let s = snap(d.path(), &["id"]).await;
    let a = auto_plan(&s, &SimPlan::default(), None, &ScriptOptions::default()).unwrap();
    assert!(a.reason.unwrap().contains("one row group"));
}

/// No order makes a lookup read less than the rows its value has.
#[tokio::test]
async fn a_value_many_rows_share_bounds_what_sorting_saves() {
    let d = tempfile::tempdir().unwrap();
    // `id` holds 4 values, `uid` one: both visible in the bounds.
    let files: Vec<GenFile> = (0..8i64)
        .map(|f| {
            let ids: Vec<i64> = (0..100_000).map(|r| (r + f) % 4).collect();
            let noise: Vec<i64> = vec![7; 100_000];
            GenFile::new(
                &format!("{f}.parquet"),
                parquet_gen::two_int_file(&ids, &noise, 10_000),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let mut s = snap(d.path(), &["id"]).await;
    // Large enough for many row groups.
    for f in &mut s.dataset.files {
        f.size_bytes *= 10_000;
    }
    s.assessment.totals.active_data_bytes *= 10_000;
    let p = project(&s, &plan("id", 16), None).unwrap();
    assert!(p.after.units > 8, "{:?}", p.after);
    let after = |c: &str, p: &corecut_core::sim::Projection| {
        let c = p.columns.iter().find(|x| x.path == c).unwrap();
        c.ebsf_after.unwrap()
    };
    assert!(after("id", &p) >= 0.25, "{}", after("id", &p));
    assert!(after("id", &p) < 0.5);
    // The count of values is known: nothing to calibrate.
    assert!(!p.notes.iter().any(|n| n == SKEW_NOTE), "{:?}", p.notes);
    let p = project(&s, &plan("uid", 16), None).unwrap();
    assert_eq!(after("uid", &p), 1.0, "a constant column");
    assert!(p.payback_queries.is_none());
    assert!(p.payback_note.is_some());
}

/// Where statistics say nothing about how many rows share a value, the
/// number stays and says what it does not know.
#[tokio::test]
async fn unknown_skew_is_said() {
    let d = tempfile::tempdir().unwrap();
    partitioned(d.path(), 1, 100_000);
    let s = snap(d.path(), &["id"]).await;
    let p = project(&s, &plan("id", 1), None).unwrap();
    assert!(p.payback_queries.is_some());
    assert!(p.notes.iter().any(|n| n == SKEW_NOTE), "{:?}", p.notes);
}

/// A Bloom filter lets through every row group that holds the value.
#[tokio::test]
async fn a_bloom_filter_does_not_assume_a_value_lives_in_one_row_group() {
    let d = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..8i64)
        .map(|f| {
            // 100 values of `uid`, each in every row group.
            let ids: Vec<i64> = (0..50_000).map(|r| r + f * 50_000).collect();
            let few: Vec<i64> = ids.iter().map(|i| i % 100).collect();
            GenFile::new(
                &format!("{f}.parquet"),
                parquet_gen::two_int_file(&ids, &few, 10_000),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let mut s = snap(d.path(), &["id"]).await;
    s.dataset.meta.format = Format::Iceberg;
    let mut p = plan("id", 1);
    p.bloom = vec!["uid".into()];
    p.query = "point:uid".parse().unwrap();
    let (before, after) = reads(&s, &p);
    assert!(after as f64 > 0.9 * before as f64, "{before} -> {after}");
}

/// What the script cannot name is projected as what the script does.
#[tokio::test]
async fn a_selection_no_statement_names_is_projected_as_a_full_rewrite() {
    let d = tempfile::tempdir().unwrap();
    // Unpartitioned: 4 files in order, 4 over the whole range.
    let files: Vec<GenFile> = (0..8i64)
        .map(|f| {
            let v: Vec<i64> = if f < 4 {
                (f * 100_000..(f + 1) * 100_000).collect()
            } else {
                (0..100_000).map(|r| r * 4 + f).collect()
            };
            GenFile::new(
                &format!("{f}.parquet"),
                parquet_gen::int_file(&v, 4, 10_000),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["id"]).await;
    let dirty = SimPlan {
        rewrite: Rewrite::Dirty,
        ..plan("id", 1)
    };
    let p = project(&s, &dirty, None).unwrap();
    assert!(p.surgical.is_none());
    assert_eq!(p.plan.rewrite, Rewrite::Full);
    let full = project(&s, &plan("id", 1), None).unwrap();
    assert_eq!(
        (p.after.clone(), p.rewrite_bytes),
        (full.after.clone(), full.rewrite_bytes)
    );
    assert!(p.notes.iter().any(|n| n.contains("not partition-aligned")));
    let sql = emit(Dialect::Duckdb, &s, &dirty, &p, &ScriptOptions::default()).unwrap();
    assert!(!sql.contains("Surgical"), "{sql}");
    // The automatic plan does not rank it as a cheap one.
    let base = SimPlan {
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let a = auto_plan(&s, &base, None, &ScriptOptions::default()).unwrap();
    assert!(a.top.iter().all(|c| c.plan.rewrite == Rewrite::Full));
}

/// The order the data has is no evidence of what queries filter on.
#[tokio::test]
async fn a_key_read_off_the_layout_recommends_nothing() {
    let d = tempfile::tempdir().unwrap();
    // Written by `id`, file by file, over the same range: R3 would fire.
    let files: Vec<GenFile> = (0..8i64)
        .map(|f| {
            let v: Vec<i64> = (0..60_000).map(|r| r * 8 + f).collect();
            let u: Vec<i64> = v.iter().map(|i| uid(*i)).collect();
            GenFile::new(
                &format!("{f}.parquet"),
                parquet_gen::two_int_file(&v, &u, 20_000),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let s = snap(d.path(), &[]).await;
    let keys = &s.assessment.keys;
    assert!(keys.is_empty());
    assert_eq!(keys.candidates[0], "id");
    assert_eq!(keys.layout.as_ref().unwrap().source, KeySource::Inferred);
    assert!(!s.assessment.findings.iter().any(|f| f.rule == RuleId::R3));
    let base = SimPlan {
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let a = auto_plan(&s, &base, None, &ScriptOptions::default()).unwrap();
    assert!(a.plan.is_none());
    let why = a.reason.unwrap();
    assert!(
        why.contains("no query key") && why.contains("`id` order"),
        "{why}"
    );
    // A rewrite still keeps the order, and promises no payback.
    let p = project(&s, &base, None).unwrap();
    assert_eq!(p.plan.order_by, ["id"]);
    // Named by a query, or declared: judged and planned.
    let asked = SimPlan {
        query: "point:id".parse().unwrap(),
        ..base.clone()
    };
    let a = auto_plan(&s, &asked, None, &ScriptOptions::default()).unwrap();
    assert_eq!(a.plan.unwrap().order_by, ["id"]);
    let s = snap(d.path(), &["id"]).await;
    assert!(s.assessment.findings.iter().any(|f| f.rule == RuleId::R3));
}

/// Random data under ZSTD does not shrink, and never will.
#[tokio::test]
async fn incompressible_data_is_a_finding_only_under_a_weak_codec() {
    let d = tempfile::tempdir().unwrap();
    partitioned(d.path(), 1, 20_000);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let cfg = RuleConfig {
        r2_min_column_bytes: 1,
        ..RuleConfig::default()
    };
    let fires = |codec: &str| {
        let mut ds = out.dataset.clone();
        for c in &mut ds.chunks {
            c.codec = Some(codec.into());
            c.data_page_plain_ratio = Some(1.0);
            c.uncompressed_bytes = Some(c.compressed_bytes).into();
        }
        let s = report::snapshot(ds, &cfg, None);
        s.assessment.findings.iter().any(|f| f.rule == RuleId::R2)
    };
    assert!(!fires("ZSTD") && !fires("GZIP"));
    assert!(fires("UNCOMPRESSED") && fires("SNAPPY"));
}

async fn lance_snap(dir: &Path, change: impl Fn(&mut corecut_core::model::Dataset)) -> Snapshot {
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(dir, &files);
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    let mut ds = out.dataset;
    change(&mut ds);
    report::snapshot(ds, &RuleConfig::default(), None)
}

#[tokio::test]
async fn a_lance_index_gap_is_counted_in_rows_and_leads() {
    let d = tempfile::tempdir().unwrap();
    let s = lance_snap(d.path(), |ds| {
        let mut v = ds.indices[0].clone();
        v.name = "vec_idx".into();
        v.kind = "VectorIndexDetails".into();
        v.covered_rows = Some(9_000_000);
        v.uncovered_rows = Some(100_000);
        v.uncovered_bytes = Some(300 << 20);
        ds.indices.push(v);
    })
    .await;
    let scalar = &s.dataset.indices[0];
    let live = |id: u64| {
        let f = s
            .dataset
            .fragments
            .iter()
            .find(|f| f.fragment_id == id)
            .unwrap();
        f.row_count - f.deleted_rows
    };
    assert_eq!(scalar.covered_rows, Some(live(0)));
    assert_eq!(scalar.uncovered_rows, Some(live(1)));
    let f = &s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == RuleId::R5)
        .unwrap();
    // One percent of the rows, and 300 MiB more read by every search.
    assert_eq!(f.affected_bytes, 300 << 20);
    assert_eq!(f.severity, Severity::High);
    let ix = f.detail["indexes"].as_array().unwrap();
    assert_eq!(ix.len(), 2);
    assert_eq!(
        (ix[0]["name"].as_str(), ix[0]["vector"].as_bool()),
        (Some("vec_idx"), Some(true))
    );
    assert_eq!(ix[0]["uncovered_rows"], 100_000);
    assert_eq!(ix[1]["vector"], false);
    // It leads everything that is not more severe.
    let all = &s.assessment.findings;
    let at = all.iter().position(|f| f.rule == RuleId::R5).unwrap();
    assert!(all.len() > 1);
    assert!(all[..at].iter().all(|f| f.severity > all[at].severity));
    // The matrix lists each index with its rows.
    let m = corecut_core::forensics::fragment_matrix(&s);
    let v = m.indices.iter().find(|i| i.vector).unwrap();
    assert_eq!(
        (v.covered_rows, v.uncovered_rows),
        (Some(9_000_000), Some(100_000))
    );
}

#[tokio::test]
async fn lance_is_maintained_not_sorted() {
    let d = tempfile::tempdir().unwrap();
    let s = lance_snap(d.path(), |_| {}).await;
    let a = auto_plan(&s, &SimPlan::default(), None, &ScriptOptions::default()).unwrap();
    assert_eq!(a.dialect, Dialect::LanceMaintenance);
    assert_eq!(a.top.len(), 1);
    assert_eq!(a.top[0].summary, "compact_files + optimize_indices");
    assert!(a.plan.as_ref().unwrap().order_by.is_empty());
    assert!(a.top[0].read_after < a.top[0].read_before);
    let py = a.script.unwrap();
    assert!(
        py.contains("optimize_indices()") && !py.contains("sort_by"),
        "{py}"
    );
    for bad in [
        plan("id", 512),
        SimPlan {
            bloom: vec!["id".into()],
            ..SimPlan::default()
        },
    ] {
        let e = project(&s, &bad, None).unwrap_err().to_string();
        assert!(e.contains("index"), "{e}");
    }
    // Two healthy fragments could be merged into one: not worth a rewrite.
    let d = tempfile::tempdir().unwrap();
    let s = lance_snap(d.path(), |ds| {
        for f in &mut ds.fragments {
            f.deleted_rows = 0;
            f.has_index_coverage = Some(true);
        }
        for i in &mut ds.indices {
            i.uncovered_fragments = 0;
            i.uncovered_rows = Some(0);
            i.uncovered_bytes = Some(0);
        }
    })
    .await;
    assert!(!lance::helps(&s, 512));
    // Everything indexed, nothing deleted, full fragments: nothing to do.
    let d = tempfile::tempdir().unwrap();
    let s = lance_snap(d.path(), |ds| {
        for f in &mut ds.fragments {
            f.deleted_rows = 0;
            f.row_count = 2 << 20;
            f.has_index_coverage = Some(true);
        }
        for i in &mut ds.indices {
            i.covered_fragments += i.uncovered_fragments;
            i.uncovered_fragments = 0;
            i.covered_rows = Some(4 << 20);
            i.uncovered_rows = Some(0);
            i.uncovered_bytes = Some(0);
        }
    })
    .await;
    assert!(!lance::helps(&s, 512));
    let a = auto_plan(&s, &SimPlan::default(), None, &ScriptOptions::default()).unwrap();
    assert!(a.plan.is_none() && a.reason.unwrap().contains("nothing to maintain"));
    assert!(!s.assessment.findings.iter().any(|f| f.rule == RuleId::R5));
}

#[tokio::test]
async fn auto_plan_tries_surgical_when_r3_fires_on_one_partition() {
    let d = tempfile::tempdir().unwrap();
    // 4 partitions x 16 files: 3 sorted, 1 shuffled -> intra_ebsf ~ 0.30 > 0.25
    // so table-wide R3 fires while 75% of the table is clean.
    let rows = 2_000i64;
    let mut files = Vec::new();
    for p in 0..3i64 {
        for f in 0..16i64 {
            let start = f * rows;
            let ids: Vec<i64> = (start..start + rows).collect();
            let amount: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
            files.push(GenFile::new(
                &format!("dt=2026-01-{:02}/{f:02}.parquet", p + 1),
                parquet_gen::two_int_file(&ids, &amount, rows as usize),
            ));
        }
    }
    for f in 0..16i64 {
        let ids: Vec<i64> = (0..rows).map(|r| (r * 16 + f) % (16 * rows)).collect();
        let amount: Vec<i64> = ids.iter().map(|i| uid(*i)).collect();
        files.push(GenFile::new(
            &format!("dt=2026-01-04/{f:02}.parquet"),
            parquet_gen::two_int_file(&ids, &amount, rows as usize),
        ));
    }
    write_dir(d.path(), &files);
    let (mut out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    // Scale bytes so each file is ~2 MiB (~32 MiB/partition) and target_file_mb=1
    // yields many sorted row groups per partition.
    for f in &mut out.dataset.files {
        f.size_bytes *= 100;
    }
    for c in &mut out.dataset.chunks {
        c.compressed_bytes *= 100;
        if let Some(u) = c.uncompressed_bytes.get() {
            c.uncompressed_bytes = Some(u * 100).into();
        }
    }
    let cfg = RuleConfig {
        keys: vec!["id".into()],
        r4_min_files: 1000,
        r4_target_file_bytes: 1,
        r4_small_row_group_bytes: 1,
        ..RuleConfig::default()
    };
    let s = report::snapshot(out.dataset, &cfg, None);
    assert!(
        s.assessment.findings.iter().any(|f| f.rule == RuleId::R3),
        "table-wide R3 must fire: {:?}",
        s.assessment.findings
    );
    let base = SimPlan {
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let a = auto_plan(&s, &base, None, &ScriptOptions::default()).unwrap();
    assert!(
        a.top.iter().any(|c| c.plan.rewrite == Rewrite::Dirty),
        "surgical candidate must be evaluated even when table-wide R3 fired: {:?}",
        a.top
    );
    assert_eq!(
        a.plan.as_ref().map(|p| p.rewrite),
        Some(Rewrite::Dirty),
        "surgical rewrite should win payback over rewriting 3 clean partitions: {:?}",
        a.top
    );
}
