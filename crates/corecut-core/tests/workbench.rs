//! The 2.0 workbench on real scans: scopes, forensics, the fragment matrix,
//! surgical rewrites and the pruning funnel.

mod common;

use std::path::Path;

use common::scan_local;
use corecut_core::archive::{self, Snapshot};
use corecut_core::forensics;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_core::scope::{self, DirtyReason, Scope};
use corecut_core::sim::scripts::{self, Dialect, ScriptOptions};
use corecut_core::sim::{self, QueryOp, QueryShape, Rewrite, SimPlan};
use corecut_testkit::{GenFile, iceberg_gen, lance_gen, parquet_gen, write_dir};

const ROWS: usize = 100;
const GROUPS: usize = 8;

/// Values of a file of `GROUPS` row groups: sorted, or every group
/// spanning the whole range.
fn values(sorted: bool) -> Vec<i64> {
    (0..GROUPS * ROWS)
        .map(|i| {
            let (g, j) = (i / ROWS, i % ROWS);
            (if sorted { g * ROWS + j } else { j * GROUPS + g }) as i64
        })
        .collect()
}

/// Four daily partitions; the first two shuffled (by `spark`), the last two
/// sorted (by `duckdb`), the first one also written ten days earlier.
fn table(dir: &Path) {
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            let shuffled = p < 2;
            let bytes = parquet_gen::int_file_by(
                &values(!shuffled),
                4,
                ROWS,
                if shuffled { "spark 3.5" } else { "duckdb 1.4" },
            );
            let f = GenFile::new(&format!("dt=2026-01-0{}/part-0.parquet", p + 1), bytes);
            if p == 0 {
                f.aged(10 * 86_400)
            } else {
                f.aged(60)
            }
        })
        .collect();
    write_dir(dir, &files);
}

async fn snapshot(dir: &Path) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, &RuleConfig::default(), None)
}

fn part(day: u32) -> Scope {
    Scope::Partition(format!(r#"{{"dt":"2026-01-0{day}"}}"#))
}

#[tokio::test]
async fn scopes_slice_and_reassess() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let s = snapshot(d.path()).await;
    assert!(s.assessment.findings.iter().any(|f| f.rule == RuleId::R3));

    // Dirty: the two shuffled partitions, for overlap.
    let dirty = scope::dirty_files(&s.dataset, &s.assessment);
    assert_eq!(dirty.len(), 2);
    assert!(dirty.values().all(|r| r.contains(&DirtyReason::Overlap)));
    let sum = scope::summary(&s, &Scope::Dirty).unwrap();
    assert_eq!(sum.files, 2);
    assert!((sum.share - 0.5).abs() < 0.05, "{}", sum.share);

    // A shuffled partition keeps R3, a sorted one has none.
    let p1 = scope::slice(&s, &part(1)).unwrap();
    assert_eq!(p1.assessment.totals.active_data_files, 1);
    assert!(p1.assessment.findings.iter().any(|f| f.rule == RuleId::R3));
    let p3 = scope::slice(&s, &part(3)).unwrap();
    assert!(!p3.assessment.findings.iter().any(|f| f.rule == RuleId::R3));
    assert!(scope::slice(&s, &part(9)).is_err());

    // Writers and recent files.
    let spark = scope::slice(&s, &Scope::Writer("spark 3.5".into())).unwrap();
    assert_eq!(spark.assessment.totals.active_data_files, 2);
    let recent = scope::summary(&s, &Scope::RecentHours(24)).unwrap();
    assert_eq!(recent.files, 3);

    // Choices: the dirty partitions first.
    let c = scope::choices(&s);
    assert_eq!(c.partition_count, 4);
    assert!(c.partitions[0].dirty_bytes > 0);
    assert!(c.partitions[1].dirty_bytes > 0);
    assert_eq!(c.partitions[2].dirty_bytes, 0);
    assert!(c.partitions[0].label.starts_with("dt=2026-01-0"));
    assert_eq!(c.writers.len(), 2);
    assert_eq!(c.dirty.as_ref().unwrap().files, 2);
    assert_eq!(c.recent.len(), 2);

    // A written archive slices the same way.
    let a = d.path().join("t.corecut");
    archive::write_file(&a, &archive::write(&s, None).unwrap()).unwrap();
    let opened = archive::open(&a, 1 << 30).unwrap();
    assert_eq!(
        scope::summary(&opened.snapshot, &Scope::Dirty)
            .unwrap()
            .files,
        2
    );
}

#[tokio::test]
async fn forensics_attributes_writers() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let s = snapshot(d.path()).await;
    let f = forensics::forensics(&s);
    assert_eq!(f.key_column.as_deref(), Some("id"));
    assert_eq!(f.cohorts.len(), 2);
    let spark = f.cohorts.iter().find(|c| c.writer == "spark 3.5").unwrap();
    let duck = f.cohorts.iter().find(|c| c.writer == "duckdb 1.4").unwrap();
    assert_eq!((spark.files, duck.files), (2, 2));
    assert!(spark.ebsf.unwrap() > 0.5 && duck.ebsf.unwrap() < 0.5);
    assert!(spark.dirty_bytes > 0 && duck.dirty_bytes == 0);
    assert!(spark.page_index_ratio.is_some());
    assert!(spark.median_unit_bytes.is_some());
    // No snapshots: the timeline follows file times.
    assert!(f.commits.is_none());
    assert_eq!(f.timeline_basis, "file_mtime");
    assert_eq!(f.timeline.iter().map(|b| b.files).sum::<u64>(), 4);
    assert!(f.pinned.is_empty());
}

#[tokio::test]
async fn iceberg_snapshots_and_lance_fragments() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&common::file_uri(d.path()));
    write_dir(d.path(), &files);
    let s = snapshot(d.path()).await;
    let f = forensics::forensics(&s);
    let c = f.commits.as_ref().expect("commits");
    assert_eq!(c.snapshots as usize, truth.snapshots);
    assert_eq!(c.operations.values().sum::<u64>() as usize, truth.snapshots);
    assert_eq!(f.timeline_basis, "snapshots");

    let l = tempfile::tempdir().unwrap();
    let (files, truth) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(l.path(), &files);
    let s = snapshot(l.path()).await;
    let m = forensics::fragment_matrix(&s);
    assert_eq!(m.fragment_count as usize, truth.fragments);
    assert_eq!(
        m.fragments.iter().map(|f| f.data_files).sum::<u64>() as usize,
        truth.data_files
    );
    assert!(m.deleted_rows > 0);
    assert_eq!(m.tombstoned_bytes, truth.tombstoned_bytes);
    assert_eq!(m.indices.len(), 1);
    let ix = &m.indices[0];
    assert_eq!(
        ix.covered_fragments + ix.uncovered_fragments,
        truth.fragments as u64
    );
}

#[tokio::test]
async fn surgical_rewrites_select_dirty_partitions() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let s = snapshot(d.path()).await;
    let plan = SimPlan {
        order_by: vec!["id".into()],
        rewrite: Rewrite::Dirty,
        ..SimPlan::default()
    };
    let p = sim::project(&s, &plan, None).unwrap();
    let sg = p.surgical.as_ref().expect("surgical");
    assert!(sg.partitioned);
    assert_eq!(sg.partitions, 4);
    assert_eq!(sg.selected.len(), 2);
    assert_eq!(sg.selected_files, 2);
    assert!((sg.share - 0.5).abs() < 0.05);
    assert!(sg.overlap_removed > 0.9, "{}", sg.overlap_removed);
    assert_eq!(p.before.files, 2);
    assert!(
        p.notes
            .iter()
            .any(|n| n.starts_with("surgical rewrite: 2 partitions"))
    );

    let sql = scripts::emit(Dialect::Duckdb, &s, &plan, &p, &ScriptOptions::default()).unwrap();
    assert!(
        sql.contains(r#"WHERE ("dt" = '2026-01-01') OR ("dt" = '2026-01-02')"#)
            || sql.contains(r#"WHERE ("dt" = '2026-01-02') OR ("dt" = '2026-01-01')"#),
        "{sql}"
    );
    assert!(sql.contains(r#"PARTITION_BY ("dt")"#), "{sql}");
    assert!(sql.contains("Surgical rewrite: 2 of 4 partitions"), "{sql}");
    let py = scripts::emit(Dialect::Spark, &s, &plan, &p, &ScriptOptions::default()).unwrap();
    assert!(
        py.contains("df = df.where(") && py.contains("partitionBy(\"dt\")"),
        "{py}"
    );

    // A full rewrite has no selection; a clean table has nothing to fix.
    let full = sim::project(
        &s,
        &SimPlan {
            rewrite: Rewrite::Full,
            ..plan.clone()
        },
        None,
    )
    .unwrap();
    assert!(full.surgical.is_none());
    let clean = scope::slice(&s, &part(3)).unwrap();
    assert!(sim::project(&clean, &plan, None).is_err());
}

#[tokio::test]
async fn the_funnel_narrows_stage_by_stage() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let s = snapshot(d.path()).await;
    let mut plan = SimPlan {
        order_by: vec!["id".into()],
        bloom: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    };
    plan.query = QueryShape {
        op: QueryOp::Point,
        range_pct: 5,
        partition_filter: true,
    };
    let p = sim::project(&s, &plan, None).unwrap();
    let f = p.funnel.as_ref().expect("funnel");
    assert_eq!(f.column, "id");
    let names: Vec<&str> = f.stages.iter().map(|x| x.stage.as_str()).collect();
    assert_eq!(names, ["table", "partitions", "zone_maps", "indexes"]);
    for w in f.stages.windows(2) {
        assert!(
            w[1].before <= w[0].before && w[1].after <= w[0].after,
            "{f:?}"
        );
    }
    // One partition of four.
    let r = f.stages[1].before as f64 / f.stages[0].before as f64;
    assert!((r - 0.25).abs() < 0.05, "{r}");
    // This table rewrites into one row group: nothing left to prune.
    assert!(f.stages[3].after <= f.stages[3].before, "{f:?}");
    assert!(p.notes.iter().any(|n| n.contains("single row group")));

    // A range reads more than a point; without a partition filter, more.
    plan.query = QueryShape {
        op: QueryOp::Range,
        range_pct: 10,
        partition_filter: false,
    };
    let r = sim::project(&s, &plan, None).unwrap();
    let rf = r.funnel.unwrap();
    assert_eq!(rf.stages[1].before, rf.stages[0].before);
    assert!(rf.notes.iter().any(|n| n.contains("do not prune ranges")));
    assert!(
        "range:10+partition"
            .parse::<QueryShape>()
            .unwrap()
            .partition_filter
    );
    assert!("range:0".parse::<QueryShape>().is_err());
}
