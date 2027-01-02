//! Partitioned tables: order is judged inside partitions. Hive directories
//! whose row groups are sorted but whose ranges repeat in every partition
//! are not out of order; rows shuffled inside each partition are.

use crate::common;

use std::path::Path;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::report;
use corecut_core::rules::{ColumnStats, RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

const ROWS: usize = 100;

/// `parts` Hive partitions, each one file of `groups` row groups over the
/// same values 0‥groups·100: sorted (each group its own range) or
/// interleaved (every group spans the whole range).
async fn table(parts: usize, groups: usize, sorted: bool) -> Snapshot {
    let d = tempfile::tempdir().unwrap();
    let n = groups * ROWS;
    let v: Vec<i64> = (0..n)
        .map(|i| {
            let (g, j) = (i / ROWS, i % ROWS);
            (if sorted { g * ROWS + j } else { j * groups + g }) as i64
        })
        .collect();
    let files: Vec<GenFile> = (0..parts)
        .map(|p| {
            GenFile::new(
                &format!("dt=2026-01-{:02}/part-0.parquet", p + 1),
                parquet_gen::int_file(&v, 4, ROWS),
            )
        })
        .collect();
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    report::snapshot(
        out.dataset,
        &RuleConfig {
            keys: vec!["id".into()],
            ..RuleConfig::default()
        },
        None,
    )
}

fn id_column(s: &Snapshot) -> &ColumnStats {
    let id = s.dataset.field_by_name("id").unwrap().field_id;
    s.assessment
        .columns
        .iter()
        .find(|c| c.field_id == id)
        .unwrap()
}

fn r3(s: &Snapshot) -> Option<&corecut_core::rules::Finding> {
    s.assessment.findings.iter().find(|f| f.rule == RuleId::R3)
}

#[tokio::test]
async fn sorted_partitions_with_repeating_ranges_are_not_out_of_order() {
    let s = table(16, 3, true).await;
    let c = id_column(&s);
    // Across partitions every range repeats 16 times.
    let global = c.overlap.ebsf.unwrap();
    assert!(global > 0.3, "{global}");
    let p = c.intra.as_ref().expect("partition overlap");
    assert_eq!(p.partitions, 16);
    let e = p.ebsf.unwrap();
    assert!((e - 1.0 / 3.0).abs() < 0.01, "{e}");
    assert!((p.ideal_ebsf.unwrap() - 1.0 / 3.0).abs() < 1e-9);
    assert!(r3(&s).is_none(), "R3 on sorted partitions");
    // The partition key is the Hive directory.
    let parts: std::collections::BTreeSet<_> = s
        .dataset
        .fragments
        .iter()
        .filter_map(|f| f.partition.clone())
        .collect();
    assert_eq!(parts.len(), 16);
}

#[tokio::test]
async fn rows_shuffled_inside_partitions_are_out_of_order() {
    let s = table(8, 8, false).await;
    let c = id_column(&s);
    let p = c.intra.as_ref().expect("partition overlap");
    assert!(p.ebsf.unwrap() > 0.9, "{:?}", p.ebsf);
    let f = r3(&s).expect("R3");
    assert_eq!(f.field_ids, vec![c.field_id]);
    let d = &f.detail[0];
    assert_eq!(d["scope"], "partition");
    assert_eq!(d["partitions"], 8);
    assert!(d["global_ebsf"].is_string());
}

#[tokio::test]
async fn unpartitioned_tables_have_no_partition_overlap() {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<i64> = (0..400).collect();
    write_dir(
        d.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::int_file(&v, 4, ROWS),
        )],
    );
    let (out, _) = scan_local(Path::new(d.path()), &ScanOptions::default()).await;
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    assert!(id_column(&s).intra.is_none());
}
