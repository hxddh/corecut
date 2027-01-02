//! The partition × time heat map of small files (`forensics::partition_heat`),
//! shared by the CLI, MCP and the workbench.

use crate::common;

use common::scan_local;
use corecut_core::forensics::{HEAT_BUCKETS, partition_heat};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::scope::{self, Scope};
use corecut_testkit::{GenFile, parquet_gen, write_dir};

fn partitions(dir: &std::path::Path, n: usize, per: usize) {
    let mut files = Vec::new();
    for p in 0..n {
        for f in 0..per {
            files.push(GenFile::new(
                &format!("dt=2026-01-0{}/part-{f}.parquet", p + 1),
                parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
            ));
        }
    }
    write_dir(dir, &files);
}

#[tokio::test]
async fn the_heat_map_counts_small_files_per_partition_and_time() {
    let t = tempfile::tempdir().unwrap();
    // dt=2026-01-01 holds three files, the others one each.
    partitions(t.path(), 4, 1);
    write_dir(
        t.path(),
        &(1..3)
            .map(|f| {
                GenFile::new(
                    &format!("dt=2026-01-01/extra-{f}.parquet"),
                    parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
                )
            })
            .collect::<Vec<_>>(),
    );
    let (out, _) = scan_local(t.path(), &ScanOptions::default()).await;
    let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let h = partition_heat(&snap).expect("four partitions of small files");
    assert_eq!(h.partition_count, 4);
    assert_eq!(h.partitions.len(), 4);
    // Most small files first.
    assert_eq!(h.partitions[0].label, "dt=2026-01-01");
    assert_eq!(h.partitions[0].files, 3);
    assert!(h.small_bytes > 0);
    assert!(!h.buckets.is_empty() && h.buckets.len() <= HEAT_BUCKETS);
    assert!(h.bucket_ms >= 60_000);
    assert_eq!(h.cells.iter().map(|c| c.files).sum::<u64>(), 6);
    assert!(h.cells.iter().all(|c| c.p < 4 && c.b < h.buckets.len()));
    // Serialises as the views and tools read it.
    let v = serde_json::to_value(&h).unwrap();
    for k in [
        "small_bytes",
        "buckets",
        "bucket_ms",
        "partitions",
        "partition_count",
        "cells",
    ] {
        assert!(v.get(k).is_some(), "{k} in {v}");
    }

    // One partition: nothing to set side by side.
    let one = scope::slice(&snap, &Scope::Partition(r#"{"dt":"2026-01-02"}"#.into())).unwrap();
    assert!(partition_heat(&one).is_none());
}

#[tokio::test]
async fn an_unpartitioned_table_has_no_heat_map() {
    let t = tempfile::tempdir().unwrap();
    write_dir(
        t.path(),
        &[GenFile::new(
            "part-0.parquet",
            parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
        )],
    );
    let (out, _) = scan_local(t.path(), &ScanOptions::default()).await;
    let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
    assert!(partition_heat(&snap).is_none());
}
