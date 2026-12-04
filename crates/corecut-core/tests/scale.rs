//! 2.3: partitions are assessed once per snapshot, whatever reads the
//! dirty set afterwards.

mod common;

use std::sync::atomic::Ordering;

use common::scan_local;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::scope::{self, PARTITION_PASSES, Scope};
use corecut_core::{forensics, sim};
use corecut_testkit::{GenFile, parquet_gen, write_dir};

#[tokio::test]
async fn partitions_are_assessed_once_per_snapshot() {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<i64> = (0..400).collect();
    let bytes = parquet_gen::int_file(&v, 4, 100);
    let files: Vec<GenFile> = (0..300)
        .flat_map(|p| (0..2).map(move |k| (p, k)))
        .map(|(p, k)| GenFile::new(&format!("dt={p:04}/part-{k}.parquet"), bytes.clone()))
        .collect();
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let before = PARTITION_PASSES.load(Ordering::SeqCst);
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    assert_eq!(PARTITION_PASSES.load(Ordering::SeqCst), before + 1);
    assert!(s.assessment.partitions.is_some());

    // Everything a scope change reads: no partition is assessed again.
    let n = PARTITION_PASSES.load(Ordering::SeqCst);
    for _ in 0..3 {
        let _ = scope::dirty_files(&s.dataset, &s.assessment);
        let _ = scope::choices(&s);
        let _ = scope::summary(&s, &Scope::All);
        let _ = scope::summary(&s, &Scope::RecentHours(24));
        let _ = forensics::forensics(&s);
        let _ = report::overview(&s, None);
    }
    let _ = sim::project(&s, &sim::SimPlan::default(), None);
    assert_eq!(PARTITION_PASSES.load(Ordering::SeqCst), n);
    // One partition in view has nothing to split.
    let _ = scope::slice(&s, &Scope::Partition(r#"{"dt":"0007"}"#.into())).unwrap();
    assert_eq!(PARTITION_PASSES.load(Ordering::SeqCst), n);
}
