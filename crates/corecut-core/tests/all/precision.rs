//! 2.2 engine precision: every dirty partition is rewritable (A1), rules
//! diluted by clean partitions still mark theirs (A2), projections respect
//! one file per partition and keep table-wide frees (A3), and sampling
//! follows the surgical plan (A4).

use crate::common;

use std::collections::BTreeSet;
use std::path::Path;

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::model::Dataset;
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId};
use corecut_core::scan::ScanOptions;
use corecut_core::scope::{self, DirtyReason, Scope};
use corecut_core::sim::sample::{SampleOptions, run};
use corecut_core::sim::{self, Rewrite, SINGLE_UNIT_NOTE, SimPlan};
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use parquet::basic::{Compression, ZstdLevel};

/// Thresholds scaled down to test-sized files.
fn cfg() -> RuleConfig {
    RuleConfig {
        r2_min_column_bytes: 4 << 10,
        r4_target_file_bytes: 64 << 10,
        r4_min_files: 4,
        ..RuleConfig::default()
    }
}

fn strings(n: usize, seed: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            format!(
                "event-{:08}-{:x}-payload",
                i,
                (i * 2_654_435_761 + seed) % 1_000_003
            )
        })
        .collect()
}

async fn snap(dir: &Path, cfg: &RuleConfig) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, cfg, None)
}

/// Every partition whose own slice fires a layout rule is dirty in the
/// whole table's choices and in `Scope::Dirty`.
fn assert_consistent(s: &Snapshot) {
    let c = scope::choices(s);
    let dirty = scope::file_ids(s, &Scope::Dirty).unwrap();
    for p in &c.partitions {
        let alone = scope::slice(s, &p.scope).unwrap();
        let fires = alone.assessment.findings.iter().any(|f| {
            matches!(
                f.rule,
                RuleId::R1 | RuleId::R2 | RuleId::R3 | RuleId::R4 | RuleId::R6 | RuleId::R7
            )
        });
        if fires {
            assert!(p.dirty_bytes > 0, "{} fires alone but is clean", p.label);
            let ids = scope::file_ids(s, &p.scope).unwrap();
            assert!(ids.iter().any(|i| dirty.contains(i)), "{}", p.label);
        }
    }
}

/// Three ZSTD partitions and one uncompressed, all sorted.
fn uncompressed(dir: &Path) {
    let mut files = Vec::new();
    for p in 1..=4 {
        let codec = if p == 4 {
            Compression::UNCOMPRESSED
        } else {
            Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
        };
        files.push(GenFile::new(
            &format!("dt={p}/part-0.parquet"),
            parquet_gen::strings_file("event", &strings(2000, p), codec),
        ));
    }
    write_dir(dir, &files);
}

#[tokio::test]
async fn an_uncompressed_partition_is_dirty_and_rewritable() {
    let d = tempfile::tempdir().unwrap();
    uncompressed(d.path());
    let s = snap(d.path(), &cfg()).await;
    // Diluted table-wide; alone, the partition fires R2.
    assert!(!s.assessment.findings.iter().any(|f| f.rule == RuleId::R2));
    let hot = Scope::Partition(r#"{"dt":"4"}"#.into());
    let alone = scope::slice(&s, &hot).unwrap();
    assert!(
        alone
            .assessment
            .findings
            .iter()
            .any(|f| f.rule == RuleId::R2)
    );

    let dirty = scope::dirty_files(&s.dataset, &s.assessment);
    assert_eq!(dirty.len(), 1);
    assert!(
        dirty
            .values()
            .all(|r| r.contains(&DirtyReason::Uncompressed))
    );
    assert_consistent(&s);

    // A surgical rewrite without sort columns has something to do: the
    // codec, ZSTD by default.
    for codec in [Some("zstd:3"), None] {
        let plan = SimPlan {
            codec: codec.map(|c| c.parse().unwrap()),
            rewrite: Rewrite::Dirty,
            ..SimPlan::default()
        };
        let p = sim::project(&s, &plan, None).unwrap();
        let sg = p.surgical.as_ref().unwrap();
        assert_eq!(sg.selected.len(), 1, "{codec:?}");
        assert_eq!(sg.selected[0].label, "dt=4");
        assert!(sg.selected[0].codec_gain_bytes > 0);
        assert!(sg.selected[0].roi > 0.0);
        let col = p.columns.iter().find(|c| c.path == "event").unwrap();
        assert!(col.bytes_after < col.bytes_before, "{codec:?}: {col:?}");
    }
}

/// Twelve partitions of one large file, one of many small files.
fn small_files(dir: &Path) {
    let v: Vec<i64> = (0..20_000).collect();
    let mut files: Vec<GenFile> = (0..12)
        .map(|p| {
            GenFile::new(
                &format!("dt={p:02}/part-0.parquet"),
                parquet_gen::int_file(&v, 4, 20_000),
            )
        })
        .collect();
    for k in 0..30 {
        let w: Vec<i64> = (k * 40..k * 40 + 40).collect();
        files.push(GenFile::new(
            &format!("dt=hot/part-{k:02}.parquet"),
            parquet_gen::int_file(&w, 4, 40),
        ));
    }
    write_dir(dir, &files);
}

#[tokio::test]
async fn small_files_in_one_partition_are_dirty() {
    let d = tempfile::tempdir().unwrap();
    small_files(d.path());
    let cfg = RuleConfig {
        r4_target_file_bytes: 8 << 10,
        r4_min_files: 8,
        ..RuleConfig::default()
    };
    let s = snap(d.path(), &cfg).await;
    let hot = Scope::Partition(r#"{"dt":"hot"}"#.into());
    let alone = scope::slice(&s, &hot).unwrap();
    assert!(
        alone
            .assessment
            .findings
            .iter()
            .any(|f| f.rule == RuleId::R4)
    );
    let dirty = scope::dirty_files(&s.dataset, &s.assessment);
    assert!(dirty.values().any(|r| r.contains(&DirtyReason::SmallFile)));
    assert_consistent(&s);
    let p = sim::project(
        &s,
        &SimPlan {
            rewrite: Rewrite::Dirty,
            target_file_mb: 1,
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    let sg = p.surgical.as_ref().unwrap();
    assert!(sg.selected.iter().any(|r| r.label == "dt=hot"));
    assert!(sg.selected.iter().any(|r| r.metadata_gain_bytes > 0));
}

/// One file per partition at least; no stray single-row-group note.
#[tokio::test]
async fn rewrites_keep_one_file_per_partition() {
    let d = tempfile::tempdir().unwrap();
    uncompressed(d.path());
    let s = snap(d.path(), &cfg()).await;
    let full = sim::project(
        &s,
        &SimPlan {
            order_by: vec!["event".into()],
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    assert!(full.after.files >= 4, "{:?}", full.after);
    assert!(full.after.units >= full.after.files);

    let dirty = sim::project(
        &s,
        &SimPlan {
            order_by: vec!["event".into()],
            rewrite: Rewrite::Dirty,
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(
        dirty.after.files,
        3 + dirty.surgical.as_ref().unwrap().files_after
    );
    assert!(dirty.after.units > 1);
    assert!(
        !dirty.notes.iter().any(|n| n == SINGLE_UNIT_NOTE),
        "{:?}",
        dirty.notes
    );
    let f = &dirty.freed;
    assert_eq!(
        f.total_bytes,
        f.dead_column_bytes
            + f.deleted_row_bytes
            + f.delete_file_bytes
            + f.orphan_bytes
            + f.historical_bytes
    );
}

/// Table-wide orphans and history stay in a surgical plan's frees.
#[test]
fn surgical_frees_keep_table_maintenance() {
    use corecut_core::model::{Encryption, FileKind, FileRow, ProbeStatus, Reachability};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let d = tempfile::tempdir().unwrap();
    uncompressed(d.path());
    let (out, _) = rt.block_on(scan_local(d.path(), &ScanOptions::default()));
    let mut ds: Dataset = out.dataset;
    let next = ds.files.len() as u64;
    ds.files.push(FileRow {
        file_id: next,
        fragment_id: None,
        path: "orphan.parquet".into(),
        kind: FileKind::Other,
        reachability: Reachability::UnreferencedOrphan,
        size_bytes: 12_345,
        meta_bytes: None,
        row_count: None,
        mtime_ms: None,
        writer: None,
        format_version: None,
        encryption: Encryption::None,
        tombstoned_bytes: 0,
        lineage_bytes: 0,
        probe: ProbeStatus::NotProbed,
    });
    let s = report::snapshot(ds, &cfg(), None);
    let p = sim::project(
        &s,
        &SimPlan {
            rewrite: Rewrite::Dirty,
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(p.freed.orphan_bytes, 12_345);
}

/// The diluted table of the workbench tests: a shuffled tenant among ten
/// sorted ones; stage 2 samples only the rewritten partition, sorted by the
/// automatic key.
#[tokio::test]
async fn sampling_follows_the_surgical_plan() {
    let d = tempfile::tempdir().unwrap();
    let sorted: Vec<i64> = (0..800).collect();
    let mut files: Vec<GenFile> = (0..10)
        .map(|t| {
            GenFile::new(
                &format!("tenant=t{t:02}/part-0.parquet"),
                parquet_gen::int_file(&sorted, 4, 100),
            )
        })
        .collect();
    for k in 0..2 {
        let v: Vec<i64> = (0..400)
            .map(|i| ((i % 100) * 8 + (i / 100) * 2 + k) as i64)
            .collect();
        files.push(GenFile::new(
            &format!("tenant=t_hot/part-{k}.parquet"),
            parquet_gen::int_file(&v, 4, 100),
        ));
    }
    write_dir(d.path(), &files);
    // Declared: the layout alone names no query key (7.0).
    let cfg = RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    };
    let s = snap(d.path(), &cfg).await;
    let plan = SimPlan {
        rewrite: Rewrite::Dirty,
        ..SimPlan::default()
    };
    let cx = ProbeCx::unlimited();
    let (p, r) = run(
        &s,
        &plan,
        &SampleOptions {
            sample_mb: 64,
            source: None,
        },
        &LocalReader,
        &cx,
    )
    .await
    .unwrap();
    assert!(r.sampled_files <= 2, "{r:?}");
    assert_eq!(r.sort.len(), 1);
    assert_eq!(r.sort[0].path, "id");
    assert!(r.sort[0].ebsf_opt.is_some());
    assert_eq!(p.basis, sim::Basis::Measured);
    // No sort column given: the plan sorts by the query key.
    assert_eq!(p.plan.order_by, ["id"]);
}

/// Twelve partitions of one file, one of 25 small files far below R4's
/// table-size guard: partition-sized thresholds find it, report it as a
/// hotspot, and show the same finding when the partition is in view.
#[tokio::test]
async fn partition_sized_thresholds_find_small_hot_partitions() {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<i64> = (0..20_000).collect();
    let mut files: Vec<GenFile> = (0..12)
        .map(|p| {
            GenFile::new(
                &format!("dt={p:02}/part-0.parquet"),
                parquet_gen::int_file(&v, 4, 20_000),
            )
        })
        .collect();
    for k in 0..25 {
        let w: Vec<i64> = (k * 40..k * 40 + 40).collect();
        files.push(GenFile::new(
            &format!("dt=hot/part-{k:02}.parquet"),
            parquet_gen::int_file(&w, 4, 40),
        ));
    }
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let s = report::snapshot(out.dataset.clone(), &RuleConfig::default(), None);
    // Table-wide: nothing (the table is far below 2 × 512 MiB).
    assert!(!s.assessment.findings.iter().any(|f| f.rule == RuleId::R4));
    let hot = Scope::Partition(r#"{"dt":"hot"}"#.into());
    let alone = scope::slice(&s, &hot).unwrap();
    assert!(
        alone
            .assessment
            .findings
            .iter()
            .any(|f| f.rule == RuleId::R4)
    );
    assert_consistent(&s);
    let c = scope::choices(&s);
    let p = c.partitions.iter().find(|p| p.label == "dt=hot").unwrap();
    assert!(p.dirty_bytes > 0 && p.rules.contains(&RuleId::R4), "{p:?}");
    let o = report::overview(&s, None);
    assert_eq!(o.hotspots.len(), 1);
    assert_eq!(o.hotspots[0].label, "dt=hot");
    assert_eq!(o.hotspots[0].rules, [RuleId::R4]);
    assert_eq!(o.hotspots[0].files, 25);

    // Off: partitions are judged as the table is. Small files have no
    // table-size guard any more (severity is capped by size instead), so
    // the hot partition is still the only dirty one.
    let off = RuleConfig {
        partition_scaled: false,
        ..RuleConfig::default()
    };
    let s = report::snapshot(out.dataset, &off, None);
    let hot_files: BTreeSet<u64> = s
        .dataset
        .files
        .iter()
        .filter(|f| f.path.starts_with("dt=hot/"))
        .map(|f| f.file_id)
        .collect();
    let dirty = scope::dirty_files(&s.dataset, &s.assessment);
    assert!(dirty.keys().all(|id| hot_files.contains(id)), "{dirty:?}");
}

#[tokio::test]
async fn projections_list_their_assumptions() {
    let d = tempfile::tempdir().unwrap();
    uncompressed(d.path());
    let s = snap(d.path(), &cfg()).await;
    let p = sim::project(
        &s,
        &SimPlan {
            order_by: vec!["event".into()],
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    let keys: Vec<&str> = p.assumptions.iter().map(|a| a.key.as_str()).collect();
    assert!(
        keys.contains(&"codec") && keys.contains(&"sort") && keys.contains(&"row_spread"),
        "{keys:?}"
    );
    assert!(p.assumptions.iter().all(|a| !a.measured));
    // Old configurations read with partition-sized thresholds on.
    let old: RuleConfig = serde_json::from_str(r#"{"r1_plain_ratio":0.5}"#).unwrap();
    assert!(old.partition_scaled);
}

#[tokio::test]
async fn uncompressed_majority_stays_uncompressed_without_codec() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "part-0.parquet",
            parquet_gen::strings_file("event", &strings(2000, 1), Compression::UNCOMPRESSED),
        )],
    );
    let s = snap(d.path(), &cfg()).await;
    let plan = SimPlan {
        order_by: vec!["event".into()],
        ..SimPlan::default()
    };
    let p = sim::project(&s, &plan, None).unwrap();
    let col = p.columns.iter().find(|c| c.path == "event").unwrap();
    assert_eq!(
        col.bytes_after, col.bytes_before,
        "without --codec an all-UNCOMPRESSED table stays UNCOMPRESSED: {col:?}"
    );
    assert!(
        !p.assumptions.iter().any(|a| a.key == "codec"),
        "no phantom UNCOMPRESSED -> ZSTD assumption: {:?}",
        p.assumptions
    );
    let sql = corecut_core::sim::scripts::emit(
        corecut_core::sim::scripts::Dialect::Duckdb,
        &s,
        &plan,
        &p,
        &corecut_core::sim::scripts::ScriptOptions::default(),
    )
    .unwrap();
    assert!(sql.contains("COMPRESSION uncompressed"), "{sql}");
    // Passing --codec zstd:3 compresses in both projection and script.
    let zplan = SimPlan {
        codec: Some("zstd:3".parse().unwrap()),
        ..plan
    };
    let zp = sim::project(&s, &zplan, None).unwrap();
    let zcol = zp.columns.iter().find(|c| c.path == "event").unwrap();
    assert!(zcol.bytes_after < zcol.bytes_before);
}
