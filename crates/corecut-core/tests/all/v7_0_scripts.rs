//! 7.0 scripts: they do what was projected, no more, and leave the table
//! safe. (The same scripts run on real engines in the closed-loop tests.)

use crate::common;

use std::path::Path;

use common::{file_uri, scan_local};
use corecut_core::archive::Snapshot;
use corecut_core::model::{Format, Maintenance, PartitionField};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{Rewrite, SimPlan, project};
use corecut_testkit::{GenFile, iceberg_gen, lance_gen, parquet_gen, write_dir};

async fn snap(dir: &Path) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(
        out.dataset,
        &RuleConfig {
            keys: vec!["id".into()],
            ..RuleConfig::default()
        },
        None,
    )
}

fn by_id() -> SimPlan {
    SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    }
}

fn script(s: &Snapshot, plan: &SimPlan, d: Dialect, o: &ScriptOptions) -> String {
    let p = project(s, plan, None).unwrap();
    emit(d, s, plan, &p, o).unwrap()
}

#[tokio::test]
async fn duckdb_rewrites_each_partition_directory_as_it_is_spelled() {
    let d = tempfile::tempdir().unwrap();
    let v: Vec<i64> = (0..4000).rev().collect();
    let file = |p: &str| GenFile::new(p, parquet_gen::int_file(&v, 4, 500));
    write_dir(
        d.path(),
        &[
            file("year=2026/month=01/a.parquet"),
            file("year=2026/month=02/a.parquet"),
            file("year=2026/month=__HIVE_DEFAULT_PARTITION__/a[1].parquet"),
        ],
    );
    let s = snap(d.path()).await;
    let sql = script(&s, &by_id(), Dialect::Duckdb, &ScriptOptions::default());
    for dir in ["month=01", "month=02", "month=__HIVE_DEFAULT_PARTITION__"] {
        assert!(
            sql.contains(&format!("/year=2026/{dir}/**/*.parquet'")),
            "{sql}"
        );
        assert!(
            sql.contains(&format!("_relayout/year=2026/{dir}' (")),
            "{sql}"
        );
    }
    assert_eq!(sql.matches("ORDER BY \"id\"").count(), 3, "{sql}");
    // Neither splits files nor keeps rows sorted.
    assert!(!sql.contains("PARTITION_BY"), "{sql}");
    for needle in [
        "union_by_name = true",
        "hive_partitioning = false",
        "DuckDB 2.0 or later",
        "AS rows_before",
        "EXCEPT",
        "stop every writer",
    ] {
        assert!(sql.contains(needle), "missing {needle}:\n{sql}");
    }
    // A partition column is constant in its directory: nothing to sort by.
    let mut p = by_id();
    p.order_by.insert(0, "month".into());
    if let Ok(proj) = project(&s, &p, None) {
        let sql = emit(Dialect::Duckdb, &s, &p, &proj, &ScriptOptions::default()).unwrap();
        assert!(!sql.contains("ORDER BY \"month\""), "{sql}");
    }
}

/// The v2 reference table, its data files split over two partitions of
/// `fields` with the given values.
async fn iceberg(dir: &Path, source: &str, transform: &str, values: [&str; 2]) -> Snapshot {
    let (files, _) = iceberg_gen::reference_table_v2(&file_uri(dir));
    write_dir(dir, &files);
    let mut s = snap(dir).await;
    let f = s.dataset.field_by_name(source).unwrap().field_id;
    let name = format!("{source}_{transform}");
    s.dataset.meta.maintenance = Maintenance {
        partition_fields: vec![PartitionField {
            name: name.clone(),
            source_id: f,
            transform: transform.into(),
        }],
        ..Maintenance::default()
    };
    for (i, fr) in s.dataset.fragments.iter_mut().enumerate() {
        fr.partition = Some(format!("{{\"{name}\":{}}}", values[i.min(1)]));
    }
    s
}

fn events(partition: Option<&str>) -> ScriptOptions {
    ScriptOptions {
        table: Some("prod.db.events".into()),
        partitions: partition.map(str::to_string).into_iter().collect(),
        ..ScriptOptions::default()
    }
}

#[tokio::test]
async fn iceberg_time_transforms_become_ranges_of_their_source_column() {
    let d = tempfile::tempdir().unwrap();
    for (transform, value, ty, want) in [
        (
            "day",
            "20455",
            "timestamp",
            "`id` >= TIMESTAMP_NTZ \\'2026-01-02 00:00:00\\' AND `id` < TIMESTAMP_NTZ \\'2026-01-03 00:00:00\\'",
        ),
        (
            "day",
            "\"2026-01-02\"",
            "timestamptz",
            "`id` >= TIMESTAMP \\'2026-01-02 00:00:00 UTC\\' AND `id` < TIMESTAMP \\'2026-01-03 00:00:00 UTC\\'",
        ),
        (
            "month",
            "\"2026-12\"",
            "date",
            "`id` >= DATE \\'2026-12-01\\' AND `id` < DATE \\'2027-01-01\\'",
        ),
        (
            "month",
            "-1",
            "date",
            "`id` >= DATE \\'1969-12-01\\' AND `id` < DATE \\'1970-01-01\\'",
        ),
        (
            "year",
            "56",
            "date",
            "`id` >= DATE \\'2026-01-01\\' AND `id` < DATE \\'2027-01-01\\'",
        ),
        (
            "year",
            "\"2026\"",
            "date",
            "`id` >= DATE \\'2026-01-01\\' AND `id` < DATE \\'2027-01-01\\'",
        ),
        (
            "hour",
            "\"2026-01-02-23\"",
            "timestamp",
            "`id` >= TIMESTAMP_NTZ \\'2026-01-02 23:00:00\\' AND `id` < TIMESTAMP_NTZ \\'2026-01-03 00:00:00\\'",
        ),
        ("day", "null", "date", "`id` IS NULL"),
    ] {
        let mut s = iceberg(d.path(), "id", transform, [value, value]).await;
        for f in &mut s.dataset.fields {
            f.logical_type = Some(ty.into());
        }
        let p = format!("{{\"id_{transform}\":{value}}}");
        let sql = script(&s, &by_id(), Dialect::Iceberg, &events(Some(&p)));
        assert!(
            sql.contains(want),
            "{transform} {value}: want {want}\n{sql}"
        );
    }
    // A bucket has no range: the statement would rewrite everything, so
    // there is none.
    let s = iceberg(d.path(), "id", "bucket[4]", ["1", "2"]).await;
    let p = project(&s, &by_id(), None).unwrap();
    let one = events(Some("{\"id_bucket[4]\":1}"));
    let e = emit(Dialect::Iceberg, &s, &by_id(), &p, &one).unwrap_err();
    assert!(e.to_string().contains("full rewrite"), "{e}");
}

#[tokio::test]
async fn iceberg_expiry_keeps_the_longer_retention_and_orphans_need_certainty() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&file_uri(d.path()));
    write_dir(d.path(), &files);
    let mut s = snap(d.path()).await;
    s.dataset.meta.scanned_at_ms = 1_767_225_600_000; // 2026-01-01
    let sql = script(&s, &by_id(), Dialect::Iceberg, &events(None));
    assert!(sql.contains("TIMESTAMP '2025-12-25 00:00:00 UTC'"), "{sql}");
    assert!(sql.contains("retain_last => 1"), "{sql}");
    assert!(sql.contains("remove_orphan_files("), "{sql}");
    s.dataset.meta.maintenance.snapshot_max_age_ms = Some(30 * 86_400_000);
    s.dataset.meta.maintenance.min_snapshots = Some(5);
    let sql = script(&s, &by_id(), Dialect::Iceberg, &events(None));
    assert!(sql.contains("TIMESTAMP '2025-12-02 00:00:00 UTC'"), "{sql}");
    assert!(sql.contains("retain_last => 5"), "{sql}");
    // Anything unread may reference what looks like an orphan.
    let mut partial = s.clone();
    partial.dataset.meta.partial = true;
    let mut guessed = s.clone();
    guessed
        .dataset
        .meta
        .warnings
        .push(corecut_core::error::Warning::new(
            "W_METADATA_HEURISTIC",
            "newest metadata file picked by name",
        ));
    for s in [partial, guessed] {
        let sql = script(&s, &by_id(), Dialect::Iceberg, &events(None));
        assert!(!sql.contains("remove_orphan_files("), "{sql}");
        assert!(sql.contains("SAFETY:"), "{sql}");
    }
}

#[tokio::test]
async fn the_scan_carries_the_tables_retention_and_partition_spec() {
    let d = tempfile::tempdir().unwrap();
    let (mut files, _) = iceberg_gen::reference_table_v2(&file_uri(d.path()));
    for f in files
        .iter_mut()
        .filter(|f| f.rel.ends_with(".metadata.json"))
    {
        let mut m: serde_json::Value = serde_json::from_slice(&f.bytes).unwrap();
        m["properties"]["history.expire.max-snapshot-age-ms"] = "864000000".into();
        m["properties"]["history.expire.min-snapshots-to-keep"] = "3".into();
        f.bytes = serde_json::to_vec(&m).unwrap();
    }
    write_dir(d.path(), &files);
    let s = snap(d.path()).await;
    let m = &s.dataset.meta.maintenance;
    assert_eq!(
        (m.snapshot_max_age_ms, m.min_snapshots),
        (Some(864_000_000), Some(3))
    );
    // And the archive keeps them.
    let b = corecut_core::archive::write(&s, None).unwrap();
    let a = corecut_core::archive::read(bytes::Bytes::from(b)).unwrap();
    assert_eq!(&a.snapshot.dataset.meta.maintenance, m);
    // Quoted where Spark needs it, inside the argument too.
    let sql = script(
        &s,
        &by_id(),
        Dialect::Iceberg,
        &ScriptOptions {
            table: Some("prod.my-db.events".into()),
            ..ScriptOptions::default()
        },
    );
    assert!(sql.contains("table => '`my-db`.events'"), "{sql}");
}

#[tokio::test]
async fn lance_script_measures_fixes_and_measures_again() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(d.path(), &files);
    let s = snap(d.path()).await;
    assert_eq!(s.dataset.meta.format, Format::Lance);
    let plan = SimPlan::default();
    let py = script(
        &s,
        &plan,
        Dialect::LanceMaintenance,
        &ScriptOptions::default(),
    );
    let order = [
        "rows_before = ds.count_rows()",
        "before = measure()",
        "compact_files(",
        "optimize_indices()",
        "after = measure()",
        "corecut.lance-measured/v1",
        "if rows_after != rows_before:",
        "ds.cleanup_old_versions(",
    ];
    let at: Vec<usize> = order
        .iter()
        .map(|n| py.find(n).unwrap_or_else(|| panic!("missing {n}:\n{py}")))
        .collect();
    assert!(at.is_sorted(), "{at:?}\n{py}");
    assert!(py.contains("SAMPLE_VALUES = [\"id\"]"), "{py}");
    // The user's own queries, as they wrote them.
    let o = ScriptOptions {
        queries: vec![
            "name = 'O\"Brien'".into(),
            "vector(id, 5)".into(),
            "SELECT id WHERE take(8)".into(),
            "SELECT id WHERE name = 'x'".into(),
        ],
        ..ScriptOptions::default()
    };
    let py = script(&s, &plan, Dialect::LanceMaintenance, &o);
    assert!(
        py.contains(r#"("name = 'O\"Brien'", "filter", "name = 'O\"Brien'", None, None)"#),
        "{py}"
    );
    assert!(
        py.contains(r#"("vector(id, 5)", "vector", "id", 5, None)"#),
        "{py}"
    );
    // A batch of rows by position, and the columns a query names.
    assert!(
        py.contains(r#"("SELECT id WHERE take(8)", "take", 1, 8, ["id"])"#),
        "{py}"
    );
    assert!(
        py.contains(r#"("SELECT id WHERE name = 'x'", "filter", "name = 'x'", None, ["id"])"#),
        "{py}"
    );
    assert!(py.contains("SAMPLE_VALUES = []"), "{py}");
    let p = project(&s, &plan, None).unwrap();
    let o = ScriptOptions {
        queries: vec!["vector(nope, 5)".into()],
        ..ScriptOptions::default()
    };
    let e = emit(Dialect::LanceMaintenance, &s, &plan, &p, &o).unwrap_err();
    assert!(e.to_string().contains("no column `nope`"), "{e}");
}

/// The dirty partitions of a table partitioned by day are named by a range,
/// so the plan stays surgical.
#[tokio::test]
async fn a_surgical_plan_on_a_day_transform_stays_surgical() {
    let d = tempfile::tempdir().unwrap();
    let mut files = Vec::new();
    for day in 0..4i64 {
        for f in 0..3i64 {
            let v: Vec<i64> = (0..50_000)
                .map(|r| {
                    if day == 0 {
                        (r * 7919 + f) % 150_000
                    } else {
                        f * 50_000 + r
                    }
                })
                .collect();
            files.push(GenFile::new(
                &format!("ts_day=2026-01-0{}/{f}.parquet", day + 1),
                parquet_gen::int_file(&v, 4, 5_000),
            ));
        }
    }
    write_dir(d.path(), &files);
    let mut s = snap(d.path()).await;
    s.dataset.meta.format = Format::Iceberg;
    let tag = s.dataset.field_by_name("tag").unwrap().field_id;
    for f in &mut s.dataset.fields {
        if f.field_id == tag {
            f.logical_type = Some("timestamptz".into());
        }
    }
    let spec = |t: &str| Maintenance {
        partition_fields: vec![PartitionField {
            name: "ts_day".into(),
            source_id: tag,
            transform: t.into(),
        }],
        ..Maintenance::default()
    };
    s.dataset.meta.maintenance = spec("day");
    let plan = SimPlan {
        rewrite: Rewrite::Dirty,
        ..by_id()
    };
    let p = project(&s, &plan, None).unwrap();
    assert_eq!(p.surgical.as_ref().unwrap().selected.len(), 1);
    let sql = emit(Dialect::Iceberg, &s, &plan, &p, &events(None)).unwrap();
    assert!(
        sql.contains("where => '(`tag` >= TIMESTAMP \\'2026-01-01 00:00:00 UTC\\'"),
        "{sql}"
    );
    s.dataset.meta.maintenance = spec("bucket[8]");
    let p = project(&s, &plan, None).unwrap();
    assert!(p.surgical.is_none() && p.plan.rewrite == Rewrite::Full);
}
