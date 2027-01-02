//! Relayout simulator: stage 1 projection, stage 2 sampling, scripts.

use crate::common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{file_uri, scan_local};
use corecut_core::CoreError;
use corecut_core::archive::Snapshot;
use corecut_core::probe::local::LocalReader;
use corecut_core::probe::{Budget, ProbeCx};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::sample::{SampleOptions, run};
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{Basis, Curve, SimPlan, project};
use corecut_testkit::{GenFile, iceberg_gen, lance_gen, parquet_gen, write_dir};
use parquet::basic::Compression;
use tokio_util::sync::CancellationToken;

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

/// 8 files, every file spanning the whole id range.
fn shuffled_rows(dir: &Path, rows: i64, rows_per_group: usize) {
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let vals: Vec<i64> = (0..rows).map(|r| r * 8 + i).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&vals, 16, rows_per_group),
            )
        })
        .collect();
    write_dir(dir, &files);
}

fn shuffled(dir: &Path) {
    shuffled_rows(dir, 2000, 1000);
}

/// Large enough for several 1 MiB target files.
fn shuffled_large(dir: &Path) {
    shuffled_rows(dir, 400_000, 200_000);
}

fn plan(order: &[&str]) -> SimPlan {
    SimPlan {
        order_by: order.iter().map(|s| s.to_string()).collect(),
        target_file_mb: 1,
        ..SimPlan::default()
    }
}

#[tokio::test]
async fn stage1_projects_sorting_and_codec() {
    let d = tempfile::tempdir().unwrap();
    shuffled_large(d.path());
    let s = snap(d.path()).await;
    let p = project(&s, &plan(&["id"]), None).unwrap();
    assert_eq!(p.basis, Basis::Estimated);
    assert_eq!(p.before.files, 8);
    assert!(p.after.files > 1 && p.after.units > 1, "{:?}", p.after);
    let id = p.columns.iter().find(|c| c.path == "id").unwrap();
    assert_eq!(id.sort_position, Some(0));
    assert!(id.ebsf_after.unwrap() < id.ebsf_before.unwrap());
    assert!((id.ebsf_after.unwrap() - 1.0 / p.after.units as f64).abs() < 1e-9);
    assert!(p.payback_queries.is_some(), "{:?}", p.payback_note);

    let mut raw = plan(&["id"]);
    raw.codec = Some("uncompressed".parse().unwrap());
    let p2 = project(&s, &raw, None).unwrap();
    assert!(p2.columns.iter().all(|c| (c.gamma - 3.0).abs() < 1e-9));
    assert!(p2.after.data_bytes > p.after.data_bytes);

    // A tiny table collapses into one row group: sorting cannot help.
    let t = tempfile::tempdir().unwrap();
    shuffled(t.path());
    let tiny = snap(t.path()).await;
    let pt = project(&tiny, &plan(&["id"]), None).unwrap();
    assert_eq!(pt.after.units, 1);
    let tid = pt.columns.iter().find(|c| c.path == "id").unwrap();
    // Today a lookup reads one of the two row groups of each file; merged
    // into one there is nothing to skip, and the projection says so (7.0).
    assert!(tid.ebsf_before.unwrap() < 0.51);
    assert_eq!(tid.ebsf_after, Some(1.0));
    // One payback definition (7.0): what the query reads, and it still reads
    // the one row group there is.
    assert_eq!(pt.scan_bytes_after, Some(pt.after.data_bytes));
    assert!(pt.payback_queries.is_none() && pt.payback_note.is_some());

    // No sort column: the plan sorts by the query key and says so.
    let none = project(&s, &plan(&[]), None).unwrap();
    assert_eq!(none.plan.order_by, ["id"]);
    assert!(
        none.notes.iter().any(|n| n.contains("query key `id`")),
        "{:?}",
        none.notes
    );
    assert!(project(&s, &plan(&["nope"]), None).is_err());
    let mut bad = plan(&["id"]);
    bad.curve = Curve::ZOrder;
    assert!(project(&s, &bad, None).is_err(), "curves need two columns");
}

#[tokio::test]
async fn stage2_measures_the_rewrite() {
    let d = tempfile::tempdir().unwrap();
    shuffled_large(d.path());
    let s = snap(d.path()).await;
    let mut pl = plan(&["id"]);
    pl.codec = Some("zstd:3".parse().unwrap());
    pl.bloom = vec!["tag".into()];
    let cx = ProbeCx::unlimited();
    let (p, r) = run(
        &s,
        &pl,
        &SampleOptions {
            sample_mb: 64,
            source: None,
        },
        &LocalReader,
        &cx,
    )
    .await
    .unwrap();
    assert_eq!(p.basis, Basis::Measured);
    assert_eq!((r.sampled_files, r.sampled_row_groups), (8, 16));
    assert_eq!(r.sample_rows, 3_200_000);
    assert_eq!(
        cx.telemetry.snapshot().get,
        8 + 16,
        "one footer and one range per row group"
    );
    let sort = &r.sort[0];
    assert!(
        sort.ebsf_opt.unwrap() < sort.ebsf_base.unwrap() / 4.0,
        "{sort:?}"
    );
    assert!(r.bloom_bytes > 0);
    let id = p.columns.iter().find(|c| c.path == "id").unwrap();
    let gamma = r.columns.iter().find(|c| c.path == "id").unwrap().gamma;
    assert!(
        (id.gamma - gamma).abs() < 1e-12,
        "the projection uses the measured γ"
    );
    assert!(id.ebsf_after.unwrap() < id.ebsf_before.unwrap());
}

/// The sample is written the way the table is: values stored without a
/// dictionary shrink, once sorted, as much as they do in the table.
#[tokio::test]
async fn stage2_encodes_the_sample_as_the_table_is() {
    use parquet::file::properties::WriterProperties;
    let write = |ids: &[i64]| {
        let col: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::Int64Array::from(ids.to_vec()));
        let batch = arrow_array::RecordBatch::try_from_iter([("id", col)]).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .set_max_row_group_row_count(Some(50_000))
            .build();
        let mut out = Vec::new();
        let mut w =
            parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        out
    };
    let bytes = |f: &[u8]| -> i64 {
        let md = parquet_gen::metadata(f);
        md.row_groups().iter().map(|g| g.compressed_size()).sum()
    };
    let mut ids: Vec<i64> = (0..200_000i64)
        .map(|r| (r * 48_271 * 7_919) % 1_000_000_007)
        .collect();
    let before = write(&ids);
    ids.sort_unstable();
    let want = bytes(&write(&ids)) as f64 / bytes(&before) as f64;
    assert!(want < 0.9, "{want}");
    let d = tempfile::tempdir().unwrap();
    write_dir(d.path(), &[GenFile::new("a.parquet", before)]);
    let s = snap(d.path()).await;
    let opts = SampleOptions {
        sample_mb: 64,
        source: None,
    };
    let cx = ProbeCx::unlimited();
    let (p, _) = run(&s, &plan(&["id"]), &opts, &LocalReader, &cx)
        .await
        .unwrap();
    let got = p.columns[0].gamma;
    assert!(
        (got - want).abs() < 0.03,
        "{got} measured, {want} in the table"
    );
}

#[tokio::test]
async fn stage2_budget_limits_the_sample() {
    let d = tempfile::tempdir().unwrap();
    shuffled(d.path());
    let s = snap(d.path()).await;
    let cx = ProbeCx::unlimited();
    let rg = s.assessment.totals.chunk_bytes / s.assessment.totals.units;
    let mb = 1;
    let (_, r) = run(
        &s,
        &plan(&["id"]),
        &SampleOptions {
            sample_mb: mb,
            source: None,
        },
        &LocalReader,
        &cx,
    )
    .await
    .unwrap();
    assert!(r.sampled_row_groups >= 2);
    assert!(r.sampled_row_groups * rg <= (mb << 20) + rg);
}

#[tokio::test]
async fn curves_cluster_two_columns() {
    let d = tempfile::tempdir().unwrap();
    shuffled(d.path());
    let s = snap(d.path()).await;
    for c in [Curve::ZOrder, Curve::Hilbert] {
        let mut pl = plan(&["id", "tag"]);
        pl.curve = c;
        let cx = ProbeCx::unlimited();
        let (p, r) = run(
            &s,
            &pl,
            &SampleOptions {
                sample_mb: 64,
                source: None,
            },
            &LocalReader,
            &cx,
        )
        .await
        .unwrap();
        let id = r.sort.iter().find(|x| x.path == "id").unwrap();
        assert!(
            id.ebsf_opt.unwrap() < id.ebsf_base.unwrap(),
            "{c:?}: {id:?}"
        );
        assert!(
            p.columns
                .iter()
                .filter(|c| c.sort_position.is_some())
                .count()
                == 2
        );
    }
}

#[tokio::test]
async fn stage2_cancels_promptly() {
    let d = tempfile::tempdir().unwrap();
    shuffled(d.path());
    let s = snap(d.path()).await;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let cx = ProbeCx::new(Budget::unlimited(), cancel);
    let t = Instant::now();
    let r = run(
        &s,
        &plan(&["id"]),
        &SampleOptions {
            sample_mb: 64,
            source: None,
        },
        &LocalReader,
        &cx,
    )
    .await;
    assert!(matches!(r, Err(CoreError::Cancelled)), "{r:?}");
    assert!(t.elapsed() < Duration::from_millis(100));
    assert_eq!(cx.telemetry.inflight(), 0);
}

#[tokio::test]
async fn lance_supports_stage1_only() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(d.path(), &files);
    let s = snap(d.path()).await;
    let p = project(&s, &SimPlan::default(), None).unwrap();
    // Compaction merges neighbours of the same index coverage: the two
    // fragments (one indexed, one not) stay, dead columns included.
    assert_eq!((p.before.units, p.after.units), (2, 2));
    assert!(s.assessment.totals.dead_column_bytes > 0);
    assert_eq!(p.freed.dead_column_bytes, 0);
    assert!(p.freed.orphan_bytes > 0);
    let cx = ProbeCx::unlimited();
    let r = run(
        &s,
        &SimPlan::default(),
        &SampleOptions {
            sample_mb: 8,
            source: None,
        },
        &LocalReader,
        &cx,
    )
    .await;
    assert!(matches!(r, Err(CoreError::Unsupported(_))));
    let script = emit(
        Dialect::LanceMaintenance,
        &s,
        &SimPlan::default(),
        &p,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert!(script.contains("ds.optimize.compact_files("));
    assert!(script.contains("materialize_deletions=True"));
    assert!(script.contains("ds.optimize.optimize_indices()"));
    assert!(script.contains("older_than=timedelta(hours=168)"));
    // Lance is not sorted: a whole-table sorted overwrite would drop its
    // indexes and versions.
    let col = s.assessment.columns[0].path.clone();
    let e = project(&s, &plan(&[col.as_str()]), None).unwrap_err();
    assert!(e.to_string().contains("no in-place sort"), "{e}");
    assert!(!script.contains("overwrite"), "{script}");
    assert!(
        emit(
            Dialect::Duckdb,
            &s,
            &SimPlan::default(),
            &p,
            &ScriptOptions::default()
        )
        .is_err()
    );
}

#[tokio::test]
async fn scripts_escape_hostile_names() {
    let d = tempfile::tempdir().unwrap();
    let col = "x'); DROP TABLE t; --\"`";
    write_dir(
        d.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::strings_file(
                col,
                &(0..100).map(|i| format!("v{i:03}")).collect::<Vec<_>>(),
                Compression::UNCOMPRESSED,
            ),
        )],
    );
    let s = snap(d.path()).await;
    let pl = SimPlan {
        order_by: vec![col.into()],
        bloom: vec![col.into()],
        ..SimPlan::default()
    };
    let p = project(&s, &pl, None).unwrap();
    let duck = emit(Dialect::Duckdb, &s, &pl, &p, &ScriptOptions::default()).unwrap();
    assert!(
        duck.contains("ORDER BY \"x'); DROP TABLE t; --\"\"`\""),
        "{duck}"
    );
    assert!(!duck.contains("DROP TABLE t;\n"));
    // Spark for plain Parquet is gone, and says what replaced it.
    let e = emit(Dialect::Spark, &s, &pl, &p, &ScriptOptions::default()).unwrap_err();
    assert!(e.to_string().contains("duckdb"), "{e}");
    let repro = ScriptOptions {
        repro: Some("corecut sim a.corecut --source s3://b/k?X-Amz-Signature=secret".into()),
        ..ScriptOptions::default()
    };
    let with_repro = emit(Dialect::Duckdb, &s, &pl, &p, &repro).unwrap();
    assert!(
        !with_repro.contains("secret"),
        "signatures are scrubbed from comments"
    );
}

#[tokio::test]
async fn iceberg_scripts() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&file_uri(d.path()));
    write_dir(d.path(), &files);
    let s = snap(d.path()).await;
    let mut pl = plan(&["id", "tag"]);
    pl.curve = Curve::ZOrder;
    pl.codec = Some("zstd:5".parse().unwrap());
    pl.bloom = vec!["tag".into()];
    let p = project(&s, &pl, None).unwrap();
    assert!(
        emit(Dialect::Iceberg, &s, &pl, &p, &ScriptOptions::default()).is_err(),
        "needs --table"
    );
    let opts = ScriptOptions {
        table: Some("prod.db.events".into()),
        ..ScriptOptions::default()
    };
    let ice = emit(Dialect::Iceberg, &s, &pl, &p, &opts).unwrap();
    for needle in [
        "ALTER TABLE `prod`.`db`.`events` SET TBLPROPERTIES",
        "'write.parquet.compression-level' = '5'",
        "'write.parquet.bloom-filter-enabled.column.tag' = 'true'",
        "CALL `prod`.system.rewrite_data_files(",
        "sort_order => 'zorder(id, tag)'",
        "CALL `prod`.system.rewrite_position_delete_files(table => 'db.events')",
        "CALL `prod`.system.expire_snapshots(",
        "CALL `prod`.system.remove_orphan_files(",
    ] {
        assert!(ice.contains(needle), "missing {needle}:\n{ice}");
    }
    let e = "trino".parse::<Dialect>().unwrap_err().to_string();
    assert!(e.contains("iceberg") && e.contains("spark"), "{e}");
}

/// Spec §7.1: stage 1 within 30 ms for 10 000 files × 200 columns (release
/// build; debug builds get a 10× allowance).
#[tokio::test]
async fn stage1_is_interactive_at_scale() {
    use corecut_core::model::*;
    use corecut_core::rules::{Assessment, ColumnStats, Totals};
    let d = tempfile::tempdir().unwrap();
    shuffled(d.path());
    let base = snap(d.path()).await;
    let mut ds = base.dataset.clone();
    let template = ds.files[0].clone();
    ds.files = (0..10_000u64)
        .map(|i| FileRow {
            file_id: i,
            size_bytes: 64 << 20,
            ..template.clone()
        })
        .collect();
    ds.chunks.clear();
    let col = base.assessment.columns[0].clone();
    let columns: Vec<ColumnStats> = (0..200)
        .map(|i| ColumnStats {
            field_id: i,
            path: format!("c{i}"),
            compressed_bytes: 3 << 30,
            ..col.clone()
        })
        .collect();
    let s = Snapshot {
        assessment: Assessment {
            columns,
            totals: Totals {
                active_data_files: 10_000,
                active_data_bytes: 640 << 30,
                chunk_bytes: 600 << 30,
                units: 40_000,
                rows: 10_000_000_000,
                ..base.assessment.totals.clone()
            },
            ..base.assessment.clone()
        },
        dataset: ds,
    };
    let pl = SimPlan {
        order_by: vec!["c7".into(), "c9".into()],
        curve: Curve::Hilbert,
        codec: Some("zstd:3".parse().unwrap()),
        bloom: vec!["c1".into()],
        target_file_mb: 512,
        ..SimPlan::default()
    };
    project(&s, &pl, None).unwrap();
    let t = Instant::now();
    let runs = 20;
    for _ in 0..runs {
        project(&s, &pl, None).unwrap();
    }
    let per = t.elapsed() / runs;
    let limit = if cfg!(debug_assertions) {
        Duration::from_millis(300)
    } else {
        Duration::from_millis(30)
    };
    assert!(per < limit, "stage 1 took {per:?}");
}
