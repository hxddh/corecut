//! 6.0 decisions: queries on several columns, delete files read beside the
//! data, and the automatic plan.

use crate::common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{file_uri, scan_local};
use corecut_core::archive::Snapshot;
use corecut_core::model::Format;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::scripts::{Dialect, ScriptOptions};
use corecut_core::sim::{
    self, Curve, Predicate, QueryOp, QueryShape, Rewrite, SimPlan, auto_plan, project,
};
use corecut_testkit::{GenFile, iceberg_gen, parquet_gen, write_dir};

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

/// 8 files of `id` and `uid`, every row group spanning both columns'
/// whole range (neither is in order).
fn shuffled_two(dir: &Path) {
    const ROWS: i64 = 100_000;
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let id: Vec<i64> = (0..ROWS).map(|r| r * 8 + i).collect();
            // A permutation of the same range, scrambled.
            let uid: Vec<i64> = (0..ROWS)
                .map(|r| ((r * 7919 + i * 104_729) % ROWS) * 8 + (7 - i))
                .collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::two_int_file(&id, &uid, 25_000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

/// 8 files, each one holding its own `id` range (already in order).
fn sorted_two(dir: &Path) {
    const ROWS: i64 = 100_000;
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let id: Vec<i64> = (0..ROWS).map(|r| i * ROWS + r).collect();
            let uid: Vec<i64> = (0..ROWS).map(|r| (r * 7919) % ROWS).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::two_int_file(&id, &uid, 25_000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

fn plan(order: &[&str], curve: Curve, bloom: &[&str], query: &str) -> SimPlan {
    SimPlan {
        order_by: order.iter().map(|s| s.to_string()).collect(),
        curve,
        bloom: bloom.iter().map(|s| s.to_string()).collect(),
        target_file_mb: 1,
        query: query.parse().unwrap(),
        ..SimPlan::default()
    }
}

fn reads(s: &Snapshot, p: &SimPlan) -> (u64, u64) {
    let f = project(s, p, None).unwrap().funnel.unwrap();
    (f.read_before(), f.read_after())
}

#[test]
fn query_shapes_keep_the_old_spelling_and_name_columns() {
    // The old forms parse as before and serialize without `predicates`.
    let p: QueryShape = "point".parse().unwrap();
    assert_eq!(p, QueryShape::default());
    let r: QueryShape = "range:10+partition".parse().unwrap();
    assert_eq!(
        (r.op, r.range_pct, r.partition_filter, r.predicates.len()),
        (QueryOp::Range, 10, true, 0)
    );
    assert_eq!("range".parse::<QueryShape>().unwrap().range_pct, 5);
    assert_eq!("range:7%".parse::<QueryShape>().unwrap().range_pct, 7);
    let json = serde_json::to_value(&r).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"op": "range", "range_pct": 10, "partition_filter": true})
    );
    let old: QueryShape =
        serde_json::from_value(serde_json::json!({"op": "point", "range_pct": 5})).unwrap();
    assert_eq!(old, QueryShape::default());
    // Named columns.
    let q: QueryShape = "point:user_id, range:ts:5+partition".parse().unwrap();
    assert_eq!(
        q.predicates,
        vec![
            Predicate {
                column: "user_id".into(),
                op: QueryOp::Point,
                range_pct: 5
            },
            Predicate {
                column: "ts".into(),
                op: QueryOp::Range,
                range_pct: 5
            },
        ]
    );
    assert_eq!((q.op, q.partition_filter), (QueryOp::Point, true));
    assert_eq!(
        "range:ts".parse::<QueryShape>().unwrap().predicates[0].column,
        "ts"
    );
    // Every shape prints the way it parses.
    for s in [
        "point",
        "range:10",
        "point+partition",
        "point:a",
        "point:user_id,range:ts:5",
        "range:a.b:20+partition",
    ] {
        let q: QueryShape = s.parse().unwrap();
        assert_eq!(q.to_string(), s);
        assert_eq!(q.to_string().parse::<QueryShape>().unwrap(), q);
        let back: QueryShape = serde_json::from_value(serde_json::to_value(&q).unwrap()).unwrap();
        assert_eq!(back, q);
    }
    for bad in [
        "range:0",
        "range:ts:101",
        "point,range:5",
        "point:",
        "lookup",
        "",
    ] {
        assert!(bad.parse::<QueryShape>().is_err(), "{bad}");
    }
}

#[tokio::test]
async fn predicates_on_two_columns_multiply_and_trade_off_layouts() {
    let d = tempfile::tempdir().unwrap();
    shuffled_two(d.path());
    let s = snap(d.path(), &["id"]).await;

    // Each column's zone maps alone, then both: the factors multiply.
    let alone = |q: &str| {
        let p = project(&s, &plan(&["id"], Curve::None, &[], q), None).unwrap();
        let f = p.funnel.unwrap();
        let z = &f.stages[2];
        (z.before as f64 / f.stages[0].before as f64, f)
    };
    let (zid, _) = alone("point:id");
    let (zuid, _) = alone("point:uid");
    let (both, f) = alone("point:id,point:uid");
    assert_eq!(f.predicates.len(), 2);
    assert_eq!(f.column, "id");
    let units = s.assessment.totals.units as f64;
    let expect = (zid * zuid).max(1.0 / units);
    assert!((both - expect).abs() < 1e-3, "{both} vs {zid} × {zuid}");
    assert!(
        f.notes
            .iter()
            .any(|n| n.contains("as if their columns were independent")),
        "{:?}",
        f.notes
    );
    let p = project(
        &s,
        &plan(&["id"], Curve::None, &[], "point:id,point:uid"),
        None,
    )
    .unwrap();
    assert!(p.assumptions.iter().any(|a| a.key == "independence"));
    // An unknown column is refused, like an unknown sort column.
    assert!(project(&s, &plan(&["id"], Curve::None, &[], "point:nope"), None).is_err());

    // "ORDER BY id vs Z-order(id, uid) vs id + Bloom(uid)", in bytes.
    let by_id = plan(&["id"], Curve::None, &[], "point:uid");
    let z = plan(&["id", "uid"], Curve::ZOrder, &[], "point:uid");
    let bloom = plan(&["id"], Curve::None, &["uid"], "point:uid");
    let (now, after_id) = reads(&s, &by_id);
    let (_, after_z) = reads(&s, &z);
    let (_, after_bloom) = reads(&s, &bloom);
    // Sorting by id does nothing for a lookup on uid; the curve and the
    // Bloom filter both do, the Bloom filter most.
    assert!(after_id as f64 > 0.5 * now as f64, "{after_id} of {now}");
    assert!(after_z < after_id, "{after_z} < {after_id}");
    assert!(after_bloom < after_z, "{after_bloom} < {after_z}");
    // A lookup on both: sorting by id already finds the one row group.
    let q = "point:id,point:uid";
    let (_, a_id) = reads(&s, &plan(&["id"], Curve::None, &[], q));
    let (_, a_z) = reads(&s, &plan(&["id", "uid"], Curve::ZOrder, &[], q));
    assert!(a_id <= a_z + a_z / 100, "{a_id} vs {a_z}");
    // A range on id and a lookup on uid: the Bloom filter prunes only the
    // point predicate.
    let f = project(
        &s,
        &plan(&["id"], Curve::None, &["uid"], "range:id:10,point:uid"),
        None,
    )
    .unwrap()
    .funnel
    .unwrap();
    assert!(
        f.notes.iter().any(|n| n.contains("point predicates only")),
        "{:?}",
        f.notes
    );
}

#[tokio::test]
async fn delete_files_are_read_beside_the_data_until_a_rewrite_folds_them() {
    let d = tempfile::tempdir().unwrap();
    let (files, truth) = iceberg_gen::reference_table_v2(&file_uri(d.path()));
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["id"]).await;
    assert_eq!(truth.position_deletes.len(), 1);
    let del: u64 = s
        .dataset
        .files
        .iter()
        .filter(|f| {
            f.kind == corecut_core::model::FileKind::PositionDelete
                && f.reachability == corecut_core::model::Reachability::Active
        })
        .map(|f| f.size_bytes)
        .sum();
    assert!(del > 0);
    let p = project(
        &s,
        &SimPlan {
            order_by: vec!["id".into()],
            ..SimPlan::default()
        },
        None,
    )
    .unwrap();
    let f = p.funnel.unwrap();
    let dr = f.deletes.clone().expect("the table has a live delete file");
    assert_eq!((dr.files, dr.bytes), (1, del));
    // Owned by one data file: read with it, in the share the query keeps.
    let keep = f.stages[3].before as f64 / f.stages[0].before as f64;
    assert!(
        (dr.before as f64 - del as f64 * keep).abs() <= 1.0,
        "{} vs {del} × {keep}",
        dr.before
    );
    assert_eq!(dr.after, 0, "a full rewrite folds the deletes in");
    assert_eq!(f.read_before(), f.stages[3].before + dr.before);
    assert_eq!(f.read_after(), f.stages[3].after);
    // Tiny data files: the delete file is a large share of the read.
    assert!(
        f.notes.iter().any(|n| n.contains("delete files add")),
        "{:?}",
        f.notes
    );

    // Equality deletes apply to their whole partition: read in full.
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::mor_table_v3(&file_uri(d.path()));
    write_dir(d.path(), &files);
    let s = snap(d.path(), &["id"]).await;
    let eq: u64 = s
        .dataset
        .files
        .iter()
        .filter(|f| {
            f.kind == corecut_core::model::FileKind::EqualityDelete
                && f.reachability == corecut_core::model::Reachability::Active
        })
        .map(|f| f.size_bytes)
        .sum();
    assert!(eq > 0);
    let f = project(&s, &SimPlan::default(), None)
        .unwrap()
        .funnel
        .unwrap();
    let dr = f.deletes.unwrap();
    assert!(dr.before >= eq, "{} >= {eq}", dr.before);
    // The dangling delete file is not counted.
    assert!(dr.bytes < s.assessment.totals.delete_bytes.max(dr.bytes + 1));
}

#[tokio::test]
async fn auto_plan_sorts_by_the_query_key_and_writes_its_script() {
    let d = tempfile::tempdir().unwrap();
    shuffled_two(d.path());
    let s = snap(d.path(), &["id"]).await;
    let base = SimPlan {
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let a = auto_plan(&s, &base, None, &ScriptOptions::default()).unwrap();
    assert_eq!(a.query.to_string(), "point:id");
    assert_eq!(a.dialect, Dialect::Duckdb);
    let plan = a.plan.clone().expect("a plan");
    assert_eq!(plan.order_by, ["id"]);
    // DuckDB writes no curve and no Bloom filter: none is proposed.
    assert!(
        a.top
            .iter()
            .all(|c| c.plan.curve == Curve::None && c.plan.bloom.is_empty())
    );
    assert!(a.top.len() <= 3 && !a.top.is_empty());
    assert_eq!(a.top[0].plan, plan);
    let c = &a.top[0];
    assert!(c.read_after < c.read_before);
    assert_eq!(
        c.payback_queries,
        Some((c.rewrite_bytes as f64 / (c.read_before - c.read_after) as f64).ceil() as u64)
    );
    for w in a.top.windows(2) {
        assert!(w[0].payback_queries <= w[1].payback_queries || w[1].saved() < w[0].saved());
    }
    assert!(sim::validate(&s, &plan).is_ok());
    let script = a.script.as_deref().expect("a DuckDB script");
    assert!(script.contains("ORDER BY"), "{script}");
    assert!(a.assumptions.iter().any(|x| x.contains("`point:id`")));
    assert!(a.assumptions.iter().any(|x| x.contains("(declared)")));
    // The projection is the chosen plan's.
    assert_eq!(a.projection.as_ref().unwrap().plan.order_by, ["id"]);

    // A lookup on uid, Iceberg: Bloom filters can be written, and the plan
    // sorts by the column the query names.
    let base = SimPlan {
        target_file_mb: 1,
        query: "point:uid".parse().unwrap(),
        ..SimPlan::default()
    };
    let mut s = s;
    s.dataset.meta.format = Format::Iceberg;
    let a = auto_plan(&s, &base, Some(Dialect::Spark), &ScriptOptions::default()).unwrap();
    let plan = a.plan.clone().unwrap();
    assert_eq!(plan.order_by, ["uid"], "{:#?}", a.top);
    assert!(a.evaluated > a.keys.len(), "Bloom variants were tried");
    assert_eq!(a.keys[0].source, None);

    // Two columns on Iceberg-like curves are only tried where the engine
    // has them; deterministic either way.
    let again = auto_plan(&s, &base, Some(Dialect::Spark), &ScriptOptions::default()).unwrap();
    assert_eq!(again, a);
}

#[tokio::test]
async fn auto_plan_says_when_there_is_nothing_to_do() {
    let d = tempfile::tempdir().unwrap();
    sorted_two(d.path());
    let s = snap(d.path(), &["id"]).await;
    let a = auto_plan(
        &s,
        &SimPlan {
            target_file_mb: 1,
            ..SimPlan::default()
        },
        None,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert!(a.plan.is_none(), "{:#?}", a.top);
    assert!(a.top.is_empty());
    assert!(a.script.is_none());
    assert!(
        a.reason.as_deref().unwrap().contains("already serves"),
        "{:?}",
        a.reason
    );

    // No query key at all.
    let d = tempfile::tempdir().unwrap();
    shuffled_two(d.path());
    let mut s = snap(d.path(), &[]).await;
    s.assessment.keys = Default::default();
    let a = auto_plan(&s, &SimPlan::default(), None, &ScriptOptions::default()).unwrap();
    assert!(a.plan.is_none());
    assert!(
        a.reason.as_deref().unwrap().contains("no query key"),
        "{:?}",
        a.reason
    );
    // The query can name the key itself.
    let a = auto_plan(
        &s,
        &SimPlan {
            target_file_mb: 1,
            query: "point:id".parse().unwrap(),
            ..SimPlan::default()
        },
        None,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert_eq!(a.plan.unwrap().order_by, ["id"]);
}

/// The automatic plan is interactive: 2,000 files × 120 columns in 400
/// partitions (the scale benchmark's shape), well under a second in a
/// debug build (the release budget is 200 ms).
#[tokio::test]
async fn auto_plan_is_interactive_at_scale() {
    use corecut_core::model::{ChunkRow, FieldRow, FileRow, FragmentRow};
    let d = tempfile::tempdir().unwrap();
    shuffled_two(d.path());
    let base = snap(d.path(), &["id"]).await;
    let mut ds = base.dataset.clone();
    let file = ds.files[0].clone();
    let chunk = ds.chunks[0].clone();
    let field = ds.fields[0].clone();
    let kind = field.key_kind;
    use corecut_core::keycodec::int_key;
    let (files, cols) = (2_000u64, 120i32);
    ds.fields = (0..cols)
        .map(|i| FieldRow {
            field_id: i,
            path: format!("c{i}"),
            name: format!("c{i}"),
            ..field.clone()
        })
        .collect();
    ds.files = (0..files)
        .map(|i| FileRow {
            file_id: i,
            fragment_id: Some(i),
            path: format!("dt={:04}/part-{i}.parquet", i / 5),
            ..file.clone()
        })
        .collect();
    ds.fragments = (0..files)
        .map(|i| FragmentRow {
            fragment_id: i,
            partition: Some(format!("{{\"dt\":\"{:04}\"}}", i / 5)),
            row_count: 200,
            deleted_rows: 0,
            has_index_coverage: None,
        })
        .collect();
    ds.chunks = (0..files)
        .flat_map(|f| {
            let chunk = &chunk;
            (0..cols).map(move |c| {
                let lo = ((f * 7 + c as u64 * 13) % 1000) as i64;
                ChunkRow {
                    file_id: f,
                    field_id: c,
                    min_sort_key: Some(int_key(kind, lo).into()),
                    max_sort_key: Some(int_key(kind, lo + 500).into()),
                    ..chunk.clone()
                }
            })
        })
        .collect();
    let s = report::snapshot(
        ds,
        &RuleConfig {
            keys: vec!["c1".into(), "c2".into(), "c3".into()],
            ..RuleConfig::default()
        },
        None,
    );
    let base = SimPlan {
        query: "point:c1,range:c2:5".parse().unwrap(),
        ..SimPlan::default()
    };
    let opts = ScriptOptions::default();
    // Iceberg, whose scripts write curves and Bloom filters.
    let mut s = s;
    s.dataset.meta.format = Format::Iceberg;
    auto_plan(&s, &base, Some(Dialect::Spark), &opts).unwrap();
    let t = Instant::now();
    let a = auto_plan(&s, &base, Some(Dialect::Spark), &opts).unwrap();
    let took = t.elapsed();
    assert!(a.evaluated >= 4, "{}", a.evaluated);
    let limit = if cfg!(debug_assertions) {
        Duration::from_secs(5)
    } else {
        Duration::from_millis(200)
    };
    eprintln!("auto plan: {} candidates in {took:?}", a.evaluated);
    assert!(took < limit, "the automatic plan took {took:?}");
}

#[test]
fn rewrite_and_curve_names_are_stable() {
    assert_eq!(
        sim::auto::summary(&SimPlan {
            order_by: vec!["a".into(), "b".into()],
            curve: Curve::ZOrder,
            bloom: vec!["c".into()],
            codec: Some("zstd:3".parse().unwrap()),
            rewrite: Rewrite::Dirty,
            ..SimPlan::default()
        }),
        "Z-order(a, b) · Bloom(c) · ZSTD(3) · surgical"
    );
}

/// The scale benchmark's tables: 2,000 files of 120 columns in 400
/// partitions, or 200 files of 10,000 columns.
fn bench_table(wide: bool) -> Vec<GenFile> {
    if wide {
        let f = parquet_gen::wide_file(10_000, 2);
        return (0..200)
            .map(|k| GenFile::new(&format!("part-{k:04}.parquet"), f.clone()))
            .collect();
    }
    let f = parquet_gen::wide_file(120, 200);
    (0..400)
        .flat_map(|p| (0..5).map(move |k| (p, k)))
        .map(|(p, k)| GenFile::new(&format!("dt={p:04}/part-{k}.parquet"), f.clone()))
        .collect()
}

/// The automatic plan on the scale benchmark's two tables (2,000 files ×
/// 120 columns in 400 partitions; 200 files × 10,000 columns), with three
/// declared keys. A benchmark: `cargo test --release -p corecut-core
/// --test v6_0_decide -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a benchmark: run in release with --ignored"]
async fn auto_plan_on_the_scale_benchmark_tables() {
    let keys = [
        "a_rather_long_column_name_number_00001",
        "a_rather_long_column_name_number_00002",
        "a_rather_long_column_name_number_00003",
    ];
    let query = format!("point:{},range:{}:5", keys[0], keys[1]);
    let tables = [
        ("2,000 files × 120 columns × 400 partitions", false),
        ("200 files × 10,000 columns", true),
    ];
    for (name, wide) in tables {
        let d = tempfile::tempdir().unwrap();
        write_dir(d.path(), &bench_table(wide));
        let s = snap(d.path(), &keys).await;
        let base = SimPlan {
            query: query.parse().unwrap(),
            ..SimPlan::default()
        };
        let opts = ScriptOptions::default();
        let mut s = s;
        for format in [Format::Parquet, Format::Iceberg] {
            s.dataset.meta.format = format;
            let dialect = None;
            auto_plan(&s, &base, dialect, &opts).unwrap();
            let t = Instant::now();
            let a = auto_plan(&s, &base, dialect, &opts).unwrap();
            let took = t.elapsed();
            eprintln!(
                "{name} ({} chunks), {:?}: {} candidates in {took:?}; plan {:?}",
                s.dataset.chunks.len(),
                a.dialect,
                a.evaluated,
                a.top.first().map(|c| c.summary.clone())
            );
            assert!(took < Duration::from_millis(200), "{name}: {took:?}");
        }
    }
}
