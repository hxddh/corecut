//! 6.0: page indexes of query keys are read with the footers, kept as a
//! small optional archive table, and prune inside row groups in the
//! funnel.

use crate::common;

use std::path::Path;

use common::scan_local;
use corecut_core::archive;
use corecut_core::model::Dataset;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::funnel::QueryShape;
use corecut_core::sim::{SimPlan, project};
use corecut_testkit::{GenFile, parquet_gen, write_dir};

const ROWS: i64 = 10_000;
const PAGE: usize = 100;

/// Four files of one row group each: `id` sorted (100 pages of disjoint
/// ranges), `uid` scattered.
fn table(dir: &Path) {
    let mut rng = fastrand::Rng::with_seed(5);
    let files: Vec<GenFile> = (0..4)
        .map(|f| {
            let ids: Vec<i64> = (f * ROWS..(f + 1) * ROWS).collect();
            let uids: Vec<i64> = (0..ROWS).map(|_| rng.i64(0..1_000_000)).collect();
            GenFile::new(
                &format!("part-{f}.parquet"),
                parquet_gen::paged_file(&ids, &uids, ROWS as usize, PAGE),
            )
        })
        .collect();
    write_dir(dir, &files);
}

async fn scan(dir: &Path, keys: &[&str]) -> (Dataset, u64) {
    let (out, _) = scan_local(
        dir,
        &ScanOptions {
            keys: keys.iter().map(|k| k.to_string()).collect(),
            ..ScanOptions::default()
        },
    )
    .await;
    let gets = out.telemetry.get;
    (out.dataset, gets)
}

fn field(ds: &Dataset, path: &str) -> i32 {
    ds.fields.iter().find(|f| f.path == path).unwrap().field_id
}

#[tokio::test]
async fn key_columns_get_their_page_statistics() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let (ds, gets) = scan(d.path(), &["id", "uid"]).await;
    let (plain, plain_gets) = scan(d.path(), &[]).await;
    // Only declared keys: no page statistics without any.
    assert!(plain.pages.is_empty());
    // At most one more read per file for the page indexes.
    assert!(gets <= plain_gets + 4, "{gets} vs {plain_gets}");
    let (id, uid) = (field(&ds, "id"), field(&ds, "uid"));
    let of = |f: i32| {
        ds.pages
            .iter()
            .filter(|p| p.field_id == f)
            .collect::<Vec<_>>()
    };
    assert_eq!(of(id).len(), 4);
    assert_eq!(of(uid).len(), 4);
    for p in of(id) {
        assert_eq!(p.pages, (ROWS as usize / PAGE) as u32);
        // Sorted pages: a lookup reads about one of them.
        assert!(p.point_share < 0.03, "{p:?}");
    }
    for p in of(uid) {
        // Each page spans the chunk: a lookup reads nearly all of them.
        assert!(p.point_share > 0.9, "{p:?}");
    }
    // Nothing else.
    assert_eq!(ds.pages.len(), 8);
}

#[tokio::test]
async fn the_funnel_prunes_pages_inside_row_groups() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let (ds, _) = scan(d.path(), &["id", "uid"]).await;
    let cfg = RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    };
    let s = report::snapshot(ds, &cfg, None);
    let run = |q: &str| {
        let plan = SimPlan {
            query: q.parse::<QueryShape>().unwrap(),
            ..SimPlan::default()
        };
        project(&s, &plan, None).unwrap().funnel.unwrap()
    };
    let f = run("point:id");
    let names: Vec<&str> = f.stages.iter().map(|x| x.stage.as_str()).collect();
    assert_eq!(
        names,
        ["table", "partitions", "zone_maps", "pages", "indexes"]
    );
    let (zone, pages) = (&f.stages[2], &f.stages[3]);
    // A point lookup on the sorted key reads one file's row group, then
    // about one page of it.
    assert!(pages.before * 20 < zone.before, "{f:?}");
    assert!(f.read_before() <= pages.before);
    assert!(
        f.notes.iter().any(|n| n.contains("page indexes prune")),
        "{:?}",
        f.notes
    );
    assert!(!f.notes.iter().any(|n| n.contains("not modelled")));
    // A range reads its width besides.
    let r = run("range:id:10");
    assert!(r.stages[3].before > pages.before && r.stages[3].before <= r.stages[2].before);
    // The scattered column's pages prune nothing.
    let u = run("point:uid");
    assert!(
        u.stages[3].before as f64 >= 0.9 * u.stages[2].before as f64,
        "{u:?}"
    );
    // Sorted by it, its pages are too: a lookup reads its page of the
    // row group (pages of today's rows).
    let sorted = project(
        &s,
        &SimPlan {
            order_by: vec!["uid".into()],
            query: "point:uid".parse().unwrap(),
            ..SimPlan::default()
        },
        None,
    )
    .unwrap()
    .funnel
    .unwrap();
    assert!(
        sorted.stages[3].after * 20 < sorted.stages[2].after,
        "{sorted:?}"
    );
    assert!(sorted.read_after() < u.read_after());
    // Per predicate, additively.
    let m = run("point:id,point:uid");
    assert!(m.predicates.iter().all(|p| p.pages_before.is_some()));
    // Without page statistics the funnel keeps its four stages.
    let (bare, _) = scan(d.path(), &[]).await;
    let s2 = report::snapshot(bare, &cfg, None);
    let plan = SimPlan {
        query: "point:id".parse().unwrap(),
        ..SimPlan::default()
    };
    let f2 = project(&s2, &plan, None).unwrap().funnel.unwrap();
    let names: Vec<&str> = f2.stages.iter().map(|x| x.stage.as_str()).collect();
    assert_eq!(names, ["table", "partitions", "zone_maps", "indexes"]);
    assert!(
        f2.notes.iter().any(|n| n.contains("not modelled")),
        "{:?}",
        f2.notes
    );
    assert!(f.read_before() < f2.read_before());
}

#[tokio::test]
async fn page_statistics_round_trip_as_an_optional_table() {
    let d = tempfile::tempdir().unwrap();
    table(d.path());
    let (ds, _) = scan(d.path(), &["id"]).await;
    let s = report::snapshot(ds, &RuleConfig::default(), None);
    assert!(!s.dataset.pages.is_empty());
    let bytes = archive::write(&s, None).unwrap();
    let a = archive::read(bytes.clone().into()).unwrap();
    assert_eq!(a.snapshot.dataset.pages, s.dataset.pages);
    assert!(
        a.manifest
            .entries
            .iter()
            .any(|e| e.path == "tables/chunk_pages.parquet")
    );
    // Deterministic.
    assert_eq!(archive::write(&a.snapshot, None).unwrap(), bytes);

    // Without page statistics, no table.
    let (bare, _) = scan(d.path(), &[]).await;
    let s = report::snapshot(bare, &RuleConfig::default(), None);
    let a = archive::read(archive::write(&s, None).unwrap().into()).unwrap();
    assert!(a.snapshot.dataset.pages.is_empty());
    assert!(
        !a.manifest
            .entries
            .iter()
            .any(|e| e.path.contains("chunk_pages"))
    );

    // A slice keeps the page statistics of its files only.
    let (ds, _) = scan(d.path(), &["id"]).await;
    let s = report::snapshot(ds, &RuleConfig::default(), None);
    let one: std::collections::BTreeSet<u64> = [s.dataset.files[0].file_id].into();
    let sub = corecut_core::scope::subset(&s, &one);
    assert!(!sub.dataset.pages.is_empty());
    assert!(sub.dataset.pages.iter().all(|p| one.contains(&p.file_id)));
}

/// A wide file: only the key column's page index is read, in at most two
/// more reads a file (its ColumnIndex and OffsetIndex lie apart, past the
/// footer's tail), and the rows kept are the key's only.
#[tokio::test]
async fn a_wide_file_reads_its_key_page_index_only() {
    let d = tempfile::tempdir().unwrap();
    let wide = parquet_gen::wide_file(3_000, 2);
    let files: Vec<GenFile> = (0..10)
        .map(|i| GenFile::new(&format!("part-{i}.parquet"), wide.clone()))
        .collect();
    write_dir(d.path(), &files);
    let key = "a_rather_long_column_name_number_00007";
    let (ds, gets) = scan(d.path(), &[key]).await;
    let (_, plain) = scan(d.path(), &[]).await;
    println!("wide: {gets} reads with the key, {plain} without");
    assert!(gets <= plain + 2 * 10, "{gets} vs {plain}");
    let id = field(&ds, key);
    assert_eq!(ds.pages.len(), 10);
    assert!(ds.pages.iter().all(|p| p.field_id == id && p.pages == 1));
}
