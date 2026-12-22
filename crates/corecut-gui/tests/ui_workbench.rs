//! The workbench from the window: the scope bar and its partition picker,
//! view 3 (forensics), the fragment matrix, a surgical rewrite and the
//! pruning funnel, in the views' causal order (mod+1 … mod+5).

mod support;

use std::time::Duration;

use corecut_core::scope::Scope;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

/// Four daily partitions: two shuffled by `spark`, two sorted by `duckdb`.
fn table(dir: &std::path::Path) {
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            let shuffled = p < 2;
            let v: Vec<i64> = (0..800)
                .map(|i| {
                    let (g, j) = (i / 100, i % 100);
                    if shuffled { j * 8 + g } else { g * 100 + j }
                })
                .collect();
            GenFile::new(
                &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                parquet_gen::int_file_by(
                    &v,
                    4,
                    100,
                    if shuffled { "spark 3.5" } else { "duckdb 1.4" },
                ),
            )
        })
        .collect();
    write_dir(dir, &files);
}

#[test]
fn scopes_forensics_matrix_and_surgery() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    table(&data);
    let arc = archive_of(&data, &t.path().join("w.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    let mut app = linux_app();
    let bridge = corecut_gui::bridge;

    // The scope button: the whole table, then only the files to rewrite.
    app.wait_for("id:scope").unwrap();
    app.wait_for("text:Whole table").unwrap();
    app.press("id:scope").unwrap();
    app.press("id:scope-dirty").unwrap();
    app.wait_for("id:scope-reset").unwrap();
    assert_eq!(bridge().state().scope, Scope::Dirty);
    assert_eq!(bridge().state().scope_summary.unwrap().files, 2);
    // A dirty partition, from the same list.
    app.press("id:scope").unwrap();
    app.wait_for("text:Partitions · 4").unwrap();
    app.press("id:partition-dt=2026-01-01").unwrap();
    app.wait_until("a partition", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(r#"{"dt":"2026-01-01"}"#.into())
    })
    .unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for_gone("id:scope-reset", Duration::from_secs(5))
        .unwrap();
    // A clean partition is listed too.
    app.press("id:scope").unwrap();
    app.press("id:partition-dt=2026-01-04").unwrap();
    app.wait_until("a clean partition", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(r#"{"dt":"2026-01-04"}"#.into())
    })
    .unwrap();
    app.wait_for("text:dt=2026-01-04").unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for_gone("id:scope-reset", Duration::from_secs(5))
        .unwrap();

    // The Partitions page: pick one, show only it.
    app.press("id:nav-partitions").unwrap();
    app.wait_for("id:partitions-table").unwrap();
    app.press("text:dt=2026-01-03").unwrap();
    app.press("id:part-scope").unwrap();
    app.wait_until("the picked partition", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(r#"{"dt":"2026-01-03"}"#.into())
    })
    .unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for_gone("id:scope-reset", Duration::from_secs(5))
        .unwrap();

    // Writers & history: both writers, no pinned refs; one writer alone.
    app.press("id:nav-forensics").unwrap();
    app.wait_for("id:forensics").unwrap();
    app.wait_for("text:Writers · overlap on id").unwrap();
    app.wait_for("id:fx-no-pins").unwrap();
    app.wait_for("text:duckdb 1.4").unwrap();
    assert_eq!(bridge().forensics().unwrap().cohorts.len(), 2);
    app.press("text:spark 3.5").unwrap();
    app.press("id:writer-scope").unwrap();
    app.wait_until("writer scope", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Writer("spark 3.5".into())
    })
    .unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_until("whole table", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::All
    })
    .unwrap();

    // Fragments: a fragment's partition scopes the dataset.
    app.press("id:nav-skyline").unwrap();
    app.press("id:mode-matrix").unwrap();
    app.wait_for("id:matrix").unwrap();
    app.wait_for("id:mx-no-index").unwrap();
    let frag = bridge().matrix().unwrap().fragments[0].clone();
    app.press(&format!("id:fragment-partition-{}", frag.fragment_id))
        .unwrap();
    app.wait_until("fragment's partition", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(frag.partition.clone().unwrap())
    })
    .unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for_gone("id:scope-reset", Duration::from_secs(5))
        .unwrap();
    app.press("id:mode-matrix").unwrap();
    app.wait_for("id:matrix").unwrap();
    app.press("id:mode-zones").unwrap();
    app.wait_for("id:zone-strip").unwrap();

    // The fix plan: rewrite only what needs it, model a range query.
    app.press("id:nav-simulator").unwrap();
    app.press("id:order-id").unwrap();
    app.press("id:plan-more").unwrap();
    app.press("id:rewrite-dirty").unwrap();
    app.wait_for("id:surgical").unwrap();
    app.press("id:query-range-10").unwrap();
    app.press("id:query-partition").unwrap();
    app.wait_for("id:funnel-partitions").unwrap();
    app.wait_for("text:2 · After partition pruning").unwrap();
    let p = bridge().state().plan;
    assert_eq!(p.query.range_pct, 10);
    assert!(p.query.partition_filter);
    let sql = bridge().script("duckdb", None).unwrap();
    assert!(sql.contains("WHERE (\"dt\" = "), "{sql}");
    let cmd = bridge().repro_command();
    assert!(
        cmd.contains("--rewrite dirty --query range:10+partition"),
        "{cmd}"
    );
    assert_finite_layout(&app);

    // A scope narrows the plan, and says so.
    app.press("id:scope").unwrap();
    app.press("id:partition-dt=2026-01-01").unwrap();
    app.wait_for("text:Current scope").unwrap();
    app.wait_for("id:sim-scope").unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for("text:Whole table").unwrap();

    app.press("id:nav-diff").unwrap();
    app.wait_for("id:pick-diff").unwrap();
    app.press_key("mod+1").unwrap();
    app.wait_for("id:telemetry").unwrap();

    // Settings (mod+,): the language changes at once, everywhere.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:settings").unwrap();
    app.press("id:language").unwrap();
    app.press("text:简体中文").unwrap();
    app.wait_for("text:整张表").unwrap();
    // Settings is a window of its own on the desktop.
    close_settings(&mut app);
    app.press("id:nav-forensics").unwrap();
    app.wait_for("text:写入方 · id 的重叠度").unwrap();
    app.press_key("mod+,").unwrap();
    app.press("id:language").unwrap();
    app.press("text:English").unwrap();
    app.wait_for("text:Whole table").unwrap();
}
