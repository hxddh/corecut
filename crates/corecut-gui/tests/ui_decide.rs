//! The decision path: Delta read as plain Parquet from the scan options,
//! the recommended plan on the summary opened on the Fix Plan page, its
//! runners-up a press away, and a query on several columns.

mod support;

use std::time::Duration;

use corecut_core::sim::SimPlan;
use corecut_gui::bridge::Outcome;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use serde_json::{Value, json};
use support::*;

/// A Delta table of three files, one of them removed by the log.
fn delta_table(dir: &std::path::Path) {
    let file = |from: i64| parquet_gen::int_file(&(from..from + 100).collect::<Vec<_>>(), 4, 100);
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "tag", "type": "string", "nullable": true, "metadata": {}}]})
    .to_string();
    let add = |p: &str| json!({"add": {"path": p, "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true}});
    let lines = |v: &[Value]| {
        v.iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes()
    };
    write_dir(
        dir,
        &[
            GenFile::new(
                "_delta_log/00000000000000000000.json",
                lines(&[
                    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                    json!({"metaData": {"id": "t", "schemaString": schema, "partitionColumns": [], "configuration": {}}}),
                    add("a.parquet"),
                    add("b.parquet"),
                    add("c.parquet"),
                ]),
            ),
            GenFile::new(
                "_delta_log/00000000000000000001.json",
                lines(&[
                    json!({"remove": {"path": "a.parquet", "deletionTimestamp": 0, "dataChange": true}}),
                ]),
            ),
            GenFile::new("a.parquet", file(0)),
            GenFile::new("b.parquet", file(100)),
            GenFile::new("c.parquet", file(200)),
        ],
    );
}

/// Eight files of 100,000 ids each, interleaved, with a scattered `uid`:
/// sorting pays, and there is more than one way to sort.
fn interleaved(dir: &std::path::Path) {
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let ids: Vec<i64> = (0..100_000).map(|r| r * 8 + i).collect();
            let uids: Vec<i64> = ids.iter().map(|v| (v * 7_919) % 1_000_003).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::two_int_file(&ids, &uids, 100_000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

#[test]
fn recommended_plan_from_summary_to_fix_plan() {
    let t = tempfile::tempdir().unwrap();
    let delta = t.path().join("delta");
    delta_table(&delta);
    let data = t.path().join("data");
    interleaved(&data);
    let arc = archive_of(&data, &t.path().join("i.corecut"));
    let bridge = corecut_gui::bridge;

    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();

    // Scan options: a Delta table read as plain Parquet, as `--as-parquet`.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:settings").unwrap();
    app.press("id:settings-scanning").unwrap();
    app.press("id:opt-as-parquet").unwrap();
    close_settings(&mut app);
    app.type_text("id:uri", &delta.display().to_string())
        .unwrap();
    app.press("id:scan-uri").unwrap();
    app.wait_for("id:telemetry").unwrap();
    app.wait_until("scanned", Duration::from_secs(20), |_| {
        bridge().state().busy.is_empty()
    })
    .unwrap();
    let s = bridge().state();
    assert!(s.scan_options.as_parquet);
    // Every Parquet file, the removed one too.
    assert_eq!(s.dataset.unwrap().totals.active_data_files, 3);
    let cmd = bridge().repro_command();
    assert!(
        cmd.starts_with("corecut scan ")
            && cmd
                .contains(" --as-parquet -o <snapshot.corecut> && corecut sim <snapshot.corecut>"),
        "{cmd}"
    );

    // The summary recommends a plan for the query keys, with what it saves.
    assert_eq!(wait(bridge().open(arc)), Outcome::Applied);
    // Queries filter on both columns.
    bridge()
        .set_plan(SimPlan {
            target_file_mb: 1,
            query: "point:id,point:uid".parse().unwrap(),
            ..SimPlan::default()
        })
        .unwrap();
    app.press("id:nav-overview").unwrap();
    app.wait_for("id:recommended").unwrap();
    app.wait_for("id:recommended-gain").unwrap();
    let auto = bridge().auto_plan().unwrap().expect("a recommendation");
    let chosen = auto.plan.clone().expect("a plan");
    assert!(!chosen.order_by.is_empty(), "{chosen:?}");
    app.wait_for(&format!("text:Recommended: {}", auto.top[0].summary))
        .unwrap();

    // One press: the Fix Plan page with that plan.
    app.press("id:recommended-open").unwrap();
    app.wait_for("id:page-simulator").unwrap();
    app.wait_until("the recommended plan", Duration::from_secs(5), |_| {
        bridge().state().plan == chosen
    })
    .unwrap();
    app.wait_for("id:auto-plans").unwrap();
    app.wait_for("id:auto-plan-0").unwrap();
    app.wait_for("text:In use").unwrap();
    app.wait_for("id:auto-assumptions").unwrap();
    // The runner-up, a press away.
    assert!(auto.top.len() >= 2, "{:?}", auto.top);
    app.press("id:auto-use-1").unwrap();
    app.wait_until("the runner-up", Duration::from_secs(5), |_| {
        bridge().state().plan == auto.top[1].plan
    })
    .unwrap();
    // Back to the first.
    app.press("id:auto-use-0").unwrap();
    app.wait_until("the first again", Duration::from_secs(5), |_| {
        bridge().state().plan == chosen
    })
    .unwrap();

    // The funnel shows each column's own pruning.
    app.wait_for("id:funnel-predicates").unwrap();
    app.wait_for("id:funnel-pred-uid").unwrap();

    // Another query, as the CLI spells it.
    if app.screen().count("id:query-text") == Ok(0) {
        app.press("id:plan-more").unwrap();
    }
    app.wait_for("id:query-text").unwrap();
    app.clear("id:query-text").unwrap();
    app.type_text("id:query-text", "point:nope\n").unwrap();
    app.wait_for("id:query-error").unwrap();
    app.clear("id:query-text").unwrap();
    app.type_text("id:query-text", "point:id,range:uid:10")
        .unwrap();
    app.press("id:query-apply").unwrap();
    app.wait_until("the new query", Duration::from_secs(5), |_| {
        bridge().state().query_text == "point:id,range:uid:10"
    })
    .unwrap();
    let cmd = bridge().repro_command();
    assert!(cmd.contains("--query point:id,range:uid:10"), "{cmd}");
    assert!(cmd.contains("--key id"), "{cmd}");
    // The recommendation follows the query.
    app.wait_until("judged by the new query", Duration::from_secs(20), |_| {
        bridge()
            .auto_plan()
            .ok()
            .flatten()
            .is_some_and(|a| a.query.to_string() == "point:id,range:uid:10")
    })
    .unwrap();
    assert_finite_layout(&app);
}
