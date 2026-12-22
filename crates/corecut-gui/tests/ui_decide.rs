//! The decision path: Delta read as plain Parquet from the scan options,
//! the recommended plan on the summary opened on the Fix Plan page, its
//! runners-up a press away, and the queries it is judged by.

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

    // Without a query the summary checks the health and recommends nothing.
    assert_eq!(wait(bridge().open(arc)), Outcome::Applied);
    app.press("id:nav-overview").unwrap();
    app.wait_for("id:health-only").unwrap();
    assert_eq!(app.screen().count("id:recommended"), Ok(0));
    bridge()
        .set_plan(SimPlan {
            target_file_mb: 1,
            ..SimPlan::default()
        })
        .unwrap();
    // A value no file can hold: a plan gains it nothing, so no page
    // recommends one.
    ask(&mut app, "id = -5");
    app.wait_for("id:recommended-none").unwrap();
    app.press("id:nav-simulator").unwrap();
    app.wait_for("id:suggest-R3").unwrap();
    let _ = app.wait_for("id:suggest-auto");
    assert_eq!(app.screen().count("id:suggest-auto"), Ok(0));
    // Queries filter on both columns: a plan for them, with what it saves.
    ask(&mut app, "id = 42 AND uid = 7");
    app.wait_for("id:reads-1").unwrap();
    app.wait_for("id:recommended").unwrap();
    app.wait_for("id:recommended-gain").unwrap();
    let auto = bridge().auto_plan().unwrap().expect("a recommendation");
    let chosen = auto.plan.clone().expect("a plan");
    assert!(!chosen.order_by.is_empty(), "{chosen:?}");
    // The same number on every page.
    let saves = |s: &nsh_testing::Screen| {
        s.texts()
            .into_iter()
            .find(|t| t.starts_with("Saves "))
            .map(str::to_string)
    };
    app.wait_until("what it saves", Duration::from_secs(20), |s| {
        saves(s).is_some()
    })
    .unwrap();
    let on_summary = saves(app.screen());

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
    app.wait_until("one payback", Duration::from_secs(20), |s| {
        s.count("id:payback") == Ok(1) && saves(s) == on_summary
    })
    .unwrap();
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

    // Another query: the recommendation follows it.
    ask(&mut app, "uid = 7");
    app.wait_until("judged by the new query", Duration::from_secs(20), |_| {
        bridge().auto_plan().ok().flatten().is_some_and(|a| {
            a.query.to_string().contains("uid") && !a.query.to_string().contains("id:7,")
        })
    })
    .unwrap();
    assert_finite_layout(&app);
}
