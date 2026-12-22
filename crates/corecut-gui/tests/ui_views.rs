//! The pages, the evidence pane and the shortcuts, on a real archive.

mod support;

use std::time::Duration;

use support::*;

#[test]
fn pages_evidence_and_shortcuts() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);
    let arc = archive_of(&data, &t.path().join("a.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );

    let mut app = app();
    // The summary: the queries, the first problem, the health as a fact.
    app.wait_for("id:sidebar").unwrap();
    app.wait_for("id:telemetry").unwrap();
    app.wait_for("id:health").unwrap();
    app.wait_for("id:queries-input").unwrap();
    app.wait_for("id:health-only").unwrap();
    // The first thing to fix; the others are a press away.
    app.wait_for("id:finding-R4").unwrap();
    assert_eq!(app.screen().count("id:finding-R3"), Ok(0));
    assert_finite_layout(&app);

    // A finding opens on the Findings page: what, why, where, how to fix.
    app.press("id:all-findings").unwrap();
    app.press("id:finding-R3").unwrap();
    app.wait_for("id:finding-detail").unwrap();
    app.wait_for("id:finding-title").unwrap();
    app.wait_for("id:finding-columns-R3").unwrap();
    app.wait_for("id:sim-finding-R3").unwrap();
    // Its evidence: the SQL behind the number, editable.
    app.press("id:evidence-R3").unwrap();
    app.wait_until("evidence", Duration::from_secs(10), |s| {
        s.texts().iter().any(|t| t.contains("ev.r3"))
    })
    .unwrap();
    app.wait_for("id:drawer-result").unwrap();
    app.type_text("id:sql-input", "SELECT 41 + 1 AS answer")
        .unwrap();
    app.press("id:sql-run").unwrap();
    app.wait_for("text:answer").unwrap();
    app.wait_for("text:42").unwrap();
    // Esc in the editor leaves the pane open; its close button closes it.
    app.press_key("escape").unwrap();
    app.wait_for("id:drawer-result").unwrap();
    app.press("id:drawer-close").unwrap();
    app.wait_for_gone("id:drawer", Duration::from_secs(5))
        .unwrap();

    // mod+N follows the sidebar: no partitions here, so Zone Maps is 4th.
    assert_eq!(app.screen().count("id:nav-partitions"), Ok(0));
    app.press_key("mod+4").unwrap();
    app.wait_for("id:page-skyline").unwrap();
    // The strip is one chart (picking a span: ui_partitions, on a desktop).
    app.wait_for("id:zone-strip").unwrap();
    assert_finite_layout(&app);

    // The fix plan: sort by id, measure on a sample, the script.
    app.press_key("mod+6").unwrap();
    app.wait_for("id:page-simulator").unwrap();
    app.press("id:order-id").unwrap();
    app.wait_for("id:cmp-files").unwrap();
    app.wait_for("text:Estimated").unwrap();
    app.press("id:sample").unwrap();
    app.wait_for_within("text:Measured", Duration::from_secs(30))
        .unwrap();
    app.wait_for("id:sample-report").unwrap();
    app.press("id:script-toggle").unwrap();
    app.wait_until("script", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.contains("ORDER BY \"id\""))
    })
    .unwrap();
    // Parquet's one dialect is DuckDB (7.0).
    app.press("id:dialect").unwrap();
    app.wait_for("text:DuckDB").unwrap();
    assert!(!app.screen().shows("Spark SQL") && !app.screen().shows("Trino"));
    app.press_key("escape").unwrap();

    app.press_key("mod+7").unwrap();
    app.wait_for("id:pick-diff").unwrap();

    // Columns: a sortable table; the picked column opens in Zone Maps.
    app.press("id:nav-columns").unwrap();
    app.wait_for("id:columns-table").unwrap();
    app.wait_for("id:column-treemap").unwrap();
    app.press("id:columns-table >> text:tag").unwrap();
    app.press("id:col-open").unwrap();
    app.wait_for("id:page-skyline").unwrap();
    app.wait_until("tag in zone maps", Duration::from_secs(5), |_| {
        corecut_gui::bridge().state().column.as_deref() == Some("tag")
    })
    .unwrap();

    // An Iceberg table: the catalog's dialects, the table name field.
    let ice = t.path().join("ice");
    let (files, _) = corecut_testkit::iceberg_gen::reference_table_v2(&file_url(&ice));
    corecut_testkit::write_dir(&ice, &files);
    let ice_arc = archive_of(&ice, &t.path().join("ice.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(ice_arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    app.press("id:nav-simulator").unwrap();
    app.wait_for("text:Iceberg (Spark procedures)").unwrap();
    app.wait_for("id:table").unwrap(); // the default dialect is the catalog's
    app.type_text("id:table", "prod.db.events").unwrap();
    app.wait_for("text:prod.db.events").unwrap();
    // One dialect here too: Spark's was the same script (7.0).
    app.press("id:dialect").unwrap();
    app.wait_for("text:Iceberg (Spark procedures)").unwrap();
    assert!(!app.screen().shows("Spark SQL") && !app.screen().shows("Trino"));
    app.press_key("escape").unwrap();

    app.press_key("mod+shift+w").unwrap();
    app.wait_for("id:empty").unwrap();
}

fn file_url(p: &std::path::Path) -> String {
    let s = p.display().to_string().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{s}")
    } else {
        format!("file:///{s}")
    }
}
