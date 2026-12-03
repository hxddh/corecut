//! The four views, the drawer and the shortcuts, on a real snapshot.

mod support;

use std::time::Duration;

use support::*;

#[test]
fn four_views_drawer_and_shortcuts() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);
    let arc = archive_of(&data, &t.path().join("a.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );

    let mut app = app();
    // View 1: telemetry, columns, findings.
    app.wait_for("id:telemetry").unwrap();
    app.wait_for("id:health").unwrap();
    app.wait_for("id:column-id").unwrap();
    app.wait_for("id:finding-R3").unwrap();
    assert_finite_layout(&app);

    // A finding opens its evidence in the drawer.
    app.press("id:finding-R3").unwrap();
    app.wait_until("condition", Duration::from_secs(10), |s| {
        s.texts().iter().any(|t| t.contains("ev.r3"))
    })
    .unwrap();
    app.wait_for("id:drawer-result").unwrap();
    // A typed query runs in the sandbox.
    app.type_text("id:sql-input", "SELECT 41 + 1 AS answer")
        .unwrap();
    app.press("id:sql-run").unwrap();
    app.wait_for("text:answer").unwrap();
    app.wait_for("text:42").unwrap();
    // Esc in the field edits, it does not close: the Close button does.
    app.press_key("escape").unwrap();
    app.wait_for("id:drawer-result").unwrap();
    app.press("id:drawer-close").unwrap();
    app.wait_for_gone("id:drawer-result", Duration::from_secs(5))
        .unwrap();

    // View 2 by shortcut: spans and a skyline with finite geometry.
    app.press_key("mod+2").unwrap();
    app.wait_for("id:skyline").unwrap();
    app.wait_for("id:zone-strip").unwrap();
    app.press("id:span-0-0").unwrap();
    app.wait_for("id:picked").unwrap();
    assert_finite_layout(&app);

    // View 3: choose a sort column; stage 1 answers at once.
    app.press_key("mod+4").unwrap();
    app.wait_for("id:order-id").unwrap();
    app.press("id:order-id").unwrap();
    app.wait_for("id:cmp-scan").unwrap();
    app.wait_for("text:ESTIMATED").unwrap();
    // Stage 2 replaces the estimate with measurements.
    app.press("id:sample").unwrap();
    app.wait_until("condition", Duration::from_secs(30), |s| {
        s.texts().contains(&"MEASURED")
    })
    .unwrap();
    app.wait_for("id:sample-report").unwrap();
    // A script for the plan: Parquet offers its own dialects only.
    app.press("id:dialect-duckdb").unwrap();
    app.wait_until("condition", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.contains("ORDER BY \"id\""))
    })
    .unwrap();
    app.wait_for("id:dialect-spark").unwrap();
    assert_eq!(app.screen().count("id:dialect-iceberg"), Ok(0));
    assert_eq!(app.screen().count("id:dialect-lance-maintenance"), Ok(0));

    // View 4 without snapshots shows how to start.
    app.press_key("mod+5").unwrap();
    app.wait_for("id:pick-diff").unwrap();

    // Back to view 1 by the title bar.
    app.press("id:tab-overview").unwrap();
    app.wait_for("id:telemetry").unwrap();
    // A column row shows its EBSF and opens the column in the skyline.
    app.wait_for("id:ebsf-tag").unwrap();
    app.press("id:column-tag").unwrap();
    app.wait_for("id:skyline").unwrap();
    app.wait_until("condition", Duration::from_secs(5), |s| {
        s.texts().contains(&"tag")
    })
    .unwrap();

    // An Iceberg snapshot: its dialects, and the catalog table field keeps
    // what is typed (`text:` matches an input's text).
    let ice = t.path().join("ice");
    let (files, _) = corecut_testkit::iceberg_gen::reference_table_v2(&file_url(&ice));
    corecut_testkit::write_dir(&ice, &files);
    let ice_arc = archive_of(&ice, &t.path().join("ice.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(ice_arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    app.press_key("mod+4").unwrap();
    app.wait_for("id:dialect-iceberg").unwrap();
    app.wait_for("id:dialect-trino").unwrap();
    assert_eq!(app.screen().count("id:dialect-duckdb"), Ok(0));
    app.wait_for("id:table").unwrap(); // the default dialect is the catalog's
    app.type_text("id:table", "prod.db.events").unwrap();
    app.wait_for("text:prod.db.events").unwrap();
    app.press("id:dialect-spark").unwrap();
    app.wait_for_gone("id:table", Duration::from_secs(5))
        .unwrap();

    // Close (Ctrl/⌘ W) goes back to the empty view.
    app.press_key("mod+w").unwrap();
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
