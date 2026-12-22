//! 2.2 workbench craft: preferences and recent sources kept in the app's
//! storage, the quick switcher (mod+K), "Simulate fix" on a finding, the
//! one-bar drawer, segmented controls, the wide-table column list, native
//! context menus and Rescan & Compare.

mod support;

use std::time::Duration;

use nsh_testing::MemoryStorage;
use support::*;

#[test]
fn recent_sources_quick_switch_and_simulate_fix() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 2000);
    let arc = archive_of(&data, &t.path().join("s.corecut"));
    // A source opened in an earlier launch, kept in the app's storage.
    let kept = format!(
        r#"{{"appearance":"system","language":"system","scan":{{}},"recent":[{{"location":"{}","label":"s.corecut","kind":"archive","format":"parquet","opened_at_ms":1}}]}}"#,
        arc.display().to_string().replace('\\', "\\\\")
    );
    let storage = MemoryStorage::new([("corecut.prefs.v1".to_string(), kept)]);
    let mut app = linux_app_with(Some(storage.clone()));
    let bridge = corecut_gui::bridge;

    // The empty view lists it; one press opens it.
    app.wait_for("id:recent-0").unwrap();
    app.wait_for("text:s.corecut").unwrap();
    app.press("id:recent-0").unwrap();
    app.wait_for("id:telemetry").unwrap();

    // Overview: the finding offers its fix; its SQL label is not an id.
    app.wait_for("id:finding-R3").unwrap();
    app.press("id:finding-R3").unwrap();
    app.press("id:sim-finding-R3").unwrap();
    app.wait_until("simulator", Duration::from_secs(5), |_| {
        bridge().state().view == corecut_gui::bridge::View::Simulator
    })
    .unwrap();
    assert_eq!(bridge().state().plan.order_by, ["id"]);
    app.wait_for("id:projection").ok();

    // Segmented controls keep their ids.
    app.press("id:size-128").unwrap();
    app.wait_until("size", Duration::from_secs(5), |_| {
        bridge().state().plan.target_file_mb == 128
    })
    .unwrap();
    // The script starts folded to its header; it opens and folds again.
    assert_eq!(app.screen().count("id:script"), Ok(0));
    app.press("id:script-toggle").unwrap();
    app.wait_for("id:script").unwrap();
    app.press("id:script-toggle").unwrap();
    app.wait_for_gone("id:script", Duration::from_secs(5))
        .unwrap();

    // A column's chunks, from its context menu, in the editable drawer
    // (a column that cannot be sorted shows them on a plain press).
    app.press("id:nav-columns").unwrap();
    app.wait_for("id:columns-table").unwrap();
    app.right_click("id:columns-table >> text:tag").unwrap();
    app.choose_menu_item("Inspect Chunks in SQL").unwrap();
    app.wait_for("id:drawer-result").unwrap();
    app.wait_for("text:compressed_bytes").unwrap();
    app.type_text("id:sql-input", "SELECT 6 * 7 AS answer")
        .unwrap();
    app.press("id:sql-run").unwrap();
    app.wait_for("text:42").unwrap();

    // A column's context menu.
    app.right_click("id:columns-table >> text:id").unwrap();
    let menu = app.menu().expect("context menu");
    assert!(
        menu.iter()
            .any(|e| e.label == "Sort by Column in Simulator"),
        "{menu:?}"
    );
    app.choose_menu_item("Open in Zone Maps").unwrap();
    app.wait_for("id:zone-strip").unwrap();
    app.wait_for("id:axis").unwrap();

    // The quick switcher: the source opens it, as mod+K does.
    app.press("id:source").unwrap();
    app.wait_for("id:switch-input").unwrap();
    app.wait_for("id:switch-copy").unwrap();
    app.press_key("escape").unwrap();
    app.press_key("mod+k").unwrap();
    app.wait_for("id:switch-input").unwrap();
    let other = t.path().join("other");
    sorted(&other);
    app.type_text("id:switch-input", &format!("{}\n", other.display()))
        .unwrap();
    app.wait_until("other dataset", Duration::from_secs(20), |_| {
        bridge()
            .state()
            .source
            .is_some_and(|s| s.ends_with("other"))
    })
    .unwrap();

    // Both datasets are remembered, newest first.
    app.wait_until("recent kept", Duration::from_secs(5), |_| {
        storage
            .entries()
            .get("corecut.prefs.v1")
            .is_some_and(|v| v.contains("\"other\"") && v.contains("s.corecut"))
    })
    .unwrap();
    let v = storage.entries()["corecut.prefs.v1"].clone();
    assert!(
        v.find("other").unwrap() < v.find("s.corecut").unwrap(),
        "{v}"
    );
}
