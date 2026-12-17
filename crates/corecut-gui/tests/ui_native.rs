//! Native Shell 0.10's native parts, on a desktop: drags between the pages
//! (a partition onto the scope and into the evidence pane, a column onto
//! Compare), the evidence pane's find bar, the saved report shown in the
//! file manager, the keys menus and Settings read from the keymap, and the
//! mouse's back button.

mod support;

use std::time::Duration;

use corecut_testkit::{GenFile, parquet_gen, write_dir};
use nsh_core::file_dialog::FileRequest;
use nsh_core::geometry::{point, px};
use support::*;

/// Four Hive partitions, rows shuffled across the row groups of each.
fn partitioned(dir: &std::path::Path) {
    let groups = 6usize;
    let v: Vec<i64> = (0..groups * 100)
        .map(|i| ((i % 100) * groups + i / 100) as i64)
        .collect();
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            GenFile::new(
                &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                parquet_gen::int_file(&v, 4, 100),
            )
        })
        .collect();
    write_dir(dir, &files);
}

/// The middle of what `selector` names, in the root's points.
fn middle(app: &nsh_testing::Headless, selector: &str) -> (f32, f32) {
    let l = app
        .screen()
        .layout(selector)
        .unwrap()
        .unwrap_or_else(|| panic!("{selector} is not on screen"));
    let b = l.bounds;
    (
        b.origin.x.0 + b.size.width.0 / 2.0,
        b.origin.y.0 + b.size.height.0 / 2.0,
    )
}

/// Drags what `from` names onto the middle of what `to` names.
fn drag_onto(app: &mut nsh_testing::Headless, from: &str, to: &str) {
    let (a, b) = (middle(app, from), middle(app, to));
    app.drag(
        from,
        point(px(b.0 - a.0), px(b.1 - a.1)),
        nsh_testing::DragOptions::default(),
    )
    .unwrap();
}

#[test]
fn drags_find_reveal_keys_and_back() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    partitioned(&data);
    let arc = archive_of(&data, &t.path().join("p.corecut"));
    let b = corecut_gui::bridge();
    assert_eq!(wait(b.open(arc)), corecut_gui::bridge::Outcome::Applied);
    let mut app = linux_app();
    app.wait_for("id:telemetry").unwrap();

    // The menus show the keys the keymap runs (`keystrokesFor`).
    app.press("text:File").unwrap();
    app.wait_for("text:Ctrl+Shift+O").unwrap();
    app.wait_for("text:Ctrl+Shift+R").unwrap();
    app.press_key("escape").unwrap();
    // The report, saved where the save dialog says, then shown in the file manager.
    let report = t.path().join("report.html");
    app.on_pick_save_path(Some(report.clone())).unwrap();
    app.press("id:export-report").unwrap();
    app.wait_until("report written", Duration::from_secs(10), |_| {
        report.exists()
    })
    .unwrap();
    app.wait_for("id:toast-action").unwrap();
    app.wait_for("text:Show in Folder").unwrap();
    app.press("id:toast-action").unwrap();
    app.wait_until("revealed", Duration::from_secs(5), |s| {
        s.file_requests()
            .iter()
            .any(|r| matches!(r, FileRequest::RevealPath(p) if p == &report))
    })
    .unwrap();
    assert!(
        app.screen()
            .file_requests()
            .iter()
            .any(|r| matches!(r, FileRequest::SaveDialog(_))),
        "the save dialog was shown"
    );

    // A partition dragged onto the scope: the pages show that partition.
    app.press("id:nav-partitions").unwrap();
    app.wait_for("id:partitions-table").unwrap();
    app.press("text:dt=2026-01-03").unwrap();
    app.wait_for("id:part-drag").unwrap();
    drag_onto(&mut app, "id:part-drag", "id:scope-drop");
    app.wait_until("scoped to the partition", Duration::from_secs(10), |_| {
        format!("{:?}", b.state().scope).contains("2026-01-03")
    })
    .unwrap();

    // ... and into the evidence pane: a filter on it in the query.
    app.press_key("mod+e").unwrap();
    app.wait_for("id:drawer").unwrap();
    app.type_text("id:sql-input", "SELECT path FROM files ORDER BY path")
        .unwrap();
    drag_onto(&mut app, "id:part-drag", "id:drawer");
    app.wait_until("filter inserted", Duration::from_secs(5), |s| {
        s.input_text("id:sql-input")
            .ok()
            .flatten()
            .is_some_and(|q| q.contains("WHERE fragment_id IN") && q.ends_with("ORDER BY path"))
    })
    .unwrap();

    // Find in the evidence pane: every match, Enter and Shift+Enter step
    // through them, Esc closes it.
    app.clear("id:sql-input").unwrap();
    app.type_text("id:sql-input", "SELECT 41 AS a, 41 + 1 AS b")
        .unwrap();
    app.press_key("mod+f").unwrap();
    app.wait_for("id:find-bar").unwrap();
    app.wait_for("id:sql-found").unwrap();
    app.type_text("id:find-input", "41").unwrap();
    app.wait_for("text:1 of 2").unwrap();
    app.press_key("enter").unwrap();
    app.wait_for("text:2 of 2").unwrap();
    app.press_key("shift+enter").unwrap();
    app.wait_for("text:1 of 2").unwrap();
    app.press_key("escape").unwrap();
    app.wait_for_gone("id:find-bar", Duration::from_secs(5))
        .unwrap();
    // The pane stays, the query as it was.
    app.wait_for("id:drawer").unwrap();
    assert_eq!(
        app.screen().input_text("id:sql-input").ok().flatten(),
        Some("SELECT 41 AS a, 41 + 1 AS b")
    );

    // A column dragged onto Compare in the sidebar: the page follows it.
    app.press("id:nav-columns").unwrap();
    app.wait_for("id:columns-table").unwrap();
    app.press("text:id").unwrap();
    app.wait_for("id:col-drag").unwrap();
    drag_onto(&mut app, "id:col-drag", "id:drop-diff");
    app.wait_for("id:page-diff").unwrap();
    assert_eq!(b.state().view, corecut_gui::bridge::View::Diff);

    // The mouse's back button goes back to the page before.
    app.press_button("id:workbench", None, nsh_core::MouseButton::Back)
        .unwrap();
    app.wait_for("id:page-columns").unwrap();
    app.press_button("id:workbench", None, nsh_core::MouseButton::Forward)
        .unwrap();
    app.wait_for("id:page-diff").unwrap();

    // Settings lists the shortcuts as the keymap has them, and a text size.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:settings").unwrap();
    app.wait_for("id:shortcuts").unwrap();
    app.wait_for("text:Ctrl+E").unwrap();
    app.press("id:text-size-115").unwrap();
    app.wait_for("id:shortcuts").unwrap();
    app.press("id:text-size-system").unwrap();
    close_settings(&mut app);
    assert_finite_layout(&app);
}
