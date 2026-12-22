//! Handing work on: what Copy puts on the clipboard (the packaged app's
//! capabilities apply here as on a device), the report and the script saved
//! to files, plans saved and compared, a history kept per scan, the rule
//! reference, and the File menu's recent datasets.

mod support;

use std::time::Duration;

use corecut_gui::bridge::{Outcome, ScanRequest};
use support::*;

#[test]
fn copy_export_plans_history_and_rules() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);
    let b = corecut_gui::bridge();
    // Scanned (not opened): the dataset can be scanned again.
    assert_eq!(
        wait(
            b.open_paths(vec![data.clone()], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    // Declared: the layout alone names no query key (7.0).
    assert_eq!(
        wait(b.set_keys(vec!["id".into()]).unwrap()),
        Outcome::Applied
    );
    let mut app = linux_app();
    app.wait_for("id:telemetry").unwrap();

    // Copy goes to the system clipboard (the `clipboard` capability).
    app.press("id:source").unwrap();
    app.press("id:switch-copy").unwrap();
    app.wait_until("location copied", Duration::from_secs(5), |s| {
        s.clipboard().is_some_and(|c| c.ends_with("data"))
    })
    .unwrap();
    app.press_key("escape").unwrap();

    // The File menu lists the dataset among the recent ones.
    app.press("text:File").unwrap();
    app.press("text:Open Recent").unwrap();
    app.wait_for("text:Clear Menu").unwrap();
    // It stays open while the app works: state news is no reason to close it.
    let before = b.state().revision;
    assert_eq!(
        wait(b.set_keys(vec!["v".into(), "id".into()]).unwrap()),
        Outcome::Applied
    );
    assert_eq!(
        wait(b.set_keys(vec!["id".into()]).unwrap()),
        Outcome::Applied
    );
    assert!(b.state().revision > before);
    let _ = app.wait_for_gone("text:Clear Menu", Duration::from_secs(1));
    assert!(app.screen().shows("Clear Menu"));
    app.press_key("escape").unwrap();
    app.press_key("escape").unwrap();

    // The report, saved where the dialog says: one HTML page.
    let report = t.path().join("report.html");
    app.on_pick_save_path(Some(report.clone())).unwrap();
    app.press("id:export-report").unwrap();
    app.wait_until("report written", Duration::from_secs(10), |_| {
        report.exists()
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let page = std::fs::read_to_string(&report).unwrap();
    assert!(page.starts_with("<!doctype html>"), "{page}");
    assert!(page.contains("Out-of-order data: overlapping zone maps (R3)"));
    assert!(!page.contains("<script"));

    // A plan from the finding, saved; another plan, compared, then the saved one again.
    // Fixes are suggested for a query, not without one.
    ask(&mut app, "id = 42");
    app.press("id:nav-simulator").unwrap();
    app.press("id:suggest-R3").unwrap();
    app.wait_for("id:save-plan").unwrap();
    app.press("id:save-plan").unwrap();
    app.wait_for("id:saved-plan-0").unwrap();
    app.press("id:size-128").unwrap();
    app.wait_until("128 MiB", Duration::from_secs(5), |_| {
        b.state().plan.target_file_mb == 128
    })
    .unwrap();
    app.press("id:use-plan-0").unwrap();
    app.wait_until("the saved plan", Duration::from_secs(5), |_| {
        let p = b.state().plan;
        p.target_file_mb == 512 && p.order_by == ["id"]
    })
    .unwrap();
    // A toast can sit over the plan's buttons on a small window.
    app.wait_for_gone("id:toast", Duration::from_secs(10))
        .unwrap();
    // The script: copied, and saved to a file.
    app.press("id:copy-script").unwrap();
    app.wait_until("script copied", Duration::from_secs(5), |s| {
        s.clipboard().is_some_and(|c| c.contains("ORDER BY \"id\""))
    })
    .unwrap();
    let script = t.path().join("fix.sql");
    app.on_pick_save_path(Some(script.clone())).unwrap();
    app.wait_for_gone("id:toast", Duration::from_secs(10))
        .unwrap();
    app.press("id:save-script").unwrap();
    app.wait_until("script written", Duration::from_secs(10), |_| {
        script.exists()
    })
    .unwrap();
    app.press("id:delete-plan-0").unwrap();
    app.wait_for_gone("id:saved-plans", Duration::from_secs(5))
        .unwrap();

    // History: a folder keeps a snapshot of each scan; two are compared.
    let hist = t.path().join("history");
    std::fs::create_dir_all(&hist).unwrap();
    app.press("id:nav-history").unwrap();
    app.wait_for("id:history-off").unwrap();
    app.on_pick_paths(vec![hist.clone()]).unwrap();
    app.press("id:history-choose").unwrap();
    app.wait_for("id:history-none").unwrap();
    for n in 1..=2 {
        app.press("id:rescan").unwrap();
        app.wait_until("snapshot kept", Duration::from_secs(20), |_| {
            std::fs::read_dir(&hist).map(|d| d.count()).unwrap_or(0) >= n
                && b.state().busy.is_empty()
        })
        .unwrap();
        // Scan times are whole milliseconds: keep two scans apart.
        std::thread::sleep(Duration::from_millis(1100));
    }
    app.wait_for("id:history-table").unwrap();
    app.wait_for("id:history-chart").unwrap();
    let rows: Vec<String> = app
        .screen()
        .texts()
        .iter()
        .filter(|t| t.len() == 19 && t.as_bytes()[4] == b'-' && t.as_bytes()[16] == b':')
        .map(|t| t.to_string())
        .collect();
    assert!(rows.len() >= 2, "{rows:?}");
    app.press(&format!("text:{}", rows[0])).unwrap();
    app.press(&format!("text:{}", rows[1])).unwrap();
    app.press("id:history-compare").unwrap();
    app.wait_for("id:d-files").unwrap();
    app.wait_for("id:proof").unwrap();

    // A kept snapshot goes to the trash (where it can be put back), once
    // the user confirms.
    app.on_dialog(|_| nsh_testing::DialogAnswer::Press("Move to Trash".into()));
    app.press("id:nav-history").unwrap();
    app.wait_for("id:history-table").unwrap();
    app.press(&format!("text:{}", rows[0])).unwrap();
    app.press("id:history-trash").unwrap();
    app.wait_until("snapshot trashed", Duration::from_secs(10), |s| {
        s.file_requests().iter().any(|r| {
            matches!(r, nsh_core::file_dialog::FileRequest::MoveToTrash(p)
                if p.starts_with(&hist) && p.extension().is_some_and(|e| e == "corecut"))
        })
    })
    .unwrap();

    // Help › Rule Reference, a window of its own.
    app.press("text:Help").unwrap();
    app.press("text:Rule Reference").unwrap();
    app.wait_for("id:rule-R9").unwrap();
    assert!(app.window_ids().unwrap().iter().any(|w| w == "rules"));
    app.press_window_close("rules").unwrap();
    app.wait_for_gone("id:rules", Duration::from_secs(5))
        .unwrap();
    assert_finite_layout(&app);
}
