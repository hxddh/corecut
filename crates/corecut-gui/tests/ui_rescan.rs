//! 2.2 workbench craft (rescan & compare, diff slots): preferences and recent sources kept in the app's
//! storage, the quick switcher (mod+K), "Simulate fix" on a finding, the
//! one-bar drawer, segmented controls, the wide-table column list, native
//! context menus and Rescan & Compare.

mod support;

use std::time::Duration;

use corecut_gui::bridge::{Outcome, ScanRequest};
use support::*;

#[test]
fn rescan_and_compare_in_memory() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 2000);
    let b = corecut_gui::bridge();
    assert_eq!(
        wait(
            b.open_paths(vec![data.clone()], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    // Without a query there is no score to compare.
    wait(b.set_queries("id = 42".into(), Vec::new()));
    let mut app = linux_app();
    app.wait_for("id:telemetry").unwrap();
    // The table is rewritten sorted, then scanned and compared at once.
    std::fs::remove_dir_all(&data).unwrap();
    sorted(&data);
    app.press_key("mod+shift+r").unwrap();
    app.wait_for("id:d-health").unwrap();
    let s = b.state();
    assert_eq!(s.view, corecut_gui::bridge::View::Diff);
    let d = s.diff.unwrap();
    assert!(
        d.after.health_score > d.before.health_score,
        "{:?}",
        (d.before.health_score, d.after.health_score)
    );
    assert!(s.diff_paths.0.unwrap().ends_with("(before)"));
    // The rescanned dataset is the current one.
    assert!(s.dataset.is_some());
    app.wait_for("id:rescan-diff").unwrap();
    // No archive was written.
    assert!(
        std::fs::read_dir(t.path())
            .unwrap()
            .all(|e| { e.unwrap().path().extension().is_none_or(|x| x != "corecut") })
    );

    // The diff slots: the open dataset on both sides.
    app.press("id:swap").unwrap();
    b.close();
    assert_eq!(
        wait(
            b.open_paths(vec![data.clone()], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    // The reopened dataset on screen before navigating.
    app.wait_for("id:telemetry").unwrap();
    app.press("id:nav-diff").unwrap();
    app.wait_for("id:slot-before").unwrap();
    app.press("id:slot-current-before").unwrap();
    app.wait_until("before slot", Duration::from_secs(5), |_| {
        b.state().diff_paths.0.is_some()
    })
    .unwrap();
    assert!(b.state().diff.is_none());
    app.press("id:slot-current-after").unwrap();
    app.wait_for("id:d-health").unwrap();
}
