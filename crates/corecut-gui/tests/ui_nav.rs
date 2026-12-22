//! Moving around: the sidebar (and hiding it), the evidence pane from the
//! toolbar, a finding's fix suggested on the plan, and the pages a dataset
//! without partitions leaves out.

mod support;

use std::time::Duration;

use support::*;

#[test]
fn sidebar_evidence_and_suggested_fixes() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);
    let arc = archive_of(&data, &t.path().join("n.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    let bridge = corecut_gui::bridge;
    let mut app = linux_app();
    app.wait_for("id:sidebar").unwrap();
    // The dataset's name in the title bar, its findings counted in the sidebar.
    app.wait_for("text:n.corecut").unwrap();
    app.wait_for("id:nav-findings-badge").unwrap();
    assert_eq!(app.screen().count("id:nav-partitions"), Ok(0));

    // Hide the sidebar, then bring it back with its shortcut.
    app.press("id:sidebar-toggle").unwrap();
    app.wait_for_gone("id:sidebar", Duration::from_secs(5))
        .unwrap();
    app.wait_for("id:telemetry").unwrap();
    app.press_key("mod+alt+s").unwrap();
    app.wait_for("id:sidebar").unwrap();

    // The toolbar opens the evidence pane empty, with a hint.
    app.press("id:evidence-toggle").unwrap();
    app.wait_for("id:drawer").unwrap();
    app.wait_for("text:A finding's “Show evidence” opens the SQL behind it here.")
        .unwrap();
    app.press_key("mod+e").unwrap();
    app.wait_for_gone("id:drawer", Duration::from_secs(5))
        .unwrap();

    // Without a query nothing is suggested: nothing says what for.
    app.press("id:nav-simulator").unwrap();
    app.wait_for("id:cmp-files").unwrap();
    app.wait_for("text:Add your queries on the Summary page to see what this plan saves.")
        .unwrap();
    assert_eq!(app.screen().count("id:suggestions"), Ok(0));
    // With one, an untouched plan suggests the findings' fixes.
    ask(&mut app, "id = 42");
    app.press("id:nav-simulator").unwrap();
    app.wait_for("id:suggestions").unwrap();
    app.press("id:suggest-R3").unwrap();
    app.wait_until("sorted by id", Duration::from_secs(5), |_| {
        bridge().state().plan.order_by == ["id"]
    })
    .unwrap();
    app.wait_for_gone("id:suggestions", Duration::from_secs(5))
        .unwrap();
    app.wait_for("id:cmp-files").unwrap();
    app.wait_for("id:payback").unwrap();

    // The summary's "all findings" and a finding's own page.
    app.press("id:nav-overview").unwrap();
    app.wait_for("id:attention").unwrap();
    app.press("id:nav-findings").unwrap();
    app.wait_for("id:finding-detail").unwrap();
    // Small files come first here (R3 counts the data a lookup reads).
    app.press("id:finding-R3").unwrap();
    app.wait_for("text:Rewrite sorted by the column (or Z-ordered with others you filter on), only in the partitions that need it.")
        .unwrap();
    app.press("id:scope-finding-R3").unwrap();
    app.wait_until("dirty scope", Duration::from_secs(5), |_| {
        bridge().state().scope == corecut_core::scope::Scope::Dirty
    })
    .unwrap();
    app.wait_for("id:scope-reset").unwrap();
    assert_finite_layout(&app);
}
