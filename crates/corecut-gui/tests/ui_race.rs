//! A sample started for one plan never lands after the plan changed.

mod support;

use std::time::Duration;

use support::*;

#[test]
fn sampling_result_of_an_old_plan_is_dropped() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 200_000, 100_000);
    let arc = archive_of(&data, &t.path().join("a.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    let mut app = app();
    app.wait_for("id:telemetry").unwrap();
    app.press("id:nav-simulator").unwrap();
    app.press("id:order-id").unwrap();
    app.wait_for("text:Estimated").unwrap();
    // Start sampling, then change the plan before it can finish.
    app.press("id:sample").unwrap();
    app.press("id:plan-more").unwrap();
    app.press("id:bloom-tag").unwrap();
    app.wait_until("condition", Duration::from_secs(60), |s| {
        !s.texts().iter().any(|t| t.starts_with("Sampling"))
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    app.settle();
    assert!(
        app.screen().texts().contains(&"Estimated"),
        "the stale sample must not land"
    );
    assert!(corecut_gui::bridge().state().sample.is_none());

    // Cancel with Esc: the projection stays estimated and nothing is busy.
    // Esc cancels only a running job, so wait until the sample shows as
    // running before pressing it.
    app.press("id:sample").unwrap();
    app.wait_until("sampling", Duration::from_secs(30), |s| {
        s.texts().iter().any(|t| t.starts_with("Sampling"))
    })
    .unwrap();
    app.press_key("escape").unwrap();
    app.wait_until("condition", Duration::from_secs(30), |s| {
        !s.texts().iter().any(|t| t.starts_with("Sampling"))
    })
    .unwrap();
    // Cancelling is asynchronous: the job ends shortly after Esc.
    app.wait_until("nothing busy", Duration::from_secs(10), |_| {
        corecut_gui::bridge().state().busy.is_empty()
    })
    .unwrap();

    // A fresh sample for the current plan lands. The screen catches up with
    // the finished job on its next revision check.
    app.wait_for_within("id:sample", Duration::from_secs(10))
        .unwrap();
    app.press("id:sample").unwrap();
    app.wait_until("condition", Duration::from_secs(60), |s| {
        s.texts().contains(&"Measured")
    })
    .unwrap();
}
