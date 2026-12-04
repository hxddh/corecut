//! A failed request shows a toast that dismisses itself.

mod support;

use std::time::{Duration, Instant};

use support::*;

#[test]
fn failure_toast_dismisses_itself() {
    let mut app = app();
    app.wait_for("id:empty").unwrap();
    let missing = std::env::temp_dir().join("corecut-definitely-missing-dir");
    app.type_text("id:uri", &missing.display().to_string())
        .unwrap();
    app.press("id:scan-uri").unwrap();
    app.wait_for("id:toast").unwrap();
    assert!(
        // The typed path reached the scan (an empty address bar would be E_INVALID_URI).
        app.screen()
            .texts()
            .iter()
            .any(|t| t.starts_with("Nothing was found there.")
                && t.contains("corecut-definitely-missing-dir")),
        "{:?}",
        app.screen().texts()
    );

    // Real timers: wait out TOAST_MS (6 s) and let the engine catch up.
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(6500) {
        std::thread::sleep(Duration::from_millis(250));
        app.settle();
    }
    app.wait_for_gone("id:toast", Duration::from_secs(3))
        .unwrap();
    app.wait_for("id:empty").unwrap();
}
