//! The diff view keeps the [before, after] order the user gave; swap flips every sign.

mod support;

use support::*;

#[test]
fn before_after_order_and_swap() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    shuffled(&b, 2000, 1000);
    sorted(&a);
    let before = archive_of(&b, &t.path().join("before.corecut"));
    let after = archive_of(&a, &t.path().join("after.corecut"));
    // Dropped in this order: the first is "before", whatever the file names sort as.
    assert_eq!(
        wait(
            corecut_gui::bridge()
                .open_paths(
                    vec![before.clone(), after.clone()],
                    corecut_gui::bridge::ScanRequest::default()
                )
                .unwrap()
        ),
        corecut_gui::bridge::Outcome::Applied
    );
    let mut app = app();
    app.wait_for("id:d-files").unwrap();
    app.wait_for("text:-6").unwrap();
    app.wait_for("text:Resolved · 1").unwrap();
    app.wait_for("text:R3 · Out of order").unwrap();
    let texts = app.screen().texts().join("\n");
    assert!(
        texts.contains(&format!("Before · {}", before.display())),
        "{texts}"
    );
    app.press("id:swap").unwrap();
    app.wait_for("text:+6").unwrap();
    app.wait_for("text:Introduced · 1").unwrap();
    assert_finite_layout(&app);
}
