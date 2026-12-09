//! File drops, the in-window menu bar (Linux and Windows), and the dialogs it opens.

mod support;

use std::time::Duration;

use support::*;

fn uri(p: &std::path::Path) -> String {
    format!("file://{}", p.display())
}

#[test]
fn drops_menus_and_dialogs() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    shuffled(&b, 2000, 1000);
    sorted(&a);
    let before = archive_of(&b, &t.path().join("zz-before.corecut"));
    let after = archive_of(&a, &t.path().join("aa-after.corecut"));

    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();

    // Two snapshots dropped together open the diff, in drop order.
    app.drop_files("id:workbench", vec![uri(&before), uri(&after)])
        .unwrap();
    app.wait_for("id:d-files").unwrap();
    app.wait_until("before is the first drop", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.ends_with("zz-before.corecut"))
    })
    .unwrap();

    // File > Open Snapshot… answers the open dialog with a path.
    app.on_pick_paths(vec![after.clone()]).unwrap();
    app.press("text:File").unwrap();
    app.press("text:Open Snapshot…").unwrap();
    app.wait_for("id:telemetry").unwrap();

    // File > Export Redacted Snapshot… writes an archive with redacted names.
    let out = t.path().join("red.corecut");
    app.on_pick_save_path(Some(out.clone())).unwrap();
    app.press("text:File").unwrap();
    app.press("text:Export Redacted Snapshot…").unwrap();
    app.wait_until("redacted archive written", Duration::from_secs(20), |_| {
        out.exists()
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let red = corecut_core::archive::open(&out, 1 << 30).unwrap();
    assert!(
        format!("{:?}", red.manifest)
            .to_lowercase()
            .contains("redact")
    );

    // File > Settings… > Paper keeps the view intact.
    app.press("text:File").unwrap();
    app.press("text:Settings…").unwrap();
    app.wait_for("id:settings").unwrap();
    app.press("id:appearance-paper").unwrap();
    close_settings(&mut app);
    app.settle();
    app.wait_for("id:telemetry").unwrap();
    assert_finite_layout(&app);
}

/// A web link dragged from a browser (Native Shell 0.9 delivers links on
/// drop) is scanned as a location.
#[test]
fn a_dropped_link_is_scanned() {
    use corecut_testkit::mock_s3::MockS3;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3 = rt.block_on(MockS3::start());
    let bytes = corecut_testkit::parquet_gen::int_file(&(0..1000).collect::<Vec<_>>(), 4, 250);
    corecut_testkit::upload(
        &s3,
        "bkt",
        "data",
        &[corecut_testkit::GenFile::new("events.parquet", bytes)],
    );
    let link = format!("{}/bkt/data/events.parquet", s3.endpoint());
    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();
    app.drop_files("id:workbench", vec![link]).unwrap();
    app.wait_for_within("id:telemetry", Duration::from_secs(30))
        .unwrap();
}
