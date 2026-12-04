//! Empty and single-value columns draw a finite skyline; an empty workbench offers ways in.

mod support;

use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

#[test]
fn degenerate_columns_and_empty_state() {
    let mut app = app();
    // Nothing open: the drop zone with its buttons.
    app.wait_for("id:empty").unwrap();
    app.wait_for("id:open").unwrap();
    app.wait_for("id:scan-folder").unwrap();

    // One value everywhere: the skyline is flat and finite.
    let t = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..3)
        .map(|i| {
            GenFile::new(
                &format!("c{i}.parquet"),
                parquet_gen::int_file(&[7; 50], 1, 50),
            )
        })
        .collect();
    write_dir(t.path(), &files);
    let arc = archive_of(t.path(), &t.path().join("c.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    app.press_key("mod+1").unwrap();
    app.wait_for("id:telemetry").unwrap();
    // No findings, no partitions: Zone Maps is the fourth page.
    app.wait_for("id:no-findings").unwrap();
    app.press_key("mod+4").unwrap();
    app.wait_for("id:skyline").unwrap();
    app.wait_for("text:Single value").unwrap();
    assert_finite_layout(&app);
}
