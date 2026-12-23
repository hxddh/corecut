//! A training batch in the app: what it wastes, and the ways out.

mod support;

use std::time::Duration;

use corecut_gui::bridge::{Outcome, ScanRequest};
use support::*;

/// A training batch says what it wastes and what would change it, and the
/// script of the copy is one press away.
#[test]
fn a_training_batch_and_its_ways_out() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("images");
    let rows = corecut_testkit::parquet_gen::blobs_file(8000, 1024, 1000);
    corecut_testkit::write_dir(&data, &[corecut_testkit::GenFile::new("p0.parquet", rows)]);
    let mut app = linux_app();
    let b = corecut_gui::bridge();
    let opened = b.open_paths(vec![data], ScanRequest::default()).unwrap();
    assert_eq!(wait(opened), Outcome::Applied);
    // Before a query is typed: a batch is among the typical ones.
    app.wait_for("id:health-only").unwrap();
    app.wait_for("id:batch-verdict-typical-0").unwrap();
    ask(&mut app, "take(256)");
    app.wait_for("id:batch-verdict-1").unwrap();
    app.wait_for("id:batch-blocks-1").unwrap();
    app.wait_for("id:batch-copy-1").unwrap();
    assert_finite_layout(&app);
    app.press("id:batch-script-1").unwrap();
    app.wait_until("the script is copied", Duration::from_secs(10), |s| {
        s.clipboard()
            .is_some_and(|c| c.contains("ORDER BY random()") && c.contains("take(256)"))
    })
    .unwrap();
}
