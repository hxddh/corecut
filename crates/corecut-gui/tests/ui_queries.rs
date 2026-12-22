//! The app's own path: type the queries, see what is read for nothing, fix
//! it, see the proof; and a table's queries are there when it opens again.

mod support;

use std::time::Duration;

use corecut_gui::bridge::{Outcome, ScanRequest};
use nsh_testing::MemoryStorage;
use support::*;

#[test]
fn queries_to_proof() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 1000, 1000);
    let b = corecut_gui::bridge();
    let open = || {
        wait(
            b.open_paths(vec![data.clone()], ScanRequest::default())
                .unwrap(),
        )
    };
    assert_eq!(open(), Outcome::Applied);
    let storage = MemoryStorage::new([]);
    let mut app = linux_app_with(Some(storage.clone()));
    app.wait_for("id:health-only").unwrap();
    // No column is known to matter yet: zone maps ask for one.
    app.press("id:nav-skyline").unwrap();
    app.wait_for("id:zones-choose").unwrap();

    // One query and one mistake, which its line says.
    ask(&mut app, "id = 7777\nnope = 1");
    app.wait_for("id:reads-1").unwrap();
    app.wait_for("id:reads-unpruned-1").unwrap();
    app.wait_for("id:query-error-2").unwrap();
    app.wait_until("(100%)", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.contains("(100%)"))
    })
    .unwrap();
    assert_eq!(app.screen().count("id:health-only"), Ok(0));
    ask(&mut app, "id = 7777");
    app.wait_for_gone("id:query-error-2", Duration::from_secs(5))
        .unwrap();
    app.press("id:nav-skyline").unwrap();
    app.wait_for("id:zone-strip").unwrap();

    // Closed and opened again: the table's queries are back.
    b.close();
    app.wait_for("id:empty").unwrap();
    assert_eq!(open(), Outcome::Applied);
    app.wait_until("queries kept", Duration::from_secs(10), |_| {
        b.state().queries == "id = 7777"
    })
    .unwrap();

    // Rewritten sorted, scanned and compared: the proof.
    std::fs::remove_dir_all(&data).unwrap();
    sorted(&data);
    app.press_key("mod+shift+r").unwrap();
    app.wait_for_within("id:proof-query-0", Duration::from_secs(20))
        .unwrap();
    app.wait_for("id:proof-headline").unwrap();
    app.wait_for("text:Reads less").unwrap();
    app.wait_for("id:integrity").unwrap();
    app.wait_for("id:basis").unwrap();
    assert_finite_layout(&app);

    // Exported without the query's value.
    let out = t.path().join("proof.html");
    app.on_pick_save_path(Some(out.clone())).unwrap();
    app.press("id:export-proof").unwrap();
    app.wait_until("proof written", Duration::from_secs(10), |_| out.exists())
        .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let page = std::fs::read_to_string(&out).unwrap();
    assert!(page.starts_with("<!doctype html>"), "{page}");
    assert!(page.contains("id = ?"), "{page}");
    assert!(!page.contains("7777"), "{page}");
}
