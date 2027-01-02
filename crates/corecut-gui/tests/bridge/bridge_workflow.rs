//! The bridge's session workflow: dropped folders keep the scan options,
//! Re-scan, Close, the CLI command for scanned and opened datasets, and how
//! dropped items become paths.

use crate::support;

use std::path::PathBuf;

use corecut_gui::bridge::{Outcome, ScanRequest, sh_quote};
use corecut_gui::{bridge, dropped_path};
use support::{shuffled, wait};

#[test]
fn a_session_scans_rescans_saves_and_closes() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);
    let b = bridge();
    let req = ScanRequest {
        max_requests: Some(5000),
        orphan_grace_hours: Some(1),
        ..ScanRequest::default()
    };

    // A dropped folder is scanned with the panel's options, not the defaults.
    assert_eq!(
        wait(b.open_paths(vec![data.clone()], req.clone()).unwrap()),
        Outcome::Applied
    );
    let s = b.state();
    assert_eq!(s.scan_options, req);
    assert!(s.can_rescan);
    // Not saved yet: `corecut sim` needs a snapshot, so the command says so.
    b.set_plan(corecut_core::sim::SimPlan {
        order_by: vec!["id".into(), "tag".into()],
        curve: corecut_core::sim::Curve::ZOrder,
        ..corecut_core::sim::SimPlan::default()
    })
    .unwrap();
    let cmd = b.repro_command();
    assert!(
        cmd.starts_with("corecut sim <snapshot.corecut> --order-by id,tag --curve zorder"),
        "{cmd}"
    );

    // Re-scan reads the same location with the options it is given.
    let again = ScanRequest {
        max_requests: Some(6000),
        ..req.clone()
    };
    assert_eq!(wait(b.rescan(again.clone()).unwrap()), Outcome::Applied);
    assert_eq!(b.state().scan_options, again);

    // Saved and reopened: the command names the archive, quoted.
    let saved = t.path().join("my snap's.corecut");
    assert_eq!(
        wait(b.export(saved.clone(), false, None).unwrap()),
        Outcome::Applied
    );
    assert_eq!(wait(b.open(saved.clone())), Outcome::Applied);
    assert!(!b.state().can_rescan);
    assert!(b.rescan(req.clone()).is_err());
    let cmd = b.repro_command();
    assert!(
        cmd.starts_with(&format!(
            "corecut sim {}",
            sh_quote(&saved.display().to_string())
        )),
        "{cmd}"
    );
    let name = if cfg!(windows) {
        "my snap's.corecut\""
    } else {
        "my snap'\\''s.corecut'"
    };
    assert!(cmd.contains(name), "{cmd}");

    // Close: back to empty, options kept.
    b.close();
    let s = b.state();
    assert!(s.dataset.is_none() && s.diff.is_none() && s.drawer.is_none() && s.source.is_none());
    assert_eq!(s.scan_options, again);
    assert!(!s.can_rescan);
}

#[test]
fn dropped_items_become_paths() {
    // Plain paths stay as they are: a Windows path with forward slashes is
    // not a UNC share, a literal %2F is not decoded.
    assert_eq!(
        dropped_path("C:/data/events"),
        PathBuf::from("C:/data/events")
    );
    assert_eq!(
        dropped_path("/data/region=US%2FCA"),
        PathBuf::from("/data/region=US%2FCA")
    );
    // file: URIs are decoded.
    assert_eq!(dropped_path("file:///tmp/a%20b"), PathBuf::from("/tmp/a b"));
    assert_eq!(
        dropped_path("file:///C:/data/a%20b"),
        PathBuf::from("C:/data/a b")
    );
    // A malformed file URI keeps its path.
    assert_eq!(
        dropped_path("file://C:\\data\\x"),
        PathBuf::from("C:\\data\\x")
    );
    assert_eq!(sh_quote("plain/path-1.corecut"), "plain/path-1.corecut");
    if cfg!(windows) {
        assert_eq!(sh_quote("C:\\data~1\\x"), "C:\\data~1\\x");
        assert_eq!(sh_quote("a b"), "\"a b\"");
    } else {
        assert_eq!(sh_quote("a b"), "'a b'");
        assert_eq!(sh_quote("it's"), "'it'\\''s'");
    }
}
