//! The light state always names its heavy parts, whatever they hold (a
//! comparison included), and each part reads back as the full state has it.

use crate::support;

use corecut_gui::bridge::{Outcome, STATE_PARTS, ScanRequest};
use support::*;

#[test]
fn light_state_names_every_part() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    shuffled(&b, 2000, 1000);
    sorted(&a);
    let before = archive_of(&b, &t.path().join("before.corecut"));
    let after = archive_of(&a, &t.path().join("after.corecut"));
    let bridge = corecut_gui::bridge();
    assert_eq!(
        wait(
            bridge
                .open_paths(vec![b.clone()], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    assert_eq!(
        wait(
            bridge
                .open_paths(vec![before, after], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    let light: serde_json::Value = serde_json::from_str(&bridge.state_light_json()).unwrap();
    let full: serde_json::Value = serde_json::from_str(&bridge.state_json()).unwrap();
    for name in STATE_PARTS {
        assert!(light["parts"][name].is_string(), "{name}: {light}");
        assert!(light[name].is_null(), "{name} left out");
        let part: serde_json::Value = serde_json::from_str(&bridge.part_json(name)).unwrap();
        assert_eq!(part, full[name], "{name}");
    }
    assert!(!full["diff"].is_null());
    assert_eq!(light["view"], full["view"]);
}
