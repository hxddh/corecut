//! Query keys in the app: a dataset is judged again with the keys the user
//! declares, and Rescan and Compare holds the plan in view against the
//! rescan.

mod support;

use corecut_core::rules::RuleId;
use corecut_core::sim::SimPlan;
use corecut_gui::bridge::{AppBridge, Outcome, ScanRequest};
use support::{shuffled, wait};

fn rules(b: &AppBridge) -> Vec<RuleId> {
    b.current()
        .unwrap()
        .snapshot
        .assessment
        .findings
        .iter()
        .map(|f| f.rule)
        .collect()
}

#[test]
fn declared_keys_judge_order_and_rescans_check_the_plan() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 500);
    let b = AppBridge::new();
    assert_eq!(
        wait(b.scan(data.display().to_string(), ScanRequest::default())),
        Outcome::Applied
    );
    // Nothing says which column queries filter on: order is not judged.
    assert!(!rules(&b).contains(&RuleId::R3), "{:?}", rules(&b));
    let keys = b.current().unwrap().snapshot.assessment.keys.clone();
    assert!(
        keys.keys.is_empty() && !keys.candidates.is_empty(),
        "{keys:?}"
    );

    assert_eq!(
        wait(b.set_keys(vec!["id".into()]).unwrap()),
        Outcome::Applied
    );
    assert!(rules(&b).contains(&RuleId::R3), "{:?}", rules(&b));
    assert_eq!(b.state().scan_options.keys, vec!["id".to_string()]);

    // A plan, then Rescan and Compare: the prediction is held against it.
    b.set_plan(SimPlan {
        order_by: vec!["id".into()],
        ..SimPlan::default()
    })
    .unwrap();
    assert_eq!(
        wait(b.rescan_and_diff(b.state().scan_options.clone()).unwrap()),
        Outcome::Applied
    );
    let s = b.state();
    let c = s.prediction.expect("a prediction check");
    assert_eq!(c.key.as_deref(), Some("id"));
    // Nothing was rewritten: the files are as they were, not as predicted.
    assert_eq!(
        c.files.actual,
        s.diff.unwrap().after.totals.active_data_files as f64
    );
    // The rescan was judged with the same keys.
    assert_eq!(
        b.current().unwrap().snapshot.assessment.config.keys,
        vec!["id".to_string()]
    );
}
