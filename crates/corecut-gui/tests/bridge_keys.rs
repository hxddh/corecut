//! Query keys in the app: a dataset is judged again with the keys the user
//! declares, and Rescan and Compare holds the plan in view against the
//! rescan.

mod support;

use corecut_core::keys::KeySource;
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
    // Each file is written in `id` order, so `id` is inferred as the key;
    // the files overlap one another, which R3 reports.
    let keys = b.current().unwrap().snapshot.assessment.keys.clone();
    assert_eq!(keys.keys[0].path, "id");
    assert_eq!(keys.keys[0].source, KeySource::Inferred);
    assert!(rules(&b).contains(&RuleId::R3), "{:?}", rules(&b));

    // Queries filter on `tag` (a handful of values): order is not a problem.
    assert_eq!(
        wait(b.set_keys(vec!["tag".into()]).unwrap()),
        Outcome::Applied
    );
    assert!(!rules(&b).contains(&RuleId::R3), "{:?}", rules(&b));

    assert_eq!(
        wait(b.set_keys(vec!["id".into()]).unwrap()),
        Outcome::Applied
    );
    assert_eq!(
        b.current().unwrap().snapshot.assessment.keys.keys[0].source,
        KeySource::Declared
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
    let c = b.proof(false).unwrap().expect("a proof");
    assert_eq!(c.queries[0].text, "id = ?");
    // Nothing was rewritten: the lookup reads what it read, rows unchanged.
    assert_eq!(c.queries[0].before_bytes, c.queries[0].after_bytes);
    assert_eq!(c.integrity.rows_match, Some(true));
    assert_eq!(
        c.after.files,
        s.diff.unwrap().after.totals.active_data_files
    );
    // The rescan was judged with the same keys.
    assert_eq!(
        b.current().unwrap().snapshot.assessment.config.keys,
        vec!["id".to_string()]
    );
}
