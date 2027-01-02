//! Every reason core gives for a missing number has a stable code, so the
//! app can say it in another language.

use corecut_core::workload::{REASONS, reason_code};

/// The text literals `source` passes to `no_estimate(…)`.
fn reasons(source: &str) -> Vec<&str> {
    source
        .match_indices("no_estimate(")
        .filter(|(i, _)| !source[..*i].ends_with("fn "))
        .map(|(i, m)| {
            let rest = &source[i + m.len()..];
            let a = rest.find('"').expect("a literal") + 1;
            &rest[a..a + rest[a..].find('"').expect("its end")]
        })
        .collect()
}

#[test]
fn every_reason_has_its_own_code() {
    let source = include_str!("../../src/workload.rs");
    let found = reasons(source);
    assert!(found.len() >= 7, "{found:?}");
    let mut codes: Vec<&str> = found.iter().map(|r| reason_code(r)).collect();
    assert!(!codes.contains(&"other"), "{found:?} {codes:?}");
    codes.push(reason_code("unknown column `x`"));
    codes.sort_unstable();
    codes.dedup();
    assert_eq!(
        codes.len(),
        REASONS.len(),
        "a code nothing emits: {codes:?}"
    );
}
