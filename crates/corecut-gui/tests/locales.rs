//! Every string exists in both languages with the same placeholders.

use std::collections::{BTreeMap, BTreeSet};

fn load(name: &str) -> BTreeMap<String, String> {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("locales/{name}.json"));
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn placeholders(s: &str) -> BTreeSet<&str> {
    s.split("%{")
        .skip(1)
        .filter_map(|x| x.split_once('}').map(|(k, _)| k))
        .collect()
}

#[test]
fn english_and_chinese_have_the_same_keys_and_placeholders() {
    let en = load("en");
    let zh = load("zh-CN");
    let a: BTreeSet<_> = en.keys().collect();
    let b: BTreeSet<_> = zh.keys().collect();
    assert_eq!(a, b, "keys differ");
    for (k, v) in &en {
        assert_eq!(placeholders(v), placeholders(&zh[k]), "{k}");
        assert!(!zh[k].trim().is_empty(), "{k}");
    }
}

/// Whether both languages have `key`.
fn assert_translated(key: &str) {
    for l in ["en", "zh-CN"] {
        assert!(load(l).contains_key(key), "{l} lacks {key}");
    }
}

/// Every `.rs` file under `dir`, as text.
fn sources(dir: &std::path::Path, out: &mut String) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let p = entry.unwrap().path();
        if p.is_dir() {
            sources(&p, out);
        } else if p.extension().is_some_and(|e| e == "rs") {
            out.push_str(&std::fs::read_to_string(&p).unwrap());
        }
    }
}

/// The app shows a code's own words, so a code the core gains must gain
/// them in both languages.
#[test]
fn every_code_of_the_core_has_words() {
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut rust = String::new();
    for dir in ["../corecut-core/src", "src"] {
        sources(&here.join(dir), &mut rust);
    }
    // Warnings.
    let warnings: BTreeSet<&str> = rust
        .split("\"W_")
        .skip(1)
        .filter_map(|x| x.split('"').next())
        .filter(|c| !c.is_empty() && c.bytes().all(|b| b.is_ascii_uppercase() || b == b'_'))
        .collect();
    assert!(warnings.len() >= 20, "{warnings:?}");
    for c in warnings {
        assert_translated(&format!("warn.W_{c}"));
    }
    // Why a query has no number, and what a proof's row check adds.
    for (code, _) in corecut_core::workload::REASONS {
        assert_translated(&format!("reason.{code}"));
    }
    for code in corecut_core::prove::INTEGRITY_CODES {
        assert_translated(&format!("integrity.{code}"));
    }
    // What a proof says: its document's own labels.
    let doc = std::fs::read_to_string(here.join("../corecut-core/src/document.rs")).unwrap();
    let labels: Vec<&str> = doc
        .split('"')
        .filter(|k| k.starts_with("proof.") && !k.contains('{') && !k.ends_with('.'))
        .collect();
    assert!(labels.len() >= 20, "{labels:?}");
    for k in labels {
        assert_translated(k);
    }
    // The page that exports it sends the words of every code.
    let page = std::fs::read_to_string(here.join("app/src/report.ts")).unwrap();
    let reasons = corecut_core::workload::REASONS.iter().map(|(c, _)| *c);
    for code in reasons.chain(corecut_core::prove::INTEGRITY_CODES) {
        assert!(page.contains(&format!("\"{code}\"")), "report.ts: {code}");
    }
}

/// The planner's sentences: every shape's words use only the values it has.
#[test]
fn every_sentence_of_the_planner_has_words() {
    use corecut_core::sim::coded::{SHAPES, WARNINGS};
    for (code, _) in SHAPES {
        let key = format!("note.{code}");
        assert_translated(&key);
        // Shapes of one code share its words: only values all of them have.
        for (_, shape) in SHAPES.iter().filter(|(c, _)| c == code) {
            for p in placeholders(&load("en")[&key]) {
                assert!(shape.contains(&format!("{{{p}}}")), "{key}: %{{{p}}}");
            }
        }
    }
    for (code, shape) in WARNINGS {
        let key = format!("warning.{code}");
        assert_translated(&key);
        for p in placeholders(&load("en")[&key]) {
            assert!(shape.contains(&format!("{{{p}}}")), "{key}: %{{{p}}}");
        }
    }
}
