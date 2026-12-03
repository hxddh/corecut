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
