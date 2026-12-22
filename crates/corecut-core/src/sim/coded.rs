//! Stable codes for the planner's sentences: a client that shows them in
//! another language translates the code and puts the values back. The
//! sentences stay as they are; their shapes are listed once, here.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A sentence's code and the values in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coded {
    pub code: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, String>,
}

/// Every sentence by its shape: `{name}` is a value (`{_}` one no client
/// needs), a final `…` any rest. The first shape that fits is the code's.
pub const SHAPES: &[(&str, &str)] = &[
    // Why no plan is recommended.
    ("no_key", "no query key is known: …"),
    (
        "cannot_sort",
        "the {dialect} script cannot sort a {format} table: …",
    ),
    ("nothing_to_maintain", "nothing to maintain: …"),
    (
        "none_one_unit",
        "none of the {_} plans tried makes `{query}` read less: the table is one row group ({table}), …",
    ),
    (
        "none_served",
        "none of the {_} plans tried makes `{query}` read less: the layout already serves it: it reads {now} of {table}, about one of {units} row groups",
    ),
    (
        "none_small",
        "none of the {_} plans tried makes `{query}` read less: the table is too small: …",
    ),
    (
        "none_gain",
        "none of the {_} plans tried makes `{query}` read less: there is nothing to gain: it reads {now} now and {best} at best",
    ),
    (
        "none_projected",
        "none of the {_} plans can be projected for `{query}`",
    ),
    // What a recommendation rests on.
    (
        "judged_by",
        "the query is `{query}`: every plan is judged …",
    ),
    ("sort_from", "sort columns come from {columns}"),
    ("independent", "the query's columns are independent: …"),
    ("independent", "the query's {_} columns are independent: …"),
    ("bytes_read", "bytes read: whole rows of the data …"),
    (
        "ranked",
        "ranked by payback {_} saving at least {pct}% of the best saving; …",
    ),
    (
        "only_script",
        "only what the {dialect} script carries out: {missing}",
    ),
    ("codec_rule", "{codec}: {rule} asks for a better codec"),
    ("lance_not_sorted", "Lance is maintained, not sorted: …"),
    // Notes of a projection.
    ("single_unit", "the target layout is a single row group: …"),
    (
        "single_unit_partitions",
        "every partition ends up as one row group: …",
    ),
    ("skew", "not calibrated: how many rows share one value …"),
    ("secondary", "secondary ORDER BY columns are assumed …"),
    (
        "loses_order",
        "`{column}` loses the order it has today: a lookup on it goes from {before}% to {after}% of the data",
    ),
    (
        "keeps_order",
        "no --order-by: `{column}` is the order the data is written in, …",
    ),
    (
        "key_order",
        "no --order-by: sorted by the query key `{column}`, …",
    ),
    (
        "dirty_order",
        "no --order-by: the selected partitions are sorted by `{column}`, …",
    ),
    ("full_rewrite", "projected as a full rewrite, …"),
    ("surgical", "surgical rewrite: …"),
    (
        "nothing_to_compact",
        "no fragment is small or deleted enough …",
    ),
    (
        "compacts",
        "compact_files rewrites {n} of {total} fragments",
    ),
    (
        "optimizes",
        "optimize_indices indexes the {n} rows an index misses",
    ),
    (
        "index_lookup",
        "an index lookup reads one page of its index …",
    ),
    ("vector_search", "a nearest-neighbour search is counted …"),
    ("no_index", "no index on this column: …"),
    (
        "lance_no_partitions",
        "Lance datasets have no partitions: …",
    ),
    // What a projection assumes.
    ("codec", "{from} → {to}: bytes × {factor}"),
    ("sort", "`{column}` sorted inside each partition: …"),
    (
        "dictionary",
        "a regained dictionary saves {pct}% of a PLAIN chunk",
    ),
    ("row_spread", "rows are spread evenly …"),
    ("bloom_fpp", "Bloom filters: 1% false positives"),
    (
        "page_index",
        "inside a row group a lookup reads only the pages …",
    ),
    (
        "lance_index_page",
        "a Lance BTREE index reads one page of {n} entries",
    ),
];

/// The code and the values of `text`; `None` for a sentence no shape fits.
pub fn coded(text: &str) -> Option<Coded> {
    SHAPES.iter().find_map(|(code, shape)| {
        Some(Coded {
            code: (*code).into(),
            params: fit(shape, text)?,
        })
    })
}

/// [`coded`] for each of `texts`. The planner writes no sentence without a
/// shape; a test build says so at once.
pub(super) fn all<'a>(texts: impl IntoIterator<Item = &'a String>) -> Vec<Coded> {
    texts.into_iter().map(|t| of(t)).collect()
}

pub(super) fn of(text: &str) -> Coded {
    let c = coded(text);
    debug_assert!(c.is_some(), "a sentence without a code: {text}");
    c.unwrap_or_else(|| Coded {
        code: "other".into(),
        params: BTreeMap::new(),
    })
}

/// The values of `text` where `shape` has names, when it has that shape.
fn fit(shape: &str, text: &str) -> Option<BTreeMap<String, String>> {
    let (shape, open) = match shape.strip_suffix('…') {
        Some(s) => (s.trim_end(), true),
        None => (shape, false),
    };
    let mut parts = shape.split('{');
    let mut rest = text.strip_prefix(parts.next()?)?;
    let mut out = BTreeMap::new();
    let mut parts = parts.peekable();
    while let Some(p) = parts.next() {
        let (name, after) = p.split_once('}')?;
        let value = if after.is_empty() {
            std::mem::take(&mut rest)
        } else {
            let last = parts.peek().is_none() && !open;
            let at = if last {
                rest.strip_suffix(after)?.len()
            } else {
                rest.find(after)?
            };
            let v = &rest[..at];
            rest = &rest[at + after.len()..];
            v
        };
        if name != "_" {
            out.insert(name.to_string(), value.to_string());
        }
    }
    (open || rest.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(c: &Coded) -> Vec<(&str, &str)> {
        c.params
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    #[test]
    fn sentences_give_their_code_and_values() {
        let c = coded("none of the 4 plans tried makes `point:id` read less: the layout already serves it: it reads 1.0 MiB of 9.0 MiB, about one of 9 row groups").unwrap();
        assert_eq!(c.code, "none_served");
        assert_eq!(
            params(&c),
            [
                ("now", "1.0 MiB"),
                ("query", "point:id"),
                ("table", "9.0 MiB"),
                ("units", "9")
            ]
        );
        let c = coded("SNAPPY → ZSTD: bytes × 0.75").unwrap();
        assert_eq!(c.code, "codec");
        assert_eq!(
            params(&c),
            [("factor", "0.75"), ("from", "SNAPPY"), ("to", "ZSTD")]
        );
        assert_eq!(coded(super::super::SKEW_NOTE).unwrap().code, "skew");
        assert_eq!(coded("something new"), None);
    }
}
