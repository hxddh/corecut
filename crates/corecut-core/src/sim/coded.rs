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
    // A shuffled copy for training.
    ("shuffled_copy", "a shuffled copy beside the table: …"),
    ("shuffled_once", "the copy has one random order: …"),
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

/// [`SHAPES`] for the texts of warnings.
pub const WARNINGS: &[(&str, &str)] = &[
    (
        "foreign_format",
        "{names} detected; files are analysed as plain Parquet …",
    ),
    (
        "encrypted_footers",
        "encrypted Parquet footers were recorded …",
    ),
    (
        "plaintext_footers",
        "plaintext-footer encrypted Parquet files found",
    ),
    ("alp", "columns use the ALP encoding …"),
    (
        "lance_format",
        "data files use the Lance {version} file format: …",
    ),
    // As versions before 9.0 worded it.
    (
        "lance_format",
        "data files use the Lance {version} file format, …",
    ),
    ("lance_feature", "feature bit {bit} is not known to Corecut"),
    (
        "fuse_retention",
        "retention and orphan analysis disabled by {features}",
    ),
    ("fuse_orphans", "orphan analysis disabled by {features}"),
    (
        "features_not_traversed",
        "Lance features not traversed: {features}",
    ),
    (
        "manifest_list_unreadable",
        "manifest list {path} unreadable: {error}",
    ),
    ("manifest_unreadable", "manifest {path} unreadable: {error}"),
    ("not_probed", "{n} file(s) not probed: {error}"),
    (
        "mixed_versions",
        "data files of {n} Lance file format versions ({versions}): …",
    ),
    (
        "delta_sample",
        "{n} data files modelled from their Delta log statistics; footers read for a {pct}% sample …",
    ),
    (
        "manifest_sample",
        "{n} data files modelled from their manifests; footers read for a {pct}% sample …",
    ),
    (
        "key_no_stats",
        "query key `{column}` has no statistics in the Delta log (statistics are kept for {kept}): …",
    ),
    (
        "key_short_bounds",
        "query key `{column}`: the log keeps its bounds cut to {n} characters …",
    ),
    (
        "metadata_heuristic",
        "current metadata chosen heuristically; …",
    ),
    ("path_outside", "{path} points outside the table location"),
    (
        "delta_outside",
        "the Delta log references files outside the table location …",
    ),
    (
        "format_not_probed",
        "{format} data files are listed but not probed",
    ),
    (
        "mixed_deletes",
        "v2 position delete files remain beside deletion vectors: …",
    ),
    (
        "table_encrypted",
        "the table is encrypted ({_} encryption keys in its metadata, {n} files with key metadata): …",
    ),
    (
        "row_lineage",
        "row lineage is tracked (next-row-id {_}; {n} live data files carry first_row_id): …",
    ),
    (
        "checkpoint_incomplete",
        "_last_checkpoint names version {version}, which has no complete checkpoint; …",
    ),
    (
        "checkpoint_unreadable",
        "checkpoint {version} unreadable ({error}); …",
    ),
    ("variant", "variant columns are recognised but not analysed"),
    (
        "salts_differ",
        "column names are not comparable (redaction salts differ); …",
    ),
    (
        "keys_aligned_none",
        "the after snapshot is judged on the before snapshot's query keys ({keys}); on its own it was judged on none",
    ),
    (
        "keys_aligned",
        "the after snapshot is judged on the before snapshot's query keys ({keys}); on its own it was judged on {own}",
    ),
    (
        "order_changed",
        "the data was written in `{column}` order and no longer is: a lookup on it goes from {before}% to {after}% of the data. …",
    ),
    (
        "format_changed",
        "the two snapshots have different table formats",
    ),
    ("budget", "probe budget exhausted; …"),
    ("partial", "some of the table could not be read; …"),
    ("range_ignored", "the server ignored HTTP Range …"),
    ("orphans_skipped", "orphan listing skipped (--no-orphans)"),
    (
        "later_commit_lost",
        "the version read is not the table's last one: …",
    ),
    (
        "later_commit_files",
        "files of a later, lost commit would look like orphans",
    ),
    (
        "newer_metadata",
        "a newer metadata file than the one read exists: …",
    ),
    (
        "other_metadata",
        "metadata files outside the chosen file's history were found …",
    ),
    (
        "location_differs",
        "table location differs from the scanned location",
    ),
    (
        "manifests_missing",
        "not every manifest list and manifest could be read",
    ),
    ("manifests_unreadable", "{n} manifest(s) could not be read"),
    (
        "fragment_trees",
        "manifest contains fragment trees or overlays",
    ),
    ("tag_unreadable", "tag {name} could not be read"),
    ("branch_unreadable", "branch {name} could not be read"),
    ("branch_no_manifest", "branch {name} has no manifest …"),
    (
        "branch_manifest",
        "a manifest of branch {name} is unreadable",
    ),
    (
        "branch_files",
        "branch {name} references files that could not be resolved",
    ),
    (
        "base_path",
        "base path {path} is outside the scanned location",
    ),
];

/// The code and the values of `text`; `None` for a sentence no shape fits.
pub fn coded(text: &str) -> Option<Coded> {
    find(SHAPES, text)
}

/// The code of each warning's text; `None` where an older version worded it.
pub fn of_warnings(warnings: &[crate::error::Warning]) -> Vec<Option<Coded>> {
    warnings
        .iter()
        .map(|w| find(WARNINGS, &w.message))
        .collect()
}

fn find(shapes: &[(&str, &str)], text: &str) -> Option<Coded> {
    shapes.iter().find_map(|(code, shape)| {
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

    fn rust_files(dir: &std::path::Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                rust_files(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                // Windows checks the sources out with CRLF.
                let text = std::fs::read_to_string(&p).unwrap().replace("\r\n", "\n");
                out.push(text.split("#[cfg(test)]").next().unwrap().to_string());
            }
        }
    }

    /// Reads the texts out of the sources, so one added without a shape
    /// fails here and not in front of a reader.
    #[test]
    fn every_warning_text_has_a_code() {
        let mut files = Vec::new();
        rust_files(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut files,
        );
        let mut seen = 0;
        for f in &files {
            for call in [
                ".warn(",
                "Warning::new(",
                "disable_orphans(",
                "unresolved = Some(",
            ] {
                for site in f.split(call).skip(1) {
                    let end = [");\n", "),\n"].iter().filter_map(|e| site.find(e)).min();
                    let site = &site[..end.unwrap_or(0)];
                    for lit in site.split('"').skip(1).step_by(2).filter(|l| l.len() > 12) {
                        // Any value for a placeholder, but the one reason
                        // that is a sentence of its own.
                        let mut parts = lit.split('{');
                        let mut text = parts.next().unwrap().to_string();
                        for p in parts {
                            let (name, rest) = p.split_once('}').unwrap();
                            text += if name == "why" {
                                "the log keeps its bounds cut to 7 characters"
                            } else {
                                "7"
                            };
                            text += rest;
                        }
                        assert!(find(WARNINGS, &text).is_some(), "no shape: {text}");
                        seen += 1;
                    }
                }
            }
        }
        assert!(seen >= 40, "{seen}");
    }
}
