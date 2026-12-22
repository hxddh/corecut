//! Query keys: the columns queries filter on.
//!
//! A table can be sorted by one key, so “out of order” only means something
//! for the columns queries actually filter on. They come, in order of
//! precedence, from the user (`RuleConfig::keys`), from the table's own
//! declarations (an Iceberg sort order or identifier fields, Parquet
//! `sorting_columns`, Lance scalar indices; recorded at scan time in
//! [`DatasetMeta::table_keys`](crate::model::DatasetMeta::table_keys)).
//! Without any, R3 judges nothing and the assessment names candidates
//! instead. A column the data is visibly written by is the first
//! candidate and no more: that the layout follows it does not say queries
//! filter on it, so it neither earns nor costs score, nor picks a plan.

use serde::{Deserialize, Serialize};

use crate::keycodec::KeyKind;
use crate::model::Dataset;
use crate::rules::{ColumnStats, RuleConfig};

/// Where a query key comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySource {
    /// Declared by the user (`--key`, the app's Columns page).
    Declared,
    /// The table's sort order (Iceberg `sort-orders`, Parquet `sorting_columns`).
    SortOrder,
    /// Iceberg identifier fields.
    Identifier,
    /// A Lance scalar index.
    Index,
    /// A Delta table's liquid clustering columns (`delta.clustering`).
    Clustering,
    /// The data is visibly written in this column's order: only ever
    /// [`QueryKeys::layout`], never a key order is judged on.
    Inferred,
}

/// A key the table declares about itself (recorded at scan time).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableKey {
    pub field_id: i32,
    pub source: KeySource,
}

/// One query key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryKey {
    pub field_id: i32,
    pub path: String,
    pub source: KeySource,
}

/// The query keys an assessment judged order on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryKeys {
    pub keys: Vec<QueryKey>,
    /// Declared names that match no column.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown: Vec<String>,
    /// Keys whose order cannot be judged (a handful of values, Boolean):
    /// named so a silent R3 is explained.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unjudged: Vec<String>,
    /// With no key known: columns worth declaring (time and identifier
    /// columns first).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<String>,
    /// With no key known: the column the data is visibly written by. A
    /// rewrite keeps this order unless told otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<QueryKey>,
}

impl QueryKeys {
    pub fn contains(&self, field_id: i32) -> bool {
        self.keys.iter().any(|k| k.field_id == field_id)
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

/// A column whose order could matter to a query.
fn orderable(c: &ColumnStats, cfg: &RuleConfig) -> bool {
    crate::rules::r3_eligible(c)
        && !matches!(c.key_kind, KeyKind::Unsupported | KeyKind::Bool)
        && !low_cardinality(c, cfg)
}

pub(crate) fn low_cardinality(c: &ColumnStats, cfg: &RuleConfig) -> bool {
    match &c.intra {
        Some(p) => p.max_distinct_endpoints as u64 <= cfg.r3_low_cardinality && p.endpoints_repeat,
        None => {
            let o = &c.overlap;
            o.distinct_endpoints as u64 <= cfg.r3_low_cardinality
                && o.distinct_endpoints < o.intervals
        }
    }
}

/// The overlap R3 judges a column by (inside partitions when there are two
/// or more).
fn judged_ebsf(c: &ColumnStats) -> Option<f64> {
    match &c.intra {
        Some(p) => p.ebsf,
        None => c.overlap.ebsf,
    }
}

/// The largest EBSF at which a column counts as the one the data is
/// written by.
pub const INFERRED_MAX_EBSF: f64 = 0.5;

/// Resolves the query keys of `ds`.
pub fn resolve(ds: &Dataset, cfg: &RuleConfig, cols: &[ColumnStats]) -> QueryKeys {
    let path_of = |id: i32| {
        ds.fields
            .iter()
            .find(|f| f.field_id == id)
            .map(|f| f.path.clone())
            .unwrap_or_else(|| format!("<field {id}>"))
    };
    let mut out = QueryKeys::default();
    if !cfg.keys.is_empty() {
        for name in &cfg.keys {
            let hit = ds
                .fields
                .iter()
                .filter(|f| !f.is_tombstoned)
                .find(|f| f.path == *name)
                .or_else(|| {
                    ds.fields
                        .iter()
                        .filter(|f| !f.is_tombstoned)
                        .find(|f| f.path.eq_ignore_ascii_case(name))
                });
            match hit {
                Some(f) if !out.contains(f.field_id) => out.keys.push(QueryKey {
                    field_id: f.field_id,
                    path: f.path.clone(),
                    source: KeySource::Declared,
                }),
                Some(_) => {}
                None => out.unknown.push(name.clone()),
            }
        }
        if !out.keys.is_empty() {
            out.unjudged = out
                .keys
                .iter()
                .filter(|k| {
                    !cols
                        .iter()
                        .any(|c| c.field_id == k.field_id && orderable(c, cfg))
                })
                .map(|k| k.path.clone())
                .collect();
            return out;
        }
    }
    for k in &ds.meta.table_keys {
        let live = ds
            .fields
            .iter()
            .any(|f| f.field_id == k.field_id && !f.is_tombstoned);
        if live && !out.contains(k.field_id) {
            out.keys.push(QueryKey {
                field_id: k.field_id,
                path: path_of(k.field_id),
                source: k.source,
            });
        }
    }
    // A table's own keys of a handful of values (`ORDER BY region, ts`
    // judges `region`) say nothing about order: the layout decides then.
    let judgeable = |id: i32| cols.iter().any(|c| c.field_id == id && orderable(c, cfg));
    if !out.keys.is_empty() && !out.keys.iter().any(|k| judgeable(k.field_id)) {
        out.unjudged = out.keys.drain(..).map(|k| k.path).collect();
    }
    if !out.keys.is_empty() {
        return out;
    }
    // The layout: the orderable column with the lowest overlap, when it is
    // clearly ordered (time columns win ties).
    let min_chunks = cfg.r3_min_chunks;
    let best = cols
        .iter()
        .filter(|c| orderable(c, cfg) && c.chunks >= min_chunks)
        .filter_map(|c| judged_ebsf(c).map(|e| (c, e)))
        .filter(|(_, e)| *e <= INFERRED_MAX_EBSF)
        .min_by(|(a, ea), (b, eb)| {
            ea.total_cmp(eb)
                .then((b.key_kind == KeyKind::Temporal).cmp(&(a.key_kind == KeyKind::Temporal)))
                .then(a.field_id.cmp(&b.field_id))
        });
    out.layout = best.map(|(c, _)| QueryKey {
        field_id: c.field_id,
        path: c.path.clone(),
        source: KeySource::Inferred,
    });
    let mut cands: Vec<&ColumnStats> = cols.iter().filter(|c| orderable(c, cfg)).collect();
    cands.sort_by_key(|c| {
        (
            c.key_kind != KeyKind::Temporal,
            !matches!(c.key_kind, KeyKind::Int | KeyKind::UInt),
            std::cmp::Reverse(c.compressed_bytes),
        )
    });
    let layout = out.layout.as_ref().map(|k| k.path.clone());
    let others = cands.into_iter().map(|c| c.path.clone());
    out.candidates = layout
        .iter()
        .cloned()
        .chain(others.filter(|p| Some(p) != layout.as_ref()))
        .take(3)
        .collect();
    out
}
