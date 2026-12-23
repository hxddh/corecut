//! The automatic plan: the rewrite that pays for itself soonest for one
//! declared query, chosen from the plans the snapshot's own facts suggest.
//!
//! Candidates are the query keys (each alone, and pairs of them on the
//! space-filling curve the script's engine applies) × a Bloom filter on a
//! high-cardinality point-predicate column or not × a full rewrite, with
//! ZSTD only where a rule (R1, R2) already asks for a codec; the best of
//! them is also tried as a surgical rewrite when its selection leaves a
//! real part of the table alone.
//! Each one is projected by stage 1 ([`super::project`]: statistics only,
//! nothing read) and judged by the pruning funnel of the query: the bytes
//! it reads before and after, and the queries the rewrite takes to pay
//! for itself. Nothing is weighed in secret: the query, the keys and the
//! ranking rule are returned with the plan.

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use super::coded::{self, Coded};
use super::scripts::{self, Dialect, ScriptOptions};
use super::{CodecSpec, Curve, Projection, QueryOp, QueryShape, Rewrite, SimPlan};
use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::keycodec::KeyKind;
use crate::keys::KeySource;
use crate::model::Format;
use crate::rules::{ColumnStats, RuleId};

/// Most query keys candidates are built from.
pub const MAX_KEYS: usize = 3;

/// Most columns a Bloom filter is tried on.
pub const MAX_BLOOM: usize = 2;

/// Full-rewrite candidates also tried as surgical rewrites, best first.
pub const SURGICAL_TRIES: usize = 1;

/// A surgical selection holding at least this share of the bytes is the
/// full rewrite under another name: not tried.
pub const SURGICAL_MAX_SHARE: f64 = 0.9;

/// Plans saving at least this share of the best saving compete on payback.
pub const COMPETE: f64 = 0.5;

/// A column the candidates sort by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoKey {
    pub column: String,
    /// Where the key comes from; `None` when only the query names it.
    pub source: Option<KeySource>,
}

/// One evaluated plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Candidate {
    pub plan: SimPlan,
    /// The plan in a few words: `ORDER BY ts · Bloom(user_id) · surgical`.
    pub summary: String,
    /// Bytes the query reads now and after the plan (data left by the
    /// funnel plus the delete files read with it).
    pub read_before: u64,
    pub read_after: u64,
    /// Bytes the rewrite reads and writes.
    pub rewrite_bytes: u64,
    /// Queries until the rewrite pays for itself: `rewrite_bytes` over the
    /// bytes each query saves.
    pub payback_queries: Option<u64>,
}

impl Candidate {
    pub fn saved(&self) -> u64 {
        self.read_before.saturating_sub(self.read_after)
    }
}

/// The automatic plan and how it was chosen.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AutoPlan {
    /// The query every candidate is judged by, its columns named.
    pub query: QueryShape,
    /// The columns candidates sort by.
    pub keys: Vec<AutoKey>,
    /// The script's dialect; candidates are limited to what it carries out.
    pub dialect: Dialect,
    /// The chosen plan (`None` when no candidate saves anything).
    pub plan: Option<SimPlan>,
    /// Its stage-1 projection.
    pub projection: Option<Projection>,
    /// The best candidates, the chosen one first (at most three).
    pub top: Vec<Candidate>,
    /// Candidates evaluated.
    pub evaluated: usize,
    /// The maintenance script for the chosen plan.
    pub script: Option<String>,
    /// Why there is no script (a table name it needs, say).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_note: Option<String>,
    /// Why there is no plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What the choice rests on, in words.
    pub assumptions: Vec<String>,
    /// `reason` by its code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<Coded>,
    /// `assumptions` by their codes, one for one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumption_codes: Vec<Coded>,
}

fn dialect_name(d: Dialect) -> &'static str {
    match d {
        Dialect::Duckdb => "DuckDB",
        Dialect::Spark => "Spark",
        Dialect::Iceberg => "Iceberg",
        Dialect::LanceMaintenance => "Lance",
        Dialect::Training => "training",
    }
}

/// The plan in a few words.
pub fn summary(p: &SimPlan) -> String {
    let mut parts = Vec::new();
    if !p.order_by.is_empty() {
        let cols = p.order_by.join(", ");
        parts.push(match p.curve {
            Curve::None => format!("ORDER BY {cols}"),
            Curve::ZOrder => format!("Z-order({cols})"),
            Curve::Hilbert => format!("Hilbert({cols})"),
        });
    }
    if !p.bloom.is_empty() {
        parts.push(format!("Bloom({})", p.bloom.join(", ")));
    }
    if let Some(c) = &p.codec {
        parts.push(c.to_string());
    }
    parts.push(
        match p.rewrite {
            Rewrite::Full => "full rewrite",
            Rewrite::Dirty => "surgical",
        }
        .into(),
    );
    parts.join(" · ")
}

/// How big a change the plan is: columns sorted, a curve, Bloom filters,
/// a codec.
fn change(p: &SimPlan) -> usize {
    p.order_by.len()
        + usize::from(p.curve != Curve::None)
        + p.bloom.len()
        + usize::from(p.codec.is_some())
}

/// Better first: fewer queries to pay back, then more saved, then less
/// rewritten, then the smaller change.
fn rank(a: &Candidate, b: &Candidate) -> Ordering {
    let pb = |c: &Candidate| c.payback_queries.unwrap_or(u64::MAX);
    pb(a)
        .cmp(&pb(b))
        .then(b.saved().cmp(&a.saved()))
        .then(a.rewrite_bytes.cmp(&b.rewrite_bytes))
        .then(change(&a.plan).cmp(&change(&b.plan)))
        .then(a.summary.cmp(&b.summary))
}

/// The plans that save something, best first: those saving at least
/// [`COMPETE`] of the best saving compete on payback, the rest follow.
fn order<T>(all: Vec<(Candidate, T)>) -> Vec<(Candidate, T)> {
    let mut viable: Vec<(Candidate, T)> = all
        .into_iter()
        .filter(|(c, _)| c.payback_queries.is_some())
        .collect();
    let best = viable.iter().map(|(c, _)| c.saved()).max().unwrap_or(0);
    let competes = |c: &Candidate| c.saved() as f64 >= COMPETE * best as f64;
    viable.sort_by(|(a, _), (b, _)| competes(b).cmp(&competes(a)).then(rank(a, b)));
    viable
}

fn candidate(plan: SimPlan, p: &Projection) -> Option<Candidate> {
    let f = p.funnel.as_ref()?;
    let (before, after) = (f.read_before(), f.read_after());
    Some(Candidate {
        summary: summary(&plan),
        plan,
        read_before: before,
        read_after: after,
        rewrite_bytes: p.rewrite_bytes,
        payback_queries: super::payback(p.rewrite_bytes, before, after),
    })
}

/// The share of active data bytes in files a finding points at (a lower
/// bound of a surgical selection, which takes whole partitions).
fn pointed_share(s: &Snapshot) -> f64 {
    let ids: std::collections::BTreeSet<u64> = s
        .assessment
        .findings
        .iter()
        .flat_map(|f| f.file_ids.iter().copied())
        .collect();
    let (mut pointed, mut total) = (0u64, 0u64);
    for f in s.dataset.files.iter().filter(|f| f.is_live_data()) {
        total += f.size_bytes;
        if ids.contains(&f.file_id) {
            pointed += f.size_bytes;
        }
    }
    if total == 0 {
        1.0
    } else {
        pointed as f64 / total as f64
    }
}

/// A column a rewrite can sort by.
fn sortable(c: &ColumnStats) -> bool {
    !c.is_dead
        && !c.is_system_lineage
        && !matches!(c.key_kind, KeyKind::Unsupported | KeyKind::Bool)
}

/// The automatic plan for `base.query` on `s`. From `base` only the query
/// and the target file size are taken; everything else is chosen (an
/// unknown column in the query is an error). A
/// query on the key column (`point`, `range:5`) is pinned to the first
/// query key, so every candidate is judged by the same query. Without a
/// query and without a key there is no plan: that the data is written in a
/// column's order does not say anyone filters on it.
///
/// Lance is never sorted: its one plan is `compact_files` and
/// `optimize_indices`, recommended when fragments are small or deleted or
/// an index misses rows.
pub fn auto_plan(
    s: &Snapshot,
    base: &SimPlan,
    dialect: Option<Dialect>,
    opts: &ScriptOptions,
) -> Result<AutoPlan> {
    let mut a = choose(s, base, dialect, opts)?;
    a.reason_code = a.reason.as_deref().map(coded::of);
    a.assumption_codes = coded::all(&a.assumptions);
    Ok(a)
}

fn choose(
    s: &Snapshot,
    base: &SimPlan,
    dialect: Option<Dialect>,
    opts: &ScriptOptions,
) -> Result<AutoPlan> {
    let format = s.dataset.meta.format;
    let dialect = dialect.unwrap_or_else(|| scripts::default_dialect(format));
    let caps = scripts::capabilities(dialect, s);
    let cols = &s.assessment.columns;

    // The query's own columns first, then the table's query keys.
    let mut keys: Vec<AutoKey> = Vec::new();
    let mut push = |c: &ColumnStats, source: Option<KeySource>| {
        if sortable(c) && !keys.iter().any(|k| k.column == c.path) {
            keys.push(AutoKey {
                column: c.path.clone(),
                source,
            });
        }
    };
    for p in &base.query.predicates {
        if let Some(c) = super::find(cols, &p.column) {
            push(c, None);
        }
    }
    for k in &s.assessment.keys.keys {
        if let Some(c) = cols.iter().find(|c| c.field_id == k.field_id) {
            push(c, Some(k.source));
        }
    }
    keys.truncate(MAX_KEYS);
    let query = match keys.first() {
        Some(k) => base.query.on(&k.column),
        None => base.query.clone(),
    };
    let mut out = AutoPlan {
        query: query.clone(),
        keys: keys.clone(),
        dialect,
        plan: None,
        projection: None,
        top: Vec::new(),
        evaluated: 0,
        script: None,
        script_note: None,
        reason: None,
        assumptions: Vec::new(),
        reason_code: None,
        assumption_codes: Vec::new(),
    };
    if let Some(p) = query
        .predicates
        .iter()
        .find(|p| super::find(cols, &p.column).is_none())
    {
        return Err(CoreError::InvalidArgument(format!(
            "unknown column `{}` in the query",
            p.column
        )));
    }
    if format == Format::Lance {
        return auto_lance(s, base, opts, out);
    }
    if keys.is_empty() {
        let hint = &s.assessment.keys.candidates;
        out.reason = Some(if hint.is_empty() {
            "no query key is known: name the columns queries filter on (--key, or the query's columns)".into()
        } else {
            format!(
                "no query key is known: name the columns queries filter on (--key, or the query's columns), e.g. {}{}",
                hint.iter()
                    .take(3)
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", "),
                match &s.assessment.keys.layout {
                    Some(k) => format!(
                        " (the data is written in `{}` order, which does not say queries filter on it)",
                        k.path
                    ),
                    None => String::new(),
                }
            )
        });
        return Ok(out);
    }
    if !caps.sorts {
        out.reason = Some(format!(
            "the {} script cannot sort a {} table: ask for another dialect",
            dialect_name(dialect),
            format_name(format)
        ));
        return Ok(out);
    }

    // A codec only where a rule asks for one.
    let codec_rule = s
        .assessment
        .findings
        .iter()
        .find(|f| matches!(f.rule, RuleId::R1 | RuleId::R2))
        .map(|f| f.rule);
    let codec = codec_rule.is_some().then(|| CodecSpec {
        name: "ZSTD".into(),
        level: Some(3),
    });
    // Orders: each key alone, and each pair on the engine's curve.
    let mut orders: Vec<(Vec<String>, Curve)> = keys
        .iter()
        .map(|k| (vec![k.column.clone()], Curve::None))
        .collect();
    for &curve in &caps.curves {
        for (i, a) in keys.iter().enumerate() {
            for b in &keys[i + 1..] {
                orders.push((vec![a.column.clone(), b.column.clone()], curve));
            }
        }
    }
    // Bloom filters: on a point predicate's column of many values.
    let mut blooms: Vec<Vec<String>> = vec![Vec::new()];
    if caps.bloom {
        for p in query.predicates.iter().filter(|p| p.op == QueryOp::Point) {
            let Some(c) = super::find(cols, &p.column) else {
                continue;
            };
            if blooms.len() <= MAX_BLOOM
                && !crate::keys::low_cardinality(c, &s.assessment.config)
                && !blooms.iter().any(|b| b.first() == Some(&c.path))
            {
                blooms.push(vec![c.path.clone()]);
            }
        }
    }
    // Every candidate reads the same chunks: gathered once.
    let fields: Vec<i32> = query
        .predicates
        .iter()
        .map(|p| &p.column)
        .chain(keys.iter().map(|k| &k.column))
        .filter_map(|p| super::find(cols, p).map(|c| c.field_id))
        .collect();
    let prep = super::Prepared::new(s, &fields);
    let mut evaluated = 0usize;
    let mut eval = |plan: SimPlan| -> Option<(Candidate, Projection)> {
        evaluated += 1;
        // `project` validates: a plan it refuses is never a candidate.
        let p = super::project_with(s, &plan, None, Some(&prep)).ok()?;
        Some((candidate(plan, &p)?, p))
    };
    let mk = |order_by: &[String], curve: Curve, bloom: &[String], rewrite: Rewrite| SimPlan {
        order_by: order_by.to_vec(),
        curve,
        codec: codec.clone(),
        bloom: bloom.to_vec(),
        target_file_mb: base.target_file_mb,
        rewrite,
        query: query.clone(),
        shuffle: false,
    };
    let mut all: Vec<(Candidate, Projection)> = Vec::new();
    for (order, curve) in &orders {
        for bloom in &blooms {
            all.extend(eval(mk(order, *curve, bloom, Rewrite::Full)));
        }
    }
    // A surgical rewrite of the best full one, when the selection leaves
    // a real part of the table alone (projecting a selection assesses it
    // again, so only one is tried).
    let mut full: Vec<&Candidate> = all
        .iter()
        .map(|(c, _)| c)
        .filter(|c| c.payback_queries.is_some())
        .collect();
    full.sort_by(|a, b| rank(a, b));
    let tries: Vec<SimPlan> = full
        .iter()
        .take(SURGICAL_TRIES)
        .map(|c| SimPlan {
            rewrite: Rewrite::Dirty,
            ..c.plan.clone()
        })
        .filter(|p| {
            // The files findings point at first (no chunk read), then the
            // selection itself.
            if pointed_share(s) >= SURGICAL_MAX_SHARE {
                return false;
            }
            let sg = super::surgical::surgical(s, p);
            // A selection the script cannot name is the full rewrite.
            !sg.file_ids.is_empty()
                && sg.share < SURGICAL_MAX_SHARE
                && scripts::unnameable(s, &sg).is_none()
        })
        .collect();
    for plan in tries {
        all.extend(eval(plan));
    }
    out.evaluated = evaluated;

    // What the best plan would do, to say why none is recommended.
    let best = all
        .iter()
        .min_by_key(|(c, _)| c.read_after)
        .map(|(c, p)| (c.read_before, c.read_after, p.clone()));
    let viable = order(all);

    let shape = query.to_string();
    out.assumptions.push(format!(
        "the query is `{shape}`: every plan is judged by what it reads, and another query can rank them differently"
    ));
    out.assumptions.push(format!(
        "sort columns come from {}",
        keys.iter()
            .map(|k| format!(
                "`{}` ({})",
                k.column,
                match k.source {
                    None => "the query",
                    Some(KeySource::Declared) => "declared",
                    Some(KeySource::SortOrder) => "the table's sort order",
                    Some(KeySource::Identifier) => "identifier field",
                    Some(KeySource::Index) => "a scalar index",
                    Some(KeySource::Clustering) => "the table's clustering",
                    Some(KeySource::Inferred) => "the layout",
                }
            ))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    if query.predicates.len() > 1 {
        out.assumptions
            .push("the query's columns are independent: their pruning multiplies".into());
    }
    out.assumptions.push(
        "bytes read: whole rows of the data the funnel leaves (partitions, zone maps, Bloom filters, indexes) plus the delete files read with it, from the snapshot's statistics (stage 1, nothing sampled)".into(),
    );
    out.assumptions.push(format!(
        "ranked by payback (rewrite bytes ÷ bytes saved per query) among the plans saving at least {:.0}% of the best saving; ties go to the smaller change",
        COMPETE * 100.0
    ));
    let mut missing = Vec::new();
    if caps.curves.is_empty() {
        missing.push("no space-filling curves");
    }
    if !caps.multi_column_order {
        missing.push("no ORDER BY on several columns");
    }
    if !caps.bloom {
        missing.push("no Bloom filters");
    }
    if !missing.is_empty() {
        out.assumptions.push(format!(
            "only what the {} script carries out: {}",
            dialect_name(dialect),
            missing.join(", ")
        ));
    }
    if let (Some(c), Some(r)) = (&codec, codec_rule) {
        out.assumptions
            .push(format!("{c}: {r:?} asks for a better codec"));
    }

    let Some((chosen, projection)) = viable.first().cloned() else {
        out.reason = Some(match best {
            Some((now, after, p)) => format!(
                "none of the {evaluated} plans tried makes `{shape}` read less: {}",
                why_nothing(s, &p, now, after)
            ),
            None => format!("none of the {evaluated} plans can be projected for `{shape}`"),
        });
        return Ok(out);
    };
    out.top = viable.iter().take(3).map(|(c, _)| c.clone()).collect();
    match scripts::emit(dialect, s, &chosen.plan, &projection, opts) {
        Ok(sc) => out.script = Some(sc),
        Err(e) => out.script_note = Some(e.to_string()),
    }
    out.plan = Some(chosen.plan);
    out.projection = Some(projection);
    Ok(out)
}

/// Why the best plan saves nothing: the true reason, not always that the
/// layout is good.
fn why_nothing(s: &Snapshot, best: &Projection, now: u64, after: u64) -> String {
    let t = &s.assessment.totals;
    let mib = super::mib;
    let table = mib(t.active_data_bytes);
    let (units, parts) = (best.after.units, best.after.files);
    if t.units <= 1 {
        format!("the table is one row group ({table}), and every query reads it")
    } else if now as f64 <= 2.0 * t.active_data_bytes as f64 / t.units.max(1) as f64 {
        format!(
            "the layout already serves it: it reads {} of {table}, about one of {} row groups",
            mib(now),
            t.units
        )
    } else if best
        .notes
        .iter()
        .any(|n| n == super::SINGLE_UNIT_NOTE || n == super::SINGLE_UNIT_PARTITIONS_NOTE)
    {
        format!(
            "the table is too small: rewritten, its {table} fit {} (a smaller --target-file-mb makes more)",
            if units == 1 {
                "one row group, which every query reads".to_string()
            } else {
                format!(
                    "one row group in each of {parts} partitions, and a query without a partition filter opens each"
                )
            }
        )
    } else {
        format!(
            "there is nothing to gain: it reads {} now and {} at best",
            mib(now),
            mib(after)
        )
    }
}

/// The one plan a Lance dataset has, when it changes anything.
fn auto_lance(
    s: &Snapshot,
    base: &SimPlan,
    opts: &ScriptOptions,
    mut out: AutoPlan,
) -> Result<AutoPlan> {
    let plan = SimPlan {
        target_file_mb: base.target_file_mb,
        query: out.query.clone(),
        ..SimPlan::default()
    };
    if !super::lance::helps(s, plan.target_file_mb) {
        out.reason = Some(
            "nothing to maintain: every index covers every row, no large vector column lacks one, and no fragment is small or deleted enough to compact".into(),
        );
        return Ok(out);
    }
    let p = super::project(s, &plan, None)?;
    out.evaluated = 1;
    let (before, after) = p
        .funnel
        .as_ref()
        .map_or((0, 0), |f| (f.read_before(), f.read_after()));
    out.query = p
        .funnel
        .as_ref()
        .map_or(out.query, |f| f.query.on(&f.column));
    out.top = vec![Candidate {
        summary: if crate::rules::unindexed_vectors(&s.dataset).is_empty() {
            "compact_files + optimize_indices"
        } else {
            "compact_files + optimize_indices + create_index"
        }
        .into(),
        plan: plan.clone(),
        read_before: before,
        read_after: after,
        rewrite_bytes: p.rewrite_bytes,
        payback_queries: p.payback_queries,
    }];
    out.assumptions = p.notes.clone();
    out.assumptions
        .extend(p.funnel.iter().flat_map(|f| f.notes.clone()));
    out.assumptions
        .push("Lance is maintained, not sorted: lookups go through indexes, not row order".into());
    match scripts::emit(Dialect::LanceMaintenance, s, &plan, &p, opts) {
        Ok(sc) => out.script = Some(sc),
        Err(e) => out.script_note = Some(e.to_string()),
    }
    out.plan = Some(plan);
    out.projection = Some(p);
    Ok(out)
}

fn format_name(f: Format) -> &'static str {
    match f {
        Format::Parquet => "Parquet",
        Format::Iceberg => "Iceberg",
        Format::Delta => "Delta",
        Format::Lance => "Lance",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(
        summary: &str,
        before: u64,
        after: u64,
        rewrite: u64,
        plan: SimPlan,
    ) -> (Candidate, ()) {
        let saved = before - after;
        (
            Candidate {
                plan,
                summary: summary.into(),
                read_before: before,
                read_after: after,
                rewrite_bytes: rewrite,
                payback_queries: (saved > 0).then(|| rewrite.div_ceil(saved)),
            },
            (),
        )
    }

    #[test]
    fn ranking_pays_back_soonest_among_plans_that_save_enough() {
        let p = SimPlan::default();
        let bloom = SimPlan {
            bloom: vec!["b".into()],
            ..SimPlan::default()
        };
        let got = order(vec![
            // Saves 900 for 9,000: 10 queries.
            cand("full", 1000, 100, 9_000, p.clone()),
            // Saves 50 for 100: 2 queries, but under half the best saving.
            cand("tiny", 1000, 950, 100, p.clone()),
            // Saves 600 for 3,000: 5 queries, and competes.
            cand("surgical", 1000, 400, 3_000, p.clone()),
            // Saves nothing.
            cand("none", 1000, 1000, 10, p.clone()),
            // As good as `surgical`, but a bigger change.
            cand("surgical+bloom", 1000, 400, 3_000, bloom),
        ]);
        let names: Vec<&str> = got.iter().map(|(c, _)| c.summary.as_str()).collect();
        assert_eq!(names, ["surgical", "surgical+bloom", "full", "tiny"]);
    }

    #[test]
    fn summaries_name_the_plan() {
        assert_eq!(
            summary(&SimPlan {
                order_by: vec!["ts".into()],
                ..SimPlan::default()
            }),
            "ORDER BY ts · full rewrite"
        );
    }
}
