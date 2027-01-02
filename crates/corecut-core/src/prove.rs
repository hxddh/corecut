//! Did a rewrite do what it was for? The snapshots before and after, held
//! against each other query by query: what each one read, what the plan
//! said it would read, what it reads now. Works whoever ran the rewrite.
//!
//! It proves bytes, not time, and compares metadata: that the rows and
//! columns are still there, never that their contents are the same.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::model::{FileKind, Format, ProbeStatus, Reachability};
use crate::sim::SimPlan;
use crate::workload::{Query, QueryReads, ReadsBasis, Replay, or_reason, reason_code};

/// A prediction holds within this share of itself …
pub const TOLERANCE: f64 = 0.25;
/// … or within this share of the table.
pub const TOLERANCE_POINTS: f64 = 0.02;
/// Reading this share of what was read before is no gain.
const NO_GAIN: f64 = 0.9;
/// Differences under this share of the table are noise.
const NOISE: f64 = 0.001;

/// What became of one query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// It reads as little as predicted, or less.
    Delivered,
    /// It reads less than before, but more than predicted.
    Partly,
    /// A gain was predicted and it reads (nearly) what it read before.
    NotDelivered,
    /// It reads what it read before, and no gain was predicted.
    Unchanged,
    /// It reads more than before, though a plan was meant to help.
    Worse,
    /// It reads less than before, and nothing was predicted.
    Less,
    /// It reads more than before, and nothing was predicted.
    More,
    /// No number: see the query's `reason`.
    Unknown,
}

/// One query, before and after.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProofQuery {
    /// The query, `?` for its values unless they were asked for.
    pub text: String,
    /// Bytes read: measured when `measured`, else replayed on metadata.
    pub before_bytes: Option<u64>,
    /// Bytes the plan predicted, when there is a plan to hold it to.
    pub predicted_bytes: Option<u64>,
    pub after_bytes: Option<u64>,
    /// `before_bytes / after_bytes`: under 1 when it reads more. `None`
    /// without both numbers or when nothing is read any more.
    pub times_less: Option<f64>,
    pub verdict: Verdict,
    /// `before_bytes` and `after_bytes` come from a measurement file.
    pub measured: bool,
    /// Requests, when measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_requests: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_requests: Option<u64>,
    /// The replays in full: files, row groups, unpruned columns.
    pub before: Option<QueryReads>,
    pub predicted: Option<QueryReads>,
    pub after: Option<QueryReads>,
    /// Why a number is missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// [`reason_code`] of `reason`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
}

/// Whether the table is still the same table, from metadata alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Integrity {
    /// Live rows (deleted ones left out); `None` when metadata cannot say.
    pub rows_before: Option<u64>,
    pub rows_after: Option<u64>,
    /// `None` when either side is unknown.
    pub rows_match: Option<bool>,
    pub columns_missing: Vec<String>,
    pub columns_added: Vec<String>,
    /// Columns whose kind of value changed.
    pub columns_retyped: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Stable codes of what `note` says, for translations: one of
    /// [`INTEGRITY_CODES`], as `before.` or `after.` and the reason that
    /// side's rows are not known, or alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub note_codes: Vec<String>,
}

/// What [`Integrity::note_codes`] are made of.
pub const INTEGRITY_CODES: [&str; 4] = [
    ROWS_PARTIAL.0,
    ROWS_UNCOUNTED.0,
    ROWS_DELETES.0,
    "rows_differ",
];
const ROWS_PARTIAL: (&str, &str) = ("partial_scan", "the scan stopped before it read every file");
const ROWS_UNCOUNTED: (&str, &str) = ("uncounted_file", "a data file's row count is not known");
const ROWS_DELETES: (&str, &str) = (
    "uncounted_deletes",
    "its delete files do not say how many live rows they remove",
);

impl Integrity {
    /// Nothing is known to be lost.
    pub fn ok(&self) -> bool {
        self.rows_match != Some(false)
            && self.columns_missing.is_empty()
            && self.columns_retyped.is_empty()
    }
}

/// One side of the proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProofSide {
    pub location: String,
    pub format: Format,
    pub scanned_at_ms: i64,
    pub files: u64,
    pub units: u64,
    pub data_bytes: u64,
}

/// What a number of the proof rests on: a stable code, and its English
/// text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BasisNote {
    pub code: String,
    pub text: String,
}

/// The proof.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proof {
    pub before: ProofSide,
    pub after: ProofSide,
    pub queries: Vec<ProofQuery>,
    pub integrity: Integrity,
    /// Every predicted query is as predicted (`None`: nothing predicted).
    pub prediction_ok: Option<bool>,
    /// No query fell short of its prediction or reads more than before,
    /// and no row or column is known to be lost.
    pub passed: bool,
    pub basis_notes: Vec<BasisNote>,
}

/// Bytes and requests of one measured read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasuredRead {
    pub bytes_read: u64,
    #[serde(default)]
    pub iops: Option<u64>,
}

/// One measured query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasuredQuery {
    pub text: String,
    #[serde(default)]
    pub before: Option<MeasuredRead>,
    #[serde(default)]
    pub after: Option<MeasuredRead>,
}

/// `corecut.lance-measured/v1`: what the Lance maintenance script measured
/// with the reader's own counters, before and after its work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LanceMeasured {
    pub schema: String,
    #[serde(default)]
    pub dataset_id: Option<String>,
    pub queries: Vec<MeasuredQuery>,
    #[serde(default)]
    pub rows_before: Option<u64>,
    #[serde(default)]
    pub rows_after: Option<u64>,
}

/// The schema [`LanceMeasured::parse`] accepts.
pub const MEASURED_SCHEMA: &str = "corecut.lance-measured/v1";

impl LanceMeasured {
    pub fn parse(text: &str) -> Result<Self> {
        let m: Self = serde_json::from_str(text).map_err(|e| {
            // Where, not what: the file holds query values.
            CoreError::InvalidArgument(format!(
                "not a {MEASURED_SCHEMA} file (line {}, column {})",
                e.line(),
                e.column()
            ))
        })?;
        if m.schema != MEASURED_SCHEMA {
            return Err(CoreError::InvalidArgument(format!(
                "not a {MEASURED_SCHEMA} file: its schema is `{}`",
                m.schema
            )));
        }
        Ok(m)
    }
}

/// Holds `after` against `before` for `queries`, and against what `plan`
/// predicted on `before` when given. `show_values` keeps the queries'
/// literals in the texts.
pub fn prove(
    before: &Snapshot,
    after: &Snapshot,
    queries: &[Query],
    plan: Option<&SimPlan>,
    measured: Option<&LanceMeasured>,
    show_values: bool,
) -> Result<Proof> {
    if queries.is_empty() {
        return Err(CoreError::InvalidArgument(
            "a proof needs at least one query".into(),
        ));
    }
    compare(before, after, queries, plan, measured, show_values)
}

/// [`prove`], also without a query: then only whether `after` is still the
/// same table.
pub fn compare(
    before: &Snapshot,
    after: &Snapshot,
    queries: &[Query],
    plan: Option<&SimPlan>,
    measured: Option<&LanceMeasured>,
    show_values: bool,
) -> Result<Proof> {
    let (rb, ra) = (Replay::new(before)?, Replay::new(after)?);
    if let Some(id) = measured.and_then(|m| m.dataset_id.as_deref())
        && !id.is_empty()
        && ![before, after]
            .iter()
            .any(|s| s.dataset.meta.dataset_id == id)
    {
        return Err(CoreError::InvalidArgument(
            "the measurements are of another dataset than these snapshots".into(),
        ));
    }
    // Matched in one spelling, values included.
    let mut runs: BTreeMap<String, &MeasuredQuery> = BTreeMap::new();
    for q in measured.iter().flat_map(|m| &m.queries) {
        if let Ok(p) = Query::parse(&q.text) {
            runs.insert(p.text(true), q);
        }
    }
    let mut out = Vec::new();
    let mut bases = BTreeSet::new();
    for q in queries {
        let now = or_reason(rb.reads(q))?;
        let predicted = plan
            .map(|p| or_reason(rb.predict(p, q, None)))
            .transpose()?;
        // A column the rewrite lost is the proof's finding, not a mistake
        // in the query (which already resolved before).
        // A shuffled copy is read in order.
        let on_copy = plan
            .filter(|p| p.shuffle)
            .map(|_| q.in_order())
            .unwrap_or_else(|| q.clone());
        let then = match ra.reads(&on_copy) {
            Ok(r) => Ok(r),
            Err(CoreError::Unsupported(m) | CoreError::InvalidArgument(m)) => Err(m),
            Err(e) => return Err(e),
        };
        let run = runs
            .get(&q.text(true))
            .and_then(|r| Some((r.before?, r.after?)));
        let (b, a) = match &run {
            Some((b, a)) => (Some(b.bytes_read), Some(a.bytes_read)),
            None => (
                now.as_ref().ok().map(|r| r.bytes),
                then.as_ref().ok().map(|r| r.bytes),
            ),
        };
        let reason = if b.is_some() && a.is_some() {
            predicted.as_ref().and_then(|p| p.as_ref().err())
        } else {
            now.as_ref().err().or(then.as_ref().err())
        }
        .cloned();
        let predicted = predicted.and_then(std::result::Result::ok);
        for r in [now.as_ref().ok(), then.as_ref().ok()]
            .into_iter()
            .flatten()
        {
            if run.is_none() {
                bases.insert(r.basis);
            }
        }
        bases.extend(predicted.as_ref().map(|p| p.basis));
        let table = then
            .as_ref()
            .ok()
            .map(|r| r.total_bytes)
            .filter(|&n| n > 0)
            .or_else(|| now.as_ref().ok().map(|r| r.total_bytes).filter(|&n| n > 0))
            .unwrap_or(after.assessment.totals.active_data_bytes);
        out.push(ProofQuery {
            text: q.text(show_values),
            before_bytes: b,
            predicted_bytes: predicted.as_ref().map(|p| p.bytes),
            after_bytes: a,
            times_less: match (b, a) {
                (Some(b), Some(a)) if a > 0 => Some(b as f64 / a as f64),
                (Some(0), Some(0)) => Some(1.0),
                _ => None,
            },
            verdict: match (b, a) {
                (Some(b), Some(a)) => verdict(b, predicted.as_ref().map(|p| p.bytes), a, table),
                _ => Verdict::Unknown,
            },
            measured: run.is_some(),
            before_requests: run.and_then(|r| r.0.iops),
            after_requests: run.and_then(|r| r.1.iops),
            before: now.ok(),
            predicted,
            after: then.ok(),
            reason_code: reason.as_deref().map(|r: &str| reason_code(r).to_string()),
            reason,
        });
    }
    let integrity = integrity(before, after, measured);
    let held: Vec<bool> = out
        .iter()
        .filter(|q| q.predicted_bytes.is_some() && q.verdict != Verdict::Unknown)
        .map(|q| {
            matches!(
                q.verdict,
                Verdict::Delivered | Verdict::Unchanged | Verdict::Less
            )
        })
        .collect();
    let passed = integrity.ok()
        && !out.iter().any(|q| {
            matches!(
                q.verdict,
                Verdict::NotDelivered | Verdict::Worse | Verdict::More
            )
        });
    let basis_notes = notes(before, after, &bases, &out);
    Ok(Proof {
        before: side(before),
        after: side(after),
        queries: out,
        integrity,
        prediction_ok: (!held.is_empty()).then(|| held.iter().all(|x| *x)),
        passed,
        basis_notes,
    })
}

fn side(s: &Snapshot) -> ProofSide {
    let t = &s.assessment.totals;
    ProofSide {
        location: s.dataset.meta.location.clone(),
        format: s.dataset.meta.format,
        scanned_at_ms: s.dataset.meta.scanned_at_ms,
        files: t.active_data_files,
        units: if s.dataset.meta.format == Format::Lance {
            s.dataset.fragments.len() as u64
        } else {
            t.units
        },
        data_bytes: t.active_data_bytes,
    }
}

/// `before`, `predicted` and `after` in bytes, on a table of `table`.
fn verdict(before: u64, predicted: Option<u64>, after: u64, table: u64) -> Verdict {
    let (b, a, t) = (before as f64, after as f64, table as f64);
    let noise = NOISE * t;
    let more = a > b * 1.1 && a - b > noise;
    let less = a < NO_GAIN * b && b - a > noise;
    match predicted.map(|p| p as f64) {
        Some(_) if more => Verdict::Worse,
        None if more => Verdict::More,
        // A gain was promised.
        Some(p) if p < NO_GAIN * b && b - p > noise => {
            if !less {
                Verdict::NotDelivered
            } else if a <= p * (1.0 + TOLERANCE) || a - p <= TOLERANCE_POINTS * t {
                Verdict::Delivered
            } else {
                Verdict::Partly
            }
        }
        _ if less => Verdict::Less,
        _ => Verdict::Unchanged,
    }
}

/// Live rows of a snapshot, when its metadata counts them all.
fn live_rows(s: &Snapshot) -> std::result::Result<u64, (&'static str, &'static str)> {
    let ds = &s.dataset;
    if ds.meta.partial {
        return Err(ROWS_PARTIAL);
    }
    let live: Vec<_> = ds.files.iter().filter(|f| f.is_live_data()).collect();
    if live.iter().any(|f| f.row_count.is_none()) {
        return Err(ROWS_UNCOUNTED);
    }
    let counted = |p: &ProbeStatus| {
        use crate::formats::iceberg::{DANGLING, SPREAD};
        matches!(p, ProbeStatus::Skipped(r) if r == DANGLING || r == SPREAD)
    };
    if ds.files.iter().any(|f| {
        f.reachability == Reachability::Active
            && !f.is_pinned()
            && !counted(&f.probe)
            && (f.kind == FileKind::EqualityDelete
                || (f.kind == FileKind::PositionDelete && f.fragment_id.is_none()))
    }) {
        return Err(ROWS_DELETES);
    }
    let ids: BTreeSet<u64> = live.iter().filter_map(|f| f.fragment_id).collect();
    let deleted: u64 = ds
        .fragments
        .iter()
        .filter(|f| ids.contains(&f.fragment_id))
        .map(|f| f.deleted_rows)
        .sum();
    // Several files of one Lance fragment hold the same rows.
    let rows: u64 = if ds.meta.format == Format::Lance {
        ds.fragments
            .iter()
            .filter(|f| ids.contains(&f.fragment_id))
            .map(|f| f.row_count)
            .sum()
    } else {
        live.iter().filter_map(|f| f.row_count).sum()
    };
    Ok(rows.saturating_sub(deleted))
}

/// Columns with what they hold. Writers spell a list's items differently
/// (`tags.list.element`, `tags.list.item`, `tags.bag.array_element`): one
/// name for all. Partition columns count wherever they are stored.
fn columns(s: &Snapshot) -> BTreeMap<String, Option<crate::keycodec::KeyKind>> {
    let ds = &s.dataset;
    let mut out = BTreeMap::new();
    for f in ds
        .fields
        .iter()
        .filter(|f| !f.is_tombstoned && !f.is_system_lineage)
    {
        let name = f
            .path
            .split('.')
            .enumerate()
            .filter(|(i, p)| {
                *i == 0
                    || !matches!(
                        *p,
                        "list"
                            | "element"
                            | "item"
                            | "bag"
                            | "array"
                            | "array_element"
                            | "key_value"
                    )
            })
            .map(|(_, p)| p)
            .collect::<Vec<_>>()
            .join(".");
        out.insert(name, Some(f.key_kind));
    }
    if ds.meta.format != Format::Iceberg {
        let labels: BTreeSet<&str> = ds
            .fragments
            .iter()
            .filter_map(|f| f.partition.as_deref())
            .collect();
        for p in labels {
            if let Ok(serde_json::Value::Object(m)) = serde_json::from_str(p) {
                for k in m.into_iter().map(|(k, _)| k) {
                    out.entry(k).or_insert(None);
                }
            }
        }
    }
    out
}

fn integrity(before: &Snapshot, after: &Snapshot, measured: Option<&LanceMeasured>) -> Integrity {
    let (cb, ca) = (columns(before), columns(after));
    let minus = |a: &BTreeMap<String, _>, b: &BTreeMap<String, _>| -> Vec<String> {
        a.keys().filter(|k| !b.contains_key(*k)).cloned().collect()
    };
    let (b, a) = (live_rows(before), live_rows(after));
    let (mut note, mut note_codes) = (Vec::new(), Vec::new());
    for (which, r) in [("before", &b), ("after", &a)] {
        if let Err((code, why)) = r {
            note_codes.push(format!("{which}.{code}"));
            note.push(format!("live rows {which} are not known: {why}"));
        }
    }
    // The engine's own count, around the work alone, says more than two
    // scans with other writers in between.
    let counted = measured.and_then(|m| Some((m.rows_before?, m.rows_after?)));
    let (rows_before, rows_after) = counted.map_or((b.ok(), a.ok()), |(b, a)| (Some(b), Some(a)));
    let rows_match = rows_before.zip(rows_after).map(|(b, a)| b == a);
    if rows_match == Some(false) {
        note_codes.push("rows_differ".into());
        note.push(
            "row counts differ: rows were lost or added by the rewrite, or another writer changed the table between the two scans; compare snapshots taken right before and after it".into(),
        );
    }
    let retyped = cb
        .iter()
        .filter_map(|(k, v)| {
            let (v, w) = ((*v)?, (*ca.get(k)?)?);
            (v != w).then(|| k.clone())
        })
        .collect();
    Integrity {
        rows_before,
        rows_after,
        rows_match,
        columns_missing: minus(&cb, &ca),
        columns_added: minus(&ca, &cb),
        columns_retyped: retyped,
        note: (!note.is_empty()).then(|| note.join("; ")),
        note_codes,
    }
}

fn notes(
    before: &Snapshot,
    after: &Snapshot,
    bases: &BTreeSet<ReadsBasis>,
    queries: &[ProofQuery],
) -> Vec<BasisNote> {
    let mut out = Vec::new();
    let mut add = |code: &str| {
        let text = crate::document::proof_note(code).to_string();
        out.push(BasisNote {
            code: code.into(),
            text,
        });
    };
    add("bytes");
    add("integrity");
    for b in bases {
        add(match b {
            ReadsBasis::RowGroups => "row_groups",
            ReadsBasis::Files => "files",
            ReadsBasis::LanceModel => "lance_model",
            ReadsBasis::Batches => "batches",
            ReadsBasis::Quantiles => "quantiles",
            ReadsBasis::Sampled => "sampled",
            ReadsBasis::UpperBound => "upper_bound",
        });
    }
    if queries.iter().any(|q| q.measured) {
        add("measured");
    }
    let (b, a) = (&before.dataset.meta, &after.dataset.meta);
    if b.location != a.location || b.dataset_id != a.dataset_id {
        add("location");
    }
    if b.partial || a.partial {
        add("partial");
    }
    if a.scanned_at_ms < b.scanned_at_ms {
        add("order");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdicts() {
        let t = 1_000_000;
        let v = |b, p, a| verdict(b, p, a, t);
        assert_eq!(v(900_000, Some(100_000), 120_000), Verdict::Delivered);
        assert_eq!(v(900_000, Some(1_000), 20_000), Verdict::Delivered);
        assert_eq!(v(900_000, Some(100_000), 400_000), Verdict::Partly);
        assert_eq!(v(900_000, Some(100_000), 850_000), Verdict::NotDelivered);
        // Within two points of the prediction, and still nothing gained.
        assert_eq!(v(20_000, Some(5_000), 20_000), Verdict::NotDelivered);
        assert_eq!(v(500_000, Some(100_000), 900_000), Verdict::Worse);
        assert_eq!(v(500_000, Some(500_000), 500_000), Verdict::Unchanged);
        assert_eq!(v(500_000, None, 100_000), Verdict::Less);
        assert_eq!(v(500_000, None, 510_000), Verdict::Unchanged);
        assert_eq!(v(500_000, None, 900_000), Verdict::More);
        // A few bytes on a large table are not a regression.
        assert_eq!(v(100, None, 200), Verdict::Unchanged);
        assert_eq!(v(0, Some(0), 0), Verdict::Unchanged);
    }
}
