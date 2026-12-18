//! A large Delta table modelled from its log (6.0), as a large Iceberg
//! table is from its manifests ([`super::manifest_stats`]).
//!
//! Above [`MANIFEST_FIRST_FILES`](super::manifest_stats::MANIFEST_FIRST_FILES)
//! live data files, the footers of a sample are read (the same files every
//! scan, by a hash of their path); every other file is modelled from its
//! `add` action's statistics: rows from `numRecords`, and one whole-file
//! interval (`minValues`, `maxValues`) and null count (`nullCount`) on the
//! columns whose order can matter — query keys, then time and integer
//! columns. The log records no column sizes: a modelled file's bytes are
//! split between its columns as the sampled footers split theirs.
//!
//! What the log's statistics cannot say is judged from the sampled footers
//! instead, and the scan warns (`W_DELTA_STATS_LIMITED`):
//!
//! - Delta keeps statistics of the first `delta.dataSkippingNumIndexedCols`
//!   columns (32 by default), or of `delta.dataSkippingStatsColumns`: a
//!   query key outside them has no interval in the log.
//! - String bounds are cut to `delta.dataSkippingStringPrefixLength`
//!   characters (32 by default). A cut maximum is no upper bound until it
//!   is extended ([`keycodec::bytes_key_open_max`]); and a prefix shorter
//!   than [`MIN_USEFUL_TRUNCATION`] cannot place sorted keys that share a
//!   prefix apart, so such a column is judged from the footers, as on
//!   Iceberg.
//! - Timestamps are kept to the millisecond: a maximum is extended to the
//!   end of its millisecond.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value as Json;

use super::delta::{SNode, SType, delta_key_kind};
use super::manifest_stats::{MANIFEST, MAX_ORDERED_COLUMNS, MIN_USEFUL_TRUNCATION};
use crate::error::warn;
use crate::keycodec::{self, KeyKind};
use crate::model::{ChunkRow, EncList, FileKind, KeyBytes, OptU64, ProbeStatus};
use crate::scan::Builder;

/// String statistics Delta keeps, in characters, unless the table says.
const DEFAULT_STRING_PREFIX: usize = 32;
/// Leading columns Delta keeps statistics of, unless the table says.
const DEFAULT_INDEXED_COLUMNS: i64 = 32;

/// One column given per-file intervals from the log.
#[derive(Debug, Clone)]
pub(super) struct StatsCol {
    pub field_id: i32,
    pub path: String,
    /// Physical names, as the statistics are keyed.
    phys: Vec<String>,
    kind: KeyKind,
    /// The Delta type (`long`, `timestamp`, `decimal(10,2)`…).
    ty: String,
    scale: i32,
    is_key: bool,
}

/// What a modelled file's statistics are read for.
#[derive(Debug)]
pub(super) struct StatsPlan {
    pub cols: Vec<StatsCol>,
    /// Share of the live data files whose footers are read.
    pub rate: f64,
    /// String statistics kept, in characters.
    prefix: usize,
    /// What the table configures to have statistics, for warnings.
    indexed: String,
    /// Query keys the log's statistics cannot order, and why.
    unusable_keys: Vec<(String, String)>,
}

/// A modelled file's intervals on the planned columns, by position in
/// [`StatsPlan::cols`].
#[derive(Debug)]
pub(super) struct FileBounds {
    pub file_id: u64,
    rows: u64,
    cols: Vec<ColBounds>,
}

/// A planned column's position, bounds and null count in one file.
type ColBounds = (usize, Option<Vec<u8>>, Option<Vec<u8>>, Option<u64>);

/// A leaf column reached through structs only (arrays and maps keep no
/// statistics).
struct Leaf {
    path: String,
    phys: Vec<String>,
    ty: String,
}

fn leaves(fields: &[SNode], path: &str, phys: &[String], out: &mut Vec<Leaf>) {
    for f in fields {
        let p = if path.is_empty() {
            f.logical.clone()
        } else {
            format!("{path}.{}", f.logical)
        };
        let mut ph = phys.to_vec();
        ph.push(f.physical.clone());
        match &f.ty {
            SType::Prim(t) => out.push(Leaf {
                path: p,
                phys: ph,
                ty: t.clone(),
            }),
            SType::Struct(fs) => leaves(fs, &p, &ph, out),
            SType::Array(_) | SType::Map(..) => {}
        }
    }
}

/// The physical path of each query key a scan knows before reading the
/// footers, for their page indexes (declared keys, and `table_keys`).
pub(super) fn physical_paths(b: &Builder, fields: &[SNode], declared: &[String]) -> Vec<String> {
    let mut all = Vec::new();
    leaves(fields, "", &[], &mut all);
    all.into_iter()
        .filter(|l| {
            declared.iter().any(|d| d.eq_ignore_ascii_case(&l.path))
                || b.fields
                    .id_for_path(&l.path)
                    .is_some_and(|id| b.table_keys.iter().any(|k| k.field_id == id))
        })
        .map(|l| l.phys.join("."))
        .collect()
}

/// The columns modelled files get intervals on: query keys (declared and
/// the table's own), then time, integer and decimal columns, at most
/// [`MAX_ORDERED_COLUMNS`] besides the keys. Partition columns are not in
/// the data files and have no statistics.
pub(super) fn plan(
    b: &Builder,
    fields: &[SNode],
    partition_cols: &BTreeSet<String>,
    declared: &[String],
    conf: &dyn Fn(&str) -> Option<String>,
    rate: f64,
) -> StatsPlan {
    let prefix = conf("delta.dataSkippingStringPrefixLength")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_STRING_PREFIX);
    let indexed = match conf("delta.dataSkippingStatsColumns") {
        Some(c) if !c.trim().is_empty() => format!("delta.dataSkippingStatsColumns = {}", c.trim()),
        _ => {
            let n = conf("delta.dataSkippingNumIndexedCols")
                .and_then(|v| v.trim().parse::<i64>().ok())
                .unwrap_or(DEFAULT_INDEXED_COLUMNS);
            if n < 0 {
                "every column (delta.dataSkippingNumIndexedCols = -1)".into()
            } else {
                format!("the first {n} columns (delta.dataSkippingNumIndexedCols)")
            }
        }
    };
    let mut all = Vec::new();
    leaves(fields, "", &[], &mut all);
    let mut cols = Vec::new();
    let mut rest = Vec::new();
    let mut unusable_keys = Vec::new();
    for l in all {
        if partition_cols.contains(&l.path) {
            continue;
        }
        let Some(field_id) = b.fields.id_for_path(&l.path) else {
            continue;
        };
        let kind = delta_key_kind(&l.ty);
        let is_key = declared.iter().any(|d| d.eq_ignore_ascii_case(&l.path))
            || b.table_keys.iter().any(|k| k.field_id == field_id);
        let why = match kind {
            KeyKind::Bool | KeyKind::Unsupported => Some(None),
            KeyKind::Bytes if l.ty != "string" => Some(None),
            KeyKind::Bytes if prefix < MIN_USEFUL_TRUNCATION => Some(Some(format!(
                "the log keeps its bounds cut to {prefix} characters (delta.dataSkippingStringPrefixLength), too short to place sorted values that share a prefix apart"
            ))),
            _ => None,
        };
        if let Some(reason) = why {
            if is_key && let Some(r) = reason {
                unusable_keys.push((l.path.clone(), r));
            }
            continue;
        }
        let scale =
            l.ty.strip_prefix("decimal(")
                .and_then(|r| r.strip_suffix(')'))
                .and_then(|r| r.split(',').nth(1))
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or(0);
        let col = StatsCol {
            field_id,
            path: l.path,
            phys: l.phys,
            kind,
            ty: l.ty,
            scale,
            is_key,
        };
        if is_key {
            cols.push(col);
        } else if matches!(kind, KeyKind::Temporal | KeyKind::Int | KeyKind::Decimal) {
            rest.push(col);
        }
    }
    rest.sort_by_key(|c| (c.kind != KeyKind::Temporal, c.field_id));
    cols.extend(rest.into_iter().take(MAX_ORDERED_COLUMNS));
    StatsPlan {
        cols,
        rate,
        prefix,
        indexed,
        unusable_keys,
    }
}

/// The value at `top` → physical path in a statistics object.
fn at<'a>(stats: &'a Json, top: &str, phys: &[String]) -> Option<&'a Json> {
    let mut v = stats.get(top)?;
    for p in phys {
        v = v.get(p)?;
    }
    (!v.is_null()).then_some(v)
}

/// `text` (`-12.5`, `1.25E+3`) × 10^scale, when exact.
fn decimal_unscaled(text: &str, scale: i32) -> Option<i128> {
    let t = text.trim();
    let (mant, exp) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], t[i + 1..].parse::<i32>().ok()?),
        None => (t, 0),
    };
    let (neg, mant) = match mant.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, mant.strip_prefix('+').unwrap_or(mant)),
    };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    let digits = format!("{int}{frac}");
    if !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let mut v: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse().ok()?
    };
    // `v × 10^(exp - frac digits)` brought to `scale`.
    let shift = scale.checked_add(exp)?.checked_sub(frac.len() as i32)?;
    if shift >= 0 {
        v = v.checked_mul(10i128.checked_pow(shift as u32)?)?;
    } else {
        let d = 10i128.checked_pow(shift.unsigned_abs())?;
        if v % d != 0 {
            return None;
        }
        v /= d;
    }
    Some(if neg { -v } else { v })
}

/// Microseconds of a statistics timestamp or date, and the digits of
/// second fraction it was written with.
fn micros(ty: &str, v: &Json) -> Option<(i64, usize)> {
    let s = v.as_str()?.trim();
    if ty == "date" {
        let d = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
        let days = d
            .signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?)
            .num_days();
        return Some((days.checked_mul(86_400_000_000)?, 6));
    }
    let digits = s
        .split_once('.')
        .map_or(0, |(_, f)| f.bytes().take_while(u8::is_ascii_digit).count());
    let us = match chrono::DateTime::parse_from_rfc3339(s) {
        Ok(d) => d.timestamp_micros(),
        Err(_) => chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
            .or_else(|_| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f"))
            .ok()?
            .and_utc()
            .timestamp_micros(),
    };
    Some((us, digits))
}

impl StatsPlan {
    /// The sort key of one bound, as a footer of the same column encodes
    /// it, never tighter than the true bound.
    fn key(&self, c: &StatsCol, v: &Json, is_max: bool) -> Option<Vec<u8>> {
        match c.kind {
            KeyKind::Int => Some(keycodec::int_key(KeyKind::Int, v.as_i64()?)),
            KeyKind::Float => keycodec::float_key(v.as_f64()?),
            KeyKind::Decimal => {
                let text = match v {
                    Json::String(s) => s.clone(),
                    // A JSON number past 15 digits has gone through a
                    // double: not exact.
                    Json::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
                    Json::Number(n) => {
                        let t = n.to_string();
                        if t.bytes().filter(u8::is_ascii_digit).count() > 15 {
                            return None;
                        }
                        t
                    }
                    _ => return None,
                };
                keycodec::decimal_key(decimal_unscaled(&text, c.scale)?, c.scale, c.scale)
            }
            KeyKind::Temporal => {
                let (us, digits) = micros(&c.ty, v)?;
                // Kept to the millisecond (or less): the maximum is
                // anywhere in its last unit.
                let us = if is_max && digits < 6 {
                    us.saturating_add(10i64.pow(6 - digits as u32) - 1)
                } else {
                    us
                };
                Some(keycodec::int_key(KeyKind::Temporal, us))
            }
            KeyKind::Bytes => {
                let s = v.as_str()?;
                if !is_max {
                    // A cut minimum is still a lower bound.
                    return Some(keycodec::bytes_key(s.as_bytes(), false));
                }
                if s.chars().count() >= self.prefix {
                    // Possibly cut (and perhaps followed by a tie-breaker
                    // character): the prefix, open above.
                    let cut: String = s.chars().take(self.prefix).collect();
                    Some(keycodec::bytes_key_open_max(cut.as_bytes()))
                } else {
                    Some(keycodec::bytes_key(s.as_bytes(), true))
                }
            }
            _ => None,
        }
    }

    /// The bounds of one modelled file, from its `add` statistics.
    pub fn file(&self, file_id: u64, rows: u64, text: &str) -> FileBounds {
        let stats: Json = serde_json::from_str(text).unwrap_or(Json::Null);
        let cols = self
            .cols
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let lo = at(&stats, "minValues", &c.phys).and_then(|v| self.key(c, v, false));
                let hi = at(&stats, "maxValues", &c.phys).and_then(|v| self.key(c, v, true));
                // Half an interval is no interval.
                let (lo, hi) = match (lo, hi) {
                    (Some(l), Some(h)) if l <= h => (Some(l), Some(h)),
                    _ => (None, None),
                };
                let nulls = at(&stats, "nullCount", &c.phys).and_then(Json::as_u64);
                (i, lo, hi, nulls)
            })
            .collect();
        FileBounds {
            file_id,
            rows,
            cols,
        }
    }
}

/// Adds the modelled files' chunks (after the sampled footers are in):
/// each planned column gets the file's interval and a share of its bytes,
/// the share the sampled footers give that column; the other columns'
/// shares go to their `extra_bytes`. Without a footer read, a file's bytes
/// are split evenly between the columns.
pub(super) fn finish(b: &mut Builder, plan: &StatsPlan, files: Vec<FileBounds>) {
    if files.is_empty() {
        return;
    }
    // Bytes of each column over the bytes of the sampled files.
    let sampled: BTreeSet<u64> = b
        .files
        .iter()
        .filter(|f| f.kind == FileKind::Data && f.probe == ProbeStatus::Ok)
        .map(|f| f.file_id)
        .collect();
    let mut by_field: BTreeMap<i32, u64> = BTreeMap::new();
    for c in &b.chunks {
        if sampled.contains(&c.file_id) {
            *by_field.entry(c.field_id).or_default() += c.compressed_bytes;
        }
    }
    let sampled_bytes: u64 = sampled
        .iter()
        .map(|id| b.files[*id as usize].size_bytes)
        .sum();
    let share: HashMap<i32, f64> = if sampled_bytes > 0 && !by_field.is_empty() {
        by_field
            .iter()
            .map(|(id, n)| (*id, *n as f64 / sampled_bytes as f64))
            .collect()
    } else {
        let ids: Vec<i32> = b
            .fields
            .ids()
            .into_iter()
            .filter(|id| {
                b.fields
                    .get(*id)
                    .is_some_and(|f| !f.is_tombstoned && f.key_kind != KeyKind::Unsupported)
            })
            .collect();
        let n = ids.len().max(1) as f64;
        ids.into_iter().map(|id| (id, 1.0 / n)).collect()
    };
    let planned: BTreeSet<i32> = plan.cols.iter().map(|c| c.field_id).collect();
    let mut modelled_bytes = 0u64;
    let mut with_bounds = vec![0u64; plan.cols.len()];
    for fb in &files {
        let size = b.files[fb.file_id as usize].size_bytes;
        modelled_bytes += size;
        b.files[fb.file_id as usize].probe = ProbeStatus::Skipped(MANIFEST.into());
        for (i, lo, hi, nulls) in &fb.cols {
            let c = &plan.cols[*i];
            if lo.is_some() {
                with_bounds[*i] += 1;
            }
            if c.kind == KeyKind::Decimal {
                b.decimal_scales.insert((fb.file_id, c.field_id), c.scale);
            }
            let bytes = share.get(&c.field_id).copied().unwrap_or(0.0) * size as f64;
            b.chunks.push(ChunkRow {
                file_id: fb.file_id,
                unit_ordinal: 0,
                field_id: c.field_id,
                row_count: fb.rows,
                compressed_bytes: bytes.round() as u64,
                uncompressed_bytes: OptU64::NONE,
                unencoded_bytes: OptU64::NONE,
                codec: None,
                encodings: EncList::default(),
                data_page_plain_ratio: None,
                dict_present: false,
                null_count: (*nulls).into(),
                distinct_count: OptU64::NONE,
                min_sort_key: lo.as_deref().map(KeyBytes::new),
                max_sort_key: hi.as_deref().map(KeyBytes::new),
                min_display: None,
                max_display: None,
                has_bloom: false,
                has_page_index: false,
                min_rank: OptU64::NONE,
                max_rank: OptU64::NONE,
            });
        }
    }
    for (id, s) in &share {
        if !planned.contains(id) {
            b.fields
                .add_extra_bytes(*id, (s * modelled_bytes as f64).round() as u64);
        }
    }
    b.warn(
        warn::FOOTER_SAMPLE,
        format!(
            "{} data files modelled from their Delta log statistics; footers read for a {:.2}% sample (encodings, codecs, row groups and column sizes are estimated from it; --full-footers reads all)",
            files.len(),
            plan.rate * 100.0
        ),
    );
    for (path, why) in &plan.unusable_keys {
        b.warn(
            warn::DELTA_STATS_LIMITED,
            format!("query key `{path}`: {why}; its order is judged from the sampled footers"),
        );
    }
    for (c, n) in plan.cols.iter().zip(&with_bounds) {
        if c.is_key && *n == 0 {
            b.warn(
                warn::DELTA_STATS_LIMITED,
                format!(
                    "query key `{}` has no statistics in the Delta log (statistics are kept for {}): its order is judged from the sampled footers",
                    c.path, plan.indexed
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn col(kind: KeyKind, ty: &str, scale: i32) -> StatsCol {
        StatsCol {
            field_id: 1,
            path: "c".into(),
            phys: vec!["c".into()],
            kind,
            ty: ty.into(),
            scale,
            is_key: true,
        }
    }

    fn plan(prefix: usize) -> StatsPlan {
        StatsPlan {
            cols: Vec::new(),
            rate: 1.0,
            prefix,
            indexed: String::new(),
            unusable_keys: Vec::new(),
        }
    }

    #[test]
    fn decimals_parse_exactly_or_not_at_all() {
        assert_eq!(decimal_unscaled("12.5", 2), Some(1250));
        assert_eq!(decimal_unscaled("-0.01", 2), Some(-1));
        assert_eq!(decimal_unscaled("1.25E+3", 2), Some(125_000));
        assert_eq!(decimal_unscaled("7", 0), Some(7));
        assert_eq!(decimal_unscaled("1.234", 2), None);
        assert_eq!(decimal_unscaled("abc", 2), None);
    }

    #[test]
    fn a_millisecond_maximum_covers_its_millisecond() {
        let p = plan(32);
        let ts = col(KeyKind::Temporal, "timestamp", 0);
        let v = json!("2024-01-01T00:00:00.123Z");
        let lo = p.key(&ts, &v, false).unwrap();
        let hi = p.key(&ts, &v, true).unwrap();
        let base = 1_704_067_200_123_000i64;
        assert_eq!(lo, keycodec::int_key(KeyKind::Temporal, base));
        assert_eq!(hi, keycodec::int_key(KeyKind::Temporal, base + 999));
        // Microseconds are exact.
        let v = json!("2024-01-01T00:00:00.123456");
        assert_eq!(
            p.key(&ts, &v, true).unwrap(),
            keycodec::int_key(KeyKind::Temporal, base + 456)
        );
        let d = col(KeyKind::Temporal, "date", 0);
        assert_eq!(
            p.key(&d, &json!("1970-01-02"), false).unwrap(),
            keycodec::int_key(KeyKind::Temporal, 86_400_000_000)
        );
    }

    #[test]
    fn a_cut_string_maximum_stays_an_upper_bound() {
        let p = plan(4);
        let s = col(KeyKind::Bytes, "string", 0);
        // Short of the prefix: exact.
        assert_eq!(
            p.key(&s, &json!("abc"), true).unwrap(),
            keycodec::bytes_key(b"abc", true)
        );
        // At the prefix, or past it with a tie-breaker: the prefix, open.
        let open = keycodec::bytes_key_open_max(b"abcd");
        assert_eq!(p.key(&s, &json!("abcd"), true).unwrap(), open);
        assert_eq!(p.key(&s, &json!("abcd\u{10FFFF}"), true).unwrap(), open);
        let real = keycodec::bytes_key("abcdé".as_bytes(), true);
        assert!(open > real);
        // A minimum stays as it is.
        assert_eq!(
            p.key(&s, &json!("abcd"), false).unwrap(),
            keycodec::bytes_key(b"abcd", false)
        );
    }

    #[test]
    fn nested_physical_names_are_followed() {
        let stats = json!({"minValues": {"col-s": {"col-x": 3}}});
        let phys = vec!["col-s".to_string(), "col-x".to_string()];
        assert_eq!(at(&stats, "minValues", &phys), Some(&json!(3)));
        assert_eq!(at(&stats, "maxValues", &phys), None);
    }
}
