//! Column statistics of Iceberg data files, read from their manifests.
//!
//! A large table is modelled from its manifests: one interval per data
//! file on the columns whose order can matter (query keys, time and integer
//! columns), the bytes of the other columns added up per column. Footers
//! are read for a sample of files only (chosen by a hash of their path, so
//! the same files every scan), for what manifests do not record: encodings,
//! codecs, row groups, writers.

use std::collections::HashMap;

use apache_avro::types::Value as Avro;

use crate::keycodec::{self, KeyKind};

/// Footers are read for every data file of a table with at most this many.
pub const MANIFEST_FIRST_FILES: u64 = 1_000;
/// Data files whose footers are read on a larger table, by default.
pub const DEFAULT_FOOTER_SAMPLE: usize = 200;
/// At most this many columns get per-file intervals (besides query keys).
pub const MAX_ORDERED_COLUMNS: usize = 6;
/// String bounds shorter than this cannot place sorted keys that share a
/// prefix (paths, URLs, tenant ids) apart: such a column is judged from
/// the footers read instead.
pub const MIN_USEFUL_TRUNCATION: usize = 64;
/// `files.probe` of a data file modelled from its manifest entry (an
/// Iceberg manifest, or a Delta log's file statistics).
pub const MANIFEST: &str = "manifest";

/// How one column's bounds are decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColType {
    pub kind: KeyKind,
    /// The Iceberg type (`long`, `timestamp`, `decimal(10,2)`…).
    pub ty: String,
    pub scale: i32,
}

/// What to read of each manifest entry.
#[derive(Debug, Clone)]
pub struct StatsPlan {
    /// Columns that get per-file intervals.
    pub cols: HashMap<i32, ColType>,
    /// Field IDs present in the current schema (column_sizes for IDs outside
    /// this set count as dropped/tombstoned dead bytes).
    pub schema_ids: std::collections::BTreeSet<i32>,
    /// Share of data files whose footers are read.
    pub rate: f64,
}

/// One column of a data file, from its manifest entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestCol {
    pub field_id: i32,
    pub bytes: u64,
    pub nulls: Option<u64>,
    pub lo: Option<Vec<u8>>,
    pub hi: Option<Vec<u8>>,
}

/// The statistics kept of a data file that is not sampled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryStats {
    pub cols: Vec<ManifestCol>,
    /// Bytes belonging to columns dropped from the current schema.
    pub tombstoned_bytes: u64,
}

/// Whether the footer of `path` is read, at `rate` (FNV-1a of the path).
pub fn sampled(path: &str, rate: f64) -> bool {
    if rate >= 1.0 {
        return true;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in path.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h % 1_000_000) as f64 / 1_000_000.0 < rate
}

/// The decoding of an Iceberg primitive type, when its order is usable.
pub fn col_type(ty: &str, kind: KeyKind) -> Option<ColType> {
    if matches!(kind, KeyKind::Unsupported | KeyKind::Bool) {
        return None;
    }
    let scale = ty
        .strip_prefix("decimal(")
        .and_then(|r| r.strip_suffix(')'))
        .and_then(|r| r.split(',').nth(1))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    Some(ColType {
        kind,
        ty: ty.to_string(),
        scale,
    })
}

fn le_i64(raw: &[u8]) -> Option<i64> {
    match raw.len() {
        4 => Some(i64::from(i32::from_le_bytes(raw.try_into().ok()?))),
        8 => Some(i64::from_le_bytes(raw.try_into().ok()?)),
        _ => None,
    }
}

/// A sort key from an Iceberg single-value bound, encoded as the footer
/// path encodes the same column (temporal values in microseconds).
pub fn bound_key(t: &ColType, raw: &[u8], is_max: bool) -> Option<Vec<u8>> {
    match t.kind {
        KeyKind::Temporal => {
            let v = le_i64(raw)?;
            let us = match t.ty.as_str() {
                "date" => v.saturating_mul(86_400_000_000),
                "timestamp_ns" | "timestamptz_ns" => v.div_euclid(1000),
                _ => v,
            };
            Some(keycodec::int_key(KeyKind::Temporal, us))
        }
        KeyKind::Int => Some(keycodec::int_key(KeyKind::Int, le_i64(raw)?)),
        KeyKind::UInt => {
            let v = match raw.len() {
                4 => u64::from(u32::from_le_bytes(raw.try_into().ok()?)),
                8 => u64::from_le_bytes(raw.try_into().ok()?),
                _ => return None,
            };
            Some(keycodec::uint_key(v))
        }
        KeyKind::Float => {
            let v = match raw.len() {
                4 => f64::from(f32::from_le_bytes(raw.try_into().ok()?)),
                8 => f64::from_le_bytes(raw.try_into().ok()?),
                _ => return None,
            };
            keycodec::float_key(v)
        }
        KeyKind::Decimal => {
            let u = keycodec::be_twos_complement_to_i128(raw)?;
            keycodec::decimal_key(u, t.scale, t.scale)
        }
        KeyKind::Bytes => Some(keycodec::bytes_key(raw, is_max)),
        KeyKind::Bool | KeyKind::Unsupported => None,
    }
}

fn unwrap_union(v: &Avro) -> &Avro {
    match v {
        Avro::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

fn field<'a>(v: &'a Avro, name: &str) -> Option<&'a Avro> {
    match unwrap_union(v) {
        Avro::Record(fields) => fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| unwrap_union(v)),
        _ => None,
    }
}

/// An Iceberg `map<int, V>` (an array of key/value records).
fn int_map(v: Option<&Avro>) -> impl Iterator<Item = (i32, &Avro)> {
    let items: &[Avro] = match v.map(unwrap_union) {
        Some(Avro::Array(a)) => a,
        _ => &[],
    };
    items.iter().filter_map(|kv| {
        let k = match field(kv, "key")? {
            Avro::Int(k) => *k,
            Avro::Long(k) => *k as i32,
            _ => return None,
        };
        Some((k, field(kv, "value")?))
    })
}

fn as_u64(v: &Avro) -> Option<u64> {
    match v {
        Avro::Long(x) => Some((*x).max(0) as u64),
        Avro::Int(x) => Some(i64::from(*x).max(0) as u64),
        _ => None,
    }
}

fn as_bytes(v: &Avro) -> Option<&[u8]> {
    match v {
        Avro::Bytes(b) | Avro::Fixed(_, b) => Some(b),
        _ => None,
    }
}

/// The statistics of one `data_file` record: intervals of the planned
/// columns; the bytes of every other column go to `extra`.
pub fn entry_stats(df: &Avro, plan: &StatsPlan, extra: &mut HashMap<i32, u64>) -> EntryStats {
    let mut cols: HashMap<i32, ManifestCol> = HashMap::new();
    let mut tombstoned_bytes = 0u64;
    let empty_col = |field_id: i32| ManifestCol {
        field_id,
        bytes: 0,
        nulls: None,
        lo: None,
        hi: None,
    };
    for (k, v) in int_map(field(df, "column_sizes")) {
        let Some(b) = as_u64(v) else { continue };
        if !plan.schema_ids.is_empty() && !plan.schema_ids.contains(&k) {
            tombstoned_bytes = tombstoned_bytes.saturating_add(b);
            *extra.entry(k).or_default() += b;
        } else if plan.cols.contains_key(&k) {
            cols.entry(k).or_insert_with(|| empty_col(k)).bytes = b;
        } else {
            *extra.entry(k).or_default() += b;
        }
    }
    for (k, v) in int_map(field(df, "null_value_counts")) {
        if plan.cols.contains_key(&k) {
            cols.entry(k).or_insert_with(|| empty_col(k)).nulls = as_u64(v);
        }
    }
    for (name, is_max) in [("lower_bounds", false), ("upper_bounds", true)] {
        for (k, v) in int_map(field(df, name)) {
            let (Some(t), Some(raw)) = (plan.cols.get(&k), as_bytes(v)) else {
                continue;
            };
            let key = bound_key(t, raw, is_max);
            let c = cols.entry(k).or_insert_with(|| empty_col(k));
            if is_max {
                c.hi = key;
            } else {
                c.lo = key;
            }
        }
    }
    let mut cols: Vec<ManifestCol> = cols.into_values().collect();
    cols.sort_by_key(|c| c.field_id);
    EntryStats {
        cols,
        tombstoned_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_encode_as_footers_do() {
        let ts = col_type("timestamp", KeyKind::Temporal).unwrap();
        assert_eq!(
            bound_key(&ts, &5_000_000i64.to_le_bytes(), false),
            Some(keycodec::int_key(KeyKind::Temporal, 5_000_000))
        );
        let date = col_type("date", KeyKind::Temporal).unwrap();
        assert_eq!(
            bound_key(&date, &2i32.to_le_bytes(), false),
            Some(keycodec::int_key(KeyKind::Temporal, 2 * 86_400_000_000))
        );
        let dec = col_type("decimal(10,2)", KeyKind::Decimal).unwrap();
        assert_eq!(dec.scale, 2);
        assert_eq!(
            bound_key(&dec, &[0x01, 0x00], false),
            keycodec::decimal_key(256, 2, 2)
        );
        let s = col_type("string", KeyKind::Bytes).unwrap();
        assert_eq!(
            bound_key(&s, b"abc", true),
            Some(keycodec::bytes_key(b"abc", true))
        );
        assert!(col_type("boolean", KeyKind::Bool).is_none());
    }

    #[test]
    fn sampling_is_stable_and_near_its_rate() {
        let picked = (0..100_000)
            .filter(|i| sampled(&format!("s3://b/t/data/part-{i:06}.parquet"), 0.01))
            .count();
        assert!((700..1300).contains(&picked), "{picked}");
        assert_eq!(sampled("x", 0.5), sampled("x", 0.5));
        assert!(sampled("anything", 1.0));
    }
}
