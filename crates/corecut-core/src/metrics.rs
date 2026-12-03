//! Interval metrics over zone maps (spec §5.1–§5.2).
//!
//! Every chunk with both sort keys is an interval `[l, h]` on the column's
//! number axis ([`Axis`]: 8 value bytes after the column's common prefix,
//! relative to its smallest bound) carrying `b` compressed bytes and
//! `r` rows. Rows are assumed uniform over an interval; a point interval
//! (`l == h`) puts all its rows on an atom.

use serde::{Deserialize, Serialize};

use crate::model::ChunkRow;

/// One interval on the axis.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Interval {
    pub lo: f64,
    pub hi: f64,
    pub bytes: u64,
    pub rows: u64,
}

/// A column's number axis: 8 value bytes taken after the bytes every bound
/// shares, relative to the smallest bound.
///
/// Decimal keys carry 16 value bytes and strings up to 32, so the first 8
/// bytes are often identical for a whole column (small decimals, ISO
/// timestamps, URLs). Skipping the common prefix keeps the axis
/// order-preserving while giving it resolution where the bounds differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Axis {
    /// Value bytes shared by every bound.
    pub lcp: usize,
    pub origin: u64,
}

impl Axis {
    /// Axis of the chunks that have both bounds.
    pub fn of(chunks: &[&ChunkRow]) -> Self {
        let keys: Vec<&[u8]> = chunks
            .iter()
            .filter(|c| c.min_sort_key.is_some() && c.max_sort_key.is_some())
            .flat_map(|c| [c.min_sort_key.as_deref(), c.max_sort_key.as_deref()])
            .flatten()
            .map(|k| k.get(1..).unwrap_or(&[]))
            .collect();
        let Some(first) = keys.first() else {
            return Self::default();
        };
        let lcp = keys.iter().skip(1).fold(first.len(), |n, k| {
            n.min(
                first
                    .iter()
                    .zip(k.iter())
                    .take_while(|(a, b)| a == b)
                    .count(),
            )
        });
        let origin = keys.iter().map(|k| window(k, lcp)).min().unwrap_or(0);
        Self { lcp, origin }
    }

    /// Position of a key relative to the origin.
    pub fn pos(&self, key: &[u8]) -> f64 {
        window(key.get(1..).unwrap_or(&[]), self.lcp).wrapping_sub(self.origin) as f64
    }
}

/// The 8 bytes of `body` from `lcp`, zero-padded, big-endian.
fn window(body: &[u8], lcp: usize) -> u64 {
    let mut b = [0u8; 8];
    let rest = body.get(lcp..).unwrap_or(&[]);
    let n = rest.len().min(8);
    b[..n].copy_from_slice(&rest[..n]);
    u64::from_be_bytes(b)
}

/// Intervals of the given chunks; chunks without both keys are reported as
/// unknown bytes.
pub fn intervals(chunks: &[&ChunkRow]) -> (Vec<Interval>, u64) {
    let axis = Axis::of(chunks);
    let mut out = Vec::with_capacity(chunks.len());
    let mut unknown = 0u64;
    for c in chunks {
        match (&c.min_sort_key, &c.max_sort_key) {
            (Some(lo), Some(hi)) => {
                let (a, b) = (axis.pos(lo), axis.pos(hi));
                if a.is_finite() && b.is_finite() {
                    out.push(Interval {
                        lo: a.min(b),
                        hi: a.max(b),
                        bytes: c.compressed_bytes,
                        rows: c.row_count,
                    });
                } else {
                    unknown += c.compressed_bytes;
                }
            }
            _ => unknown += c.compressed_bytes,
        }
    }
    (out, unknown)
}

/// A maximal piece of the axis with constant coverage, or an atom.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Piece {
    pub lo: f64,
    pub hi: f64,
    /// Row mass on the piece.
    pub mass: f64,
    /// Bytes of the intervals covering the piece.
    pub bytes: f64,
    /// Number of intervals covering the piece.
    pub depth: u32,
}

/// Sweep the intervals into open segments and atoms, ordered by position
/// (an atom at `x` sorts before the segment starting at `x`).
pub fn pieces(iv: &[Interval]) -> Vec<Piece> {
    if iv.is_empty() {
        return Vec::new();
    }
    // Open segments from non-degenerate intervals.
    #[derive(Clone, Copy)]
    struct Ev {
        x: f64,
        d_depth: i64,
        d_bytes: f64,
        d_density: f64,
    }
    let mut ev: Vec<Ev> = Vec::with_capacity(iv.len() * 2);
    for i in iv.iter().filter(|i| i.hi > i.lo) {
        let rho = i.rows as f64 / (i.hi - i.lo);
        ev.push(Ev {
            x: i.lo,
            d_depth: 1,
            d_bytes: i.bytes as f64,
            d_density: rho,
        });
        ev.push(Ev {
            x: i.hi,
            d_depth: -1,
            d_bytes: -(i.bytes as f64),
            d_density: -rho,
        });
    }
    ev.sort_by(|a, b| a.x.total_cmp(&b.x));
    let mut out = Vec::new();
    let (mut depth, mut bytes, mut density) = (0i64, 0f64, 0f64);
    let mut k = 0;
    while k < ev.len() {
        let x = ev[k].x;
        while k < ev.len() && ev[k].x == x {
            depth += ev[k].d_depth;
            bytes += ev[k].d_bytes;
            density += ev[k].d_density;
            k += 1;
        }
        if depth > 0 && k < ev.len() {
            let next = ev[k].x;
            out.push(Piece {
                lo: x,
                hi: next,
                mass: (density * (next - x)).max(0.0),
                bytes: bytes.max(0.0),
                depth: depth as u32,
            });
        }
    }
    // Atoms: every coordinate holding a point interval. Coverage is closed.
    let mut los: Vec<(f64, u64)> = iv.iter().map(|i| (i.lo, i.bytes)).collect();
    let mut his: Vec<(f64, u64)> = iv.iter().map(|i| (i.hi, i.bytes)).collect();
    los.sort_by(|a, b| a.0.total_cmp(&b.0));
    his.sort_by(|a, b| a.0.total_cmp(&b.0));
    let prefix = |v: &[(f64, u64)]| {
        let mut p = Vec::with_capacity(v.len() + 1);
        p.push(0u64);
        for (_, b) in v {
            p.push(p.last().copied().unwrap_or(0) + b);
        }
        p
    };
    let (plo, phi) = (prefix(&los), prefix(&his));
    let mut atoms: Vec<(f64, u64)> = iv
        .iter()
        .filter(|i| i.hi == i.lo)
        .map(|i| (i.lo, i.rows))
        .collect();
    atoms.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut a = 0;
    while a < atoms.len() {
        let x = atoms[a].0;
        let mut rows = 0u64;
        while a < atoms.len() && atoms[a].0 == x {
            rows += atoms[a].1;
            a += 1;
        }
        let n_lo = los.partition_point(|(v, _)| *v <= x);
        let n_hi = his.partition_point(|(v, _)| *v < x);
        out.push(Piece {
            lo: x,
            hi: x,
            mass: rows as f64,
            bytes: (plo[n_lo] - phi[n_hi]) as f64,
            depth: (n_lo - n_hi) as u32,
        });
    }
    out.sort_by(|p, q| {
        p.lo.total_cmp(&q.lo)
            .then((p.hi - p.lo).total_cmp(&(q.hi - q.lo)))
    });
    out
}

/// Overlap metrics of one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnOverlap {
    /// Chunks with usable bounds.
    pub intervals: usize,
    /// Distinct interval endpoints.
    pub distinct_endpoints: usize,
    /// Expected byte scan fraction for a random equality predicate.
    pub ebsf: Option<f64>,
    pub mean_overlap_depth: Option<f64>,
    pub unknown_bytes: u64,
    pub total_bytes: u64,
}

/// Spec §5.1.
pub fn column_overlap(chunks: &[&ChunkRow]) -> ColumnOverlap {
    let (iv, unknown) = intervals(chunks);
    let total: u64 = iv.iter().map(|i| i.bytes).sum();
    let mut ends: Vec<f64> = iv.iter().flat_map(|i| [i.lo, i.hi]).collect();
    ends.sort_by(f64::total_cmp);
    ends.dedup();
    let base = ColumnOverlap {
        intervals: iv.len(),
        distinct_endpoints: ends.len(),
        ebsf: None,
        mean_overlap_depth: None,
        unknown_bytes: unknown,
        total_bytes: total,
    };
    if iv.is_empty() {
        return base;
    }
    let ps = pieces(&iv);
    let m: f64 = ps.iter().map(|p| p.mass).sum();
    let b = total as f64;
    if m <= 0.0 || b <= 0.0 {
        return ColumnOverlap {
            ebsf: Some(1.0),
            mean_overlap_depth: Some(1.0),
            ..base
        };
    }
    let ebsf: f64 = ps.iter().map(|p| (p.mass / m) * (p.bytes / b)).sum();
    let depth: f64 = ps.iter().map(|p| (p.mass / m) * f64::from(p.depth)).sum();
    ColumnOverlap {
        ebsf: Some(ebsf.clamp(0.0, 1.0)),
        mean_overlap_depth: Some(depth.max(0.0)),
        ..base
    }
}

/// Down-sampled overlap depth (spec §5.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Skyline {
    pub buckets: Vec<f32>,
    pub x_min: f64,
    pub x_max: f64,
    /// No interval had bounds.
    pub empty: bool,
    /// All bounds are the same value.
    pub degenerate: bool,
}

pub const SKYLINE_MIN: usize = 16;
pub const SKYLINE_MAX: usize = 4096;

/// Skyline with `n` buckets (clamped to `[16, 4096]`). Every value is finite.
pub fn skyline(chunks: &[&ChunkRow], n: usize) -> Skyline {
    let n = n.clamp(SKYLINE_MIN, SKYLINE_MAX);
    let (iv, _) = intervals(chunks);
    if iv.is_empty() {
        return Skyline {
            buckets: vec![0.0; n],
            x_min: 0.0,
            x_max: 0.0,
            empty: true,
            degenerate: false,
        };
    }
    let x_min = iv.iter().map(|i| i.lo).fold(f64::INFINITY, f64::min);
    let x_max = iv.iter().map(|i| i.hi).fold(f64::NEG_INFINITY, f64::max);
    let ps = pieces(&iv);
    if x_max <= x_min {
        let d = ps.iter().map(|p| p.depth).max().unwrap_or(0) as f32;
        return Skyline {
            buckets: vec![d; n],
            x_min,
            x_max,
            empty: false,
            degenerate: true,
        };
    }
    let width = (x_max - x_min) / n as f64;
    let mut num = vec![0f64; n];
    let mut den = vec![0f64; n];
    let mut len_num = vec![0f64; n];
    let bucket_of =
        |x: f64| (((x - x_min) / width).floor() as isize).clamp(0, n as isize - 1) as usize;
    for p in &ps {
        if p.hi <= p.lo {
            let k = bucket_of(p.lo);
            num[k] += f64::from(p.depth) * p.mass;
            den[k] += p.mass;
            continue;
        }
        let (b0, b1) = (bucket_of(p.lo), bucket_of(p.hi));
        for (k, ((nk, dk), lk)) in num
            .iter_mut()
            .zip(den.iter_mut())
            .zip(len_num.iter_mut())
            .enumerate()
            .take(b1 + 1)
            .skip(b0)
        {
            let lo = x_min + k as f64 * width;
            let hi = lo + width;
            let ov = (p.hi.min(hi) - p.lo.max(lo)).max(0.0);
            if ov <= 0.0 {
                continue;
            }
            let frac = ov / (p.hi - p.lo);
            *nk += f64::from(p.depth) * p.mass * frac;
            *dk += p.mass * frac;
            *lk += f64::from(p.depth) * ov;
        }
    }
    let buckets = (0..n)
        .map(|k| {
            let v = if den[k] > 0.0 {
                num[k] / den[k]
            } else {
                len_num[k] / width
            };
            if v.is_finite() {
                v.max(0.0) as f32
            } else {
                0.0
            }
        })
        .collect();
    Skyline {
        buckets,
        x_min,
        x_max,
        empty: false,
        degenerate: false,
    }
}

/// Fixed-point decimal string with 6 places (spec §5.4).
pub fn ratio_str(v: f64) -> String {
    if v.is_finite() {
        format!("{v:.6}")
    } else {
        "0.000000".into()
    }
}

/// Serde adapter writing `f64` ratios as fixed-point strings.
pub mod fixed6 {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&super::ratio_str(*v))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }

    /// `Option<f64>` variant.
    pub mod opt {
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(v: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
            match v {
                Some(x) => s.serialize_some(&super::super::ratio_str(*x)),
                None => s.serialize_none(),
            }
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
            let s: Option<String> = Option::deserialize(d)?;
            s.map(|x| x.parse().map_err(serde::de::Error::custom))
                .transpose()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keycodec::{KeyKind, int_key};

    fn chunk(lo: i64, hi: i64, bytes: u64, rows: u64) -> ChunkRow {
        ChunkRow {
            file_id: 0,
            unit_ordinal: 0,
            field_id: 1,
            row_count: rows,
            compressed_bytes: bytes,
            uncompressed_bytes: None,
            codec: None,
            encodings: vec![],
            data_page_plain_ratio: None,
            dict_present: false,
            null_count: None,
            distinct_count: None,
            min_sort_key: Some(int_key(KeyKind::Int, lo)),
            max_sort_key: Some(int_key(KeyKind::Int, hi)),
            min_display: None,
            max_display: None,
            has_bloom: false,
            has_page_index: false,
            min_rank: None,
            max_rank: None,
        }
    }

    fn refs(v: &[ChunkRow]) -> Vec<&ChunkRow> {
        v.iter().collect()
    }

    #[test]
    fn sorted_equal_chunks_give_one_over_n() {
        let v: Vec<ChunkRow> = (0..4)
            .map(|i| chunk(i * 100, i * 100 + 99, 1000, 100))
            .collect();
        let o = column_overlap(&refs(&v));
        assert!((o.ebsf.unwrap() - 0.25).abs() < 1e-9, "{o:?}");
        assert!((o.mean_overlap_depth.unwrap() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn fully_overlapping_chunks_scan_everything() {
        let v: Vec<ChunkRow> = (0..4).map(|_| chunk(0, 1000, 1000, 100)).collect();
        let o = column_overlap(&refs(&v));
        assert!((o.ebsf.unwrap() - 1.0).abs() < 1e-9);
        assert!((o.mean_overlap_depth.unwrap() - 4.0).abs() < 1e-9);
    }

    #[test]
    fn point_intervals_are_atoms() {
        let v = vec![
            chunk(5, 5, 100, 10),
            chunk(5, 5, 100, 10),
            chunk(0, 10, 200, 10),
        ];
        let o = column_overlap(&refs(&v));
        // atom at 5 holds 20 of 30 rows and is covered by all three chunks.
        let atom_part = (20.0 / 30.0) * 1.0;
        let seg_part = (10.0 / 30.0) * (200.0 / 400.0);
        assert!(
            (o.ebsf.unwrap() - (atom_part + seg_part)).abs() < 1e-9,
            "{o:?}"
        );
    }

    #[test]
    fn empty_and_single_value_skylines_are_finite() {
        let s = skyline(&[], 256);
        assert!(s.empty && s.buckets.len() == 256 && s.buckets.iter().all(|v| *v == 0.0));
        let v = vec![chunk(7, 7, 10, 1), chunk(7, 7, 10, 1)];
        let s = skyline(&refs(&v), 1);
        assert_eq!(s.buckets.len(), SKYLINE_MIN);
        assert!(s.degenerate && s.buckets.iter().all(|x| *x == 2.0));
        let o = column_overlap(&[]);
        assert_eq!((o.ebsf, o.mean_overlap_depth), (None, None));
    }

    #[test]
    fn skyline_shows_staircase_vs_overlap() {
        let sorted: Vec<ChunkRow> = (0..8)
            .map(|i| chunk(i * 100, i * 100 + 99, 10, 100))
            .collect();
        let s = skyline(&refs(&sorted), 64);
        assert!(
            s.buckets.iter().all(|v| v.is_finite() && *v <= 1.0 + 1e-6),
            "{:?}",
            s.buckets
        );
        let shuffled: Vec<ChunkRow> = (0..8).map(|i| chunk(i, 800 + i, 10, 100)).collect();
        let s = skyline(&refs(&shuffled), 64);
        let mid = s.buckets[32];
        assert!(mid > 7.5, "{mid}");
    }

    #[test]
    fn missing_bounds_are_unknown_bytes() {
        let mut c = chunk(0, 1, 50, 1);
        c.max_sort_key = None;
        let o = column_overlap(&[&c]);
        assert_eq!((o.unknown_bytes, o.intervals), (50, 0));
    }

    #[test]
    fn adjacent_small_integers_stay_distinct() {
        // Sign-flipped keys sit near 2^63 where f64 spacing is 2048; the
        // per-column origin keeps unit resolution.
        let v = vec![chunk(0, 1, 10, 2), chunk(2, 3, 10, 2), chunk(-3, -2, 10, 2)];
        let o = column_overlap(&refs(&v));
        assert_eq!(o.distinct_endpoints, 6);
        assert!((o.ebsf.unwrap() - 1.0 / 3.0).abs() < 1e-9, "{o:?}");
        assert!((o.mean_overlap_depth.unwrap() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn fixed_point_strings() {
        assert_eq!(ratio_str(1.0 / 32.0), "0.031250");
        assert_eq!(ratio_str(f64::NAN), "0.000000");
    }
}
