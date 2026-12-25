//! Interval metrics over zone maps (spec §5.1–§5.2).
//!
//! Every chunk with both sort keys is an interval `[l, h]` on the column's
//! number axis ([`Axis`]) carrying `b` compressed bytes and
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

/// A column's number axis, chosen by the key encoding of its bounds.
///
/// - **Decimal** keys (16 value bytes) are positions relative to the
///   smallest bound, so values on both sides of zero keep their distance.
/// - **Bytes** keys (strings, binary) are laid out by their gaps: sorted
///   distinct bounds, each gap measured after the bytes that pair shares
///   ([`byte_gap`]). When the gaps span more than [`BYTES_RANGE`] (an empty
///   string next to long URLs), the widest are capped so the smallest stays
///   resolvable: every distinct bound keeps a distinct position.
/// - Every other key has at most 8 value bytes and is read as a big-endian
///   integer after the bytes every bound shares, relative to the smallest.
#[derive(Debug, Clone, PartialEq)]
pub enum Axis {
    Window {
        /// Value bytes shared by every bound.
        lcp: usize,
        origin: u64,
    },
    Decimal {
        origin: u128,
    },
    Bytes {
        /// Distinct bounds, sorted, and their positions.
        keys: Vec<Vec<u8>>,
        pos: Vec<f64>,
    },
}

impl Default for Axis {
    fn default() -> Self {
        Self::Window { lcp: 0, origin: 0 }
    }
}

/// Ratio between the widest span and the smallest gap of a bytes axis.
pub const BYTES_RANGE: f64 = (1u64 << 44) as f64;

impl Axis {
    /// Axis of the chunks that have both bounds.
    pub fn of(chunks: &[&ChunkRow]) -> Self {
        let keys: Vec<&[u8]> = chunks
            .iter()
            .filter(|c| c.min_sort_key.is_some() && c.max_sort_key.is_some())
            .flat_map(|c| [c.min_sort_key.as_deref(), c.max_sort_key.as_deref()])
            .flatten()
            .collect();
        Self::of_keys(keys)
    }

    /// Axis of any keys of one column: bounds, sampled keys, a query's
    /// values.
    pub(crate) fn of_keys(keys: Vec<&[u8]>) -> Self {
        let Some(first) = keys.first() else {
            return Self::default();
        };
        let tag = first.first().copied();
        let same_tag = keys.iter().all(|k| k.first().copied() == tag);
        if same_tag && tag == Some(DECIMAL) && keys.iter().all(|k| k.len() == 17) {
            let origin = keys.iter().map(|k| decimal(k)).min().unwrap_or(0);
            return Self::Decimal { origin };
        }
        if same_tag && tag == Some(BYTES) {
            return bytes_axis(keys);
        }
        let bodies: Vec<&[u8]> = keys.iter().map(|k| k.get(1..).unwrap_or(&[])).collect();
        let first = bodies[0];
        let lcp = bodies
            .iter()
            .skip(1)
            .fold(first.len(), |n, k| n.min(common(first, k)));
        let origin = bodies.iter().map(|k| window(k, lcp)).min().unwrap_or(0);
        Self::Window { lcp, origin }
    }

    /// Position of a key on the axis. A bytes key that is not a bound sits
    /// half-way between its neighbours.
    pub fn pos(&self, key: &[u8]) -> f64 {
        match self {
            Self::Window { lcp, origin } => {
                window(key.get(1..).unwrap_or(&[]), *lcp).wrapping_sub(*origin) as f64
            }
            Self::Decimal { origin } => decimal(key).wrapping_sub(*origin) as f64,
            Self::Bytes { keys, pos } => match keys.binary_search_by(|k| k.as_slice().cmp(key)) {
                Ok(i) => pos[i],
                Err(0) => pos.first().copied().unwrap_or(0.0),
                Err(i) if i >= pos.len() => pos.last().copied().unwrap_or(0.0),
                Err(i) => (pos[i - 1] + pos[i]) / 2.0,
            },
        }
    }
}

fn bytes_axis(keys: Vec<&[u8]>) -> Axis {
    let mut keys: Vec<Vec<u8>> = keys.into_iter().map(<[u8]>::to_vec).collect();
    keys.sort_unstable();
    keys.dedup();
    let gaps: Vec<f64> = keys.windows(2).map(|w| byte_gap(&w[0], &w[1])).collect();
    let smallest = gaps.iter().copied().fold(f64::INFINITY, f64::min);
    let gaps: Vec<f64> = gaps.iter().map(|g| g / smallest).collect();
    let cap = water_level(&gaps, BYTES_RANGE);
    let mut pos = Vec::with_capacity(keys.len());
    let mut x = 0.0;
    pos.push(x);
    for g in gaps {
        x += g.min(cap);
        pos.push(x);
    }
    Axis::Bytes { keys, pos }
}

/// Distance between two sorted byte keys `a < b`: the 8 bytes after their
/// common prefix as a fraction of the prefix's unit (`256^-lcp`). Keys
/// equal on those 8 bytes (a trailing zero, a difference past them) are one
/// unit of the next byte apart.
pub fn byte_gap(a: &[u8], b: &[u8]) -> f64 {
    let (a, b) = (a.get(1..).unwrap_or(&[]), b.get(1..).unwrap_or(&[]));
    let l = common(a, b);
    let d = window(b, l).saturating_sub(window(a, l));
    // Clamp exponent so long shared prefixes (up to 128 bytes) never underflow
    // to 0.0 and produce 0.0 / 0.0 = NaN in bytes_axis().
    let exp = (-8.0 * l as f64 - 64.0).max(-1022.0);
    let base = exp.exp2();
    if d == 0 { base } else { d as f64 * base }
}

/// Largest cap with `Σ min(g, cap) ≤ total`; infinite when the gaps already
/// fit.
fn water_level(gaps: &[f64], total: f64) -> f64 {
    if gaps.iter().sum::<f64>() <= total {
        return f64::INFINITY;
    }
    let mut sorted = gaps.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mut below = 0.0;
    for (k, g) in sorted.iter().enumerate() {
        let cap = (total - below) / (sorted.len() - k) as f64;
        if cap <= *g {
            return cap.max(1.0);
        }
        below += g;
    }
    f64::INFINITY
}

fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

const DECIMAL: u8 = 0x05;
const BYTES: u8 = 0x07;

/// The 16 value bytes of a decimal key as an unsigned integer (the key's
/// sign-flipped encoding keeps the order).
fn decimal(key: &[u8]) -> u128 {
    let mut b = [0u8; 16];
    let body = key.get(1..).unwrap_or(&[]);
    let n = body.len().min(16);
    b[..n].copy_from_slice(&body[..n]);
    u128::from_be_bytes(b)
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
        d_bytes: i128,
        d_density: f64,
    }
    let mut ev: Vec<Ev> = Vec::with_capacity(iv.len() * 2);
    for i in iv.iter().filter(|i| i.hi > i.lo) {
        let rho = i.rows as f64 / (i.hi - i.lo);
        ev.push(Ev {
            x: i.lo,
            d_depth: 1,
            d_bytes: i128::from(i.bytes),
            d_density: rho,
        });
        ev.push(Ev {
            x: i.hi,
            d_depth: -1,
            d_bytes: -i128::from(i.bytes),
            d_density: -rho,
        });
    }
    ev.sort_by(|a, b| a.x.total_cmp(&b.x));
    let mut out = Vec::new();
    let (mut depth, mut bytes, mut density) = (0i64, 0i128, 0f64);
    let mut k = 0;
    while k < ev.len() {
        let x = ev[k].x;
        while k < ev.len() && ev[k].x == x {
            depth += ev[k].d_depth;
            bytes += ev[k].d_bytes;
            density += ev[k].d_density;
            k += 1;
        }
        if depth <= 0 {
            depth = 0;
            bytes = 0;
            density = 0.0;
        } else if k < ev.len() {
            let next = ev[k].x;
            out.push(Piece {
                lo: x,
                hi: next,
                mass: (density * (next - x)).max(0.0),
                bytes: bytes.max(0) as f64,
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
    // Distinct bounds by their keys, not their positions on the axis.
    let mut ends: Vec<&[u8]> = chunks
        .iter()
        .filter(|c| c.min_sort_key.is_some() && c.max_sort_key.is_some())
        .flat_map(|c| [c.min_sort_key.as_deref(), c.max_sort_key.as_deref()])
        .flatten()
        .collect();
    ends.sort_unstable();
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

/// Expected share of the column's bytes a range predicate covering
/// `width` (a fraction of the column's value span) reads after zone-map
/// pruning, with the window's start drawn from the row distribution
/// (spec §5.7). `width = 0` is the EBSF.
pub fn range_fraction(chunks: &[&ChunkRow], width: f64) -> Option<f64> {
    fraction(chunks, width, None)
}

/// [`range_fraction`], each chunk's share of what it reads scaled by
/// `inner(chunk, w)` once the predicate hits it, `w` being the predicate's
/// width over the chunk's own span (0 for a point, infinite on a chunk of
/// one value): what a reader prunes inside a chunk it cannot skip (its
/// pages).
pub fn range_fraction_with(
    chunks: &[&ChunkRow],
    width: f64,
    inner: &dyn Fn(&ChunkRow, f64) -> f64,
) -> Option<f64> {
    fraction(chunks, width, Some(inner))
}

/// How much row mass lies below a position.
pub(crate) struct Mass<'a> {
    // Segments do not overlap one another; atoms may sit inside one.
    segs: Vec<&'a Piece>,
    atoms: Vec<&'a Piece>,
    seg_sum: Vec<f64>,
    atom_sum: Vec<f64>,
}

impl<'a> Mass<'a> {
    pub(crate) fn of(ps: &'a [Piece]) -> Self {
        let segs: Vec<&Piece> = ps.iter().filter(|p| p.hi > p.lo).collect();
        let atoms: Vec<&Piece> = ps.iter().filter(|p| p.hi == p.lo).collect();
        let prefix = |v: &[&Piece]| {
            let mut out = Vec::with_capacity(v.len() + 1);
            out.push(0.0);
            for p in v {
                out.push(out.last().copied().unwrap_or(0.0) + p.mass);
            }
            out
        };
        Self {
            seg_sum: prefix(&segs),
            atom_sum: prefix(&atoms),
            segs,
            atoms,
        }
    }

    /// Mass strictly below `x` (`incl` adds the atoms at `x`).
    pub(crate) fn below(&self, x: f64, incl: bool) -> f64 {
        let k = self.segs.partition_point(|p| p.lo < x);
        let mut v = self.seg_sum[k];
        if let Some(p) = k.checked_sub(1).map(|j| self.segs[j])
            && p.hi > x
        {
            v -= p.mass * (p.hi - x) / (p.hi - p.lo);
        }
        let n = if incl {
            self.atoms.partition_point(|p| p.lo <= x)
        } else {
            self.atoms.partition_point(|p| p.lo < x)
        };
        v + self.atom_sum[n]
    }

    pub(crate) fn total(&self) -> f64 {
        self.below(f64::INFINITY, true)
    }
}

type Inner<'a> = Option<&'a dyn Fn(&ChunkRow, f64) -> f64>;

fn fraction(chunks: &[&ChunkRow], width: f64, inner: Inner<'_>) -> Option<f64> {
    let axis = Axis::of(chunks);
    // The intervals, with the chunk each comes from.
    let mut iv = Vec::with_capacity(chunks.len());
    let mut of = Vec::with_capacity(chunks.len());
    for c in chunks {
        if let (Some(lo), Some(hi)) = (&c.min_sort_key, &c.max_sort_key) {
            let (a, b) = (axis.pos(lo), axis.pos(hi));
            if a.is_finite() && b.is_finite() {
                iv.push(Interval {
                    lo: a.min(b),
                    hi: a.max(b),
                    bytes: c.compressed_bytes,
                    rows: c.row_count,
                });
                of.push(*c);
            }
        }
    }
    if iv.is_empty() {
        return None;
    }
    let ps = pieces(&iv);
    let m: f64 = ps.iter().map(|p| p.mass).sum();
    let b: f64 = iv.iter().map(|i| i.bytes as f64).sum();
    if m <= 0.0 || b <= 0.0 {
        return Some(1.0);
    }
    let lo = iv.iter().map(|i| i.lo).fold(f64::INFINITY, f64::min);
    let hi = iv.iter().map(|i| i.hi).fold(f64::NEG_INFINITY, f64::max);
    let w = width.max(0.0) * (hi - lo);
    let mass = Mass::of(&ps);
    let f: f64 = iv
        .iter()
        .zip(&of)
        .map(|(i, c)| {
            let hit = (mass.below(i.hi, true) - mass.below(i.lo - w, false)).max(0.0) / m;
            let inside = match inner {
                None => 1.0,
                Some(g) => {
                    let span = i.hi - i.lo;
                    let rel = if w <= 0.0 {
                        0.0
                    } else if span > 0.0 {
                        w / span
                    } else {
                        f64::INFINITY
                    };
                    g(c, rel).clamp(0.0, 1.0)
                }
            };
            i.bytes as f64 / b * hit.min(1.0) * inside
        })
        .sum();
    Some(f.clamp(0.0, 1.0))
}

/// Overlap inside partitions (spec §5.1): the column's chunks grouped by
/// the partition of their fragment, each group measured on its own axis,
/// averaged by rows. A table whose partitions are each sorted scores like a
/// sorted table even though partition ranges overlap one another.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionOverlap {
    /// Partitions with at least one chunk of the column.
    pub partitions: usize,
    pub ebsf: Option<f64>,
    pub mean_overlap_depth: Option<f64>,
    /// The fraction a fully sorted layout would score: the row-weighted mean
    /// of `1 / chunks` over the partitions.
    pub ideal_ebsf: Option<f64>,
    /// Most distinct bounds in one partition.
    pub max_distinct_endpoints: usize,
    /// Every partition has fewer distinct bounds than chunks: its bounds
    /// repeat, as a low-cardinality column's do.
    pub endpoints_repeat: bool,
}

/// Overlap inside each group of chunks; `None` for fewer than two groups.
pub fn partition_overlap(groups: &[Vec<&ChunkRow>]) -> Option<PartitionOverlap> {
    partition_overlap_by(groups, &column_overlap)
}

/// [`partition_overlap`] with each group's overlap measured by `overlap`.
pub fn partition_overlap_by(
    groups: &[Vec<&ChunkRow>],
    overlap: &dyn Fn(&[&ChunkRow]) -> ColumnOverlap,
) -> Option<PartitionOverlap> {
    if groups.len() < 2 {
        return None;
    }
    let (mut w, mut e, mut d, mut ideal) = (0f64, 0f64, 0f64, 0f64);
    let (mut max_ends, mut repeat, mut informative) = (0, true, false);
    for g in groups {
        let o = overlap(g);
        max_ends = max_ends.max(o.distinct_endpoints);
        // A group of one chunk says nothing about repeating endpoints (a
        // fresh partition, a small bucket): only larger groups decide.
        if o.intervals >= 2 {
            informative = true;
            repeat &= o.distinct_endpoints < o.intervals;
        }
        let (Some(ge), Some(gd)) = (o.ebsf, o.mean_overlap_depth) else {
            continue;
        };
        let rows: u64 = g
            .iter()
            .filter(|c| c.min_sort_key.is_some() && c.max_sort_key.is_some())
            .map(|c| c.row_count)
            .sum();
        let rows = (rows as f64).max(f64::MIN_POSITIVE);
        w += rows;
        e += rows * ge;
        d += rows * gd;
        ideal += rows / o.intervals.max(1) as f64;
    }
    let mean = |x: f64| (w > 0.0).then_some(x / w);
    Some(PartitionOverlap {
        partitions: groups.len(),
        ebsf: mean(e).map(|x| x.clamp(0.0, 1.0)),
        mean_overlap_depth: mean(d),
        ideal_ebsf: mean(ideal),
        max_distinct_endpoints: max_ends,
        endpoints_repeat: repeat && informative,
    })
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
    use crate::model::{EncList, OptU64};

    #[test]
    fn range_fraction_is_the_ebsf_at_zero_width_and_grows_with_it() {
        let cs: Vec<ChunkRow> = (0..10)
            .map(|i| chunk(i * 100, i * 100 + 99, 10, 100))
            .collect();
        let refs: Vec<&ChunkRow> = cs.iter().collect();
        let e = column_overlap(&refs).ebsf.unwrap();
        let r0 = range_fraction(&refs, 0.0).unwrap();
        assert!((e - r0).abs() < 1e-9, "{e} {r0}");
        let r10 = range_fraction(&refs, 0.1).unwrap();
        assert!(r10 > r0 && r10 < 0.3, "{r10}");
        assert!(range_fraction(&refs, 0.5).unwrap() > r10);
        // Atoms: point chunks.
        let pts: Vec<ChunkRow> = (0..4).map(|i| chunk(i, i, 10, 5)).collect();
        let pr: Vec<&ChunkRow> = pts.iter().collect();
        assert!((range_fraction(&pr, 0.0).unwrap() - 0.25).abs() < 1e-9);
    }

    fn chunk(lo: i64, hi: i64, bytes: u64, rows: u64) -> ChunkRow {
        ChunkRow {
            file_id: 0,
            unit_ordinal: 0,
            field_id: 1,
            row_count: rows,
            compressed_bytes: bytes,
            uncompressed_bytes: OptU64::NONE,
            unencoded_bytes: OptU64::NONE,
            codec: None,
            encodings: EncList::default(),
            data_page_plain_ratio: None,
            dict_present: false,
            null_count: OptU64::NONE,
            distinct_count: OptU64::NONE,
            min_sort_key: Some(int_key(KeyKind::Int, lo).into()),
            max_sort_key: Some(int_key(KeyKind::Int, hi).into()),
            min_display: None,
            max_display: None,
            has_bloom: false,
            has_page_index: false,
            min_rank: OptU64::NONE,
            max_rank: OptU64::NONE,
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
    fn a_partition_of_one_chunk_does_not_hide_repeating_endpoints() {
        let enum_like = vec![
            chunk(0, 1, 10, 10),
            chunk(0, 1, 10, 10),
            chunk(0, 1, 10, 10),
        ];
        let fresh = vec![chunk(5, 9, 10, 10)];
        let p = partition_overlap(&[refs(&enum_like), refs(&fresh)]).unwrap();
        assert!(p.endpoints_repeat);
        let only_fresh = partition_overlap(&[refs(&fresh), refs(&fresh)]).unwrap();
        assert!(!only_fresh.endpoints_repeat, "nothing to judge from");
    }

    #[test]
    fn sorted_strings_with_a_long_common_prefix_stay_apart() {
        let prefix = "s3://bucket/warehouse/tenant-000042/events/2026/";
        let mut cs = Vec::new();
        for i in 0..8 {
            let mut c = chunk(0, 0, 10, 10);
            let lo = format!("{prefix}{:04}", i * 10);
            let hi = format!("{prefix}{:04}", i * 10 + 9);
            c.min_sort_key = Some(crate::keycodec::bytes_key(lo.as_bytes(), false).into());
            c.max_sort_key = Some(crate::keycodec::bytes_key(hi.as_bytes(), true).into());
            cs.push(c);
        }
        let o = column_overlap(&refs(&cs));
        assert!(o.ebsf.unwrap() < 0.2, "{:?}", o.ebsf);
    }

    #[test]
    fn fixed_point_strings() {
        assert_eq!(ratio_str(1.0 / 32.0), "0.031250");
        assert_eq!(ratio_str(f64::NAN), "0.000000");
    }
}
