//! What a lookup reads of a column after a rewrite, from the bounds the
//! snapshot records. A rewrite never moves rows between partitions, so the
//! layout is projected partition by partition: a lookup without a partition
//! filter opens a row group in every partition whose range holds its value.

use crate::keycodec::KeyKind;
use crate::metrics::{self, Axis, Interval, Piece};
use crate::model::ChunkRow;

/// What a rewrite does to one partition's order on a column.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum After {
    /// Not rewritten: its row groups stay as they are.
    Keep,
    /// Rewritten in another order: each row group spans the partition.
    Shuffled,
    /// Rewritten in this order, into `units` row groups. A lookup opens
    /// `cost` of the partition's bytes, plus `excess` where a sample
    /// measured values that own more than one row group.
    Sorted { units: u64, cost: f64, excess: f64 },
}

/// The share of a column's bytes a lookup reads (the value drawn from the
/// rows).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ReadShare {
    /// Of the table.
    pub all: f64,
    /// Of the value's own partition.
    pub inside: f64,
}

/// Row mass along the axis: cumulative over open segments and atoms.
struct Mass {
    segs: Vec<Piece>,
    seg_sum: Vec<f64>,
    atoms: Vec<Piece>,
    atom_sum: Vec<f64>,
    total: f64,
}

impl Mass {
    fn of(iv: &[Interval]) -> Self {
        let (segs, atoms): (Vec<Piece>, Vec<Piece>) =
            metrics::pieces(iv).into_iter().partition(|p| p.hi > p.lo);
        let sums = |v: &[Piece]| {
            let mut out = vec![0.0];
            for p in v {
                out.push(out[out.len() - 1] + p.mass);
            }
            out
        };
        let (seg_sum, atom_sum) = (sums(&segs), sums(&atoms));
        let total = seg_sum[segs.len()] + atom_sum[atoms.len()];
        Self {
            segs,
            seg_sum,
            atoms,
            atom_sum,
            total,
        }
    }

    /// Mass at or below `x` (`incl`), or strictly below it.
    fn below(&self, x: f64, incl: bool) -> f64 {
        let k = self.segs.partition_point(|p| p.lo < x);
        let mut v = self.seg_sum[k];
        if k > 0 && self.segs[k - 1].hi > x {
            let p = &self.segs[k - 1];
            v -= p.mass * (p.hi - x) / (p.hi - p.lo);
        }
        v + self.atom_sum[self
            .atoms
            .partition_point(|p| p.lo < x || (incl && p.lo == x))]
    }

    /// Share of the rows in `[lo, hi]`.
    fn within(&self, lo: f64, hi: f64) -> f64 {
        ((self.below(hi, true) - self.below(lo, false)) / self.total).clamp(0.0, 1.0)
    }

    /// Share of the rows on the single value at `x`.
    fn at(&self, x: f64) -> f64 {
        self.within(x, x)
    }
}

/// Projects `groups`, the column's chunks by partition. `None` without any
/// usable bounds.
pub(crate) fn read_share(
    groups: &[(Vec<&ChunkRow>, After)],
    distinct: Option<f64>,
) -> Option<ReadShare> {
    let all_chunks: Vec<&ChunkRow> = groups.iter().flat_map(|(g, _)| g.iter().copied()).collect();
    let axis = Axis::of(&all_chunks);
    let iv_of = |g: &[&ChunkRow]| -> Vec<Interval> {
        g.iter()
            .filter_map(|c| {
                let (a, b) = (
                    axis.pos(c.min_sort_key.as_deref()?),
                    axis.pos(c.max_sort_key.as_deref()?),
                );
                (a.is_finite() && b.is_finite()).then(|| Interval {
                    lo: a.min(b),
                    hi: a.max(b),
                    bytes: c.compressed_bytes,
                    rows: c.row_count,
                })
            })
            .collect()
    };
    let parts: Vec<(Vec<Interval>, After)> = groups
        .iter()
        .map(|(g, a)| (iv_of(g), *a))
        .filter(|(iv, _)| !iv.is_empty())
        .collect();
    let every: Vec<Interval> = parts
        .iter()
        .flat_map(|(iv, _)| iv.iter().copied())
        .collect();
    let table = Mass::of(&every);
    let bytes: f64 = every.iter().map(|i| i.bytes as f64).sum();
    if table.total <= 0.0 || bytes <= 0.0 {
        return None;
    }
    let (mut all, mut inside) = (0.0, 0.0);
    for (iv, after) in &parts {
        let b: f64 = iv.iter().map(|i| i.bytes as f64).sum::<f64>() / bytes;
        let own = Mass::of(iv);
        let rows = own.total / table.total;
        let lo = iv.iter().map(|i| i.lo).fold(f64::INFINITY, f64::min);
        let hi = iv.iter().map(|i| i.hi).fold(f64::NEG_INFINITY, f64::max);
        let (a, i) = match *after {
            After::Keep => {
                let read = |m: &Mass| -> f64 {
                    iv.iter()
                        .map(|i| {
                            i.bytes as f64 / bytes / b.max(f64::MIN_POSITIVE) * m.within(i.lo, i.hi)
                        })
                        .sum()
                };
                (read(&table), read(&own))
            }
            After::Shuffled => (table.within(lo, hi), 1.0),
            After::Sorted {
                units,
                cost,
                excess,
            } => {
                // A value of `share` of the partition's rows runs over that
                // share of its row groups besides the one it starts in.
                let base = cost + excess + distinct.map_or(0.0, |d| 1.0 / d.max(1.0));
                let one = |share: f64| (base + share).min(1.0);
                // One row group holds everything.
                let one = |share: f64| if units <= 1 { 1.0 } else { one(share) };
                let read = |m: &Mass| -> f64 {
                    let extra: f64 = own
                        .atoms
                        .iter()
                        .map(|p| m.at(p.lo) * (one(own.at(p.lo)) - one(0.0)))
                        .sum();
                    m.within(lo, hi) * one(0.0) + extra
                };
                (read(&table), read(&own))
            }
        };
        all += b * a;
        inside += rows * i;
    }
    Some(ReadShare {
        all: all.clamp(0.0, 1.0),
        inside: inside.clamp(0.0, 1.0),
    })
}

/// How many distinct values the column holds, when its statistics say or
/// bound it usefully: `distinct_count`s, one value everywhere, or an
/// integer range narrower than the rows.
pub(crate) fn known_distinct(chunks: &[&ChunkRow], kind: KeyKind) -> Option<f64> {
    let rows: u64 = chunks.iter().map(|c| c.row_count).sum();
    let bounded: Vec<&&ChunkRow> = chunks
        .iter()
        .filter(|c| c.min_sort_key.is_some() && c.max_sort_key.is_some())
        .collect();
    let lo = bounded
        .iter()
        .filter_map(|c| c.min_sort_key.as_deref())
        .min();
    let hi = bounded
        .iter()
        .filter_map(|c| c.max_sort_key.as_deref())
        .max();
    let mut best = f64::INFINITY;
    if let (Some(lo), Some(hi)) = (lo, hi)
        && bounded.len() == chunks.len()
    {
        if lo == hi {
            return Some(1.0);
        }
        if matches!(kind, KeyKind::Int | KeyKind::UInt | KeyKind::Bool)
            && let (Some(a), Some(b)) = (integer(lo), integer(hi))
        {
            best = b.saturating_sub(a) as f64 + 1.0;
        }
    }
    // Chunks that cover the same range repeat the same values: their sum
    // over how deep they overlap.
    if let Some(sum) = chunks
        .iter()
        .map(|c| c.distinct_count.get())
        .sum::<Option<u64>>()
    {
        let depth = metrics::column_overlap(chunks)
            .mean_overlap_depth
            .unwrap_or(1.0)
            .max(1.0);
        best = best.min(sum as f64 / depth);
    }
    (best <= rows as f64 / 2.0).then_some(best.max(1.0))
}

/// The number an integer key orders as.
fn integer(key: &[u8]) -> Option<u64> {
    match key.get(1..)? {
        [b] => Some(u64::from(*b)),
        v => Some(u64::from_be_bytes(v.try_into().ok()?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keycodec::int_key;
    use crate::model::{EncList, OptU64};

    fn chunk(lo: i64, hi: i64) -> ChunkRow {
        ChunkRow {
            file_id: 0,
            unit_ordinal: 0,
            field_id: 1,
            row_count: 100,
            compressed_bytes: 1000,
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

    fn sorted(units: u64) -> After {
        After::Sorted {
            units,
            cost: 1.0 / units as f64,
            excess: 0.0,
        }
    }

    #[test]
    fn a_lookup_opens_a_row_group_in_every_partition_that_holds_its_range() {
        // Two partitions over the same key range, 10 row groups each: one
        // tenth of each, not one twentieth of the table.
        let c = [chunk(0, 999), chunk(0, 999)];
        let g = [(vec![&c[0]], sorted(10)), (vec![&c[1]], sorted(10))];
        let r = read_share(&g, None).unwrap();
        assert!(
            (r.all - 0.1).abs() < 1e-9 && (r.inside - 0.1).abs() < 1e-9,
            "{r:?}"
        );
        // Ranges apart (a time key on time partitions): one partition only.
        let c = [chunk(0, 999), chunk(1000, 1999)];
        let g = [(vec![&c[0]], sorted(10)), (vec![&c[1]], sorted(10))];
        let r = read_share(&g, None).unwrap();
        assert!(
            (r.all - 0.05).abs() < 1e-3 && (r.inside - 0.1).abs() < 1e-9,
            "{r:?}"
        );
        // One of them left shuffled.
        let r = read_share(
            &[(vec![&c[0]], After::Shuffled), (vec![&c[1]], sorted(10))],
            None,
        );
        assert!((r.unwrap().all - 0.275).abs() < 1e-3, "{r:?}");
    }

    #[test]
    fn sorting_cannot_beat_the_share_a_value_owns() {
        let one = [chunk(7, 7), chunk(7, 7)];
        let r = read_share(&[(one.iter().collect(), sorted(50))], None).unwrap();
        assert_eq!(r.all, 1.0, "a constant column");
        assert_eq!(known_distinct(&[&one[0]], KeyKind::Int), Some(1.0));
        // Half the rows on one value: at least that half, for that half.
        let c = [chunk(5, 5), chunk(6, 1000)];
        let r = read_share(&[(c.iter().collect(), sorted(100))], None).unwrap();
        assert!((r.all - (0.01 + 0.25)).abs() < 1e-3, "{r:?}");
        // Four values, by the integer range or by distinct counts.
        let c = [chunk(0, 3), chunk(0, 3)];
        let refs: Vec<&ChunkRow> = c.iter().collect();
        let d = known_distinct(&refs, KeyKind::Int);
        assert_eq!(d, Some(4.0));
        assert!((read_share(&[(refs, sorted(100))], d).unwrap().all - 0.26).abs() < 1e-9);
        let mut c = [chunk(0, 1 << 40), chunk(0, 1 << 40)];
        assert_eq!(known_distinct(&[&c[0], &c[1]], KeyKind::Int), None);
        for x in &mut c {
            x.distinct_count = Some(20).into();
        }
        assert_eq!(known_distinct(&[&c[0], &c[1]], KeyKind::Int), Some(20.0));
    }
}
