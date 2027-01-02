//! The `chunks` table, built and read column by column.
//!
//! The other tables go through their rows' serde form ([`super::tables`]);
//! `chunks` has a row per column chunk (20 million for 2,000 files of
//! 10,000 columns), so it is converted directly. The batches are the same
//! as the serde path's, cell for cell (a test holds them equal).

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, ListBuilder, StringBuilder,
    UInt32Builder, UInt64Builder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, ListArray, RecordBatch,
    StringArray, UInt32Array, UInt64Array,
};

use super::tables::{CHUNKS, schema};
use crate::compact::{EncList, KeyBytes, OptU64, SmallStr, Sym};
use crate::error::{CoreError, Result};
use crate::model::ChunkRow;

fn bad(col: &str, msg: impl std::fmt::Display) -> CoreError {
    CoreError::ArchiveCorrupt(format!("chunks.{col}: {msg}"))
}

/// Rows → the `chunks` batch. `ranks`, when given, replace the rows' own
/// `min_rank` / `max_rank` (one pair per row: what archiving fills).
pub fn to_batch(
    rows: &[ChunkRow],
    ranks: Option<&[(Option<u64>, Option<u64>)]>,
) -> Result<RecordBatch> {
    if ranks.is_some_and(|r| r.len() != rows.len()) {
        return Err(bad("min_rank", "one rank pair per chunk"));
    }
    let n = rows.len();
    let rank = |i: usize, r: &ChunkRow| match ranks {
        Some(rs) => rs[i],
        None => (r.min_rank.get(), r.max_rank.get()),
    };
    macro_rules! col {
        ($b:expr, |$r:ident| $v:expr) => {{
            let mut b = $b;
            for $r in rows {
                b.append_option($v);
            }
            Arc::new(b.finish()) as ArrayRef
        }};
    }
    let strings = |f: &dyn Fn(&ChunkRow) -> Option<&str>| {
        let mut b = StringBuilder::with_capacity(n, n * 8);
        for r in rows {
            b.append_option(f(r));
        }
        Arc::new(b.finish()) as ArrayRef
    };
    let blobs = |f: &dyn Fn(&ChunkRow) -> Option<&[u8]>| {
        let mut b = BinaryBuilder::with_capacity(n, n * 9);
        for r in rows {
            b.append_option(f(r));
        }
        Arc::new(b.finish()) as ArrayRef
    };
    let encodings = {
        let mut b = ListBuilder::new(StringBuilder::new());
        for r in rows {
            for e in r.encodings.iter() {
                b.values().append_value(e.as_str());
            }
            b.append(true);
        }
        Arc::new(b.finish()) as ArrayRef
    };
    let ranks_of = |hi: bool| {
        let mut b = UInt64Builder::with_capacity(n);
        for (i, r) in rows.iter().enumerate() {
            let (lo, h) = rank(i, r);
            b.append_option(if hi { h } else { lo });
        }
        Arc::new(b.finish()) as ArrayRef
    };
    // In `CHUNKS` column order.
    let cols: Vec<ArrayRef> = vec![
        col!(UInt64Builder::with_capacity(n), |r| Some(r.file_id)),
        col!(UInt32Builder::with_capacity(n), |r| Some(r.unit_ordinal)),
        col!(Int32Builder::with_capacity(n), |r| Some(r.field_id)),
        col!(UInt64Builder::with_capacity(n), |r| Some(r.row_count)),
        col!(UInt64Builder::with_capacity(n), |r| Some(
            r.compressed_bytes
        )),
        col!(UInt64Builder::with_capacity(n), |r| r
            .uncompressed_bytes
            .get()),
        strings(&|r| r.codec.as_ref().map(Sym::as_str)),
        encodings,
        // A JSON number cannot be NaN or infinite: the serde path stores
        // those as null.
        col!(Float64Builder::with_capacity(n), |r| r
            .data_page_plain_ratio
            .filter(|v| v.is_finite())),
        col!(BooleanBuilder::with_capacity(n), |r| Some(r.dict_present)),
        col!(UInt64Builder::with_capacity(n), |r| r.null_count.get()),
        col!(UInt64Builder::with_capacity(n), |r| r.distinct_count.get()),
        blobs(&|r| r.min_sort_key.as_deref()),
        blobs(&|r| r.max_sort_key.as_deref()),
        strings(&|r| r.min_display.as_deref()),
        strings(&|r| r.max_display.as_deref()),
        col!(BooleanBuilder::with_capacity(n), |r| Some(r.has_bloom)),
        col!(BooleanBuilder::with_capacity(n), |r| Some(r.has_page_index)),
        ranks_of(false),
        ranks_of(true),
        col!(UInt64Builder::with_capacity(n), |r| r.unencoded_bytes.get()),
    ];
    debug_assert_eq!(cols.len(), CHUNKS.cols.len());
    RecordBatch::try_new(schema(&CHUNKS), cols).map_err(|e| bad("*", e))
}

/// A column of the batch, typed: `Ok(None)` when the column holds only
/// nulls (of any type) or is one added since the archive was written.
fn column<'a, A: Array + 'static>(
    b: &'a RecordBatch,
    name: &str,
    added_later: bool,
) -> Result<Option<&'a A>> {
    let Some(a) = b.column_by_name(name) else {
        return if added_later {
            Ok(None)
        } else {
            Err(bad(name, "missing column"))
        };
    };
    match a.as_any().downcast_ref::<A>() {
        Some(t) => Ok(Some(t)),
        None if a.null_count() == a.len() => Ok(None),
        None => Err(bad(name, "unexpected column type")),
    }
}

/// The value at `i` of an optional column.
fn opt<A: Array + 'static, T>(a: Option<&A>, i: usize, get: impl Fn(&A, usize) -> T) -> Option<T> {
    a.filter(|a| !a.is_null(i)).map(|a| get(a, i))
}

/// Heap bytes the batch's sort keys and display strings will hold once
/// read into rows, beyond the rows themselves (values over 14 bytes spill).
pub fn spilled_bytes(b: &RecordBatch) -> Result<u64> {
    let mut total = 0u64;
    for name in ["min_sort_key", "max_sort_key"] {
        if let Some(a) = column::<BinaryArray>(b, name, true)? {
            total += a
                .iter()
                .flatten()
                .map(|v| crate::compact::spilled_bytes(v.len()))
                .sum::<u64>();
        }
    }
    for name in ["min_display", "max_display"] {
        if let Some(a) = column::<StringArray>(b, name, true)? {
            total += a
                .iter()
                .flatten()
                .map(|v| crate::compact::spilled_bytes(v.len()))
                .sum::<u64>();
        }
    }
    Ok(total)
}

/// The `chunks` batch → rows, appended to `out`.
pub fn from_batch(b: &RecordBatch, out: &mut Vec<ChunkRow>) -> Result<()> {
    let file_id = column::<UInt64Array>(b, "file_id", false)?;
    let unit = column::<UInt32Array>(b, "unit_ordinal", false)?;
    let field = column::<Int32Array>(b, "field_id", false)?;
    let rows = column::<UInt64Array>(b, "row_count", false)?;
    let comp = column::<UInt64Array>(b, "compressed_bytes", false)?;
    let uncomp = column::<UInt64Array>(b, "uncompressed_bytes", false)?;
    let codec = column::<StringArray>(b, "codec", false)?;
    let enc = column::<ListArray>(b, "encodings", false)?;
    let ratio = column::<Float64Array>(b, "data_page_plain_ratio", false)?;
    let dict = column::<BooleanArray>(b, "dict_present", false)?;
    let nulls = column::<UInt64Array>(b, "null_count", false)?;
    let distinct = column::<UInt64Array>(b, "distinct_count", false)?;
    let min_key = column::<BinaryArray>(b, "min_sort_key", false)?;
    let max_key = column::<BinaryArray>(b, "max_sort_key", false)?;
    let min_disp = column::<StringArray>(b, "min_display", false)?;
    let max_disp = column::<StringArray>(b, "max_display", false)?;
    let bloom = column::<BooleanArray>(b, "has_bloom", false)?;
    let page = column::<BooleanArray>(b, "has_page_index", false)?;
    let min_rank = column::<UInt64Array>(b, "min_rank", false)?;
    let max_rank = column::<UInt64Array>(b, "max_rank", false)?;
    let unenc = column::<UInt64Array>(b, "unencoded_bytes", true)?;
    let enc_values = enc
        .map(|l| {
            l.values()
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| bad("encodings", "unexpected column type"))
        })
        .transpose()?;
    let need = |name: &str| bad(name, "null in a required column");
    // Validate distinct codec/encoding cardinality and lengths before interning
    // into the process-wide tables so a crafted archive leaks zero slots.
    const MAX_BATCH_SYMS: usize = 256;
    const MAX_BATCH_ENC_LISTS: usize = 512;
    let mut seen_syms: std::collections::HashSet<&str> = std::collections::HashSet::new();
    if let Some(a) = codec {
        for i in 0..a.len() {
            if !a.is_null(i) {
                let s = a.value(i);
                if s.len() > crate::compact::MAX_SYM_BYTES {
                    return Err(bad("codec", "codec name is too long"));
                }
                seen_syms.insert(s);
                if seen_syms.len() > MAX_BATCH_SYMS {
                    return Err(bad("codec", "too many distinct codec names"));
                }
            }
        }
    }
    if let (Some(l), Some(v)) = (enc, enc_values) {
        let mut seen_lists: std::collections::HashSet<Vec<&str>> = std::collections::HashSet::new();
        for i in 0..l.len() {
            if l.is_null(i) {
                return Err(need("encodings"));
            }
            let (start, end) = (
                l.value_offsets()[i] as usize,
                l.value_offsets()[i + 1] as usize,
            );
            if end.saturating_sub(start) > crate::compact::MAX_ENC_LIST_LEN {
                return Err(bad("encodings", "encoding list is too long"));
            }
            let mut list = Vec::with_capacity(end.saturating_sub(start));
            for j in start..end {
                if v.is_null(j) {
                    return Err(need("encodings"));
                }
                let s = v.value(j);
                if s.len() > crate::compact::MAX_SYM_BYTES {
                    return Err(bad("encodings", "encoding name is too long"));
                }
                seen_syms.insert(s);
                if seen_syms.len() > MAX_BATCH_SYMS {
                    return Err(bad("encodings", "too many distinct encoding names"));
                }
                list.push(s);
            }
            seen_lists.insert(list);
            if seen_lists.len() > MAX_BATCH_ENC_LISTS {
                return Err(bad("encodings", "too many distinct encoding lists"));
            }
        }
    }
    // Consecutive chunks mostly share their encodings: intern each list
    // once per run.
    let mut last_enc: Option<(Vec<String>, EncList)> = None;
    out.reserve(b.num_rows());
    for i in 0..b.num_rows() {
        let u64_of = |a: Option<&UInt64Array>| opt(a, i, |a, i| a.value(i));
        let opt_u64 = |a: Option<&UInt64Array>| OptU64::from(u64_of(a));
        let bool_of = |a: Option<&BooleanArray>, name: &str| {
            opt(a, i, |a, i| a.value(i)).ok_or_else(|| need(name))
        };
        let encodings = match (enc, enc_values) {
            (Some(l), Some(v)) if !l.is_null(i) => {
                let (start, end) = (
                    l.value_offsets()[i] as usize,
                    l.value_offsets()[i + 1] as usize,
                );
                if (start..end).any(|j| v.is_null(j)) {
                    return Err(need("encodings"));
                }
                let same = last_enc.as_ref().is_some_and(|(names, _)| {
                    names.len() == end - start
                        && names.iter().zip(start..end).all(|(n, j)| n == v.value(j))
                });
                if !same {
                    let names: Vec<String> = (start..end).map(|j| v.value(j).to_string()).collect();
                    let id = EncList::try_new(&names)
                        .ok_or_else(|| bad("encodings", "too many distinct encoding lists"))?;
                    last_enc = Some((names, id));
                }
                last_enc.as_ref().map(|(_, id)| *id).unwrap_or_default()
            }
            _ => return Err(need("encodings")),
        };
        out.push(ChunkRow {
            file_id: u64_of(file_id).ok_or_else(|| need("file_id"))?,
            unit_ordinal: opt(unit, i, |a, i| a.value(i)).ok_or_else(|| need("unit_ordinal"))?,
            field_id: opt(field, i, |a, i| a.value(i)).ok_or_else(|| need("field_id"))?,
            row_count: u64_of(rows).ok_or_else(|| need("row_count"))?,
            compressed_bytes: u64_of(comp).ok_or_else(|| need("compressed_bytes"))?,
            uncompressed_bytes: opt_u64(uncomp),
            unencoded_bytes: opt_u64(unenc),
            codec: match codec {
                Some(a) if !a.is_null(i) => Some(
                    Sym::try_new(a.value(i))
                        .ok_or_else(|| bad("codec", "too many distinct codec names"))?,
                ),
                _ => None,
            },
            encodings,
            // NaN reads back as null, as through JSON.
            data_page_plain_ratio: opt(ratio, i, |a, i| a.value(i)).filter(|v| v.is_finite()),
            dict_present: bool_of(dict, "dict_present")?,
            null_count: opt_u64(nulls),
            distinct_count: opt_u64(distinct),
            min_sort_key: opt(min_key, i, |a, i| KeyBytes::new(a.value(i))),
            max_sort_key: opt(max_key, i, |a, i| KeyBytes::new(a.value(i))),
            min_display: opt(min_disp, i, |a, i| SmallStr::new(a.value(i))),
            max_display: opt(max_disp, i, |a, i| SmallStr::new(a.value(i))),
            has_bloom: bool_of(bloom, "has_bloom")?,
            has_page_index: bool_of(page, "has_page_index")?,
            min_rank: opt_u64(min_rank),
            max_rank: opt_u64(max_rank),
        });
    }
    Ok(())
}
