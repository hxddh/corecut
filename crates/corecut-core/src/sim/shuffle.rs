//! A shuffled copy for training: every row once, in random order, so a
//! loader that reads the copy from front to back gets shuffled batches at
//! the cost of the rows in them. The table itself stays as it is, and the
//! other queries stay on it.

use super::{Basis, ColumnProjection, Freed, Layout, Projection, SimPlan};
use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::model::Format;

/// What the copy costs, and is not for.
pub const COPY_NOTE: &str = "a shuffled copy beside the table: it takes as much space again, holds the rows of today, and has no order or index for other queries";
/// What one random order means for more than one epoch.
pub const ONCE_NOTE: &str = "the copy has one random order: read it from another place each epoch, or shuffle again when that matters";

/// A row group of the copy holds a batch, or as many as make this much.
const GROUP_BYTES: u64 = 1 << 20;

/// Why this table gets no shuffled copy.
pub fn refusal(s: &Snapshot) -> Option<&'static str> {
    let ds = &s.dataset;
    match ds.meta.format {
        Format::Lance => (ds
            .chunks
            .iter()
            .any(|c| crate::formats::lance::chunk_layout(c) == Some("blob"))
            || ds.files.iter().any(|f| f.is_blob_sidecar())
            || ds.fields.iter().any(|f| {
                !f.is_tombstoned
                    && f.logical_type
                        .as_deref()
                        .is_some_and(|t| t.to_ascii_lowercase().contains("blob"))
            }))
        .then_some("blob columns are read through their own API, row by row: a copy made with take() would lose them"),
        Format::Parquet => ds
            .fragments
            .iter()
            .any(|f| f.partition.as_deref().is_some_and(|p| !matches!(p, "" | "{}")))
            .then_some("its partition columns are in the directory names: a copy in random order would lose them"),
        Format::Iceberg | Format::Delta => {
            Some("a shuffled copy is written for Lance and Parquet only: export the table to one of them")
        }
    }
}

/// Rows of a Parquet copy's row groups, for batches of `n`.
pub(crate) fn group_rows(s: &Snapshot, n: u64) -> u64 {
    let rows = crate::rules::stored_rows(&s.dataset).max(1);
    let batch = s.assessment.totals.active_data_bytes / rows * n;
    n * GROUP_BYTES.div_ceil(batch.max(1)).clamp(1, 4096)
}

pub(super) fn validate(s: &Snapshot, plan: &SimPlan) -> Result<()> {
    if let Some(why) = refusal(s) {
        return Err(CoreError::InvalidArgument(why.into()));
    }
    if !plan.order_by.is_empty()
        || !plan.bloom.is_empty()
        || plan.codec.is_some()
        || plan.rewrite == super::Rewrite::Dirty
    {
        return Err(CoreError::InvalidArgument(
            "a shuffled copy has no order, Bloom filter or codec of its own, and holds the whole table: leave the others out"
                .into(),
        ));
    }
    Ok(())
}

pub(super) fn project(s: &Snapshot, plan: &SimPlan) -> Result<Projection> {
    validate(s, plan)?;
    let ds = &s.dataset;
    let t = &s.assessment.totals;
    let live = ds.files.iter().filter(|f| f.is_live_data());
    let meta: u64 = live.filter_map(|f| f.meta_bytes).sum();
    let (stored, gone) = ds
        .fragments
        .iter()
        .fold((0, 0), |(r, d), f| (r + f.row_count, d + f.deleted_rows));
    let keep = 1.0 - (gone as f64 / f64::max(stored as f64, 1.0)).min(1.0);
    let data = t.active_data_bytes;
    let after_data = ((data - t.dead_column_bytes.min(data)) as f64 * keep) as u64;
    let files = after_data.div_ceil(plan.target_file_mb.max(1) << 20).max(1);
    let lance = ds.meta.format == Format::Lance;
    let units = if lance {
        // Lance's own default.
        stored.div_ceil(1 << 20).max(1)
    } else {
        stored.div_ceil(group_rows(s, 256)).max(1)
    };
    Ok(Projection {
        plan: plan.clone(),
        basis: Basis::Estimated,
        before: Layout {
            files: t.active_data_files,
            units: if lance {
                ds.fragments.len() as u64
            } else {
                t.units
            },
            data_bytes: data,
            metadata_bytes: meta,
            footer_requests: t.active_data_files,
        },
        after: Layout {
            files: if lance { units } else { files },
            units,
            data_bytes: after_data,
            metadata_bytes: meta / t.active_data_files.max(1) * if lance { units } else { files },
            footer_requests: if lance { units } else { files },
        },
        // The original stays.
        freed: Freed::default(),
        columns: s
            .assessment
            .columns
            .iter()
            .filter(|c| !c.is_dead)
            .map(|c| ColumnProjection {
                field_id: c.field_id,
                path: c.path.clone(),
                bytes_before: c.compressed_bytes,
                bytes_after: (c.compressed_bytes as f64 * keep) as u64,
                gamma: keep,
                ebsf_before: c.overlap.ebsf,
                ebsf_after: None,
                sort_position: None,
                bloom: false,
                intra_ebsf_before: None,
                intra_ebsf_after: None,
            })
            .collect(),
        rewrite_bytes: data + after_data,
        scan_bytes_before: None,
        scan_bytes_after: None,
        payback_queries: None,
        payback_note: None,
        notes: vec![COPY_NOTE.into(), ONCE_NOTE.into()],
        surgical: None,
        funnel: None,
        assumptions: Vec::new(),
        note_codes: super::coded::all([&COPY_NOTE.to_string(), &ONCE_NOTE.to_string()]),
    })
}

/// Where the copy goes: beside the table; beside the script for one on a
/// server that cannot be written like a folder.
fn copy_of(loc: &str) -> String {
    let loc = loc.trim_end_matches('/');
    let web = ["hf://", "http://", "https://"]
        .iter()
        .any(|p| loc.starts_with(p));
    let at = if web {
        loc.rsplit('/').next().unwrap_or("table")
    } else {
        loc
    };
    let (stem, ext) = if let Some(x) = at.strip_suffix(".lance") {
        (x, ".lance")
    } else {
        (at.strip_suffix(".parquet").unwrap_or(at), "")
    };
    format!("{stem}-shuffled{ext}")
}

/// The body of the script: Python for either format.
pub(super) fn script(
    s: &Snapshot,
    plan: &SimPlan,
    loc: &str,
    queries: &[String],
    codec: Option<&str>,
) -> Result<String> {
    use super::scripts::py_str;
    validate(s, plan)?;
    let given = if queries.is_empty() {
        vec!["take(256)".to_string()]
    } else {
        queries.to_vec()
    };
    let (mut rows, mut list) = (1, String::new());
    for text in &given {
        let q = crate::workload::Query::parse(text)?;
        let Some(b) = q.takes() else {
            return Err(CoreError::InvalidArgument(format!(
                "`{}`: a shuffled copy is for training batches, take(n): leave other queries out",
                q.text(false)
            )));
        };
        let columns = match q.columns() {
            None => "None".to_string(),
            Some(v) => {
                if let Some(c) = v
                    .iter()
                    .find(|c| !s.dataset.fields.iter().any(|f| f.path == **c))
                {
                    return Err(CoreError::InvalidArgument(format!(
                        "the table has no column `{c}`"
                    )));
                }
                let v: Vec<String> = v.iter().map(|c| py_str(c)).collect();
                format!("[{}]", v.join(", "))
            }
        };
        rows = rows.max(u64::from(b.rows));
        list.push_str(&format!(
            "    ({}, {}, {}, {columns}),\n",
            py_str(&q.text(true)),
            b.rows,
            b.block
        ));
    }
    let id: String = s
        .dataset
        .meta
        .dataset_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    let mut out = format!(
        "# Writes a copy and changes nothing in the table. The copy takes as much space again.\n\
         SRC = {}\n\
         DST = {}\n\
         DATASET_ID = {}\n\
         SEED = 0\n\
         # (text, rows in a batch, rows side by side, columns read)\n\
         QUERIES = [\n{list}]\n",
        py_str(loc),
        py_str(&copy_of(loc)),
        py_str(&id),
    );
    if s.dataset.meta.format == Format::Lance {
        out.push_str(LANCE);
    } else {
        out.push_str(&format!(
            "# Rows of the copy's row groups: whole batches, so that reading one reads nothing else.\n\
             GROUP_ROWS = {}\n\
             FILE_BYTES = {}\n\
             CODEC = {}\n",
            group_rows(s, rows),
            plan.target_file_mb.max(1) << 20,
            py_str(&codec.unwrap_or("zstd").to_ascii_lowercase()),
        ));
        out.push_str(PARQUET);
    }
    out.push_str(REPORT);
    Ok(out)
}

const LANCE: &str = r#"
# Needs pylance 15 or later.
import json
import random
import sys

import lance
import numpy as np
import pyarrow as pa

# Rows fetched at a time while copying.
CHUNK = 8192


def measure(uri, in_order):
    """Bytes and requests of each batch, on a dataset opened for it alone (no warm cache)."""
    out = []
    rng = random.Random(SEED)
    for _, n, block, columns in QUERIES:
        ds = lance.dataset(uri)
        rows = ds.count_rows()
        n = min(n, rows)
        block = n if in_order else min(block, n)
        starts = rng.sample(range(rows // block), n // block)
        ids = sorted(s * block + i for s in starts for i in range(block))
        ds.io_stats_incremental()
        ds.take(ids, columns=columns)
        s = ds.io_stats_incremental()
        out.append({"bytes_read": s.read_bytes, "iops": s.read_iops})
    return out


src = lance.dataset(SRC)
rows_before = src.count_rows()
if rows_before == 0:
    sys.exit("the table has no rows")
for field in src.schema:
    meta = field.metadata or {}
    if b"lance-encoding:blob" in meta or "blob" in str(getattr(field.type, "extension_name", "")):
        sys.exit("column " + field.name + " holds blobs: this copy would lose them")

before = measure(SRC, False)
order = np.random.default_rng(SEED).permutation(rows_before)


def shuffled():
    for at in range(0, rows_before, CHUNK):
        ids = order[at : at + CHUNK]
        # Fetched in the table's order, handed on in the copy's.
        by_place = np.argsort(ids)
        back = np.empty(len(ids), dtype=np.int64)
        back[by_place] = np.arange(len(ids))
        rows = src.take(ids[by_place].tolist()).take(pa.array(back))
        yield from rows.combine_chunks().to_batches()


lance.write_dataset(
    pa.RecordBatchReader.from_batches(src.schema, shuffled()),
    DST,
    mode="create",
    data_storage_version=src.data_storage_version,
)
dst = lance.dataset(DST)
rows_after = dst.count_rows()
if rows_after != rows_before:
    sys.exit(f"the copy has {rows_after} rows, the table {rows_before}: do not use it")
# Some rows, looked up in both.
for at in random.Random(SEED + 1).sample(range(rows_before), min(64, rows_before)):
    a, b = src.take([int(order[at])]).to_pylist(), dst.take([at]).to_pylist()
    if repr(a) != repr(b):
        sys.exit(f"row {at} of the copy differs from the table's: do not use it")
after = measure(DST, True)
"#;

const PARQUET: &str = r#"
# Needs duckdb 1.4 or later, pyarrow and fsspec (with s3fs for s3://, huggingface_hub for hf://).
import glob
import json
import random
import sys

import duckdb
import fsspec
import pyarrow as pa
import pyarrow.parquet as pq


class Counted:
    """A file that counts what the Parquet reader asks of it."""

    def __init__(self, f):
        self.f, self.bytes, self.reads, self.closed = f, 0, 0, False

    def read(self, n=-1):
        b = self.f.read(n)
        self.bytes, self.reads = self.bytes + len(b), self.reads + 1
        return b

    def seek(self, *a):
        return self.f.seek(*a)

    def tell(self):
        return self.f.tell()

    def readable(self):
        return True

    def writable(self):
        return False

    def seekable(self):
        return True

    def flush(self):
        pass

    def close(self):
        self.closed = True
        self.f.close()


def files_of(root):
    fs, path = fsspec.core.url_to_fs(root)
    found = [path] if path.endswith(".parquet") else sorted(
        f for f in fs.find(path) if f.endswith(".parquet")
    )
    return fs, found


def measure(root, in_order):
    """Bytes and requests of each batch: its row groups, as a Parquet reader reads them."""
    fs, files = files_of(root)
    groups, at = [], 0
    for f in files:
        with fs.open(f, "rb") as h:
            m = pq.read_metadata(h)
        for g in range(m.num_row_groups):
            groups.append((at, f, g))
            at += m.row_group(g).num_rows
    out, rng = [], random.Random(SEED)
    for _, n, block, columns in QUERIES:
        n = min(n, at)
        block = n if in_order else min(block, n)
        wanted = set()
        for s in rng.sample(range(at // block), n // block):
            lo, hi = s * block, (s + 1) * block
            for (start, f, g), end in zip(groups, [x[0] for x in groups[1:]] + [at]):
                if start < hi and lo < end:
                    wanted.add((f, g))
        read = reads = 0
        for f in sorted({f for f, _ in wanted}):
            with fs.open(f, "rb") as h:
                meta = pq.read_metadata(h)
                c = Counted(h)
                p = pq.ParquetFile(pa.PythonFile(c, mode="r"), metadata=meta, pre_buffer=True)
                for g in sorted(g for x, g in wanted if x == f):
                    p.read_row_group(g, columns=columns)
                read, reads = read + c.bytes, reads + c.reads
        out.append({"bytes_read": read, "iops": reads})
    return out


def scan(con, root):
    fs, files = files_of(root)
    local = "file" in ([fs.protocol] if isinstance(fs.protocol, str) else fs.protocol)
    if not local:
        con.register_filesystem(fs)
    names = [glob.escape(f if local else fs.unstrip_protocol(f)) for f in files]
    listed = ", ".join("'" + n.replace("'", "''") + "'" for n in names)
    return f"read_parquet([{listed}], union_by_name = true, hive_partitioning = false)"


def content(con, root):
    """Rows, and a sum over their contents that no order changes."""
    return con.execute(f"SELECT count(*), sum(hash(t)::HUGEINT) FROM {scan(con, root)} t").fetchall()[0]


out_fs, out_path = fsspec.core.url_to_fs(DST)
if out_fs.exists(out_path):
    sys.exit(DST + " exists: remove it, or name another copy")
con = duckdb.connect()
held = content(con, SRC)
rows_before = held[0]
if rows_before == 0:
    sys.exit("the table has no rows")
before = measure(SRC, False)

fs, files = files_of(SRC)
with fs.open(files[0], "rb") as h:
    # As the files declare it: DuckDB leaves out what other tools noted there.
    declared = pq.read_schema(h)
con.execute(f"SELECT setseed({SEED})").fetchall()
rows = con.sql(f"SELECT * FROM {scan(con, SRC)} ORDER BY random()").to_arrow_reader(GROUP_ROWS)
schema = declared if set(declared.names) == set(rows.schema.names) else rows.schema
out_fs.makedirs(out_path, exist_ok=True)
writer, part, size = None, 0, 0
for batch in rows:
    table = pa.Table.from_batches([batch]).select(schema.names).cast(schema)
    if writer is None:
        sink = out_fs.open(f"{out_path}/part-{part:05d}.parquet", "wb")
        writer = pq.ParquetWriter(sink, schema, compression=CODEC)
    writer.write_table(table, row_group_size=GROUP_ROWS)
    if sink.tell() >= FILE_BYTES:
        writer.close()
        sink.close()
        writer, part = None, part + 1
if writer is not None:
    writer.close()
    sink.close()
copied = content(con, DST)
rows_after = copied[0]
if copied != held:
    sys.exit("the copy does not hold the same rows as the table: do not use it")
after = measure(DST, True)
"#;

const REPORT: &str = r#"
report = {
    "schema": "corecut.lance-measured/v1",
    "dataset_id": DATASET_ID,
    "queries": [
        {"text": q[0], "before": b, "after": a} for q, b, a in zip(QUERIES, before, after)
    ],
    "rows_before": rows_before,
    "rows_after": rows_after,
}
path = "corecut-measured-" + DATASET_ID + ".json"
with open(path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)
print(f"{'bytes before':>14} {'after':>14} {'requests':>10} {'after':>8}  batch")
for q in report["queries"]:
    b, a = q["before"], q["after"]
    print(f"{b['bytes_read']:>14} {a['bytes_read']:>14} {b['iops']:>10} {a['iops']:>8}  {q['text']}")
print("rows", rows_before, "->", rows_after, "| the copy:", DST, "| written to", path)
print("train on the copy, reading it from front to back")
"#;

#[cfg(test)]
mod tests {
    use super::copy_of;

    #[test]
    fn the_copy_lies_beside_what_can_be_written() {
        assert_eq!(copy_of("/d/t.lance/"), "/d/t-shuffled.lance");
        assert_eq!(copy_of("s3://b/t"), "s3://b/t-shuffled");
        assert_eq!(copy_of("/d/one.parquet"), "/d/one-shuffled");
        assert_eq!(
            copy_of("hf://datasets/o/n/data/train.lance"),
            "train-shuffled.lance"
        );
    }
}
