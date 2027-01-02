//! Stage 2: stratified micro-sampling (spec §7.2).
//!
//! 1. Pick row groups spread across the leading sort column's value range
//!    (by rank) until the byte budget is used.
//! 2. Read only those row groups: one footer read per file and one range
//!    read per row group, decoded through a sparse in-memory reader.
//! 3. Write the sample twice with parquet-rs: the baseline (original order
//!    and codecs) and the target layout (sorted or curve-clustered, target
//!    codec, Bloom filters), with the same number of row groups.
//! 4. Measure per-column size ratios γ and the EBSF change, and re-project.
//!
//! The sample only lives in memory; nothing is written to disk or returned.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use bytes::{Buf, Bytes};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder};
use parquet::file::reader::{ChunkReader, Length};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};

use super::{CodecSpec, Curve, Measured, Projection, SampleEbsf, SimPlan, curve, project};
use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::formats::{self, FieldRegistry};
use crate::location::{Location, join_key};
use crate::metrics::{self, fixed6};
use crate::model::{ChunkRow, FileKind, Format, Reachability};
use crate::probe::tail::{FetchOpts, WindowCalibrator, fetch_tail};
use crate::probe::{ProbeCx, RangeReader};

/// Stage-2 options.
#[derive(Debug, Clone)]
pub struct SampleOptions {
    pub sample_mb: u64,
    /// Override the source location recorded in the archive.
    pub source: Option<Location>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SampleColumn {
    pub path: String,
    pub base_bytes: u64,
    pub opt_bytes: u64,
    #[serde(with = "fixed6")]
    pub gamma: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SampleSort {
    pub path: String,
    #[serde(with = "fixed6::opt")]
    pub ebsf_base: Option<f64>,
    #[serde(with = "fixed6::opt")]
    pub ebsf_opt: Option<f64>,
}

/// What the sample measured.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SampleReport {
    pub sampled_files: u64,
    pub sampled_row_groups: u64,
    pub skipped_files: u64,
    pub sample_rows: u64,
    pub sample_wire_bytes: u64,
    pub base_bytes: u64,
    pub opt_bytes: u64,
    pub bloom_bytes: u64,
    pub columns: Vec<SampleColumn>,
    pub sort: Vec<SampleSort>,
    /// The sample stopped early: what it read decoded to more than the
    /// memory the sample may hold.
    #[serde(default)]
    pub truncated: bool,
    /// The coefficients behind the projection, sampled keys included:
    /// never written anywhere.
    #[serde(skip)]
    pub measured: Measured,
}

/// A file holding only some byte ranges.
struct Sparse {
    len: u64,
    segs: Vec<(u64, Bytes)>,
}

impl Sparse {
    fn find(&self, start: u64, len: u64) -> parquet::errors::Result<Bytes> {
        for (off, b) in &self.segs {
            let end = off + b.len() as u64;
            if start >= *off && start + len <= end {
                let s = (start - off) as usize;
                return Ok(b.slice(s..s + len as usize));
            }
        }
        Err(parquet::errors::ParquetError::General(format!(
            "sample reader: range {start}+{len} was not fetched"
        )))
    }
}

impl Length for Sparse {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Sparse {
    type T = bytes::buf::Reader<Bytes>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let seg = self
            .segs
            .iter()
            .find(|(off, b)| start >= *off && start < off + b.len() as u64)
            .ok_or_else(|| {
                parquet::errors::ParquetError::General(format!(
                    "sample reader: offset {start} was not fetched"
                ))
            })?;
        Ok(seg.1.slice((start - seg.0) as usize..).reader())
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.find(start, length as u64)
    }
}

fn perr(e: impl std::fmt::Display) -> CoreError {
    CoreError::Sql(format!("sample: {e}"))
}

/// Parquet compression for a codec spec.
pub fn compression(c: &CodecSpec) -> Result<Compression> {
    let bad = |e: parquet::errors::ParquetError| CoreError::InvalidArgument(e.to_string());
    Ok(match c.name.as_str() {
        "UNCOMPRESSED" => Compression::UNCOMPRESSED,
        "SNAPPY" => Compression::SNAPPY,
        "LZ4_RAW" => Compression::LZ4_RAW,
        "GZIP" => Compression::GZIP(GzipLevel::try_new(c.level.unwrap_or(6) as u32).map_err(bad)?),
        "BROTLI" => {
            Compression::BROTLI(BrotliLevel::try_new(c.level.unwrap_or(1) as u32).map_err(bad)?)
        }
        _ => Compression::ZSTD(ZstdLevel::try_new(c.level.unwrap_or(3)).map_err(bad)?),
    })
}

/// One candidate row group.
#[derive(Debug, Clone, Copy)]
struct Unit {
    file_id: u64,
    unit: u32,
    bytes: u64,
    order: u64,
}

/// Evenly spaced picks over units ordered by the leading sort column.
fn select(units: &mut [Unit], budget: u64) -> Vec<Unit> {
    units.sort_by_key(|u| (u.order, u.file_id, u.unit));
    let total: u64 = units.iter().map(|u| u.bytes).sum();
    if total <= budget || units.len() <= 2 {
        return units.to_vec();
    }
    let avg = (total / units.len() as u64).max(1);
    let n = ((budget / avg) as usize).clamp(2, units.len());
    let step = units.len() as f64 / n as f64;
    let mut out = Vec::with_capacity(n);
    let mut used = 0u64;
    for i in 0..n {
        let u = units[((i as f64 + 0.5) * step) as usize];
        if used + u.bytes > budget && out.len() >= 2 {
            break;
        }
        used += u.bytes;
        out.push(u);
    }
    out
}

fn written_chunks(bytes: &[u8]) -> Result<(ParquetMetaData, Vec<ChunkRow>, FieldRegistry)> {
    let n = bytes.len();
    let footer_len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().map_err(perr)?) as usize;
    let md = parquet::file::metadata::ParquetMetaDataReader::decode_metadata(
        &bytes[n - 8 - footer_len..n - 8],
    )
    .map_err(perr)?;
    let mut reg = FieldRegistry::default();
    let ids = formats::parquet::register_fields(&md, &mut reg, &|_| None);
    let chunks = formats::parquet::chunk_rows(&md, 0, &ids);
    Ok((md, chunks, reg))
}

fn bytes_by_path(chunks: &[ChunkRow], reg: &FieldRegistry) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for c in chunks {
        if let Some(f) = reg.get(c.field_id) {
            *m.entry(f.path.clone()).or_default() += c.compressed_bytes;
        }
    }
    m
}

fn ebsf_of(chunks: &[ChunkRow], reg: &FieldRegistry, path: &str) -> Option<f64> {
    let id = reg.id_for_path(path)?;
    let cs: Vec<&ChunkRow> = chunks.iter().filter(|c| c.field_id == id).collect();
    metrics::column_overlap(&cs).ebsf
}

/// Dense-ish rank of each row for one column (ties broken by position).
fn ranks(col: &ArrayRef, bits: u32) -> Result<Vec<u32>> {
    let idx = arrow_ord::sort::sort_to_indices(col, None, None).map_err(perr)?;
    let n = idx.len().max(1) as u64;
    let scale = (1u64 << bits) - 1;
    let mut out = vec![0u32; idx.len()];
    for (pos, row) in idx.values().iter().enumerate() {
        out[*row as usize] = ((pos as u64 * scale) / n) as u32;
    }
    Ok(out)
}

/// Reorder the sample per the plan.
/// Top-level columns whose Parquet field id names a top-level table field
/// of another name: file name -> table name.
fn logical_names(
    schema: &arrow_schema::Schema,
    fields: &[crate::model::FieldRow],
) -> BTreeMap<String, String> {
    schema
        .fields()
        .iter()
        .filter_map(|f| {
            let id: i32 = f
                .metadata()
                .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY)?
                .parse()
                .ok()?;
            let t = fields
                .iter()
                .find(|t| t.field_id == id && !t.path.contains('.'))?;
            (t.path != *f.name()).then(|| (f.name().clone(), t.path.clone()))
        })
        .collect()
}

fn rename_path(path: &str, renames: &BTreeMap<String, String>) -> String {
    let (head, tail) = path
        .split_once('.')
        .map_or((path, None), |(h, t)| (h, Some(t)));
    match (renames.get(head), tail) {
        (Some(n), Some(t)) => format!("{n}.{t}"),
        (Some(n), None) => n.clone(),
        (None, _) => path.to_string(),
    }
}

fn rename_top_level(batch: RecordBatch, renames: &BTreeMap<String, String>) -> Result<RecordBatch> {
    if renames.is_empty() {
        return Ok(batch);
    }
    let fields: Vec<arrow_schema::FieldRef> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| match renames.get(f.name()) {
            Some(n) => Arc::new(f.as_ref().clone().with_name(n.clone())),
            None => f.clone(),
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        batch.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, batch.columns().to_vec()).map_err(perr)
}

fn reorder(batch: &RecordBatch, plan: &SimPlan) -> Result<RecordBatch> {
    if plan.order_by.is_empty() {
        return Ok(batch.clone());
    }
    let cols: Vec<ArrayRef> = plan
        .order_by
        .iter()
        .map(|name| {
            batch.column_by_name(name).cloned().ok_or_else(|| {
                CoreError::InvalidArgument(format!(
                    "sort column `{name}` is not a top-level column of the data"
                ))
            })
        })
        .collect::<Result<_>>()?;
    let indices = match plan.curve {
        Curve::None => {
            let keys: Vec<arrow_ord::sort::SortColumn> = cols
                .iter()
                .map(|c| arrow_ord::sort::SortColumn {
                    values: c.clone(),
                    options: None,
                })
                .collect();
            arrow_ord::sort::lexsort_to_indices(&keys, None).map_err(perr)?
        }
        c => {
            let bits = curve::bits_for(cols.len());
            let rk = cols
                .iter()
                .map(|c| ranks(c, bits))
                .collect::<Result<Vec<_>>>()?;
            let keys: Vec<u64> = (0..batch.num_rows())
                .map(|r| {
                    let coords: Vec<u32> = rk.iter().map(|v| v[r]).collect();
                    if c == Curve::Hilbert {
                        curve::hilbert(&coords, bits)
                    } else {
                        curve::morton(&coords, bits)
                    }
                })
                .collect();
            let arr: ArrayRef = Arc::new(UInt64Array::from(keys));
            arrow_ord::sort::sort_to_indices(&arr, None, None).map_err(perr)?
        }
    };
    arrow_select::take::take_record_batch(batch, &indices).map_err(perr)
}

fn write(batch: &RecordBatch, props: WriterProperties) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(perr)?;
    w.write(batch).map_err(perr)?;
    w.close().map_err(perr)?;
    Ok(buf)
}

/// Runs the sampled rows are cut into.
const KEY_RUNS: usize = 2048;

/// The sampled keys of `name`, in order: the column written alone, sorted,
/// as many small row groups, whose min/max are the keys as a scan encodes
/// them.
fn key_sample(
    sample: &RecordBatch,
    name: &str,
    ds: &crate::model::Dataset,
) -> Result<Option<super::KeySample>> {
    let Ok(i) = sample.schema().index_of(name) else {
        return Ok(None);
    };
    let one = sample.project(&[i]).map_err(perr)?;
    let sorted = reorder(
        &one,
        &SimPlan {
            order_by: vec![name.to_string()],
            ..SimPlan::default()
        },
    )?;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(sorted.num_rows().div_ceil(KEY_RUNS).max(1)))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_dictionary_enabled(false)
        .build();
    let (md, chunks, _) = written_chunks(&write(&sorted, props)?)?;
    let Some(f) = ds.fields.iter().find(|f| f.path == name) else {
        return Ok(None);
    };
    // Decimals: at the scale the snapshot's keys have.
    let from = md.file_metadata().schema_descr().column(0).type_scale();
    let to = crate::workload::decimal_scale(ds, f);
    let key = |k: &[u8]| {
        if f.key_kind == crate::keycodec::KeyKind::Decimal {
            crate::keycodec::rescale_decimal_key(k, from, to)
        } else {
            Some(k.to_vec())
        }
    };
    let runs: Vec<(Vec<u8>, Vec<u8>)> = chunks
        .iter()
        .filter_map(|c| {
            Some((
                key(c.min_sort_key.as_deref()?)?,
                key(c.max_sort_key.as_deref()?)?,
            ))
        })
        .collect();
    Ok((!runs.is_empty()).then(|| super::KeySample {
        path: f.path.clone(),
        runs,
    }))
}

/// Run stage 2 and return the measured projection.
pub async fn run(
    s: &Snapshot,
    plan: &SimPlan,
    opts: &SampleOptions,
    reader: &dyn RangeReader,
    cx: &ProbeCx,
) -> Result<(Projection, SampleReport)> {
    super::validate(s, plan)?;
    let ds = &s.dataset;
    if ds.meta.format == Format::Lance {
        return Err(CoreError::Unsupported(
            "stage-2 sampling decodes Parquet pages; Lance datasets use the stage-1 projection"
                .into(),
        ));
    }
    let loc = match &opts.source {
        Some(l) => l.clone(),
        None if ds.meta.redaction == "redacted" => {
            return Err(CoreError::InvalidArgument(
                "redacted archives do not record the source; pass --source".into(),
            ));
        }
        None => Location::parse(&ds.meta.location)?,
    };
    let root = loc.root_key();

    // A surgical plan samples what it rewrites, sorted as it would be.
    let sg = match plan.rewrite {
        super::Rewrite::Dirty => {
            let sg = super::surgical::surgical(s, plan);
            if sg.file_ids.is_empty() {
                return Err(CoreError::InvalidArgument(
                    "no partition or file has a finding to fix: nothing to rewrite surgically (order counts only on query keys: --key names one)"
                        .into(),
                ));
            }
            Some(sg)
        }
        super::Rewrite::Full => None,
    };
    let eff = super::effective_plan(plan, sg.as_ref());
    let plan_in = plan;
    let plan = &eff;

    // Candidates.
    let ranks = crate::rules::chunk_ranks(ds);
    let lead = plan
        .order_by
        .first()
        .and_then(|n| {
            s.assessment
                .columns
                .iter()
                .find(|c| c.path == *n || c.path.rsplit('.').next() == Some(n))
        })
        .map(|c| c.field_id);
    let ok_files: BTreeSet<u64> = ds
        .files
        .iter()
        .filter(|f| {
            f.kind == FileKind::Data
                && f.reachability == Reachability::Active
                && f.probe == crate::model::ProbeStatus::Ok
                && sg.as_ref().is_none_or(|g| g.file_ids.contains(&f.file_id))
        })
        .map(|f| f.file_id)
        .collect();
    let mut by_unit: BTreeMap<(u64, u32), Unit> = BTreeMap::new();
    for (c, (lo, _)) in ds.chunks.iter().zip(&ranks) {
        if !ok_files.contains(&c.file_id) {
            continue;
        }
        let u = by_unit.entry((c.file_id, c.unit_ordinal)).or_insert(Unit {
            file_id: c.file_id,
            unit: c.unit_ordinal,
            bytes: 0,
            order: c.file_id << 20 | u64::from(c.unit_ordinal),
        });
        u.bytes += c.compressed_bytes;
        if Some(c.field_id) == lead
            && let Some(r) = lo
        {
            u.order = *r;
        }
    }
    let mut units: Vec<Unit> = by_unit.into_values().collect();
    if units.is_empty() {
        return Err(CoreError::InvalidArgument(
            "no probed Parquet row groups to sample".into(),
        ));
    }
    let picks = select(&mut units, opts.sample_mb.max(1) << 20);
    let mut per_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    for p in &picks {
        per_file.entry(p.file_id).or_default().push(p.unit);
    }

    // Read the picked row groups.
    let wire_before = cx.telemetry.snapshot().wire_bytes;
    let calib = WindowCalibrator::default();
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut schema = None;
    let mut base_codecs: BTreeMap<String, Compression> = BTreeMap::new();
    // Columns the table's own writer gave no dictionary.
    let mut plain: BTreeSet<String> = BTreeSet::new();
    let (mut sampled_files, mut sampled_rgs, mut skipped) = (0u64, 0u64, 0u64);
    // At most four decoded bytes per sampled byte, within 64–768 MiB.
    let max_decoded = (opts.sample_mb.max(1) << 22).clamp(64 << 20, 768 << 20);
    let (mut decoded, mut truncated) = (0u64, false);
    for (file_id, rgs) in per_file {
        cx.check_cancel()?;
        let f = ds
            .file(file_id)
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("file {file_id}")))?;
        let key = if f.path.contains("://") {
            loc.resolve_uri(&f.path)
                .ok_or_else(|| CoreError::Unsupported(format!("{} is in another store", f.path)))?
        } else if root.ends_with(&f.path) {
            root.clone()
        } else {
            join_key(&root, &f.path)
        };
        let tail = fetch_tail(
            reader,
            &key,
            FetchOpts {
                known_size: Some(f.size_bytes).filter(|s| *s > 0),
                ..FetchOpts::default()
            },
            &calib,
            cx,
            formats::parquet::need,
        )
        .await?
        .ok_or_else(|| CoreError::InvalidArgument(format!("{} is empty", f.path)))?;
        let footer = formats::parquet::parse_footer(&tail, &key)?;
        let Some(md) = footer.metadata else {
            skipped += 1;
            continue;
        };
        let mut segs = vec![(tail.start(), tail.bytes.clone())];
        for rg in &rgs {
            cx.check_cancel()?;
            let Some(meta) = md.row_groups().get(*rg as usize) else {
                continue;
            };
            let (lo, hi) = meta
                .columns()
                .iter()
                .map(|c| c.byte_range())
                .fold((u64::MAX, 0u64), |(lo, hi), (s, l)| {
                    (lo.min(s), hi.max(s + l))
                });
            if lo < hi {
                let bytes = reader
                    .get_range(&key, lo..hi, tail.etag.as_deref(), cx)
                    .await?;
                segs.push((lo, bytes));
            }
        }
        if let Some(rg0) = md.row_groups().first() {
            for c in rg0.columns() {
                let path = c.column_path().string();
                if let Entry::Vacant(e) = base_codecs.entry(path) {
                    if c.dictionary_page_offset().is_none() {
                        plain.insert(e.key().clone());
                    }
                    e.insert(c.compression());
                }
            }
        }
        let sparse = Sparse {
            len: tail.total_size,
            segs,
        };
        let builder = ParquetRecordBatchReaderBuilder::try_new(sparse).map_err(perr)?;
        if schema
            .as_ref()
            .is_some_and(|s: &arrow_schema::SchemaRef| s.as_ref() != builder.schema().as_ref())
        {
            skipped += 1;
            continue;
        }
        schema.get_or_insert_with(|| builder.schema().clone());
        let reader = builder
            .with_row_groups(rgs.iter().map(|r| *r as usize).collect())
            .with_batch_size(16 * 1024)
            .build()
            .map_err(perr)?;
        for b in reader {
            cx.check_cancel()?;
            let b = b.map_err(perr)?;
            decoded += b.get_array_memory_size() as u64;
            batches.push(b);
            // Compressed bytes are budgeted; what they decode to is not, and
            // the sample is held about three times (batches, concat, sort).
            if decoded > max_decoded {
                truncated = true;
                break;
            }
        }
        if truncated {
            sampled_files += 1;
            sampled_rgs += rgs.len() as u64;
            break;
        }
        sampled_files += 1;
        sampled_rgs += rgs.len() as u64;
    }
    let schema = schema.ok_or_else(|| CoreError::InvalidArgument("no readable sample".into()))?;
    let sample = arrow_select::concat::concat_batches(&schema, &batches).map_err(perr)?;
    drop(batches);
    // Files may name a column differently from the table (Delta column
    // mapping, an Iceberg rename): the plan uses the table's names.
    let renames = logical_names(&schema, &ds.fields);
    let sample = rename_top_level(sample, &renames)?;
    let base_codecs: BTreeMap<String, Compression> = base_codecs
        .into_iter()
        .map(|(path, c)| (rename_path(&path, &renames), c))
        .collect();
    // Both copies are encoded as the table is: a dictionary of nearly unique
    // values hides what sorting them saves.
    let as_encoded = |mut props: WriterPropertiesBuilder| {
        for path in &plain {
            let path = rename_path(path, &renames);
            props = props.set_column_dictionary_enabled(
                ColumnPath::from(path.split('.').map(str::to_string).collect::<Vec<_>>()),
                false,
            );
        }
        props
    };
    let groups = sampled_rgs.max(2) as usize;
    let rows_per_group = (sample.num_rows() / groups).max(1);

    // Baseline: original order and codecs.
    cx.check_cancel()?;
    let mut base_props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .set_statistics_enabled(EnabledStatistics::Chunk);
    for (path, codec) in &base_codecs {
        base_props = base_props.set_column_compression(
            ColumnPath::from(path.split('.').map(str::to_string).collect::<Vec<_>>()),
            *codec,
        );
    }
    let base_bytes = write(&sample, as_encoded(base_props).build())?;

    // Target layout.
    cx.check_cancel()?;
    let sorted = reorder(&sample, plan)?;
    cx.check_cancel()?;
    let mut opt_props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .set_statistics_enabled(EnabledStatistics::Chunk);
    match &plan.codec {
        Some(c) => opt_props = opt_props.set_compression(compression(c)?),
        None => {
            let implicit = compression(&CodecSpec {
                name: super::implicit_codec(s).to_string(),
                level: None,
            })?;
            for (path, codec) in &base_codecs {
                let target = if matches!(codec, Compression::UNCOMPRESSED) {
                    implicit
                } else {
                    *codec
                };
                opt_props = opt_props.set_column_compression(
                    ColumnPath::from(path.split('.').map(str::to_string).collect::<Vec<_>>()),
                    target,
                );
            }
        }
    }
    for b in &plan.bloom {
        opt_props = opt_props.set_column_bloom_filter_enabled(
            ColumnPath::from(b.split('.').map(str::to_string).collect::<Vec<_>>()),
            true,
        );
    }
    let opt_bytes = write(&sorted, as_encoded(opt_props).build())?;

    // Measure.
    let (_, base_chunks, base_reg) = written_chunks(&base_bytes)?;
    let (opt_md, opt_chunks, opt_reg) = written_chunks(&opt_bytes)?;
    let bb = bytes_by_path(&base_chunks, &base_reg);
    let ob = bytes_by_path(&opt_chunks, &opt_reg);
    let bloom_bytes: u64 = opt_md
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .filter_map(|c| c.bloom_filter_length())
        .map(|l| l.max(0) as u64)
        .sum();
    let mut measured = Measured::default();
    let mut columns = Vec::new();
    for (path, b) in &bb {
        let o = ob.get(path).copied().unwrap_or(0);
        let g = if *b > 0 { o as f64 / *b as f64 } else { 1.0 };
        measured.gamma.insert(path.clone(), g);
        columns.push(SampleColumn {
            path: path.clone(),
            base_bytes: *b,
            opt_bytes: o,
            gamma: g,
        });
    }
    let mut sort = Vec::new();
    for name in &plan.order_by {
        let path = bb
            .keys()
            .find(|p| *p == name || p.rsplit('.').next() == Some(name))
            .cloned()
            .unwrap_or_else(|| name.clone());
        let (eb, eo) = (
            ebsf_of(&base_chunks, &base_reg, &path),
            ebsf_of(&opt_chunks, &opt_reg, &path),
        );
        if let (Some(b), Some(o)) = (eb, eo)
            && b > 0.0
        {
            measured.ebsf_sample.insert(
                path.clone(),
                SampleEbsf {
                    base: b,
                    opt: o,
                    groups: opt_md.row_groups().len() as u64,
                },
            );
        }
        sort.push(SampleSort {
            path,
            ebsf_base: eb,
            ebsf_opt: eo,
        });
    }
    if let Some(name) = plan.order_by.first() {
        measured.key_sample = key_sample(&sample, name, ds)?;
    }
    let projection = project(s, plan_in, Some(&measured))?;
    let report = SampleReport {
        sampled_files,
        sampled_row_groups: sampled_rgs,
        skipped_files: skipped,
        sample_rows: sample.num_rows() as u64,
        sample_wire_bytes: cx.telemetry.snapshot().wire_bytes - wire_before,
        base_bytes: base_bytes.len() as u64,
        opt_bytes: opt_bytes.len() as u64,
        bloom_bytes,
        columns,
        sort,
        truncated,
        measured,
    };
    Ok((projection, report))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_spreads_over_the_range() {
        let mut units: Vec<Unit> = (0..100)
            .map(|i| Unit {
                file_id: i,
                unit: 0,
                bytes: 10,
                order: 99 - i,
            })
            .collect();
        let picks = select(&mut units, 100);
        assert_eq!(picks.len(), 10);
        let orders: Vec<u64> = picks.iter().map(|u| u.order).collect();
        assert!(orders.windows(2).all(|w| w[1] - w[0] == 10), "{orders:?}");
        let mut few: Vec<Unit> = (0..3)
            .map(|i| Unit {
                file_id: i,
                unit: 0,
                bytes: 1000,
                order: i,
            })
            .collect();
        assert!(select(&mut few, 1).len() >= 2, "at least two row groups");
    }

    #[test]
    fn columns_named_differently_in_files_take_the_table_name() {
        use crate::keycodec::KeyKind;
        use crate::model::FieldRow;
        let field = |id: i32, path: &str| FieldRow {
            field_id: id,
            name: path.rsplit('.').next().unwrap().into(),
            path: path.into(),
            physical_type: "INT64".into(),
            logical_type: None,
            is_system_lineage: false,
            is_tombstoned: false,
            key_kind: KeyKind::Int,
            extra_bytes: 0,
        };
        let with_id = |name: &str, id: &str| {
            arrow_schema::Field::new(name, arrow_schema::DataType::Int64, true).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                    id.to_string(),
                )]),
            )
        };
        let schema = arrow_schema::Schema::new(vec![
            with_id("col-5f1e", "1"),
            with_id("tag", "2"),
            arrow_schema::Field::new("plain", arrow_schema::DataType::Int64, true),
        ]);
        let renames = logical_names(&schema, &[field(1, "id"), field(2, "tag")]);
        assert_eq!(renames.len(), 1);
        assert_eq!(renames["col-5f1e"], "id");
        assert_eq!(rename_path("col-5f1e.x", &renames), "id.x");
        assert_eq!(rename_path("plain", &renames), "plain");
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(arrow_array::Int64Array::from(vec![2])),
                Arc::new(arrow_array::Int64Array::from(vec![3])),
            ],
        )
        .unwrap();
        let out = rename_top_level(batch, &renames).unwrap();
        assert!(out.column_by_name("id").is_some());
        assert!(out.column_by_name("col-5f1e").is_none());
    }

    #[test]
    fn codecs_map() {
        assert_eq!(
            compression(&"zstd:5".parse().unwrap()).unwrap(),
            Compression::ZSTD(ZstdLevel::try_new(5).unwrap())
        );
        assert_eq!(
            compression(&"snappy".parse().unwrap()).unwrap(),
            Compression::SNAPPY
        );
        assert!(compression(&"zstd:99".parse().unwrap()).is_err());
    }
}
