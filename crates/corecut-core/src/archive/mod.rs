//! `.corecut` snapshot archives (spec §8.1).
//!
//! A deterministic ZIP: every entry `STORED`, data aligned to 64 bytes, fixed
//! timestamps and permissions, fixed entry order. The same snapshot always
//! produces the same bytes.
//!
//! ```text
//! tables/<table>.parquet   ZSTD(3), one per model table
//! findings.json            the assessment (scores, findings, column stats)
//! sql/evidence.sql         every evidence query, `-- id:` headed
//! manifest.json            schema, version, entries with SHA-256 (last)
//! ```

use std::collections::BTreeMap;
use std::io::{Cursor, Write};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zip::CompressionMethod;
use zip::write::SimpleFileOptions;

use crate::error::{CoreError, Result};
use crate::model::Dataset;
use crate::rules::{Assessment, EvidenceQuery};

mod chunk_table;
pub mod tables;

pub const ARCHIVE_SCHEMA: &str = "corecut.archive/v1";
pub const ALIGNMENT: u16 = 64;
/// Default memory budget for opening an archive (6 GiB): what its rows
/// take in memory (a column chunk about 170 bytes: 35 million chunks, e.g.
/// 3,500 files of 10,000 columns), plus the archive file itself.
pub const DEFAULT_MEM_BUDGET: u64 = 6 << 30;

/// One archive entry in the manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

/// `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveManifest {
    pub schema: String,
    pub corecut_version: String,
    /// The scan time of the dataset (keeps archives reproducible).
    pub created_at_ms: i64,
    pub dataset_ids: Vec<String>,
    /// `"safe"` or `"redacted"`.
    pub redaction: String,
    /// Fingerprint of the redaction salt (never the salt itself).
    pub salt_fingerprint: Option<String>,
    pub entries: Vec<ManifestEntry>,
    /// Scrubbed (or redacted) location of the dataset, when recorded (3.1+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    /// Format of the dataset, when recorded (3.1+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<crate::model::Format>,
    /// Writers and partitions of the live data, for history trends (6.0+;
    /// older readers ignore it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<crate::attribution::LayoutSummary>,
}

/// What an archive holds.
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub dataset: Dataset,
    pub assessment: Assessment,
}

impl Snapshot {
    /// Judges the snapshot again with `keys` as its query keys (the stored
    /// thresholds otherwise); an empty list leaves it as it is.
    pub fn with_keys(&mut self, keys: &[String]) {
        if keys.is_empty() || self.assessment.config.keys == keys {
            return;
        }
        let cfg = crate::rules::RuleConfig {
            keys: keys.to_vec(),
            ..self.assessment.config.clone()
        };
        self.assessment = crate::rules::assess(&self.dataset, &cfg);
        crate::scope::ensure_partitions(&self.dataset, &mut self.assessment);
    }
}

/// An opened archive: its manifest and the snapshot it holds. The tables
/// are not kept (the snapshot is their rows); the SQL sandbox builds them
/// again from the snapshot, cell for cell what the archive stores.
#[derive(Debug, Clone)]
pub struct Archive {
    pub manifest: ArchiveManifest,
    pub snapshot: Snapshot,
    /// Size of the archive file in bytes.
    pub size: u64,
}

fn sha256_hex(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

fn options() -> SimpleFileOptions {
    SimpleFileOptions::default()
        .compression_method(CompressionMethod::Stored)
        .last_modified_time(zip::DateTime::default())
        .unix_permissions(0o644)
        .with_alignment(ALIGNMENT)
}

fn writer_props() -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| CoreError::Io(e.to_string()))?,
        ))
        .set_created_by("corecut".into())
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build())
}

/// Encode a batch as a ZSTD(3) Parquet file.
pub fn parquet_bytes(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(writer_props()?))
        .map_err(|e| CoreError::Io(e.to_string()))?;
    w.write(batch).map_err(|e| CoreError::Io(e.to_string()))?;
    w.close().map_err(|e| CoreError::Io(e.to_string()))?;
    Ok(buf)
}

/// The `chunks` table as a ZSTD(3) Parquet file, built a row group at a
/// time: the same bytes as [`parquet_bytes`] of the whole batch, without
/// the whole batch in memory.
fn chunks_parquet_bytes(ds: &Dataset, ranks: &tables::Ranks) -> Result<Vec<u8>> {
    write_sliced(writer_props()?, &tables::CHUNKS, ds.chunks.len(), |r| {
        chunk_table::to_batch(&ds.chunks[r.clone()], Some(&ranks[r]))
    })
}

/// `n` rows of `spec`'s table written as Parquet, `batch` building the
/// rows of each range. The ranges are the writer's row groups, so each
/// group sees the same values in the same order as from one batch of all
/// rows: the bytes are the same.
fn write_sliced(
    props: WriterProperties,
    spec: &tables::TableSpec,
    n: usize,
    batch: impl Fn(std::ops::Range<usize>) -> Result<RecordBatch>,
) -> Result<Vec<u8>> {
    // Unlimited: one batch of every row.
    let group: usize = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, tables::schema(spec), Some(props))
        .map_err(|e| CoreError::Io(e.to_string()))?;
    let mut start: usize = 0;
    loop {
        let end = start.saturating_add(group).min(n);
        w.write(&batch(start..end)?)
            .map_err(|e| CoreError::Io(e.to_string()))?;
        if end >= n {
            break;
        }
        start = end;
    }
    w.close().map_err(|e| CoreError::Io(e.to_string()))?;
    Ok(buf)
}

/// Render the evidence queries as one SQL script.
pub fn evidence_sql(ev: &[EvidenceQuery]) -> String {
    let mut s =
        String::from("-- Corecut evidence queries. Run with: corecut sql <archive> \"<query>\"\n");
    for q in ev {
        s.push_str(&format!(
            "\n-- id: {}\n-- {}\n{};\n",
            q.id,
            q.title,
            q.sql.trim_end_matches(';')
        ));
    }
    s
}

/// Fill dense ranks before archiving.
pub fn fill_ranks(ds: &mut Dataset) {
    let ranks = crate::rules::chunk_ranks(ds);
    for (c, (lo, hi)) in ds.chunks.iter_mut().zip(ranks) {
        c.min_rank = lo.into();
        c.max_rank = hi.into();
    }
}

/// Serialize a snapshot. `salt_fingerprint` is set for redacted snapshots.
pub fn write(snapshot: &Snapshot, salt_fingerprint: Option<String>) -> Result<Vec<u8>> {
    let ds = &snapshot.dataset;
    // The ranks archiving fills, kept beside the dataset (not a copy of it).
    let ranks = crate::rules::chunk_ranks(ds);
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    for spec in tables::ALL {
        let bytes = if spec.name == tables::CHUNKS.name {
            chunks_parquet_bytes(ds, &ranks)?
        } else {
            parquet_bytes(&tables::table_batch(ds, &spec, Some(&ranks))?)?
        };
        entries.push((format!("tables/{}.parquet", spec.name), bytes));
    }
    drop(ranks);
    // Optional: an archive of a dataset without page statistics is the
    // same bytes as before 6.0.
    if !ds.pages.is_empty() {
        let spec = tables::CHUNK_PAGES;
        entries.push((
            format!("tables/{}.parquet", spec.name),
            parquet_bytes(&tables::table_batch(ds, &spec, None)?)?,
        ));
    }
    entries.push((
        "findings.json".into(),
        serde_json::to_vec_pretty(&snapshot.assessment)
            .map_err(|e| CoreError::Io(e.to_string()))?,
    ));
    entries.push((
        "sql/evidence.sql".into(),
        evidence_sql(&snapshot.assessment.evidence).into_bytes(),
    ));
    let manifest = ArchiveManifest {
        schema: ARCHIVE_SCHEMA.into(),
        corecut_version: env!("CARGO_PKG_VERSION").into(),
        created_at_ms: ds.meta.scanned_at_ms,
        dataset_ids: vec![ds.meta.dataset_id.clone()],
        redaction: ds.meta.redaction.clone(),
        salt_fingerprint,
        entries: entries
            .iter()
            .map(|(p, b)| ManifestEntry {
                path: p.clone(),
                size: b.len() as u64,
                sha256: sha256_hex(b),
            })
            .collect(),
        location: Some(ds.meta.location.clone()),
        format: Some(ds.meta.format),
        summary: Some(crate::attribution::layout_summary(snapshot)),
    };
    entries.push((
        "manifest.json".into(),
        serde_json::to_vec_pretty(&manifest).map_err(|e| CoreError::Io(e.to_string()))?,
    ));

    let mut zw = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (path, bytes) in &entries {
        zw.start_file(path.as_str(), options())
            .map_err(|e| CoreError::Io(e.to_string()))?;
        zw.write_all(bytes)
            .map_err(|e| CoreError::Io(e.to_string()))?;
    }
    Ok(zw
        .finish()
        .map_err(|e| CoreError::Io(e.to_string()))?
        .into_inner())
}

/// Write archive bytes atomically (temp file + rename), so concurrent readers
/// never observe a partial archive.
/// Keeps a snapshot's `bytes` in the history folder `dir` as
/// `<name>-<YYYYmmdd-HHMMSSmmm>-<dataset id>.corecut`, the name from the last part of
/// `source` (scrubbed) and the time from `created_at_ms` (UTC). Returns
/// the file written. The app's History page and `--keep-history` share it.
pub fn keep_in_history(
    dir: &Path,
    source: &str,
    dataset_id: &str,
    created_at_ms: i64,
    bytes: &[u8],
) -> Result<std::path::PathBuf> {
    let raw = crate::redact::scrub(source);
    let stem = raw
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .filter(|n| !n.is_empty() && *n != "." && *n != "..")
        .unwrap_or("dataset");
    let name: String = stem
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    // Milliseconds and the dataset id keep two tables of the same name, or
    // two scans in the same second, apart; an existing file is never
    // replaced.
    let stamp = chrono::DateTime::from_timestamp_millis(created_at_ms)
        .map(|d| d.format("%Y%m%d-%H%M%S%3f").to_string())
        .unwrap_or_default();
    let id: String = dataset_id
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(8)
        .collect();
    std::fs::create_dir_all(dir).map_err(|e| CoreError::io(&dir.display().to_string(), e))?;
    let base = if id.is_empty() {
        format!("{name}-{stamp}")
    } else {
        format!("{name}-{stamp}-{id}")
    };
    let mut path = dir.join(format!("{base}.corecut"));
    let mut n = 2;
    while path.exists() {
        path = dir.join(format!("{base}-{n}.corecut"));
        n += 1;
    }
    write_file(&path, bytes)?;
    Ok(path)
}

pub fn write_file(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("snapshot");
    let pid = std::process::id();
    let mut tmp_path = std::path::PathBuf::new();
    let mut file = None;
    for _ in 0..64 {
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = dir.join(format!(".{file_name}.{pid}.{seq}.tmp"));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(f) => {
                tmp_path = candidate;
                file = Some(f);
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(CoreError::io(&candidate.display().to_string(), e)),
        }
    }
    let mut file = file.ok_or_else(|| {
        CoreError::Io(format!(
            "cannot create unique temporary file in {}",
            dir.display()
        ))
    })?;
    if let Err(e) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Err(CoreError::io(&path.display().to_string(), e));
    }
    drop(file);
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(CoreError::io(&path.display().to_string(), e));
    }
    Ok(())
}

/// Refuse a table whose pages inflate past `budget`, before any row is
/// decoded: pages are decompressed one at a time and dropped.
fn check_pages(
    bytes: Bytes,
    budget: u64,
    corrupt: &dyn Fn(&dyn std::fmt::Display) -> CoreError,
) -> Result<()> {
    use parquet::basic::Encoding;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    /// What a decoded string costs beside its bytes.
    const VALUE: u64 = 16;
    let r = SerializedFileReader::new(bytes).map_err(|e| corrupt(&e))?;
    let mut total = 0u64;
    for g in 0..r.num_row_groups() {
        let group = r.get_row_group(g).map_err(|e| corrupt(&e))?;
        for c in 0..group.num_columns() {
            // A flat column holds a value a row; a list, any number.
            let list = group.metadata().column(c).column_descr().max_rep_level() > 0;
            let mut pages = group.get_column_page_reader(c).map_err(|e| corrupt(&e))?;
            while let Some(p) = pages.get_next_page().map_err(|e| corrupt(&e))? {
                // Each value repeats a prefix of the one before: a few bytes
                // a value can stand for a page of them. Corecut writes none.
                if p.encoding() == Encoding::DELTA_BYTE_ARRAY {
                    return Err(corrupt(&"unexpected DELTA_BYTE_ARRAY pages"));
                }
                total = total.saturating_add(p.buffer().len() as u64);
                if list {
                    total = total.saturating_add(u64::from(p.num_values()) * VALUE);
                }
                if total > budget {
                    return Err(CoreError::ArchiveTooLarge {
                        needed: total,
                        budget,
                    });
                }
            }
        }
    }
    Ok(())
}

/// The type a column is decoded as: strings as views, so a dictionary
/// value repeated a million times is held once.
fn as_views(t: &DataType) -> DataType {
    match t {
        DataType::Utf8 => DataType::Utf8View,
        DataType::Binary => DataType::BinaryView,
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref().clone().with_data_type(as_views(f.data_type())),
        )),
        t => t.clone(),
    }
}

/// Bytes the strings of a column decoded as views take once each value is
/// its own.
fn string_bytes(a: &dyn Array) -> u64 {
    match a.data_type() {
        DataType::Utf8View => {
            let v = a.as_string_view();
            v.iter().flatten().map(|s| s.len() as u64).sum()
        }
        DataType::BinaryView => {
            let v = a.as_binary_view();
            v.iter().flatten().map(|s| s.len() as u64).sum()
        }
        DataType::List(_) => {
            let v = a.as_list::<i32>().values();
            string_bytes(v.as_ref())
                .saturating_add(v.len() as u64 * std::mem::size_of::<String>() as u64)
        }
        _ => 0,
    }
}

/// Decode one table into `into`, batch by batch (one batch is held at a
/// time, never the table). `used` counts what stays in memory against
/// `budget`: the rows and their strings, checked before they are built.
fn read_parquet(
    bytes: Bytes,
    spec: &tables::TableSpec,
    path: &str,
    budget: u64,
    used: &mut u64,
    into: &mut tables::DatasetBuilder,
) -> Result<()> {
    let corrupt = |e: &dyn std::fmt::Display| CoreError::ArchiveCorrupt(format!("{path}: {e}"));
    let too_large = |needed: u64| CoreError::ArchiveTooLarge { needed, budget };
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let md = ArrowReaderMetadata::load(&bytes, options).map_err(|e| corrupt(&e))?;
    let schema = md.schema().clone();
    let chunks = spec.name == tables::CHUNKS.name;
    let row_bytes = tables::row_bytes(spec);
    // Room for the rows the file says it holds, once (when they fit).
    let declared = u64::try_from(md.metadata().file_metadata().num_rows()).unwrap_or(0);
    let needed = used.saturating_add(declared.saturating_mul(row_bytes));
    if needed > budget {
        return Err(too_large(needed));
    }
    check_pages(bytes.clone(), budget, &corrupt)?;
    into.reserve(spec, usize::try_from(declared).unwrap_or(0));
    let views = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_data_type(as_views(f.data_type())))
            .collect::<Vec<_>>(),
    ));
    let options = ArrowReaderOptions::new().with_schema(views);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .map_err(|e| corrupt(&e))?
        .with_batch_size(if chunks {
            READ_BATCH_ROWS
        } else {
            READ_JSON_BATCH_ROWS
        })
        .build()
        .map_err(|e| corrupt(&e))?;
    let mut any = false;
    for b in reader {
        let batch = b.map_err(|e| corrupt(&e))?;
        // What the batch's rows take is checked while their strings are
        // still shared.
        let strings: u64 = batch
            .columns()
            .iter()
            .map(|c| string_bytes(c.as_ref()))
            .fold(0, u64::saturating_add);
        let rows = (batch.num_rows() as u64).saturating_mul(row_bytes);
        let next = used.saturating_add(rows).saturating_add(strings);
        if next > budget || strings > MAX_BATCH_STRINGS {
            return Err(too_large(next.max(budget.saturating_add(1))));
        }
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(c, f)| arrow_cast::cast(c, f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| corrupt(&e))?;
        let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|e| corrupt(&e))?;
        let held = if chunks {
            // Short keys, names and labels live in the row itself.
            rows.saturating_add(chunk_table::spilled_bytes(&batch)?)
        } else {
            rows.saturating_add(strings)
        };
        *used = used.saturating_add(held);
        into.push(spec, &batch)?;
        any = true;
    }
    if !any {
        // No rows: the table is there all the same.
        into.push(spec, &RecordBatch::new_empty(schema))?;
    }
    Ok(())
}

/// The strings of one batch: an Arrow string column holds under 2 GiB.
const MAX_BATCH_STRINGS: u64 = 1 << 30;
/// Rows decoded at a time of the tables read through their JSON form.
const READ_JSON_BATCH_ROWS: usize = 8 * 1024;
/// Rows decoded at a time when an archive is read.
const READ_BATCH_ROWS: usize = 64 * 1024;

/// Parse archive bytes, verifying every entry against the manifest.
pub fn read(bytes: Bytes) -> Result<Archive> {
    read_with_budget(bytes, DEFAULT_MEM_BUDGET)
}

fn read_with_budget(bytes: Bytes, mem_budget: u64) -> Result<Archive> {
    let size = bytes.len() as u64;
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes.clone()))
        .map_err(|e| CoreError::ArchiveCorrupt(e.to_string()))?;
    let mut files: BTreeMap<String, Bytes> = BTreeMap::new();
    for i in 0..zip.len() {
        let f = zip
            .by_index(i)
            .map_err(|e| CoreError::ArchiveCorrupt(e.to_string()))?;
        let name = f
            .name()
            .map_err(|e| CoreError::ArchiveCorrupt(e.to_string()))?
            .to_string();
        if f.compression() != CompressionMethod::Stored {
            return Err(CoreError::ArchiveCorrupt(format!("{name} is not STORED")));
        }
        let start =
            usize::try_from(f.data_start().ok_or_else(|| {
                CoreError::ArchiveCorrupt(format!("{name}: unknown data offset"))
            })?)
            .map_err(|_| CoreError::ArchiveCorrupt(format!("{name} out of bounds")))?;
        let len = usize::try_from(f.size())
            .map_err(|_| CoreError::ArchiveCorrupt(format!("{name} out of bounds")))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("{name} out of bounds")))?;
        // STORED entries are sliced out of the buffer without copying.
        let slice = bytes
            .get(start..end)
            .map(|_| bytes.slice(start..end))
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("{name} out of bounds")))?;
        if files.insert(name.clone(), slice).is_some() {
            return Err(CoreError::ArchiveCorrupt(format!("duplicate entry {name}")));
        }
    }
    let manifest: ArchiveManifest = serde_json::from_slice(
        files
            .get("manifest.json")
            .ok_or_else(|| CoreError::ArchiveCorrupt("missing manifest.json".into()))?,
    )
    .map_err(|e| CoreError::ArchiveCorrupt(format!("manifest.json: {e}")))?;
    if manifest.schema != ARCHIVE_SCHEMA {
        return Err(CoreError::ArchiveCorrupt(format!(
            "unsupported schema {}",
            manifest.schema
        )));
    }
    let mut verified: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for e in &manifest.entries {
        let b = files
            .get(&e.path)
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing {}", e.path)))?;
        if b.len() as u64 != e.size || sha256_hex(b) != e.sha256 {
            return Err(CoreError::ArchiveCorrupt(format!(
                "{} fails its checksum",
                e.path
            )));
        }
        verified.insert(e.path.as_str());
    }
    if !verified.contains("findings.json") {
        return Err(CoreError::ArchiveCorrupt(
            "manifest omits findings.json".into(),
        ));
    }
    let mut rows = tables::DatasetBuilder::default();
    let mut decoded_mem = size;
    for spec in tables::ALL {
        let path = format!("tables/{}.parquet", spec.name);
        if !verified.contains(path.as_str()) {
            return Err(CoreError::ArchiveCorrupt(format!("manifest omits {path}")));
        }
        let b = files
            .get(&path)
            .cloned()
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing {path}")))?;
        read_parquet(b, &spec, &path, mem_budget, &mut decoded_mem, &mut rows)?;
    }
    let pages = format!("tables/{}.parquet", tables::CHUNK_PAGES.name);
    if verified.contains(pages.as_str())
        && let Some(b) = files.get(&pages).cloned()
    {
        read_parquet(
            b,
            &tables::CHUNK_PAGES,
            &pages,
            mem_budget,
            &mut decoded_mem,
            &mut rows,
        )?;
    }
    let mut dataset = rows.finish()?;
    let mut assessment: Assessment = serde_json::from_slice(
        files
            .get("findings.json")
            .ok_or_else(|| CoreError::ArchiveCorrupt("missing findings.json".into()))?,
    )
    .map_err(|e| CoreError::ArchiveCorrupt(format!("findings.json: {e}")))?;
    // Made with older rules: judged again with the rules of this version,
    // keeping its thresholds.
    if assessment.rules_version < crate::rules::RULES_VERSION {
        // Before 3.1 every column of a sort order was a table key; only
        // the first is (the others are sorted within it).
        let mut seen_sort = false;
        dataset.meta.table_keys.retain(|k| {
            if k.source != crate::keys::KeySource::SortOrder {
                return true;
            }
            let first = !seen_sort;
            seen_sort = true;
            first
        });
        assessment = crate::rules::assess(&dataset, &assessment.config);
    }
    crate::scope::ensure_partitions(&dataset, &mut assessment);
    Ok(Archive {
        manifest,
        snapshot: Snapshot {
            dataset,
            assessment,
        },
        size,
    })
}

/// What a timeline or multi-table ranking needs of an archive, read without
/// decoding its tables: the manifest and the assessment (health, totals,
/// findings, absolute waste).
#[derive(Debug, Clone, Serialize)]
pub struct ArchivePeek {
    pub created_at_ms: i64,
    pub dataset_ids: Vec<String>,
    pub redaction: String,
    /// 0 when not `assessed`.
    pub health_score: u32,
    pub assessed: bool,
    /// Why there is no health score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unscored: Option<crate::rules::Unscored>,
    pub partial: bool,
    pub totals: crate::rules::Totals,
    /// The findings' rules and severities, most important first.
    pub findings: Vec<(crate::rules::RuleId, crate::rules::Severity)>,
    pub size: u64,
    /// Scrubbed (or redacted) dataset location, when recorded in the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    /// Dataset format, when recorded in the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<crate::model::Format>,
    /// Reclaimable bytes (orphans + historical-only + dead columns).
    pub reclaimable_bytes: u64,
    /// Largest affected bytes of a layout or encoding finding (R1–R6).
    pub affected_bytes: u64,
    /// Surplus small files compaction would remove (from R4, if present).
    pub surplus_files: u64,
    /// Highest severity among findings, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_severity: Option<crate::rules::Severity>,
    /// Most important finding's rule and title, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_title: Option<String>,
    /// Writers and partitions of the live data (archives written by 6.0+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<crate::attribution::LayoutSummary>,
}

/// The manifest and assessment of the archive at `path` (checksums
/// verified), read directly from the ZIP tail without loading the whole file
/// or decoding Parquet tables: fast enough for a folder of hundreds of
/// snapshots.
pub fn peek(path: &Path) -> Result<ArchivePeek> {
    use std::io::Read;
    const MAX_MANIFEST_BYTES: u64 = 1 << 20;
    const MAX_FINDINGS_BYTES: u64 = 64 << 20;

    let key = path.display().to_string();
    let file = std::fs::File::open(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => CoreError::not_found(&key),
        std::io::ErrorKind::PermissionDenied => CoreError::access_denied(&key),
        _ => CoreError::io(&key, e),
    })?;
    let size = file.metadata().map_err(|e| CoreError::io(&key, e))?.len();
    let mut zip =
        zip::ZipArchive::new(file).map_err(|e| CoreError::ArchiveCorrupt(e.to_string()))?;
    let mut read_entry = |name: &str, cap: u64| -> Result<Vec<u8>> {
        let f = zip
            .by_name(name)
            .map_err(|_| CoreError::ArchiveCorrupt(format!("missing {name}")))?;
        if f.compression() != CompressionMethod::Stored {
            return Err(CoreError::ArchiveCorrupt(format!("{name} is not STORED")));
        }
        if f.size() > cap {
            return Err(CoreError::ArchiveCorrupt(format!(
                "{name} exceeds size limit ({cap} bytes)"
            )));
        }
        let mut out = Vec::with_capacity((f.size().min(cap)) as usize);
        f.take(cap + 1)
            .read_to_end(&mut out)
            .map_err(|e| CoreError::ArchiveCorrupt(format!("{name}: {e}")))?;
        if out.len() as u64 > cap {
            return Err(CoreError::ArchiveCorrupt(format!(
                "{name} exceeds size limit ({cap} bytes)"
            )));
        }
        Ok(out)
    };
    let manifest: ArchiveManifest =
        serde_json::from_slice(&read_entry("manifest.json", MAX_MANIFEST_BYTES)?)
            .map_err(|e| CoreError::ArchiveCorrupt(format!("manifest.json: {e}")))?;
    if manifest.schema != ARCHIVE_SCHEMA {
        return Err(CoreError::ArchiveCorrupt(format!(
            "unsupported schema {}",
            manifest.schema
        )));
    }
    let findings = read_entry("findings.json", MAX_FINDINGS_BYTES)?;
    let entry = manifest
        .entries
        .iter()
        .find(|e| e.path == "findings.json")
        .ok_or_else(|| CoreError::ArchiveCorrupt("manifest omits findings.json".into()))?;
    if findings.len() as u64 != entry.size || sha256_hex(&findings) != entry.sha256 {
        return Err(CoreError::ArchiveCorrupt(
            "findings.json fails its checksum".into(),
        ));
    }
    let mut a: Assessment = serde_json::from_slice(&findings)
        .map_err(|e| CoreError::ArchiveCorrupt(format!("findings.json: {e}")))?;
    let mut location = manifest.location;
    let mut format = manifest.format;
    // Older rules: open it fully, so a timeline compares like with like.
    if a.rules_version < crate::rules::RULES_VERSION {
        let full = open(path, DEFAULT_MEM_BUDGET)?;
        location = location.or(Some(full.snapshot.dataset.meta.location));
        format = format.or(Some(full.snapshot.dataset.meta.format));
        a = full.snapshot.assessment;
    }
    let mut p = peek_from(
        manifest.created_at_ms,
        manifest.dataset_ids,
        manifest.redaction,
        location,
        format,
        &a,
        size,
    );
    p.summary = manifest.summary;
    Ok(p)
}

fn peek_from(
    created_at_ms: i64,
    dataset_ids: Vec<String>,
    redaction: String,
    location: Option<String>,
    format: Option<crate::model::Format>,
    a: &Assessment,
    size: u64,
) -> ArchivePeek {
    let reclaimable_bytes = a
        .totals
        .orphan_bytes
        .saturating_add(a.totals.historical_bytes)
        .saturating_add(a.totals.dead_column_bytes);
    // Layout and encoding findings (what queries pay); storage findings
    // (dead columns, history, orphans) are the reclaimable bytes already.
    let affected_bytes = a
        .findings
        .iter()
        .filter(|f| {
            !matches!(
                f.rule,
                crate::rules::RuleId::R7 | crate::rules::RuleId::R8 | crate::rules::RuleId::R9
            )
        })
        .map(|f| f.affected_bytes)
        .max()
        .unwrap_or(0);
    let surplus_files = a
        .findings
        .iter()
        .find(|f| f.rule == crate::rules::RuleId::R4)
        .and_then(|f| f.detail.get("surplus").and_then(|v| v.as_u64()))
        .unwrap_or(0);
    let max_severity = a.findings.iter().map(|f| f.severity).max();
    let top_title = a.findings.first().map(|f| f.title.clone());
    ArchivePeek {
        created_at_ms,
        dataset_ids,
        redaction,
        health_score: a.health_score,
        assessed: a.assessed,
        unscored: a.unscored,
        partial: a.partial,
        totals: a.totals.clone(),
        findings: a.findings.iter().map(|f| (f.rule, f.severity)).collect(),
        size,
        location,
        format,
        reclaimable_bytes,
        affected_bytes,
        surplus_files,
        max_severity,
        top_title,
        summary: None,
    }
}

/// How [`rank_dir`] orders datasets in a history folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RankSort {
    /// Most waste first: reclaimable bytes plus the largest layout or
    /// encoding finding's bytes (severity breaks ties).
    #[default]
    Waste,
    /// Lowest health score first.
    Health,
}

impl std::str::FromStr for RankSort {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            // `reclaimable` and `files` (3.1) rank by waste, which holds both.
            "waste" | "reclaimable" | "files" => Ok(Self::Waste),
            "health" => Ok(Self::Health),
            _ => Err(CoreError::InvalidArgument(format!(
                "unknown sort `{s}` (use: waste, health)"
            ))),
        }
    }
}

/// One dataset's latest snapshot in a history directory, ranked for triage.
#[derive(Debug, Clone, Serialize)]
pub struct RankedDataset {
    pub dataset_id: String,
    /// Display name: scrubbed location when recorded, else filename stem.
    pub label: String,
    pub path: String,
    pub snapshots: usize,
    #[serde(flatten)]
    pub peek: ArchivePeek,
}

/// Inspect every `.corecut` archive in `dir` via [`peek`], keep the newest
/// snapshot of each dataset, and rank them by `sort` (most urgent first).
pub fn rank_dir(dir: &Path, sort: RankSort) -> Result<Vec<RankedDataset>> {
    rank_dir_where(dir, sort, &|_| true)
}

/// [`rank_dir`] of the files `allow` accepts, asked before one is opened.
pub fn rank_dir_where(
    dir: &Path,
    sort: RankSort,
    allow: &dyn Fn(&Path) -> bool,
) -> Result<Vec<RankedDataset>> {
    let rd = std::fs::read_dir(dir).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => CoreError::not_found(&dir.display().to_string()),
        std::io::ErrorKind::PermissionDenied => {
            CoreError::access_denied(&dir.display().to_string())
        }
        _ => CoreError::io(&dir.display().to_string(), e),
    })?;
    let mut latest: BTreeMap<String, (std::path::PathBuf, ArchivePeek, usize)> = BTreeMap::new();
    for entry in rd.flatten() {
        let p = entry.path();
        if !p.is_file()
            || !p
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("corecut"))
            || !allow(&p)
        {
            continue;
        }
        let Ok(pk) = peek(&p) else { continue };
        let id = pk
            .dataset_ids
            .first()
            .cloned()
            .unwrap_or_else(|| p.display().to_string());
        latest
            .entry(id)
            .and_modify(|(cur_p, cur_pk, count)| {
                *count += 1;
                if pk.created_at_ms > cur_pk.created_at_ms
                    || (pk.created_at_ms == cur_pk.created_at_ms && p > *cur_p)
                {
                    *cur_p = p.clone();
                    *cur_pk = pk.clone();
                }
            })
            .or_insert((p, pk, 1));
    }
    let mut rows: Vec<RankedDataset> = latest
        .into_iter()
        .map(|(dataset_id, (p, pk, snapshots))| {
            let label = pk.location.clone().unwrap_or_else(|| {
                p.file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or(&dataset_id)
                    .to_string()
            });
            RankedDataset {
                dataset_id,
                label,
                path: p.display().to_string(),
                snapshots,
                peek: pk,
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        let waste = |r: &RankedDataset| {
            r.peek
                .reclaimable_bytes
                .saturating_add(r.peek.affected_bytes)
        };
        let ord = match sort {
            RankSort::Waste => waste(b)
                .cmp(&waste(a))
                .then_with(|| b.peek.max_severity.cmp(&a.peek.max_severity))
                .then_with(|| b.peek.surplus_files.cmp(&a.peek.surplus_files)),
            RankSort::Health => a
                .peek
                .health_score
                .cmp(&b.peek.health_score)
                .then_with(|| waste(b).cmp(&waste(a))),
        };
        ord.then_with(|| a.label.cmp(&b.label))
    });
    Ok(rows)
}

/// Open an archive file read-only. Takes no lock: any number of processes may
/// open the same archive concurrently.
pub fn open(path: &Path, mem_budget: u64) -> Result<Archive> {
    let key = path.display().to_string();
    let meta = std::fs::metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => CoreError::not_found(&key),
        std::io::ErrorKind::PermissionDenied => CoreError::access_denied(&key),
        _ => CoreError::io(&key, e),
    })?;
    // Decoded tables are typically 2-4x the archive size.
    let needed = meta.len().saturating_mul(4);
    if needed > mem_budget {
        return Err(CoreError::ArchiveTooLarge {
            needed,
            budget: mem_budget,
        });
    }
    let bytes = std::fs::read(path).map_err(|e| CoreError::io(&key, e))?;
    read_with_budget(Bytes::from(bytes), mem_budget)
}

#[cfg(test)]
mod history_names {
    #[test]
    fn scans_in_the_same_second_and_namesakes_are_all_kept() {
        let d = tempfile::tempdir().unwrap();
        let at = 1_765_000_000_123;
        let a =
            super::keep_in_history(d.path(), "s3://b/prod/events", "aaaa1111", at, b"1").unwrap();
        let b =
            super::keep_in_history(d.path(), "s3://b/prod/events", "aaaa1111", at, b"2").unwrap();
        let c = super::keep_in_history(d.path(), "s3://b/staging/events", "bbbb2222", at, b"3")
            .unwrap();
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 3);
        let name = a.file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            name.starts_with("events-") && name.ends_with("-aaaa1111.corecut"),
            "{name}"
        );
    }
}

#[cfg(test)]
mod sliced {
    use super::*;

    /// Written a row group at a time, the chunks table is the same file as
    /// written from one batch of every row.
    #[test]
    fn row_group_slices_write_the_same_bytes() {
        let bytes = std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/archive_v1/mixed.corecut"),
        )
        .unwrap();
        let ds = read(Bytes::from(bytes)).unwrap().snapshot.dataset;
        let ranks = crate::rules::chunk_ranks(&ds);
        for group in [1, 7, 1024] {
            let props = || {
                WriterProperties::builder()
                    .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
                    .set_statistics_enabled(EnabledStatistics::Chunk)
                    .set_max_row_group_row_count(Some(group))
                    .build()
            };
            let whole = tables::table_batch(&ds, &tables::CHUNKS, Some(&ranks)).unwrap();
            let mut one = Vec::new();
            let mut w = ArrowWriter::try_new(&mut one, whole.schema(), Some(props())).unwrap();
            w.write(&whole).unwrap();
            w.close().unwrap();
            let sliced = write_sliced(props(), &tables::CHUNKS, ds.chunks.len(), |r| {
                tables::chunk_slice(&ds, r, &ranks)
            })
            .unwrap();
            assert!(one == sliced, "row groups of {group}");
        }
        assert!(chunks_parquet_bytes(&ds, &ranks).is_ok());
    }
}
