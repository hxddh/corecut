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

use arrow_array::RecordBatch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zip::CompressionMethod;
use zip::write::SimpleFileOptions;

use crate::error::{CoreError, Result};
use crate::model::Dataset;
use crate::rules::{Assessment, EvidenceQuery};

pub mod tables;

pub const ARCHIVE_SCHEMA: &str = "corecut.archive/v1";
pub const ALIGNMENT: u16 = 64;
/// Default memory budget for opening an archive (2 GiB).
pub const DEFAULT_MEM_BUDGET: u64 = 2 << 30;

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

/// An opened archive.
#[derive(Debug, Clone)]
pub struct Archive {
    pub manifest: ArchiveManifest,
    pub snapshot: Snapshot,
    /// Decoded tables by name, ready for the SQL sandbox.
    pub tables: BTreeMap<String, RecordBatch>,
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

/// Encode a batch as a ZSTD(3) Parquet file.
pub fn parquet_bytes(batch: &RecordBatch) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| CoreError::Io(e.to_string()))?,
        ))
        .set_created_by("corecut".into())
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| CoreError::Io(e.to_string()))?;
    w.write(batch).map_err(|e| CoreError::Io(e.to_string()))?;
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
        c.min_rank = lo;
        c.max_rank = hi;
    }
}

/// Serialize a snapshot. `salt_fingerprint` is set for redacted snapshots.
pub fn write(snapshot: &Snapshot, salt_fingerprint: Option<String>) -> Result<Vec<u8>> {
    let mut ds = snapshot.dataset.clone();
    fill_ranks(&mut ds);
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    for (spec, batch) in tables::dataset_batches(&ds)? {
        entries.push((
            format!("tables/{}.parquet", spec.name),
            parquet_bytes(&batch)?,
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

fn read_parquet(bytes: Bytes, name: &str, budget: u64, used: &mut u64) -> Result<RecordBatch> {
    let corrupt = |e: &dyn std::fmt::Display| CoreError::ArchiveCorrupt(format!("{name}: {e}"));
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|e| corrupt(&e))?;
    let schema = builder.schema().clone();
    let reader = builder.build().map_err(|e| corrupt(&e))?;
    let mut batches = Vec::new();
    for b in reader {
        let batch = b.map_err(|e| corrupt(&e))?;
        *used = used.saturating_add(batch.get_array_memory_size() as u64);
        if *used > budget {
            return Err(CoreError::ArchiveTooLarge {
                needed: *used,
                budget,
            });
        }
        batches.push(batch);
    }
    arrow_select::concat::concat_batches(&schema, &batches).map_err(|e| corrupt(&e))
}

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
    let mut tables_map = BTreeMap::new();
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
        tables_map.insert(
            spec.name.to_string(),
            read_parquet(b, &path, mem_budget, &mut decoded_mem)?,
        );
    }
    let mut dataset = tables::dataset_from_batches(|n| tables_map.get(n).cloned())?;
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
        tables: tables_map,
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
    pub health_score: u32,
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
