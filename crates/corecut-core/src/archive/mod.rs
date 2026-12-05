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
/// `<name>-<YYYYmmdd-HHMMSS>.corecut`, the name from the last part of
/// `source` (scrubbed) and the time from `created_at_ms` (UTC). Returns
/// the file written. The app's History page and `--keep-history` share it.
pub fn keep_in_history(
    dir: &Path,
    source: &str,
    created_at_ms: i64,
    bytes: &[u8],
) -> Result<std::path::PathBuf> {
    let name: String = crate::redact::scrub(source)
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .filter(|n| !n.is_empty())
        .unwrap_or("dataset")
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let stamp = chrono::DateTime::from_timestamp_millis(created_at_ms)
        .map(|d| d.format("%Y%m%d-%H%M%S").to_string())
        .unwrap_or_default();
    std::fs::create_dir_all(dir).map_err(|e| CoreError::io(&dir.display().to_string(), e))?;
    let path = dir.join(format!("{name}-{stamp}.corecut"));
    write_file(&path, bytes)?;
    Ok(path)
}

pub fn write_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let tmp = dir.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("archive"),
        std::process::id()
    ));
    std::fs::write(&tmp, bytes).map_err(|e| CoreError::io(&tmp.display().to_string(), e))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        CoreError::io(&path.display().to_string(), e)
    })
}

fn read_parquet(bytes: Bytes, name: &str) -> Result<RecordBatch> {
    let corrupt = |e: &dyn std::fmt::Display| CoreError::ArchiveCorrupt(format!("{name}: {e}"));
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|e| corrupt(&e))?;
    let schema = builder.schema().clone();
    let reader = builder.build().map_err(|e| corrupt(&e))?;
    let batches = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| corrupt(&e))?;
    arrow_select::concat::concat_batches(&schema, &batches).map_err(|e| corrupt(&e))
}

/// Parse archive bytes, verifying every entry against the manifest.
pub fn read(bytes: Bytes) -> Result<Archive> {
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
        let start = f
            .data_start()
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("{name}: unknown data offset")))?
            as usize;
        let len = f.size() as usize;
        // STORED entries are sliced out of the buffer without copying.
        let slice = bytes
            .get(start..start + len)
            .map(|_| bytes.slice(start..start + len))
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("{name} out of bounds")))?;
        files.insert(name, slice);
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
    }
    let mut tables_map = BTreeMap::new();
    for spec in tables::ALL {
        let path = format!("tables/{}.parquet", spec.name);
        let b = files
            .get(&path)
            .cloned()
            .ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing {path}")))?;
        tables_map.insert(spec.name.to_string(), read_parquet(b, &path)?);
    }
    let dataset = tables::dataset_from_batches(|n| tables_map.get(n).cloned())?;
    let mut assessment: Assessment = serde_json::from_slice(
        files
            .get("findings.json")
            .ok_or_else(|| CoreError::ArchiveCorrupt("missing findings.json".into()))?,
    )
    .map_err(|e| CoreError::ArchiveCorrupt(format!("findings.json: {e}")))?;
    // Made with older rules: judged again with the rules of this version,
    // keeping its thresholds.
    if assessment.rules_version < crate::rules::RULES_VERSION {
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

/// What a timeline needs of an archive, read without decoding its tables:
/// the manifest and the assessment (health, totals, findings).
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
}

/// The manifest and assessment of the archive at `path` (checksums
/// verified), without its tables: fast enough for a folder of snapshots.
pub fn peek(path: &Path) -> Result<ArchivePeek> {
    let key = path.display().to_string();
    let bytes = std::fs::read(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => CoreError::not_found(&key),
        std::io::ErrorKind::PermissionDenied => CoreError::access_denied(&key),
        _ => CoreError::io(&key, e),
    })?;
    let size = bytes.len() as u64;
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes))
        .map_err(|e| CoreError::ArchiveCorrupt(e.to_string()))?;
    let mut entry = |name: &str| -> Result<Vec<u8>> {
        let mut f = zip
            .by_name(name)
            .map_err(|_| CoreError::ArchiveCorrupt(format!("missing {name}")))?;
        let mut out = Vec::with_capacity(f.size() as usize);
        std::io::Read::read_to_end(&mut f, &mut out)
            .map_err(|e| CoreError::ArchiveCorrupt(format!("{name}: {e}")))?;
        Ok(out)
    };
    let manifest: ArchiveManifest = serde_json::from_slice(&entry("manifest.json")?)
        .map_err(|e| CoreError::ArchiveCorrupt(format!("manifest.json: {e}")))?;
    if manifest.schema != ARCHIVE_SCHEMA {
        return Err(CoreError::ArchiveCorrupt(format!(
            "unsupported schema {}",
            manifest.schema
        )));
    }
    let findings = entry("findings.json")?;
    if let Some(e) = manifest.entries.iter().find(|e| e.path == "findings.json")
        && (findings.len() as u64 != e.size || sha256_hex(&findings) != e.sha256)
    {
        return Err(CoreError::ArchiveCorrupt(
            "findings.json fails its checksum".into(),
        ));
    }
    let mut a: Assessment = serde_json::from_slice(&findings)
        .map_err(|e| CoreError::ArchiveCorrupt(format!("findings.json: {e}")))?;
    // Older rules: open it fully, so a timeline compares like with like.
    if a.rules_version < crate::rules::RULES_VERSION {
        a = open(path, DEFAULT_MEM_BUDGET)?.snapshot.assessment;
    }
    Ok(ArchivePeek {
        created_at_ms: manifest.created_at_ms,
        dataset_ids: manifest.dataset_ids,
        redaction: manifest.redaction,
        health_score: a.health_score,
        totals: a.totals,
        findings: a.findings.iter().map(|f| (f.rule, f.severity)).collect(),
        size,
    })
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
    read(Bytes::from(bytes))
}
