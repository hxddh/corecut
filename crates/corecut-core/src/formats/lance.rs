//! Lance table and file probing (spec §3.3.3, §3.3.4).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;
use corecut_proto::field_ids;
use corecut_proto::file::{FileDescriptor, Metadata as V1Metadata, field_type};
use corecut_proto::file2::ColumnMetadata;
use corecut_proto::table::{DataFile, IndexSection, Manifest};
use prost::Message;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use super::field_row;
use crate::error::{CoreError, Result, warn};
use crate::keycodec::KeyKind;
use crate::model::{
    ChunkRow, EncList, Encryption, FileKind, FileRow, FragmentRow, OptU64, ProbeStatus,
    Reachability, SnapshotRow, TableIndexRow,
};
use crate::probe::ListEntry;
use crate::probe::tail::{FetchOpts, Tail, fetch_tail};
use crate::redact::scrub;
use crate::scan::{Builder, Classifier, DryRunEstimate, Listed, ScanCtx};
use std::sync::Arc;

pub const MAGIC: &[u8; 4] = b"LANC";
pub const V1_FOOTER: u64 = 16;
pub const V2_FOOTER: u64 = 40;
pub const MANIFEST_TRAILER: u64 = 16;

// ---------------------------------------------------------------------------
// Feature flags
// ---------------------------------------------------------------------------

/// What an understood or unknown feature bit does to the analysis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlagEffect {
    Supported,
    /// Orphan files (R9) cannot be judged.
    FuseOrphans,
    /// Neither retention (R8) nor orphans (R9) can be judged.
    FuseRetention,
}

/// Effect of one bit (index 0..64), per the table in spec §3.3.4.
pub fn flag_effect(bit: u32) -> (FlagEffect, &'static str) {
    use FlagEffect::*;
    match bit {
        0 => (Supported, "deletion files"),
        1 => (Supported, "stable row ids"),
        2 => (Supported, "v2 format (deprecated)"),
        3 => (Supported, "table config"),
        4 => (Supported, "base paths"),
        5 => (Supported, "no transaction file"),
        6 => (FuseRetention, "data overlay files"),
        7 => (Supported, "covered index metadata"),
        8 => (Supported, "mixed data file versions"),
        9 => (FuseOrphans, "fragment reuse with stable row ids"),
        10 => (FuseOrphans, "fragment reuse index"),
        11 => (Supported, "spilled row lineage"),
        12 => (FuseRetention, "fragment tree"),
        13 => (Supported, "independent covering fields"),
        14 => (FuseOrphans, "managed blobs"),
        15 => (Supported, "non-reusable field ids"),
        16 => (Supported, "zone write seeds"),
        17 => (Supported, "object metadata"),
        18 => (Supported, "row address indices"),
        19 => (Supported, "inline deletions"),
        20 => (FuseOrphans, "local fragment aliases"),
        21 => (Supported, "deletion file paths"),
        22 => (Supported, "btree key layout"),
        _ => (FuseRetention, "unknown feature"),
    }
}

/// Apply the feature-flag gate to the builder.
pub fn apply_feature_gate(b: &mut Builder, reader: u64, writer: u64) {
    let bits = reader | writer;
    let mut fuse_retention = Vec::new();
    let mut fuse_orphans = Vec::new();
    for bit in 0..64u32 {
        if bits & (1u64 << bit) == 0 {
            continue;
        }
        let (effect, name) = flag_effect(bit);
        match effect {
            FlagEffect::Supported => {}
            FlagEffect::FuseOrphans => fuse_orphans.push(format!("1<<{bit} ({name})")),
            FlagEffect::FuseRetention => {
                if bit >= 23 {
                    b.warn(
                        warn::LANCE_UNKNOWN_FEATURE,
                        format!("feature bit 1<<{bit} is not known to Corecut"),
                    );
                }
                fuse_retention.push(format!("1<<{bit} ({name})"));
            }
        }
    }
    if !fuse_retention.is_empty() {
        b.warn(
            warn::LANCE_FEATURE_FUSE,
            format!(
                "retention and orphan analysis disabled by {}",
                fuse_retention.join(", ")
            ),
        );
        b.disable_orphans(format!(
            "Lance features not traversed: {}",
            fuse_retention.join(", ")
        ));
        b.retention_fused = true;
    } else if !fuse_orphans.is_empty() {
        b.warn(
            warn::LANCE_FEATURE_FUSE,
            format!("orphan analysis disabled by {}", fuse_orphans.join(", ")),
        );
        b.disable_orphans(format!(
            "Lance features not traversed: {}",
            fuse_orphans.join(", ")
        ));
    }
}

// ---------------------------------------------------------------------------
// Data files
// ---------------------------------------------------------------------------

fn le_u64(b: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(b.get(at..at + 8)?.try_into().ok()?))
}
fn le_u32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}
fn le_u16(b: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(b.get(at..at + 2)?.try_into().ok()?))
}

/// `(major, minor)` from the last 8 bytes, checking the magic.
pub fn version(tail: &Tail, key: &str) -> Result<(u16, u16)> {
    let last = tail
        .last(8)
        .ok_or_else(|| CoreError::corrupt("lance", key, "file shorter than 8 bytes"))?;
    if &last[4..8] != MAGIC {
        return Err(CoreError::corrupt("lance", key, "missing LANC magic"));
    }
    Ok((le_u16(last, 0).unwrap_or(0), le_u16(last, 2).unwrap_or(0)))
}

/// Legacy (0.1 / 0.2) files use the 16-byte footer.
pub fn is_v1(v: (u16, u16)) -> bool {
    v.0 == 0 && v.1 < 3
}

/// Display form of a file version (`0.3` is reported as `2.0`).
pub fn version_label(v: (u16, u16)) -> String {
    match v {
        (0, 3) => "2.0".into(),
        (a, b) => format!("{a}.{b}"),
    }
}

/// Parsed v2 footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V2Footer {
    pub column_meta_start: u64,
    pub cmo_table_offset: u64,
    pub gbo_table_offset: u64,
    pub num_global_buffers: u32,
    pub num_columns: u32,
    pub major: u16,
    pub minor: u16,
}

pub fn parse_v2_footer(tail: &Tail, key: &str) -> Result<V2Footer> {
    let f = tail
        .last(V2_FOOTER)
        .ok_or_else(|| CoreError::corrupt("lance", key, "file shorter than the 40-byte footer"))?;
    let bad = || CoreError::corrupt("lance", key, "truncated footer");
    let footer = V2Footer {
        column_meta_start: le_u64(f, 0).ok_or_else(bad)?,
        cmo_table_offset: le_u64(f, 8).ok_or_else(bad)?,
        gbo_table_offset: le_u64(f, 16).ok_or_else(bad)?,
        num_global_buffers: le_u32(f, 24).ok_or_else(bad)?,
        num_columns: le_u32(f, 28).ok_or_else(bad)?,
        major: le_u16(f, 32).ok_or_else(bad)?,
        minor: le_u16(f, 34).ok_or_else(bad)?,
    };
    let body_end = tail.total_size - V2_FOOTER;
    if footer.column_meta_start > footer.cmo_table_offset
        || footer.cmo_table_offset > body_end
        || footer.gbo_table_offset > body_end
    {
        return Err(CoreError::corrupt(
            "lance",
            key,
            "footer offsets out of order",
        ));
    }
    Ok(footer)
}

/// `need` for data files: bytes from the end that cover the column metadata
/// (v2) or the page table and metadata block (v1).
pub fn data_file_need(tail: &Tail, key: &str) -> Result<u64> {
    let v = version(tail, key)?;
    if is_v1(v) {
        let f = tail.last(V1_FOOTER).ok_or_else(|| {
            CoreError::corrupt("lance", key, "file shorter than the 16-byte footer")
        })?;
        let meta_pos = le_u64(f, 0).unwrap_or(0);
        let body_end = tail.total_size.saturating_sub(V1_FOOTER);
        if meta_pos > body_end {
            return Err(CoreError::corrupt(
                "lance",
                key,
                "metadata position beyond end of file",
            ));
        }
        let meta_len = body_end - meta_pos;
        match tail.at(meta_pos, meta_len) {
            Some(bytes) => {
                let md =
                    V1Metadata::decode(bytes).map_err(|e| CoreError::corrupt("lance", key, e))?;
                Ok(tail.total_size - md.page_table_position.min(meta_pos))
            }
            None => Ok(tail.total_size - meta_pos),
        }
    } else {
        let footer = parse_v2_footer(tail, key)?;
        let base = tail.total_size.saturating_sub(footer.column_meta_start);
        // Global buffer 0 (the file descriptor: row count and schema) sits
        // just before the column metadata; pull it in when its offset is sane.
        Ok(match gb0(tail, &footer) {
            Some((pos, _)) => base.max(tail.total_size.saturating_sub(pos)),
            None => base,
        })
    }
}

/// Position and length of global buffer 0, if the offset table is in the tail
/// and the buffer lies inside the file body.
fn gb0(tail: &Tail, footer: &V2Footer) -> Option<(u64, u64)> {
    if footer.num_global_buffers == 0 {
        return None;
    }
    let gbo = tail.at(footer.gbo_table_offset, 16)?;
    let pos = le_u64(gbo, 0)?;
    let len = le_u64(gbo, 8)?;
    let body_end = tail.total_size.checked_sub(V2_FOOTER)?;
    (pos.checked_add(len)? <= body_end).then_some((pos, len))
}

/// `chunks.encodings` entries naming a Lance column's structural encoding
/// start with this (`layout:mini-block`, `layout:full-zip`, …).
pub const LAYOUT_PREFIX: &str = "layout:";

/// The structural layout of one page (file format 2.1+): which arm of its
/// `PageLayout` (2.3: of its `PlanarLayout`'s values) is set. `None` for 2.0
/// encodings or bytes that do not decode as one.
pub fn page_layout(encoding: &[u8]) -> Option<&'static str> {
    use corecut_proto::file2::{Any, Encoding, PageLayout, PlanarLayout};
    let direct = Encoding::decode(encoding).ok()?.direct?;
    let any = Any::decode(direct.encoding.as_slice()).ok()?;
    if any.type_url.ends_with(".PlanarLayout") {
        let v = PlanarLayout::decode(any.value.as_slice()).ok()?.values?;
        return if v.chunked.is_some() {
            Some("mini-block")
        } else if v.zipped.is_some() || v.indexed.is_some() {
            Some("full-zip")
        } else if v.constant.is_some() || v.none.is_some() {
            Some("constant")
        } else {
            None
        };
    }
    if !any.type_url.ends_with("PageLayout") {
        return None;
    }
    let l = PageLayout::decode(any.value.as_slice()).ok()?;
    if l.mini_block_layout.is_some() {
        Some("mini-block")
    } else if l.full_zip_layout.is_some() {
        Some("full-zip")
    } else if l.blob_layout.is_some() {
        Some("blob")
    } else if l.constant_layout.is_some() {
        Some("constant")
    } else {
        None
    }
}

/// A column's structural encoding: the layout of most of its page bytes
/// (constant pages count only when every page is one).
fn column_layout(cm: &ColumnMetadata) -> Option<String> {
    let mut bytes: BTreeMap<&'static str, u64> = BTreeMap::new();
    for p in &cm.pages {
        if let Some(l) = p.encoding.as_deref().and_then(page_layout) {
            let b = p
                .buffer_sizes
                .iter()
                .fold(0u64, |a, &x| a.saturating_add(x));
            *bytes.entry(l).or_default() += b.max(1);
        }
    }
    let data = bytes
        .iter()
        .filter(|(l, _)| **l != "constant")
        .max_by_key(|(l, b)| (**b, std::cmp::Reverse(**l)))
        .map(|(l, _)| *l);
    data.or_else(|| bytes.keys().next().copied())
        .map(str::to_string)
}

/// `2.1` as numbers; 0 for what is none.
pub(crate) fn file_version(v: &str) -> (u32, u32) {
    let mut it = v.split('.').map(|x| x.parse::<u32>().unwrap_or(0));
    (it.next().unwrap_or(0), it.next().unwrap_or(0))
}

/// A chunk's Lance structural encoding, if recorded.
pub fn chunk_layout(c: &ChunkRow) -> Option<&str> {
    c.encodings
        .iter()
        .find_map(|e| e.strip_prefix(LAYOUT_PREFIX))
}

/// Physical facts of one Lance data file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileStats {
    pub version: String,
    /// v2: bytes per column index.
    pub column_bytes: Vec<u64>,
    pub column_pages: Vec<u64>,
    /// v2.1+: the structural encoding of each column index (by the layout
    /// holding most of its page bytes); `None` for 2.0 (legacy) encodings.
    #[serde(default)]
    pub column_layouts: Vec<Option<String>>,
    /// v1: bytes per field id.
    pub field_bytes: BTreeMap<i32, u64>,
    pub rows: Option<u64>,
    /// Bytes from global buffer 0 (or the column metadata) to the end.
    pub meta_bytes: u64,
    pub descriptor_fields: Vec<(i32, String, i32)>,
}

/// Parse a data file tail that satisfies [`data_file_need`]. `fields` are the
/// field ids recorded in the manifest (needed for v1 page tables).
pub fn parse_data_file(tail: &Tail, key: &str, fields: &[i32]) -> Result<DataFileStats> {
    let v = version(tail, key)?;
    if is_v1(v) {
        return parse_v1(tail, key, fields, v);
    }
    let footer = parse_v2_footer(tail, key)?;
    let n = footer.num_columns as u64;
    let cmo = tail
        .at(footer.cmo_table_offset, n.saturating_mul(16))
        .ok_or_else(|| {
            CoreError::corrupt(
                "lance",
                key,
                "column metadata offset table outside the tail",
            )
        })?;
    let mut stats = DataFileStats {
        version: version_label(v),
        ..DataFileStats::default()
    };
    for i in 0..n as usize {
        let pos = le_u64(cmo, i * 16).unwrap_or(0);
        let len = le_u64(cmo, i * 16 + 8).unwrap_or(0);
        let bytes = tail.at(pos, len).ok_or_else(|| {
            CoreError::corrupt(
                "lance",
                key,
                format!("column {i} metadata outside the tail"),
            )
        })?;
        let cm = ColumnMetadata::decode(bytes).map_err(|e| CoreError::corrupt("lance", key, e))?;
        let page_bytes: u64 = cm
            .pages
            .iter()
            .flat_map(|p| p.buffer_sizes.iter())
            .fold(0u64, |acc, &x| acc.saturating_add(x));
        let col_bytes: u64 = cm
            .buffer_sizes
            .iter()
            .fold(0u64, |acc, &x| acc.saturating_add(x));
        stats
            .column_bytes
            .push(page_bytes.saturating_add(col_bytes));
        stats.column_pages.push(cm.pages.len() as u64);
        stats.column_layouts.push(column_layout(&cm));
    }
    let mut meta_start = footer.column_meta_start;
    if let Some((gb0_pos, gb0_len)) = gb0(tail, &footer)
        && let Some(bytes) = tail.at(gb0_pos, gb0_len)
        && let Ok(fd) = FileDescriptor::decode(bytes)
    {
        // Only a buffer that decodes moves the metadata start: a bogus
        // offset must not inflate the metadata bytes.
        meta_start = meta_start.min(gb0_pos);
        stats.rows = Some(fd.length);
        if let Some(schema) = fd.schema {
            stats.descriptor_fields = schema
                .fields
                .iter()
                .map(|f| (f.id, f.name.clone(), f.parent_id))
                .collect();
        }
    }
    stats.meta_bytes = tail.total_size.saturating_sub(meta_start);
    Ok(stats)
}

fn parse_v1(tail: &Tail, key: &str, fields: &[i32], v: (u16, u16)) -> Result<DataFileStats> {
    let f = tail
        .last(V1_FOOTER)
        .ok_or_else(|| CoreError::corrupt("lance", key, "file shorter than the 16-byte footer"))?;
    let meta_pos = le_u64(f, 0).unwrap_or(0);
    let body_end = tail.total_size.saturating_sub(V1_FOOTER);
    let meta_len = body_end.saturating_sub(meta_pos);
    let md = V1Metadata::decode(
        tail.at(meta_pos, meta_len)
            .ok_or_else(|| CoreError::corrupt("lance", key, "metadata outside the tail"))?,
    )
    .map_err(|e| CoreError::corrupt("lance", key, e))?;
    let num_batches = md.batch_offsets.len().saturating_sub(1) as u64;
    let rows = md.batch_offsets.last().map(|r| (*r).max(0) as u64);
    let mut stats = DataFileStats {
        version: version_label(v),
        rows,
        meta_bytes: tail
            .total_size
            .saturating_sub(md.page_table_position.min(meta_pos)),
        ..DataFileStats::default()
    };
    let ids: Vec<i32> = fields.iter().copied().filter(|f| *f >= 0).collect();
    let (Some(&min), Some(&max)) = (ids.iter().min(), ids.iter().max()) else {
        return Ok(stats);
    };
    let n_fields = (i64::from(max) - i64::from(min) + 1) as u64;
    let table_bytes = n_fields
        .checked_mul(num_batches)
        .and_then(|x| x.checked_mul(16))
        .ok_or_else(|| CoreError::corrupt("lance", key, "page table size overflow"))?;
    let table = tail
        .at(md.page_table_position, table_bytes)
        .ok_or_else(|| CoreError::corrupt("lance", key, "page table outside the tail"))?;
    for fi in 0..n_fields {
        let mut total = 0u64;
        for bi in 0..num_batches {
            let at = ((fi * num_batches + bi) * 16) as usize;
            total = total.saturating_add(le_u64(table, at + 8).unwrap_or(0));
        }
        let id = min + fi as i32;
        if ids.contains(&id) {
            stats.field_bytes.insert(id, total);
        }
    }
    Ok(stats)
}

// ---------------------------------------------------------------------------
// Manifests
// ---------------------------------------------------------------------------

/// `need` for manifest files: everything from `manifest_pos` to the end.
pub fn manifest_need(tail: &Tail, key: &str) -> Result<u64> {
    let t = tail
        .last(MANIFEST_TRAILER)
        .ok_or_else(|| CoreError::corrupt("lance", key, "manifest shorter than 16 bytes"))?;
    if &t[12..16] != MAGIC {
        return Err(CoreError::corrupt(
            "lance",
            key,
            "manifest missing LANC magic",
        ));
    }
    let pos = le_u64(t, 0).unwrap_or(u64::MAX);
    if pos >= tail.total_size {
        return Err(CoreError::corrupt(
            "lance",
            key,
            "manifest position beyond end of file",
        ));
    }
    Ok(tail.total_size - pos)
}

/// Decode the `u32`-length-prefixed message at absolute `pos`.
fn prefixed<M: Message + Default>(tail: &Tail, pos: u64, key: &str) -> Result<Option<M>> {
    let Some(lenb) = tail.at(pos, 4) else {
        return Ok(None);
    };
    let len = u64::from(u32::from_le_bytes(lenb.try_into().unwrap_or_default()));
    let Some(body) = tail.at(pos + 4, len) else {
        return Ok(None);
    };
    M::decode(body)
        .map(Some)
        .map_err(|e| CoreError::corrupt("lance", key, e))
}

/// Decode the manifest from a tail that satisfies [`manifest_need`].
pub fn parse_manifest(tail: &Tail, key: &str) -> Result<(Manifest, u64)> {
    let need = manifest_need(tail, key)?;
    let pos = tail.total_size - need;
    let m = prefixed::<Manifest>(tail, pos, key)?
        .ok_or_else(|| CoreError::corrupt("lance", key, "manifest outside the tail"))?;
    Ok((m, pos))
}

/// Naming of a manifest file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestName {
    Attached(u64),
    Detached(u64),
}

/// Parse a file name under `_versions/`. Version 2 names are 20 digits of
/// `u64::MAX - version`.
pub fn parse_manifest_name(name: &str) -> Option<ManifestName> {
    let stem = name.strip_suffix(".manifest")?;
    if let Some(d) = stem.strip_prefix('d') {
        return d.parse().ok().map(ManifestName::Detached);
    }
    let n: u64 = stem.parse().ok()?;
    if stem.len() == 20 {
        Some(ManifestName::Attached(u64::MAX - n))
    } else {
        Some(ManifestName::Attached(n))
    }
}

/// `google.protobuf.Any`, for the index type name.
#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
}

fn index_kind(details: Option<&[u8]>) -> String {
    details
        .and_then(|b| Any::decode(b).ok())
        .map(|a| {
            a.type_url
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

fn uuid_string(b: &[u8]) -> String {
    let h = hex::encode(b);
    if h.len() == 32 {
        format!(
            "{}-{}-{}-{}-{}",
            &h[0..8],
            &h[8..12],
            &h[12..16],
            &h[16..20],
            &h[20..32]
        )
    } else {
        h
    }
}

/// One loaded manifest version.
#[derive(Debug, Clone)]
struct Version {
    version: u64,
    detached: bool,
    key: String,
    manifest: Manifest,
    indices: Vec<corecut_proto::table::IndexMetadata>,
}

// ---------------------------------------------------------------------------
// Dataset scan
// ---------------------------------------------------------------------------

/// Paths referenced by one manifest, relative to the dataset root (or absolute
/// keys for base paths).
#[derive(Debug, Default)]
struct Refs {
    data: BTreeSet<String>,
    deletions: BTreeSet<String>,
    index_dirs: BTreeSet<String>,
    transactions: BTreeSet<String>,
}

impl Refs {
    fn extend(&mut self, other: Refs) {
        self.data.extend(other.data);
        self.deletions.extend(other.deletions);
        self.index_dirs.extend(other.index_dirs);
        self.transactions.extend(other.transactions);
    }
}

struct Resolver<'a> {
    ctx: &'a ScanCtx<'a>,
    /// Key of the directory the manifest's own files are relative to: the
    /// dataset root, or `tree/<branch>` below it.
    root: String,
    bases: HashMap<u32, (String, bool)>,
}

impl Resolver<'_> {
    fn new<'a>(ctx: &'a ScanCtx<'a>, m: &Manifest) -> Resolver<'a> {
        Self::at(ctx, ctx.root_key.clone(), m)
    }

    fn at<'a>(ctx: &'a ScanCtx<'a>, root: String, m: &Manifest) -> Resolver<'a> {
        Resolver {
            ctx,
            root,
            bases: m
                .base_paths
                .iter()
                .map(|b| (b.id, (b.path.clone(), b.is_dataset_root)))
                .collect(),
        }
    }

    fn key(&self, rel: &str) -> String {
        crate::location::join_key(&self.root, rel)
    }

    /// Full key of a data file, or `None` when it lives in another store.
    fn data_key(&self, df: &DataFile) -> Option<String> {
        match df.base_id.and_then(|id| self.bases.get(&id)) {
            None => Some(self.key(&format!("data/{}", df.path))),
            Some((base, is_root)) => {
                let base_key = self.ctx.resolve(base)?;
                let rel = if *is_root {
                    format!("data/{}", df.path)
                } else {
                    df.path.clone()
                };
                Some(crate::location::join_key(&base_key, &rel))
            }
        }
    }

    fn deletion_key(&self, frag_id: u64, d: &corecut_proto::table::DeletionFile) -> Option<String> {
        if d.inline.is_some() {
            return None;
        }
        let rel = match &d.path {
            Some(p) if p.starts_with("_deletions/") => p.clone(),
            Some(p) => format!("_deletions/{p}"),
            None => {
                let ext = if d.file_type == 1 { "bin" } else { "arrow" };
                format!("_deletions/{frag_id}-{}-{}.{ext}", d.read_version, d.id)
            }
        };
        match d.base_id.and_then(|id| self.bases.get(&id)) {
            None => Some(self.key(&rel)),
            Some((base, _)) => Some(crate::location::join_key(&self.ctx.resolve(base)?, &rel)),
        }
    }

    fn refs(&self, v: &Version) -> Refs {
        let mut r = Refs::default();
        for frag in &v.manifest.fragments {
            for df in &frag.files {
                if let Some(k) = self.data_key(df) {
                    r.data.insert(k);
                }
            }
            if let Some(k) = frag
                .deletion_file
                .as_ref()
                .and_then(|d| self.deletion_key(frag.id, d))
            {
                r.deletions.insert(k);
            }
        }
        for idx in &v.indices {
            if let Some(u) = &idx.uuid {
                let dir = format!("_indices/{}", uuid_string(&u.uuid));
                match idx.base_id.and_then(|id| self.bases.get(&id)) {
                    None => r.index_dirs.insert(self.key(&dir)),
                    Some((base, _)) => self
                        .ctx
                        .resolve(base)
                        .is_some_and(|b| r.index_dirs.insert(crate::location::join_key(&b, &dir))),
                };
            }
        }
        if !v.manifest.transaction_file.is_empty() {
            r.transactions
                .insert(self.key(&format!("_transactions/{}", v.manifest.transaction_file)));
        }
        r
    }
}

async fn load_version(ctx: &ScanCtx<'_>, e: &ListEntry, name: ManifestName) -> Result<Version> {
    let tail = fetch_tail(
        ctx.reader,
        &e.key,
        FetchOpts {
            known_size: Some(e.size),
            meta_hint: None,
            max_gaps: 1,
        },
        ctx.calib,
        ctx.cx,
        |t| manifest_need(t, &e.key),
    )
    .await?
    .ok_or_else(|| CoreError::corrupt("lance", &e.key, "empty manifest"))?;
    let (manifest, manifest_pos) = parse_manifest(&tail, &e.key)?;
    let mut indices = Vec::new();
    if let Some(pos) = manifest.index_section {
        let section = match prefixed::<IndexSection>(&tail, pos, &e.key)? {
            Some(s) => s,
            None => {
                let end = manifest_pos.max(pos + 4);
                let bytes = ctx
                    .reader
                    .get_range(&e.key, pos..end, tail.etag.as_deref(), ctx.cx)
                    .await?;
                let t = Tail {
                    bytes,
                    total_size: end,
                    etag: None,
                    gap_reads: 0,
                };
                prefixed::<IndexSection>(&t, pos, &e.key)?
                    .ok_or_else(|| CoreError::corrupt("lance", &e.key, "index section truncated"))?
            }
        };
        indices = section.indices;
    }
    let (version, detached) = match name {
        ManifestName::Attached(v) => (v, false),
        ManifestName::Detached(v) => (v, true),
    };
    Ok(Version {
        version,
        detached,
        key: e.key.clone(),
        manifest,
        indices,
    })
}

/// What the dataset's branches keep alive.
#[derive(Debug, Default)]
struct BranchPins {
    refs: Refs,
    /// Main versions branches were cut from, with the branches' names.
    versions: BTreeMap<u64, Vec<String>>,
    /// Why some branch could not be followed to every file it reads.
    unresolved: Option<String>,
}

/// A branch is a shallow clone under `tree/<branch>/`: its manifests name
/// the main dataset's files through a base path. Everything any branch
/// version references is kept.
async fn branch_pins(ctx: &ScanCtx<'_>) -> Result<BranchPins> {
    let mut out = BranchPins::default();
    let mut names: BTreeSet<String> = BTreeSet::new();
    let mut manifests: Vec<(ListEntry, ManifestName, String)> = Vec::new();
    for e in ctx.listing {
        let Some(rel) = ctx.rel(&e.key) else { continue };
        if let Some(file) = rel
            .strip_prefix("_refs/branches/")
            .and_then(|r| r.strip_suffix(".json"))
        {
            let name = percent_encoding::percent_decode_str(file)
                .decode_utf8_lossy()
                .into_owned();
            let parsed = match super::iceberg::read_whole(ctx, &e.key).await {
                Ok(raw) => serde_json::from_slice::<serde_json::Value>(&raw).ok(),
                Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
                Err(_) => None,
            };
            match parsed {
                Some(j) => {
                    if j.get("parentBranch").is_none_or(|p| p.is_null())
                        && let Some(v) = j.get("parentVersion").and_then(|v| v.as_u64())
                    {
                        out.versions.entry(v).or_default().push(name.clone());
                    }
                }
                None => out.unresolved = Some(format!("branch {name} could not be read")),
            }
            names.insert(name);
        } else if let Some((branch, file)) = rel
            .strip_prefix("tree/")
            .and_then(|r| r.rsplit_once("/_versions/"))
            && let Some(n) = parse_manifest_name(file)
        {
            manifests.push((e.clone(), n, branch.to_string()));
        }
    }
    for n in &names {
        if !manifests.iter().any(|(_, _, b)| b == n) {
            out.unresolved = Some(format!("branch {n} has no manifest under tree/"));
        }
    }
    let loaded = ctx
        .probe_all(manifests, |(e, n, _)| async move {
            load_version(ctx, &e, n).await
        })
        .await?;
    for ((_, _, branch), v) in loaded {
        let v = match v {
            Ok(v) => v,
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(_) => {
                out.unresolved = Some(format!("a manifest of branch {branch} is unreadable"));
                continue;
            }
        };
        let m = &v.manifest;
        let bits = m.reader_feature_flags | m.writer_feature_flags;
        // A base path outside the location: the dataset was copied, and
        // which files here the branch means is not known.
        let outside = m
            .base_paths
            .iter()
            .any(|b| ctx.resolve(&b.path).is_none_or(|k| ctx.rel(&k).is_none()));
        if outside
            || m.fragment_tree.is_some()
            || m.fragments.iter().any(|f| !f.overlays.is_empty())
            || (0..64).any(|i| bits & (1u64 << i) != 0 && flag_effect(i).0 != FlagEffect::Supported)
        {
            out.unresolved = Some(format!(
                "branch {branch} references files that could not be resolved"
            ));
        }
        out.refs
            .extend(Resolver::at(ctx, ctx.key(&format!("tree/{branch}")), m).refs(&v));
    }
    Ok(out)
}

/// The data file a blob sidecar (`data/<stem>/<id>.blob`, blob v2) belongs
/// to, relative to the dataset root.
fn sidecar_owner(rel: &str) -> Option<String> {
    let (dir, file) = rel.rsplit_once('/')?;
    (dir.starts_with("data/") && file.ends_with(".blob")).then(|| format!("{dir}.lance"))
}

/// Scan a Lance dataset directory.
pub async fn scan_dataset(ctx: &ScanCtx<'_>, b: &mut Builder) -> Result<()> {
    let mut candidates: Vec<(ListEntry, ManifestName)> = Vec::new();
    let mut naming = BTreeSet::new();
    for e in ctx.listing {
        let Some(rel) = ctx.rel(&e.key) else { continue };
        let Some(name) = rel.strip_prefix("_versions/") else {
            continue;
        };
        if name.contains('/') {
            continue;
        }
        if let Some(n) = parse_manifest_name(name) {
            naming.insert(if name.len() == "00000000000000000000.manifest".len() {
                "V2"
            } else {
                "V1"
            });
            candidates.push((e.clone(), n));
        }
    }
    let latest = candidates
        .iter()
        .filter_map(|(_, n)| match n {
            ManifestName::Attached(v) => Some(*v),
            ManifestName::Detached(_) => None,
        })
        .max()
        .ok_or_else(|| {
            CoreError::corrupt(
                "lance",
                &ctx.root_key,
                "no attached manifest under _versions/",
            )
        })?;
    b.metadata_resolution = Some(format!(
        "listed _versions/ ({} naming), latest version {latest}",
        naming.into_iter().collect::<Vec<_>>().join("+")
    ));
    b.current_snapshot_id = Some(latest as i64);

    if ctx.opts.dry_run {
        let latest_entry = candidates
            .iter()
            .find(|(_, n)| *n == ManifestName::Attached(latest))
            .map(|(e, _)| e.clone());
        let mut est = DryRunEstimate {
            objects_listed: ctx.listing.len() as u64,
            metadata_objects: candidates.len() as u64,
            ..DryRunEstimate::default()
        };
        if let Some(e) = latest_entry {
            let v = load_version(ctx, &e, ManifestName::Attached(latest)).await?;
            let files: u64 = v
                .manifest
                .fragments
                .iter()
                .map(|f| f.files.len() as u64)
                .sum();
            est.files_to_probe = files;
            est.estimated_requests = candidates.len() as u64 + files;
            est.estimated_wire_bytes = candidates
                .iter()
                .map(|(e, _)| e.size.min(ctx.calib.window()))
                .sum::<u64>()
                + v.manifest
                    .fragments
                    .iter()
                    .flat_map(|f| &f.files)
                    .map(|df| {
                        if df.file_metadata_size_bytes > 0 {
                            df.file_metadata_size_bytes
                        } else {
                            ctx.calib.window()
                        }
                    })
                    .sum::<u64>();
        }
        b.dry_run = Some(est);
        return Ok(());
    }
    let hint = ctx.key("_versions/latest_version_hint.json");
    if ctx.listed(&hint).is_some()
        && let Some(v) = serde_json::from_slice::<serde_json::Value>(
            &super::iceberg::read_whole(ctx, &hint).await?,
        )
        .ok()
        .and_then(|j| j.get("version")?.as_u64())
        && v > latest
    {
        b.newest_version_lost(&format!(
            "latest_version_hint.json names version {v}, whose manifest is gone"
        ));
    }

    // Every manifest is read: older versions keep their files alive.
    let loaded = ctx
        .probe_all(candidates.clone(), |(e, n)| async move {
            load_version(ctx, &e, n).await
        })
        .await?;
    let mut versions = Vec::new();
    let mut unreadable = 0usize;
    for ((e, _), r) in loaded {
        match r {
            Ok(v) => versions.push(v),
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(err) => {
                unreadable += 1;
                b.warn(
                    warn::FILE_PROBE_FAILED,
                    format!("manifest {} unreadable: {}", scrub(&e.key), err.code()),
                );
            }
        }
    }
    versions.sort_by_key(|v| (v.detached, v.version));
    let cur = versions
        .iter()
        .find(|v| !v.detached && v.version == latest)
        .cloned()
        .ok_or_else(|| CoreError::corrupt("lance", &ctx.root_key, "latest manifest unreadable"))?;
    if unreadable > 0 {
        b.partial = true;
        b.disable_orphans(format!("{unreadable} manifest(s) could not be read"));
    }
    let m = &cur.manifest;
    b.reader_feature_flags = Some(m.reader_feature_flags);
    b.writer_feature_flags = Some(m.writer_feature_flags);
    b.format_version = m
        .data_format
        .as_ref()
        .map(|d| d.version.clone())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "legacy".into());
    apply_feature_gate(b, m.reader_feature_flags, m.writer_feature_flags);
    if m.fragment_tree.is_some() || m.fragments.iter().any(|f| !f.overlays.is_empty()) {
        b.disable_orphans("manifest contains fragment trees or overlays");
        b.retention_fused = true;
    }

    // Tags pin versions: cleanup keeps them, so their files are reachable
    // from a ref (as Iceberg tags and branches are), not historical.
    let mut tags: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    for e in ctx.listing.iter() {
        let Some(name) = ctx
            .rel(&e.key)
            .and_then(|r| r.strip_prefix("_refs/tags/"))
            .and_then(|r| r.strip_suffix(".json"))
        else {
            continue;
        };
        let version = match super::iceberg::read_whole(ctx, &e.key).await {
            Ok(raw) => serde_json::from_slice::<serde_json::Value>(&raw)
                .ok()
                .and_then(|j| j.get("version").and_then(serde_json::Value::as_u64)),
            Err(CoreError::BudgetExceeded(m)) => return Err(CoreError::BudgetExceeded(m)),
            Err(_) => None,
        };
        match version {
            Some(v) => tags.entry(v).or_default().push(name.to_string()),
            None => b.disable_orphans(format!("tag {name} could not be read")),
        }
    }

    // Branches pin the main dataset's files the same way.
    let branches = branch_pins(ctx).await?;
    for (v, names) in &branches.versions {
        tags.entry(*v).or_default().extend(names.iter().cloned());
    }
    if let Some(why) = &branches.unresolved {
        // Neither orphans nor old versions' files can be called free.
        b.disable_orphans(why.clone());
        b.retention_fused = true;
    }

    // Snapshots
    for v in &versions {
        b.snapshots.push(SnapshotRow {
            snapshot_id: v.version as i64,
            parent_id: None,
            sequence_number: Some(v.version as i64),
            timestamp_ms: v
                .manifest
                .timestamp
                .as_ref()
                .map(|t| t.seconds * 1000 + i64::from(t.nanos) / 1_000_000),
            operation: v.detached.then(|| "detached".to_string()),
            is_current: !v.detached && v.version == latest,
            refs: v
                .manifest
                .branch
                .iter()
                .cloned()
                .chain(
                    (!v.detached)
                        .then(|| tags.get(&v.version).cloned())
                        .flatten()
                        .into_iter()
                        .flatten(),
                )
                .collect(),
        });
    }

    register_schema(b, m);
    let schema_ids: BTreeSet<i32> = m.fields.iter().map(|f| f.id).collect();

    // Reachability
    let resolver = Resolver::new(ctx, m);
    let mut cur_refs = resolver.refs(&cur);
    let mut hist = Refs::default();
    for v in versions
        .iter()
        .filter(|v| !(v.version == latest && !v.detached))
    {
        let r = Resolver::new(ctx, &v.manifest).refs(v);
        if !v.detached && tags.contains_key(&v.version) {
            cur_refs.extend(r);
        } else {
            hist.extend(r);
        }
    }
    cur_refs.extend(branches.refs);
    for bp in &m.base_paths {
        if ctx.resolve(&bp.path).is_none_or(|k| ctx.rel(&k).is_none()) {
            b.disable_orphans(format!(
                "base path {} is outside the scanned location",
                scrub(&bp.path)
            ));
        }
    }
    let class = |key: &str, cur: &BTreeSet<String>, hist: &BTreeSet<String>| {
        if cur.contains(key) {
            Reachability::Active
        } else if hist.contains(key) {
            Reachability::HistoricalOnly
        } else {
            Reachability::Unknown
        }
    };

    // Active data files of the current version, probed.
    // Ignore system indices (e.g. `__frag_reuse`, empty `fields`) when
    // checking user index coverage for R5, and merge delta index segments
    // sharing `(name, fields)` so `optimize_indices()` fragments aren't
    // reported as uncovered.
    let mut index_frags: Vec<(usize, RoaringBitmap)> = Vec::new();
    for (i, idx) in cur.indices.iter().enumerate() {
        if idx.fields.is_empty() || idx.name.starts_with("__") {
            continue;
        }
        let bm = RoaringBitmap::deserialize_from(&idx.fragment_bitmap[..]).unwrap_or_default();
        index_frags.push((i, bm));
    }
    let any_index = !index_frags.is_empty();
    // A delta segment covers only what it added: an index covers what its
    // segments do together.
    let mut covered: BTreeMap<(&str, &[i32]), RoaringBitmap> = BTreeMap::new();
    for (i, bm) in &index_frags {
        let idx = &cur.indices[*i];
        *covered.entry((&idx.name, &idx.fields)).or_default() |= bm;
    }
    let mut probes = Vec::new();
    for frag in &m.fragments {
        let in_index = covered
            .values()
            .all(|bm| u32::try_from(frag.id).is_ok_and(|id| bm.contains(id)));
        b.fragments.push(FragmentRow {
            fragment_id: frag.id,
            partition: None,
            row_count: frag.physical_rows,
            deleted_rows: frag
                .deletion_file
                .as_ref()
                .map(|d| d.num_deleted_rows)
                .unwrap_or(0),
            has_index_coverage: any_index.then_some(in_index),
        });
        for df in &frag.files {
            let key = resolver.data_key(df);
            let listed = key.as_deref().and_then(|k| ctx.listed(k));
            let id = b.add_file(FileRow {
                file_id: 0,
                fragment_id: Some(frag.id),
                path: scrub(key.as_deref().and_then(|k| ctx.rel(k)).unwrap_or(&df.path)),
                kind: FileKind::Data,
                reachability: Reachability::Active,
                size_bytes: if df.file_size_bytes > 0 {
                    df.file_size_bytes
                } else {
                    listed.map(|l| l.size).unwrap_or(0)
                },
                meta_bytes: (df.file_metadata_size_bytes > 0)
                    .then_some(df.file_metadata_size_bytes),
                row_count: Some(frag.physical_rows),
                mtime_ms: listed.and_then(|l| l.mtime_ms),
                writer: None,
                format_version: Some(
                    if df.file_major_version == 0 && df.file_minor_version == 0 {
                        "0.1".into()
                    } else {
                        version_label((df.file_major_version as u16, df.file_minor_version as u16))
                    },
                ),
                encryption: Encryption::None,
                tombstoned_bytes: 0,
                lineage_bytes: 0,
                probe: ProbeStatus::NotProbed,
            });
            match key {
                Some(k) => probes.push((id, k, df.clone(), listed.map(|l| l.size))),
                None => {
                    b.files[id as usize].probe =
                        ProbeStatus::Skipped("base path in another store".into());
                }
            }
        }
        if let Some(d) = &frag.deletion_file {
            // Inline deletions have no file.
            if let Some(k) = resolver.deletion_key(frag.id, d) {
                let listed = ctx.listed(&k);
                b.add_file(FileRow {
                    file_id: 0,
                    fragment_id: Some(frag.id),
                    path: scrub(ctx.rel(&k).unwrap_or(&k)),
                    kind: FileKind::LanceDeletion,
                    reachability: Reachability::Active,
                    size_bytes: listed.map(|l| l.size).unwrap_or(0),
                    meta_bytes: None,
                    row_count: Some(d.num_deleted_rows),
                    mtime_ms: listed.and_then(|l| l.mtime_ms),
                    writer: None,
                    format_version: None,
                    encryption: Encryption::None,
                    tombstoned_bytes: 0,
                    lineage_bytes: 0,
                    probe: ProbeStatus::NotProbed,
                });
            }
        }
    }

    let results = ctx
        .probe_all(probes, |(_, key, df, listed)| async move {
            let size = if df.file_size_bytes > 0 {
                Some(df.file_size_bytes)
            } else {
                listed
            };
            let hint = (df.file_metadata_size_bytes > 0).then_some(df.file_metadata_size_bytes);
            let fields = df.fields.clone();
            let tail = fetch_tail(
                ctx.reader,
                &key,
                FetchOpts {
                    known_size: size,
                    meta_hint: hint,
                    // v1: page table, then metadata. v2 with a short or
                    // missing hint: column metadata, then global buffer 0.
                    max_gaps: 2,
                },
                ctx.calib,
                ctx.cx,
                |t| data_file_need(t, &key),
            )
            .await?;
            let Some(tail) = tail else { return Ok(None) };
            if hint.is_some() {
                let c = if tail.gap_reads == 0 {
                    &ctx.cx.telemetry.lance_meta_hint_hits
                } else {
                    &ctx.cx.telemetry.lance_meta_hint_misses
                };
                ctx.cx.telemetry.add(c, 1);
            }
            let stats = parse_data_file(&tail, &key, &fields)?;
            Ok(Some((tail.total_size, stats)))
        })
        .await?;
    for ((id, _, df, _), r) in results {
        match r {
            Ok(None) => b.files[id as usize].probe = ProbeStatus::ZeroByte,
            Ok(Some((size, stats))) => add_data_file(b, id, size, &df, &stats, Some(&schema_ids)),
            Err(e) => b.record_failure(id, &e),
        }
    }

    // Indices: merge delta segments that share `(name, fields)`.
    struct MergedIndex {
        uuid: String,
        kind: String,
        bm: RoaringBitmap,
        size: u64,
    }
    let mut merged: BTreeMap<(String, Vec<i32>), MergedIndex> = BTreeMap::new();
    for (i, bm) in &index_frags {
        let idx = &cur.indices[*i];
        let uuid = idx
            .uuid
            .as_ref()
            .map(|u| uuid_string(&u.uuid))
            .unwrap_or_default();
        let size: u64 = if uuid.is_empty() {
            0
        } else {
            let dir = ctx.key(&format!("_indices/{uuid}"));
            ctx.listing
                .iter()
                .filter(|e| {
                    crate::location::strip_key_prefix(&e.key, &dir).is_some_and(|r| !r.is_empty())
                })
                .map(|e| e.size)
                .sum()
        };
        let key = (idx.name.clone(), idx.fields.clone());
        merged
            .entry(key)
            .and_modify(|acc| {
                acc.bm |= bm;
                acc.size = acc.size.saturating_add(size);
            })
            .or_insert_with(|| MergedIndex {
                uuid,
                kind: index_kind(idx.index_details.as_deref()),
                bm: bm.clone(),
                size,
            });
    }
    for (
        (name, fields),
        MergedIndex {
            uuid,
            kind,
            bm,
            size,
        },
    ) in merged
    {
        let covered_n = m
            .fragments
            .iter()
            .filter(|f| u32::try_from(f.id).is_ok_and(|id| bm.contains(id)))
            .count() as u64;
        let live = |f: &corecut_proto::table::DataFragment| {
            f.physical_rows
                .saturating_sub(f.deletion_file.as_ref().map_or(0, |d| d.num_deleted_rows))
        };
        let (mut rows_in, mut rows_out) = (0u64, 0u64);
        let mut outside: BTreeSet<u64> = BTreeSet::new();
        for f in &m.fragments {
            if u32::try_from(f.id).is_ok_and(|id| bm.contains(id)) {
                rows_in += live(f);
            } else {
                rows_out += live(f);
                outside.insert(f.id);
            }
        }
        let out_files: BTreeMap<u64, u64> = b
            .files
            .iter()
            .filter(|f| f.is_live_data() && f.fragment_id.is_some_and(|x| outside.contains(&x)))
            .map(|f| (f.file_id, f.size_bytes))
            .collect();
        let uncovered_bytes = if crate::sim::funnel::scalar_index_type(&kind).is_some() {
            out_files.values().sum()
        } else {
            b.chunks
                .iter()
                .filter(|c| out_files.contains_key(&c.file_id) && fields.contains(&c.field_id))
                .map(|c| c.compressed_bytes)
                .sum()
        };
        b.indices.push(TableIndexRow {
            index_id: uuid,
            name,
            kind,
            fields,
            covered_fragments: covered_n,
            uncovered_fragments: m.fragments.len() as u64 - covered_n,
            size_bytes: Some(size),
            covered_rows: Some(rows_in),
            uncovered_rows: Some(rows_out),
            uncovered_bytes: Some(uncovered_bytes),
        });
    }

    // Manifests, historical files and orphans from the listing.
    let referenced_manifests: BTreeSet<&str> = versions.iter().map(|v| v.key.as_str()).collect();
    let referenced_manifests: BTreeSet<String> = referenced_manifests
        .into_iter()
        .map(str::to_string)
        .collect();
    let known: BTreeSet<String> = b.files.iter().map(|f| f.path.clone()).collect();
    let fused = b.retention_fused;
    let cur_key = cur.key.clone();
    let root = ctx.root_key.clone();
    let fragment_of: HashMap<String, u64> = m
        .fragments
        .iter()
        .flat_map(|f| f.files.iter().map(move |df| (f.id, df)))
        .filter_map(|(id, df)| Some((resolver.data_key(df)?, id)))
        .collect();
    let tagged_keys: BTreeSet<String> = versions
        .iter()
        .filter(|v| !v.detached && tags.contains_key(&v.version))
        .map(|v| v.key.clone())
        .collect();
    b.add_listed(
        ctx,
        Classifier(Arc::new(move |e, rel| {
            let in_dir = |k: &str, set: &BTreeSet<String>| {
                set.iter()
                    .any(|d| crate::location::strip_key_prefix(k, d).is_some_and(|r| !r.is_empty()))
            };
            if known.contains(&scrub(rel)) {
                return Listed::Skip;
            }
            // Blob bytes live and die with the data file they belong to.
            if let Some(owner) = sidecar_owner(rel) {
                let owner = crate::location::join_key(&root, &owner);
                return match class(&owner, &cur_refs.data, &hist.data) {
                    Reachability::Unknown => Listed::Unreferenced(FileKind::Other),
                    Reachability::HistoricalOnly if fused => {
                        Listed::Fixed(FileKind::Other, Reachability::Unknown)
                    }
                    Reachability::Active => Listed::Sidecar(fragment_of.get(&owner).copied()),
                    r => Listed::Fixed(FileKind::Other, r),
                };
            }
            let top = rel.split('/').next().unwrap_or("");
            let (kind, reach) = match top {
                "_versions" => (
                    FileKind::Manifest,
                    if referenced_manifests.contains(e.key.as_str()) {
                        if e.key == cur_key || tagged_keys.contains(&e.key) {
                            Reachability::Active
                        } else {
                            Reachability::HistoricalOnly
                        }
                    } else if rel.ends_with(".json") {
                        Reachability::Active
                    } else {
                        Reachability::Unknown
                    },
                ),
                "data" => (FileKind::Data, class(&e.key, &cur_refs.data, &hist.data)),
                "_deletions" => (
                    FileKind::LanceDeletion,
                    class(&e.key, &cur_refs.deletions, &hist.deletions),
                ),
                "_indices" => (
                    FileKind::Index,
                    if in_dir(&e.key, &cur_refs.index_dirs) {
                        Reachability::Active
                    } else if in_dir(&e.key, &hist.index_dirs) {
                        Reachability::HistoricalOnly
                    } else {
                        Reachability::Unknown
                    },
                ),
                "_transactions" => (
                    FileKind::Metadata,
                    class(&e.key, &cur_refs.transactions, &hist.transactions),
                ),
                _ => (FileKind::Other, Reachability::Active),
            };
            match reach {
                Reachability::Unknown => Listed::Unreferenced(kind),
                Reachability::HistoricalOnly if fused => Listed::Fixed(kind, Reachability::Unknown),
                r => Listed::Fixed(kind, r),
            }
        })),
    );
    // Files of several format versions: compaction rewrites them to one.
    // Engines older than 2.3 do not read it, and it may still change.
    let versions: BTreeSet<String> = b
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .filter_map(|f| f.format_version.clone())
        .collect();
    if versions.len() > 1 {
        b.warn(
            warn::MIXED_FILE_VERSIONS,
            format!(
                "data files of {} Lance file format versions ({}): compaction rewrites them to one",
                versions.len(),
                versions.iter().cloned().collect::<Vec<_>>().join(", ")
            ),
        );
    }
    if let Some(v) = versions.iter().find(|v| file_version(v) >= (2, 3)) {
        b.warn(
            warn::NEWER_ENCODING,
            format!("data files use the Lance {v} file format: older readers cannot open them"),
        );
    }
    Ok(())
}

fn register_schema(b: &mut Builder, m: &Manifest) {
    let by_id: HashMap<i32, &corecut_proto::file::Field> =
        m.fields.iter().map(|f| (f.id, f)).collect();
    let path_of = |f: &corecut_proto::file::Field| {
        let mut parts = vec![f.name.clone()];
        let mut p = f.parent_id;
        let mut guard = 0;
        while p >= 0 && guard < 64 {
            match by_id.get(&p) {
                Some(pf) => {
                    parts.push(pf.name.clone());
                    p = pf.parent_id;
                }
                None => break,
            }
            guard += 1;
        }
        parts.reverse();
        parts.join(".")
    };
    // A leaf is a field nobody points at as parent (writers do not all set `type`).
    let parents: BTreeSet<i32> = m.fields.iter().map(|f| f.parent_id).collect();
    b.blob_fields = m
        .fields
        .iter()
        .filter(|f| {
            f.metadata
                .get("lance-encoding:blob")
                .is_some_and(|v| v.eq_ignore_ascii_case(b"true"))
        })
        .map(|f| f.id)
        .collect();
    for f in &m.fields {
        let leaf = f.r#type == field_type::LEAF || !parents.contains(&f.id);
        let kind = if leaf {
            lance_key_kind(&f.logical_type)
        } else {
            KeyKind::Unsupported
        };
        b.fields.register(
            Some(f.id),
            field_row(
                &f.name,
                &path_of(f),
                "lance",
                Some(f.logical_type.clone()),
                kind,
            ),
        );
    }
}

fn lance_key_kind(logical: &str) -> KeyKind {
    match logical {
        "bool" => KeyKind::Bool,
        "int8" | "int16" | "int32" | "int64" => KeyKind::Int,
        "uint8" | "uint16" | "uint32" | "uint64" => KeyKind::UInt,
        "halffloat" | "float" | "double" => KeyKind::Float,
        "string" | "large_string" | "binary" | "large_binary" => KeyKind::Bytes,
        l if l.starts_with("date") || l.starts_with("timestamp") || l.starts_with("time") => {
            KeyKind::Temporal
        }
        l if l.starts_with("decimal") => KeyKind::Decimal,
        _ => KeyKind::Unsupported,
    }
}

fn special_field(b: &mut Builder, id: i32) {
    if b.fields.get(id).is_some() {
        return;
    }
    let (name, lineage, tomb) = match id {
        field_ids::TOMBSTONE => ("<tombstoned>", false, true),
        field_ids::ROW_ID => ("_rowid", true, false),
        field_ids::ROW_CREATED_AT_VERSION => ("_row_created_at_version", true, false),
        field_ids::ROW_LAST_UPDATED_AT_VERSION => ("_row_last_updated_at_version", true, false),
        _ => ("<unknown>", false, false),
    };
    let mut row = field_row(name, name, "lance", None, KeyKind::Unsupported);
    row.is_system_lineage = lineage;
    row.is_tombstoned = tomb;
    b.fields.register(Some(id), row);
}

/// A field id still stored in a data file but absent from the current schema
/// (metadata-only `drop_columns`, or the old side of `alter_columns`).
fn dropped_field(b: &mut Builder, id: i32) {
    if b.fields.get(id).is_some() {
        return;
    }
    let name = format!("<dropped:{id}>");
    let mut row = field_row(&name, &name, "lance", None, KeyKind::Unsupported);
    row.is_tombstoned = true;
    b.fields.register(Some(id), row);
}

/// Fill rows for one probed data file. `schema` holds the field ids of the
/// current schema; `None` means unknown (single-file scans).
fn add_data_file(
    b: &mut Builder,
    file_id: u64,
    size: u64,
    df: &DataFile,
    stats: &DataFileStats,
    schema: Option<&BTreeSet<i32>>,
) {
    let mut tomb = 0u64;
    let mut lineage = 0u64;
    let mut chunks = Vec::new();
    let rows = b.files[file_id as usize].row_count.unwrap_or_default();
    let mut push = |field: i32, unit: u32, bytes: u64, b: &mut Builder| {
        if field == field_ids::TOMBSTONE {
            tomb += bytes;
        } else if field_ids::is_system_lineage(field) {
            lineage += bytes;
        } else if field >= 0 && schema.is_some_and(|s| !s.contains(&field)) {
            tomb += bytes;
            dropped_field(b, field);
        }
        if field < 0 {
            special_field(b, field);
        }
        chunks.push(ChunkRow {
            file_id,
            unit_ordinal: unit,
            field_id: field,
            row_count: rows,
            compressed_bytes: bytes,
            uncompressed_bytes: OptU64::NONE,
            unencoded_bytes: OptU64::NONE,
            codec: None,
            encodings: if b.blob_fields.contains(&field) {
                Some("blob".to_string())
            } else {
                stats.column_layouts.get(unit as usize).cloned().flatten()
            }
            .map(|l| EncList::new([format!("{LAYOUT_PREFIX}{l}")]))
            .unwrap_or_default(),
            data_page_plain_ratio: None,
            dict_present: false,
            null_count: OptU64::NONE,
            distinct_count: OptU64::NONE,
            min_sort_key: None,
            max_sort_key: None,
            min_display: None,
            max_display: None,
            has_bloom: false,
            has_page_index: false,
            min_rank: OptU64::NONE,
            max_rank: OptU64::NONE,
        });
    };
    if !stats.column_bytes.is_empty() {
        if df.column_indices.is_empty() {
            // Lance v2.0 files omit `column_indices`; columns are positional.
            for (col, field) in df.fields.iter().enumerate() {
                let bytes = stats.column_bytes.get(col).copied().unwrap_or(0);
                push(*field, col as u32, bytes, b);
            }
        } else {
            for (field, col) in df.fields.iter().zip(&df.column_indices) {
                if *col < 0 {
                    continue;
                }
                let bytes = stats.column_bytes.get(*col as usize).copied().unwrap_or(0);
                push(*field, *col as u32, bytes, b);
            }
        }
    } else {
        // Legacy v1 files: bytes per field id.
        for (i, (field, bytes)) in stats.field_bytes.iter().enumerate() {
            push(*field, i as u32, *bytes, b);
        }
    }
    b.chunks.extend(chunks);
    // Blobs lie outside the column's pages, which hold where they are. With
    // one blob column, what no page accounts for is its.
    let pages: u64 = stats.column_bytes.iter().sum();
    let outside = size.saturating_sub(pages.saturating_add(stats.meta_bytes));
    let mut blobs = df.fields.iter().filter(|f| b.blob_fields.contains(f));
    if let (Some(f), None) = (blobs.next().copied(), blobs.next())
        && !stats.column_bytes.is_empty()
    {
        b.fields.add_extra_bytes(f, outside);
    }
    let f = &mut b.files[file_id as usize];
    f.size_bytes = size;
    f.meta_bytes = Some(stats.meta_bytes);
    f.tombstoned_bytes = tomb;
    f.lineage_bytes = lineage;
    f.format_version = Some(stats.version.clone());
    f.probe = ProbeStatus::Ok;
}

/// Scan a single `.lance` file (no manifest): physical columns only.
pub async fn scan_single_file(ctx: &ScanCtx<'_>, b: &mut Builder, e: &ListEntry) -> Result<()> {
    b.disable_orphans_silently("single file");
    let key = e.key.clone();
    let id = b.add_file(FileRow {
        file_id: 0,
        fragment_id: Some(0),
        path: scrub(&key),
        kind: FileKind::Data,
        reachability: Reachability::Active,
        size_bytes: e.size,
        meta_bytes: None,
        row_count: None,
        mtime_ms: e.mtime_ms,
        writer: None,
        format_version: None,
        encryption: Encryption::None,
        tombstoned_bytes: 0,
        lineage_bytes: 0,
        probe: ProbeStatus::NotProbed,
    });
    if ctx.opts.dry_run {
        b.dry_run = Some(DryRunEstimate {
            objects_listed: 1,
            files_to_probe: 1,
            metadata_objects: 0,
            estimated_requests: 1,
            estimated_wire_bytes: ctx.calib.window(),
        });
        return Ok(());
    }
    let tail = fetch_tail(
        ctx.reader,
        &key,
        FetchOpts {
            known_size: (e.size > 0).then_some(e.size),
            meta_hint: None,
            max_gaps: 2,
        },
        ctx.calib,
        ctx.cx,
        |t| data_file_need(t, &key),
    )
    .await;
    let tail = match tail {
        Ok(Some(t)) => t,
        Ok(None) => {
            b.files[id as usize].probe = ProbeStatus::ZeroByte;
            return Ok(());
        }
        Err(e) => {
            b.record_failure(id, &e);
            return Ok(());
        }
    };
    let stats = parse_data_file(&tail, &key, &[])?;
    b.format_version = stats.version.clone();
    b.fragments.push(FragmentRow {
        fragment_id: 0,
        partition: None,
        row_count: stats.rows.unwrap_or(0),
        deleted_rows: 0,
        has_index_coverage: None,
    });
    b.files[id as usize].row_count = stats.rows;
    let ids = single_file_columns(&stats.descriptor_fields, stats.column_bytes.len());
    let df = DataFile {
        column_indices: (0..ids.len() as i32).collect(),
        fields: ids,
        ..DataFile::default()
    };
    for (fid, name, _) in &stats.descriptor_fields {
        b.fields.register(
            Some(*fid),
            field_row(name, name, "lance", None, KeyKind::Unsupported),
        );
    }
    add_data_file(b, id, tail.total_size, &df, &stats, None);
    Ok(())
}

/// Field id of each column of a file read without a manifest. Columns follow
/// the schema's fields in order: one per leaf (2.1 and later), or one per
/// field including structs (2.0). Without a descriptor, ids are the column
/// indices.
fn single_file_columns(fields: &[(i32, String, i32)], columns: usize) -> Vec<i32> {
    let parents: BTreeSet<i32> = fields.iter().map(|f| f.2).collect();
    let leaves: Vec<i32> = fields
        .iter()
        .filter(|f| !parents.contains(&f.0))
        .map(|f| f.0)
        .collect();
    let all: Vec<i32> = fields.iter().map(|f| f.0).collect();
    if leaves.len() == columns {
        leaves
    } else if all.len() == columns {
        all
    } else if fields.is_empty() {
        (0..columns as i32).collect()
    } else {
        // Unknown layout: map the leaves we can, in order.
        leaves.into_iter().take(columns).collect()
    }
}

/// Bytes helper for tests and the corpus generator.
pub fn frame_prefixed(msg: &impl Message) -> Bytes {
    let body = msg.encode_to_vec();
    let mut out = Vec::with_capacity(body.len() + 4);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole(bytes: Vec<u8>) -> Tail {
        Tail {
            total_size: bytes.len() as u64,
            bytes: Bytes::from(bytes),
            etag: None,
            gap_reads: 0,
        }
    }

    #[test]
    fn structural_encodings_of_2_1_columns() {
        use corecut_testkit::lance_gen::{page_layout_encoding, v2_file_with_layouts};
        assert_eq!(page_layout(&page_layout_encoding(1)), Some("mini-block"));
        assert_eq!(page_layout(&page_layout_encoding(2)), Some("constant"));
        assert_eq!(page_layout(&page_layout_encoding(3)), Some("full-zip"));
        assert_eq!(page_layout(&page_layout_encoding(4)), Some("blob"));
        // 2.0 encodings and garbage are not layouts.
        assert_eq!(page_layout(&[0x12, 0x02, 0x08, 0x01]), None);
        assert_eq!(page_layout(&[0xff]), None);
        let f = v2_file_with_layouts(
            &[vec![10, 10], vec![50], vec![5]],
            100,
            &[(0, "a"), (1, "b"), (2, "c")],
            (2, 1),
            &[1, 3, 2],
        );
        let st = parse_data_file(&whole(f.bytes), "k", &[]).unwrap();
        assert_eq!(
            st.column_layouts,
            vec![
                Some("mini-block".to_string()),
                Some("full-zip".to_string()),
                Some("constant".to_string())
            ]
        );
    }

    #[test]
    fn global_buffer_zero_is_needed_and_validated() {
        let f = corecut_testkit::lance_gen::v2_file(
            &[vec![100], vec![50]],
            10,
            &[(0, "a"), (1, "b")],
            (2, 0),
        );
        let t = whole(f.bytes.clone());
        assert_eq!(data_file_need(&t, "k").unwrap(), f.meta_size);
        let ok = parse_data_file(&t, "k", &[]).unwrap();
        assert_eq!((ok.rows, ok.meta_bytes), (Some(10), f.meta_size));

        // A bogus GB0 offset (0) neither decodes nor inflates the metadata.
        let mut bad = f.bytes.clone();
        let n = bad.len();
        let gbo = le_u64(&bad[n - V2_FOOTER as usize..], 16).unwrap() as usize;
        bad[gbo..gbo + 8].copy_from_slice(&0u64.to_le_bytes());
        let s = parse_data_file(&whole(bad.clone()), "k", &[]).unwrap();
        assert_eq!((s.rows, s.meta_bytes), (None, f.column_meta_tail));
        // Out of the file body: ignored by `need` as well.
        bad[gbo..gbo + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        let t = whole(bad);
        assert_eq!(data_file_need(&t, "k").unwrap(), f.column_meta_tail);
        assert_eq!(
            parse_data_file(&t, "k", &[]).unwrap().meta_bytes,
            f.column_meta_tail
        );
    }

    #[test]
    fn single_file_columns_follow_the_schema() {
        let f = |id, parent| (id, format!("f{id}"), parent);
        // 2.1: a struct (id 3) with leaves 5 and 7 gets one column per leaf.
        let fields = vec![f(1, -1), f(3, -1), f(5, 3), f(7, 3)];
        assert_eq!(single_file_columns(&fields, 3), vec![1, 5, 7]);
        // 2.0: the struct has a column of its own.
        assert_eq!(single_file_columns(&fields, 4), vec![1, 3, 5, 7]);
        // Non-contiguous ids keep their ids.
        assert_eq!(single_file_columns(&[f(4, -1), f(9, -1)], 2), vec![4, 9]);
        // No descriptor: column indices.
        assert_eq!(single_file_columns(&[], 2), vec![0, 1]);
    }

    #[test]
    fn manifest_names() {
        assert_eq!(
            parse_manifest_name("3.manifest"),
            Some(ManifestName::Attached(3))
        );
        let v2 = format!("{:020}.manifest", u64::MAX - 7);
        assert_eq!(parse_manifest_name(&v2), Some(ManifestName::Attached(7)));
        assert_eq!(
            parse_manifest_name("d12.manifest"),
            Some(ManifestName::Detached(12))
        );
        assert_eq!(parse_manifest_name("latest_version_hint.json"), None);
    }

    #[test]
    fn flag_table() {
        assert_eq!(flag_effect(12).0, FlagEffect::FuseRetention);
        assert_eq!(flag_effect(6).0, FlagEffect::FuseRetention);
        assert_eq!(flag_effect(14).0, FlagEffect::FuseOrphans);
        assert_eq!(flag_effect(0).0, FlagEffect::Supported);
        assert_eq!(flag_effect(23).0, FlagEffect::FuseRetention);
    }

    #[test]
    fn labels() {
        assert_eq!(version_label((0, 3)), "2.0");
        assert_eq!(version_label((2, 1)), "2.1");
        assert!(is_v1((0, 2)));
        assert!(!is_v1((0, 3)));
        assert_eq!(
            uuid_string(&[0u8; 16]),
            "00000000-0000-0000-0000-000000000000"
        );
    }
}
